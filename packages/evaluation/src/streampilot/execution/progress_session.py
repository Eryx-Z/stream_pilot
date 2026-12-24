"""Opt-in, in-memory coordinator for registered reads and local computations.

All methods run on one asyncio loop. The adapter hands off synchronously and
retains the original ticket for verified callbacks. No publication or writes.
"""

import asyncio
import math
from collections.abc import Awaitable, Callable
from contextlib import contextmanager
from dataclasses import dataclass
from time import monotonic_ns

from streampilot.core.actions import input_evidence
from streampilot.core.journal import uid
from streampilot.core.results import matches, reads_changed
from streampilot.planning.graph import stamp_requirements
from streampilot.planning.progress import Receipt, Snapshot, Ticket, assess_all
from streampilot.planning.requirements import Plan, StepSpec

from .decisions import Decision, Limits, decide


@dataclass(frozen=True)
class Job:
    ticket: Ticket
    spec: StepSpec
    inputs: tuple[Receipt, ...]
    worker: str


@dataclass(frozen=True)
class IdleSpan:
    """Local monotonic time only. Recording a span never advances business state."""

    revision: int
    seq: int
    reason: str
    sources: tuple[str, ...]
    start_ns: int
    end_ns: int
    wake: str
    attempt_id: str | None


class ProgressSession:
    def __init__(
        self, plan: Plan, *, slots: int = 4, model_actions=(), model_slots: int = 1
    ):
        if any(type(n) is not int or n < 1 for n in (slots, model_slots)):
            raise ValueError("need a positive slot count")
        if isinstance(model_actions, str):
            raise TypeError("expected a collection of registered model actions")
        self._generations = {}
        self._plan, self._nodes = stamp_requirements(plan, {}, self._generations, set())
        self._edits: dict[int, tuple[str, ...]] = {}
        self._active: dict[str, Ticket] = {}
        self._issued: dict[Ticket, dict] = {}
        self._returned: dict[Ticket, Receipt] = {}
        self._slots = {"tool": slots, "model": model_slots}
        self._model_actions = frozenset(model_actions)
        self._idle_spans: list[IdleSpan] = []
        self._idle = False
        self._wakeup = None
        self._seq = 0
        self._changed = asyncio.Event()
        self._paused = False
        self._blocked = None
        self._running = False
        self._managed = False
        self._closing_tasks: set[asyncio.Task] = set()
        self._deadline = None

    @property
    def idle(self):
        return self._idle and self._wakeup is None

    @property
    def idle_spans(self) -> tuple[IdleSpan, ...]:
        return tuple(self._idle_spans)

    def _wake(self, cause, ticket=None):
        self._seq += 1
        if self._idle and self._wakeup is None:
            self._wakeup = (cause, ticket.attempt_id if ticket else None)
        self._changed.set()

    def _block(self, reason):
        if not self._blocked:
            self._blocked = reason
            self._active.clear()
            self._wake(reason)

    def _terminal(self):
        if (
            self._deadline is not None
            and asyncio.get_running_loop().time() >= self._deadline
        ):
            self._block("deadline")
        return bool(self._blocked)

    def stop(self):
        self._block("stopped")
        # A previously cancelled worker may still be awaiting async cleanup.
        for task in self._closing_tasks:
            task.cancel()

    def pause(self):
        if not self._paused:
            self._paused = True
            self._wake("pause")

    def resume(self):
        if self._paused:
            self._paused = False
            self._wake("resume")

    @property
    def _pending(self):
        return [rev for rev in self._edits if rev > self._plan.goal.revision]

    def revise(self, revision: int, changes: tuple[str, ...]):
        """Freeze dispatch immediately. The adapter supplies all changed pointers."""
        if revision <= max(self._edits, default=self._plan.goal.revision):
            raise ValueError("expected a new revision")
        reads_changed((), changes)
        self._edits[revision] = changes
        self._wake("revision")

    def install(self, *plans: Plan) -> bool:
        if (
            self._terminal()
            or self._paused
            or not plans
            or [p.goal.revision for p in plans] != self._pending
        ):
            return False
        generations = self._generations.copy()
        nodes = self._nodes
        for plan in plans:
            changes = self._edits[plan.goal.revision]
            invalid = set()
            for step in plan.steps:
                spec = step.spec
                prior = self._returned.get(self._active.get(spec.node_id))
                reads = spec.selectors + (prior.reads if prior else ())
                # A model may have seen the whole user request. Never transfer its
                # answer across an edit on the strength of a tool's narrower read set.
                if (
                    spec.action in self._model_actions
                    or spec.coverage == "unknown"
                    or (spec.coverage == "coarse" and not spec.selectors)
                    or reads_changed(reads, changes)
                ):
                    invalid.add(spec.node_id)
            plan, nodes = stamp_requirements(plan, nodes, generations, invalid)
        self._plan, self._nodes, self._generations = plan, nodes, generations
        self._recover()
        self._wake("plan_installed")
        return True

    def _recover(self):
        """Rebind in DAG order. Detached work still occupies its physical slot."""
        current = {}
        retained = {}
        for key, node in self._nodes.items():
            ticket = self._active.get(key)
            if (
                ticket
                and node["authorized"]
                and matches(node, self._issued[ticket], current)
            ):
                retained[key] = ticket
                if ticket in self._returned:
                    current[key] = self._returned[ticket].ref
        self._active = retained

    def snapshot(self) -> Snapshot:
        return Snapshot(self._plan, self._seq, tuple(self._active.values()))

    @property
    def receipts(self):
        if self._pending or self._paused:
            return ()
        return tuple(
            self._returned[t] for t in self._active.values() if t in self._returned
        )

    def _worker(self, spec):
        return "model" if spec.action in self._model_actions else "tool"

    def _limits(self):
        pending = {worker: [] for worker in self._slots}
        for ticket, info in self._issued.items():
            if ticket not in self._returned:
                pending[info["worker"]].append(ticket)
        full = {
            worker: tuple(tickets)
            for worker, tickets in pending.items()
            if len(tickets) >= self._slots[worker]
        }
        return Limits(
            slot_blockers=tuple(
                (step.spec.node_id, full[worker])
                for step in self._plan.steps
                if step.spec.source != "tool_contract"
                and (worker := self._worker(step.spec)) in full
            )
        )

    def choice(self) -> Decision:
        self._terminal()
        state = self.snapshot()
        choice = decide(state, assess_all(state, self.receipts), self._limits())
        if self._blocked:
            return Decision("BLOCK", self._blocked, choice.evidence_digest)
        if self._paused or self._pending:
            return Decision("IDLE", "control", choice.evidence_digest)
        if (
            choice.kind == "DISPATCH"
            and self._nodes[choice.node_ids[0]]["params"]["source"] == "tool_contract"
        ):
            return Decision("BLOCK", "external effect", choice.evidence_digest)
        return choice

    def dispatch(self, snapshot: Snapshot, handoff: Callable[[Job], None]) -> bool:
        """Hand a job to a manual adapter only. Managed workers own their tickets."""
        if self._managed:
            return False
        return self._dispatch(snapshot, handoff)

    def _dispatch(self, snapshot: Snapshot, handoff: Callable[[Job], None]) -> bool:
        choice = self.choice()
        if choice.kind != "DISPATCH" or snapshot != self.snapshot():
            return False
        (key,) = choice.node_ids
        node = self._nodes[key]
        spec = next(step.spec for step in self._plan.steps if step.spec.node_id == key)
        ticket = Ticket(
            key, spec.generation, uid(), tuple(r.ref for r in choice.inputs)
        )
        worker = self._worker(spec)
        bindings = dict(zip(node["deps"], ticket.inputs, strict=True))
        self._issued[ticket] = {
            **input_evidence(node, bindings),
            "worker": worker,
            "revision": self._plan.goal.revision,
        }
        self._active[key] = ticket
        self._wake("dispatch", ticket)
        try:
            handoff(Job(ticket, spec, choice.inputs, worker))
        except Exception:
            self._block("handoff failed")
            raise
        return True

    def accept(self, receipt: Receipt) -> str:
        """Complete a manual handoff. A snapshot never grants callback authority."""
        if self._managed:
            return "unknown"
        return self._accept(receipt)

    def _accept(self, receipt: Receipt) -> str:
        ticket = receipt.ticket
        if ticket not in self._issued:
            return "unknown"
        if ticket in self._returned:
            if self._returned[ticket] == receipt:
                return "duplicate"
            self._block("conflicting receipts")
            return "conflict"
        key = ticket.node_id
        active = not self._terminal() and self._active.get(key) is ticket
        if active:
            start = self._issued[ticket]["revision"]
            changes = tuple(
                path
                for rev, paths in self._edits.items()
                if start < rev <= self._plan.goal.revision
                for path in paths
            )
            if reads_changed(receipt.reads, changes):
                self._plan, self._nodes = stamp_requirements(
                    self._plan, self._nodes, self._generations, {key}
                )
        self._returned[ticket] = receipt
        self._recover()
        self._wake(self._issued[ticket]["worker"] + "_completed", ticket)
        if self._active.get(key) is not ticket:
            return "quarantined"
        return "deferred" if self._pending or self._paused else "accepted"

    def _sources(self, choice):
        if self._paused:
            return ("resume",)
        if self._pending:
            return (f"install:{self._pending[-1]}",)
        if any(t not in self._issued or t in self._returned for t in choice.wait_for):
            return ()
        return tuple(
            f"{self._issued[t]['worker']}:{t.attempt_id}" for t in choice.wait_for
        )

    async def _park(self, state, choice):
        if self._seq != state.seq or self._terminal():
            return
        sources = self._sources(choice)
        if not sources:
            self._block("no wakeup source")
            return
        self._idle, self._wakeup = True, None
        start = monotonic_ns()
        try:
            async with asyncio.timeout_at(self._deadline):
                await self._changed.wait()
        except TimeoutError:
            self._block("deadline")
        except asyncio.CancelledError:
            self.stop()
            raise
        finally:
            self._idle = False
            cause, attempt = self._wakeup or ("cancelled", None)
            self._idle_spans.append(
                IdleSpan(
                    state.plan.goal.revision,
                    state.seq,
                    choice.reason,
                    sources,
                    start,
                    monotonic_ns(),
                    cause,
                    attempt,
                )
            )

    @contextmanager
    def _ownership(self, timeout, *, managed=False):
        if self._running:
            raise RuntimeError("already running")
        if self._issued and self._managed != managed:
            raise RuntimeError("cannot switch driver while tickets are retained")
        if not math.isfinite(timeout):
            raise ValueError("a finite deadline is required")
        self._running = True
        self._managed = managed
        self._deadline = asyncio.get_running_loop().time() + timeout
        try:
            yield
        except asyncio.CancelledError:
            self.stop()
            raise
        finally:
            self._running = False
            self._deadline = None

    async def _drive(self, handoff) -> Decision:
        while True:
            self._changed.clear()
            state = self.snapshot()
            choice = self.choice()
            if self._seq != state.seq:
                continue
            if choice.kind == "DISPATCH":
                await asyncio.sleep(0)
                self._dispatch(state, handoff)
            elif choice.kind == "IDLE":
                await self._park(state, choice)
                if self._blocked:
                    return Decision("BLOCK", self._blocked, choice.evidence_digest)
            else:
                return choice

    async def run(self, handoff: Callable[[Job], None], *, timeout: float) -> Decision:
        with self._ownership(timeout):
            return await self._drive(handoff)

    def _release(self, job: Job, reason: str):
        """An unstarted or failed worker has no receipt and no live slot."""
        ticket = job.ticket
        if ticket not in self._issued or ticket in self._returned:
            return
        if self._active.get(ticket.node_id) is ticket:
            del self._active[ticket.node_id]
        self._issued.pop(ticket)
        self._wake(reason, ticket)

    async def run_async(
        self,
        *,
        model: Callable[[Job], Awaitable[object]],
        tool: Callable[[Job], Awaitable[object]],
        verify: Callable[[Job, object], Receipt],
        timeout: float,
    ) -> Decision:
        """Run cooperative adapter jobs. Only the verifier can turn raw output into evidence."""
        workers = {"model": model, "tool": tool}
        with self._ownership(timeout, managed=True):
            while True:
                result, revision = await self._run_batch(workers, verify)
                # Cancellation handlers can yield. Keep ownership and the original
                # deadline until all workers have joined, then recheck control.
                if self._terminal():
                    return self.choice()
                if revision != self._control_state():
                    continue
                if result.kind == "RETURN":
                    result = self.choice()
                    if result.kind in ("DISPATCH", "IDLE"):
                        continue
                return result

    def _control_state(self):
        return self._plan.goal.revision, tuple(self._pending), self._paused

    async def _run_batch(self, workers, verify):
        tasks = set()
        closing = False

        def failed(job, reason):
            # A superseded worker can free capacity, but cannot fail its successor.
            if (
                not closing
                and not self._pending
                and self._active.get(job.ticket.node_id) is job.ticket
            ):
                self._block(f"{job.worker} failed ({reason})")
            self._release(job, "worker_failed")

        async def invoke(job):
            ticket = job.ticket
            # Control may have arrived between task creation and first execution.
            if (
                self._terminal()
                or self._paused
                or self._pending
                or self._active.get(ticket.node_id) is not ticket
            ):
                self._release(job, "revoked")
                return
            try:
                raw = await workers[job.worker](job)
                if (
                    closing
                    or self._terminal()
                    or (self._pending and job.worker == "model")
                    or self._active.get(ticket.node_id) is not ticket
                ):
                    self._release(job, "quarantined")
                    return
                receipt = verify(job, raw)
                if not isinstance(receipt, Receipt) or receipt.ticket is not ticket:
                    raise ValueError("foreign worker result")
                self._accept(receipt)
            except asyncio.CancelledError:
                failed(job, "cancelled")
                raise
            except Exception as error:  # noqa: BLE001 - isolate adapter failures
                failed(job, type(error).__name__)

        async with asyncio.TaskGroup() as group:

            def handoff(job):
                def retired(task):
                    tasks.discard(task)
                    # A task cancelled before its first instruction never enters
                    # invoke(), so even a finally block there cannot free its slot.
                    if task.cancelled() and job.ticket in self._issued:
                        failed(job, "cancelled")

                task = group.create_task(
                    invoke(job), name=f"{job.worker}:{job.ticket.node_id}"
                )
                tasks.add(task)
                task.add_done_callback(retired)

            try:
                result = await self._drive(handoff)
                revision = self._control_state()
            except asyncio.CancelledError:
                self.stop()
                raise
            finally:
                closing = True
                await self._retire(tasks)
        return result, revision

    async def _retire(self, tasks):
        """Allow cooperative cleanup only until stop or the original deadline."""
        if not tasks:
            return
        self._closing_tasks = tasks
        try:
            for task in tasks:
                task.cancel()
            remaining = self._deadline - asyncio.get_running_loop().time()
            _, pending = await asyncio.wait(
                tasks, timeout=0 if self._blocked else max(0, remaining)
            )
            for task in pending:
                # Leave joining to the task group. No slot is reused before exit.
                task.cancel()
        finally:
            self._closing_tasks = set()
