"""Workers compute in private. Only the coordinator can hand off or install results."""

import asyncio
import sqlite3
from collections.abc import Callable, Coroutine
from contextlib import suppress
from typing import Any

from streampilot.core import Coordinator, CoordinatorError
from streampilot.planning import ProposalError, read_eligible

from .limits import Budget
from .semantic import Planner, Planning
from .service import SourceService
from .signals import Checkpoint, ReplayProgress
from .tools import execute_node, prepare_draft


class Wave:
    """A wave tracks actual attempts. Controls close it without cancelling reads."""

    def __init__(self, attempts: set[str]):
        self.waiting = attempts
        self.opened = asyncio.Event()

    def verified(self, attempt: str) -> None:
        self.waiting.discard(attempt)
        if not self.waiting:
            self.opened.set()


class Session:
    def __init__(
        self,
        run: str,
        core: Coordinator,
        service: SourceService,
        planner: Planner,
        clock: Callable[[], int],
        checkpoint: Checkpoint,
        budget: Budget,
        deadline_ns: int | None,
        compatible: bool,
        neutral: Planner | None = None,
    ):
        self.run, self.core, self.service = run, core, service
        self.planner, self.clock = planner, clock
        self.checkpoint = checkpoint
        self.budget, self.deadline, self.compatible = budget, deadline_ns, compatible
        self.last_accepted = 0
        self.command_ids: set[str] = set()
        self.installations: dict[int, dict] = {}
        self.values: dict[str, dict] = {}
        self.sent_background: set[tuple[str, int]] = set()
        self.times = service.times()
        self.neutral = neutral is not None
        self.planning = Planning(
            core,
            neutral if neutral is not None else planner,
            clock,
            checkpoint,
            budget,
            deadline_ns,
        )
        self.queue: dict[str, dict] = {}
        self.waves: set[Wave] = set()
        self.files: set[asyncio.Task] = set()
        self.changed = asyncio.Event()
        self.tasks: set[asyncio.Task] = set()

    def begin_measurement(self) -> None:
        if not self.neutral or self.planning.transports:
            raise ValueError("中立前缀尚未完成")
        self.neutral = False
        self.planning.planner = self.planner

    def launch(self, work: Coroutine[Any, Any, None], context: dict) -> None:
        def finished(task: asyncio.Task) -> None:
            self.tasks.discard(task)
            if not task.cancelled() and (error := task.exception()):
                reason = (
                    error.code
                    if isinstance(error, (CoordinatorError, ProposalError))
                    else type(error).__name__
                )
                state = self.core.snapshot(self.run)
                if state["epoch"] == context["epoch"] and "action_id" not in context:
                    self.core.fail(state, reason)
                else:
                    self.core.fail(context, reason)
                # A worker can fail while writing the independent verification
                # journal. Release its slot and close the affected wave only.
                for pending in state["inflight"]:
                    if (
                        pending["action_id"] == context.get("action_id")
                        and pending["effect_class"] == "read"
                    ):
                        self.core.cancelled(self.run, pending["attempt_id"])
                        for wave in self.waves:
                            if pending["attempt_id"] in wave.waiting:
                                wave.opened.set()
            self.changed.set()

        task = asyncio.create_task(work)
        self.tasks.add(task)
        task.add_done_callback(finished)

    def accepted(self, receipt: dict, upper: int) -> None:
        seq = receipt["accepted_seq"]
        if seq <= self.last_accepted:
            return
        self.last_accepted = seq
        self.command_ids.add(receipt["client_event_id"])
        # A missing clock sample cannot undo or obstruct a committed command.
        with suppress(sqlite3.Error, OSError):
            self.service.accepted(seq, upper)
            self.times[seq] = upper
        self.start()

    def observe(self, state: dict) -> dict:
        try:
            result = self.core.observe(state, self.service.observe())
        except CoordinatorError as error:
            if error.code != "CONTROL_FAILED":
                raise
            # Only a fresh, complete observation may clear an observation interlock.
            state = self.core.snapshot(self.run)
            result = self.core.observe(state, self.service.observe())
        if result.get("changed") or result.get("reconfirmed"):
            self.start()
        return result

    def current(self, state: dict) -> bool:
        if self.deadline is not None and self.clock() >= self.deadline:
            self.core.fail(state, "RUN_TIMEOUT")
            return False
        if self.service.observe() != state["observation"]:
            self.observe(state)
            return False
        return True

    def start(self) -> None:
        state = self.core.snapshot(self.run)
        self.changed.set()
        for wave in self.waves:
            wave.opened.set()
        self.waves.clear()
        for permit in self.queue.values():
            # The control has already revoked these unsent actions.
            self.core.dispatch(permit, self.service.accept)
        self.queue.clear()
        if state["status"] == "STOPPED":
            self.core.quiesce(self.run, keys_released=True)
        if state["status"] == "REPLANNING":
            self.launch(self._drive(state["epoch"]), state)

    async def wait(self) -> dict:
        while True:
            self.changed.clear()
            state = self.core.snapshot(self.run)
            if (
                state["status"] not in {"REPLANNING", "RUNNING"}
                or state["freeze_reason"] == "CONTROL_FAILED"
            ):
                return state
            await self.changed.wait()

    async def settle(self, *, final: bool = False) -> None:
        """Join local workers before the trusted observer takes its final snapshot."""
        for task in self.tasks:
            task.cancel()
        await asyncio.gather(*self.tasks, return_exceptions=True)
        for task in self.planning.transports:
            task.cancel()
        await asyncio.gather(*self.files, return_exceptions=True)
        if final:
            state = self.core.snapshot(self.run)
            if not state["dispatch_frozen"]:
                raise RuntimeError("运行尚未冻结，不能关闭观察窗口")
            for permit in self.queue.values():
                self.core.dispatch(permit, self.service.accept)
            self.queue.clear()
            for attempt in state["inflight"]:
                if attempt["effect_class"] == "read":
                    self.core.cancelled(self.run, attempt["attempt_id"])

    async def close(self) -> None:
        await self.settle()
        self.service.close()

    async def _file(self, fn: Callable, *args, **kwargs):
        task = asyncio.create_task(asyncio.to_thread(fn, *args, **kwargs))
        self.files.add(task)
        task.add_done_callback(self.files.discard)
        return await asyncio.shield(task)

    async def _drive(self, epoch: int) -> None:
        c, run = self.core, self.run
        state = c.snapshot(run)
        if state["epoch"] != epoch:
            return
        for op in state["pending_writes"]:
            await self._file(c.reconcile, run, op["operation_id"], self.service.writes)
        state = c.snapshot(run)
        if state["epoch"] != epoch or state["freeze_reason"] == "CONTROL_FAILED":
            return
        request = c.planning_snapshot(run)
        if not self.compatible:
            c.wait_for_user(
                request,
                "PROFILE_MISMATCH",
                question="恢复时来源、预算或规划器与原配置不同，请核对运行配置。",
            )
            return
        if not self.current(state):
            return
        policy = "full_async" if self.neutral else state["policy"]
        installed = await self.planning.run(request, self.service.catalog(), policy)
        self.changed.set()
        if installed["type"] != "plan.installed":
            if (
                installed["type"] == "plan.rejected"
                and installed.get("reason") != "STALE_PLAN"
            ):
                c.fail(request, installed["reason"])
            await self.checkpoint(
                installed["type"], {**installed, "through_rev": request["accepted_rev"]}
            )
            return
        self.installations[installed["seq"]] = c.snapshot(run)
        await self.checkpoint("plan.installed", dict(installed))
        await self._execute(epoch, policy)

    def _frontier(self, state: dict, policy: str) -> tuple[list[dict], list[dict], int]:
        bindings = state["bindings"]
        pending = [a for a in state["inflight"] if a["effect_class"] == "read"]
        ready = [
            n
            for n in state["nodes"]
            if n["node_id"] not in bindings
            and set(n["deps"]) <= bindings.keys()
            and not any(read_eligible(n, a) for a in pending)
        ]
        reads = [n for n in ready if n["effect_class"] == "read"]
        if policy == "filter_only":
            # Complete the outstanding resource-key collection first, including
            # separately authorized background reads. Nothing withdrawn binds.
            retained = [
                n
                for n in state["retained_reads"]
                if (n["node_id"], n["generation"]) not in self.sent_background
            ]
            reads = list({n["resource"]: n for n in retained + reads}.values())
            if reads or pending:
                ready = [n for n in ready if n["tool"] == "parse"]
        return ready, reads, len(pending)

    async def _dispatch_reads(
        self, state: dict, policy: str, reads: list[dict]
    ) -> None:
        c, run = self.core, self.run
        # Materialize all currently available permits before the A barrier.
        group = [
            (n, c.issue(run, n["node_id"], deadline_ns=self.deadline)) for n in reads
        ]
        self.queue.update({p["action_id"]: p for _, p in group})
        for _, permit in group:
            await self.checkpoint("read.ready", dict(permit))
        if c.snapshot(run)["epoch"] != state["epoch"] or not self.current(state):
            return

        wave = Wave(set()) if policy.endswith("_batch") else None
        for node, permit in group:
            if not self.queue.pop(permit["action_id"], None):
                continue
            sent = c.dispatch(permit, self.service.accept)
            if sent["type"] != "tool.sent":
                if sent.get("reason") == "EXPIRED":
                    c.fail(state, "RUN_TIMEOUT")
                    return
                continue
            self.budget.tools += 1
            if permit.get("background"):
                self.sent_background.add((permit["node_id"], permit["generation"]))
            if wave:
                self.waves.add(wave)
                wave.waiting.add(sent["attempt_id"])
            envelope = {
                **permit,
                "attempt_id": sent["attempt_id"],
                "dispatch_seq": sent["seq"],
            }
            self.launch(self._read(envelope, node, self.service.fixture, wave), permit)

    async def _execute(self, epoch: int, policy: str) -> None:
        c, run = self.core, self.run
        while True:
            await asyncio.sleep(0)
            if isinstance(self.checkpoint, ReplayProgress):
                await self.checkpoint.before_execution(epoch)
            self.changed.clear()
            state = c.snapshot(run)
            if (
                state["epoch"] != epoch
                or state["dispatch_frozen"]
                or not self.current(state)
            ):
                return
            ready, reads, pending = self._frontier(state, policy)
            if reads and pending < 3:
                count = min(3 - pending, self.budget.remaining()["remaining_tools"])
                if not count:
                    c.fail(state, "TOOL_BUDGET")
                    return
                await self._dispatch_reads(state, policy, reads[:count])
                continue
            work = next((n for n in ready if n["effect_class"] != "read"), None)
            if not work:
                if pending:
                    await self.changed.wait()
                    continue
                c.fail(state, "NOT_READY")
                return
            permit = c.issue(run, work["node_id"], deadline_ns=self.deadline)
            if work["effect_class"] == "publish":
                await self._publish(state, permit)
                return
            delivered = []
            event = c.dispatch(permit, delivered.append)
            if event["type"] != "node.started":
                continue
            value = execute_node(work, state["bindings"], {}, permit=delivered[0])
            result = c.complete(run, event["attempt_id"], value)
            self.values[event["attempt_id"]] = value
            await self.checkpoint(
                result["type"], {**result, "through_rev": permit["through_rev"]}
            )
            self.changed.set()

    async def _read(
        self, envelope: dict, node: dict, fixture: dict, wave: Wave | None
    ) -> None:
        attempt = envelope["attempt_id"]
        try:
            async with asyncio.timeout(self.budget.limits.read_timeout_s):
                await self.checkpoint("tool.sent", dict(envelope))
                result = await self.service.execute(envelope, node, fixture)
        except TimeoutError:
            self.core.cancelled(self.run, attempt, timed_out=True)
            if wave:
                wave.verified(attempt)
            state = self.core.snapshot(self.run)
            if state["epoch"] == envelope["epoch"]:
                self.core.fail(state, "READ_TIMEOUT")
            return
        checked = self.core.verified(self.run, attempt, result)
        context = {**checked, "through_rev": envelope["through_rev"]}
        if wave:
            wave.verified(attempt)
        await self.checkpoint("tool.verified", context)
        if wave:
            await wave.opened.wait()
            self.waves.discard(wave)
        await self.checkpoint("callback.ready", context)
        self.service.deliver(envelope, result)
        decision = self.core.complete(self.run, attempt, result)
        await self.checkpoint(
            "callback.received", {**decision, "through_rev": envelope["through_rev"]}
        )

    async def _publish(self, state: dict, permit: dict) -> None:
        started = self.clock()
        draft = await self._file(
            prepare_draft, state, self.service.catalog(), permit=permit
        )
        info = {"through_rev": permit["through_rev"], "request_epoch": permit["epoch"]}
        self.core.record(
            self.run,
            "graph.draft_verified",
            **info,
            elapsed_ms=(self.clock() - started) / 1e6,
            count=len(state["bindings"]),
        )
        started = self.clock()
        proof = await self._file(
            self.core.stage,
            permit,
            draft.content,
            draft.provenance,
            verify=draft.verify,
        )
        self.core.record(
            self.run,
            "graph.workbook_verified",
            **info,
            elapsed_ms=(self.clock() - started) / 1e6,
            artifact_digest=proof["sha256"],
        )
        await self.checkpoint("publication.staged", {**permit, **proof})
        if self.core.snapshot(self.run)["epoch"] == state["epoch"]:
            self.current(state)
        published = await self._file(self.core.publish, permit, proof)
        if (
            published["type"] == "publication.denied"
            and self.core.snapshot(self.run)["epoch"] == state["epoch"]
        ):
            code = published["reason"]
            self.core.fail(state, "RUN_TIMEOUT" if code == "EXPIRED" else code)
        await self.checkpoint(published["type"], published)
