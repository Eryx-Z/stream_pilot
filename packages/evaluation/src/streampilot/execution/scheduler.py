"""Workers compute in private. Only the coordinator can hand off or install results."""

import asyncio
import sqlite3
from collections.abc import Callable, Coroutine
from contextlib import suppress
from dataclasses import dataclass
from typing import Any

from streampilot.core import Coordinator, CoordinatorError
from streampilot.core.actions import ReadExpired, ReadTimeout
from streampilot.planning import ProposalError, read_eligible
from streampilot.providers.replay import ReplayPlanner

from .limits import Budget
from .semantic import Planner, Planning
from .service import SourceService
from .signals import Checkpoint, ReadFault, ReplayProgress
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


@dataclass(frozen=True)
class _Read:
    envelope: dict
    start: int
    end: int
    loop_start: int
    wave: Wave | None
    fault: ReadFault | None

    @property
    def deadline(self) -> int:
        run = self.envelope["deadline_ns"]
        return self.end if run is None else min(self.end, run)

    @property
    def timer_deadline(self) -> int:
        return self.loop_start + (self.deadline - self.start)

    def expired(self, now: int, phase: str, *, timer: bool = False) -> str | None:
        run = self.envelope["deadline_ns"]
        if run is not None and now >= run:
            return "RUN_TIMEOUT"
        if phase != "delivery" and now >= self.end:
            return "READ_TIMEOUT"
        if self.fault and phase == self.fault.phase:
            return self.fault.reason
        if timer:
            if phase == "delivery" or (run is not None and run <= self.end):
                return "RUN_TIMEOUT"
            return "READ_TIMEOUT"
        return None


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
        if isinstance(checkpoint, ReplayProgress):
            self.service.before_receipt = checkpoint.before_receipt
        self.budget, self.deadline, self.compatible = budget, deadline_ns, compatible
        self.last_accepted = 0
        self.replan_deferred = False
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

    def accepted(self, receipt: dict, upper: int, *, revision: bool = False) -> None:
        seq = receipt["accepted_seq"]
        if seq <= self.last_accepted:
            return
        if revision and self.compatible and isinstance(self.planner, ReplayPlanner):
            # A missing binding after acceptance must prevent replay on recovery.
            rev = receipt["accepted_rev"]
            try:
                self.service.bind_replay(rev, self.planner.revision_digest(rev))
            except (sqlite3.Error, OSError):
                self.compatible = False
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

    def current(self, state: dict, *, replay_cutoff: bool = False) -> bool:
        if replay_cutoff or (
            self.deadline is not None and self.clock() >= self.deadline
        ):
            self.core.fail(state, "RUN_TIMEOUT")
            self.planning.interrupt_planning()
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
            self.core.quiesce(
                self.run,
                keys_released=True,
                inflight_models=self.planning.inflight_models(),
            )
        # A committed control still revokes old work and confirms a stop even
        # when the durable fault marker could not be cleared.
        self.replan_deferred = state["freeze_reason"] == "CONTROL_FAILED"
        if state["status"] == "REPLANNING" and not self.replan_deferred:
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
        # A stop still permits late replies. Only after the workers have joined
        # do we know which local reads can no longer deliver.
        state = self.core.snapshot(self.run)
        if final or state["status"] == "STOPPED":
            if not state["dispatch_frozen"]:
                raise RuntimeError("运行尚未冻结，不能关闭观察窗口")
            for permit in self.queue.values():
                self.core.dispatch(permit, self.service.accept)
            self.queue.clear()
            for attempt in state["inflight"]:
                if attempt["effect_class"] == "read":
                    self.service.pending.pop(attempt["attempt_id"], None)
                    self.core.cancelled(self.run, attempt["attempt_id"])
            self.waves.clear()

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
        if isinstance(self.checkpoint, ReplayProgress):
            await self.checkpoint.before_action(epoch, "plan.requested")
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
        progress = (
            self.checkpoint if isinstance(self.checkpoint, ReplayProgress) else None
        )
        if progress:
            await progress.work_stage("read.issued", len(group))
        for _, permit in group:
            await self.checkpoint("read.ready", dict(permit))
        if progress:
            await progress.before_action(state["epoch"], "dispatch.prepared")
        if c.snapshot(run)["epoch"] != state["epoch"] or not self.current(state):
            return

        wave = Wave(set()) if policy.endswith("_batch") else None
        fault = None

        def handoff(delivery: dict) -> None:
            nonlocal fault
            if progress:
                fault = progress.read_fault(delivery)
                if fault and fault.phase == "handoff":
                    raise ReadExpired
            self.service.accept(delivery)

        for node, permit in group:
            if not self.queue.pop(permit["action_id"], None):
                continue
            if progress and progress.reservation_expired(permit):
                sent = c.dispatch(permit, handoff, reservation_expired=True)
            else:
                sent = c.dispatch(permit, handoff)
            if sent["type"] != "tool.sent":
                if sent.get("reason") == "EXPIRED":
                    self._fail_on_timeout(permit["epoch"], "RUN_TIMEOUT")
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
            start = self.service.timestamp(sent["attempt_id"], "tool.sent")
            read = _Read(
                envelope,
                start,
                start + int(self.budget.limits.read_timeout_s * 1e9),
                self.service.loop_starts.pop(sent["attempt_id"]),
                wave,
                fault,
            )
            if await self._expire_read(read, "dispatch"):
                return
            self.launch(self._read(read, node, self.service.fixture), permit)

    async def _execute(self, epoch: int, policy: str) -> None:
        c, run = self.core, self.run
        while True:
            await asyncio.sleep(0)
            expired = isinstance(self.checkpoint, ReplayProgress) and (
                await self.checkpoint.before_execution(epoch)
            )
            self.changed.clear()
            state = c.snapshot(run)
            if (
                state["epoch"] != epoch
                or state["dispatch_frozen"]
                or not self.current(state, replay_cutoff=expired)
            ):
                return
            ready, reads, pending = self._frontier(state, policy)
            work = next((n for n in ready if n["effect_class"] != "read"), None)
            if (
                (work or (reads and pending < 3))
                and isinstance(self.checkpoint, ReplayProgress)
                and await self.checkpoint.before_action(epoch)
            ):
                # Earlier receipts may have changed this set of eligible work.
                continue
            if reads and pending < 3:
                count = min(3 - pending, self.budget.remaining()["remaining_tools"])
                if not count:
                    c.fail(state, "TOOL_BUDGET")
                    return
                await self._dispatch_reads(state, policy, reads[:count])
                continue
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
            result = c.complete(
                run,
                event["attempt_id"],
                value,
                delivery_expired=isinstance(self.checkpoint, ReplayProgress)
                and self.checkpoint.compute_expired(permit),
            )
            self.values[event["attempt_id"]] = value
            if result["reason"] == "RUN_TIMEOUT":
                self._fail_on_timeout(epoch, "RUN_TIMEOUT")
            await self.checkpoint(
                result["type"], {**result, "through_rev": permit["through_rev"]}
            )
            self.changed.set()

    async def _expire_read(
        self,
        read: _Read,
        phase: str,
        *,
        returned: int | None = None,
        timer: bool = False,
    ) -> bool:
        now = self.clock()
        availability = returned if returned is not None and phase == "returned" else now
        reason = read.expired(availability, phase, timer=timer)
        if not reason:
            return False
        attempt = read.envelope["attempt_id"]
        self.service.pending.pop(attempt, None)
        elapsed = timer and phase != "delivery"
        event = self.core.cancelled(
            self.run,
            attempt,
            timed_out=phase != "delivery",
            timeout=ReadTimeout(
                reason,
                phase,
                read.start,
                returned,
                now,
                timer and phase == "returned",
                read.loop_start if elapsed else None,
                read.timer_deadline if elapsed else None,
                round(asyncio.get_running_loop().time() * 1e9) if elapsed else None,
            ),
        )
        if read.wave:
            read.wave.verified(attempt)
            if not read.wave.waiting:
                self.waves.discard(read.wave)
        self._fail_on_timeout(read.envelope["epoch"], reason)
        await self.checkpoint(
            event["type"], {**event, "through_rev": read.envelope["through_rev"]}
        )
        return True

    def _fail_on_timeout(self, epoch: int, reason: str) -> None:
        state = self.core.snapshot(self.run)
        if (
            state["status"] in {"RUNNING", "REPLANNING"}
            and (state["epoch"] == epoch or reason == "RUN_TIMEOUT")
            and self.core.fail(state, reason)["type"] == "run.failed"
        ):
            # Already verified peers are outside the transport interval. A
            # terminal failure cancels their held delivery, not their reads.
            for other in state["inflight"]:
                if other["verified_digest"] and other["effect_class"] == "read":
                    self.service.pending.pop(other["attempt_id"], None)
                    self.core.cancelled(self.run, other["attempt_id"])
            self.start()
        driver = self.planning.driver_timer
        if reason == "RUN_TIMEOUT":
            self.planning.interrupt_planning()
            if driver is not None and not driver.expired():
                driver.reschedule(0)
        self.changed.set()

    async def _read(self, read: _Read, node: dict, fixture: dict) -> None:
        envelope, wave = read.envelope, read.wave
        attempt = envelope["attempt_id"]
        if await self._expire_read(read, "worker"):
            return
        # A controllable monotonic clock and asyncio's timer can run at different
        # speeds. Charge both from handoff, never subtract one from the other.
        timer = asyncio.timeout_at(read.timer_deadline / 1e9)
        checked = None
        cancelled = False

        def verified(result: dict) -> None:
            nonlocal checked, cancelled
            cancelled = timer.expired()
            checked = self.core.verified(self.run, attempt, result)

        try:
            async with timer:
                await self.checkpoint("tool.sent", dict(envelope))
                if await self._expire_read(read, "tool.sent"):
                    return
                checkpoint = self.checkpoint
                if (
                    read.fault
                    and read.fault.waits
                    and isinstance(checkpoint, ReplayProgress)
                ):
                    self.service.holds[attempt] = lambda: checkpoint.pending_read(
                        attempt, timer, self.planning.driver_timer
                    )
                self.service.verified[attempt] = verified
                await self.service.execute(envelope, node, fixture)
        except TimeoutError:
            if not timer.expired():
                raise
            if checked is None:
                await self._expire_read(read, "pending", timer=True)
                return
        finally:
            self.service.verified.pop(attempt, None)
        if checked is None:
            raise ValueError("缺少独立服务核验回执")
        if attempt not in self.service.pending:
            return
        result = self.service.pending[attempt]
        returned = self.service.timestamp(attempt, "tool.verified")
        if await self._expire_read(
            read, "returned", returned=returned, timer=cancelled
        ):
            return
        context = {**checked, "through_rev": envelope["through_rev"]}
        if wave:
            wave.verified(attempt)
        # Verification ends the per-read interval. The run deadline still
        # applies to a callback that is held, or waiting for its batch.
        deadline = self.deadline
        bound = None
        if deadline is not None and self.planning.driver_timer is None:
            bound = (read.loop_start + deadline - read.start) / 1e9
        delivery = asyncio.timeout_at(bound)
        try:
            async with delivery:
                await self.checkpoint("tool.verified", context)
                if wave:
                    await wave.opened.wait()
                    self.waves.discard(wave)
                if attempt not in self.service.pending:
                    return
                await self.checkpoint("callback.ready", context)
                if self.service.before_receipt:
                    await self.service.before_receipt(attempt, "callback.delivered")
        except TimeoutError:
            if not delivery.expired():
                raise
        if attempt not in self.service.pending:
            return
        if await self._expire_read(
            read, "delivery", returned=returned, timer=delivery.expired()
        ):
            return
        self.service.deliver(envelope, result)
        decision = self.core.complete(
            self.run,
            attempt,
            result,
            delivery_expired=read.fault is not None and read.fault.phase == "receipt",
        )
        if decision["reason"] == "RUN_TIMEOUT":
            self._fail_on_timeout(envelope["epoch"], "RUN_TIMEOUT")
        await self.checkpoint(
            "callback.received", {**decision, "through_rev": envelope["through_rev"]}
        )

    async def _publish(self, state: dict, permit: dict) -> None:
        progress = (
            self.checkpoint if isinstance(self.checkpoint, ReplayProgress) else None
        )
        if progress:
            await progress.work_stage("publish.ready")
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
        if progress:
            await progress.work_stage("graph.draft_verified")
        started = self.clock()
        proof = await self._file(
            self.core.stage,
            permit,
            draft.content,
            draft.provenance,
            verify=draft.verify,
        )
        if progress:
            await progress.work_stage("draft.stored")
        self.core.record(
            self.run,
            "graph.workbook_verified",
            **info,
            elapsed_ms=(self.clock() - started) / 1e6,
            artifact_digest=proof["sha256"],
        )
        if progress:
            await progress.work_stage("graph.workbook_verified")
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
