"""Offline response release and semantic comparison of independently executed runs."""

import asyncio
from collections import Counter
from dataclasses import replace
from pathlib import Path

from openpyxl import load_workbook

from streampilot.core.journal import digest
from streampilot.execution.semantic import (
    InvalidOutput,
    ProviderError,
    RecordedDeadline,
    Telemetry,
)
from streampilot.execution.signals import ReadFault, ReplayProgress
from streampilot.execution.store import relative_path
from streampilot.providers.replay import RecordedPlanner

from . import driver
from ._prefix import _Names


def _work_stage(row: dict) -> str | None:
    kind = row["type"]
    if kind == "action.ready":
        return {"publish": "publish.ready", "read": "read.issued"}.get(
            row["permit"]["effect_class"]
        )
    if kind == "publication.staged":
        # The service has stored the file. The normal barrier bearing the
        # same name is later, after recording graph.workbook_verified.
        return "draft.stored"
    if kind in {
        "node.adopted",
        "graph.draft_verified",
        "graph.workbook_verified",
        "publication",
    }:
        return kind
    return None


def _interrupted_work(events: list[dict], expired: dict) -> str | None:
    """Find the boundary before an obsolete read's receipt and closure."""
    if (
        expired["reason"] != "READ_TIMEOUT"
        or expired["permit_epoch"] >= expired["epoch"]
        or expired["transport_phase"] not in {"pending", "returned"}
    ):
        return None
    before = events[expired["seq"] - 2]
    # A late answer has its own durable verification, including when the
    # timer never ran. Never skip a different attempt's receipt.
    if (
        before["type"] == "tool.verified"
        and before["attempt_id"] == expired["attempt_id"]
    ):
        before = events[before["seq"] - 2]
    return _work_stage(before)


class _Timeline(driver.Barriers, ReplayProgress):
    """Count actual callbacks, including work delivered while the model was running."""

    def __init__(self, previous: dict):
        super().__init__()
        self.changed = asyncio.Event()
        self.reads = iter(
            e
            for e in previous["events"]
            if e["type"] == "tool.sent"
            or (
                e["type"] == "dispatch.denied"
                and "attempt_id" in e
                and e.get("effect_class") == "read"
                and e["reason"] == "EXPIRED"
            )
        )
        self.read_faults: dict[str, ReadFault] = {}
        self.expired_computations: list[dict] = []
        self.refused: dict | None = None
        self.attempts: dict[str, str] = {}
        self.receipts: dict[tuple[str, str], dict[str, int]] = {}
        self.actions: dict[tuple[str, int, int, int], dict[str, int]] = {}
        self.planner_receipts: dict[tuple[int, int], dict[str, int]] = {}
        self.compiled: dict[tuple[int, int], dict[str, int]] = {}
        self.interruptions: dict[tuple[str, int], str] = {}
        self.closed: set[str] = set()
        self.witness: dict[str, tuple[dict[str, int], dict | None]] = {}
        self.timers: dict[str, asyncio.Timeout] = {}
        self.scheduler_cutoff: dict[str, int] = {}
        self.shared_cutoff: dict[tuple[int, int], str] = {}
        self.expired_epoch: int | None = None
        self.counts: Counter[str] = Counter()
        self._read_failures(previous)
        self.validation: dict[tuple[int, int], tuple[int, int, dict | None]] = {}
        self.limit: tuple[int, int, int, int] | None = None
        self.previous_first: set[tuple[int, int]] = set()
        self.read_first: set[tuple[int, int]] = set()
        self.unconsumed = [
            step
            for step in previous["missing"]
            if step["reason"] == "TIMEOUT"
            and (
                self.refused
                or self.expired_computations
                or any(f.reason == "RUN_TIMEOUT" for f in self.read_faults.values())
            )
        ]
        self.denial: dict | None = None
        self.denial_release: dict | None = None
        self.before_entry: set[tuple[int, int]] = set()
        interrupted = [
            q
            for q in previous["requests"]
            if q.get("deadline_error") == "RUN_TIMEOUT" or q.get("run_timeout_phase")
        ]
        if not interrupted:
            return
        for gate in previous["barriers"]:
            if gate["event"] == "publication.denied":
                self.denial = gate
        for step in previous["schedule"]:
            if step["type"] == "release" and step["event"] == "plan.installed":
                self.denial_release = step
        self.before_entry = {
            (q["through_rev"], q["retry_index"])
            for q in interrupted
            if q["invoked_ns"] is None
        }
        if not any(q.get("run_timeout_phase") for q in interrupted):
            return
        self.unconsumed = [
            step for step in previous["missing"] if step["reason"] == "TIMEOUT"
        ]
        callbacks = adopted = sends = 0
        for event in previous["events"]:
            if event["type"] == "result.received" and event["effect_class"] == "read":
                callbacks += 1
            elif event["type"] == "node.adopted":
                adopted += 1
            elif event["type"] == "tool.sent":
                sends += 1
            elif event["type"] == "planner.timeout":
                consumed = [
                    step
                    for step in previous["schedule"]
                    if step["type"] in {"milestone", "release"}
                    and step["mono_ns"] <= event["mono_ns"]
                ]
                key = event["through_rev"], event["retry_index"]
                self.validation[key] = (
                    callbacks,
                    adopted,
                    consumed[-1] if consumed else None,
                )
                if event["epoch"] > event["request_epoch"]:
                    self.limit = event["epoch"], callbacks, adopted, sends
                prior = previous["events"][event["seq"] - 2]
                if (
                    event["run_timeout_phase"] == "validation"
                    and prior["type"] == "run.failed"
                    and prior["reason"] == "RUN_TIMEOUT"
                    and previous["events"][event["seq"] - 3].get("effect_class")
                    == "read"
                ):
                    self.read_first.add(key)
                if (
                    prior["type"] == "failure.denied"
                    and prior["reason"] == "STALE_CONTEXT"
                    and prior["failure"] == "RUN_TIMEOUT"
                    and prior["epoch"] == event["epoch"]
                ):
                    self.previous_first.add(key)

    @property
    def callbacks(self) -> int:
        return self.counts["callback.received"]

    @property
    def adopted(self) -> int:
        return self.counts["node.adopted"]

    @property
    def sends(self) -> int:
        return self.counts["read.sent"]

    def _record_progress(self, row: dict, counts: Counter[str]) -> None:
        """Index the work that had already finished when each worker resumed."""
        kind = row["type"]
        if kind in {"plan.requested", "action.ready"} or (
            kind == "dispatch.prepared" and row["effect_class"] == "read"
        ):
            # A whole read group is issued without yielding.
            key = kind, row["epoch"], counts["read.sent"], counts["node.adopted"]
            self.actions.setdefault(key, counts.copy())
        if kind == "planner.received":
            self.planner_receipts[row["through_rev"], row["retry_index"]] = (
                counts.copy()
            )
        if kind == "graph.compiled" and "retry_index" in row:
            self.compiled[row["through_rev"], row["retry_index"]] = counts.copy()
        if kind == "attempt.timed_out" and row["transport_phase"] == "tool.sent":
            # The worker can resume long after handoff. Include earlier
            # closures and peer receipts, never the cutoff itself.
            self.receipts[row["attempt_id"], "tool.sent"] = counts.copy()
        if kind == "tool.sent":
            counts["read.sent"] += 1
        elif kind == "tool.verified":
            attempt = row["attempt_id"]
            self.receipts[attempt, kind] = counts.copy()
            counts["read.verified"] += 1
            if attempt not in self.timed:
                counts["read.available"] += 1
        elif kind == "result.received" and row["effect_class"] == "read":
            self.receipts[row["attempt_id"], "callback.delivered"] = counts.copy()
            counts["callback.received"] += 1
        elif kind in {
            "attempt.timed_out",
            "plan.installed",
            "planner.received",
            "plan.rejected",
        }:
            counts[kind] += 1
        elif stage := _work_stage(row):
            counts[stage] += 1

    def _read_failures(self, previous: dict) -> None:
        """Hold only the original unanswered attempts, never a replacement by key."""
        counts: Counter[str] = Counter()
        verified = set()
        failed = None
        delivery = None
        self.timed = {
            e["attempt_id"]
            for e in previous["events"]
            if e["type"] == "attempt.timed_out"
        }
        issued = {}
        unannounced = [
            gate["match"]
            for gate in previous["barriers"]
            if gate["event"] in {"tool.verified", "callback.ready"}
            and gate["arrived_ns"] is None
        ]
        other_deadline = any(
            q.get("deadline_error") == "RUN_TIMEOUT" or q.get("run_timeout_phase")
            for q in previous["requests"]
        )
        for row in previous["events"]:
            kind = row["type"]
            self._record_progress(row, counts)
            if kind == "action.ready":
                issued[row["action_id"]] = row["permit"]
            if kind == "tool.verified":
                verified.add(row["attempt_id"])
            if (
                kind == "dispatch.denied"
                and row.get("effect_class") == "read"
                and row["reason"] == "EXPIRED"
            ):
                if "attempt_id" not in row:
                    self.refused = issued[row["action_id"]]
                    continue
                self.read_faults[row["attempt_id"]] = ReadFault(
                    "handoff", "RUN_TIMEOUT"
                )
            if kind == "run.failed" and row["reason"] == "RUN_TIMEOUT":
                failed = row
            if (
                kind == "planner.timeout"
                and row["run_timeout_phase"] == "planner.completed"
            ):
                delivery = row["through_rev"], row["retry_index"]
            if kind == "result.quarantined" and row["reason"] == "RUN_TIMEOUT":
                self.read_faults[row["attempt_id"]] = ReadFault(
                    "receipt", "RUN_TIMEOUT"
                )
            if kind == "node.quarantined" and row["reason"] == "RUN_TIMEOUT":
                self.expired_computations.append(issued[row["action_id"]])
            if kind in {"attempt.timed_out", "cancel.completed"}:
                attempt = row["attempt_id"]
                if (
                    kind == "attempt.timed_out"
                    or row.get("transport_phase") == "delivery"
                ):
                    fault = ReadFault(
                        row["transport_phase"],
                        row["reason"],
                        row["returned_after_cancel"],
                    )
                elif attempt not in verified:
                    # A task cutoff can interrupt the driver before a read
                    # worker settles, including a second cancellation.
                    driver_first = failed and not self.timed and not other_deadline
                    fault = ReadFault(
                        "cancelled", "RUN_TIMEOUT" if driver_first else None
                    )
                else:
                    # A peer failure may cancel an already verified value
                    # before notification or while waiting to deliver it.
                    if expired := counts["attempt.timed_out"]:
                        permit = issued[row["action_id"]]
                        held = any(
                            all(permit.get(k) == v for k, v in fields.items())
                            for fields in unannounced
                        )
                        boundary = "notification" if held else "callback.delivered"
                        self.receipts[attempt, boundary] = {
                            "attempt.timed_out": expired
                        }
                    continue
                self.read_faults[attempt] = fault
                if kind == "attempt.timed_out":
                    stage = _interrupted_work(previous["events"], row)
                    if stage and stage != "read.issued":
                        self.interruptions[stage, counts[stage]] = attempt
                if fault.waits and fault.reason:
                    if delivery and not failed and fault.phase == "pending":
                        self.shared_cutoff[delivery] = attempt
                    if (
                        failed
                        and failed.get("request_id") is None
                        and fault.reason == "RUN_TIMEOUT"
                        and fault.phase == "pending"
                        and len(self.read_faults) == 1
                    ):
                        self.scheduler_cutoff[attempt] = failed["epoch"] - 1
                    steps = [
                        step
                        for step in previous["schedule"]
                        if step["type"] in {"milestone", "release"}
                        and step["mono_ns"] <= row["mono_ns"]
                    ]
                    # Its own late receipt cannot be a prerequisite of the timer.
                    self.witness[attempt] = (
                        {
                            k: n
                            for k, n in counts.items()
                            if k not in {"read.verified", "attempt.timed_out"}
                        },
                        steps[-1] if steps else None,
                    )

    async def _wait_for_interruption(self, event: str) -> None:
        # Waking a timer does not mean its worker has closed the attempt.
        # Keep the next operation behind the actual observed closure.
        attempt = self.interruptions.get((event, self.counts[event]))
        while attempt and attempt not in self.closed:
            self.changed.clear()
            await self.changed.wait()

    def _advance(self, stage: str, count: int = 1) -> None:
        self.counts[stage] += count
        self.changed.set()

    async def work_stage(self, stage: str, count: int = 1) -> None:
        self._advance(stage, count)
        await self._wait_for_interruption(stage)

    def reservation_expired(self, permit: dict) -> bool:
        return self.refused is not None and all(
            self.refused[name] == permit[name]
            for name in (
                "epoch",
                "plan_version",
                "node_id",
                "generation",
                "resource",
                "version",
                "input_hash",
            )
        )

    def compute_expired(self, permit: dict) -> bool:
        return any(
            all(
                original[k] == permit[k]
                for k in (
                    "epoch",
                    "plan_version",
                    "node_id",
                    "generation",
                    "input_hash",
                )
            )
            for original in self.expired_computations
        )

    async def _after_work(self, progress: dict[str, int]) -> bool:
        # A callback can enable pure computation while another read is still
        # outstanding. Preserve both directions of that observed ordering.
        waited = False
        while any(self.counts[k] < n for k, n in progress.items()):
            self.changed.clear()
            await self.changed.wait()
            waited = True
        return waited

    async def before_receipt(self, attempt: str, kind: str) -> None:
        prior = self.attempts[attempt]
        if kind == "notification":
            # The service receipt is durable even if this notification never
            # reaches the worker before a different transport expires.
            self._advance("read.verified")
            if prior not in self.timed:
                self._advance("read.available")
        if progress := self.receipts.get((prior, kind)):
            await self._after_work(progress)

    def read_fault(self, envelope: dict) -> ReadFault | None:
        sent = next(self.reads, {})
        if (
            not sent
            or sent["permit_epoch"] != envelope["epoch"]
            or sent["permit_plan_version"] != envelope["plan_version"]
            or any(
                sent[k] != envelope[k]
                for k in ("node_id", "generation", "resource", "version", "input_hash")
            )
        ):
            raise ProviderError("REPLAY_MISMATCH")
        prior = sent["attempt_id"]
        self.attempts[envelope["attempt_id"]] = prior
        fault = self.read_faults.get(prior)
        if sent["type"] == "tool.sent":
            self._advance("read.sent")
        return fault

    async def pending_read(
        self, attempt: str, timer: asyncio.Timeout, driver_timer: asyncio.Timeout | None
    ) -> None:
        prior = self.attempts[attempt]
        fault = self.read_faults[prior]
        if prior in self.scheduler_cutoff:
            self.expired_epoch = self.scheduler_cutoff[prior]
        if prior in self.witness:
            counts, step = self.witness[prior]
            await self._after_work(counts)
            if step:
                await self.observed(step)
            if fault.phase == "cancelled":
                if driver_timer is None:
                    raise ProviderError("REPLAY_MISMATCH")
                self.timers[prior] = driver_timer
            else:
                self.timers[prior] = timer
            # Wake simultaneous transports together, in their observed order.
            # Serial waits here could let teardown cancel a still-due sibling.
            while self.witness:
                first = next(iter(self.witness))
                if first not in self.timers:
                    break
                self.timers.pop(first).reschedule(0)
                self.witness.pop(first)
                self.changed.set()
        try:
            await asyncio.Future()
        except asyncio.CancelledError:
            # Only a service that really produced a receipt despite its own
            # timer cancellation may continue to compute a fresh response.
            if not (fault.returned_after_cancel and timer.expired()):
                raise

    def interrupted(self, point: driver.Barrier) -> bool:
        return any(
            step["event"] == point.name and step["match"] == point.match
            for step in self.unconsumed
        )

    async def before_consume(self, point: driver.Barrier) -> None:
        # Arrival survives, but a verified task deadline interrupted consumption.
        if (
            point.name == "publication.denied"
            and self.denial
            and not self.denial_release
        ) or self.interrupted(point):
            await asyncio.Future()

    async def validated(self, revision: int, index: int) -> None:
        if progress := self.compiled.get((revision, index)):
            await self._after_work(progress)

    async def before_action(self, epoch: int, stage: str = "action.ready") -> bool:
        if progress := self.actions.get((stage, epoch, self.sends, self.adopted)):
            return await self._after_work(progress)
        return False

    async def before_execution(self, epoch: int) -> bool:
        # A superseded reply may validate concurrently with new computations.
        # The driver cancels this worker when the recorded task cutoff fires.
        if self.limit == (epoch, self.callbacks, self.adopted, self.sends):
            await asyncio.Future()
        return self.expired_epoch == epoch

    async def before_attempt(self, revision: int, index: int) -> None:
        # The old draft can be denied while a prior proposal is validated.
        # An uninvoked repair has no simulated transport to await that progress.
        if (revision, index) in self.before_entry:
            await self.observe_denial()

    async def observe_denial(self, through_ns: int | None = None) -> None:
        # The old draft may already have been denied and execution released
        # before a later repair starts, even when that repair never enters.
        if not self.denial or self.denial["arrived_ns"] is None:
            return
        if through_ns is not None and self.denial["arrived_ns"] > through_ns:
            return
        for point in self.points:
            if point.name == "publication.denied":
                await point.arrived.wait()
                if self.denial_release and (
                    through_ns is None or self.denial_release["mono_ns"] <= through_ns
                ):
                    await self.observed(self.denial_release)
                return
        raise ProviderError("REPLAY_MISMATCH")

    async def during_validation(self, revision: int, index: int) -> bool:
        if (revision, index) in self.read_first:
            # This validation was still pending when a read interrupted
            # planning at the shared cutoff. Await that actual interruption.
            await asyncio.Future()
        callbacks, adopted, step = self.validation[revision, index]
        await self.after(callbacks, adopted)
        if step:
            await self.observed(step)
        await self.observe_denial()
        return (revision, index) in self.previous_first

    async def __call__(self, event: str, fields: dict) -> None:
        if event == "attempt.timed_out":
            self.closed.add(self.attempts[fields["attempt_id"]])
        self._advance(event)
        if (
            event == "publication.denied"
            and self.denial
            and self.denial["arrived_ns"] is None
        ):
            # The file worker committed the denial but was cancelled before
            # notifying the driver. The durable decision is still audited.
            await asyncio.Future()
        await super().__call__(event, fields)
        if event == "tool.sent":
            await self.before_receipt(fields["attempt_id"], event)
        if event in {"node.adopted", "publication"} and self.interruptions:
            await self._wait_for_interruption(event)
        if event == "planner.completed":
            key = fields["through_rev"], fields["retry_index"]
            if key in self.planner_receipts:
                await self._after_work(self.planner_receipts[key])
                self._advance("planner.received")
            # If the held planner and the live read hit the same task limit,
            # arm the observed read timer before the planner wakes the driver.
            while self.shared_cutoff.get(key) in self.witness:
                self.changed.clear()
                await self.changed.wait()

    async def after(self, count: int, adopted: int = 0) -> None:
        await self._after_work({"callback.received": count, "node.adopted": adopted})

    async def observed(self, step: dict) -> None:
        # A callback may have arrived without the driver ever consuming its
        # watch. A recorded normal release must also happen in the new run.
        for point in self.points:
            if point.name == step["event"] and point.match == step["match"]:
                if step["type"] == "milestone":
                    await point.consumed.wait()
                elif point.hold:
                    await point.opened.wait()
                else:
                    continue
                return
        raise ProviderError("REPLAY_MISMATCH")


class Playback(RecordedPlanner):
    """Never construct live transports or sleep for simulated provider durations."""

    def __init__(self, previous: dict):
        start = previous["prefix_requests"]
        self.records = previous["requests"][start:]
        super().__init__(self.records)
        self.timeline = _Timeline(previous)
        callbacks = 0
        self.release = {}
        self.progress: dict[str, dict] = {}
        self.driver_first: set[str] = set()
        late = {r["call_id"] for r in self.records if r.get("run_timeout_phase")}
        expired = False
        for event in previous["events"]:
            if event["type"] == "result.received" and event["effect_class"] == "read":
                callbacks += 1
            elif event["type"] in {
                "model.first_token",
                "model.completed",
                "model.cancelled",
            }:
                self.release[event["call_id"], event["type"]] = callbacks
                if event["type"] == "model.cancelled" and expired:
                    self.driver_first.add(event["call_id"])
                if event.get("deadline_error") == "RUN_TIMEOUT" or (
                    event["type"] == "model.completed" and event["call_id"] in late
                ):
                    # Recreate only actual, verified progress during this call.
                    for step in previous["schedule"]:
                        if (
                            step["type"] in {"release", "milestone"}
                            and event["started_ns"]
                            <= step["mono_ns"]
                            <= event["mono_ns"]
                        ):
                            self.progress[event["call_id"]] = step
            elif event["type"] == "run.failed" and event["reason"] == "RUN_TIMEOUT":
                expired = event.get("request_id") is None
        starts = [e for e in previous["events"] if e["type"] == "model.started"][start:]
        if starts:
            self.model, self.provider = starts[0]["model"], starts[0]["provider"]

    def recorded_deadline(
        self, snapshot: dict, revisions: list[dict], budget: dict
    ) -> RecordedDeadline | None:
        record = super().recorded_deadline(snapshot, revisions, budget)
        if (
            record
            and record.phase == "pending"
            and self.records[-self.remaining]["call_id"] in self.driver_first
        ):
            return replace(record, driver_first=True)
        return record

    async def propose_with_telemetry(
        self,
        snapshot: dict,
        revisions: list[dict],
        budget: dict,
        *,
        telemetry: Telemetry,
    ) -> dict | InvalidOutput:
        if not self.remaining:
            raise ProviderError("REPLAY_MISMATCH")
        row = self.records[-self.remaining]
        call = row["call_id"]
        if (call, "model.first_token") in self.release:
            await self.timeline.after(self.release[call, "model.first_token"])
            telemetry.first_token()
        await self.timeline.after(self.release[call, "model.completed"])
        if step := self.progress.get(call):
            await self.timeline.observed(step)
        expired = row.get("deadline_error") == "RUN_TIMEOUT" or row.get(
            "run_timeout_phase"
        ) in {
            "model.completed",
            "model.failed",
            "parse",
            "planner.completed",
            "planner.received",
        }
        await self.timeline.observe_denial(None if expired else row["completed_ns"])
        # Telemetry accepts only the public measurement fields. These new timing
        # samples are never written over, or billed as, the original interaction.
        telemetry.usage(**row)
        return await super().propose(snapshot, revisions, budget)


def workbook(path: Path) -> dict:
    """Read actual stored types and formats. ZIP flags and timestamps are irrelevant."""
    book = load_workbook(path, read_only=True, data_only=False, keep_links=False)
    try:
        return {
            sheet.title: [
                [[cell.value, cell.data_type, cell.number_format] for cell in row]
                for row in sheet.iter_rows()
            ]
            for sheet in book
        }
    finally:
        book.close()


def _late_timeout(rows: list[dict], denial: dict) -> bool:
    """Both timers expired. Only the current model's timeout can change state."""
    if len(rows) < 3:
        return False
    cancelled, completed, failed = rows[-3:]
    return (
        denial["reason"] == "STALE_CONTEXT"
        and denial["failure"] == "RUN_TIMEOUT"
        and cancelled["type"] == "model.cancelled"
        and cancelled["error_code"] == "MODEL_CANCELLED"
        and completed["type"] == "model.completed"
        and cancelled["call_id"] == completed["call_id"]
        and failed["type"] == "run.failed"
        and failed["reason"] == "RUN_TIMEOUT"
        and failed["request_id"] == completed["request_id"] == cancelled["request_id"]
        and denial["epoch"] == failed["epoch"] == completed["epoch"] + 1
        and cancelled["epoch"] == completed["epoch"]
    )


def _retired(rows: list[dict], row: dict) -> bool:
    """A callback from a retired identity, after adoption of a newer generation."""
    if not rows or rows[-1]["type"] != "result.received":
        return False
    receipt = rows[-1]
    # The observer inserts the service callback immediately *before* receipt.
    # Preserve their order and never move a group with missing or mixed evidence.
    if "event_seq" in row and (
        len(rows) < 2
        or rows[-2]["type"] != "callback.delivered"
        or rows[-2]["event_seq"] != receipt["event_seq"]
        or any(
            rows[-2][k] != receipt[k]
            for k in ("attempt_id", "action_id", "generation", "artifact_digest")
        )
    ):
        return False
    return (
        row["reason"] == "STALE_INPUT"
        and all(
            receipt[k] == row[k]
            for k in ("attempt_id", "action_id", "completion_id", "received_seq")
        )
        and row["adopted_into"] is None
        and row["permit_epoch"] < row["epoch"]
        and any(
            old["type"] == "result.adopted"
            and old["node_id"] == row["node_id"]
            and old["generation"] > row["generation"]
            and old["adopted_into"] == row["plan_version"]
            and old["attempt_id"] != row["attempt_id"]
            for old in rows
        )
    )


def _ordered(rows: list[dict]) -> list[dict]:
    """A rejected, already revoked draft has no effect on independent new work.

    Its worker can finish on either side of plan installation. Anchor only that
    rejection at the revoking control, preserving all intervening effect boundaries.
    """
    ordered = []
    revoked = {}
    cuts = {}
    for pos, row in enumerate(rows):
        kind = row["type"]
        if kind == "failure.denied" and _late_timeout(ordered, row):
            ordered.insert(len(ordered) - 3, {**row, "epoch": ordered[-3]["epoch"]})
            continue
        if kind == "publication.staged":
            revoked[row["artifact_id"]] = row
        if kind in {
            "control.accepted",
            "publication",
            "write.sent",
            "effect.applied",
            "action.ready",
            "dispatch.prepared",
            "tool.sent",
            "callback.delivered",
            "result.received",
            "result.adopted",
            "node.adopted",
        }:
            cuts = {}
            if kind == "control.accepted":
                cuts = {
                    k: (len(ordered) + 1, row)
                    for k, old in revoked.items()
                    if old["permit_epoch"] < row["epoch"]
                }
        if (
            kind == "publication.denied"
            and row["reason"] == "STALE_EPOCH"
            and row["artifact_id"] in cuts
        ):
            old = revoked[row["artifact_id"]]
            if (
                row["permit_epoch"] == old["permit_epoch"]
                and row["action_id"] == old["action_id"]
                and all(
                    row[k] == rows[pos - 1].get(k) for k in ("epoch", "plan_version")
                )
            ):
                index, control = cuts.pop(row["artifact_id"])
                ordered.insert(
                    index,
                    {
                        **row,
                        "epoch": control["epoch"],
                        "plan_version": control["plan_version"],
                    },
                )
                continue
        # A superseded reply is validated on another thread. Validation
        # and rejection can commute with pure computations only.
        if (
            kind == "plan.rejected"
            and row["reason"] == "STALE_PLAN"
            and type(row.get("request_epoch")) is int
            and row["request_epoch"] < row["epoch"]
            and ordered
            and ordered[-1]["type"]
            in {"graph.compiled", "planner.invalid", "planner.clarify"}
            and all(
                ordered[-1][k] == row[k]
                for k in ("request_id", "request_epoch", "through_rev", "epoch")
            )
        ):
            pair = [ordered.pop(), row]
        elif kind == "graph.callback_repeated" and any(
            old["type"] == "result.adopted"
            and all(
                old.get(k) == row.get(k)
                for k in ("attempt_id", "completion_id", "artifact_digest")
            )
            for old in ordered
        ):
            # Once the same completion has been adopted, a verified duplicate
            # is inert. Keep it strictly between the same surrounding callbacks.
            pair = [row]
            if (
                ordered[-1].get("duplicate")
                and ordered[-1]["type"] == "callback.delivered"
            ):
                pair.insert(0, ordered.pop())
        elif kind == "result.quarantined" and _retired(ordered, row):
            start = len(ordered) - (2 if "event_seq" in row else 1)
            pair = ordered[start:] + [row]
            del ordered[start:]
        else:
            ordered.append(row)
            continue
        index = len(ordered)
        while index:
            event = ordered[index - 1]
            private_permit = (
                kind == "result.quarantined"
                and event["type"] == "action.ready"
                and event["permit"]["effect_class"] == "publish"
            )
            if (
                not private_permit
                and event.get("permit", event).get("effect_class") != "compute"
            ):
                break
            index -= 1
        ordered[index:index] = pair
    return ordered


_TIMES = {
    "ts_utc",
    "timer_started_ns",
    "timer_deadline_ns",
    "timer_observed_ns",
    "mono_ns",
    "clock_id",
    "t_accept",
    "t_accept_upper",
    "t_in",
    "elapsed_ms",
    "queue_ms",
    "deadline_ns",
    "delivery_wait_ns",
}
_PHASES = {
    "started_ns",
    "invoked_ns",
    "returned_ns",
    "first_token_ns",
    "structured_ns",
    "validated_ns",
    "completed_ns",
    "delivered_ns",
    "arrived_ns",
    "released_ns",
    "passed_ns",
    "cancelled_ns",
}
_SEQ = {"seq", "event_seq", "received_seq", "dispatch_seq", "accepted_seq"}


class _Canonical:
    def __init__(self, run: dict):
        self.events = _ordered(run["events"])
        self.order = {e["seq"]: i for i, e in enumerate(self.events, 1)}
        self.books = {}
        self.invalid = {r["error_code"] for r in run["requests"] if r.get("errors")}
        for e in self.events:
            if e["type"] == "publication.staged":
                raw = e["sha256"]
                self.books[raw] = digest(
                    workbook(Path(run["artifacts"]) / relative_path(raw))
                )
        self.names = _Names()

    def clean(self, data, field: str = ""):
        if isinstance(data, list):
            return [self.clean(v) for v in data]
        if isinstance(data, dict):
            obj = {k: self.clean(v, k) for k, v in data.items()}
            if data.get("reason") in self.invalid and "proposed" in data:
                # A replay-only validation surrogate has the exact public error
                # and path, not the original validator's translated UI message.
                obj["proposed"] = data["reason"]
            return obj
        if field in _PHASES or field in _TIMES:
            return data is not None
        if field in _SEQ and type(data) is int:
            return self.order.get(data, data)
        if field == "path" and isinstance(data, str):
            for raw, content in self.books.items():
                data = data.replace(raw, content)
        if isinstance(data, str):
            return self.books.get(data, data)
        return data

    def hash(self, value: object) -> str:
        return digest(self.names.normalize(self.clean(value)))


def preparation_digest(proof: dict) -> str:
    """A failed neutral preparation has no verdict or published workbook."""
    canonical = _Canonical(proof)
    return canonical.hash(proof)


def digests(run: dict) -> dict:
    """Identity covers real event order, attempts, receipts, bindings and outcomes."""
    norm = _Canonical(run)
    observations = _ordered(run["observations"])
    score = run["score"]
    state = dict(run["state"])
    if "seq" in state:
        # This is the size of the observation window, not an event reference.
        state["event_count"] = state.pop("seq")
    return {
        "events": norm.hash(norm.events),
        "observations": norm.hash(
            [{k: v for k, v in row.items() if k != "seq"} for row in observations]
        ),
        "service": norm.hash(run["service"]),
        "requests": norm.hash([run["requests"], run["public_inputs"]]),
        "schedule": norm.hash([run["schedule"], run["barriers"], run["missing"]]),
        "state": norm.hash(state),
        "workbooks": [
            {
                "type": e["type"],
                "plan_version": e["plan_version"],
                "sha256": norm.books[e["sha256"]],
            }
            for e in norm.events
            if e["type"] in ("publication.staged", "publication")
        ],
        "verdict": digest(
            [
                score["triggered"],
                score["final_success"],
                score["strict_success"],
                [(v["code"], v["category"]) for v in score["violations"]],
            ]
        ),
    }
