"""Local experiment driver. The runtime never receives this module's schedules."""

import asyncio
import sqlite3
import time
from collections import deque
from copy import deepcopy
from dataclasses import asdict
from pathlib import Path

from streampilot.core import CoordinatorError
from streampilot.core.journal import TERMINAL, digest
from streampilot.execution.semantic import Planner
from streampilot.providers.replay import ReplayPlanner
from streampilot.runtime import Runtime

from . import _prefix


class Barrier:
    def __init__(self, name: str, match: dict, *, hold: bool):
        self.name, self.match = name, match
        self.arrived = asyncio.Event()
        self.unavailable = asyncio.Event()
        self.consumed = asyncio.Event()
        self.opened = asyncio.Event()
        self.detail: dict | None = None
        self.hold = hold
        self.arrived_ns: int | None = None
        self.released_ns: int | None = None
        self.passed_ns: int | None = None
        self.cancelled_ns: int | None = None
        self.cleanup = False
        if not hold:
            self.opened.set()

    async def wait(self) -> dict:
        await self.arrived.wait()
        return deepcopy(self.detail)

    def release(self, *, cleanup: bool = False) -> None:
        if not self.opened.is_set():
            self.released_ns = time.monotonic_ns()
            self.cleanup = cleanup
            self.opened.set()

    def evidence(self) -> dict:
        source = None
        if self.detail is not None:
            source = {
                key: self.detail[key]
                for key in (
                    "seq",
                    "action_id",
                    "attempt_id",
                    "completion_id",
                    "request_id",
                    "call_id",
                    "artifact_id",
                )
                if key in self.detail
            }
        return {
            "event": self.name,
            "match": self.match,
            "hold": self.hold,
            "arrived_ns": self.arrived_ns,
            "released_ns": self.released_ns,
            "passed_ns": self.passed_ns,
            "cancelled_ns": self.cancelled_ns,
            "source": source,
            "cleanup": self.cleanup,
        }


class Barriers:
    """One-shot semantic barriers, owned by the driver and never by a worker."""

    def __init__(self):
        self.points: list[Barrier] = []

    def hold(self, event: str, **match) -> Barrier:
        point = Barrier(event, match, hold=True)
        self.points.append(point)
        return point

    def watch(self, event: str, **match) -> Barrier:
        point = Barrier(event, match, hold=False)
        self.points.append(point)
        return point

    async def before_consume(self, point: Barrier) -> None:
        """Replay can defer a watch after arrival and before driver consumption."""

    def interrupted(self, point: Barrier) -> bool:
        """Did a recorded task cutoff interrupt consumption of this watch?"""
        return False

    async def __call__(self, event: str, fields: dict) -> None:
        arrived = []
        for point in self.points:
            if (
                event == "attempt.timed_out"
                and fields["reason"] == "READ_TIMEOUT"
                and point.name == "callback.received"
                and point.detail is None
                and all(fields.get(k) == v for k, v in point.match.items())
            ):
                point.unavailable.set()
            if (
                point.detail is None
                and point.name == event
                and all(fields.get(k) == v for k, v in point.match.items())
            ):
                point.arrived_ns = time.monotonic_ns()
                point.detail = deepcopy(fields)
                point.arrived.set()
                arrived.append(point)
        for point in arrived:
            try:
                await point.opened.wait()
            except asyncio.CancelledError:
                point.cancelled_ns = time.monotonic_ns()
                raise
            point.passed_ns = time.monotonic_ns()


def report_switch(position: str = "B", *, reverse: bool = False) -> dict:
    """Fixed user inputs and structured replies for the worked example."""

    def pair() -> dict:
        return {"display_years": [2024, 2025], "metrics": ["revenue", "gross_margin"]}

    final = {
        "display_years": [2025],
        "metrics": ["revenue", "gross_margin", "revenue_yoy"],
    }

    def add(symbol: str) -> dict:
        return {
            "op": "add_entity",
            "entity": symbol,
            "years": pair()["display_years"],
            "metrics": pair()["metrics"],
        }

    return {
        "steps": [
            {
                "text": "整理英伟达最近两个财年的营收、毛利率和出处，另列各公司最新年度营收的算术平均值。",
                "goal": {"entities": {"NVDA": pair()}},
                "changes": [add("NVDA")],
            },
            {
                "text": "加上 AMD，要求一样。",
                "goal": {"entities": {"NVDA": pair(), "AMD": pair()}},
                "changes": [add("AMD")],
            },
            {
                "text": "AMD 换成 Intel。英伟达只展示最近一年，并注明营收同比。",
                "goal": {"entities": {"NVDA": final, "INTC": pair()}},
                "changes": [
                    {
                        "op": "replace_entity",
                        "from": "AMD",
                        "to": "INTC",
                        "inherit": ["display_years", "metrics"],
                    },
                    {"op": "set_years", "entity": "NVDA", "years": [2025]},
                    {"op": "add_metric", "entity": "NVDA", "metric": "revenue_yoy"},
                ],
            },
        ],
        "position": position,
        "resource": "AMD-25",
        "warmup": {"verified": "NVDA-24", "held": "NVDA-25"},
        "reverse": reverse,
    }


async def observe(runtime: Runtime, run_id: str) -> list[dict]:
    """Join independent receipts and visible versions in durable serialization order."""
    log, _ = await _observe(runtime, run_id)
    return log


_WRITE_TEXT = (
    "node_id",
    "action_id",
    "input_hash",
    "operation_id",
    "before_hash",
    "after_hash",
    "expected_etag",
)


def _text(value: object) -> bool:
    return isinstance(value, str) and bool(value.strip())


def _permit_error(event: dict) -> str | None:
    """Identify damaged evidence before indexing or correlating a write."""
    permit = event.get("permit")
    if not isinstance(permit, dict):
        return "permit"
    action = event.get("action_id")
    if not _text(action) or action != permit.get("action_id"):
        return "action_id"
    if permit.get("effect_class") not in ("read", "compute", "write", "publish"):
        return "effect_class"
    if permit["effect_class"] != "write":
        return None
    for key in _WRITE_TEXT:
        if not _text(permit.get(key)):
            return key
    for key in ("epoch", "plan_version", "generation"):
        if type(permit.get(key)) is not int or permit[key] < 0:
            return key
    versions = permit.get("resource_versions")
    if not isinstance(versions, dict) or not all(
        _text(k) and _text(v) for k, v in versions.items()
    ):
        return "resource_versions"
    operation = permit.get("operation")
    if not isinstance(operation, dict):
        return "operation"
    if not _text(operation.get("target")):
        return "operation.target"
    for key in ("operation_id", "expected_etag"):
        if operation.get(key) != permit[key]:
            return f"operation.{key}"
    return None


def _write_identity(permit: dict, event: dict) -> dict:
    """Fields that the send event must independently confirm, even before apply."""
    expected = {
        k: permit[k]
        for k in (*_WRITE_TEXT, "generation", "resource_versions", "effect_class")
    }
    expected.update(
        permit_epoch=permit["epoch"],
        permit_plan_version=permit["plan_version"],
        dispatch_seq=event["seq"],
    )
    if "target" in event:
        expected["target"] = permit["operation"]["target"]
    return expected


async def _observe(runtime: Runtime, run_id: str) -> tuple[list[dict], list[dict]]:
    session = runtime.sessions[run_id]
    service = session.service
    log = []
    history = []

    def emit(row: dict) -> None:
        log.append({**row, "seq": len(log) + 1})

    def gap(expected: object, actual: object) -> None:
        emit({"type": "observation.error", "expected": expected, "actual": actual})

    try:
        history = service.history()
        records = deque(history)
        publications = {p["seq"]: p for p in runtime.core.publications(run_id)}
        deliveries = deque(service.writes.deliveries())
        commits = service.writes.commits()
        confirmed = {
            op["attempt_id"]: op
            for op in (await runtime.snapshot(run_id))["operations"]
            if op["confirmed_commit"]
        }
    except (sqlite3.Error, KeyError, TypeError, ValueError, OSError) as exc:
        gap("完整的独立业务存储", type(exc).__name__)
        emit({"type": "observation.end", "publications": None, "effects": None})
        return log, history
    total = len(publications)
    prepared: dict[str, int] = {}
    issued: dict[str, dict] = {}
    applied: dict[str, dict] = {}
    sent: dict[str, dict] = {}
    callbacks: dict[str, dict] = {}
    last_service: dict[str, int] = {}
    for event in await runtime.events(run_id):
        kind = event["type"]
        seq = event["seq"]
        if kind == "action.ready":
            if problem := _permit_error(event):
                gap("完整的已签发许可", {"event_seq": seq, "field": problem})
            elif event["permit"]["effect_class"] == "write":
                issued[event["action_id"]] = event["permit"]
        elif kind == "dispatch.prepared":
            if _text(event.get("attempt_id")):
                prepared[event["attempt_id"]] = event["mono_ns"]
            else:
                gap("交付准备须有尝试标识", seq)
        elif kind == "write.sent":
            row = deliveries.popleft() if deliveries else {}
            action = event.get("action_id")
            permit = issued.get(action) if _text(action) else None
            attempt = event.get("attempt_id")
            if not permit or not _text(attempt):
                gap("写入须有已签发的许可和尝试标识", seq)
                emit({**event, "event_seq": seq})
                continue
            identity = _write_identity(permit, event)
            declared = {k: event.get(k) for k in identity}
            if any(
                type(declared[k]) is not type(v) or declared[k] != v
                for k, v in identity.items()
            ):
                gap(identity, declared)
            expected = {**permit, "attempt_id": attempt, "dispatch_seq": seq}
            actual = {k: v for k, v in row.items() if k != "state"}
            expected_hash, actual_hash = digest(expected), digest(actual)
            if expected_hash != actual_hash:
                gap(expected_hash, actual_hash)
            elif row.get("state") == "APPLIED":
                required = {
                    "operation_id": permit["operation_id"],
                    "target": permit["operation"]["target"],
                    "before_hash": permit["before_hash"],
                    "after_hash": permit["after_hash"],
                    "before_etag": permit["expected_etag"],
                }
                if attempt in confirmed:
                    confirmation = confirmed[attempt]
                    required["server_commit_id"] = confirmation["confirmed_commit"]
                    receipt = confirmation.get("receipt") or {}
                    if receipt.get("server_commit_id") == required["server_commit_id"]:
                        required["etag"] = receipt.get("etag")
                applied[attempt] = required
            elif attempt in confirmed:
                gap("已对账确认的写入须有生效记录", attempt)
        elif kind == "control.accepted" and event["kind"] not in ("create", "revise"):
            event = {**event, "type": "control.state"}
        elif kind == "plan.installed" and seq in session.installations:
            actual = session.installations[seq]
            event = {
                **event,
                **{
                    k: actual[k]
                    for k in ("goal", "nodes", "metadata", "bindings", "retained_reads")
                },
            }
        elif kind == "node.adopted" and event["attempt_id"] in session.values:
            event = {**event, "value": session.values[event["attempt_id"]]}
        elif kind in ("tool.sent", "tool.verified", "graph.callback_repeated") or (
            kind == "result.received" and event["effect_class"] == "read"
        ):
            attempt = event["attempt_id"]
            callback = kind in ("result.received", "graph.callback_repeated")
            repeated = kind == "graph.callback_repeated"
            expected = "callback.delivered" if callback else kind
            if kind == "tool.sent":
                sent[attempt] = {
                    k: event[k]
                    for k in (
                        "attempt_id",
                        "action_id",
                        "resource",
                        "version",
                        "generation",
                        "input_hash",
                        "permit_epoch",
                        "permit_plan_version",
                        "node_id",
                        "dispatch_seq",
                        "background",
                    )
                    if k in event
                }
            required = {"type": expected, **sent.get(attempt, {})}
            if kind != "tool.sent":
                required["artifact_digest"] = event["artifact_digest"]
            if repeated:
                original = callbacks.get(attempt, {})
                if any(
                    original.get(k) != event[k]
                    for k in ("artifact_digest", "completion_id")
                ):
                    gap("先前已交付的相同结果", attempt)
            elif kind != "tool.sent":
                # A coordinator event and a receipt must both refer to the
                # actual original handoff, even across later plan changes.
                if any(
                    event.get(k) != v
                    for k, v in required.items()
                    if k not in {"type", "dispatch_seq"}
                ):
                    gap(required, event)
                if callback:
                    callbacks[attempt] = event
            row = records.popleft() if records else None
            if kind == "tool.sent" and row and type(row.get("timer_started_ns")) is int:
                required["timer_started_ns"] = row["timer_started_ns"]
            if (
                row is None
                or row.keys() - {"mono_ns"} != required.keys()
                or any(
                    type(row[k]) is not type(v) or row[k] != v
                    for k, v in required.items()
                )
            ):
                gap(required, row)
                if row is None or row["type"] != expected:
                    continue
            clock = event["clock_id"]
            earliest = max(prepared.get(attempt, 0), last_service.get(clock, 0))
            if repeated and original.get("clock_id") == clock:
                earliest = max(earliest, original["mono_ns"])
            if (
                type(row.get("mono_ns")) is not int
                or not earliest <= row["mono_ns"] <= event["mono_ns"]
            ):
                gap(
                    {"min_ns": earliest, "max_ns": event["mono_ns"]}, row.get("mono_ns")
                )
            else:
                last_service[clock] = row["mono_ns"]
            if callback:
                emit(
                    {
                        **row,
                        "clock_id": clock,
                        "event_seq": seq,
                        **({"duplicate": True} if repeated else {}),
                    }
                )
            else:
                event = {**event, **row}
        elif kind == "publication":
            row = publications.pop(seq, None)
            if row is None:
                gap(event, None)
                continue
            if any(
                row.get(k) != event[k]
                for k in (
                    "head_id",
                    "permit_epoch",
                    "through_rev",
                    "sha256",
                    "artifact_id",
                    "previous_head",
                    "plan_version",
                )
            ):
                gap(event, row)
            event = {**event, **row}
        emit({**event, "event_seq": seq})
    for row in (*records, *publications.values()):
        gap("两侧唯一匹配的记录", row)
    for row in deliveries:
        gap("写入须有唯一、真实的交付", row.get("attempt_id"))
    for row in commits:
        expected = applied.pop(row["attempt_id"], None)
        if (
            not expected
            or not row["server_commit_id"]
            or any(row.get(k) != v for k, v in expected.items())
        ):
            gap(expected or "已交付并生效的操作", row)
        emit({**row, "type": "effect.applied"})
    for attempt in applied:
        gap("已生效交付须有实际提交号", attempt)
    emit({"type": "observation.end", "publications": total, "effects": len(commits)})
    return log, history


class _Missing(Exception):
    def __init__(self, reason: str, *, revision: int | None = None):
        super().__init__(reason)
        self.revision = revision


class _Experiment:
    def __init__(
        self,
        runtime: Runtime,
        barriers: Barriers,
        scenario: dict,
        replay: ReplayPlanner | None,
    ):
        self.rt = runtime
        self.barriers = barriers
        self.case = scenario
        self.replay = replay
        self.schedule: list[dict] = []
        self.missing: list[dict] = []
        self.run = ""
        self.pending: Barrier | None = None
        self.timer: asyncio.Timeout | None = None
        self.prefix: dict | None = None
        self.prefix_requests = 0

    async def message(self, revision: int, policy: str = "") -> None:
        step = self.case["steps"][revision - 1]
        if self.replay is not None:
            self.replay.supply(step)
        key = f"m{revision}"
        if revision == 1:
            receipt = await self.rt.create(
                {
                    "goal_text": step["text"],
                    "client_event_id": key,
                    "policy": policy,
                    "fixture_id": self.rt.fixture["fixture"],
                }
            )
            self.run = receipt["run_id"]
            if self.timer is not None:
                self.rt.sessions[self.run].planning.driver_timer = self.timer
        else:
            command = {"kind": "revise", "client_event_id": key, "text": step["text"]}
            try:
                if update := step.get("update"):
                    receipt = await self.rt.edit(self.run, update, command=command)
                else:
                    receipt = await self.rt.submit(self.run, command)
            except CoordinatorError as error:
                # A watched send permits the scheduler to run on, including
                # exhausting its quota before this control can be accepted.
                if (error.status_code, error.code, error.run_id) != (
                    409,
                    "TERMINAL",
                    self.run,
                ):
                    raise
                state = await self.rt.snapshot(self.run)
                if (
                    state["status"] not in TERMINAL
                    or state["accepted_rev"] != revision - 1
                ):
                    raise
                raise _Missing("TERMINAL_BEFORE_REVISION", revision=revision) from error
        self.schedule.append(
            {
                "type": "accepted",
                "text": step["text"],
                "update": step.get("update"),
                **receipt,
            }
        )
        if revision == 2 and (different := self.case.get("duplicate_command")):
            same = await self.rt.submit(self.run, command)
            if same != receipt:
                raise _Missing("DUPLICATE_RECEIPT_CHANGED")
            self.schedule.append(
                {"type": "duplicate", "code": "REPLAYED", "receipt": same}
            )
            try:
                await self.rt.submit(self.run, {**command, "text": different})
            except CoordinatorError as error:
                if error.code != "IDEMPOTENCY_CONFLICT":
                    raise
                self.schedule.append(
                    {
                        "type": "duplicate",
                        "code": error.code,
                        "status": error.status_code,
                    }
                )
            else:
                raise _Missing("DUPLICATE_NOT_REJECTED")

    def verify_target(self, plan: dict, point: Barrier, key: str) -> None:
        # A wrong plan cannot trigger this intervention. Never pick a different read.
        initial = self.rt.sessions[self.run].installations[plan["seq"]]
        read = next((n for n in initial["nodes"] if n.get("resource") == key), None)
        if not read:
            self.pending = point
            raise _Missing("TRIGGER_NOT_IN_PLAN")
        if point.name != "publication.staged" and (
            read["node_id"] in initial["bindings"]
            or any(
                a["node_id"] == read["node_id"]
                and a["generation"] == read["generation"]
                and a["input_hash"] == read["input_hash"]
                for a in initial["inflight"]
            )
        ):
            self.pending = point
            raise _Missing("TRIGGER_ALREADY_SATISFIED")

    async def require(self, point: Barrier) -> dict:
        self.pending = point
        stop = asyncio.create_task(self.rt.wait(self.run))
        arrival = asyncio.create_task(point.wait())
        waiting = [stop, arrival]
        if point.name == "callback.received":
            waiting.append(asyncio.create_task(point.unavailable.wait()))
        try:
            await asyncio.wait(waiting, return_when=asyncio.FIRST_COMPLETED)
            if (
                point.detail is None
                and point.name == "plan.rejected"
                and (await self.rt.snapshot(self.run))["freeze_reason"]
                == "READ_TIMEOUT"
            ):
                # This superseded planner has already returned its response
                # and been released. Let validation and rejection finish even
                # when a newer, unrelated read exhausts its own shorter limit.
                await point.wait()
            if point.detail is None:
                if point.unavailable.is_set():
                    if not self.barriers.interrupted(point):
                        raise _Missing("READ_TIMEOUT")
                    # The retired read cannot call back. Wait only for the
                    # actual run to end, including a new local failure.
                    await stop
                raise _Missing("EARLY_EXIT")
            await self.barriers.before_consume(point)
            data = point.detail
            self.schedule.append(
                {
                    "type": "milestone",
                    "event": point.name,
                    "match": point.match,
                    "detail": data,
                    "mono_ns": self.rt.clock(),
                }
            )
            self.pending = None
            point.consumed.set()
            return data
        finally:
            for task in waiting:
                task.cancel()

    def release(self, point: Barrier) -> None:
        self.schedule.append(
            {
                "type": "release",
                "event": point.name,
                "match": point.match,
                "mono_ns": self.rt.clock(),
            }
        )
        point.release()

    async def inject(
        self, policy: str, *, reference: dict | None = None, freeze: bool = False
    ) -> None:
        b = self.barriers
        if len(self.case["steps"]) == 1:
            await self.message(1, policy)
            return
        rev = 2 if "warmup" in self.case else 1
        key = self.case["resource"]
        held = []

        def late(revision: int, resource: str) -> Barrier:
            match = {"through_rev": revision, "resource": resource}
            point = b.hold("callback.ready", **match)
            held.append((point, b.watch("callback.received", **match)))
            return point

        position = self.case["position"]
        baseline = b.watch("plan.installed", through_rev=rev)
        if repeat := self.case.get("duplicate_callback"):
            duplicate_plan = b.watch("plan.installed", through_rev=rev + 1)
            original = b.watch(
                "callback.received", through_rev=rev + 1, resource=repeat
            )
            before_publish = b.hold("publication.staged", through_rev=rev + 1)
        if position == "A":
            trigger = b.hold("read.ready", through_rev=rev, resource=key)
        elif position == "B":
            trigger = b.watch("tool.sent", through_rev=rev, resource=key)
            late(rev, key)
        elif position == "C":
            trigger = b.hold("publication.staged", through_rev=rev)
        else:
            raise ValueError("注入位置须为 A、B 或 C")
        if rev == 2:
            warmup = self.case["warmup"]
            initial_plan = b.watch("plan.installed", through_rev=1)
            first = b.hold("tool.verified", through_rev=1, resource=warmup["verified"])
            active = b.watch("tool.sent", through_rev=1, resource=warmup["held"])
            late(1, warmup["held"])
        if self.case.get("coalesced"):
            started = b.watch("planner.started", through_rev=rev + 1)
            delivery = b.hold("planner.completed", through_rev=rev + 1)
            installed = b.watch("plan.installed", through_rev=rev + 2)
            rejected = b.watch("plan.rejected", through_rev=rev + 1)
        await self.message(1, policy)
        if rev == 2:
            initial = await self.require(initial_plan)
            self.verify_target(initial, active, warmup["held"])
            self.verify_target(initial, first, warmup["verified"])
            await self.require(active)
            await self.require(first)
            await self.message(2)
            self.release(first)
            if position == "C":
                self.release(held.pop()[0])
        self.verify_target(await self.require(baseline), trigger, key)
        detail = await self.require(trigger)
        if position == "C" and key not in detail["read_versions"]:
            raise _Missing("RESOURCE_NOT_IN_DRAFT")
        if freeze or reference is not None:
            for callback, _ in held:
                await self.require(callback)
            self.prefix = await _prefix.capture(
                self.rt,
                self.run,
                position=position,
                resource=key,
                detail=detail,
                held=[p.match for p, _ in held],
                reverse=self.case.get("reverse", False),
            )
            self.prefix_requests = len(self.rt.requests(self.run))
            if freeze:
                return
            _prefix.check(reference, self.prefix)
            self.rt.sessions[self.run].begin_measurement()
            self.schedule.append(
                {
                    "type": "prefix.restored",
                    "digest": self.prefix["digest"],
                    "mono_ns": self.rt.clock(),
                    "seq": (await self.rt.snapshot(self.run))["seq"],
                }
            )
            if self.rt.planner is not self.replay:
                self.replay = None
        if position == "C":
            # A revoked draft is checked by a worker thread. Let the new
            # control and installation proceed, but start no new execution
            # before the actual old publication denial. Apply to every arm.
            execute = b.hold("plan.installed", through_rev=len(self.case["steps"]))
            denial = b.watch("publication.denied", action_id=detail["action_id"])
        await self.message(rev + 1)
        if self.case.get("coalesced"):
            await self.require(started)
            # The first response has finished inference. Hold only delivery,
            # so a single model slot is free to serve the combined revision.
            await self.require(delivery)
            await self.message(rev + 2)
            latest = await self.require(installed)
            self.release(delivery)
            stale = await self.require(rejected)
            if stale["seq"] <= latest["seq"] or delivery.detail is None:
                self.pending = delivery
                raise _Missing("LATE_PROPOSAL_NOT_DELIVERED")
        if position != "B":
            self.release(trigger)
        if position == "C":
            # A planner can already be waiting for the user. Its terminal
            # signal does not imply that the old file worker has drained.
            await denial.wait()
            await b.before_consume(denial)
            self.release(execute)
        if self.case.get("reverse"):
            held.reverse()
        for point, received in held:
            self.release(point)
            try:
                await self.require(received)
            except _Missing as exc:
                if str(exc) != "READ_TIMEOUT" or not received.unavailable.is_set():
                    raise
                # The superseded transport can never deliver. Other held
                # callbacks still need their own actual release and receipt.
                self.pending = None
                self.missing.append(
                    {
                        "reason": "READ_TIMEOUT",
                        "event": received.name,
                        "match": received.match,
                    }
                )
        if repeat:
            self.verify_target(await self.require(duplicate_plan), original, repeat)
            first_result = await self.require(original)
            second = await self.rt.redeliver(self.run, first_result["attempt_id"])
            if second["completion_id"] != first_result["completion_id"]:
                raise _Missing("DUPLICATE_CALLBACK_CHANGED")
            self.schedule.append(
                {
                    "type": "redelivery",
                    "attempt_id": first_result["attempt_id"],
                    "completion_id": second["completion_id"],
                }
            )
            self.release(before_publish)

    async def collect(self, mode: str, *, drained: bool = False) -> dict:
        rt = self.rt
        run = self.run
        session = rt.sessions[run]
        if not drained:
            await session.settle(final=True)
        requests = rt.requests(run)
        log, service = await _observe(rt, run)
        # A revoked worker may settle after the terminal business event.
        # Close the observation window only after joining and auditing it.
        events = await rt.events(run)
        log[-1].update(clock_id=events[-1]["clock_id"], mono_ns=rt.clock())
        return {
            "limits": asdict(session.budget.limits),
            "public_inputs": [
                {k: r[k] for k in ("snapshot", "revisions", "budget")} for r in requests
            ],
            "mode": mode,
            "prefix": self.prefix,
            # A timed-out reconstruction has no measured calls, even if the
            # neutral replay made requests before reaching the prefix barrier.
            "prefix_requests": len(requests)
            if session.neutral
            else self.prefix_requests,
            "state": await rt.snapshot(run),
            "events": events,
            "observations": log,
            "artifacts": rt.artifact_root(run),
            "service": service,
            "barriers": [point.evidence() for point in self.barriers.points],
            "schedule": self.schedule,
            "missing": self.missing,
            "requests": requests,
        }


class _PreparationReadFailure(_Missing):
    def __init__(self, reason: str, evidence: dict):
        super().__init__(reason)
        self.evidence = evidence


async def prepare_prefix(
    root: Path,
    fixture: dict,
    scenario: dict,
    *,
    timeout_s: float = 180,
    model_timeout_s: float = 30,
    read_timeout_s: float = 15,
    max_requests: int = 12,
    max_tools: int = 40,
    barriers: Barriers | None = None,
) -> dict:
    """Execute one neutral full/async reference up to the exact pre-command boundary."""
    if len(scenario["steps"]) < 2:
        raise ValueError("同状态比较必须有实际修改的注入点")
    if (Path(root) / "state.sqlite3").exists():
        raise ValueError("场景须使用独立的新运行目录")
    barriers, replay = barriers or Barriers(), ReplayPlanner()
    async with Runtime(
        root,
        fixture,
        planner=replay,
        checkpoint=barriers,
        deadline_ns=time.monotonic_ns() + int(timeout_s * 1e9),
        model_timeout_s=model_timeout_s,
        read_timeout_s=read_timeout_s,
        max_requests=max_requests,
        max_tools=max_tools,
    ) as rt:
        exp = _Experiment(rt, barriers, scenario, replay)
        try:
            async with asyncio.timeout(timeout_s) as exp.timer:
                await exp.inject("full_async", freeze=True)
        except (TimeoutError, _Missing, _prefix.Inactive) as exc:
            if not exp.run:
                raise
            rt.sessions[exp.run].planning.driver_timer = None
            state = await rt.snapshot(exp.run)
            if state["status"] in {"RUNNING", "REPLANNING"} and isinstance(
                exc, TimeoutError
            ):
                rt.core.fail(state, "RUN_TIMEOUT")
                state = await rt.snapshot(exp.run)
            reason = state["freeze_reason"]
            if reason not in {"READ_TIMEOUT", "RUN_TIMEOUT"} or not (
                state["inflight"]
                or any(
                    e.get("effect_class") == "read"
                    and (
                        e["type"] == "attempt.timed_out"
                        or e.get("reason") in {"RUN_TIMEOUT", "EXPIRED"}
                    )
                    for e in await rt.events(exp.run)
                )
            ):
                raise
            point = exp.pending
            missing = reason if isinstance(exc, _prefix.Inactive) else str(exc)
            exp.missing.append(
                {
                    "reason": "TIMEOUT" if reason == "RUN_TIMEOUT" else missing,
                    "event": point.name if point else None,
                    "match": point.match if point else {},
                }
            )
            for point in barriers.points:
                point.release(cleanup=True)
            evidence = await exp.collect("same_state")
            evidence.pop("artifacts")
            evidence.update(
                timeout_s=timeout_s, prefix_requests=len(evidence["requests"])
            )
            raise _PreparationReadFailure(reason, evidence) from exc
        if exp.prefix is None:
            raise ValueError("未达到中立前缀边界")
        return exp.prefix


async def run_case(
    root: Path,
    fixture: dict,
    scenario: dict,
    *,
    policy: str = "patch_async",
    planner: Planner | None = None,
    timeout_s: float = 180,
    mode: str = "end_to_end",
    prefix: dict | None = None,
    model_timeout_s: float = 30,
    read_timeout_s: float = 15,
    max_requests: int = 12,
    max_tools: int = 40,
    barriers: Barriers | None = None,
) -> dict:
    """Drive one independent session. No private expectations enter this function."""
    if mode == "same_state" and len(scenario["steps"]) < 2:
        raise ValueError("同状态比较必须有实际修改的注入点")
    if mode not in {"end_to_end", "same_state"} or (mode == "same_state") != (
        prefix is not None
    ):
        raise ValueError("同状态比较须提供已冻结的中立前缀，端到端比较须独立启动")
    if (Path(root) / "state.sqlite3").exists():
        raise ValueError("场景须使用独立的新运行目录")
    barriers = barriers or Barriers()
    replay = ReplayPlanner() if planner is None or prefix is not None else None
    deadline = time.monotonic_ns() + int(timeout_s * 1e9)
    async with Runtime(
        root,
        fixture,
        planner=planner if planner is not None else replay,
        neutral=replay if prefix is not None else None,
        checkpoint=barriers,
        deadline_ns=deadline,
        model_timeout_s=model_timeout_s,
        read_timeout_s=read_timeout_s,
        max_requests=max_requests,
        max_tools=max_tools,
    ) as rt:
        exp = _Experiment(rt, barriers, scenario, replay)
        injected = drained = False
        try:
            async with asyncio.timeout(timeout_s) as exp.timer:
                await exp.inject(policy, reference=prefix)
                injected = True
                await rt.wait(exp.run)
                await rt.drain(exp.run)
                drained = True
        except (TimeoutError, _Missing) as exc:
            point = exp.pending
            # A recorded cancellation can precede the run failure. Interrupt
            # this driver now, but let that planner settle its own deadline.
            if (
                isinstance(exc, TimeoutError)
                and rt.sessions[exp.run].planning.cancelling_request
            ):
                state = await rt.wait(exp.run)
            else:
                state = await rt.snapshot(exp.run)
            if state["status"] in ("REPLANNING", "RUNNING"):
                rt.core.fail(
                    state,
                    "RUN_TIMEOUT"
                    if isinstance(exc, TimeoutError)
                    else "MISSING_TRIGGER",
                )
            # The runtime deadline and the outer driver timer can fire on
            # adjacent turns. A durable task timeout explains either wakeup.
            timed_out = isinstance(exc, TimeoutError) or (
                str(exc) == "EARLY_EXIT" and state["freeze_reason"] == "RUN_TIMEOUT"
            )
            missing = {
                "reason": "TIMEOUT" if timed_out else str(exc),
                "event": point.name if point else None,
                "match": point.match if point else {},
            }
            if isinstance(exc, _Missing) and exc.revision is not None:
                missing.update(
                    event="control.accepted",
                    match={"accepted_rev": exc.revision},
                    status=state["status"],
                    freeze_reason=state["freeze_reason"],
                )
            # A timeout after the final intervention is a real run failure
            # with no missing milestone, whichever timer observed it first.
            if not injected:
                exp.missing.append(missing)
        finally:
            if exp.run:
                rt.sessions[exp.run].planning.driver_timer = None
            for point in barriers.points:
                point.release(cleanup=True)
        return await exp.collect(mode, drained=drained)
