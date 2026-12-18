"""Planner boundary. Controls and permits never cross into the model adapter."""

import asyncio
import re
from abc import ABC, abstractmethod
from collections.abc import Callable
from copy import deepcopy
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from typing import Literal, Protocol

from streampilot.core import Coordinator
from streampilot.core.journal import digest, uid
from streampilot.planning import (
    Clarification,
    ProposalError,
    compile_plan,
    parse_proposal,
)
from streampilot.planning.catalog import Catalog
from streampilot.planning.intent import MESSAGES as INTENT_MESSAGES

from .limits import Budget
from .signals import Checkpoint, ReplayProgress


@dataclass(frozen=True)
class InvalidOutput:
    """A public rejection without adapter exception text or executable content."""

    code: str
    path: str
    structured: bool = False


@dataclass(frozen=True)
class RecordedDeadline:
    """A non-executable offline timeout, after matching the recorded input."""

    code: str | None
    phase: Literal["entry", "pending", "return"] | None
    driver_first: bool = False
    run_timeout_phase: str | None = None


@dataclass
class _Attempt:
    run: str
    info: dict
    entry: dict
    replay: RecordedDeadline | None = None


class OfflineDeadlines(ABC):
    """Only an offline recording can replay a timeout before provider entry."""

    @abstractmethod
    def recorded_deadline(
        self, snapshot: dict, revisions: list[dict], budget: dict
    ) -> RecordedDeadline | None: ...


class Planner(Protocol):
    async def propose(
        self, snapshot: dict, revisions: list[dict], budget: dict
    ) -> dict | str | bytes | InvalidOutput: ...


class ProviderError(Exception):
    """Typed, public failure. Never serialize vendor exception text."""

    def __init__(self, code: str):
        self.code = (
            code
            if code
            in {
                "MODEL_TIMEOUT",
                "RUN_TIMEOUT",
                "BUDGET_EXHAUSTED",
                "PROVIDER_ERROR",
                "PROFILE_MISMATCH",
                "REPLAY_MISMATCH",
                "RATE_LIMIT",
                "REQUEST_DENIED",
                "MODEL_MISMATCH",
                "MODEL_REFUSAL",
                "INCOMPLETE_RESPONSE",
                "OUTPUT_LIMIT",
                "PRICE_UNKNOWN",
                "USAGE_MISSING",
                "MODEL_UNAVAILABLE",
                "MODEL_CANCELLED",
            }
            else "PROVIDER_ERROR"
        )
        super().__init__(self.code)


def _identifier(value: object) -> str:
    if (
        isinstance(value, str)
        and re.fullmatch(r"[A-Za-z0-9._/@:+-]{1,160}", value)
        and not value.startswith("sk-")
    ):
        return value
    return "unknown"


class Telemetry:
    """Optional streaming adapter. Partial output is never collected here."""

    def __init__(self, clock: Callable[[], int]):
        self.clock = clock
        self.billing_scope: str | None = None
        self.queued_ns: int | None = None
        self.check_send: Callable[[], None] | None = None
        self.inflight = False
        # A stream can finish generating before its usage and [DONE] frames.
        # This is a local observation, not an engine cancellation receipt.
        self.stream_finished_ns: int | None = None
        self.fields: dict = {}
        self.on_token: Callable[[int], None] | None = None
        self._closed = False

    def close(self) -> None:
        self.on_token = None
        self.check_send = None
        self._closed = True

    def authorize_send(self) -> None:
        if self._closed:
            raise ProviderError("REQUEST_DENIED")
        if self.check_send:
            self.check_send()

    def first_token(self) -> None:
        if not self._closed and "first_token_ns" not in self.fields:
            self.fields["first_token_ns"] = at = self.clock()
            if self.on_token:
                self.on_token(at)

    def usage(self, **fields) -> None:
        if self._closed:
            return
        sent = fields.get("wire_sends")
        if type(sent) is int and sent in (0, 1):
            self.fields["wire_sends"] = sent
        for key in ("wire_hash", "wire_body_sha256"):
            wire = fields.get(key)
            if isinstance(wire, str) and re.fullmatch("[0-9a-f]{64}", wire):
                self.fields[key] = wire
        reservation = fields.get("reservation_id")
        if isinstance(reservation, str) and re.fullmatch("[0-9a-f]{32}", reservation):
            self.fields["reservation_id"] = reservation
        for name in (
            "model",
            "provider",
            "model_id",
            "revision",
            "price_version",
            "prompt_hash",
        ):
            if name in fields:
                self.fields[name] = _identifier(fields[name])
        if "token_usage" in fields and isinstance(fields["token_usage"], dict):
            allowed = {
                "input_tokens",
                "output_tokens",
                "prompt_tokens",
                "completion_tokens",
                "total_tokens",
                "cached_tokens",
                "reasoning_tokens",
            }
            self.fields["token_usage"] = {
                k: v
                for k, v in fields["token_usage"].items()
                if k in allowed and type(v) is int and v >= 0
            }
        for name in ("cost_usd", "cost", "cached_tokens", "queue_ms", "reserved_usd"):
            value = fields.get(name)
            if value is None:
                continue
            try:
                if Decimal(str(value)).is_finite() and 0 <= Decimal(str(value)):
                    self.fields[name] = (
                        str(value) if isinstance(value, Decimal) else value
                    )
            except (InvalidOperation, ValueError):
                continue


def public_request(snapshot: dict, headers: dict, strategy: str) -> dict:
    catalog = Catalog.observed(headers, snapshot["observation"])
    reports = [r for r in headers["reports"] if r["id"] in catalog.grants]
    names = {r["company"] for r in reports}
    return {
        "schema_version": 1,
        "plan_version": snapshot["plan_version"],
        "accepted_rev": snapshot["accepted_rev"],
        "applied_rev": snapshot["applied_rev"],
        "goal": snapshot["goal"],
        "as_of": catalog.as_of,
        "unit": catalog.unit,
        "catalog": reports,
        "aliases": {k: v for k, v in catalog.names.items() if v in names},
        "strategy": strategy,
        "validation_errors": [],
    }


# Authorization failures and ambiguous user choices cannot be fixed by a retry.
_REOBSERVE = {
    "AMBIGUOUS_SCOPE",
    "READ_DENIED",
    "RESOURCE_CHANGED",
    "INVALID_OBSERVATION",
    "MUTABLE_NOTES",
    "MUTABLE_SOURCE",
    "MISSING_SOURCE",
    "UNKNOWN_UNIT",
}


class _RunExpired(Exception):
    """A run deadline observed after the provider has settled."""


class Planning:
    def __init__(
        self,
        core: Coordinator,
        planner: Planner,
        clock: Callable[[], int],
        checkpoint: Checkpoint,
        budget: Budget,
        deadline_ns: int | None = None,
    ):
        self.core, self.planner, self.clock = core, planner, clock
        self.checkpoint, self.timeout = checkpoint, budget.limits.model_timeout_s
        self.budget, self.deadline = budget, deadline_ns
        self.requests: list[dict] = []
        self.transports: set[asyncio.Task] = set()
        self._active: dict[str, tuple[str, Telemetry]] = {}
        self._run_timers: dict[asyncio.Timeout, asyncio.Event] = {}
        self.driver_timer: asyncio.Timeout | None = None
        self.cancelling_request: str | None = None

    def inflight_models(self) -> tuple[tuple[str, str], ...]:
        """Only live HTTP handoffs count. Replayed usage is historical."""
        return tuple(
            (request, call)
            for call, (request, telemetry) in self._active.items()
            if telemetry.inflight
        )

    def _detach(self, task: asyncio.Task) -> None:
        # A transport can continue past cancellation. Its result has no path to install.
        self.transports.discard(task)
        if not task.cancelled():
            task.exception()

    def _remaining(self) -> float | None:
        return (
            None
            if self.deadline is None
            else max(0, self.deadline - self.clock()) / 1e9
        )

    def _expired(self) -> bool:
        return self._remaining() == 0

    def interrupt_planning(self) -> None:
        for timer in reversed(self._run_timers):
            if not timer.expired():
                timer.reschedule(0)

    def _expire_run(self, request_id: str, *, driver_first: bool = False) -> None:
        # A recorded absolute cutoff must interrupt the driver and older
        # deliveries just as the original clock did, without a wall-time delay.
        if not driver_first or self.driver_timer is None:
            self.cancelling_request = request_id
            self.interrupt_planning()
        if self.driver_timer is not None and not self.driver_timer.expired():
            self.driver_timer.reschedule(0)

    def _check_time(self, fields: dict, now: int, replay: str | None = None) -> None:
        # Both checks use the *same* absolute cutoffs. A synchronous provider or
        # SQLite commit can occupy the loop until after either timer was due.
        if (
            self.deadline is not None and now >= self.deadline
        ) or replay == "RUN_TIMEOUT":
            code = "RUN_TIMEOUT"
        elif (
            now - fields["started_ns"] >= int(self.timeout * 1e9)
            or replay == "MODEL_TIMEOUT"
        ):
            code = "MODEL_TIMEOUT"
        else:
            return
        fields["deadline_error"] = code
        if code == "RUN_TIMEOUT":
            self._expire_run(fields["request_id"])
        raise ProviderError(code) from None

    async def _invoke(
        self,
        attempt: _Attempt,
        telemetry: Telemetry,
        start: int,
        timer: asyncio.Timeout,
    ) -> object:
        run, info, fields = attempt.run, attempt.info, attempt.entry
        args = deepcopy((fields["snapshot"], fields["revisions"], fields["budget"]))
        streaming = getattr(self.planner, "propose_with_telemetry", None)
        method = streaming if streaming is not None else self.planner.propose
        kwargs = {"telemetry": telemetry} if streaming is not None else {}
        state = self.core.snapshot(run)
        if (
            state["epoch"] != fields["request_epoch"]
            or state["status"] != "REPLANNING"
            or state["freeze_reason"] == "CONTROL_FAILED"
        ):
            raise ProviderError("REQUEST_DENIED")
        if self._expired():
            raise ProviderError("RUN_TIMEOUT")
        # Reserve a durable logical slot exactly once. The transmission may
        # still be denied after commit. No yield before the provider handoff.
        self.core.record(run, "model.started", **info)
        fields.update(started_ns=start, invoked_ns=None, returned_ns=None)
        self.requests.append(fields)
        self.budget.requests += 1
        replay = attempt.replay = (
            self.planner.recorded_deadline(*args)
            if isinstance(self.planner, OfflineDeadlines)
            else None
        )
        entered = self.clock()
        self._check_time(
            fields, entered, replay.code if replay and replay.phase == "entry" else None
        )
        fields["invoked_ns"] = entered

        def check_send() -> None:
            state = self.core.snapshot(run)
            if (
                state["epoch"] != fields["request_epoch"]
                or state["status"] != "REPLANNING"
                or state["freeze_reason"] == "CONTROL_FAILED"
            ):
                raise ProviderError("REQUEST_DENIED")
            self._check_time(fields, self.clock())

        telemetry.check_send = check_send
        telemetry.billing_scope = digest(run)
        self._active[info["call_id"]] = info["request_id"], telemetry
        try:
            return await method(*args, **kwargs)
        except ProviderError as exc:
            if (
                replay
                and replay.code == "RUN_TIMEOUT"
                and replay.phase == "pending"
                and exc.code == "MODEL_CANCELLED"
            ):
                fields["deadline_error"] = replay.code
                self._expire_run(info["request_id"], driver_first=replay.driver_first)
                await asyncio.Future()
            raise
        finally:
            # Capture success and failure before logging, scheduling or parsing.
            # A detached task must never amend a settled cancellation receipt.
            returned = self.clock()
            self._active.pop(info["call_id"])
            telemetry.close()
            if "completed_ns" not in fields and not timer.expired():
                if replay is None or replay.phase in (None, "return"):
                    fields["returned_ns"] = returned
                timer.reschedule(None)
                self._check_time(fields, returned, replay.code if replay else None)

    async def _transport(self, attempt: _Attempt) -> object:
        run, info, entry = attempt.run, attempt.info, attempt.entry
        clock = self.clock
        telemetry = Telemetry(clock)

        def on_token(at: int) -> None:
            entry["first_token_ns"] = at
            self.core.record(run, "model.first_token", **info, first_token_ns=at)

        def cancelled() -> None:
            if "started_ns" in entry:
                entry["error_code"] = "MODEL_CANCELLED"
                if self._expired() or (run_limited and timer.expired()):
                    entry["deadline_error"] = "RUN_TIMEOUT"
                self.core.record(
                    run, "model.cancelled", **info, error_code="MODEL_CANCELLED"
                )

        telemetry.on_token = on_token
        if isinstance(self.checkpoint, ReplayProgress):
            await self.checkpoint.before_attempt(
                info["through_rev"], info["retry_index"]
            )
        start = clock()
        end = start + int(self.timeout * 1e9)
        run_limited = self.deadline is not None and self.deadline <= end
        if run_limited:
            end = self.deadline
        timer = asyncio.timeout(max(0, end - start) / 1e9)
        task = asyncio.create_task(self._invoke(attempt, telemetry, start, timer))
        self.transports.add(task)
        task.add_done_callback(self._detach)
        try:
            # Timeouts bound the inference, never a driver hold on completed delivery.
            async with timer:
                await asyncio.sleep(0)
                if entry.get("invoked_ns") is not None:
                    await self.checkpoint("planner.started", {**info, "run_id": run})
                try:
                    return await asyncio.shield(task)
                except ProposalError as exc:
                    # An adapter may decode its own reply. Deliver a typed rejection
                    # through the same checkpoints as a locally rejected response.
                    return InvalidOutput(exc.code, exc.path)
        except TimeoutError:
            task.cancel()
            if run_limited and timer.expired():
                cancelled()
                raise
            if timer.expired():
                entry["deadline_error"] = "MODEL_TIMEOUT"
            raise ProviderError("MODEL_TIMEOUT") from None
        except asyncio.CancelledError:
            if task.done() and (
                entry.get("deadline_error") == "RUN_TIMEOUT"
                or (
                    entry.get("returned_ns") is not None
                    and (
                        self._expired()
                        or (
                            attempt.replay
                            and attempt.replay.run_timeout_phase == "model.completed"
                        )
                    )
                )
            ):
                # Shield may still be forwarding an already settled reply.
                # A later task cutoff cannot cancel a completed transmission.
                raise ProviderError("RUN_TIMEOUT") from None
            if task.cancelled() and not asyncio.current_task().cancelling():
                raise ProviderError("MODEL_CANCELLED") from None
            task.cancel()
            cancelled()
            raise
        except ProviderError:
            raise
        except Exception as exc:
            raise ProviderError("PROVIDER_ERROR") from exc
        finally:
            telemetry.close()
            if "started_ns" in entry:
                end = clock()
                metrics = {
                    **telemetry.fields,
                    "started_ns": entry["started_ns"],
                    "invoked_ns": entry["invoked_ns"],
                    "returned_ns": entry["returned_ns"],
                    "deadline_ns": self.deadline,
                    "completed_ns": end,
                    "elapsed_ms": (end - entry["started_ns"]) / 1e6,
                }
                if "deadline_error" in entry:
                    metrics["deadline_error"] = entry["deadline_error"]
                entry.update(metrics)
                self.core.record(run, "model.completed", **{**info, **metrics})

    def _check_stage(self, attempt: _Attempt, phase: str) -> None:
        """A task cutoff after transport cannot rewrite the transport outcome."""
        entry, replay = attempt.entry, attempt.replay
        if (
            "completed_ns" not in entry
            or entry.get("deadline_error") == "RUN_TIMEOUT"
            or not (self._expired() or (replay and replay.run_timeout_phase == phase))
        ):
            return
        entry["run_timeout_phase"] = phase
        entry.setdefault("error_code", "RUN_TIMEOUT")
        self.core.record(
            attempt.run,
            "planner.timeout",
            **attempt.info,
            error_code="RUN_TIMEOUT",
            run_timeout_phase=phase,
        )
        # A stale request cannot own the global failure. Its driver will
        # close the current generation on the same absolute task deadline.
        stale = self.core.snapshot(attempt.run)["epoch"] != entry["request_epoch"]
        self._expire_run(entry["request_id"], driver_first=stale)
        raise _RunExpired

    async def _replay_validation(self, attempt: _Attempt) -> None:
        if isinstance(self.checkpoint, ReplayProgress):
            previous_first = await self.checkpoint.during_validation(
                attempt.info["through_rev"], attempt.info["retry_index"]
            )
            if previous_first:
                # An older held delivery observed this same cutoff first.
                # Await its real cancellation and stale-context decision.
                if len(self._run_timers) != 2:
                    raise ProviderError("REPLAY_MISMATCH")
                timer, done = next(iter(self._run_timers.items()))
                if not timer.expired():
                    timer.reschedule(0)
                await done.wait()
        self._check_stage(attempt, "validation")

    async def run(self, request: dict, headers: dict, policy: str) -> dict:
        # Only the transport has a per-call timeout. The absolute run limit also
        # bounds held delivery, repairs and validation, without changing the prompt.
        timer = asyncio.timeout(self._remaining())
        # Wake planners before their supervising driver. Otherwise the driver
        # can tear down an older delivery before its own timeout is observed.
        self._run_timers[timer] = asyncio.Event()
        try:
            async with timer:
                return await self._plan(request, headers, policy)
        except (TimeoutError, _RunExpired):
            return self.core.fail(request, "RUN_TIMEOUT")
        finally:
            self._run_timers.pop(timer).set()
            if self.cancelling_request == request["request_id"]:
                self.cancelling_request = None

    async def _plan(self, request: dict, headers: dict, policy: str) -> dict:
        c, run = self.core, request["run_id"]
        if not request["revisions"]:
            # A resume only revalidates committed intent, never asks for it a second time.
            proposal = {
                "schema_version": 1,
                "strategy": "replace",
                "goal": request["goal"],
                "base_plan_version": request["plan_version"],
                "through_rev": request["accepted_rev"],
            }
            try:
                candidate = await asyncio.to_thread(
                    compile_plan, request, proposal, headers, strategy="replace"
                )
            except ProposalError as exc:
                if self._expired():
                    return c.fail(request, "RUN_TIMEOUT")
                return c.wait_for_user(request, exc.code, question=str(exc))
            if self._expired():
                return c.fail(request, "RUN_TIMEOUT")
            return c.install(request, **candidate, retain_reads=policy == "filter_only")

        strategy = "patch" if policy.startswith("patch") else "replace"
        strategies = [strategy, strategy] + (["replace"] if strategy == "patch" else [])
        revisions = [
            {"revision": r["revision"], "text": r["text"]} for r in request["revisions"]
        ]
        errors = []
        for index, method in enumerate(strategies):
            if self._expired():
                return c.fail(request, "RUN_TIMEOUT")
            snapshot = public_request(request, headers, method)
            snapshot["validation_errors"] = errors
            budget = {
                **self.budget.remaining(),
                "retry_index": index,
                "timeout_s": self.timeout,
            }
            if not budget["remaining_requests"]:
                return c.fail(request, "REQUEST_BUDGET")
            inputs = {"snapshot": snapshot, "revisions": revisions, "budget": budget}
            info = {
                "request_id": request["request_id"],
                "request_epoch": request["epoch"],
                "call_id": uid(),
                "base_version": request["plan_version"],
                "through_rev": request["accepted_rev"],
                "model": _identifier(
                    getattr(self.planner, "model", type(self.planner).__name__)
                ),
                "provider": _identifier(getattr(self.planner, "provider", "custom")),
                "strategy": method,
                "fallback": index == 2,
                "validation_errors": errors,
                "prompt_hash": digest(inputs),
                "retry_index": index,
            }
            if getattr(self.planner, "routed", False):
                # Compute the hop before the durable reservation. Offline replay
                # repeats this decision without constructing a live adapter.
                from streampilot.providers import routing

                info.update(routing.assignment(snapshot, revisions, index))
            entry = {**info, **inputs}
            attempt = _Attempt(run, info, entry)
            try:
                raw = await self._transport(attempt)
                self._check_stage(attempt, "model.completed")
                invalid = None
                try:
                    if isinstance(raw, InvalidOutput):
                        if raw.structured:
                            entry["structured_ns"] = self.clock()
                        raise ProposalError(
                            raw.code,
                            raw.path,
                            INTENT_MESSAGES.get(raw.code, "模型提案未通过校验"),
                        )
                    proposal = parse_proposal(raw)
                    entry["structured_ns"] = self.clock()
                except ProposalError as problem:
                    invalid = problem
                self._check_stage(attempt, "parse")
                try:
                    await self.checkpoint("planner.completed", {**info, "run_id": run})
                except asyncio.CancelledError:
                    # The model slot has returned, but the reply was never delivered
                    # or validated. Retain phase and usage, never the raw answer.
                    entry.update(
                        error_code="DELIVERY_CANCELLED",
                        delivery_wait_ns=self.clock() - entry["completed_ns"],
                    )
                    raise
                if invalid and invalid.code == "DELIVERY_CANCELLED":
                    raise ProviderError("REPLAY_MISMATCH")
                self._check_stage(attempt, "planner.completed")
                received = self.clock()
                timing = {
                    "delivered_ns": received,
                    "delivery_wait_ns": received - entry["completed_ns"],
                }
                entry.update(timing)
                c.record(run, "planner.received", **info, **timing)
                self._check_stage(attempt, "planner.received")
                try:
                    if attempt.replay and attempt.replay.run_timeout_phase:
                        await self._replay_validation(attempt)
                    if invalid:
                        raise invalid
                    start = self.clock()
                    candidate = await asyncio.to_thread(
                        compile_plan, request, proposal, headers, strategy=method
                    )
                    if isinstance(self.checkpoint, ReplayProgress):
                        await self.checkpoint.validated(info["through_rev"], index)
                except asyncio.CancelledError:
                    self._check_stage(attempt, "validation")
                    raise
                self._check_stage(attempt, "validation")
                end = self.clock()
                entry.update(proposal=proposal, validated_ns=end)
                c.record(
                    run,
                    "graph.compiled",
                    **info,
                    structured_ns=entry["structured_ns"],
                    elapsed_ms=(end - start) / 1e6,
                    count=len(candidate["nodes"]),
                )
                self._check_stage(attempt, "graph.compiled")
                return c.install(
                    request, **candidate, retain_reads=policy == "filter_only"
                )
            except Clarification as exc:
                self._check_stage(attempt, "validation")
                entry["proposal"] = proposal
                entry["error_code"] = "CLARIFY"
                c.record(run, "planner.clarify", **info, error_code="CLARIFY")
                self._check_stage(attempt, "planner.clarify")
                return c.wait_for_user(request, "CLARIFY", question=exc.question)
            except ProviderError as exc:
                self._check_stage(attempt, "model.completed")
                code = exc.code
                if "started_ns" in entry:
                    entry["error_code"] = code
                    c.record(run, "model.failed", **info, error_code=code)
                    self._check_stage(attempt, "model.failed")
                elif self._expired():
                    code = "RUN_TIMEOUT"
                if code == "RUN_TIMEOUT":
                    return c.fail(request, code)
                if (
                    info.get("route") == "small"
                    and routing.recoverable(code, transport=True)
                    and c.snapshot(run)["epoch"] == request["epoch"]
                ):
                    # One normal correction slot. The next iteration rechecks
                    # quota, current authority and deadlines before any send.
                    errors = [{"code": code, "path": "$"}]
                    continue
                return c.wait_for_user(
                    request, code, question="规划服务不可用，请确认后重试。"
                )
            except ProposalError as exc:
                # A deferred parse rejection has been delivered but has
                # never entered semantic validation.
                self._check_stage(
                    attempt,
                    "validation" if "structured_ns" in entry else "planner.received",
                )
                errors = [{"code": exc.code, "path": exc.path}]
                entry.update(error_code=exc.code, errors=errors)
                c.record(
                    run,
                    "planner.invalid",
                    **{**info, "validation_errors": errors, "error_code": exc.code},
                )
                self._check_stage(attempt, "planner.invalid")
                if (
                    exc.code in _REOBSERVE
                    or index + 1 == len(strategies)
                    or c.snapshot(run)["epoch"] != request["epoch"]
                ):
                    return c.wait_for_user(request, exc.code, question=str(exc))
        raise AssertionError("缺少规划策略")
