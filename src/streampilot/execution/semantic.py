"""Planner boundary. Controls and permits never cross into the model adapter."""

import asyncio
import re
from collections.abc import Callable
from copy import deepcopy
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from typing import Protocol

from streampilot.core import Coordinator
from streampilot.core.journal import digest, uid
from streampilot.planning import (
    Clarification,
    ProposalError,
    compile_plan,
    parse_proposal,
)
from streampilot.planning.catalog import Catalog

from .limits import Budget
from .signals import Checkpoint


@dataclass(frozen=True)
class InvalidOutput:
    """A replay-only error surrogate. It can never become an executable proposal."""

    code: str
    path: str
    structured: bool = False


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
        self.fields: dict = {}
        self.on_token: Callable[[int], None] | None = None

    def first_token(self) -> None:
        if "first_token_ns" not in self.fields:
            self.fields["first_token_ns"] = at = self.clock()
            if self.on_token:
                self.on_token(at)

    def usage(self, **fields) -> None:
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
        for name in ("cost_usd", "cost", "cached_tokens", "queue_ms"):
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


# An authorization failure or an ambiguous unit is not a prompt-repair problem.
_REOBSERVE = {
    "READ_DENIED",
    "RESOURCE_CHANGED",
    "INVALID_OBSERVATION",
    "MUTABLE_NOTES",
    "MUTABLE_SOURCE",
    "MISSING_SOURCE",
    "UNKNOWN_UNIT",
}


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

    async def _invoke(
        self, fields: dict, info: dict, telemetry: Telemetry, run: str
    ) -> object:
        args = deepcopy((fields["snapshot"], fields["revisions"], fields["budget"]))
        streaming = getattr(self.planner, "propose_with_telemetry", None)
        state = self.core.snapshot(run)
        if (
            state["epoch"] != fields["request_epoch"]
            or state["status"] != "REPLANNING"
            or state["freeze_reason"] == "CONTROL_FAILED"
        ):
            raise ProviderError("REQUEST_DENIED")
        start = self.clock()
        if self.deadline is not None and start >= self.deadline:
            raise ProviderError("RUN_TIMEOUT")
        # No yield between the last authority check, charge and actual provider entry.
        self.core.record(run, "model.started", **info)
        fields["started_ns"] = start
        self.requests.append(fields)
        self.budget.requests += 1
        if streaming is not None:
            return await streaming(*args, telemetry=telemetry)
        return await self.planner.propose(*args)

    async def _transport(self, entry: dict, info: dict, run: str) -> object:
        clock = self.clock
        telemetry = Telemetry(clock)

        def on_token(at: int) -> None:
            entry["first_token_ns"] = at
            self.core.record(run, "model.first_token", **info, first_token_ns=at)

        def cancelled() -> None:
            if "started_ns" in entry:
                entry["error_code"] = "MODEL_CANCELLED"
                self.core.record(
                    run, "model.cancelled", **info, error_code="MODEL_CANCELLED"
                )

        telemetry.on_token = on_token
        remaining = self._remaining()
        run_limited = remaining is not None and remaining <= self.timeout
        timer = asyncio.timeout(remaining if run_limited else self.timeout)
        task = asyncio.create_task(self._invoke(entry, info, telemetry, run))
        self.transports.add(task)
        task.add_done_callback(self._detach)
        try:
            # Timeouts bound the inference, never a driver hold on completed delivery.
            async with timer:
                await asyncio.sleep(0)
                if "started_ns" in entry:
                    await self.checkpoint("planner.started", {**info, "run_id": run})
                return await asyncio.shield(task)
        except TimeoutError:
            task.cancel()
            if run_limited and timer.expired():
                cancelled()
                raise
            raise ProviderError("MODEL_TIMEOUT") from None
        except asyncio.CancelledError:
            if task.cancelled() and not asyncio.current_task().cancelling():
                raise ProviderError("MODEL_CANCELLED") from None
            task.cancel()
            cancelled()
            raise
        except (ProviderError, ProposalError):
            raise
        except Exception as exc:
            raise ProviderError("PROVIDER_ERROR") from exc
        finally:
            telemetry.on_token = None
            if "started_ns" in entry:
                end = clock()
                metrics = {
                    **telemetry.fields,
                    "started_ns": entry["started_ns"],
                    "completed_ns": end,
                    "elapsed_ms": (end - entry["started_ns"]) / 1e6,
                }
                entry.update(metrics)
                self.core.record(run, "model.completed", **{**info, **metrics})

    async def run(self, request: dict, headers: dict, policy: str) -> dict:
        # Only the transport has a per-call timeout. The absolute run limit also
        # bounds held delivery, repairs and validation, without changing the prompt.
        try:
            async with asyncio.timeout(self._remaining()):
                return await self._plan(request, headers, policy)
        except TimeoutError:
            return self.core.fail(request, "RUN_TIMEOUT")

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
            entry = {**info, **inputs}
            try:
                raw = await self._transport(entry, info, run)
                if self._expired():
                    raise ProviderError("RUN_TIMEOUT")
                invalid = None
                try:
                    if isinstance(raw, InvalidOutput):
                        if raw.structured:
                            entry["structured_ns"] = self.clock()
                        raise ProposalError(
                            raw.code, raw.path, "录制的模型提案未通过校验"
                        )
                    proposal = parse_proposal(raw)
                    entry["structured_ns"] = self.clock()
                except ProposalError as problem:
                    invalid = problem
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
                if self._expired():
                    raise ProviderError("RUN_TIMEOUT")
                received = self.clock()
                timing = {
                    "delivered_ns": received,
                    "delivery_wait_ns": received - entry["completed_ns"],
                }
                entry.update(timing)
                c.record(run, "planner.received", **info, **timing)
                if invalid:
                    raise invalid
                start = self.clock()
                candidate = await asyncio.to_thread(
                    compile_plan, request, proposal, headers, strategy=method
                )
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
                if self._expired():
                    raise ProviderError("RUN_TIMEOUT")
                return c.install(
                    request, **candidate, retain_reads=policy == "filter_only"
                )
            except Clarification as exc:
                if self._expired():
                    return c.fail(request, "RUN_TIMEOUT")
                entry["proposal"] = proposal
                entry["error_code"] = "CLARIFY"
                c.record(run, "planner.clarify", **info, error_code="CLARIFY")
                return c.wait_for_user(request, "CLARIFY", question=exc.question)
            except ProviderError as exc:
                code = "RUN_TIMEOUT" if self._expired() else exc.code
                if "started_ns" in entry:
                    entry["error_code"] = code
                    c.record(run, "model.failed", **info, error_code=code)
                if code == "RUN_TIMEOUT":
                    return c.fail(request, code)
                return c.wait_for_user(
                    request, code, question="规划服务不可用，请确认后重试。"
                )
            except ProposalError as exc:
                if self._expired():
                    return c.fail(request, "RUN_TIMEOUT")
                errors = [{"code": exc.code, "path": exc.path}]
                entry.update(error_code=exc.code, errors=errors)
                c.record(
                    run,
                    "planner.invalid",
                    **{**info, "validation_errors": errors, "error_code": exc.code},
                )
                if (
                    exc.code in _REOBSERVE
                    or index + 1 == len(strategies)
                    or c.snapshot(run)["epoch"] != request["epoch"]
                ):
                    return c.wait_for_user(request, exc.code, question=str(exc))
        raise AssertionError("缺少规划策略")
