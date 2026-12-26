"""Optional bridge to a dedicated, application-authorized Coordinator operation."""

from __future__ import annotations

import asyncio
from collections.abc import Callable, Collection
from dataclasses import dataclass, replace
from typing import TYPE_CHECKING

from ._callbacks import require_sync
from ._write_policy import write_rejection
from .protocol import ToolCall, Turn, WriteOutcome, checked, freeze

if TYPE_CHECKING:
    from streampilot.core import Coordinator
    from streampilot.execution.operations import Readback

    from ._lifecycle import EventLog


@dataclass(frozen=True, slots=True)
class WriteTool:
    """A single sealed action for the initial goal. The application supplies all IDs."""

    name: str
    coordinator: Coordinator
    run_id: str
    service: Readback
    handoff: Callable[[dict], object]
    authorize: Callable[[Turn, ToolCall], bool]
    description: str

    def __post_init__(self):
        checked(ToolCall(self.name))
        if not isinstance(self.description, str) or not self.description.strip():
            raise ValueError("a write must describe the approved action")
        freeze(self.description)
        require_sync(self.authorize, "authorize callback")
        require_sync(self.handoff, "handoff callback")
        require_sync(self.service.lookup, "service.lookup callback")
        require_sync(self.service.read, "service.read callback")


def validate_write(write: WriteTool | None, read_names: Collection[str]) -> None:
    if write is not None and (type(write) is not WriteTool or write.name in read_names):
        raise ValueError("a dedicated write needs a distinct name")


class Binding:
    """Only the event loop hands off and withdraws. Readback runs off the loop."""

    def __init__(
        self, tool: WriteTool, timeout: float, events: EventLog, revision: int
    ):
        # Scale with integers so a finite timeout cannot overflow to infinity.
        numerator, denominator = timeout.as_integer_ratio()
        self.tool = tool
        self._revision = revision
        self.permit = tool.coordinator.claim_write(
            tool.run_id, ttl_ns=numerator * 1_000_000_000 // denominator
        )
        self._events = events
        self._check: asyncio.Task[WriteOutcome] | None = None
        self._withdrawn = False
        self.handing_off = False
        self.outcome: WriteOutcome | None = None
        self.error: str | None = None

    def proposal_error(
        self, revision: int, call: ToolCall, *, first: bool
    ) -> str | None:
        if reason := write_rejection(revision, self.outcome):
            return reason
        if not first or call.arguments:
            return "INVALID_WRITE"
        return None

    def required(self, revision: int) -> bool:
        """A still-available sealed action must precede the final answer."""
        return write_rejection(revision, self.outcome) is None

    @property
    def checking_id(self) -> str | None:
        """The owner must wait for this call even after an edit."""
        if self._check is None:
            return None
        assert self.outcome is not None
        return self.outcome.call_id

    def block_reason(self, revision: int) -> str | None:
        if self.outcome and self.outcome.revision != revision:
            return "WRITE_SUPERSEDED"
        return self.error

    def withdraw(self, *, cancel_check: bool = False) -> None:
        """Edits revoke the permit but keep readback. Cancellation stops both."""
        if not self._withdraw():
            self.error = "WRITE_WITHDRAWAL_FAILED"
            self._events.record("write.withdrawal_failed")
        if cancel_check and self._check is not None:
            self._check.cancel()

    def dispatch(self, call_id: str, notify: Callable[[], None]) -> bool:
        """Hand off synchronously, then start one independently cancellable check."""
        self.handing_off = True
        try:
            self.outcome = self._dispatch(call_id)
        finally:
            self.handing_off = False
        if self.outcome is None:
            return False
        self._events.record("write.checking", call_id)
        self._check = asyncio.create_task(self._reconcile(self.outcome))
        self._check.add_done_callback(lambda _: notify())
        return True

    def resolve(self) -> None:
        """Record the real outcome against the revision that made the request."""
        assert self._check is not None and self.outcome is not None
        outcome = (
            self._uncertain(self.outcome)
            if self._check.cancelled()
            else self._check.result()
        )
        self._check = None
        self.outcome = outcome
        self._events.record(
            "write.resolved", outcome.call_id, outcome.state, revision=outcome.revision
        )
        if outcome.state != "APPLIED" or outcome.residual:
            self.error = self.error or "WRITE_UNCONFIRMED"

    async def close_check(self) -> None:
        if self._check is not None:
            self.withdraw(cancel_check=True)
            try:
                await asyncio.gather(self._check, return_exceptions=True)
            finally:
                self.resolve()

    def finish(self, reason: str) -> str:
        """A failed withdrawal blocks publication. Never hide a possible effect."""
        if self.outcome is None or reason in ("CANCELLED", "DEADLINE"):
            self.withdraw()
        if self.error == "WRITE_WITHDRAWAL_FAILED" and reason != "CANCELLED":
            reason = self.error
        if reason != "VERIFIED" and self.outcome and self._residual(self.outcome):
            self.outcome = replace(self.outcome, residual=True)
        return reason

    def check_current(self, outcome: WriteOutcome) -> None:
        try:
            confirmed = (
                not self._withdrawn
                and not outcome.residual
                and outcome.state == "APPLIED"
                and self.tool.coordinator.write_confirmed(
                    self.permit, outcome.attempt_id
                )
            )
        except Exception:  # noqa: BLE001
            confirmed = False
        if not confirmed:
            self.error = "WRITE_UNCONFIRMED"

    def _withdraw(self) -> bool:
        if self._withdrawn:
            return True
        c, run = self.tool.coordinator, self.tool.run_id
        try:
            c.submit(run, {"kind": "stop", "client_event_id": self.permit["action_id"]})
        except Exception:  # noqa: BLE001 - already stopped, or a failed control commit
            try:
                if c.snapshot(run)["status"] != "STOPPED":
                    return False
            except Exception:  # noqa: BLE001
                return False
        self._withdrawn = True
        return True

    def _dispatch(self, call_id: str) -> WriteOutcome | None:
        try:
            event = self.tool.coordinator.dispatch(self.permit, self.tool.handoff)
            if event["type"] != "write.sent":
                return None
            attempt = event["attempt_id"]
            state = "POSSIBLE"
        except (Exception, asyncio.CancelledError):  # noqa: BLE001
            # A lost acknowledgement is not proof that the handoff failed.
            attempt = None
            state = "UNKNOWN"
        return WriteOutcome(
            self._revision,
            call_id,
            self.tool.name,
            self.permit["operation_id"],
            attempt,
            state,
        )

    async def _reconcile(self, outcome: WriteOutcome) -> WriteOutcome:
        try:
            event = await self.tool.coordinator.reconcile_async(
                self.tool.run_id,
                outcome.operation_id,
                self.tool.service,
            )
            if (
                event["type"] == "reconcile.completed"
                and event["operation_id"] == outcome.operation_id
                and outcome.attempt_id in (None, event["attempt_id"])
            ):
                return replace(
                    outcome,
                    attempt_id=event["attempt_id"],
                    state=event["operation_state"],
                    secondary_failures=tuple(event["secondary_failures"]),
                    residual=event["residual"],
                )
        except Exception:  # noqa: BLE001 - no local error can certify an external effect
            return self._uncertain(outcome)
        return self._uncertain(outcome)

    def _uncertain(self, outcome: WriteOutcome) -> WriteOutcome:
        """Recover the durable attempt ID even after a lost ack and cancelled lookup."""
        try:
            operations = self.tool.coordinator.snapshot(self.tool.run_id)["operations"]
        except Exception:  # noqa: BLE001
            operations = ()
        for op in operations:
            if (
                op["operation_id"] == outcome.operation_id
                and outcome.attempt_id in (None, op["attempt_id"])
                and op["state"] in ("POSSIBLE", "UNKNOWN")
            ):
                return replace(outcome, state=op["state"], attempt_id=op["attempt_id"])
        return replace(outcome, state="UNKNOWN")

    def _residual(self, outcome: WriteOutcome) -> bool:
        """A local or external stop can withdraw an already confirmed effect."""
        if outcome.residual or (self._withdrawn and outcome.state == "APPLIED"):
            return True
        try:
            return any(
                event["type"] == "effect.residual"
                and event["operation_id"] == outcome.operation_id
                and event["attempt_id"] == outcome.attempt_id
                for event in self.tool.coordinator.events(self.tool.run_id)
            )
        except Exception:  # noqa: BLE001
            return False
