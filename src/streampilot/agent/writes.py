"""Optional bridge to a dedicated, application-authorized Coordinator operation."""

from __future__ import annotations

import asyncio
import inspect
from collections.abc import Callable
from dataclasses import dataclass, replace
from typing import TYPE_CHECKING

from .protocol import ToolCall, Turn, WriteOutcome, checked, freeze

if TYPE_CHECKING:
    from streampilot.core import Coordinator
    from streampilot.execution.operations import Readback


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
        if not all(
            callable(f) and not inspect.iscoroutinefunction(f)
            for f in (
                self.authorize,
                self.handoff,
                self.service.lookup,
                self.service.read,
            )
        ):
            raise TypeError("synchronous write callbacks required")


class Binding:
    """Only the event loop hands off and withdraws. Readback runs off the loop."""

    def __init__(self, tool: WriteTool, ttl_ns: int):
        self.tool = tool
        self.permit = tool.coordinator.claim_write(tool.run_id, ttl_ns=ttl_ns)
        self.withdrawn = False

    def withdraw(self) -> bool:
        if self.withdrawn:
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
        self.withdrawn = True
        return True

    def dispatch(self, call_id: str) -> WriteOutcome | None:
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
            1, call_id, self.tool.name, self.permit["operation_id"], attempt, state
        )

    async def reconcile(self, outcome: WriteOutcome) -> WriteOutcome:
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
            return self.uncertain(outcome)
        return self.uncertain(outcome)

    def uncertain(self, outcome: WriteOutcome) -> WriteOutcome:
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

    def residual(self, outcome: WriteOutcome) -> bool:
        """A local or external stop can withdraw an already confirmed effect."""
        if outcome.residual or (self.withdrawn and outcome.state == "APPLIED"):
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

    def current(self, outcome: WriteOutcome) -> bool:
        try:
            return (
                not self.withdrawn
                and not outcome.residual
                and outcome.state == "APPLIED"
                and self.tool.coordinator.write_confirmed(
                    self.permit, outcome.attempt_id
                )
            )
        except Exception:  # noqa: BLE001
            return False
