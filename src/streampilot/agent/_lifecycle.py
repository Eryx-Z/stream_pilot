"""Logical turn state shared by the live event producer and offline replay."""

from dataclasses import dataclass

from .protocol import TOOL_OUTCOMES, USER_INPUTS, Event

EDITS = {"user.revision", "user.amendment"}
# Archived v1 decisions also advanced the model snapshot. Only replay emits them here.
ARCHIVED_INPUTS = {"evidence.reused", "evidence.rejected"}
_INPUTS = (
    USER_INPUTS
    | TOOL_OUTCOMES
    | ARCHIVED_INPUTS
    | {"finish.incomplete", "write.resolved"}
)


def terminal_kind(reason: str) -> str:
    return {"VERIFIED": "run.completed", "CANCELLED": "run.cancelled"}.get(
        reason, "run.blocked"
    )


@dataclass(slots=True)
class Lifecycle:
    revision: int = 1
    cancelled: bool = False
    question: Event | None = None
    input_seq: int | None = None
    requests: int = 0
    calls: int = 0
    call_index: int = 0

    def event_revision(self, kind: str) -> int:
        return self.revision + (kind in EDITS)

    @property
    def next_inference(self) -> str:
        return f"m{self.requests + 1}"

    @property
    def next_call(self) -> str:
        return f"m{self.requests}.t{self.call_index + 1}"

    def advance(self, event: Event) -> None:
        """Consume an event in log order, before its queued work can run."""
        kind = event.kind
        if kind in USER_INPUTS:
            self.revision = event.revision
            self.question = None
        elif kind == "user.cancel":
            self.cancelled = True
        elif kind == "question":
            self.question = event
        elif kind == "inference.started":
            self.requests += 1
            self.call_index = 0
            self.input_seq = None
        elif kind in ("tool.proposed", "write.proposed"):
            self.calls += 1
            self.call_index += 1
        if kind in _INPUTS:
            self.input_seq = event.seq
