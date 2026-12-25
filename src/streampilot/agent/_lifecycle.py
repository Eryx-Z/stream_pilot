"""Logical turn state shared by the live event producer and offline replay."""

from dataclasses import dataclass

from .protocol import TOOL_OUTCOMES, USER_INPUTS, Event

EDITS = {"user.revision", "user.amendment"}
_INPUTS = USER_INPUTS | TOOL_OUTCOMES | {"finish.incomplete", "write.resolved"}
_LATE = {
    "write.resolved",
    "tool.discarded",
    "tool.retired",
    "inference.discarded",
    "park.end",
    "idle.end",
}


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
        revision = self.event_revision(kind)
        if event.revision != revision and not (
            kind in _LATE and 1 <= event.revision < revision
        ):
            raise ValueError("unexpected revision")
        if kind.startswith("user."):
            if event.source != "user" or self.cancelled:
                raise ValueError("invalid user control")
            if kind == "user.reply" and not self.question:
                raise ValueError("reply without an open question")
            self.cancelled = kind == "user.cancel"
            if not self.cancelled:
                self.question = None
            self.revision = revision
        elif kind == "question":
            self.question = event
        elif kind == "inference.started":
            if (
                event.source != self.next_inference
                or self.input_seq is None
                or event.detail != str(self.input_seq)
            ):
                raise ValueError("invalid inference snapshot")
            self.requests += 1
            self.call_index = 0
            self.input_seq = None
        elif kind in ("tool.proposed", "write.proposed"):
            if event.source != self.next_call:
                raise ValueError("invalid proposal")
            self.calls += 1
            self.call_index += 1
        if kind in _INPUTS:
            self.input_seq = event.seq
