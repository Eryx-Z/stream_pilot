"""Logical turn state shared by the live event producer and offline replay."""

import asyncio
from collections.abc import AsyncIterator
from dataclasses import dataclass
from time import monotonic_ns

from .protocol import TOOL_OUTCOMES, USER_INPUTS, Event

EDITS = {"user.revision", "user.amendment"}
_INPUTS = USER_INPUTS | TOOL_OUTCOMES | {"finish.incomplete", "write.resolved"}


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


class EventLog:
    """Apply each live event to its lifecycle before waking any listeners."""

    def __init__(self, state: Lifecycle):
        self._state = state
        self._events: list[Event] = []
        self._changed = asyncio.Event()
        self.closed = False

    def close(self) -> None:
        self.closed = True
        self._changed.set()

    def snapshot(self) -> tuple[Event, ...]:
        return tuple(self._events)

    def record(
        self,
        kind: str,
        source: str = "",
        detail: str = "",
        *,
        revision: int | None = None,
    ) -> Event:
        event = Event(
            len(self._events) + 1,
            monotonic_ns(),
            kind,
            revision or self._state.event_revision(kind),
            source,
            detail,
        )
        self._state.advance(event)
        self._events.append(event)
        self._changed.set()
        return event

    async def listen(self) -> AsyncIterator[Event]:
        i = 0
        while True:
            while i < len(self._events):
                yield self._events[i]
                i += 1
            if self.closed:
                return
            self._changed.clear()
            await self._changed.wait()
