"""Opt-in, session-local timing for speculative read turns."""

from collections.abc import Collection, Sequence

from streampilot.agent import Agent, AgentRuntime, Event, Session, WriteTool

__all__ = ["adaptive_start"]


def _window(
    events: Sequence[Event], pending: Collection[str], floor: float
) -> float | None:
    """Use only the latest inference and the receipts that arrived since it began."""
    first = None
    success = False
    for event in reversed(events):
        if event.kind == "tool.completed":
            success = True
        elif event.kind == "tool.proposed":
            first = event.at_ns
        elif event.kind == "inference.started":
            # A pending call from an earlier stream has already been shown to
            # the model. Wait for it instead of speculating on it a second time.
            if (
                not success
                or first is None
                or any(call_id.partition(".")[0] != event.source for call_id in pending)
            ):
                return None
            return max(floor, (first - event.at_ns) / 1e9)
    return None


class _AdaptiveRuntime(AgentRuntime):
    async def _partial_delay(self) -> float | None:
        floor = await super()._partial_delay()
        if floor is None or self._ready or len(self._running) >= self._slots:
            return None
        return _window(self._events, self._pending, floor)


def adaptive_start(
    agent: Agent, message: str, *, timeout: float = 60, write: WriteTool | None = None
) -> Session:
    """Start one adaptive session. The agent's partial_grace_s sets a minimum.

    This opts in to partial reads for this session only, including for a guarded
    agent. No estimates, model inputs or tool results are shared across sessions.
    """
    return agent._start(_AdaptiveRuntime, message, timeout, write, wake_on_partial=True)
