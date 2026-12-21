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
    def __init__(self, *args, partial_grace_s, **kwargs):
        super().__init__(*args, partial_grace_s=partial_grace_s, **kwargs)
        self._floor = partial_grace_s

    async def _can_use_partial(self):
        # Preserve the driver's request reservation, tool budget and same-tick
        # completion check. Its timer starts once and never delays a full batch.
        if not await super()._can_use_partial():
            return False
        if self._ready or len(self._running) >= self._slots:
            return False
        window = _window(self._events, self._pending, self._floor)
        if window is None:
            return False
        self._partial_grace = window
        return True


def adaptive_start(
    agent: Agent, message: str, *, timeout: float = 60, write: WriteTool | None = None
) -> Session:
    """Start one adaptive session. The agent's partial_grace_s sets a minimum.

    This opts in to partial reads for this session only, including for a guarded
    agent. No estimates, model inputs or tool results are shared across sessions.
    """
    runtime = _AdaptiveRuntime(
        agent.adapter(write=write),
        agent._tools,
        write=write,
        **(agent._options | {"wake_on_partial": True}),
    )
    return Session(runtime, message, timeout)
