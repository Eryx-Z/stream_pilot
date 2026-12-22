"""Read-only experiment observing idle windows in the adaptive event loop."""

import asyncio
import logging
from collections.abc import Awaitable, Callable
from copy import deepcopy
from dataclasses import dataclass

from streampilot.agent import Agent, Pending, Receipt, Session
from streampilot.scheduling import _AdaptiveRuntime, adaptive_start


@dataclass(frozen=True, slots=True)
class Window:
    """Private copies. Receipts are cumulative since the last formal turn."""

    revision: int
    inference_id: str
    at_ns: int
    partial: bool
    receipts: tuple[Receipt, ...]
    pending: tuple[Pending, ...]


class _PrefillRuntime(_AdaptiveRuntime):
    def __init__(self, *args, warm, include_history, **kwargs):
        super().__init__(*args, **kwargs)
        self._warm = warm
        self._include_history = include_history
        self._preview = None
        self._idle = None

    def _log(self, kind, source="", detail="", *, revision=None):
        # Observe the driver's actual decision after its ready and budget
        # checks. No synthetic inputs, changes to _consumed or worker slots.
        event = super()._log(kind, source, detail, revision=revision)
        if kind == "inference.started":
            self._inference_id = source
            self._seen = len(self._receipts)
            self._offered = -1 if self._include_history else self._seen
        if kind == "inference.started" or kind.startswith(("user.", "run.")):
            self._idle = None
            if self._preview is not None and not self._preview.cancelling():
                self._preview.cancel()
        elif kind == "idle.end":
            self._idle = None
        elif (
            kind == "idle.start"
            and self._pending
            and self._requests < self._limits.max_requests
            and len(self._receipts) > self._offered
            and not self._retained
        ):
            # While busy, coalesce further arrivals into the latest idle view.
            self._idle = event
            if self._preview is None or self._preview.done():
                self._preview = asyncio.create_task(self._prefetch())
        return event

    async def _prefetch(self):
        # Even with an eager task factory, never call the probe inside _log.
        await asyncio.sleep(0)
        while event := self._idle:
            self._idle = None
            if (
                not self._current(event.revision)
                or self._active
                or not self._queue.empty()
                or not any(
                    key in self._pending and not task.done()
                    for key, task in self._running.items()
                )
            ):
                return
            receipts = tuple(self._receipts[self._seen :])
            # Filtering out a failed call would change the serialized order.
            if any(r.error is not None for r in receipts):
                return
            self._offered = len(self._receipts)
            try:
                await self._warm(
                    Window(
                        event.revision,
                        self._inference_id,
                        event.at_ns,
                        "partial" in event.detail.split(","),
                        deepcopy(receipts),
                        deepcopy(tuple(self._pending.values())),
                    )
                )
            except Exception:  # noqa: BLE001 - isolate the optional transport
                logging.getLogger(__name__).warning("Discarding failed prefill")

    async def _serve(self):
        try:
            return await super()._serve()
        finally:
            if self._preview is not None:
                self._preview.cancel()
                await asyncio.gather(self._preview, return_exceptions=True)


def prefill_start(
    agent: Agent,
    message: str,
    warm: Callable[[Window], Awaitable[object]] | None = None,
    *,
    timeout: float = 60,
    include_history: bool = False,
) -> Session:
    """Run adaptive reads with an optional, cancellable background callback.

    With include_history, also offer the first idle window before any receipt.
    The callback owns its transport and accounting, must be nonblocking and
    cooperate with cancellation. No callback result enters the agent.
    """
    if warm is None:
        return adaptive_start(agent, message, timeout=timeout)
    runtime = _PrefillRuntime(
        agent.adapter(),
        agent._tools,
        warm=warm,
        include_history=include_history,
        **(agent._options | {"wake_on_partial": True}),
    )
    return Session(runtime, message, timeout)
