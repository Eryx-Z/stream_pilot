"""Physical model, read and preview tasks for a single event loop.

The owner processes notifications in queue order. A timer can deliver a logical
timeout long before the adapter exits and its physical slot can be reused.
"""

import asyncio
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Literal

from .protocol import JSON, Proposal

type _Result = tuple[str, JSON]


@dataclass(frozen=True, slots=True)
class ProposalReady:
    revision: int
    source: str
    frame: Proposal
    kind = "proposal"


@dataclass(frozen=True, slots=True)
class WorkerTimeout:
    """The deadline elapsed. The adapter may still be running."""

    revision: int
    source: str
    kind = "timeout"


@dataclass(frozen=True, slots=True)
class WorkerExit:
    """The task has exited, even if its outcome is itself a timeout."""

    revision: int
    source: str
    kind: str
    value: JSON


type WorkerNotice = ProposalReady | WorkerTimeout | WorkerExit


class Workers:
    """Keep one replaceable inference slot and a bounded set of read slots."""

    def __init__(self, concurrency: int):
        self._concurrency = concurrency
        self._running: dict[str, asyncio.Task] = {}
        self._inference: str | None = None
        self._retiring: set[asyncio.Task] = set()
        self._observer: asyncio.Task | None = None

    def sources(self) -> list[str]:
        """Only these tasks can wake the owner, in launch order."""
        return list(self._running)

    @property
    def can_read(self) -> bool:
        reads = len(self._running) - int(self._inference is not None)
        return reads < self._concurrency

    @property
    def inference_completed(self) -> bool:
        """Clean exit, even if the owner has not consumed the notification yet."""
        if self._inference is None:
            return False
        task = self._running[self._inference]
        return task.done() and not task.cancelled() and task.exception() is None

    def launch(
        self,
        kind: Literal["inference", "tool"],
        source: str,
        revision: int,
        deadline: float,
        run: Callable[[], Awaitable[_Result | None]],
        post: Callable[[WorkerNotice], None],
    ) -> None:
        loop = asyncio.get_running_loop()

        async def worker():
            # With an eager factory, wait for registration before entering user code.
            if source not in self._running:
                await asyncio.sleep(0)
            result = await run()
            if loop.time() >= deadline:
                raise TimeoutError
            return ("completed", None) if result is None else result

        def expire():
            if not task.done() and source in self._running:
                # Cleanup can block, raise, or even swallow cancellation.
                post(WorkerTimeout(revision, source))
                task.cancel()

        def ended(task):
            timer.cancel()
            try:
                outcome, value = task.result()
            except (Exception, asyncio.CancelledError) as error:  # noqa: BLE001
                outcome = "timeout" if isinstance(error, TimeoutError) else "failed"
                value = None
            if source in self._running:
                post(WorkerExit(revision, source, f"{kind}.{outcome}", value))

        if kind == "inference":
            self._inference = source
        task = asyncio.create_task(worker(), name=source)
        self._running[source] = task
        timer = loop.call_at(deadline, expire)
        task.add_done_callback(ended)

    def accept(self, notice: WorkerNotice) -> bool:
        """Ignore detached or duplicate messages. Only exit releases a slot."""
        source = notice.source
        if source not in self._running:
            return False
        if isinstance(notice, WorkerExit):
            del self._running[source]
            if source == self._inference:
                self._inference = None
        return True

    def supersede(self) -> None:
        """Detach the old inference immediately. Reads keep their slots until exit."""
        for task in self._running.values():
            task.cancel()
        if self._inference is not None:
            self._track_cleanup(self._running.pop(self._inference))
            self._inference = None

    def _track_cleanup(self, task: asyncio.Task) -> None:
        self._retiring.add(task)
        task.add_done_callback(self._retiring.discard)

    def observe_once(self, run: Callable[[], Awaitable[None]]) -> None:
        """Keep the handle even after completion, until the batch changes."""
        if self._observer is not None:
            return

        async def observe():
            if self._observer is None:
                await asyncio.sleep(0)
            await run()

        self._observer = asyncio.create_task(observe())
        self._track_cleanup(self._observer)

    def cancel_observer(self) -> None:
        if self._observer is not None:
            self._observer.cancel()
            self._observer = None

    async def aclose(self) -> None:
        tasks = (*self._running.values(), *self._retiring)
        self._running.clear()
        self._observer = self._inference = None
        if not tasks:
            return
        for task in tasks:
            task.cancel()
        try:
            await asyncio.wait(tasks, timeout=0)
        finally:
            # A suspended finally block can outlive the original cancellation.
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
