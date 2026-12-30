"""Bind a model protocol once per session and give the runtime its proposal stream."""

import asyncio
from collections.abc import AsyncIterator, Callable, Mapping
from contextlib import suppress
from copy import deepcopy
from typing import Self

from streampilot.execution.limits import Limits

from .context import catalog
from .jsonl import Chat, JsonlProtocol
from .progress import TaskProgress
from .protocol import (
    Event,
    Incomplete,
    ModelAdapter,
    ModelProtocol,
    ReadTool,
    Result,
    SessionModel,
    Turn,
)
from .runtime import AgentRuntime, _start_session_task, _validate_read_options
from .writes import WriteTool, validate_write

__all__ = ["Agent", "Chat", "Session"]


class Agent[Model]:
    """Create independent sessions. Streaming JSONL chat is the default protocol.

    With partial_reads=True a new receipt can prompt further reads while other
    reads are still pending. coalesce_ms bounds how long to collect receipts
    before that inference (default 0). adaptive_coalesce allows one window
    after a partial turn launches a new read and the previous reads succeed.
    adaptive_wake waits for a running read to reach 1.5 times the median
    duration of the last eight completed reads in this session.
    Delivery requires a fully settled turn.
    """

    def __init__(
        self,
        model: Model,
        tools: Mapping[str, ReadTool],
        *,
        verify: Callable[[Turn, str], bool | Incomplete],
        progress: Callable[[Turn], TaskProgress | None] | None = None,
        protocol: ModelProtocol[Model] | None = None,
        instructions: str = "",
        concurrency: int = 4,
        capacity: int = 8,
        partial_reads: bool = False,
        coalesce_ms: float = 0,
        adaptive_coalesce: bool = False,
        adaptive_wake: bool = False,
        limits: Limits | None = None,
    ):
        _validate_read_options(
            partial_reads, coalesce_ms, adaptive_coalesce, adaptive_wake
        )
        self._model = model
        self._tools = dict(tools)
        self._catalog = catalog(self._tools)
        self._protocol = JsonlProtocol() if protocol is None else protocol
        self._instructions = instructions
        self._options = {
            "verify": verify,
            "progress": progress,
            "concurrency": concurrency,
            "capacity": capacity,
            "partial_reads": partial_reads,
            "coalesce_ms": coalesce_ms,
            "adaptive_coalesce": adaptive_coalesce,
            "adaptive_wake": adaptive_wake,
            "limits": limits,
        }

    def adapter(self, *, write: WriteTool | None = None) -> ModelAdapter:
        """Bind a fresh stream adapter, also usable by an offline replay or baseline."""
        validate_write(write, self._tools)
        model = self._model
        if isinstance(model, SessionModel):
            model = model.for_session()
        return self._protocol.bind(
            model,
            deepcopy(self._catalog),
            instructions=self._instructions,
            write=None
            if write is None
            else {"name": write.name, "description": write.description},
        )

    def start(
        self, message: str, *, timeout: float = 60, write: WriteTool | None = None
    ) -> "Session":
        runtime = AgentRuntime(
            self.adapter(write=write),
            self._tools,
            write=write,
            **self._options,
        )
        return Session(runtime, message, timeout)


class Session:
    """A running goal. Events can be followed live or read after completion."""

    def __init__(self, runtime: AgentRuntime, message: str, timeout: float):
        self._runtime = runtime
        self._task = _start_session_task(runtime, message, timeout)

    def revise(self, message: str) -> int:
        """Replace the entire goal. History restarts with this message."""
        return self._runtime.revise(message)

    def amend(self, message: str) -> int:
        """Append an edit, preserving answered questions and historical receipts."""
        return self._runtime.amend(message)

    def cancel(self) -> None:
        self._runtime.cancel()

    def reply(self, question_seq: int, message: str) -> None:
        self._runtime.reply(question_seq, message)

    def events(self) -> AsyncIterator[Event]:
        return self._runtime.listen()

    async def result(self) -> Result:
        return await asyncio.shield(self._task)

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, *_exc) -> None:
        if not self._task.done():
            # A terminal event, another cancel or a deadline can precede cleanup.
            with suppress(RuntimeError):
                self.cancel()
        await self.result()
