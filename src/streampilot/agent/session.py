"""Bind a model protocol once per session and give the runtime its proposal stream."""

import asyncio
from collections.abc import AsyncIterator, Callable, Mapping
from contextlib import suppress
from copy import deepcopy
from dataclasses import replace
from typing import Literal, Self

from streampilot.execution.limits import Limits

from ._append import AppendAdapter, PrefillStats
from .jsonl import Chat, JsonlProtocol
from .progress import TaskProgress
from .protocol import (
    Event,
    Incomplete,
    ModelAdapter,
    ModelProtocol,
    ReadTool,
    Result,
    Turn,
)
from .runtime import AgentRuntime
from .snapshot import catalog
from .vllm import VllmChat
from .writes import WriteTool

__all__ = ["Agent", "Chat", "Session"]


class Agent[Model]:
    """Create independent sessions. Streaming JSONL chat is the default protocol."""

    def __init__(
        self,
        model: Model,
        tools: Mapping[str, ReadTool],
        *,
        verify: Callable[[Turn, str], bool | Incomplete],
        progress: Callable[[Turn], TaskProgress | None] | None = None,
        protocol: ModelProtocol[Model] | None = None,
        instructions: str = "",
        context_mode: Literal["snapshot", "append"] = "snapshot",
        async_prefill: bool = False,
        concurrency: int = 4,
        capacity: int = 8,
        wake_on_partial: bool = False,
        partial_grace_s: float = 0,
        limits: Limits | None = None,
    ):
        self._model = model
        self._tools = dict(tools)
        self._catalog = catalog(self._tools)
        self._protocol = JsonlProtocol() if protocol is None else protocol
        if (
            context_mode not in ("snapshot", "append")
            or type(async_prefill) is not bool
        ):
            raise ValueError("invalid context_mode or async_prefill")
        self._append = context_mode == "append"
        self._prefill = async_prefill
        if self._append and not getattr(self._protocol, "supports_append", False):
            raise ValueError("append requires the JSONL chat protocol")
        if async_prefill and not (self._append and isinstance(model, VllmChat)):
            raise ValueError(
                "async_prefill requires context_mode='append' and VllmChat"
            )
        self._instructions = instructions
        self._options = {
            "verify": verify,
            "progress": progress,
            "concurrency": concurrency,
            "capacity": capacity,
            "wake_on_partial": wake_on_partial,
            "partial_grace_s": partial_grace_s,
            "limits": limits,
        }

    def adapter(self, *, write: WriteTool | None = None) -> ModelAdapter:
        """Bind a fresh stream adapter, also usable by an offline replay or baseline."""
        if write is not None and (
            type(write) is not WriteTool or write.name in self._tools
        ):
            raise ValueError("a dedicated write needs a distinct name")
        model = (
            replace(self._model) if isinstance(self._model, VllmChat) else self._model
        )
        tools = deepcopy(self._catalog)
        options = {
            "instructions": self._instructions,
            "write": None
            if write is None
            else {"name": write.name, "description": write.description},
        }
        if self._append:
            return AppendAdapter(
                model, self._protocol, tools, warm=self._prefill, **options
            )
        return self._protocol.bind(model, tools, **options)

    def start(
        self, message: str, *, timeout: float = 60, write: WriteTool | None = None
    ) -> "Session":
        return self._start(AgentRuntime, message, timeout, write)

    def _start(self, runtime_type, message, timeout, write, **overrides) -> "Session":
        runtime = runtime_type(
            self.adapter(write=write),
            self._tools,
            write=write,
            **(self._options | overrides),
        )
        return Session(runtime, message, timeout)


class Session:
    """A running goal. Events can be followed live or read after completion."""

    def __init__(self, runtime: AgentRuntime, message: str, timeout: float):
        self._runtime = runtime
        runtime._begin(message, timeout)
        self._task = asyncio.create_task(runtime._serve())

    def revise(self, message: str) -> int:
        """Replace the entire goal. The next snapshot starts with this message."""
        return self._runtime.revise(message)

    def amend(self, message: str) -> int:
        """Append an edit, preserving answered questions and historical receipts."""
        return self._runtime.amend(message)

    def cancel(self) -> None:
        self._runtime.cancel()

    def reply(self, question_seq: int, message: str) -> None:
        self._runtime.reply(question_seq, message)

    @property
    def prefill_stats(self) -> PrefillStats:
        """Return a detached snapshot of this session's background activity."""
        return self._runtime.prefill_stats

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
