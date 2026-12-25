"""Use idle read time to warm an append-only vLLM chat prefix."""

import asyncio
from dataclasses import dataclass, field

from streampilot.agent.context import join_records, receipt_line
from streampilot.agent.jsonl import JsonlProtocol
from streampilot.agent.protocol import ObservedAdapter, Receipt
from streampilot.agent.vllm import VllmChat

from ._vllm import warm


@dataclass(slots=True)
class PrefillStats:
    """Totals across bindings of one protocol. Submitted tokens are not cache hits."""

    completed: int = 0
    skipped: int = 0
    cancelled: int = 0
    failed: int = 0
    prompt_tokens: int = 0


@dataclass(frozen=True, slots=True)
class AsyncPrefill:
    """Opt-in JSONL protocol. Set block_tokens to the serving engine's APC block size."""

    block_tokens: int = 2176
    stats: PrefillStats = field(default_factory=PrefillStats, init=False, compare=False)

    def __post_init__(self):
        if type(self.block_tokens) is not int or self.block_tokens < 1:
            raise ValueError("positive integer block_tokens required")

    def bind(self, model, tools, *, instructions, write):
        if not isinstance(model, VllmChat):
            raise TypeError("AsyncPrefill requires VllmChat")
        if write is not None:
            return JsonlProtocol().bind(
                model, tools, instructions=instructions, write=write
            )

        # Each binding owns its own salt, prompt and usage counters. The normal
        # JSONL adapter remains the only writer of the formal input history.
        messages = []
        counts = {}

        def chat(prompt):
            nonlocal messages
            messages = prompt
            counts.clear()
            return model(prompt, counts=counts)

        generate = JsonlProtocol().bind(
            chat, tools, instructions=instructions, write=None
        )

        async def preheat(new: tuple[Receipt, ...]) -> int:
            if any(r.error is not None for r in new):
                return 0
            system, user = messages
            # Check the longer probe once. Its extra line excludes the chat terminator.
            try:
                probe = join_records(
                    [user["content"], *map(receipt_line, new), '{"receipt": {}}']
                )
            except ValueError:
                return 0
            prefix = probe.rpartition("\n")[0]
            async with asyncio.timeout(30):
                return await warm(
                    model,
                    [system, {"role": "user", "content": prefix}],
                    [system, {"role": "user", "content": probe}],
                    block_tokens=self.block_tokens,
                    floor=counts["input_tokens"],
                )

        async def on_read_wait(new: tuple[Receipt, ...]):
            try:
                size = await preheat(new)
                if size:
                    self.stats.completed += 1
                    self.stats.prompt_tokens += size
                else:
                    self.stats.skipped += 1
            except asyncio.CancelledError:
                self.stats.cancelled += 1
                raise
            except Exception:  # noqa: BLE001 - Optional provider calls cannot fail the turn.
                self.stats.failed += 1

        return ObservedAdapter(generate, on_read_wait)
