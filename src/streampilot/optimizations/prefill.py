"""Use idle read time to warm an append-only vLLM chat prefix."""

import asyncio
from dataclasses import dataclass, field

from streampilot.agent.context import _LIMIT, receipt_line
from streampilot.agent.jsonl import JsonlProtocol
from streampilot.agent.protocol import Receipt, Turn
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
        seen = 0

        def chat(prompt):
            nonlocal messages
            messages = prompt
            counts.clear()
            return model(prompt, counts=counts)

        generate = JsonlProtocol().bind(
            chat, tools, instructions=instructions, write=None
        )

        def run(turn: Turn):
            nonlocal seen
            seen = len(turn.receipts)
            return generate(turn)

        async def on_read_wait(receipts: tuple[Receipt, ...]):
            new = receipts[seen:]
            if not new or any(r.error is not None for r in new):
                self.stats.skipped += 1
                return
            try:
                system, user = messages
                text = "\n".join([user["content"], *map(receipt_line, new)])
                if len(text.encode()) > _LIMIT:
                    self.stats.skipped += 1
                    return
                # Compare with one more record to exclude the chat terminator.
                preview = [system, {"role": "user", "content": text}]
                extension = [
                    system,
                    {"role": "user", "content": text + '\n{"receipt": {}}'},
                ]
                async with asyncio.timeout(30):
                    size = await warm(
                        model,
                        preview,
                        extension,
                        block_tokens=self.block_tokens,
                        floor=counts["input_tokens"],
                    )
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

        run.on_read_wait = on_read_wait
        return run
