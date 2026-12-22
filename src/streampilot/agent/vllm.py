"""Local vLLM chat with a new cache namespace per bound Agent session."""

from dataclasses import dataclass, field
from uuid import uuid4

from streampilot.providers.streaming import QWEN4, content, loopback, provider_json

from .local import _stream, chat_text, options


async def _post(url, body):
    async with _stream(url, body) as response:
        return provider_json(b"".join([part async for part in content(response)]))


@dataclass(frozen=True)
class VllmChat:
    """Use the engine's actual prefix cache alignment for block_tokens."""

    base_url: str
    model: str = QWEN4
    context_tokens: int = 65536
    block_tokens: int = 2176
    _salt: str = field(default_factory=lambda: uuid4().hex, init=False, repr=False)
    _counts: dict = field(default_factory=dict, init=False, repr=False)

    def __post_init__(self):
        loopback(self.base_url)
        if type(self.block_tokens) is not int or self.block_tokens < 1:
            raise ValueError("positive integer block_tokens required")
        if (
            type(self.context_tokens) is not int
            or self.context_tokens <= options()["max_tokens"]
        ):
            raise ValueError("insufficient context_tokens")

    def __call__(self, messages):
        self._counts.clear()
        return chat_text(
            messages,
            base_url=self.base_url,
            model=self.model,
            context_tokens=self.context_tokens,
            cache_salt=self._salt,
            counts=self._counts,
        )

    async def _tokenize(self, messages):
        data = await _post(
            self.base_url.removesuffix("/v1") + "/tokenize",
            {
                "model": self.model,
                "messages": messages,
                "add_generation_prompt": True,
                "chat_template_kwargs": options()["chat_template_kwargs"],
            },
        )
        ids = data["tokens"]
        if (
            not isinstance(ids, list)
            or len(ids) != data["count"]
            or any(type(t) is not int or t < 0 for t in ids)
        ):
            raise ValueError("invalid tokenizer response")
        return ids

    async def prefill(self, messages, extension):
        """Clip before the changing chat suffix. Never sample a tool proposal."""
        ids = await self._tokenize(messages)
        block = self.block_tokens
        floor = self._counts.get("input_tokens", 0) // block * block
        if len(ids) < floor + block or len(ids) >= self.context_tokens:
            return 0
        other = await self._tokenize(extension)
        shared = next(
            (i for i, (a, b) in enumerate(zip(ids, other)) if a != b),
            min(len(ids), len(other)),
        )
        end = shared // block * block
        if end <= floor:
            return 0
        data = await _post(
            self.base_url + "/completions",
            {
                "model": self.model,
                "prompt": ids[:end],
                "add_special_tokens": False,
                "temperature": 0,
                "max_tokens": 1,
                "cache_salt": self._salt,
            },
        )
        usage = data["usage"]
        if usage["prompt_tokens"] != end or usage["completion_tokens"] != 1:
            raise ValueError("unexpected prefill usage")
        return end
