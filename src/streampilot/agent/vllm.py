"""Local vLLM chat with a new cache namespace per bound Agent session."""

from dataclasses import dataclass, field
from uuid import uuid4

from streampilot.providers.streaming import QWEN4, loopback

from .local import chat_text, options


@dataclass(frozen=True)
class VllmChat:
    base_url: str
    model: str = QWEN4
    context_tokens: int = 65536
    _salt: str = field(default_factory=lambda: uuid4().hex, init=False, repr=False)

    def __post_init__(self):
        loopback(self.base_url)
        if (
            type(self.context_tokens) is not int
            or self.context_tokens <= options()["max_tokens"]
        ):
            raise ValueError("insufficient context_tokens")

    def __call__(self, messages, *, counts: dict[str, int] | None = None):
        return chat_text(
            messages,
            base_url=self.base_url,
            model=self.model,
            context_tokens=self.context_tokens,
            cache_salt=self._salt,
            counts=counts,
        )
