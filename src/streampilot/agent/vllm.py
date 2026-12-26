"""Local vLLM chat with a new cache namespace per bound Agent session."""

from dataclasses import dataclass, field, replace
from typing import Self
from uuid import uuid4

from streampilot.providers.streaming import QWEN4, loopback

from .local import chat_text, options
from .protocol import SessionModel


@dataclass(frozen=True)
class VllmChat(SessionModel):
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

    def for_session(self) -> Self:
        """Give chat and prefill a shared salt unique to this binding."""
        return replace(self)

    def cache_options(self) -> dict[str, str]:
        """Provider parameters shared by all requests in this cache namespace."""
        return {"cache_salt": self._salt}

    def __call__(self, messages, *, counts: dict[str, int] | None = None):
        return chat_text(
            messages,
            base_url=self.base_url,
            model=self.model,
            context_tokens=self.context_tokens,
            counts=counts,
            **self.cache_options(),
        )
