"""Warm the session's vLLM prefix cache without exposing output to the agent."""

from streampilot.agent.local import options
from streampilot.agent.vllm import VllmChat
from streampilot.providers.streaming import usage
from streampilot.providers.telemetry import ProviderError
from streampilot.providers.transport import post_json


async def _tokenize(model: VllmChat, messages: list[dict[str, str]]) -> list[int]:
    data = await post_json(
        model.base_url.removesuffix("/v1") + "/tokenize",
        model=model.model,
        messages=messages,
        add_generation_prompt=True,
        chat_template_kwargs=options()["chat_template_kwargs"],
    )
    ids = data.get("tokens")
    if (
        not isinstance(ids, list)
        or not ids
        or type(data.get("count")) is not int
        or data["count"] != len(ids)
        or any(type(t) is not int or t < 0 for t in ids)
    ):
        raise ProviderError("PROVIDER_ERROR")
    return ids


async def warm(
    model: VllmChat,
    messages: list[dict[str, str]],
    extension: list[dict[str, str]],
    *,
    block_tokens: int,
    floor: int,
) -> int:
    """Return the prefix submitted, in tokens. Actual hits depend on engine settings."""
    ids = await _tokenize(model, messages)
    if (
        len(ids) // block_tokens <= floor // block_tokens
        or len(ids) >= model.context_tokens
    ):
        return 0

    # Appending a receipt can change token boundaries and move the chat suffix.
    other = await _tokenize(model, extension)
    shared = next(
        (i for i, (a, b) in enumerate(zip(ids, other)) if a != b),
        min(len(ids), len(other)),
    )
    # GB10 APC probes hit at exactly 2176 tokens when the later request is longer.
    end = shared // block_tokens * block_tokens
    if end <= floor:
        return 0

    # vLLM requires one sample. Check accounting and discard all choices.
    chat = options()
    data = await post_json(
        model.base_url + "/completions",
        model=model.model,
        prompt=ids[:end],
        add_special_tokens=False,
        temperature=chat["temperature"],
        seed=chat["seed"],
        max_tokens=1,
        **model.cache_options(),
    )
    if data.get("model") != model.model:
        raise ProviderError("MODEL_MISMATCH")
    counts = usage(data.get("usage"), chat=True)
    if counts["input_tokens"] != end or counts["output_tokens"] != 1:
        raise ProviderError("USAGE_MISSING")
    return end
