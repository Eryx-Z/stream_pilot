"""Optional chat and Responses streams for a loopback endpoint or an SSH tunnel."""

import json
from collections.abc import AsyncIterator
from contextlib import aclosing, asynccontextmanager
from time import monotonic_ns
from urllib.parse import urlsplit

import httpcore

from streampilot.providers.streaming import (
    QWEN4,
    chat_deltas,
    loopback,
    provider_json,
    sse,
    usage,
)
from streampilot.providers.telemetry import ProviderError, Telemetry


@asynccontextmanager
async def _stream(url: str, body: dict) -> AsyncIterator[httpcore.Response]:
    async with (
        httpcore.AsyncConnectionPool(retries=0) as pool,
        pool.stream(
            "POST",
            url,
            # Keep the required brackets around IPv6 loopback addresses.
            headers={"Content-Type": "application/json", "Host": urlsplit(url).netloc},
            content=json.dumps(body, allow_nan=False).encode(),
        ) as response,
    ):
        if response.status != 200:
            raise ProviderError("PROVIDER_ERROR")
        yield response


def options() -> dict:
    return {
        "temperature": 0,
        "seed": 20261218,
        "max_tokens": 1024,
        "cache_prompt": False,
        "stream": True,
        "stream_options": {"include_usage": True},
        "chat_template_kwargs": {"enable_thinking": False},
    }


async def chat_text(
    messages: list[dict[str, str]],
    *,
    base_url: str,
    model: str = QWEN4,
    context_tokens: int = 8192,
    counts: dict[str, int] | None = None,
    cache_salt: str | None = None,
) -> AsyncIterator[str]:
    """Supply the application prompt. Use decode(chat_text(...)) for JSON lines."""
    url = loopback(base_url) + "/chat/completions"
    body = {"model": model, "messages": messages, **options()}
    if cache_salt is not None:
        body["cache_salt"] = cache_salt
    if type(context_tokens) is not int or context_tokens <= body["max_tokens"]:
        raise ValueError("context_tokens must exceed the output allowance")
    profile = {"model": model, "max_output_tokens": body["max_tokens"]}
    telemetry = Telemetry(monotonic_ns)
    async with _stream(url, body) as response:
        async with aclosing(
            chat_deltas(response, profile, telemetry, context_tokens=context_tokens)
        ) as stream:
            async for text in stream:
                yield text
        if counts is not None:
            counts.update(telemetry.fields["token_usage"])


def _response_body(request: dict, model: str) -> dict:
    if (
        not isinstance(model, str)
        or not model.strip()
        or not isinstance(request, dict)
        or request.keys() != {"instructions", "input", "tools", "parallel_tool_calls"}
        or not isinstance(request["instructions"], str)
        or not isinstance(request["input"], list)
        or not request["input"]
        or not all(
            isinstance(m, dict)
            and m.get("role") == "user"
            and isinstance(m.get("content"), str)
            for m in request["input"]
        )
        or not isinstance(request["tools"], list)
        or not all(isinstance(tool, dict) for tool in request["tools"])
        or type(request["parallel_tool_calls"]) is not bool
    ):
        raise ValueError("invalid Responses request")
    return {
        **request,
        "model": model,
        "stream": True,
        "store": False,
        "temperature": 0,
        "max_output_tokens": 1024,
    }


async def response_events(
    request: dict,
    *,
    base_url: str,
    model: str = QWEN4,
    context_tokens: int = 8192,
    counts: dict[str, int] | None = None,
    match_chat_sampling: bool = False,
) -> AsyncIterator[dict]:
    """Stream Responses. Opt in to local vLLM sampling extensions for paired trials."""
    url = loopback(base_url) + "/responses"
    body = _response_body(request, model)
    if type(match_chat_sampling) is not bool:
        raise ValueError("match_chat_sampling must be a boolean")
    if match_chat_sampling:
        chat = options()
        body.update(
            seed=chat["seed"],
            temperature=chat["temperature"],
            max_output_tokens=chat["max_tokens"],
            chat_template_kwargs=chat["chat_template_kwargs"],
        )
    if type(context_tokens) is not int or context_tokens <= body["max_output_tokens"]:
        raise ValueError("context_tokens must exceed the output allowance")

    measured = None
    done = False
    async with (
        _stream(url, body) as response,
        aclosing(sse(response, named=True)) as stream,
    ):
        types = [
            value.lower().split(b";")[0].strip()
            for key, value in response.headers
            if key.lower() == b"content-type"
        ]
        if types != [b"text/event-stream"]:
            raise ProviderError("PROVIDER_ERROR")
        async for name, data in stream:
            if measured is not None:
                if name is None and data == b"[DONE]" and not done:
                    done = True
                    continue
                raise ProviderError("PROVIDER_ERROR")
            frame = provider_json(data)
            kind = frame.get("type")
            if not isinstance(kind, str) or (
                name is not None and name != kind.encode()
            ):
                raise ProviderError("PROVIDER_ERROR")
            envelope = frame.get("response", {})
            if not isinstance(envelope, dict):
                raise ProviderError("PROVIDER_ERROR")
            completed = kind == "response.completed"
            if (completed or "model" in envelope) and envelope.get("model") != model:
                raise ProviderError("MODEL_MISMATCH")
            if completed:
                measured = usage(envelope.get("usage"), chat=False)
                if not measured["input_tokens"] or (
                    not measured["output_tokens"] and envelope.get("output") != []
                ):
                    raise ProviderError("USAGE_MISSING")
                if (
                    measured["output_tokens"] > body["max_output_tokens"]
                    or measured["total_tokens"] > context_tokens
                ):
                    raise ProviderError("BUDGET_EXHAUSTED")
            yield frame
    if measured is None:
        raise ProviderError("INCOMPLETE_RESPONSE")
    if counts is not None:
        counts.update(measured)
