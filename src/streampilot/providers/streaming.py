"""Bounded SSE decoding, independent of task planning and billing."""

import asyncio
import re
from collections.abc import AsyncIterator

import httpcore

from streampilot._json import load_object

from .telemetry import ProviderError, Telemetry

QWEN4 = "Qwen/Qwen4-35B-A3B"
_MAX_LINE_BYTES = 65536


def loopback(base: str) -> str:
    if (
        not isinstance(base, str)
        or not (
            match := re.fullmatch(
                r"http://(?:127\.0\.0\.1|\[::1\]):([1-9][0-9]{0,4})/v1", base
            )
        )
        or int(match[1]) > 65535
    ):
        raise ValueError(
            "模型端点须使用本机回环地址、有效端口及 /v1，不可带凭据或查询参数"
        )
    return base


async def content(response: httpcore.Response) -> AsyncIterator[bytes]:
    size = 0
    async for chunk in response.aiter_stream():
        size += len(chunk)
        if size > 4 * 1024 * 1024:
            raise ProviderError("PROVIDER_ERROR")
        yield chunk
        # A perpetually readable socket must not defeat task deadlines or user control.
        await asyncio.sleep(0)


async def events(response: httpcore.Response) -> AsyncIterator[bytes]:
    """Chat streams accept data and comments only."""
    async for _, data in sse(response, named=False):
        yield data


async def sse(
    response: httpcore.Response, *, named: bool
) -> AsyncIterator[tuple[bytes | None, bytes]]:
    """Line endings can cross reads. Decode UTF-8 only after a complete SSE event."""
    pending = b""
    data = []
    name = None
    async for chunk in content(response):
        lines = (pending + chunk).split(b"\n")
        pending = lines.pop()
        for line in lines:
            line = line.removesuffix(b"\r")
            if len(line) > _MAX_LINE_BYTES:
                raise ProviderError("PROVIDER_ERROR")
            if not line:
                if data:
                    yield name, b"\n".join(data)
                    data.clear()
                    name = None
                elif name is not None:
                    raise ProviderError("PROVIDER_ERROR")
            elif line.startswith(b"data:"):
                data.append(line[5:].removeprefix(b" "))
            elif named and name is None and line.startswith(b"event:"):
                name = line[6:].removeprefix(b" ")
            elif not line.startswith(b":"):
                raise ProviderError("PROVIDER_ERROR")
        # A trailing CR can be the first byte of a split CRLF terminator.
        if len(pending.removesuffix(b"\r")) > _MAX_LINE_BYTES:
            raise ProviderError("PROVIDER_ERROR")
    if pending or data or name is not None:
        raise ProviderError("PROVIDER_ERROR")


def provider_json(data: bytes) -> dict:
    try:
        return load_object(data)
    except (ValueError, TypeError, RecursionError, OverflowError):
        raise ProviderError("PROVIDER_ERROR") from None


def usage(raw: dict, *, chat: bool) -> dict:
    """Translate validated counters. Cached and reasoning tokens are subsets."""
    inp, out = ("prompt", "completion") if chat else ("input", "output")
    if not isinstance(raw, dict):
        raise ProviderError("USAGE_MISSING")
    result = {
        "input_tokens": raw.get(inp + "_tokens"),
        "output_tokens": raw.get(out + "_tokens"),
        "total_tokens": raw.get("total_tokens"),
    }
    for prefix, name in ((inp, "cached_tokens"), (out, "reasoning_tokens")):
        details = raw.get(prefix + "_tokens_details", {})
        if details is None:
            continue
        if not isinstance(details, dict):
            raise ProviderError("USAGE_MISSING")
        if name in details:
            result[name] = details[name]
    if not valid_usage(result):
        raise ProviderError("USAGE_MISSING")
    return result


def valid_usage(counts: dict) -> bool:
    """Check normalized counters from the wire or an archived request."""
    required = {"input_tokens", "output_tokens", "total_tokens"}
    return (
        isinstance(counts, dict)
        and required
        <= counts.keys()
        <= required | {"cached_tokens", "reasoning_tokens"}
        and all(type(n) is int and 0 <= n < 2**63 for n in counts.values())
        and counts["total_tokens"] == counts["input_tokens"] + counts["output_tokens"]
        and counts.get("cached_tokens", 0) <= counts["input_tokens"]
        and counts.get("reasoning_tokens", 0) <= counts["output_tokens"]
    )


async def chat_deltas(
    response: httpcore.Response,
    profile: dict,
    telemetry: Telemetry,
    *,
    context_tokens: int = 8192,
) -> AsyncIterator[str]:
    """Yield text as it arrives. Only normal exhaustion confirms stop, usage and DONE."""
    has_text = False
    stream_id = None
    stopped = done = metered = False
    failure = None
    async for event in events(response):
        if done:
            raise ProviderError("PROVIDER_ERROR")
        if event == b"[DONE]":
            done = True
            if telemetry.stream_finished_ns is None:
                telemetry.stream_finished_ns = telemetry.clock()
            continue
        frame = provider_json(event)
        if frame.get("model") != profile["model"]:
            raise ProviderError("MODEL_MISMATCH")
        if stream_id is None:
            stream_id = frame.get("id")
        if (
            frame.get("object") != "chat.completion.chunk"
            or not isinstance(stream_id, str)
            or not stream_id
            or frame.get("id") != stream_id
            or frame.get("error") is not None
        ):
            raise ProviderError("PROVIDER_ERROR")
        choices = frame.get("choices")
        if frame.get("usage") is not None:
            if not stopped or metered or choices != []:
                raise ProviderError("PROVIDER_ERROR")
            counts = usage(frame["usage"], chat=True)
            if not counts["input_tokens"] or (has_text and not counts["output_tokens"]):
                raise ProviderError("USAGE_MISSING")
            telemetry.usage(token_usage=counts)
            if (
                counts["output_tokens"] > profile["max_output_tokens"]
                or counts["total_tokens"] > context_tokens
            ):
                raise ProviderError("BUDGET_EXHAUSTED")
            metered = True
            continue
        if (
            stopped
            or not isinstance(choices, list)
            or len(choices) != 1
            or not isinstance(choices[0], dict)
        ):
            raise ProviderError("PROVIDER_ERROR")
        choice = choices[0]
        delta = choice.get("delta")
        if (
            type(choice.get("index")) is not int
            or choice["index"] != 0
            or not isinstance(delta, dict)
            or delta.get("role", "assistant") != "assistant"
            or delta.get("tool_calls") is not None
            or delta.get("function_call") is not None
            or choice.get("finish_reason")
            not in (None, "stop", "length", "content_filter")
        ):
            raise ProviderError("PROVIDER_ERROR")
        if (
            delta.get("refusal") is not None
            or choice.get("finish_reason") == "content_filter"
        ):
            failure = "MODEL_REFUSAL"
        if not failure and (text := delta.get("content")) is not None:
            if not isinstance(text, str):
                raise ProviderError("PROVIDER_ERROR")
            if text:
                telemetry.first_token()
                has_text = True
                yield text
        if choice.get("finish_reason") == "length" and not failure:
            failure = "OUTPUT_LIMIT"
        stopped = choice.get("finish_reason") is not None
        if stopped:
            telemetry.stream_finished_ns = telemetry.clock()
    if failure:
        raise ProviderError(failure)
    if not done or not stopped or not has_text:
        raise ProviderError("PROVIDER_ERROR")
    if not metered:
        raise ProviderError("USAGE_MISSING")
    if not counts["input_tokens"] or not counts["output_tokens"]:
        raise ProviderError("INCOMPLETE_RESPONSE")
