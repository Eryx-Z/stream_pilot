"""Bounded HTTP/1.1 transport. No proxy, redirects, retries or response-body logs."""

import asyncio
import ssl
from collections.abc import AsyncIterator
from copy import deepcopy
from dataclasses import dataclass
from hashlib import sha256
from urllib.parse import urlsplit

import certifi
import httpcore

from streampilot.core.journal import digest
from streampilot.execution.semantic import ProviderError, Telemetry
from streampilot.planning import ProposalError, parse_proposal

from . import profiles, prompts
from .billing import CONTEXT, Ledger, Permit, Rates, acquire, check_price, cleanup, usd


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
    """Line endings can cross reads. Decode UTF-8 only after a complete SSE event."""
    pending = b""
    data = []
    async for chunk in content(response):
        lines = (pending + chunk).split(b"\n")
        pending = lines.pop()
        if len(pending) > 65536:
            raise ProviderError("PROVIDER_ERROR")
        for line in lines:
            line = line.removesuffix(b"\r")
            if not line:
                if data:
                    yield b"\n".join(data)
                    data.clear()
            elif line.startswith(b"data:"):
                data.append(line[5:].removeprefix(b" "))
            elif not line.startswith(b":"):
                raise ProviderError("PROVIDER_ERROR")
    if pending or data:
        raise ProviderError("PROVIDER_ERROR")


def _json(data: bytes) -> dict:
    try:
        return parse_proposal(data)
    except ProposalError:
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
    if (
        any(type(n) is not int or not 0 <= n < 2**63 for n in result.values())
        or result["total_tokens"] != result["input_tokens"] + result["output_tokens"]
        or result.get("cached_tokens", 0) > result["input_tokens"]
        or result.get("reasoning_tokens", 0) > result["output_tokens"]
    ):
        raise ProviderError("USAGE_MISSING")
    return result


async def _chat(
    response: httpcore.Response, profile: dict, telemetry: Telemetry
) -> str:
    parts = []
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
        frame = _json(event)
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
            if not counts["input_tokens"] or (parts and not counts["output_tokens"]):
                raise ProviderError("USAGE_MISSING")
            telemetry.usage(token_usage=counts)
            if (
                counts["output_tokens"] > profile["max_output_tokens"]
                or counts["total_tokens"] > 8192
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
                parts.append(text)
        if choice.get("finish_reason") == "length" and not failure:
            failure = "OUTPUT_LIMIT"
        stopped = choice.get("finish_reason") is not None
        if stopped:
            telemetry.stream_finished_ns = telemetry.clock()
    if failure:
        raise ProviderError(failure)
    if not done or not stopped or not parts:
        raise ProviderError("PROVIDER_ERROR")
    if not metered:
        raise ProviderError("USAGE_MISSING")
    if not counts["input_tokens"] or not counts["output_tokens"]:
        raise ProviderError("INCOMPLETE_RESPONSE")
    return "".join(parts)


@dataclass
class _Dispatch:
    # Private to a winning dispatch. Public telemetry can never authorize or settle.
    handed_off: bool = False
    usd: str | None = None


def _input_only(reply: dict) -> bool:
    """Input-only billing is possible for a refusal or an empty failed response."""
    items = reply.get("output")
    if items == [] and reply.get("status") in ("failed", "incomplete"):
        return True
    if not isinstance(items, list) or not all(isinstance(x, dict) for x in items):
        return False
    for x in items:
        if x.get("type") == "reasoning" and (
            x.keys()
            - {"type", "id", "status", "content", "summary", "encrypted_content"}
            or x.get("content") not in (None, [])
            or x.get("summary") not in (None, [])
            or x.get("encrypted_content") not in (None, "")
        ):
            return False
    messages = [x for x in items if x.get("type") != "reasoning"]
    if len(messages) != 1:
        return False
    msg = messages[0]
    parts = msg.get("content")
    return (
        msg.get("type") == "message"
        and not msg.keys() - {"id", "role", "type", "status", "phase", "content"}
        and msg.get("role") == "assistant"
        and msg.get("status") == "completed"
        and isinstance(parts, list)
        and len(parts) == 1
        and isinstance(parts[0], dict)
        and parts[0].get("type") == "refusal"
        and not parts[0].keys() - {"type", "refusal", "text"}
        and isinstance(parts[0].get("refusal"), str)
        and parts[0].get("text") in (None, "")
    )


def _responses(
    reply: dict, profile: dict, telemetry: Telemetry, dispatch: _Dispatch
) -> str:
    if reply.get("model") != profile["model"]:
        raise ProviderError("MODEL_MISMATCH")
    if (
        reply.get("object") != "response"
        or not isinstance(reply.get("id"), str)
        or not reply["id"]
        or reply.get("service_tier", "default") != "default"
    ):
        raise ProviderError("PROVIDER_ERROR")
    details = reply.get("incomplete_details")
    limited = (
        reply.get("status") == "incomplete"
        and isinstance(details, dict)
        and details.get("reason") == "max_output_tokens"
    )
    try:
        counts = usage(reply.get("usage"), chat=False)
    except ProviderError:
        if limited:
            raise ProviderError("OUTPUT_LIMIT") from None
        raise
    details = reply["usage"].get("input_tokens_details") or {}
    writes = details.get("cache_write_tokens", 0)
    if (
        not counts["input_tokens"]
        or (not counts["output_tokens"] and not _input_only(reply))
        or "cached_tokens" not in counts
        or type(writes) is not int
        or writes != 0
    ):
        raise ProviderError("OUTPUT_LIMIT" if limited else "USAGE_MISSING")
    dispatch.usd = usd(Rates(**profile["rates"]).charge(counts))
    telemetry.usage(token_usage=counts, cost_usd=dispatch.usd)
    if limited:
        raise ProviderError("OUTPUT_LIMIT")
    if (
        counts["output_tokens"] > profile["max_output_tokens"]
        or counts["total_tokens"] > CONTEXT
    ):
        raise ProviderError("BUDGET_EXHAUSTED")
    if (
        reply.get("status") != "completed"
        or reply.get("error") is not None
        or reply.get("incomplete_details") is not None
    ):
        raise ProviderError("INCOMPLETE_RESPONSE")
    if reply.get("store") is not False:
        raise ProviderError("PROVIDER_ERROR")
    output = reply.get("output")
    if not isinstance(output, list) or not all(isinstance(x, dict) for x in output):
        raise ProviderError("PROVIDER_ERROR")
    messages = [x for x in output if x.get("type") != "reasoning"]
    if len(messages) != 1:
        raise ProviderError("PROVIDER_ERROR")
    msg = messages[0]
    parts = msg.get("content")
    if (
        msg.get("type") != "message"
        or msg.get("role") != "assistant"
        or msg.get("status") != "completed"
        or not isinstance(parts, list)
        or len(parts) != 1
        or not isinstance(parts[0], dict)
    ):
        raise ProviderError("PROVIDER_ERROR")
    part = parts[0]
    if part.get("type") == "refusal" or part.get("refusal") is not None:
        raise ProviderError("MODEL_REFUSAL")
    if part.get("type") != "output_text" or not isinstance(part.get("text"), str):
        raise ProviderError("PROVIDER_ERROR")
    return part["text"]


async def post(
    base: str,
    profile: dict,
    body: dict,
    telemetry: Telemetry,
    *,
    api_key: str | None = None,
    permit: Permit | None = None,
    deadline: asyncio.Timeout | None = None,
) -> str:
    # The caller may retain a mutable reference across our first await.
    if permit is not None:
        profile = deepcopy(profile)
    chat = profile["provider"] == profiles.LOCAL
    if chat:
        if permit is not None:
            raise ProviderError("REQUEST_DENIED")
    elif (
        profile["provider"] not in (profiles.API, profiles.MOCK)
        or type(permit) is not Permit
        or type(permit.ledger) is not Ledger
        or not profile["max_request_usd"]
        or body.get("max_output_tokens") != profile["max_output_tokens"]
    ):
        raise ProviderError("REQUEST_DENIED")
    payload = prompts.serialize(body)
    wire, body_sha256 = digest(body), sha256(payload).hexdigest()
    expected = b"text/event-stream" if chat else b"application/json"
    path = "/chat/completions" if chat else "/responses"
    headers = {"Content-Type": "application/json", "Accept": expected.decode()}
    tls = None
    if profile["provider"] == profiles.API:
        if base != profiles.OPENAI or not api_key:
            raise ProviderError("REQUEST_DENIED")
        tls = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        tls.load_verify_locations(cafile=certifi.where())
        headers["Authorization"] = "Bearer " + api_key
    elif profiles.loopback(base) != base or api_key is not None:
        raise ProviderError("REQUEST_DENIED")
    if profile["endpoint_hash"] != digest(base):
        raise ProviderError("PROFILE_MISMATCH")
    # Preserve brackets around a literal IPv6 loopback address in HTTP/1.1.
    headers["Host"] = urlsplit(base).netloc

    dispatch = _Dispatch()
    owner = None
    if permit:
        profiles.validate(profile)
        scope = telemetry.billing_scope
        owner = await acquire(
            lambda stopped: permit.ledger.claim(
                permit, profile, scope, wire, body_sha256, stopped
            ),
            permit.ledger.abandon,
            deadline=deadline,
        )

    async def trace(event: str, _info: dict) -> None:
        if event == "http11.send_request_body.complete" and permit:
            await asyncio.to_thread(permit.ledger.sent, owner)
        if event == "http11.send_request_headers.started":
            if permit:
                check_price(profile)
            telemetry.authorize_send()
        if event == "http11.send_request_body.started":
            telemetry.authorize_send()
            if permit:
                await asyncio.to_thread(permit.ledger.dispatch, owner)
                check_price(profile)
                telemetry.authorize_send()
            if telemetry.queued_ns is not None:
                telemetry.usage(
                    queue_ms=(telemetry.clock() - telemetry.queued_ns) / 1e6
                )
            if not chat:
                # A sent request with missing usage has unknown cost.
                telemetry.fields.pop("cost_usd", None)
            telemetry.usage(
                wire_sends=1,
                wire_hash=wire,
                wire_body_sha256=body_sha256,
            )
            dispatch.handed_off = True
            telemetry.inflight = True

    try:
        if permit:
            check_price(profile)
        telemetry.authorize_send()
        async with httpcore.AsyncConnectionPool(retries=0, ssl_context=tls) as pool:
            try:
                async with pool.stream(
                    "POST",
                    base + path,
                    headers=headers,
                    content=payload,
                    extensions={"trace": trace},
                ) as response:
                    if response.status == 429:
                        raise ProviderError("RATE_LIMIT")
                    if response.status >= 500:
                        raise ProviderError("MODEL_UNAVAILABLE")
                    if response.status != 200:
                        raise ProviderError("REQUEST_DENIED")
                    types = [
                        v.lower().split(b";")[0].strip()
                        for k, v in response.headers
                        if k.lower() == b"content-type"
                    ]
                    if types != [expected] or not dispatch.handed_off:
                        raise ProviderError("PROVIDER_ERROR")
                    if chat:
                        return await _chat(response, profile, telemetry)
                    raw = b"".join([piece async for piece in content(response)])
                    return _responses(_json(raw), profile, telemetry, dispatch)
            except (OSError, httpcore.NetworkError, httpcore.ProtocolError):
                raise ProviderError("MODEL_UNAVAILABLE") from None
    finally:
        # This describes our HTTP exchange only. A local disconnect cannot
        # establish that the provider stopped processing a sent request.
        telemetry.inflight = False
        if permit and dispatch.handed_off and not asyncio.current_task().cancelling():
            await asyncio.to_thread(permit.ledger.settle, owner, dispatch.usd)
        elif permit:
            # Cancellation cannot wait for a writer. A possible send keeps its
            # full reservation until the owner can record the outcome.
            await cleanup(
                lambda: permit.ledger.settle(
                    owner, dispatch.usd, handed_off=dispatch.handed_off
                ),
                deadline=deadline,
            )
