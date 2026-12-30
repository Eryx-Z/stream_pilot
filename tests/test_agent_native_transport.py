"""Exercise the local Responses stream against an in-process HTTP server."""

import asyncio
from urllib.parse import urlsplit

import pytest
from support.model_service import packet, service

from streampilot.agent.local import response_events
from streampilot.providers.streaming import QWEN4, events
from streampilot.providers.telemetry import ProviderError

REQUEST = {
    "instructions": "Read the context.",
    "input": [{"role": "user", "content": '{"goal": "Ω"}'}],
    "tools": [{"type": "function", "name": "get"}],
    "parallel_tool_calls": True,
}
USAGE = {"input_tokens": 12, "output_tokens": 4, "total_tokens": 16}
DELTA = {"type": "response.output_text.delta", "delta": "Ω"}


def completed(**fields):
    return {
        "type": "response.completed",
        "response": {"model": QWEN4, "status": "completed", "usage": USAGE} | fields,
    }


@pytest.mark.parametrize("sentinel", [False, True])
async def test_loopback_responses_streams_before_eof_and_only_then_records_usage(
    sentinel,
):
    release = asyncio.Event()
    counts = {}
    finish = completed(
        model="local",
        usage=USAGE | {"input_tokens_details": {"cached_tokens": 3}},
    )

    async def respond(writer, body):
        writer.write(b": heartbeat\n\nevent: response.output_text.delta\r\n")
        await packet(writer, DELTA)
        await release.wait()
        await packet(writer, finish)
        if sentinel:
            await packet(writer, "[DONE]")

    async with service(respond) as (url, requests), asyncio.timeout(2):
        stream = response_events(REQUEST, base_url=url, model="local", counts=counts)
        assert await anext(stream) == DELTA
        release.set()
        assert await anext(stream) == finish
        assert not counts
        assert [frame async for frame in stream] == []
    assert counts == USAGE | {"cached_tokens": 3}
    ((method, headers, body),) = requests
    assert method == "POST /v1/responses HTTP/1.1"
    assert headers["host"] == urlsplit(url).netloc
    assert "authorization" not in headers
    assert body == REQUEST | {
        "model": "local",
        "stream": True,
        "store": False,
        "temperature": 0,
        "max_output_tokens": 1024,
    }


async def test_local_responses_can_explicitly_match_chat_sampling():
    from streampilot.agent.local import options

    async def respond(writer, body):
        await packet(writer, completed())

    async with service(respond) as (url, requests):
        stream = response_events(REQUEST, base_url=url, match_chat_sampling=True)
        assert [event async for event in stream] == [completed()]
    body = requests[0][2]
    for key in ("seed", "temperature", "chat_template_kwargs"):
        assert body[key] == options()[key]
    assert body["max_output_tokens"] == options()["max_tokens"]
    assert "stream_options" not in body and "messages" not in body
    assert body["store"] is False


async def test_closing_after_completion_does_not_drain_or_report_usage():
    async def respond(writer, body):
        await packet(writer, completed())
        await asyncio.Event().wait()

    counts = {}
    async with service(respond) as (url, _), asyncio.timeout(2):
        stream = response_events(REQUEST, base_url=url, counts=counts)
        assert await anext(stream) == completed()
        await stream.aclose()
    assert not counts


@pytest.mark.parametrize("empty", [True, False])
async def test_zero_output_tokens_require_an_explicit_empty_output_list(empty):
    usage = {"input_tokens": 10, "output_tokens": 0, "total_tokens": 10}
    frame = completed(usage=usage, output=[] if empty else [{"type": "message"}])

    async def respond(writer, body):
        await packet(writer, frame)

    counts = {}
    async with service(respond) as (url, _):
        stream = response_events(REQUEST, base_url=url, counts=counts)
        if empty:
            assert [event async for event in stream] == [frame] and counts == usage
        else:
            with pytest.raises(ProviderError, match="USAGE_MISSING"):
                await anext(stream)
            assert not counts


@pytest.mark.parametrize(
    "status, kind",
    [(307, "text/event-stream"), (500, "text/event-stream"), (200, "application/json")],
)
async def test_rejects_http_failure_or_wrong_content_type_without_retry(status, kind):
    async def respond(writer, body):
        await packet(writer, completed())

    async with service(respond, status=status, kind=kind) as (url, requests):
        with pytest.raises(ProviderError, match="PROVIDER_ERROR"):
            await anext(response_events(REQUEST, base_url=url))
    assert len(requests) == 1


@pytest.mark.parametrize(
    "frames, error",
    [
        ([DELTA], "INCOMPLETE_RESPONSE"),
        (["[DONE]"], "PROVIDER_ERROR"),
        ([completed(), "[DONE]", "[DONE]"], "PROVIDER_ERROR"),
        ([completed(), DELTA], "PROVIDER_ERROR"),
        ([completed(), "[DONE]", DELTA], "PROVIDER_ERROR"),
        ([completed(model="other")], "MODEL_MISMATCH"),
        (
            [{"type": "response.created", "response": {"model": "other"}}],
            "MODEL_MISMATCH",
        ),
        ([completed(usage=None)], "USAGE_MISSING"),
        ([completed(usage=USAGE | {"total_tokens": 5})], "USAGE_MISSING"),
        (
            [completed(usage=USAGE | {"input_tokens": 8190, "total_tokens": 8194})],
            "BUDGET_EXHAUSTED",
        ),
        (
            [completed(usage=USAGE | {"output_tokens": 1025, "total_tokens": 1037})],
            "BUDGET_EXHAUSTED",
        ),
    ],
)
async def test_invalid_envelopes_and_trailers_discard_counts(frames, error):
    async def respond(writer, body):
        for frame in frames:
            await packet(writer, frame)

    counts = {}
    async with service(respond) as (url, requests):
        with pytest.raises(ProviderError, match=error):
            _ = [f async for f in response_events(REQUEST, base_url=url, counts=counts)]
    assert not counts and len(requests) == 1


@pytest.mark.parametrize("bad", ["mismatch", "duplicate", "truncated", "oversize"])
async def test_named_events_still_require_bounded_complete_matching_data(bad):
    async def respond(writer, body):
        if bad == "mismatch":
            writer.write(b"event: response.created\n")
        if bad == "duplicate":
            writer.write(b"event: response.completed\nevent: response.completed\n")
        await packet(writer, completed())
        if bad == "truncated":
            writer.write(b"data: [DONE]\n")
        if bad == "oversize":
            writer.write(b":" + b"x" * 65536 + b"\n\n")

    async with service(respond) as (url, _):
        with pytest.raises(ProviderError, match="PROVIDER_ERROR"):
            _ = [f async for f in response_events(REQUEST, base_url=url)]


async def test_chat_sse_remains_data_only():
    class Response:
        async def aiter_stream(self):
            yield b"event: response.created\ndata: {}\n\n"

    with pytest.raises(ProviderError, match="PROVIDER_ERROR"):
        await anext(events(Response()))


async def test_local_request_rejects_other_hosts_and_overrides_before_sending():
    async def respond(writer, body):
        pytest.fail("request should have been rejected")

    async with service(respond) as (url, requests):
        with pytest.raises(ValueError):
            await anext(response_events(REQUEST, base_url="https://example.org/v1"))
        with pytest.raises(ValueError):
            await anext(response_events(REQUEST, base_url=url, context_tokens=1024))
        for bad in ({"model": "override"}, {"input": []}, {"parallel_tool_calls": 1}):
            with pytest.raises(ValueError):
                await anext(response_events(REQUEST | bad, base_url=url))
    assert requests == []
