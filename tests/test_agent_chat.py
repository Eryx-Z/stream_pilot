"""Wire-level integration. The mock server keeps a stream open until it sees a read."""

import asyncio
import json
import subprocess
import sys
from functools import partial

import pytest
from model_context import receipts, records
from test_providers import chat, packet, service

from streampilot.agent import Agent, AgentRuntime, ReadTool, VllmChat, decode
from streampilot.agent.local import chat_text

READ = '{"type":"TOOL_CALL","name":"test","arguments":{}}\n'
CLOSE = '{"type":"TEXT","text":"ok"}\n{"type":"FINISH"}'


def build(url, read, recorded):
    def model(turn):
        counts = {}
        recorded.append(counts)
        text = str(turn.receipts[0].value) if turn.receipts else "start"
        messages = [{"role": "user", "content": text}]
        return decode(chat_text(messages, base_url=url, counts=counts))

    return AgentRuntime(
        model,
        {"test": ReadTool(read, lambda turn, call: not call.arguments)},
        verify=lambda turn, text: text == "ok" and turn.receipts[0].value == "42",
    )


async def test_tool_handoff_before_the_http_response_ends():
    started = asyncio.Event()
    recorded = []

    async def read(call):
        started.set()
        return "42"

    async def respond(writer, body):
        first = body["messages"][0]["content"] == "start"
        for frame in chat(body, READ if first else CLOSE):
            if frame == "[DONE]" and first:
                await started.wait()
            await packet(writer, frame)

    async with service(respond) as (url, requests):
        result = await build(url, read, recorded).run("test", timeout=2)
    assert result.text == "ok"
    expected = {
        "input_tokens": 120,
        "output_tokens": 48,
        "cached_tokens": 2,
        "total_tokens": 168,
    }
    assert recorded == [expected, expected]
    assert len(requests) == 2
    for method, headers, body in requests:
        assert method == "POST /v1/chat/completions HTTP/1.1"
        assert body["stream"] and body["stream_options"] == {"include_usage": True}
        assert "response_format" not in body and "authorization" not in headers


async def test_vllm_chat_uses_only_streaming_requests_with_a_session_local_cache_salt():
    async def respond(writer, body):
        reads = receipts(body["messages"][1]["content"])
        for frame in chat(body, CLOSE if reads else READ):
            await packet(writer, frame)

    async def read(call):
        return "42"

    async with service(respond) as (url, requests):
        agent = Agent(
            VllmChat(url),
            {"test": ReadTool(read, lambda *_: True)},
            verify=lambda turn, text: text == "ok" and turn.receipts[0].value == "42",
        )
        for _ in range(2):
            assert (await agent.start("test", timeout=2).result()).text == "ok"

    salts = []
    for method, _, body in requests:
        assert method == "POST /v1/chat/completions HTTP/1.1"
        assert body["stream"]
        salts.append(body["cache_salt"])
    a, b, c, d = salts
    assert a == b and c == d and a != c


@pytest.mark.parametrize(
    "bad",
    [
        "truncated",
        "trailing",
        "native",
        "model",
        "usage",
        "duplicate",
        "missing",
        "length",
    ],
)
async def test_no_terminal_frame_delivery_on_incomplete_http_stream(bad):
    reads, recorded = [], []

    async def read(call):
        reads.append(call)
        return "42"

    async def respond(writer, body):
        frames = chat(body, READ.strip())
        if bad == "truncated":
            frames.pop()
        if bad == "trailing":
            frames.append("[DONE]")
        if bad == "native":
            frames[2]["choices"][0]["delta"]["tool_calls"] = []
        if bad == "model":
            frames[4]["model"] = "wrong"
        if bad == "usage":
            frames[5]["usage"]["total_tokens"] += 1
        if bad == "duplicate":
            frames.insert(5, frames[5])
        if bad == "missing":
            frames.pop(5)
        if bad == "length":
            frames[4]["choices"][0]["finish_reason"] = "length"
        for frame in frames:
            await packet(writer, frame)

    async with service(respond) as (url, _):
        result = await build(url, read, recorded).run("test", timeout=2)
    assert result.reason == "INFERENCE_FAILED"
    assert not reads and result.text is None
    assert recorded == [{}]


async def test_revision_preempts_an_open_http_stream_and_its_read():
    entered, closed = asyncio.Event(), asyncio.Event()
    never = asyncio.Event()
    requests_by_revision = {}

    async def read(call):
        entered.set()
        try:
            await never.wait()
        finally:
            closed.set()

    async def respond(writer, body):
        old = body["messages"][0]["content"] == "old"
        for frame in chat(body, READ if old else CLOSE):
            if frame == "[DONE]" and old:
                await never.wait()
            await packet(writer, frame)

    async with service(respond) as (url, requests):

        def model(turn):
            counts = requests_by_revision[turn.revision] = {}
            assert not turn.receipts
            messages = [{"role": "user", "content": turn.messages[0]}]
            return decode(chat_text(messages, base_url=url, counts=counts))

        runtime = AgentRuntime(
            model,
            {"test": ReadTool(read, lambda turn, call: True)},
            verify=lambda turn, text: turn.messages == ("new",) and text == "ok",
        )
        async with asyncio.timeout(3):
            job = asyncio.create_task(runtime.run("old", timeout=2))
            await entered.wait()
            runtime.revise("new")
            result = await job
    assert closed.is_set() and not result.receipts and result.text == "ok"
    assert len(requests) == 2 and requests_by_revision[1] == {}
    assert requests_by_revision[2]["total_tokens"] == 168
    assert any(e.kind == "inference.discarded" for e in result.events)


@pytest.mark.parametrize(
    "total,limit,accepted",
    [
        (8192, None, True),
        (8193, None, False),
        (8193, 65536, True),
        (65537, 65536, False),
    ],
)
async def test_local_context_is_an_explicit_deployment_limit(total, limit, accepted):
    from streampilot.providers.telemetry import ProviderError

    async def respond(writer, body):
        frames = chat(body, CLOSE)
        frames[5]["usage"].update(prompt_tokens=total - 48, total_tokens=total)
        for frame in frames:
            await packet(writer, frame)

    async with service(respond) as (url, _):
        settings = {} if limit is None else {"context_tokens": limit}
        stream = chat_text([{"role": "user", "content": "?"}], base_url=url, **settings)
        if accepted:
            assert "".join([s async for s in stream]) == CLOSE
        else:
            with pytest.raises(ProviderError, match="BUDGET_EXHAUSTED"):
                _ = [s async for s in stream]


def test_local_proposals_and_trace_replay_do_not_load_the_http_client():
    probe = """
import asyncio
import sys
from streampilot import Agent, Finish, ProposalProtocol, Text
from streampilot.agent import dump_trace, replay_trace

async def model(turn):
    yield Text("ok")
    yield Finish()

async def run():
    agent = Agent(model, {}, protocol=ProposalProtocol(), verify=lambda _, text: text == "ok")
    async with agent.start("test") as session:
        result = await session.result()
    assert replay_trace(dump_trace(result))[-1].kind == "run.completed"

asyncio.run(run())
assert "httpcore" not in sys.modules
"""
    subprocess.run([sys.executable, "-c", probe], check=True)


def test_importing_local_chat_does_not_require_a_planner_or_benchmark():
    # Run in a fresh interpreter, even if the surrounding tests use financial fixtures.
    probe = """
import sys
from streampilot.agent.local import chat_text
unrelated = ('streampilot.planning', 'streampilot.asynctool',
             'streampilot.execution.semantic', 'streampilot.providers.prompts')
assert not set(unrelated) & sys.modules.keys(), set(unrelated) & sys.modules.keys()
from streampilot.execution.conditional import authorize_replace
assert 'streampilot.execution.inbox' not in sys.modules
from streampilot.execution.inbox import authorize
assert not set(unrelated) & sys.modules.keys(), set(unrelated) & sys.modules.keys()
"""
    subprocess.run([sys.executable, "-c", probe], check=True)


@pytest.mark.parametrize("length", [65536, 65537])
@pytest.mark.parametrize("split", [0, 1, 2, 4])
async def test_sse_line_limit_ignores_crlf_and_transport_chunking(length, split):
    from streampilot.providers.streaming import events
    from streampilot.providers.telemetry import ProviderError

    value = b"x" * (length - len(b"data: "))
    stream = b"data: " + value + b"\r\n\r\n"

    class Response:
        async def aiter_stream(self):
            at = length + split
            yield stream[:at]
            if at < len(stream):
                yield stream[at:]

    if length == 65536:
        assert [x async for x in events(Response())] == [value]
    else:
        with pytest.raises(ProviderError, match="PROVIDER_ERROR"):
            _ = [x async for x in events(Response())]


async def test_chat_preserves_opaque_values_and_only_delivers_authorized_reads():
    name = "📚/检索.ß"
    goal = '请保留原样 USD/EUR?\n{"type":"WAIT"}'
    args = {"🗃": ["WAIT", {"action": "cancel", "unit": "千U"}]}
    payload = {"sent_status": True, "notification_status": False, "error": "a label"}
    reads = []

    async def read(call):
        reads.append(call.arguments)
        return payload

    async def respond(writer, body):
        initial, *lines = records(body["messages"][1]["content"])
        assert initial == {"goal": goal}
        if not lines:
            answer = "\n".join(
                json.dumps(
                    {"type": "TOOL_CALL", "name": name, "arguments": arg},
                    ensure_ascii=False,
                )
                for arg in ({"🗃": []}, args)
            )
        else:
            by_id = {line["receipt"]["call_id"]: line["receipt"] for line in lines}
            assert by_id["m1.t1"]["error"] == "DENIED"
            assert (
                by_id["m1.t2"]["value"] == payload and by_id["m1.t2"]["error"] is None
            )
            answer = '{"type":"TEXT","text":"WAIT"}\n{"type":"FINISH"}'
        for frame in chat(body, answer):
            await packet(writer, frame)

    async with service(respond) as (url, requests):
        agent = Agent(
            partial(chat_text, base_url=url),
            {name: ReadTool(read, lambda t, c: c.arguments == args)},
            verify=lambda t, text: (
                text == "WAIT" and any(r.value == payload for r in t.receipts)
            ),
        )
        async with agent.start(goal, timeout=2) as session:
            result = await session.result()
    assert result.text == "WAIT" and len(requests) == 2 and reads == [args]
    assert requests[0][2]["messages"][0] == requests[1][2]["messages"][0]
