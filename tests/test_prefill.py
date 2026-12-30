"""Observe background work from the same boundaries as a real chat session."""

import asyncio
import json
from unittest.mock import Mock

import pytest
from support.model_context import records
from support.model_service import chat, packet, service

from streampilot import (
    Agent,
    Finish,
    JsonlProtocol,
    Limits,
    ProposalProtocol,
    ReadTool,
    Text,
    ToolCall,
    VllmChat,
)
from streampilot.agent import Receipt, Turn, context, dump_trace, replay_trace
from streampilot.optimizations import prefill
from streampilot.optimizations.prefill import AsyncPrefill
from streampilot.reads import Step, guarded_agent

READ = '{"type":"TOOL_CALL","name":"fast","arguments":{}}\n'
BATCH = READ + READ.replace("fast", "slow")
END = '{"type":"TEXT","text":"ok"}\n{"type":"FINISH"}'


def tools(release, *, allow=True):
    async def read(call):
        if call.name == "slow":
            await release.wait()
        return call.name

    return {
        "fast": ReadTool(read, lambda *_: allow),
        "slow": ReadTool(read, lambda *_: True),
    }


async def test_plain_adapter_does_not_opt_in_by_exposing_an_attribute():
    release = asyncio.Event()

    async def propose(turn):
        if not turn.receipts:
            yield ToolCall("fast")
            yield ToolCall("slow")
        else:
            yield Text("ok")
            yield Finish()

    model = Mock(side_effect=propose)
    agent = Agent(
        model, tools(release), protocol=ProposalProtocol(), verify=lambda *_: True
    )
    async with agent.start("go", timeout=2) as session:
        async for event in session.events():
            if event.kind == "tool.completed":
                release.set()
        result = await session.result()
    assert result.text == "ok" and len(result.receipts) == 2
    model.on_read_wait.assert_not_called()


async def test_real_http_prefix_matches_next_request_and_output_is_ignored():
    protocol = AsyncPrefill(block_tokens=16)

    async def respond(writer, body):
        if body.get("stream"):
            first = len(records(body["messages"][1]["content"])) == 1
            for frame in chat(body, BATCH if first else END):
                await packet(writer, frame)
            return
        if "messages" in body:
            text = body["messages"][1]["content"]
            ids = list(text.encode()) + [999]
            reply = {"tokens": ids, "count": len(ids)}
        else:
            n = len(body["prompt"])
            reply = {
                "model": body["model"],
                "choices": [{"text": READ}],
                "usage": {
                    "prompt_tokens": n,
                    "completion_tokens": 1,
                    "total_tokens": n + 1,
                },
            }
        writer.write(json.dumps(reply).encode())
        await writer.drain()

    async with service(respond) as (url, requests):
        release = asyncio.Event()
        model = VllmChat(url)
        declarations = tools(release)
        # Enough bytes to span one more block than the mock's 120 input tokens.
        goal = "find " + "Ω" * 80
        for i in range(2):
            release.clear()
            agent = guarded_agent(
                model, declarations, protocol=protocol, verify=lambda *_: True
            )
            async with agent.start(goal, timeout=3) as session:
                async with asyncio.timeout(2):
                    while protocol.stats.completed <= i:
                        await asyncio.sleep(0.001)
                assert len(requests) == 5 * i + 4
                release.set()
                result = await session.result()
            assert result.text == "ok" and len(result.receipts) == 2
            assert all(
                "prefill" not in e.kind for e in replay_trace(dump_trace(result))
            )
            first, preview, probe, warm, last = [body for _, _, body in requests[-5:]]
            assert first["cache_salt"] == warm["cache_salt"] == last["cache_salt"]
            assert first["messages"][0] == preview["messages"][0] == last["messages"][0]
            text = preview["messages"][1]["content"]
            formal = last["messages"][1]["content"]
            assert formal.startswith(text + "\n")
            assert probe["messages"][1]["content"].startswith(text + "\n")
            assert warm["prompt"] == list(
                formal.encode()[: len(text.encode()) // 16 * 16]
            )
            assert len(warm["prompt"]) > 120
        assert requests[0][2]["cache_salt"] != requests[5][2]["cache_salt"]
        assert protocol.stats.prompt_tokens == len(warm["prompt"]) * 2


def fake_chat(monkeypatch, first=BATCH):
    prompts = []

    async def stream(model, messages, *, counts=None):
        prompts.append(messages)
        if counts is not None:
            counts["input_tokens"] = 24
        yield first if len(prompts) == 1 else END

    monkeypatch.setattr(VllmChat, "__call__", stream)
    return prompts


async def test_preview_survives_a_backend_consuming_the_prompt_in_place(monkeypatch):
    previews = []

    async def chat(model, messages, *, counts):
        # A backend may consume or rewrite its request in place.
        messages.clear()
        counts["input_tokens"] = 24
        yield BATCH

    async def warm(model, preview, probe, **options):
        previews.append(preview)
        return 128

    monkeypatch.setattr(VllmChat, "__call__", chat)
    monkeypatch.setattr(prefill, "warm", warm)
    adapter = AsyncPrefill().bind(
        VllmChat("http://127.0.0.1:9123/v1"), [], instructions="Read only", write=None
    )
    turn = Turn(1, "m1", 1, ("go",), (), ())
    assert [call async for call in adapter(turn)] == [
        ToolCall("fast"),
        ToolCall("slow"),
    ]
    await adapter.on_read_wait((Receipt("m1.t1", ToolCall("fast"), "ok"),))
    assert len(previews) == 1
    system, user = previews[0]
    assert system["content"].endswith("Read only")
    assert records(user["content"])[1]["receipt"]["value"] == "ok"


async def test_prefill_after_partial_inference_warms_the_settled_prompt(monkeypatch):
    release = asyncio.Event()
    prompts, previews = [], []

    async def stream(model, messages, *, counts):
        counts["input_tokens"] = 24
        prompts.append(messages)
        yield (
            BATCH,
            READ.replace("fast", "next"),
            READ.replace("fast", "last"),
            END,
        )[len(prompts) - 1]

    async def warm(model, preview, probe, **options):
        previews.append(preview)
        release.set()
        return 128

    monkeypatch.setattr(VllmChat, "__call__", stream)
    monkeypatch.setattr(prefill, "warm", warm)
    declarations = tools(release)
    declarations["next"] = declarations["last"] = declarations["fast"]
    agent = Agent(
        VllmChat("http://127.0.0.1:9123/v1"),
        declarations,
        protocol=AsyncPrefill(),
        partial_reads=True,
        limits=Limits(max_requests=4),
        verify=lambda *_: True,
    )
    result = await agent.start("go", timeout=2).result()
    assert result.text == "ok"
    initial, first, second, final = prompts
    (preview,) = previews
    assert '{"type":"WAIT"}' in first[0]["content"]
    assert first[0] == second[0]
    pending = records(first[1]["content"])[-1]
    assert pending["pending"][0]["call_id"] == "m1.t2"
    assert records(second[1]["content"])[-1] == pending
    assert initial[0] == preview[0] == final[0]
    assert preview[1]["content"].startswith(second[1]["content"] + "\n")
    assert records(preview[1]["content"])[-1]["receipt"]["call_id"] == "m3.t1"
    assert final[1]["content"].startswith(preview[1]["content"] + "\n")
    assert records(final[1]["content"])[-1] == {"pending": []}


async def test_skip_preview_when_only_the_extra_probe_line_exceeds_limit(monkeypatch):
    prompts = fake_chat(monkeypatch)
    warm = Mock()
    monkeypatch.setattr(prefill, "warm", warm)
    protocol = AsyncPrefill()
    adapter = protocol.bind(
        VllmChat("http://127.0.0.1:9123/v1"), [], instructions="", write=None
    )
    turn = Turn(1, "m1", 1, ("查询",), (), ())
    assert [call async for call in adapter(turn)] == [
        ToolCall("fast"),
        ToolCall("slow"),
    ]
    receipt = Receipt("m1.t1", ToolCall("fast"), "快")
    prefix = prompts[0][1]["content"] + "\n" + context.receipt_line(receipt)
    monkeypatch.setattr(context, "_LIMIT", len(prefix.encode()))

    await adapter.on_read_wait((receipt,))
    warm.assert_not_called()
    assert protocol.stats.skipped == 1 and protocol.stats.failed == 0


@pytest.mark.parametrize("action", ["cancel", "amend", "revise", "deadline"])
async def test_queued_preview_cannot_start_after_control_or_deadline(
    monkeypatch, action, advance_loop, task_factory
):
    fake_chat(monkeypatch)
    calls = []

    async def warm(*args, **kwargs):
        calls.append(args)
        return 128

    monkeypatch.setattr(prefill, "warm", warm)
    agent = Agent(
        VllmChat("http://127.0.0.1:9123/v1"),
        tools(asyncio.Event()),
        protocol=AsyncPrefill(),
        verify=lambda *_: True,
    )
    async with agent.start("old", timeout=2) as session:
        async for event in session.events():
            if event.kind == "tool.completed":
                # The listener is ready just before the preview's first tick.
                if action == "deadline":
                    advance_loop(3)
                elif action == "cancel":
                    session.cancel()
                else:
                    getattr(session, action)("new")
        result = await session.result()
    assert result.reason == {"deadline": "DEADLINE", "cancel": "CANCELLED"}.get(
        action, "VERIFIED"
    )
    assert not calls


@pytest.mark.parametrize("action", ["finish", "cancel", "amend", "revise", "deadline"])
async def test_pending_preview_is_cancelled_and_never_committed(monkeypatch, action):
    prompts = fake_chat(monkeypatch)
    started, stopped, release = (asyncio.Event() for _ in range(3))

    async def hold(*args, **kwargs):
        started.set()
        try:
            await asyncio.Event().wait()
        finally:
            stopped.set()

    monkeypatch.setattr(prefill, "warm", hold)
    protocol = AsyncPrefill()
    agent = Agent(
        VllmChat("http://127.0.0.1:9123/v1"),
        tools(release),
        protocol=protocol,
        verify=lambda *_: True,
    )
    timeout = 0.2 if action == "deadline" else 2
    async with agent.start("old", timeout=timeout) as session:
        await asyncio.wait_for(started.wait(), 1)
        if action == "finish":
            release.set()
        elif action == "cancel":
            session.cancel()
        elif action == "amend":
            session.amend("edit")
        elif action == "revise":
            session.revise("old")
        result = await session.result()
    assert protocol.stats.cancelled == 1 and stopped.is_set()
    if action in ("deadline", "cancel"):
        assert len(prompts) == 1
        assert result.reason == ("DEADLINE" if action == "deadline" else "CANCELLED")
        return
    assert len(prompts) == 2 and result.text == "ok"
    lines = records(prompts[1][1]["content"])
    if action == "revise":
        assert lines == [{"goal": "old"}]
    elif action == "amend":
        assert len(lines) == 3 and lines[-1] == {"amendment": "edit"}
        assert lines[1]["receipt"]["value"] == "fast" and not result.receipts
    else:
        assert [r["receipt"]["value"] for r in lines[1:]] == ["fast", "slow"]


@pytest.mark.parametrize("outcome", ["failed", "skipped", "completed"])
async def test_three_reads_get_one_preview_and_identical_formal_requests(
    monkeypatch, outcome
):
    calls = []

    async def run(protocol):
        release, last = asyncio.Event(), asyncio.Event()
        prompts = fake_chat(monkeypatch, BATCH + READ.replace("fast", "last"))

        async def warm(model, preview, probe, **options):
            calls.append(options)
            release.set()
            if outcome == "failed":
                raise RuntimeError("optional service is down")
            return 0 if outcome == "skipped" else 128

        monkeypatch.setattr(prefill, "warm", warm)

        async def tail(call):
            await last.wait()
            return "last"

        t = tools(release)
        t["last"] = ReadTool(tail, lambda *_: True)
        agent = Agent(
            VllmChat("http://127.0.0.1:9123/v1"),
            t,
            protocol=protocol,
            verify=lambda *_: True,
        )
        async with agent.start("go", timeout=2) as session:
            async for event in session.events():
                if event.kind == "tool.completed":
                    if event.source == "m1.t1" and isinstance(protocol, JsonlProtocol):
                        release.set()
                    if event.source == "m1.t2":
                        last.set()
            result = await session.result()
        assert result.text == "ok"
        return prompts, result.receipts

    protocol = AsyncPrefill(block_tokens=32)
    assert await run(protocol) == await run(JsonlProtocol())
    assert calls == [{"block_tokens": 32, "floor": 24}]
    assert getattr(protocol.stats, outcome) == 1


@pytest.mark.parametrize("block", [0, -1, False, 1.5])
def test_preflight_rejects_invalid_block_size(block):
    with pytest.raises(ValueError):
        AsyncPrefill(block_tokens=block)


def test_protocol_requires_supported_backend_and_bypasses_dedicated_writes():
    protocol = AsyncPrefill()
    with pytest.raises(TypeError, match="VllmChat"):
        protocol.bind(object(), [], instructions="", write=None)
    bound = protocol.bind(
        VllmChat("http://127.0.0.1:9123/v1"),
        [],
        instructions="",
        write={"name": "send"},
    )
    assert not hasattr(bound, "on_read_wait")


@pytest.mark.parametrize("case", ["denied", "last-request", "single"])
async def test_no_speculative_request_for_ineligible_reads(monkeypatch, case):
    release = asyncio.Event()
    calls = []
    fake_chat(monkeypatch, READ if case == "single" else BATCH)

    async def unexpected(*args, **kwargs):
        calls.append(args)

    monkeypatch.setattr(prefill, "warm", unexpected)
    agent = Agent(
        VllmChat("http://127.0.0.1:9123/v1"),
        tools(release, allow=case != "denied"),
        limits=Limits(max_requests=1 if case == "last-request" else 2),
        protocol=AsyncPrefill(),
        verify=lambda *_: True,
    )
    async with agent.start("go", timeout=2) as session:
        async for event in session.events():
            if event.kind == "idle.start":
                release.set()
        result = await session.result()
    assert result.reason == (
        "INFERENCE_LIMIT" if case == "last-request" else "VERIFIED"
    )
    assert not calls


async def test_multiple_batches_only_preheat_new_receipts(monkeypatch):
    previews, inputs = [], []
    release = asyncio.Event()
    second = (
        '{"type":"TOOL_CALL","name":"use","arguments":{"key":{"$ref":"m1.t1"}}}\n'
        + READ.replace("fast", "slow")
    )

    async def stream(model, messages, *, counts):
        inputs.append(messages[1]["content"])
        counts["input_tokens"] = 42
        release.clear()
        yield (BATCH, second, END)[len(inputs) - 1]

    async def warm(model, preview, probe, **options):
        previews.append(preview[1]["content"])
        release.set()
        return 80

    monkeypatch.setattr(VllmChat, "__call__", stream)
    monkeypatch.setattr(prefill, "warm", warm)

    async def read(call):
        if call.name == "slow":
            await release.wait()
        return call.name

    agent = guarded_agent(
        VllmChat("http://127.0.0.1:9123/v1"),
        {
            name: ReadTool(read, lambda *_: True, allow_repeated=True)
            for name in ("fast", "slow", "use")
        },
        steps={"a": Step("fast"), "b": Step("use", after="a", into=("key",))},
        references=True,
        protocol=AsyncPrefill(),
        verify=lambda *_: True,
    )
    result = await agent.start("go", timeout=2).result()
    assert result.text == "ok" and len(previews) == 2
    assert result.receipts[2].call == ToolCall("use", {"key": "fast"})
    for i, preview in enumerate(previews):
        assert preview.startswith(inputs[i] + "\n")
        assert inputs[i + 1].startswith(preview + "\n")
        assert len(records(preview)) == 2 * i + 2
