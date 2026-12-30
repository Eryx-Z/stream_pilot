"""Partial turns consume real receipts once, even when other reads are queued."""

import asyncio
import json

import pytest

from streampilot import (
    Agent,
    Finish,
    Limits,
    PendingRead,
    ProposalProtocol,
    ReadTool,
    Text,
    ToolCall,
    Wait,
)
from streampilot.agent import AgentRuntime, TaskProgress, dump_trace, replay_trace
from streampilot.reads import Step, guarded_agent


def test_partial_reads_requires_explicit_boolean():
    for factory in (Agent, AgentRuntime):
        with pytest.raises(TypeError, match="partial_reads"):
            factory(None, {}, verify=lambda *_: True, partial_reads="false")


async def test_dependency_can_use_only_the_receipt_visible_at_start(task_factory):
    started, release = asyncio.Event(), asyncio.Event()
    calls, turns, authorizations = [], [], []
    payload = {"items": [{"key": 7}]}
    slow = PendingRead("m1.t2", ToolCall("B", payload))

    async def read(call):
        calls.append(call)
        if call.name == "A":
            await started.wait()
            return {"path": "file"}
        if call.name == "B":
            started.set()
            await release.wait()
            return "checked"
        return call.arguments["source"]["path"]

    def grant(turn, call):
        if call.name == "C":
            authorizations.append(turn)
        return True

    def progress(turn):
        if turn.pending:
            turn.pending[0].call.arguments.clear()
        return TaskProgress(("A", "B", "C"), lambda call: call.name)

    async def model(turn):
        turns.append(turn)
        if not turn.receipts:
            yield ToolCall("A")
            yield slow.call
        elif len(turn.receipts) == 1:
            turn.pending[0].call.arguments["items"][0]["key"] = 0
            yield ToolCall("C", {"source": turn.receipts[0].value})
        elif turn.pending:
            yield Wait()
        else:
            yield Text("verified")
            yield Finish()

    tool = ReadTool(read, grant)
    agent = guarded_agent(
        model,
        dict.fromkeys("ABC", tool),
        protocol=ProposalProtocol(),
        progress=progress,
        verify=lambda turn, text: not turn.pending and text == "verified",
        steps={
            "a": Step("A"),
            "b": Step("B"),
            "c": Step("C", after="a", into=("source",)),
        },
        concurrency=2,
        capacity=1,
        partial_reads=True,
    )
    async with agent.start("go", timeout=2) as session:
        async for event in session.events():
            if event.kind == "idle.start" and len(turns) == 3:
                release.set()
        result = await session.result()

    assert result.reason == "VERIFIED"
    assert calls == [
        ToolCall("A"),
        slow.call,
        ToolCall("C", {"source": {"path": "file"}}),
    ]
    assert [t.inference_id for t in turns] == ["m1", "m2", "m3", "m4"]
    assert turns[1].progress == {
        "A": "has_receipts",
        "B": "in_progress",
        "C": "not_started",
    }
    assert authorizations[0].pending == turns[2].pending == (slow,)
    assert authorizations[0].progress is None
    assert [(r.call_id, r.value) for r in result.receipts] == [
        ("m1.t1", {"path": "file"}),
        ("m2.t1", "file"),
        ("m1.t2", "checked"),
    ]
    events = replay_trace(dump_trace(result))
    assert [t.input_seq for t in turns] == [
        e.seq for e in events if e.kind in ("user.message", "tool.completed")
    ]


@pytest.mark.parametrize(
    "options",
    [
        {},
        {"partial_reads": True, "limits": Limits(max_requests=2)},
        {"partial_reads": True, "limits": Limits(max_tools=2)},
    ],
)
async def test_batch_default_and_reserved_final_turn(options, task_factory):
    release = asyncio.Event()
    turns = []

    async def read(call):
        if call.name == "B":
            await release.wait()
        return call.name

    async def model(turn):
        turns.append(turn)
        if not turn.receipts:
            yield ToolCall("A")
            yield ToolCall("B")
        else:
            yield Text("ok")
            yield Finish()

    agent = Agent(
        model,
        dict.fromkeys("AB", ReadTool(read, lambda *_: True)),
        verify=lambda *_: True,
        protocol=ProposalProtocol(),
        **options,
    )
    async with agent.start("go", timeout=2) as session:
        async for event in session.events():
            if event.kind == "tool.completed":
                release.set()
        result = await session.result()
    assert result.reason == "VERIFIED"
    assert len(turns) == 2 and len(turns[1].receipts) == 2
    assert json.loads(dump_trace(result))["format"] == "streampilot.events.v1"


@pytest.mark.parametrize("error", ["DENIED", "FAILED", "TIMEOUT", None])
async def test_busy_stream_batches_receipts_and_waits_for_new_input(
    error, task_factory
):
    # Hold the first generation open until A and B have both settled.
    settled, release = asyncio.Event(), asyncio.Event()
    turns = []

    async def read(call):
        if call.name == "C":
            await release.wait()
        if call.name == "A":
            if error == "FAILED":
                raise ValueError
            if error == "TIMEOUT":
                raise TimeoutError
        return call.name

    async def model(turn):
        turns.append(turn)
        if not turn.receipts:
            for name in "ABC":
                yield ToolCall(name)
            await settled.wait()
        elif turn.pending:
            yield Wait()
        else:
            yield Text("ok")
            yield Finish()

    tool = ReadTool(read, lambda _, c: c.name != "A" or error != "DENIED")
    agent = Agent(
        model,
        dict.fromkeys("ABC", tool),
        verify=lambda *_: True,
        protocol=ProposalProtocol(),
        partial_reads=True,
    )
    async with agent.start("go", timeout=2) as session:
        async for e in session.events():
            if e.kind == "tool.completed" and e.source == "m1.t2":
                settled.set()
            if e.kind == "idle.start" and settled.is_set():
                release.set()
        result = await session.result()

    assert result.reason == "VERIFIED"
    assert [len(t.receipts) for t in turns] == [0, 2, 3]
    assert [r.error for r in turns[1].receipts] == [error, None]
    assert turns[1].pending == (PendingRead("m1.t3", ToolCall("C")),)
    replay_trace(dump_trace(result))


@pytest.mark.parametrize(
    "mode", ["shared", "failed", "timeout", "new_scope", "repeat", "no_scope", "denied"]
)
async def test_inflight_reuse_requires_permission_and_matching_version(
    mode, task_factory
):
    release = asyncio.Event()
    calls, grants, turns = [], [], []

    def authorize(turn, call):
        if call.name == "B":
            grants.append(turn.inference_id)
            return mode != "denied" or not turn.pending
        return True

    def scope(turn, call):
        if mode == "no_scope":
            return None
        return ("task", turn.inference_id if mode == "new_scope" else "v1")

    async def read(call):
        if call.name == "B":
            calls.append(call)
            await release.wait()
            if mode == "failed":
                raise ValueError
            if mode == "timeout":
                raise TimeoutError
        return call.name

    async def model(turn):
        turns.append(turn)
        if not turn.receipts:
            yield ToolCall("A")
            yield ToolCall("B", {"a": 0, "b": 1})
        elif turn.inference_id == "m2":
            yield ToolCall("B", {"b": 1, "a": 0})
        elif turn.pending:
            yield Wait()
        else:
            yield Text("done")
            yield Finish()

    tool = ReadTool(read, authorize, deduplicate=scope, allow_repeated=mode == "repeat")
    agent = Agent(
        model,
        dict.fromkeys("AB", tool),
        verify=lambda *_: True,
        protocol=ProposalProtocol(),
        partial_reads=True,
    )
    async with agent.start("go", timeout=2) as session:
        async for e in session.events():
            if e.source == "m2.t1" and e.kind in (
                "tool.coalesced",
                "tool.denied",
                "tool.started",
            ):
                release.set()
        result = await session.result()
    assert result.reason == "VERIFIED"
    assert grants == ["m1", "m2"]
    shared = mode in ("shared", "failed", "timeout")
    assert len(calls) == (1 if shared or mode == "denied" else 2)
    assert len(result.receipts) == (2 if shared else 3)
    if shared:
        assert len(turns) == 3
        assert result.receipts[1].error == (None if mode == "shared" else mode.upper())
        assert result.receipts[1].call_id == "m1.t2"
    if mode == "denied":
        assert any(r.error == "DENIED" for r in result.receipts)
    events = replay_trace(dump_trace(result))
    assert [e.detail for e in events if e.kind == "tool.coalesced"] == (
        ["m1.t2"] if shared else []
    )


@pytest.mark.parametrize(
    "frames,reason",
    [
        ([Text("draft"), Wait()], "INVALID_WAIT"),
        ([ToolCall("C"), Wait()], "INVALID_WAIT"),
        ([Wait(), Finish()], "FRAME_AFTER_TERMINAL"),
        ([Wait()], "INVALID_WAIT"),
    ],
)
async def test_wait_must_be_the_only_frame_and_requires_pending(frames, reason):
    async def read(call):
        if call.name == "B":
            await asyncio.Event().wait()

    async def model(turn):
        if len(frames) > 1 and not turn.receipts:
            yield ToolCall("A")
            yield ToolCall("B")
        else:
            for frame in frames:
                yield frame

    runtime = AgentRuntime(
        model,
        dict.fromkeys("ABC", ReadTool(read, lambda *_: True)),
        verify=lambda *_: True,
        partial_reads=True,
    )
    result = await runtime.run("go", timeout=2)
    assert result.reason == reason
    replay_trace(dump_trace(result))


@pytest.mark.parametrize("explicit_wait", [False, True])
async def test_late_duplicate_cannot_spend_another_request(
    monkeypatch, task_factory, explicit_wait
):
    release = asyncio.Event()
    turns, completed = [], []

    async def read(call):
        if call.name == "B":
            await release.wait()
        return call.name

    async def model(turn):
        turns.append(turn)
        if not turn.receipts:
            yield ToolCall("A")
            yield ToolCall("B")
        elif turn.pending:
            if explicit_wait:
                yield Wait()
        else:
            yield Text("done")
            yield Finish()

    runtime = AgentRuntime(
        model,
        dict.fromkeys("AB", ReadTool(read, lambda *_: True)),
        partial_reads=True,
        verify=lambda *_: True,
    )
    post = runtime._post

    def capture(notice):
        if notice.kind == "tool.completed":
            completed.append(notice)
        post(notice)

    monkeypatch.setattr(runtime, "_post", capture)
    job = asyncio.create_task(runtime.run("go", timeout=2))
    injected = False
    async for event in runtime.listen():
        if event.kind == "idle.start" and len(turns) >= 2:
            if not injected:
                # A has already been consumed and m2 has ended. A late copy of
                # that worker's exit can wake the loop, but cannot wake the model.
                post(completed[0])
                injected = True
            else:
                release.set()
    result = await job
    assert injected and result.reason == "VERIFIED"
    assert [len(turn.receipts) for turn in turns] == [0, 1, 2]
    assert [r.call_id for r in result.receipts] == ["m1.t1", "m1.t2"]
    replay_trace(dump_trace(result))
