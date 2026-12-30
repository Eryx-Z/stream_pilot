"""The collection window delays only an otherwise eligible partial inference."""

import asyncio
import json
from unittest.mock import AsyncMock

import pytest

from streampilot import (
    Agent,
    Finish,
    Limits,
    ProposalProtocol,
    ReadTool,
    Text,
    ToolCall,
    Wait,
)
from streampilot.agent import AgentRuntime, dump_trace, replay_trace
from streampilot.agent.protocol import ObservedAdapter
from streampilot.reads import guarded_agent


@pytest.mark.parametrize(
    "value",
    [
        True,
        False,
        None,
        "5",
        -1,
        float("inf"),
        float("nan"),
        pytest.param(10**400, id="overflow"),
    ],
)
def test_window_requires_finite_nonnegative_milliseconds(value):
    for factory in (Agent, AgentRuntime, guarded_agent):
        error = ValueError if type(value) in (int, float) else TypeError
        with pytest.raises(error, match="coalesce_ms"):
            factory(None, {}, verify=lambda *_: True, coalesce_ms=value)


def reader(turns, gates, *, end_stream=None, **options):
    async def read(call):
        if call.name in gates:
            await gates[call.name].wait()
        return call.name

    async def model(turn):
        turns.append(turn)
        if turn.inference_id == "m1":
            yield ToolCall("A")
            for name in gates:
                yield ToolCall(name)
            if end_stream is not None:
                await end_stream.wait()
        elif turn.pending:
            yield Wait()
        else:
            yield Text("ok")
            yield Finish()

    tool = ReadTool(read, authorize=lambda *_: True)
    return guarded_agent(
        model,
        dict.fromkeys(["A", *gates], tool),
        protocol=ProposalProtocol(),
        verify=lambda turn, text: not turn.pending and text == "ok",
        **options,
    )


@pytest.mark.parametrize("options", [{}, {"coalesce_ms": 0}])
async def test_default_and_zero_wake_immediately(options, task_factory):
    turns, release = [], asyncio.Event()
    agent = reader(turns, {"B": release}, partial_reads=True, **options)
    async with agent.start("go", timeout=2) as session:
        async for event in session.events():
            if event.kind == "inference.started" and event.source == "m2":
                release.set()
        result = await session.result()
    assert result.reason == "VERIFIED"
    assert [len(turn.receipts) for turn in turns] == [0, 1, 2]
    events = replay_trace(dump_trace(result))
    assert not any("coalesce" in e.detail.split(",") for e in events)


async def test_runtime_keeps_dispatching_queued_reads_inside_window(task_factory):
    release = asyncio.Event()

    async def read(call):
        if call.name == "B":
            await release.wait()
        return call.name

    async def model(turn):
        if not turn.receipts:
            for name in "ABC":
                yield ToolCall(name)
        else:
            yield Text("".join(r.value for r in turn.receipts))
            yield Finish()

    preview = AsyncMock()
    runtime = AgentRuntime(
        ObservedAdapter(model, preview),
        dict.fromkeys("ABC", ReadTool(read, lambda *_: True)),
        verify=lambda turn, text: text == "ABC",
        concurrency=1,
        partial_reads=True,
        coalesce_ms=1000,
    )
    run = asyncio.create_task(runtime.run("go", timeout=2))
    async for event in runtime.listen():
        if event.kind == "idle.start" and "coalesce" in event.detail.split(","):
            release.set()
    result = await run
    assert result.reason == "VERIFIED"
    preview.assert_not_called()
    raw = dump_trace(result)
    assert json.loads(raw)["format"] == "streampilot.events.v3"
    events = replay_trace(raw)
    assert not any(e.kind == "reads.pending" or e.detail == "coalesce" for e in events)


async def test_window_starts_when_ready_and_flushes_when_all_return(
    advance_loop, task_factory
):
    turns, end_stream, release = [], asyncio.Event(), asyncio.Event()
    agent = reader(
        turns,
        {"B": release},
        end_stream=end_stream,
        partial_reads=True,
        coalesce_ms=1000.5,
    )
    async with agent.start("go", timeout=2.5) as session:
        async for event in session.events():
            if event.kind == "tool.completed" and event.source == "m1.t1":
                # A arrived while the model was busy. The whole window is still
                # available once the stream closes, even after this long delay.
                advance_loop(1.2)
                end_stream.set()
            if event.kind == "idle.start" and end_stream.is_set():
                release.set()
        result = await session.result()
    assert result.reason == "VERIFIED"
    assert [len(turn.receipts) for turn in turns] == [0, 2]
    events = replay_trace(dump_trace(result))
    assert not any(e.detail == "coalesce" for e in events)


async def test_new_receipt_does_not_extend_window(advance_loop, task_factory):
    turns, b, c = [], asyncio.Event(), asyncio.Event()
    agent = reader(turns, {"B": b, "C": c}, partial_reads=True, coalesce_ms=1000)
    settled = 0
    async with agent.start("go", timeout=1.5) as session:
        async for event in session.events():
            if event.kind == "tool.completed":
                settled += 1
            if event.kind == "idle.start" and settled == 1 and not b.is_set():
                advance_loop(0.7)
                b.set()
            if event.kind == "idle.start" and settled == 2 and len(turns) == 1:
                # The original 1s window expires before the session deadline.
                # If reset by B, the new window would outlive the session.
                advance_loop(0.5)
            if event.kind == "inference.started" and event.source == "m2":
                c.set()
        result = await session.result()
    assert result.reason == "VERIFIED"
    assert [len(t.receipts) for t in turns] == [0, 2, 3]
    assert [r.value for r in turns[1].receipts] == ["A", "B"]
    assert [p.call.name for p in turns[1].pending] == ["C"]
    events = replay_trace(dump_trace(result))
    assert [e.kind for e in events if e.detail == "coalesce"] == ["idle.end"]


@pytest.mark.parametrize(
    "options",
    [
        {"partial_reads": False},
        {"partial_reads": True, "limits": Limits(max_requests=2)},
        {"partial_reads": True, "limits": Limits(max_tools=2)},
    ],
)
async def test_window_cannot_enable_ineligible_partial_turns(
    options, advance_loop, task_factory
):
    turns, release = [], asyncio.Event()
    agent = reader(turns, {"B": release}, coalesce_ms=500, **options)
    settled = False
    async with agent.start("go", timeout=2) as session:
        async for event in session.events():
            if event.kind == "tool.completed":
                settled = True
            if event.kind == "idle.start" and settled and not release.is_set():
                advance_loop(1)
                release.set()
        result = await session.result()
    assert result.reason == "VERIFIED"
    assert [len(t.receipts) for t in turns] == [0, 2]
    events = replay_trace(dump_trace(result))
    assert not any("coalesce" in e.detail.split(",") for e in events)


@pytest.mark.parametrize("control", ["cancel", "revise", "amend", "deadline"])
async def test_window_is_interrupted_by_controls_or_session_timeout(
    control, advance_loop, task_factory
):
    turns = []
    window = 5000 if control == "deadline" else 1000
    agent = reader(
        turns, {"B": asyncio.Event()}, partial_reads=True, coalesce_ms=window
    )
    settled = False
    async with agent.start("go", timeout=2) as session:
        async for event in session.events():
            if event.kind == "tool.completed":
                settled = True
            if event.kind == "idle.start" and settled:
                assert ("coalesce" in event.detail.split(",")) == (
                    control != "deadline"
                )
                if control == "deadline":
                    advance_loop(3)
                elif control == "cancel":
                    session.cancel()
                else:
                    getattr(session, control)("replacement")
                break
        result = await session.result()
    events = replay_trace(dump_trace(result))
    assert not any(e.detail == "coalesce" or e.kind == "reads.pending" for e in events)
    if control in ("revise", "amend"):
        assert result.reason == "VERIFIED"
        assert [t.revision for t in turns] == [1, 2]
        assert not turns[1].pending and not turns[1].receipts
    else:
        assert result.reason == ("CANCELLED" if control == "cancel" else "DEADLINE")
        assert len(turns) == 1


async def test_next_partial_turn_has_its_own_window_and_read_deadline(
    advance_loop, task_factory
):
    turns, b = [], asyncio.Event()
    agent = reader(
        turns,
        {"B": b, "C": asyncio.Event()},
        partial_reads=True,
        coalesce_ms=1000,
        limits=Limits(read_timeout_s=1.5),
    )
    settled = 0
    async with agent.start("go", timeout=3) as session:
        async for event in session.events():
            if event.kind == "tool.completed":
                settled += 1
            if event.kind == "idle.start" and settled == 1 and len(turns) == 1:
                advance_loop(1.2)
            if event.kind == "inference.completed" and event.source == "m2":
                b.set()
            if event.kind == "idle.start" and settled == 2 and len(turns) == 2:
                # The first window has expired. C's read timeout should end
                # the second window early, delivering B and C together.
                advance_loop(0.6)
        result = await session.result()
    assert result.reason == "VERIFIED"
    assert [len(t.receipts) for t in turns] == [0, 1, 3]
    assert [r.error for r in turns[-1].receipts] == [None, None, "TIMEOUT"]
    events = replay_trace(dump_trace(result))
    assert [e.kind for e in events if e.detail == "coalesce"] == ["idle.end"]
