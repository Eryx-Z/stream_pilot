"""Adaptive collection protects the first partial turn and bounds later waits."""

import asyncio
import json

import pytest

from streampilot import Agent, Finish, ProposalProtocol, ReadTool, Text, ToolCall, Wait
from streampilot.agent import AgentRuntime, dump_trace, replay_trace
from streampilot.reads import guarded_agent


@pytest.mark.parametrize("value", [None, 0, 1, "true"])
def test_adaptive_flag_is_strictly_boolean(value):
    for factory in (Agent, AgentRuntime, guarded_agent):
        with pytest.raises(TypeError, match="adaptive_coalesce.*bool"):
            factory(None, {}, verify=lambda *_: True, adaptive_coalesce=value)


def collecting(event):
    return event.kind == "idle.start" and "coalesce" in event.detail.split(",")


@pytest.mark.parametrize(
    "case",
    [
        "collect",
        "zero",
        "late",
        "failed",
        "multiple",
        "aged",
        "deadline",
        "batch",
        "revise",
    ],
)
async def test_window_requires_a_clean_handoff_to_one_fresh_read(
    case, advance_loop, task_factory
):
    b, b_received, release = asyncio.Event(), asyncio.Event(), asyncio.Event()
    started = {name: asyncio.Event() for name in "CD"}
    turns = []

    async def read(call):
        if call.name == "B":
            await b.wait()
            if case == "failed":
                raise ValueError
        if call.name in started:
            started[call.name].set()
            await release.wait()
        return call.name

    async def model(turn):
        turns.append("".join(p.call.name for p in turn.pending))
        if not turn.receipts:
            yield ToolCall("A")
            yield ToolCall("B")
        elif len(turn.receipts) == 1 and turn.pending:
            if case != "late":
                b.set()
                await b_received.wait()
            for name in "CD" if case == "multiple" else "C":
                yield ToolCall(name)
                await started[name].wait()
            if case == "aged":
                advance_loop(1.2)
        elif turn.pending:
            release.set()
            yield Wait()
        else:
            yield Text("ok")
            yield Finish()

    agent = guarded_agent(
        model,
        dict.fromkeys("ABCD", ReadTool(read, lambda *_: True)),
        protocol=ProposalProtocol(),
        verify=lambda *_: True,
        partial_reads=case != "batch",
        adaptive_coalesce=True,
        coalesce_ms={"zero": 0, "deadline": 3000}.get(case, 1000),
    )
    async with agent.start("go", timeout=2) as session:
        async for event in session.events():
            if case == "batch" and event.kind == "idle.start":
                b.set()
            if (
                case == "late"
                and event.kind == "inference.completed"
                and event.source == "m2"
            ):
                b.set()
            if event.source in ("m1.t2", "m3.t2") and event.kind in (
                "tool.completed",
                "tool.failed",
            ):
                b_received.set()
            if collecting(event):
                assert turns == ["", "B"]
                if case == "revise":
                    session.revise("retry")
                    b.clear()
                    b_received.clear()
                    started["C"].clear()
                else:
                    assert case == "collect"
                    release.set()
        result = await session.result()

    assert result.reason == "VERIFIED"
    raw = dump_trace(result)
    events = replay_trace(raw)
    assert sum(map(collecting, events)) == (case in ("collect", "revise"))
    if case == "collect":
        assert json.loads(raw)["format"] == "streampilot.events.v3"
        assert turns == ["", "B", ""]
        assert not any(e.detail == "coalesce" for e in events)
    elif case == "batch":
        assert turns == ["", ""]
    elif case == "revise":
        assert turns == ["", "B", "", "B", "C", ""]
    else:
        assert turns[:3] == ["", "B", "CD" if case == "multiple" else "C"]
        assert turns[-1] == ""


@pytest.mark.parametrize("timeout", [1.5, 5])
async def test_window_counts_read_age_and_cannot_repeat_along_chain(
    timeout, advance_loop, task_factory
):
    gates = {name: asyncio.Event() for name in "BCD"}
    received = {key: asyncio.Event() for key in ("m1.t2", "m2.t1")}
    started = {name: asyncio.Event() for name in "CD"}
    turns = []

    async def read(call):
        if call.name in started:
            started[call.name].set()
        if call.name in gates:
            await gates[call.name].wait()
        return call.name

    async def model(turn):
        turns.append("".join(p.call.name for p in turn.pending))
        if not turn.receipts:
            yield ToolCall("A")
            yield ToolCall("B")
        elif turn.pending:
            (old,) = turn.pending
            gates[old.call.name].set()
            if old.call.name == "D":
                yield Wait()
                return
            await received[old.call_id].wait()
            new = "C" if old.call.name == "B" else "D"
            yield ToolCall(new)
            await started[new].wait()
            if new == "C":
                advance_loop(0.7)
        else:
            yield Text("ok")
            yield Finish()

    agent = Agent(
        model,
        dict.fromkeys("ABCD", ReadTool(read, lambda *_: True)),
        protocol=ProposalProtocol(),
        verify=lambda *_: True,
        partial_reads=True,
        adaptive_coalesce=True,
        coalesce_ms=1000,
    )
    async with agent.start("go", timeout=timeout) as session:
        async for event in session.events():
            if event.kind == "tool.completed" and event.source in received:
                received[event.source].set()
            if collecting(event):
                assert turns == ["", "B"]
                # C ran for 700 ms. Only a timer anchored to its start fits
                # the short deadline. The long deadline leaves room to catch
                # an accidental second window after D starts.
                advance_loop(0.5)
        result = await session.result()

    assert result.reason == "VERIFIED"
    assert turns == ["", "B", "C", "D", ""]
    events = replay_trace(dump_trace(result))
    assert sum(map(collecting, events)) == 1
    assert [e.kind for e in events if e.detail == "coalesce"] == ["idle.end"]
