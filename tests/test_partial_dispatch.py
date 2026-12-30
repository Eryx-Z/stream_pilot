"""A queued re-proposal may become an independent read at dispatch."""

import asyncio

import pytest

from streampilot import Agent, Finish, ProposalProtocol, ReadTool, Text, ToolCall
from streampilot.agent import dump_trace, replay_trace


@pytest.mark.parametrize("changed", [False, True], ids=["same-version", "new-version"])
async def test_last_queued_candidate_keeps_the_latest_input(task_factory, changed):
    release_first = asyncio.Event()
    follow_started = asyncio.Event()
    follow_settled = asyncio.Event()
    turns, starts = [], []

    async def read(call):
        starts.append(call.name)
        if call.name == "follow":
            follow_started.set()
        elif call.name == "slow" and starts.count("slow") == 2:
            await follow_started.wait()
        elif call.name in ("slow", "other"):
            await release_first.wait()
        return call.name

    async def model(turn):
        turns.append(turn)
        if turn.inference_id == "m1":
            yield ToolCall("fast")
            yield ToolCall("other")
            yield ToolCall("slow")
        elif turn.inference_id == "m2":
            # Both slots are occupied until after this stream ends.
            yield ToolCall("slow")
        elif turn.inference_id == "m3" and turn.pending:
            yield ToolCall("follow")
            await follow_settled.wait()
        else:
            yield Text("done")
            yield Finish()

    def scope(turn, call):
        return call.name, "v2" if changed and turn.inference_id == "m2" else "v1"

    tool = ReadTool(read, lambda *_: True, deduplicate=scope)
    agent = Agent(
        model,
        {name: tool for name in ("fast", "other", "slow", "follow")},
        verify=lambda *_: True,
        protocol=ProposalProtocol(),
        partial_reads=True,
        concurrency=2,
    )
    remaining = {"m2.t1", "m3.t1"}
    async with agent.start("go", timeout=2) as session:
        async for event in session.events():
            if event.kind == "inference.completed" and event.source == "m2":
                # The owner drains both receipts before checking the queued read.
                release_first.set()
            if event.kind == "tool.completed":
                remaining.discard(event.source)
                if not remaining:
                    follow_settled.set()
        result = await session.result()

    assert result.text == "done"
    saved = replay_trace(dump_trace(result))
    merged = [(e.source, e.detail) for e in saved if e.kind == "tool.coalesced"]
    first = {"m1.t1", "m1.t2", "m1.t3"}
    assert {r.call_id for r in turns[2].receipts} == first
    assert len(turns) == (4 if changed else 3)
    if changed:
        assert [p.call_id for p in turns[2].pending] == ["m2.t1"]
        assert not merged and starts.count("slow") == 2
        expected = first | {"m2.t1", "m3.t1"}
    else:
        assert not turns[2].pending
        assert merged == [("m2.t1", "m1.t3")] and starts.count("slow") == 1
        expected = first
    assert len(result.receipts) == len(expected)
    assert {r.call_id for r in result.receipts if not r.error} == expected
