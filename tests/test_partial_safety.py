"""A partial turn may start reads, but cannot publish or commit an action."""

import asyncio

import pytest

from streampilot import (
    Agent,
    Finish,
    PendingRead,
    ProposalProtocol,
    ReadTool,
    Text,
    ToolCall,
)
from streampilot.agent import WriteTool, dump_trace, replay_trace
from streampilot.core import Coordinator
from streampilot.execution.conditional import authorize_replace
from streampilot.execution.operations import LocalService


def partial_agent(model, read, verify):
    tool = ReadTool(read, authorize=lambda *_: True)
    return Agent(
        model,
        {"fast": tool, "slow": tool, "follow": tool},
        verify=verify,
        protocol=ProposalProtocol(),
        partial_reads=True,
    )


async def run_partial_terminal(frames, during_stream, *, write=None, repropose=False):
    """Cover both orders of the slow receipt and the partial model's EOF."""
    release_slow = asyncio.Event()
    accepted_slow = asyncio.Event()
    turns, verified = [], []

    async def read(call):
        if call.name == "slow":
            await release_slow.wait()
        return call.name

    async def model(turn):
        turns.append(turn)
        if not turn.receipts:
            yield ToolCall("fast")
            yield ToolCall("slow")
        elif turn.pending:
            for frame in frames:
                yield frame
            if during_stream:
                release_slow.set()
                await accepted_slow.wait()
        elif repropose and turn.write is None:
            yield ToolCall(write.name)
        else:
            yield Text("complete")
            yield Finish()

    def verify(turn, text):
        verified.append((turn.inference_id, text))
        return True

    agent = partial_agent(model, read, verify)
    async with agent.start("go", timeout=2, write=write) as session:
        async for event in session.events():
            if event.kind == "tool.completed" and event.source == "m1.t2":
                accepted_slow.set()
            if event.kind == "finish.stale":
                assert accepted_slow.is_set() == during_stream
                release_slow.set()
        result = await session.result()

    assert [e.source for e in result.events if e.kind == "finish.stale"] == ["m2"]
    assert not any(e.kind == "question" for e in result.events)
    assert [r.value for r in turns[1].receipts] == ["fast"]
    assert turns[1].pending == (PendingRead("m1.t2", ToolCall("slow")),)
    assert [r.value for r in turns[2].receipts] == ["fast", "slow"]
    assert not turns[2].pending
    replay_trace(dump_trace(result))
    return result, turns, verified


@pytest.mark.parametrize("during_stream", [False, True])
@pytest.mark.parametrize(
    "frames",
    [
        pytest.param((Text("obsolete"), Finish()), id="answer"),
        pytest.param((Text("obsolete?", question=True),), id="question"),
    ],
)
async def test_partial_turn_cannot_publish(task_factory, frames, during_stream):
    result, _, verified = await run_partial_terminal(frames, during_stream)
    assert result.text == "complete"
    assert verified == [("m3", "complete")]


@pytest.mark.parametrize("during_stream", [False, True])
@pytest.mark.parametrize("action", ["abandoned", "applied", "unconfirmed"])
async def test_write_needs_fresh_proposal_and_confirmation(
    tmp_path, task_factory, action, during_stream
):
    authorized = []

    def authorize(turn, call):
        authorized.append(turn)
        return True

    with (
        Coordinator(tmp_path / "journal") as journal,
        LocalService(tmp_path / "db") as store,
    ):
        store.seed("key", 0)
        run = authorize_replace(journal, store.snapshot("key"), 1, "change")
        write = WriteTool(
            "apply",
            journal,
            run,
            service=store,
            handoff=store.handoff if action == "unconfirmed" else store.send,
            authorize=authorize,
            description="Apply the approved change.",
        )
        result, turns, verified = await run_partial_terminal(
            (ToolCall("apply"),),
            during_stream,
            write=write,
            repropose=action != "abandoned",
        )
        if action == "abandoned":
            assert result.reason == "WRITE_REQUIRED" and result.write is None
            assert not authorized and not store.deliveries() and not verified
            return
        assert authorized == [turns[2]]
        assert result.write.call_id == "m3.t1"
        assert len(store.deliveries()) == 1
        if action == "unconfirmed":
            assert result.reason == "WRITE_UNCONFIRMED" and result.text is None
            assert result.write.state == "UNKNOWN"
            assert not store.commits() and not verified
            assert journal.has_pending_writes()
        else:
            assert result.write.state == "APPLIED" and not result.write.residual
            assert turns[3].write == result.write
            assert len(store.commits()) == 1 and not journal.has_pending_writes()
            assert result.text == "complete" and verified == [("m4", "complete")]


@pytest.mark.parametrize("control", ["cancel", "revise", "amend"])
async def test_control_retires_partial_model_and_reads_across_turns(
    task_factory, control
):
    never = asyncio.Event()
    slow_started = asyncio.Event()
    follow_started = asyncio.Event()
    cancelled = set()
    turns, verified = [], []

    async def read(call):
        if call.name == "fast":
            await slow_started.wait()
            return "first"
        if call.name == "slow":
            slow_started.set()
        else:
            follow_started.set()
        try:
            await never.wait()
        except asyncio.CancelledError:
            cancelled.add(call.name)
            return "late"

    async def model(turn):
        turns.append(turn)
        if turn.revision == 2:
            yield Text("new")
            yield Finish()
        elif not turn.receipts:
            yield ToolCall("fast")
            yield ToolCall("slow")
        else:
            yield ToolCall("follow", {"from": turn.receipts[0].value})
            try:
                await never.wait()
            except asyncio.CancelledError:
                cancelled.add("model")
                yield Text("late")
                yield Finish()

    def verify(turn, text):
        verified.append((turn.revision, text))
        return True

    agent = partial_agent(model, read, verify)
    async with asyncio.timeout(3), agent.start("go", timeout=2) as session:
        await follow_started.wait()
        if control == "cancel":
            session.cancel()
        elif control == "amend":
            session.amend("new")
        else:
            session.revise("new")
        result = await session.result()

    assert cancelled == {"slow", "follow", "model"}
    assert not any(
        e.kind == "finish.proposed" and e.source == "m2" for e in result.events
    )
    assert [e.source for e in result.events if e.kind == "tool.completed"] == ["m1.t1"]
    assert {e.source for e in result.events if e.kind == "tool.discarded"} == {
        "m1.t2",
        "m2.t1",
    }
    if control == "cancel":
        assert result.status == "CANCELLED" and result.text is None
        assert not verified and len(turns) == 2
    else:
        assert [e.source for e in result.events if e.kind == "inference.discarded"] == [
            "m2"
        ]
        assert result.text == "new" and verified == [(2, "new")]
        assert len(turns) == 3 and not result.receipts
        assert not turns[2].receipts and not turns[2].pending
        assert turns[2].previous_receipts == (
            turns[1].receipts if control == "amend" else ()
        )
    replay_trace(dump_trace(result))
