"""Age-based wakeups use only events observed in this session."""

import asyncio
import json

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
from streampilot.reads import guarded_agent


@pytest.mark.parametrize("value", [None, 0, 1, "true"])
def test_wake_flag_requires_a_boolean(value):
    for factory in (Agent, AgentRuntime, guarded_agent):
        with pytest.raises(TypeError, match="adaptive_wake.*bool"):
            factory(None, {}, verify=lambda *_: True, adaptive_wake=value)


def window(event):
    return event.kind == "idle.start" and "coalesce" in event.detail.split(",")


def agent(model, read, **options):
    return guarded_agent(
        model,
        dict.fromkeys("ABCD", ReadTool(read, lambda *_: True)),
        protocol=ProposalProtocol(),
        verify=lambda turn, text: not turn.pending and text == "ok",
        adaptive_wake=True,
        partial_reads=options.pop("partial_reads", True),
        **options,
    )


@pytest.mark.parametrize(
    "case", ["drain", "expired", "aged", "off", "budget", "tools", "failed", "timeout"]
)
async def test_first_wakeup_credits_elapsed_time_and_never_reserves_the_last_request(
    case, advance_loop, task_factory
):
    turns = []
    release = asyncio.Event()
    a_finished = asyncio.Event()

    async def read(call):
        if call.name == "A":
            advance_loop(0.6)
            if case == "failed":
                raise ValueError
        else:
            await release.wait()
        return call.name

    async def model(turn):
        turns.append(tuple(r.call.name for r in turn.receipts))
        if not turn.receipts:
            yield ToolCall("B")
            yield ToolCall("A")
            await a_finished.wait()
            if case == "aged":
                advance_loop(0.5)
        elif turn.pending:
            release.set()
            yield Wait()
        else:
            yield Text("ok")
            yield Finish()

    runtime = agent(
        model,
        read,
        partial_reads=case != "off",
        limits=Limits(
            max_requests=2 if case == "budget" else 4,
            max_tools=2 if case == "tools" else 4,
            read_timeout_s=0.8 if case == "timeout" else 3,
        ),
    )
    async with runtime.start("go", timeout=2) as session:
        async for event in session.events():
            if event.source == "m1.t2" and event.kind in {
                "tool.completed",
                "tool.failed",
            }:
                a_finished.set()
            if event.kind == "idle.start" and case in {"off", "budget", "tools"}:
                release.set()
            if window(event):
                assert case in {"drain", "expired", "timeout"}
                if case == "drain":
                    release.set()
                else:
                    advance_loop(0.36 if case == "expired" else 0.24)
        result = await session.result()
    assert result.reason == "VERIFIED"
    events = replay_trace(dump_trace(result))
    assert sum(map(window, events)) == (case in {"drain", "expired", "timeout"})
    assert sum(e.detail == "coalesce" for e in events) == (case == "expired")
    expected = [(), ("A", "B")]
    if case in {"expired", "aged", "failed"}:
        expected.insert(1, ("A",))
    assert turns == expected
    if case == "timeout":
        assert result.receipts[-1].error == "TIMEOUT"


@pytest.mark.parametrize("concurrency", [1, 2])
async def test_queued_read_ages_only_after_start_and_replays(
    concurrency, advance_loop, task_factory
):
    gate = asyncio.Event()
    snapshots = []

    async def read(call):
        if call.name == "A":
            advance_loop(0.5)
        else:
            await gate.wait()
        return call.name

    async def model(turn):
        snapshots.append(tuple(p.call.name for p in turn.pending))
        if not turn.receipts:
            yield ToolCall("A")
            yield ToolCall("B")
        elif turn.pending:
            gate.set()
            yield Wait()
        else:
            yield Text("ok")
            yield Finish()

    async with agent(model, read, concurrency=concurrency).start(
        "go", timeout=2
    ) as session:
        async for event in session.events():
            if window(event):
                advance_loop(0.8)
        result = await session.result()
    raw = dump_trace(result)
    events = replay_trace(raw)
    assert json.loads(raw)["format"] == "streampilot.events.v3"
    assert result.reason == "VERIFIED"
    assert snapshots == [(), ("B",), ()]
    assert sum(e.detail == "coalesce" for e in events) == 1


@pytest.mark.parametrize(
    ("adaptive_window", "extra", "partial"),
    [(False, 0.4, False), (False, 0.6, True), (True, 0.4, True)],
)
async def test_fixed_window_and_read_age_run_concurrently(
    adaptive_window, extra, partial, advance_loop, task_factory
):
    release = asyncio.Event()
    snapshots = []

    async def read(call):
        if call.name == "A":
            advance_loop(0.6)
        else:
            await release.wait()
        return call.name

    async def model(turn):
        snapshots.append(bool(turn.pending))
        if not turn.receipts:
            yield ToolCall("B")
            yield ToolCall("A")
        elif turn.pending:
            release.set()
            yield Wait()
        else:
            yield Text("ok")
            yield Finish()

    # B needs another .3s. A fixed window needs .5s. No configuration
    # should add the two. The old adaptive window skips this first turn.
    runtime = agent(model, read, coalesce_ms=500, adaptive_coalesce=adaptive_window)
    async with runtime.start("go", timeout=1.35) as session:
        async for event in session.events():
            if window(event):
                if not partial:
                    asyncio.get_running_loop().call_later(extra, release.set)
                advance_loop(extra + 0.01)
        result = await session.result()
    assert result.reason == "VERIFIED"
    assert snapshots == ([False, True, False] if partial else [False, False])
    assert sum(map(window, replay_trace(dump_trace(result)))) == 1


@pytest.mark.parametrize("control", ["revise", "amend", "cancel", "deadline"])
async def test_control_preempts_age_gate(control, advance_loop, task_factory):
    turns = []

    async def read(call):
        if call.name == "B":
            await asyncio.Event().wait()
        advance_loop(0.4)
        return call.name

    async def model(turn):
        turns.append(turn)
        if turn.revision == 1:
            yield ToolCall("A")
            yield ToolCall("B")
        else:
            yield Text("ok")
            yield Finish()

    async with agent(model, read).start("go", timeout=2) as session:
        async for event in session.events():
            if window(event):
                if control == "deadline":
                    advance_loop(2)
                elif control == "cancel":
                    session.cancel()
                else:
                    getattr(session, control)("new")
        result = await session.result()
    assert result.reason == {"cancel": "CANCELLED", "deadline": "DEADLINE"}.get(
        control, "VERIFIED"
    )
    assert len(turns) == (2 if control in {"revise", "amend"} else 1)
    events = replay_trace(dump_trace(result))
    assert not any(e.kind == "reads.pending" for e in events)


@pytest.mark.parametrize("fixed_ms", [0, 1000])
@pytest.mark.parametrize("drain", [True, False])
async def test_oldest_settles_without_lending_age_or_changing_threshold(
    fixed_ms, drain, advance_loop, task_factory
):
    """The oldest read ends early. The younger read still has its own timer."""
    release_b, release_c, sampled = asyncio.Event(), asyncio.Event(), asyncio.Event()
    snapshots = []

    async def read(call):
        if call.name == "A":
            advance_loop(0.8)
        elif call.name == "B":
            await release_b.wait()
        else:
            await release_c.wait()
        return call.name

    async def model(turn):
        snapshots.append(tuple(p.call.name for p in turn.pending))
        if not turn.receipts:
            yield ToolCall("B")
            yield ToolCall("A")
            await sampled.wait()
            yield ToolCall("C")
        elif turn.pending:
            release_c.set()
            yield Wait()
        else:
            yield Text("ok")
            yield Finish()

    parks = 0
    async with agent(model, read, coalesce_ms=fixed_ms).start(
        "go", timeout=3
    ) as session:
        async for event in session.events():
            if event.source == "m1.t2" and event.kind == "tool.completed":
                sampled.set()
            if window(event):
                parks += 1
                if parks == 1:
                    # At first eligibility, A took .8s and B is .8s old.
                    # Release B at 1.1s, before its timer at 1.2s.
                    advance_loop(0.3)
                    release_b.set()
                elif parks == 2:
                    # C started at .8s. Its timer must fire at 2.0s,
                    # not 1.2s (B's timer) or 2.225s (recomputed median).
                    if drain:
                        # At 1.9s B's old timer and either fixed window would
                        # have expired. C's own timer must still be pending.
                        asyncio.get_running_loop().call_later(0.8, release_c.set)
                        advance_loop(0.81)
                    else:
                        advance_loop(0.98)
    result = await session.result()
    assert result.reason == "VERIFIED"
    assert snapshots == ([(), ()] if drain else [(), ("C",), ()])
    assert parks == 2
    assert sum(e.detail == "coalesce" for e in replay_trace(dump_trace(result))) == int(
        not drain
    )


@pytest.mark.parametrize("edit", ["amend", "revise"])
async def test_history_follows_the_goal_across_edits(edit, advance_loop, task_factory):
    release = asyncio.Event()
    turns = []

    async def read(call):
        if call.name == "A":
            advance_loop(0.5)
        if call.name == "B":
            await release.wait()
        if call.name == "C":
            raise ValueError
        return call.name

    async def model(turn):
        turns.append(tuple(r.call.name for r in turn.previous_receipts + turn.receipts))
        if turn.revision == 1:
            yield ToolCall("A")
            yield ToolCall("B")
        elif not any(r.call.name == "C" for r in turn.receipts):
            yield ToolCall("B")
            yield ToolCall("C")
        elif turn.pending:
            release.set()
            yield Wait()
        else:
            yield Text("ok")
            yield Finish()

    async with agent(model, read).start("go", timeout=2) as session:
        async for event in session.events():
            if window(event):
                if event.revision == 1:
                    getattr(session, edit)("another")
                else:
                    release.set()
        result = await session.result()
    assert result.reason == "VERIFIED"
    replay_trace(dump_trace(result))
    if edit == "amend":
        assert turns == [(), ("A",), ("A", "C", "B")]
    else:
        # A was forgotten. Failure of C supplies no sample, so wake immediately.
        assert turns == [(), (), ("C",), ("C", "B")]


async def test_rolling_eight_skip_outlier_and_use_even_median(
    advance_loop, task_factory
):
    # The latest eight have median .6. The older ninth sample and a failed
    # read would each move the median to .8 or higher if included.
    durations = [2, 0.2, 0.2, 0.2, 0.4, 0.8, 0.8, 0.8, 0.8, 2]
    received = asyncio.Queue()
    release = asyncio.Event()
    snapshots = []

    async def read(call):
        if call.name == "B":
            await release.wait()
            return "B"
        i = call.arguments["i"]
        advance_loop(durations[i])
        if i == 9:
            raise ValueError
        return i

    async def model(turn):
        snapshots.append(tuple(p.call.name for p in turn.pending))
        if not turn.receipts:
            for i in range(len(durations)):
                yield ToolCall("A", {"i": i})
                await received.get()
            yield ToolCall("B")
        elif turn.pending:
            release.set()
            yield Wait()
        else:
            yield Text("ok")
            yield Finish()

    runtime = AgentRuntime(
        model,
        dict.fromkeys("AB", ReadTool(read, lambda *_: True)),
        verify=lambda *_: True,
        partial_reads=True,
        adaptive_wake=True,
    )
    job = asyncio.create_task(runtime.run("go", timeout=9.4))
    async for event in runtime.listen():
        if event.kind in {"tool.completed", "tool.failed"}:
            received.put_nowait(1)
        if window(event):
            advance_loop(0.98)
    result = await job
    assert result.reason == "VERIFIED"
    assert snapshots == [(), ("B",), ()]
    assert sum(e.detail == "coalesce" for e in replay_trace(dump_trace(result))) == 1


async def test_useful_chain_and_no_repeat_on_unchanged_pending(
    advance_loop, task_factory
):
    # A unlocks C, then C unlocks D while B is still running.
    # No timer may wake the model again after a WAIT without a new receipt.
    gates = {name: asyncio.Event() for name in "AB"}
    snapshots = []

    async def read(call):
        if call.name in gates:
            await gates[call.name].wait()
        return call.name

    async def model(turn):
        snapshots.append(tuple(p.call.name for p in turn.pending))
        if not turn.receipts:
            yield ToolCall("B")
            yield ToolCall("A")
        elif turn.pending:
            if len(turn.receipts) < 3:
                yield ToolCall("C" if len(turn.receipts) == 1 else "D")
            else:
                yield Wait()
        else:
            yield Text("ok")
            yield Finish()

    async with agent(model, read).start("go", timeout=4) as session:
        async for event in session.events():
            if event.kind == "tool.started" and event.source == "m1.t2":
                advance_loop(0.5)
                gates["A"].set()
            if window(event):
                advance_loop(0.3)
            if event.kind == "inference.completed" and event.source == "m4":
                advance_loop(0.6)
                gates["B"].set()
        result = await session.result()
    assert result.reason == "VERIFIED"
    assert snapshots == [(), ("B",), ("B",), ("B",), ()]
    assert [r.value for r in result.receipts] == ["A", "C", "D", "B"]
    assert sum(e.detail == "coalesce" for e in replay_trace(dump_trace(result))) == 1
