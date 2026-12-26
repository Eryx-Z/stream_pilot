"""Live interleavings for the event runtime. No planner or task graph."""

import asyncio

import pytest

from streampilot.agent import (
    AgentRuntime,
    Finish,
    Limits,
    ReadTool,
    Text,
    ToolCall,
    decode,
    dump_trace,
    replay_trace,
)


def allow(turn, call):
    return True


def verify(turn, answer):
    return answer == "ok"


def agent(model, read=None, *, authorize=allow, **kwargs):
    readers = {"read": ReadTool(read, authorize)} if read else {}
    return AgentRuntime(model, readers, verify=verify, **kwargs)


def kinds(run):
    return [e.kind for e in run.events]


async def test_t01_t03_t04_model_and_reads_overlap_out_of_order():
    started = asyncio.Event()
    done = [asyncio.Event() for _ in range(3)]
    calls, turns = [], []

    async def read(call):
        i = call.arguments["i"]
        calls.append(i)
        if len(calls) == 3:
            started.set()
        await done[i].wait()
        return 10 + i

    async def model(turn):
        turns.append(turn)
        if len(turns) == 1:
            for i in range(3):
                yield ToolCall("read", {"i": i})
            await started.wait()
            for n, i in enumerate((2, 0, 1), 1):
                done[i].set()
                await seen(runtime, "tool.completed", n)
        else:
            yield Text("ok")
            yield Finish()

    runtime = agent(model, read, capacity=1)
    run = await runtime.run("three", timeout=2)
    assert (run.status, run.text) == ("COMPLETED", "ok")
    assert len(turns) == 2 and calls == [0, 1, 2]
    assert [(r.call.arguments["i"], r.value) for r in turns[1].receipts] == [
        (2, 12),
        (0, 10),
        (1, 11),
    ]
    assert len({r.call_id for r in turns[1].receipts}) == 3
    assert turns[1].input_seq == max(
        e.seq for e in run.events if e.kind == "tool.completed"
    )
    assert kinds(run).index("tool.completed") < kinds(run).index("inference.completed")
    assert [e.seq for e in run.events] == list(range(1, len(run.events) + 1))


async def seen(runtime, kind, n=1):
    async for event in runtime.listen():
        if event.kind == kind:
            n -= 1
            if not n:
                return event
    raise AssertionError(f"missing {kind}")


async def test_t02_idle_has_sources_and_no_extra_inference():
    release = asyncio.Event()
    turns = []

    async def read(call):
        await release.wait()
        return 1

    async def model(turn):
        turns.append(turn)
        if not turn.receipts:
            yield ToolCall("read")
        else:
            yield Text("ok")
            yield Finish()

    runtime = agent(model, read)
    job = asyncio.create_task(runtime.run("hello", timeout=2))
    await seen(runtime, "inference.completed")
    assert len(turns) == 1 and not job.done()
    release.set()
    result = await job
    assert len(turns) == 2 and result.status == "COMPLETED"
    spans = [e for e in result.events if e.kind.startswith("idle.")]
    assert spans and len(spans) % 2 == 0
    for begin, end in zip(spans[::2], spans[1::2], strict=True):
        assert begin.kind == "idle.start" and end.kind == "idle.end"
        assert begin.detail and end.detail and end.at_ns >= begin.at_ns
    assert any(e.detail == "tool.completed" for e in spans[1::2])


async def test_t05_t06_edit_invalidates_stubborn_old_stream_and_result():
    started = asyncio.Event()
    turns = []
    reads = []

    async def read(call):
        reads.append(call.arguments)
        started.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            return "obsolete"

    async def model(turn):
        turns.append(turn)
        if turn.revision == 1:
            yield ToolCall("read", {"first": True})
            yield ToolCall("read", {"queued": True})
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                yield ToolCall("read", {"obsolete": True})
                yield Text("old")
                yield Finish()
        else:
            assert not turn.receipts
            yield Text("ok")
            yield Finish()

    runtime = agent(model, read, concurrency=1)
    job = asyncio.create_task(runtime.run("old", timeout=1))
    await started.wait()
    runtime.revise("new")
    result = await job
    assert reads == [{"first": True}]
    assert [t.messages for t in turns] == [("old",), ("new",)]
    assert result.text == "ok" and result.revision == 2
    assert not result.receipts
    assert [
        (event.revision, event.source)
        for event in result.events
        if event.kind == "tool.discarded"
    ] == [(1, "m1.t1"), (1, "m1.t2")]


async def test_t07_empty_eos_never_polls():
    async def model(turn):
        if False:
            yield Finish()

    result = await agent(model).run("hello")
    assert (result.status, result.reason) == ("BLOCKED", "NO_PROGRESS")
    assert kinds(result).count("inference.started") == 1


async def test_t08_duplicate_callback_never_buys_an_inference(monkeypatch):
    async def read(call):
        return 42

    async def model(turn):
        if not turn.receipts:
            yield ToolCall("read")
        else:
            yield Text("ok")
            yield Finish()

    runtime = agent(model, read)
    post = runtime._post

    def duplicate(kind, *args, **kwargs):
        post(kind, *args, **kwargs)
        if kind == "tool.completed":
            post(kind, *args, **kwargs)

    monkeypatch.setattr(runtime, "_post", duplicate)
    result = await runtime.run("once")
    assert len(result.receipts) == 1
    assert kinds(result).count("tool.completed") == 1
    assert kinds(result).count("inference.started") == 2


async def test_t09_timeout_is_a_single_usable_result():
    async def read(call):
        await asyncio.Event().wait()

    async def model(turn):
        if not turn.receipts:
            yield ToolCall("read")
        elif turn.receipts[0].error == "TIMEOUT":
            yield Text("ok")
            yield Finish()

    runtime = agent(model, read, limits=Limits(read_timeout_s=0.02))
    result = await runtime.run("timeout", timeout=2)
    assert result.text == "ok"
    assert kinds(result).count("tool.timeout") == 1
    assert kinds(result).count("inference.started") == 2


async def test_t10_a_returned_value_selects_the_next_read():
    async def read(call):
        return {"city": "Osaka"} if not call.arguments else {"temp": 18}

    async def model(turn):
        if not turn.receipts:
            yield ToolCall("read")
        elif len(turn.receipts) == 1:
            yield ToolCall("read", turn.receipts[0].value)
        elif turn.receipts[1].value == {"temp": 18}:
            yield Text("ok")
            yield Finish()

    result = await agent(model, read).run("where am I, and how warm is it?")
    assert result.text == "ok" and len(result.receipts) == 2
    assert result.receipts[1].call.arguments == {"city": "Osaka"}


async def test_finish_must_cover_receipts_that_arrive_in_the_same_revision():
    async def read(call):
        return 19

    async def model(turn):
        if not turn.receipts:
            yield ToolCall("read")
            await seen(runtime, "tool.completed")
            yield Text("stale")
            yield Finish()
        else:
            yield Text("ok")
            yield Finish()

    approvals = []
    runtime = AgentRuntime(
        model,
        {"read": ReadTool(read, allow)},
        verify=lambda turn, text: not approvals.append(text),
    )
    result = await runtime.run("minimum", timeout=2)
    assert approvals == ["ok"] and result.text == "ok"
    assert "finish.stale" in kinds(result)


async def test_clarification_has_an_explicit_wakeup_source():
    async def model(turn):
        if len(turn.messages) == 1:
            yield Text("Which city?", question=True)
        elif turn.messages == ("weather", "Osaka"):
            yield Text("ok")
            yield Finish()

    runtime = agent(model)
    job = asyncio.create_task(runtime.run("weather", timeout=2))
    question = await seen(runtime, "question")
    assert question.detail == "Which city?"
    runtime.reply(question.seq, "Osaka")
    with pytest.raises(ValueError):
        runtime.reply(question.seq, "Tokyo")
    result = await job
    assert result.text == "ok" and result.revision == 1


@pytest.mark.parametrize("ending", ["suffix", "disconnect", "denied", "no_text"])
async def test_only_verified_clean_finish_publishes(ending):
    async def model(turn):
        if ending != "no_text":
            yield Text("bad" if ending == "denied" else "ok")
        yield Finish()
        if ending == "suffix":
            yield ToolCall("read")
        if ending == "disconnect":
            raise ConnectionError

    result = await agent(model).run("hello")
    assert result.status == "BLOCKED" and result.text is None
    assert "tool.started" not in kinds(result)


async def test_cancel_while_backpressured_drains_tasks():
    closed = asyncio.Event()
    started = asyncio.Event()

    async def read(call):
        started.set()
        await asyncio.Event().wait()

    async def model(turn):
        try:
            for i in range(1000):
                yield ToolCall("read", {"i": i})
        finally:
            closed.set()

    runtime = agent(model, read, concurrency=1, capacity=1)
    job = asyncio.create_task(runtime.run("stop", timeout=2))
    await started.wait()
    runtime.cancel()
    result = await job
    assert result.status == "CANCELLED" and closed.is_set()
    assert kinds(result).count("tool.started") == 1


@pytest.mark.parametrize(
    "wire",
    [
        '{"type":"WAIT"}',
        '{"type":"TEXT","text":"x","text":"y"}',
        '{"type":"FINISH","other":true}',
        '["FINISH"]',
        '{"type":"TOOL_CALL","name":"read","arguments":{"x":NaN}}',
        r'{"type":"TOOL_CALL","name":"\ud800","arguments":{}}',
    ],
)
async def test_decoder_rejects_invalid_frames_without_losing_prefix(wire):
    async def chunks():
        yield '{"type":"TOOL_'
        yield 'CALL","name":"read","arguments":{}}\r\n' + wire + "\n"

    iterator = decode(chunks())
    assert await anext(iterator) == ToolCall("read")
    with pytest.raises(ValueError):
        await anext(iterator)


@pytest.mark.parametrize("deny", [True, False])
async def test_next_snapshot_includes_immediate_last_read_even_at_eos(deny):
    turns = []

    async def read(call):
        return 1

    async def model(turn):
        turns.append(turn)
        if len(turns) == 1:
            yield ToolCall("read")
            await seen(runtime, "tool.completed")
            # This last call and the stream end arrive in the same loop tick.
            yield ToolCall("read", {"last": True})
        else:
            yield Text("ok")
            yield Finish()

    runtime = agent(
        model,
        read,
        authorize=lambda _, call: not (deny and call.arguments),
    )
    result = await runtime.run("both", timeout=1)
    assert result.text == "ok"
    assert len(turns) == 2
    assert [r.error for r in turns[1].receipts] == [None, "DENIED" if deny else None]
    replay_trace(dump_trace(result))


@pytest.mark.parametrize("limits", [Limits(max_requests=2), Limits(max_tools=2)])
async def test_reads_settle_before_the_next_inference(limits):
    release = asyncio.Event()
    turns = []

    async def read(call):
        if call.arguments:
            await release.wait()
        return 1

    async def model(turn):
        turns.append(turn)
        if not turn.receipts:
            yield ToolCall("read")
            yield ToolCall("read", {"slow": True})
        else:
            yield Text("ok")
            yield Finish()

    runtime = agent(model, read, limits=limits)
    job = asyncio.create_task(runtime.run("both", timeout=1))
    await seen(runtime, "tool.completed")
    assert len(turns) == 1
    release.set()
    result = await job
    assert result.text == "ok"
    assert len(turns) == 2 and len(turns[1].receipts) == 2
    replay_trace(dump_trace(result))
    assert "finish.stale" not in kinds(result)


@pytest.mark.parametrize("control", ["cancel", "revise", "deadline"])
async def test_waiting_for_reads_still_accepts_controls_and_deadline(control):
    turns = []

    async def read(call):
        if call.arguments:
            await asyncio.Event().wait()
        return 1

    async def model(turn):
        turns.append(turn)
        if turn.revision == 1:
            yield ToolCall("read", {"slow": True})
            yield ToolCall("read")
        else:
            yield Text("ok")
            yield Finish()

    runtime = agent(model, read)
    task = asyncio.create_task(
        runtime.run("old", timeout=0.1 if control == "deadline" else 2)
    )
    await seen(runtime, "tool.completed")
    if control != "deadline":
        if control == "cancel":
            runtime.cancel()
        else:
            runtime.revise("new")
    result = await asyncio.wait_for(task, 0.5)
    assert (
        result.reason
        == {"deadline": "DEADLINE", "cancel": "CANCELLED", "revise": "VERIFIED"}[
            control
        ]
    )
    assert [t.revision for t in turns] == ([1, 2] if control == "revise" else [1])
    replay_trace(dump_trace(result))


async def test_revised_model_can_run_while_superseded_read_cleans_up():
    reading, replanned, cleaned = asyncio.Event(), asyncio.Event(), asyncio.Event()

    async def read(call):
        reading.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            await replanned.wait()
            cleaned.set()
            return "superseded"

    async def model(turn):
        if turn.revision == 1:
            yield ToolCall("read")
        else:
            assert not turn.receipts
            replanned.set()
            await cleaned.wait()
            yield Text("ok")
            yield Finish()

    runtime = agent(model, read)
    job = asyncio.create_task(runtime.run("old", timeout=1))
    await reading.wait()
    runtime.revise("new")
    result = await job
    assert result.text == "ok" and not result.receipts


async def test_edit_releases_proposal_credit_but_keeps_the_read_slot(task_factory):
    release = asyncio.Event()

    async def stall_until_cancelled():
        try:
            await asyncio.Event().wait()
        finally:
            await release.wait()

    async def read(call):
        if call.arguments["key"] == "old":
            await stall_until_cancelled()
        return call.arguments["key"]

    async def model(turn):
        if turn.revision == 1:
            yield ToolCall("read", {"key": "old"})
            await seen(runtime, "tool.started")
            yield ToolCall("read", {"key": "queued"})
            await stall_until_cancelled()
        elif not turn.receipts:
            yield ToolCall("read", {"key": "new"})
            # Both old workers must still be cleaning up when this is accepted.
            await seen(runtime, "tool.proposed", 3)
            release.set()
        else:
            yield Text("ok")
            yield Finish()

    runtime = agent(model, read, concurrency=1, capacity=1)
    job = asyncio.create_task(runtime.run("old", timeout=2))
    await seen(runtime, "tool.proposed", 2)
    runtime.revise("new")
    result = await job
    assert result.text == "ok" and [r.value for r in result.receipts] == ["new"]
    assert [
        (e.kind, e.source)
        for e in replay_trace(dump_trace(result))
        if e.kind in {"tool.started", "tool.discarded", "tool.retired"}
    ] == [
        ("tool.started", "m1.t1"),
        ("tool.discarded", "m1.t1"),
        ("tool.discarded", "m1.t2"),
        ("tool.retired", "m1.t1"),
        ("tool.started", "m2.t1"),
    ]


async def test_a_timed_out_model_cannot_submit_from_its_cancellation_handler():
    calls = []

    async def read(call):
        calls.append(call)

    async def model(turn):
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            yield ToolCall("read")

    runtime = agent(model, read, limits=Limits(model_timeout_s=0.02))
    result = await runtime.run("read", timeout=1)
    assert result.reason == "INFERENCE_TIMEOUT"
    assert not calls and "tool.proposed" not in kinds(result)


async def test_run_deadline_cancels_async_cleanup_and_closes_idle():
    cleaned = asyncio.Event()

    async def model(turn):
        try:
            await asyncio.Event().wait()
            yield Finish()
        finally:
            try:
                await asyncio.Event().wait()
            finally:
                cleaned.set()

    runtime = agent(model)
    async with asyncio.timeout(1):
        result = await runtime.run("deadline", timeout=0.03)
    assert result.reason == "DEADLINE" and cleaned.is_set()
    assert kinds(result).count("park.start") == kinds(result).count("park.end") == 1


async def test_parent_cancellation_notifies_listeners_and_drains_model():
    entered, closed = asyncio.Event(), asyncio.Event()

    async def model(turn):
        entered.set()
        try:
            await asyncio.Event().wait()
            yield Text("unexpected")
        finally:
            closed.set()

    runtime = agent(model)
    job = asyncio.create_task(runtime.run("cancel"))
    await entered.wait()
    job.cancel()
    with pytest.raises(asyncio.CancelledError):
        await job
    events = [e.kind async for e in runtime.listen()]
    assert closed.is_set()
    assert events[-2:] == ["park.end", "run.cancelled"]


async def test_answer_to_an_explicit_question_preserves_the_question():
    seen_turns = []

    async def model(turn):
        seen_turns.append(turn)
        if len(turn.messages) == 1:
            yield Text("Choose A?", question=True)
        else:
            yield Text("ok")
            yield Finish()

    runtime = agent(model)
    job = asyncio.create_task(runtime.run("start", timeout=1))
    question = await seen(runtime, "question")
    runtime.reply(question.seq, "yes")
    assert (await job).text == "ok"
    (pair,) = seen_turns[-1].clarifications
    assert (pair.seq, pair.question, pair.reply) == (question.seq, "Choose A?", "yes")


async def test_model_cannot_edit_the_verifiers_messages_or_clarifications():
    class Message(str):
        pass

    goal = Message("start")
    goal.tags = []

    async def model(turn):
        turn.messages[0].tags.append("model")
        if not turn.clarifications:
            yield Text("Choose A?", question=True)
        else:
            object.__setattr__(turn.clarifications[0], "reply", "no")
            yield Text("ok")
            yield Finish()

    def check(turn, text):
        return not turn.messages[0].tags and turn.clarifications[0].reply == "yes"

    runtime = AgentRuntime(model, {}, verify=check)
    job = asyncio.create_task(runtime.run(goal, timeout=1))
    question = await seen(runtime, "question")
    runtime.reply(question.seq, "yes")
    assert (await job).text == "ok"
    assert not goal.tags


async def test_decoder_closes_the_underlying_stream_on_rejection():
    closed = asyncio.Event()

    async def chunks():
        try:
            yield "invalid\n"
        finally:
            closed.set()

    source = chunks()
    result = await agent(lambda turn: decode(source)).run("reject")
    assert result.reason == "INFERENCE_FAILED" and closed.is_set()


async def test_snapshot_cost_cannot_start_an_expired_inference(
    monkeypatch, advance_loop
):
    from streampilot.agent._history import Snapshot

    original = Snapshot.view
    started = []

    def slow_view(snapshot, **kwargs):
        advance_loop(2)
        return original(snapshot, **kwargs)

    async def model(turn):
        started.append(turn)
        yield Text("late")

    monkeypatch.setattr(Snapshot, "view", slow_view)
    result = await agent(model, limits=Limits(model_timeout_s=1)).run("test")
    assert result.reason == "INFERENCE_TIMEOUT"
    assert not started


async def test_timely_model_eof_keeps_dispatched_reads_on_their_own_budget(
    advance_loop,
):
    async def model(turn):
        if not turn.receipts:
            for i in range(5):
                yield ToolCall("read", {"i": i})
        else:
            yield Text("ok")
            yield Finish()

    async def read(call):
        i = call.arguments["i"]
        if i == 0:
            # The model is done, but the owner has not consumed its EOF yet.
            advance_loop(2)
        return i

    runtime = agent(model, read, concurrency=4, limits=Limits(model_timeout_s=1))
    result = await runtime.run("test")
    assert result.text == "ok"
    assert sorted(r.value for r in result.receipts) == list(range(5))
    assert "tool.discarded" not in kinds(result)
    replay_trace(dump_trace(result))


async def test_waiting_call_discarded_if_inference_expires_before_it_can_start():
    release = asyncio.Event()
    calls = []

    async def read(call):
        calls.append(call.arguments["i"])
        await release.wait()
        return 1

    async def model(turn):
        yield ToolCall("read", {"i": 1})
        yield ToolCall("read", {"i": 2})
        try:
            await asyncio.Event().wait()
        finally:
            release.set()
            await asyncio.sleep(0.02)

    runtime = agent(model, read, concurrency=1, limits=Limits(model_timeout_s=0.04))
    result = await runtime.run("read", timeout=1)
    assert result.reason == "INFERENCE_TIMEOUT"
    # The first read is released by model cleanup, after the logical timeout.
    # Neither that late value nor a placeholder for the queued call is evidence.
    assert calls == [1] and not result.receipts
    assert "tool.completed" not in kinds(result)
    assert {e.source for e in result.events if e.kind == "tool.discarded"} == {
        "m1.t1",
        "m1.t2",
    }


async def test_cancellation_during_shutdown_still_joins_workers():
    closing, entered, cleaned, release = (asyncio.Event() for _ in range(4))

    async def model(turn):
        try:
            entered.set()
            await asyncio.Event().wait()
            yield Text("unexpected")
        finally:
            closing.set()
            try:
                await release.wait()
            finally:
                cleaned.set()

    runtime = agent(model)
    job = asyncio.create_task(runtime.run("stop", timeout=1))
    await entered.wait()
    runtime.cancel()
    await closing.wait()
    job.cancel()
    try:
        with pytest.raises(asyncio.CancelledError):
            await job
        assert cleaned.is_set()
    finally:
        release.set()


async def test_reply_and_immediate_edit_keep_ingress_order():
    async def model(turn):
        if turn.revision == 1:
            yield Text("Choose A?", question=True)
        elif turn.messages == ("new",) and not turn.clarifications:
            yield Text("ok")
            yield Finish()

    runtime = agent(model)
    job = asyncio.create_task(runtime.run("start", timeout=1))
    question = await seen(runtime, "question")
    runtime.reply(question.seq, "yes")
    runtime.revise("new")
    result = await job
    assert result.text == "ok"
    assert kinds(result).index("user.reply") < kinds(result).index("user.revision")


@pytest.mark.parametrize("cleanup", ["slow", "raises"])
@pytest.mark.parametrize("who", ["tool", "model"])
async def test_timeout_observed_even_if_adapter_cleanup_fails_or_takes_time(
    cleanup, who
):
    never = asyncio.Event()
    released = asyncio.Event()

    async def stall():
        try:
            await never.wait()
        finally:
            if cleanup == "raises":
                raise OSError("cleanup")
            await released.wait()

    async def read(call):
        await stall()

    async def model(turn):
        if who == "model":
            await stall()
        elif not turn.receipts:
            yield ToolCall("read")
        elif turn.receipts[0].error == "TIMEOUT":
            released.set()
            yield Text("ok")
            yield Finish()

    runtime = agent(
        model, read, limits=Limits(model_timeout_s=0.05, read_timeout_s=0.02)
    )
    result = await runtime.run("timeout", timeout=0.3)
    if who == "tool":
        assert result.text == "ok"
        assert len(result.receipts) == 1 and result.receipts[0].error == "TIMEOUT"
        assert kinds(result).count("tool.timeout") == 1
    else:
        assert result.reason == "INFERENCE_TIMEOUT"
        assert kinds(result).count("inference.timeout") == 1


async def test_tool_timeout_signals_before_the_physical_slot_is_released():
    releasing, clean = asyncio.Event(), asyncio.Event()
    started = []

    async def read(call):
        started.append(call.arguments)
        if not call.arguments:
            try:
                await asyncio.Event().wait()
            finally:
                await releasing.wait()
                clean.set()
        assert clean.is_set()
        return "done"

    async def model(turn):
        if not turn.receipts:
            yield ToolCall("read")
        elif len(turn.receipts) == 1 and turn.receipts[0].error == "TIMEOUT":
            yield ToolCall("read", {"second": True})
            await seen(runtime, "tool.proposed", 2)
            assert started == [{}]
            releasing.set()
        elif turn.receipts[-1].value == "done":
            yield Text("ok")
            yield Finish()

    runtime = agent(model, read, concurrency=1, limits=Limits(read_timeout_s=0.03))
    result = await runtime.run("next", timeout=0.5)
    assert result.text == "ok" and started == [{}, {"second": True}]
    assert [r.error for r in result.receipts] == ["TIMEOUT", None]
    assert kinds(result).index("tool.timeout") < kinds(result).index("tool.retired")
    replay_trace(dump_trace(result))


@pytest.mark.parametrize("boundary", ["authorize", "verify"])
async def test_revision_inside_sync_callback_revokes_old_handoff(boundary):
    starts = []

    def revise_if_old(turn):
        if turn.revision == 1:
            runtime.revise("replacement")
        return True

    async def read(call):
        starts.append(call)

    async def model(turn):
        if turn.revision == 1 and boundary == "authorize":
            yield ToolCall("read")
        else:
            yield Text(turn.messages[0])
            yield Finish()

    runtime = AgentRuntime(
        model,
        {"read": ReadTool(read, lambda turn, call: revise_if_old(turn))},
        verify=lambda turn, text: revise_if_old(turn),
    )
    result = await runtime.run("old", timeout=1)
    assert (result.revision, result.text) == (2, "replacement")
    assert not starts and not result.receipts


@pytest.mark.parametrize(
    ("limits", "reason", "requests", "calls"),
    [
        (Limits(max_requests=0), "INFERENCE_LIMIT", 0, 0),
        (Limits(max_requests=1), "INFERENCE_LIMIT", 1, 1),
        (Limits(max_tools=0), "TOOL_LIMIT", 1, 0),
        (Limits(max_tools=1), "TOOL_LIMIT", 2, 1),
    ],
)
async def test_work_stops_at_the_budget(limits, reason, requests, calls):
    async def model(turn):
        yield ToolCall("read")

    async def read(call):
        return None

    result = await agent(model, read, limits=limits).run("loop")
    assert (result.status, result.reason) == ("BLOCKED", reason)
    assert kinds(result).count("inference.started") == requests
    assert kinds(result).count("tool.started") == calls


async def test_adapters_cannot_edit_one_anothers_evidence():
    args = {"x": [0]}

    def authorize(turn, call):
        call.arguments["x"].append(1)
        return True

    async def read(call):
        call.arguments["x"].append(2)
        return call.arguments

    async def model(turn):
        if not turn.receipts:
            yield ToolCall("read", args)
            args["x"].append(3)
        else:
            turn.receipts[0].value["x"].append(4)
            yield Text("ok")
            yield Finish()

    def check(turn, text):
        result = turn.receipts[0].value == {"x": [0, 2]}
        turn.receipts[0].value["x"].append(5)
        return result

    runtime = AgentRuntime(model, {"read": ReadTool(read, authorize)}, verify=check)
    result = await runtime.run("test")
    assert result.text == "ok"
    (receipt,) = result.receipts
    assert receipt.value == {"x": [0, 2]} and receipt.call.arguments == {"x": [0]}


async def test_validation_does_not_expose_evidence_to_custom_equality():
    class Values(list):
        def __eq__(self, other):
            self.compared = other
            return super().__eq__(other)

    values = Values([1])

    async def read(call):
        return {"items": values}

    async def model(turn):
        if not turn.receipts:
            yield ToolCall("read")
        else:
            values.compared.clear()
            yield Text("ok")
            yield Finish()

    result = await agent(model, read).run("test")
    assert result.text == "ok"
    assert result.receipts[0].value == {"items": [1]}


async def test_unknown_unauthorized_and_failed_reads_are_correlated():
    starts = []

    async def read(call):
        starts.append(call.name)
        raise OSError("internal detail")

    async def model(turn):
        if not turn.receipts:
            yield ToolCall("unknown")
            yield ToolCall("read", {"deny": True})
            yield ToolCall("read")
        else:
            yield Text("ok")
            yield Finish()

    runtime = agent(model, read, authorize=lambda turn, call: not call.arguments)
    result = await runtime.run("test")
    assert starts == ["read"] and result.text == "ok"
    assert {r.call_id: r.error for r in result.receipts} == {
        "m1.t1": "DENIED",
        "m1.t2": "DENIED",
        "m1.t3": "FAILED",
    }


async def test_delayed_last_frame_cannot_turn_an_invalid_finish_into_a_success(
    monkeypatch,
):
    loop = asyncio.get_running_loop()
    now = [loop.time()]
    monkeypatch.setattr(loop, "time", lambda: now[0])

    async def model(turn):
        yield Text("ok")
        yield Finish()
        await asyncio.sleep(0)
        # The worker queues a suffix and exits on time. The owner sees the
        # suffix after the model deadline, before observing the clean EOF.
        loop.call_soon(now.__setitem__, 0, now[0] + 2)
        yield ToolCall("late")

    result = await agent(model, limits=Limits(model_timeout_s=1)).run("test")
    assert result.reason == "INFERENCE_TIMEOUT" and result.text is None
    assert kinds(result).count("inference.timeout") == 1
    assert "tool.started" not in kinds(result)


@pytest.mark.parametrize("sampling", [False, True])
async def test_identical_samples_have_distinct_ids_only_if_the_tool_opts_in(sampling):
    delivered = []
    checked_calls = []

    async def model(turn):
        if not turn.receipts:
            for _ in range(2):
                yield ToolCall("探头/α", {"port": 1})
        else:
            yield Text("ok")
            yield Finish()

    def grant(turn, call):
        checked_calls.append(call)
        return True

    async def sample(call):
        delivered.append(call)
        return len(delivered)

    tool = (
        ReadTool(sample, grant, allow_repeated=sampling)
        if sampling
        else ReadTool(sample, grant)
    )
    result = await AgentRuntime(model, {"探头/α": tool}, verify=verify).run(
        "dos lecturas"
    )
    if sampling:
        assert result.status == "COMPLETED"
        assert checked_calls == delivered and len(delivered) == 2
        assert {r.value for r in result.receipts} == {1, 2}
        assert len({r.call_id for r in result.receipts}) == 2
    else:
        assert result.reason == "DUPLICATE_CALL" and len(delivered) <= 1


async def test_unverified_text_is_never_published_as_part_of_a_question():
    async def model(turn):
        yield Text("DO NOT PUBLISH")
        yield Text(" Which one?", question=True)

    result = await agent(model).run("anything", timeout=0.1)
    assert result.reason == "INVALID_QUESTION"
    assert not any(e.kind == "question" for e in result.events)
    assert not result.text


@pytest.mark.parametrize("when", ["proposal", "inference.completed"])
async def test_edits_preempt_queued_frames_and_eof(monkeypatch, when):
    turns = []

    async def model(turn):
        turns.append(turn)
        yield Text("obsolete" if turn.revision == 1 else "ok")
        yield Finish()

    runtime = agent(model, capacity=1)
    post = runtime._post

    def revise_before_owner(kind, revision, source, value=None):
        post(kind, revision, source, value)
        if source == "m1" and kind == when:
            runtime.revise("replace")
            runtime.amend("append")

    monkeypatch.setattr(runtime, "_post", revise_before_owner)
    result = await runtime.run("original", timeout=1)
    assert result.text == "ok"
    assert [turn.messages for turn in turns] == [("original",), ("replace", "append")]
    assert [turn.inference_id for turn in turns] == ["m1", "m2"]
    assert [result.events[t.input_seq - 1].kind for t in turns] == [
        "user.message",
        "user.amendment",
    ]
    assert kinds(result).count("inference.discarded") == 1
    assert kinds(result).count("inference.completed") == 1
    replay_trace(dump_trace(result))


async def test_historical_and_current_receipts_are_private_in_every_callback():
    """Nested containers remain mutable without changing evidence for a later caller."""
    value = {"rows": [[1, True, None, "λ"], {"fields": [2.0]}], "empty": {}}
    arguments = {"items": [{"b": [], "a": [0]}]}
    observed = []

    def inspect(turn, who):
        if not turn.previous_receipts:
            return
        (previous,) = turn.previous_receipts
        assert previous.value == value
        assert previous.call.arguments == arguments
        assert list(previous.call.arguments["items"][0]) == ["b", "a"]
        previous.call.arguments["items"][0]["b"].append(who)
        previous.value["rows"][0].clear()
        previous.value["rows"][1]["fields"].append(who)
        previous.value["empty"]["new"] = who
        for receipt in turn.receipts:
            assert receipt.value == value
            assert receipt.call.arguments == arguments
            receipt.value["rows"].clear()
            receipt.call.arguments.clear()
        observed.append(who)

    async def model(turn):
        inspect(turn, "model")
        if not turn.receipts:
            yield ToolCall("load", arguments)
        elif turn.revision == 1:
            runtime.amend("refresh")
        elif len(turn.receipts) == 1:
            yield ToolCall("use", arguments)
        else:
            yield Text("ok")
            yield Finish()

    def authorize(turn, call):
        inspect(turn, "authorize")
        call.arguments["items"].clear()
        return True

    def deduplicate(turn, call):
        inspect(turn, "deduplicate")
        assert call.arguments == arguments
        call.arguments.clear()
        return ("task", "v1")

    async def execute(call):
        assert call.arguments == arguments
        return value

    def verify(turn, text):
        inspect(turn, "verify")
        return True

    tool = ReadTool(execute, authorize, deduplicate=deduplicate)
    runtime = AgentRuntime(model, {"load": tool, "use": tool}, verify=verify)
    result = await runtime.run("test")
    assert result.text == "ok" and len(result.receipts) == 2
    assert observed == ["model", "authorize", "deduplicate"] * 2 + ["model", "verify"]
    assert all(
        r.value == value and r.call.arguments == arguments for r in result.receipts
    )
    result.receipts[0].value["rows"].clear()
    assert result.receipts[1].value["rows"] == [[1, True, None, "λ"], {"fields": [2.0]}]


async def test_deep_json_receipt_cannot_overflow_the_session_driver():
    async def read(call):
        value = 0
        for _ in range(1100):
            value = [value]
        return value

    async def model(turn):
        if not turn.receipts:
            yield ToolCall("read")
        else:
            yield Text("ok")
            yield Finish()

    result = await agent(model, read).run("nested arrays")
    assert result.reason == "VERIFIED"
    (receipt,) = result.receipts
    # Some Python JSON implementations reject this depth during validation.
    if receipt.error is None:
        value = receipt.value
        for _ in range(1100):
            (value,) = value
        assert value == 0
    else:
        assert receipt.error == "FAILED"
