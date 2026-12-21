"""Monitor the public event stream without access to the session or its tools."""

import asyncio

import pytest

from streampilot.agent import Agent, Event, ReadTool, dump_trace, replay_trace
from streampilot.agent.monitor import HealthStatus, RuntimeMonitor, assess, watch


async def test_waiting_for_user_is_normal_even_on_a_long_timer():
    async def chat(messages):
        if not calls:
            calls.append(messages)
            yield '{"type":"TEXT","text":"private question","question":true}'
        else:
            yield '{"type":"TEXT","text":"ok"}\n{"type":"FINISH"}'

    calls = []
    monitor = RuntimeMonitor()
    agent = Agent(chat, {}, verify=lambda turn, answer: answer == "ok")
    async with agent.start("private goal") as session:
        async for event in session.events():
            monitor.observe(event)
            if event.kind == "question":
                question = event.seq
            if event.kind == "idle.start":
                sample = monitor.sample(event.at_ns + 20_000_000_000)
                assert sample.phase == "user"
                assert not sample.uncertain
                assert sample.rule == HealthStatus.HEALTHY
                session.reply(question, "private reply")
        result = await session.result()
    assert result.status == "COMPLETED"
    assert monitor.sample(result.events[-1].at_ns) is None
    assert replay_trace(dump_trace(result))[-1].detail == "VERIFIED"


async def test_heartbeat_only_sees_bounded_metadata_and_cannot_change_the_run():
    prompts, turns = [], []
    finish = asyncio.Event()

    async def main(messages):
        turns.append(messages)
        if len(turns) <= 4:
            yield '{"type":"TOOL_CALL","name":"private_lookup","arguments":{}}'
        else:
            await finish.wait()
            yield '{"type":"TEXT","text":"ok"}\n{"type":"FINISH"}'

    async def read(call):
        return "private receipt"

    async def heartbeat(messages):
        prompts.append(messages)
        yield "SUSPECTED_"
        yield "STALL"

    agent = Agent(
        main,
        {"private_lookup": ReadTool(read, lambda *_: True, allow_repeated=True)},
        verify=lambda *_: True,
    )
    async with agent.start("private goal") as session:
        try:
            async with asyncio.timeout(1):
                check = await watch(session.events(), chat=heartbeat, interval_s=0.01)
            assert len(prompts) == 1
            assert check.status == HealthStatus.SUSPECTED_STALL
            assert check.sample.rule == HealthStatus.UNKNOWN
            assert check.sample.outcomes == ("completed",) * 4
            assert "private" not in str(prompts)
            assert "m1.t1" not in str(prompts)
            assert len(turns) == 5
        finally:
            finish.set()
        result = await session.result()
    assert result.status == "COMPLETED"
    assert len(turns) == 5
    assert "SUSPECTED_STALL" not in str(turns)
    assert (
        sum(e.kind == "inference.started" for e in replay_trace(dump_trace(result)))
        == 5
    )


def prefix():
    return [
        Event(1, 0, "user.message", 1, "user", "private request"),
        Event(2, 0, "inference.started", 1, "m1"),
        Event(3, 0, "park.start", 1, "", "m1"),
    ]


async def test_delayed_response_after_cancelled_service_is_unknown():
    monitor = RuntimeMonitor()
    for event in prefix():
        monitor.observe(event)
    sample = monitor.sample(2_000_000_000)

    async def cancelled(messages):
        asyncio.current_task().cancel()
        await asyncio.sleep(0)
        yield "SUSPECTED_STALL"

    assert await asyncio.create_task(assess(sample, cancelled)) == HealthStatus.UNKNOWN


@pytest.mark.parametrize(
    "outcome", ["timeout", "invalid", "long", "partial", "unavailable"]
)
async def test_model_failure_never_promotes_a_rule_alarm(outcome):
    monitor = RuntimeMonitor()
    for event in prefix():
        monitor.observe(event)
    for i in range(3):
        for j, kind in enumerate(("tool.proposed", "tool.failed", "inference.started")):
            monitor.observe(Event(4 + i * 3 + j, 0, kind, 1, f"m{i}"))
    sample = monitor.sample(0)
    assert sample.rule == HealthStatus.SUSPECTED_STALL

    async def failing(messages):
        if outcome == "unavailable":
            raise OSError
        if outcome == "long":
            yield " " * 80
        yield "SUSPECTED_STALL"
        if outcome == "timeout":
            await asyncio.Event().wait()
        if outcome == "partial":
            raise ValueError
        if outcome == "invalid":
            yield "\nHEALTHY"

    assert await assess(sample, failing, timeout_s=0.01) == HealthStatus.UNKNOWN


async def test_user_edits_and_late_worker_cleanup_cannot_revive_a_stale_probe():
    started, release = asyncio.Event(), asyncio.Event()
    advanced = asyncio.Event()

    async def events():
        for event in prefix():
            yield event
        await started.wait()
        yield Event(4, 1, "user.amendment", 2, "user")
        yield Event(5, 2, "inference.discarded", 1, "m1")
        yield Event(6, 3, "inference.started", 2, "m2")
        yield Event(7, 4, "tool.retired", 1, "m1.t1")
        release.set()
        await advanced.wait()

    async def chat(messages):
        started.set()
        await release.wait()
        yield "SUSPECTED_STALL"

    async with asyncio.timeout(1):
        assert await watch(events(), chat=chat, interval_s=0.002) is None
    assert release.is_set()


async def test_subscriber_does_not_close_on_a_tick_or_extend_a_terminal_session():
    waiting, stopped = asyncio.Event(), asyncio.Event()

    async def events():
        # Start with a pause longer than several ticks.
        await asyncio.sleep(0.02)
        for event in prefix():
            yield event
        await waiting.wait()
        yield Event(4, 1, "run.cancelled", 1, "")
        await asyncio.Event().wait()

    async def chat(messages):
        try:
            waiting.set()
            await asyncio.Event().wait()
            yield "HEALTHY"
        finally:
            stopped.set()

    async with asyncio.timeout(0.25):
        assert await watch(events(), chat=chat, interval_s=0.002) is None
    assert stopped.is_set()


@pytest.mark.parametrize("cancel_observer", [True, False])
async def test_stubborn_service_cannot_extend_timeout_or_swallow_cancellation(
    cancel_observer,
):
    monitor = RuntimeMonitor()
    for event in prefix():
        monitor.observe(event)
    entered = asyncio.Event()
    cleanup = asyncio.Event()
    release = asyncio.Event()
    retired = asyncio.Event()

    async def stubborn(messages):
        try:
            entered.set()
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            cleanup.set()
            await release.wait()
            yield "SUSPECTED_STALL"
        finally:
            retired.set()

    task = asyncio.create_task(
        assess(
            monitor.sample(2_000_000_000),
            stubborn,
            timeout_s=5 if cancel_observer else 0.01,
        )
    )
    async with asyncio.timeout(1):
        await entered.wait()
        if cancel_observer:
            task.cancel()
        await cleanup.wait()
        try:
            done, _ = await asyncio.wait({task}, timeout=0.05)
            assert task in done
            if cancel_observer:
                assert task.cancelled()
            else:
                assert task.result() == HealthStatus.UNKNOWN
        finally:
            release.set()
            await retired.wait()


def test_interrupted_model_cleanup_and_unresolved_write_survive_an_edit():
    monitor = RuntimeMonitor()
    for event in prefix():
        monitor.observe(event)
    monitor.observe(Event(4, 1, "user.revision", 2, "user"))
    monitor.observe(Event(5, 2, "park.end", 1, "", "user.revision"))
    monitor.observe(Event(6, 3, "park.start", 2, "", "m1"))
    sample = monitor.sample(3_000_000_000)
    assert sample.phase == "cleanup" and sample.inferences == 0
    assert sample.rule == HealthStatus.UNKNOWN and not sample.uncertain

    monitor = RuntimeMonitor()
    monitor.observe(prefix()[0])
    monitor.observe(Event(2, 2, "write.checking", 1, "m1.t1"))
    monitor.observe(Event(3, 3, "user.revision", 2, "user"))
    sample = monitor.sample(3_000_000_000)
    assert sample.phase == "write" and not sample.uncertain
    monitor.observe(Event(4, 4, "write.resolved", 1, "m1.t1"))
    assert monitor.sample(5).phase != "write"


@pytest.mark.parametrize("cancel_observer", [False, True])
async def test_a_live_read_can_finish_without_waiting_for_or_accepting_a_probe(
    cancel_observer,
):
    pending = asyncio.Event()
    release = asyncio.Event()
    fresh = asyncio.Event()
    finish = asyncio.Event()
    started = asyncio.Event()
    calls = 0

    async def main(messages):
        nonlocal calls
        calls += 1
        if calls <= 5:
            yield '{"type":"TOOL_CALL","name":"sample","arguments":{}}'
        else:
            fresh.set()
            await finish.wait()
            yield '{"type":"TEXT","text":"ok"}\n{"type":"FINISH"}'

    async def read(call):
        if calls == 5:
            pending.set()
            await release.wait()
        return calls

    async def heartbeat(messages):
        started.set()
        await fresh.wait()
        yield "SUSPECTED_STALL"

    tool = ReadTool(read, lambda *_: True, allow_repeated=True)
    agent = Agent(main, {"sample": tool}, verify=lambda *_: True)
    async with asyncio.timeout(2), agent.start("five samples") as session:
        await pending.wait()
        observer = asyncio.create_task(
            watch(session.events(), chat=heartbeat, interval_s=0.005)
        )
        try:
            await started.wait()
            if cancel_observer:
                observer.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await observer
            release.set()
            await fresh.wait()
            if not cancel_observer:
                # Same revision, but a newer receipt has superseded the old assessment.
                assert await observer is None
        finally:
            release.set()
            finish.set()
        result = await session.result()
    assert result.reason == "VERIFIED" and len(result.receipts) == 5
    assert calls == 6
