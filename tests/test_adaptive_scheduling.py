"""Scheduling depends only on the observed timing, dispatch capacity and budget."""

import asyncio
import json

import pytest

from streampilot.agent import Agent, Event, Limits, ReadTool, dump_trace, replay_trace
from streampilot.reads import Step, guarded_agent
from streampilot.scheduling import _window, adaptive_start

END = '{"type":"TEXT","text":"ok"}\n{"type":"FINISH"}'


def call(name, **arguments):
    return (
        json.dumps({"type": "TOOL_CALL", "name": name, "arguments": arguments}) + "\n"
    )


def allow(*_):
    return True


def test_window_uses_first_proposal_only_and_never_carries_across_turns():
    events = []

    def log(ms, kind, source):
        events.append(Event(len(events) + 1, ms * 1_000_000, kind, 1, source))

    log(10, "inference.started", "m1")
    log(910, "tool.proposed", "m1.t1")
    log(990, "tool.proposed", "m1.t2")
    log(1000, "tool.denied", "m1.t1")
    assert _window(events, ["m1.t2"], 0) is None
    log(1010, "tool.proposed", "m1.t3")
    log(1020, "tool.completed", "m1.t3")
    assert _window(events, ["m1.t2"], 0.2) == 0.9
    assert _window(events, ["m1.t2"], 1.5) == 1.5
    log(2020, "inference.started", "m2")
    log(2040, "tool.proposed", "m2.t1")
    log(2090, "tool.proposed", "m2.t2")
    log(2100, "tool.completed", "m2.t2")
    assert _window(events, ["m2.t1", "m1.t2"], 0) is None
    assert _window(events, ["m2.t1"], 0) == 0.02


async def test_new_read_overlaps_slow_one_but_no_second_speculation():
    release = asyncio.Event()
    turns = []

    async def read(c):
        if c.name == "slow":
            await release.wait()
        return [1, 2]

    async def model(messages):
        state = json.loads(messages[1]["content"])
        turns.append(state)
        if not state["receipts"]:
            yield call("slow") + call("fast")
        elif state["pending"]:
            yield call("next", items={"$ref": "m1.t2"})
        else:
            yield END

    tools = {k: ReadTool(read, allow) for k in ("slow", "fast", "next")}
    agent = guarded_agent(
        model,
        tools,
        verify=allow,
        steps={
            "a": Step("fast"),
            "b": Step("next", after="a", into=("items",)),
            "c": Step("slow"),
        },
        references=True,
        concurrency=2,
    )
    async with adaptive_start(agent, "arbitrary", timeout=2) as run:
        async for event in run.events():
            if (
                event.kind == "idle.start"
                and event.detail == "m1.t1"
                and len(turns) == 2
            ):
                release.set()
        result = await run.result()
    assert result.reason == "VERIFIED"
    assert [len(t["pending"]) for t in turns] == [0, 1, 0]
    assert [r.call.name for r in result.receipts] == ["fast", "next", "slow"]
    assert result.receipts[1].call.arguments == {"items": [1, 2]}
    replay_trace(dump_trace(result))


@pytest.mark.parametrize(
    "mode", ["last_request", "tool_limit", "full", "denied", "failed", "normal"]
)
async def test_wait_for_settled_snapshot(mode):
    release = asyncio.Event()
    turns = []

    async def read(c):
        if c.name == "slow":
            await release.wait()
        elif mode == "failed":
            raise RuntimeError
        return "data"

    async def model(messages):
        view = json.loads(messages[1]["content"])
        turns.append(view)
        if not view["receipts"]:
            yield call("fast") + call("slow")
        else:
            yield END

    tools = {
        "fast": ReadTool(read, lambda *_: mode != "denied"),
        "slow": ReadTool(read, allow),
    }
    limits = Limits(
        max_requests=2 if mode == "last_request" else 5,
        max_tools=2 if mode == "tool_limit" else 4,
    )
    agent = Agent(
        model,
        tools,
        verify=allow,
        limits=limits,
        concurrency=1 if mode == "full" else 2,
    )
    if mode == "normal":
        # An adaptive session must not turn on partial reads for the next one.
        async with adaptive_start(agent, "discard") as prior:
            prior.cancel()
    async with (
        agent.start("job", timeout=2)
        if mode == "normal"
        else adaptive_start(agent, "job", timeout=2)
    ) as run:
        returned = False
        async for event in run.events():
            if event.kind in ("tool.completed", "tool.denied", "tool.failed"):
                returned = True
            if returned and event.kind == "idle.start":
                assert "partial" not in event.detail
                release.set()
        result = await run.result()
    assert result.reason == "VERIFIED"
    assert len(turns) == 2 and len(turns[-1]["receipts"]) == 2
    replay_trace(dump_trace(result))


@pytest.mark.parametrize(
    "action", ["cancel", "amend", "revise", "deadline", "complete"]
)
async def test_events_interrupt_grace_immediately(action):
    release = asyncio.Event()

    async def read(c):
        if c.name == "slow":
            await release.wait()
        return 1

    async def model(messages):
        view = json.loads(messages[1]["content"])
        if view["goal"] == "old" and not view["amendments"] and not view["receipts"]:
            yield call("slow") + call("fast")
        else:
            yield END

    tool = ReadTool(read, allow)
    agent = Agent(
        model, {"fast": tool, "slow": tool}, verify=allow, partial_grace_s=1.5
    )
    timeout = 0.1 if action == "deadline" else 2
    saw_timer = False
    async with adaptive_start(agent, "old", timeout=timeout) as run:
        async for event in run.events():
            if event.kind == "idle.start" and "partial" in event.detail:
                saw_timer = True
                if action == "cancel":
                    run.cancel()
                elif action == "amend":
                    run.amend("new")
                elif action == "revise":
                    run.revise("new")
                elif action == "complete":
                    release.set()
                break
        result = await asyncio.wait_for(run.result(), 1)
    assert saw_timer is (action != "deadline")
    assert result.reason == {"cancel": "CANCELLED", "deadline": "DEADLINE"}.get(
        action, "VERIFIED"
    )
    replay_trace(dump_trace(result))


async def test_model_latency_delays_speculation_and_stale_finish_cannot_publish():
    release = asyncio.Event()
    verified = []

    async def read(c):
        if c.name == "slow":
            await release.wait()
        return 1

    async def model(messages):
        view = json.loads(messages[1]["content"])
        if not view["receipts"]:
            await asyncio.sleep(0.025)
            yield call("slow") + call("fast")
        elif view["pending"]:
            yield END.replace("ok", "premature")
        else:
            yield END

    def verify(turn, text):
        verified.append(text)
        return True

    tool = ReadTool(read, allow)
    agent = Agent(model, {"slow": tool, "fast": tool}, verify=verify)
    async with adaptive_start(agent, "read", timeout=2) as run:
        async for e in run.events():
            if e.kind == "finish.stale":
                release.set()
        result = await run.result()
    assert result.text == "ok" and verified == ["ok"]
    times = {(e.kind, e.source): e.at_ns for e in replay_trace(dump_trace(result))}
    latency = times["tool.proposed", "m1.t1"] - times["inference.started", "m1"]
    eligible = max(times["inference.completed", "m1"], times["tool.completed", "m1.t2"])
    assert times["inference.started", "m2"] - eligible >= latency
