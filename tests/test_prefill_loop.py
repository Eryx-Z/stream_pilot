"""Exercise the read-only prefill observer without a model service."""

import asyncio
import json
from pathlib import Path

import pytest

from streampilot.agent import Agent, Limits, ReadTool, dump_trace, replay_trace

END = '{"type":"TEXT","text":"ok"}\n{"type":"FINISH"}'


@pytest.fixture
def start(monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1] / "eval"))
    from prefill_loop import prefill_start

    return prefill_start


def call(name):
    return json.dumps({"type": "TOOL_CALL", "name": name, "arguments": {}}) + "\n"


def allow(*_):
    return True


@pytest.mark.parametrize("enabled", [False, True])
async def test_waits_for_eos_and_preserves_formal_turns(start, enabled):
    end_stream = asyncio.Event()
    release = asyncio.Event()
    formal = asyncio.Event()
    turns, probes = [], []

    async def read(c):
        if c.name == "slow":
            await release.wait()
        return [c.name]

    async def model(messages):
        turns.append(json.loads(messages[1]["content"]))
        if len(turns) == 1:
            yield call("fast") + call("slow")
            await end_stream.wait()
        else:
            formal.set()
            yield END

    async def warm(window):
        probes.append(window)
        window.receipts[0].value.clear()
        window.pending[0].call.arguments["changed"] = True
        release.set()
        try:
            await asyncio.Event().wait()
        finally:
            # A driver waiting for probe cleanup before inference would deadlock.
            await formal.wait()

    tool = ReadTool(read, allow)
    agent = Agent(
        model,
        {"slow": tool, "fast": tool},
        verify=allow,
        limits=Limits(max_requests=2, max_tools=2),
    )
    async with start(agent, "job", warm if enabled else None, timeout=2) as run:
        async for e in run.events():
            if e.kind == "tool.completed" and e.source == "m1.t1":
                assert not probes
                end_stream.set()
            if e.kind == "idle.start" and not enabled:
                release.set()
        result = await run.result()
    assert result.text == "ok"
    assert len(turns) == 2
    assert [r["value"] for r in turns[1]["receipts"]] == [["fast"], ["slow"]]
    assert turns[1]["receipts"][1]["call"]["arguments"] == {}
    assert len(probes) == int(enabled)
    if enabled:
        eos = next(e for e in result.events if e.kind == "inference.completed")
        assert probes[0].at_ns >= eos.at_ns
    replay_trace(dump_trace(result))


async def test_partial_wake_starts_next_read_then_only_previews_new_data(start):
    release = asyncio.Event()
    windows = []

    async def read(c):
        if c.name == "test":
            await release.wait()
        return c.name

    async def model(messages):
        state = json.loads(messages[1]["content"])
        if not state["receipts"]:
            yield call("test") + call("locate")
        elif state["pending"]:
            yield call("definition")
        else:
            yield END

    async def warm(w):
        windows.append((w.inference_id, w.partial, [r.call.name for r in w.receipts]))
        if w.partial:
            await asyncio.Event().wait()
        release.set()
        return END.replace("ok", "probe")

    tools = {k: ReadTool(read, allow) for k in ("locate", "test", "definition")}
    agent = Agent(model, tools, verify=allow, partial_grace_s=0.03)
    result = await start(agent, "job", warm, timeout=2).result()
    assert result.text == "ok"
    assert windows == [("m1", True, ["locate"]), ("m2", False, ["definition"])]
    assert [r.call.name for r in result.receipts] == ["locate", "definition", "test"]
    replay_trace(dump_trace(result))


async def test_only_one_probe_and_new_receipts_coalesce(start):
    more, settled, release = asyncio.Event(), asyncio.Event(), asyncio.Event()
    batches, busy = [], []

    async def read(c):
        if c.name in ("two", "three"):
            await more.wait()
        if c.name == "four":
            await release.wait()
        return c.name

    async def model(messages):
        if not json.loads(messages[1]["content"])["receipts"]:
            yield "".join(map(call, tools))
        else:
            yield END

    async def warm(w):
        busy.append(len(batches))
        batches.append(([r.value for r in w.receipts], len(w.pending), len(busy)))
        if len(batches) == 1:
            more.set()
            await settled.wait()
        else:
            release.set()
        busy.pop()

    tools = {n: ReadTool(read, allow) for n in ("one", "two", "three", "four")}
    agent = Agent(model, tools, verify=allow, limits=Limits(max_requests=2))
    async with start(agent, "job", warm, timeout=2) as run:
        async for e in run.events():
            if e.kind == "idle.start" and e.detail == "m1.t4":
                settled.set()
        result = await run.result()
    assert result.text == "ok"
    assert batches == [(["one"], 3, 1), ([r.value for r in result.receipts[:-1]], 1, 1)]


@pytest.mark.parametrize("action", ["amend", "revise", "cancel", "deadline"])
async def test_invalidated_probe_is_cancelled(start, advance_loop, action):
    entered, stopped = asyncio.Event(), asyncio.Event()

    async def read(c):
        if c.name == "slow":
            await asyncio.Event().wait()
        return 1

    async def model(messages):
        state = json.loads(messages[1]["content"])
        if state["goal"] == "old" and not state["amendments"]:
            yield call("slow") + call("fast")
        else:
            yield END

    async def warm(w):
        entered.set()
        try:
            await asyncio.Event().wait()
        finally:
            stopped.set()

    tool = ReadTool(read, allow)
    agent = Agent(model, {"fast": tool, "slow": tool}, verify=allow, partial_grace_s=5)
    async with start(agent, "old", warm, timeout=2) as run:
        await asyncio.wait_for(entered.wait(), 1)
        if action == "deadline":
            advance_loop(3)
        elif action == "cancel":
            run.cancel()
        else:
            getattr(run, action)("new")
        result = await run.result()
    assert stopped.is_set()
    assert result.reason == {"cancel": "CANCELLED", "deadline": "DEADLINE"}.get(
        action, "VERIFIED"
    )
    # Only a change of goal clears the already accepted fast read.
    assert [r.value for r in result.receipts] == ([] if result.revision == 2 else [1])
    replay_trace(dump_trace(result))


async def test_history_is_opt_in_and_errors_are_isolated(start, caplog):
    release = asyncio.Event()
    probes = []

    async def read(c):
        await release.wait()
        return 1

    async def model(messages):
        yield END if json.loads(messages[1]["content"])["receipts"] else call("read")

    async def warm(w):
        probes.append(w)
        release.set()
        raise ValueError("private detail")

    agent = Agent(model, {"read": ReadTool(read, allow)}, verify=allow)
    result = await start(agent, "job", warm, include_history=True, timeout=2).result()
    assert result.text == "ok" and len(probes) == 1
    assert probes[0].receipts == () and len(probes[0].pending) == 1
    assert "Discarding failed prefill" in caplog.text
    assert "private detail" not in caplog.text
    replay_trace(dump_trace(result))


async def test_mixed_success_and_denial_do_not_reorder_the_probe(start):
    release = asyncio.Event()
    probes = []

    async def read(c):
        if c.name == "slow":
            await release.wait()
        return 1

    async def model(messages):
        if not json.loads(messages[1]["content"])["receipts"]:
            yield call("denied") + call("fast") + call("slow")
        else:
            yield END

    async def warm(w):
        probes.append(w)

    tools = {
        k: ReadTool(read, lambda _, c: c.name != "denied")
        for k in ("denied", "fast", "slow")
    }
    agent = Agent(model, tools, verify=allow, limits=Limits(max_requests=2))
    async with start(agent, "job", warm, timeout=2) as run:
        async for e in run.events():
            if e.kind == "idle.start" and e.detail == "m1.t3":
                await asyncio.sleep(0)
                await asyncio.sleep(0)
                release.set()
        result = await run.result()
    assert result.text == "ok"
    assert [r.error for r in result.receipts] == ["DENIED", None, None]
    assert not probes
