"""Edits start a new set of reads. Historical v1 traces remain replayable."""

import asyncio
import json
from pathlib import Path

import pytest

from streampilot.agent import (
    Agent,
    AgentRuntime,
    Finish,
    ReadTool,
    Text,
    ToolCall,
    dump_trace,
    replay_trace,
)


async def exercise(runtime, edits):
    async with asyncio.timeout(2):
        job = asyncio.create_task(runtime.run("α", timeout=1.5))
        async for event in runtime.listen():
            if event.kind == "question":
                for control, message in edits:
                    getattr(runtime, control)(message)
        return await job


@pytest.mark.parametrize(
    "edits, expected",
    [
        ([("revise", "β")], ("β",)),
        ([("amend", "β")], ("α", "β")),
        ([("amend", "β"), ("amend", "γ")], ("α", "β", "γ")),
        ([("amend", "β"), ("revise", "γ"), ("amend", "δ")], ("γ", "δ")),
    ],
)
async def test_amend_keeps_history_and_revise_forgets_it(edits, expected):
    turns = []

    async def model(turn):
        turns.append(turn)
        if turn.revision > 1:
            yield Text("ok")
            yield Finish()
        elif turn.receipts:
            yield Text("?", question=True)
        else:
            yield ToolCall("lookup", {"key": turn.messages[0]})

    async def read(call):
        return "private"

    result = await exercise(
        AgentRuntime(
            model,
            {"lookup": ReadTool(read, lambda *_: True)},
            verify=lambda turn, text: not turn.receipts,
        ),
        edits,
    )
    assert result.text == "ok" and not result.receipts
    assert [t.revision for t in turns] == [1, 1, len(edits) + 1]
    assert turns[1].receipts[0].value == "private"
    assert turns[2].messages == expected and turns[2].amendments == expected[1:]
    assert turns[2].receipts == turns[2].pending == ()
    replaced = any(control == "revise" for control, _ in edits)
    assert turns[2].previous_receipts == (() if replaced else turns[1].receipts)
    trace = dump_trace(result)
    assert "private" not in trace
    assert not any(e.kind.startswith("evidence.") for e in replay_trace(trace))


@pytest.mark.parametrize("control", ["amend", "revise"])
@pytest.mark.parametrize("allowed", [True, False])
async def test_identical_call_requires_fresh_permission_and_execution(control, allowed):
    grants, calls = [], []

    async def model(turn):
        if not turn.receipts:
            yield ToolCall("read", {"id": "κ"})
        elif turn.revision == 1:
            yield Text("?", question=True)
        else:
            yield Text("ok")
            yield Finish()

    async def read(call):
        calls.append(call)
        return len(calls)

    def grant(turn, call):
        grants.append((turn.revision, turn.receipts))
        return turn.revision == 1 or allowed

    tool = ReadTool(read, grant, deduplicate=lambda *_: ("κ", "v1"))
    result = await exercise(
        AgentRuntime(model, {"read": tool}, verify=lambda *_: True),
        [(control, "try again")],
    )
    assert grants == [(1, ()), (2, ())]
    assert len(calls) == (2 if allowed else 1)
    assert result.reason == "VERIFIED"
    (receipt,) = result.receipts
    assert receipt.call_id == "m3.t1"
    assert (receipt.value, receipt.error) == (
        (2, None) if allowed else (None, "DENIED")
    )
    replay_trace(dump_trace(result))


@pytest.mark.parametrize("mode", ["snapshot", "append"])
@pytest.mark.parametrize("edit", ["other repository", "查询项目 β"])
async def test_chat_amendment_keeps_old_result_and_uses_new_input(mode, edit):
    prompts, keys = [], []

    async def model(messages):
        raw = messages[1]["content"]
        prompts.append(raw)
        if len(prompts) in (1, 3):
            update = json.loads(raw.split("\n")[-1])
            view = update.get("append", update)
            key = (view["amendments"] or [view["goal"]])[-1]
            yield json.dumps(
                {"type": "TOOL_CALL", "name": "lookup", "arguments": {"key": key}}
            )
        elif len(prompts) == 2:
            yield '{"type":"TEXT","text":"?","question":true}'
        else:
            yield '{"type":"TEXT","text":"ok"}\n{"type":"FINISH"}'

    async def read(call):
        keys.append(call.arguments["key"])
        return "private" if len(keys) == 1 else keys[-1]

    async with Agent(
        model,
        {"lookup": ReadTool(read, lambda *_: True)},
        verify=lambda turn, text: [r.value for r in turn.receipts] == [edit],
        context_mode=mode,
    ).start("original", timeout=2) as session:
        async for event in session.events():
            if event.kind == "question":
                session.amend(edit)
        result = await session.result()
    assert result.text == "ok" and keys == ["original", edit]
    assert all(raw.count('"private"') == 1 for raw in prompts[1:])
    if mode == "append":
        assert prompts[2].startswith(prompts[1] + "\n")
        delta = json.loads(prompts[2].split("\n")[-1])["append"]
        assert delta == {"amendments": [edit], "previous_call_ids": ["m1.t1"]}
    else:
        assert json.loads(prompts[2])["previous_call_ids"] == ["m1.t1"]
    assert [r.value for r in result.receipts] == [edit]


@pytest.mark.parametrize(
    "fault", ["missing", "duplicate", "discarded", "not_success", "replacement"]
)
def test_historical_trace_cannot_invent_reuse(fault):
    path = Path(__file__).resolve().parents[1] / "reports" / "m3" / "explicit.jsonl"
    records = (json.loads(line)["trace"] for line in path.read_text().splitlines())
    doc = next(
        record
        for record in records
        if any(e["kind"] == "evidence.reused" for e in record["events"])
    )
    replay_trace(json.dumps(doc))
    rows = doc["events"]
    first = next(e for e in rows if e["kind"] == "evidence.reused")
    if fault == "missing":
        first["source"] = "m8.t4"
    elif fault == "discarded":
        first["source"] = next(
            e["source"] for e in rows if e["kind"] == "tool.discarded"
        )
    elif fault == "duplicate":
        rows.insert(rows.index(first), dict(first))
        for i, row in enumerate(rows, 1):
            row["seq"] = i
    elif fault == "not_success":
        next(e for e in rows if e["kind"] == "tool.completed")["kind"] = "tool.failed"
    else:
        next(e for e in rows if e["kind"] == "user.amendment")["kind"] = "user.revision"
        next(e for e in rows if e["detail"] == "user.amendment")["detail"] = (
            "user.revision"
        )
    with pytest.raises(
        ValueError, match="evidence requires a previous successful read"
    ):
        replay_trace(json.dumps(doc))


@pytest.mark.parametrize("control", ["amend", "revise"])
async def test_new_stream_starts_before_old_cleanup_and_ignores_late_frames(control):
    entered, replacement, cleaned = asyncio.Event(), asyncio.Event(), asyncio.Event()
    seen = []

    async def model(turn):
        seen.append(turn.messages)
        if turn.revision == 1:
            entered.set()
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                # Cleanup cannot finish until the replacement starts.
                await replacement.wait()
                try:
                    yield ToolCall("late")
                    yield Text("stale")
                    yield Finish()
                finally:
                    cleaned.set()
                    raise RuntimeError("late cleanup failure")
        else:
            replacement.set()
            await cleaned.wait()
            await asyncio.sleep(0)
            yield Text("ok")
            yield Finish()

    runtime = AgentRuntime(model, {}, verify=lambda _, text: text == "ok", capacity=1)
    async with asyncio.timeout(2):
        task = asyncio.create_task(runtime.run("first", timeout=1))
        await entered.wait()
        getattr(runtime, control)("next")
        result = await task
    assert result.text == "ok" and not result.receipts
    assert seen == [("first",), ("first", "next") if control == "amend" else ("next",)]
    events = replay_trace(dump_trace(result))
    assert not any(e.kind.startswith("tool.") for e in events)
    assert [(e.kind, e.source) for e in events if e.kind.startswith("inference.")] == [
        ("inference.started", "m1"),
        ("inference.discarded", "m1"),
        ("inference.started", "m2"),
        ("inference.completed", "m2"),
    ]


async def test_shutdown_joins_superseded_inference_even_when_cleanup_is_suspended():
    entered, closing, closed = asyncio.Event(), asyncio.Event(), asyncio.Event()

    async def model(turn):
        if turn.revision == 1:
            entered.set()
            try:
                await asyncio.Event().wait()
            finally:
                closing.set()
                try:
                    await asyncio.Event().wait()
                finally:
                    closed.set()
        else:
            await closing.wait()
            yield Text("ok")
            yield Finish()

    runtime = AgentRuntime(model, {}, verify=lambda *_: True)
    async with asyncio.timeout(2):
        task = asyncio.create_task(runtime.run("first", timeout=1))
        await entered.wait()
        runtime.amend("next")
        result = await task
    assert result.text == "ok" and closed.is_set()
    replay_trace(dump_trace(result))
