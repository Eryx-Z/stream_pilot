"""Reuse requires a trusted application decision. A model cannot mint evidence."""

import asyncio
import json

import pytest

from streampilot.agent import (
    Agent,
    AgentRuntime,
    Finish,
    Limits,
    ReadTool,
    Text,
    ToolCall,
    dump_trace,
    replay_trace,
)


async def exercise(runtime, *controls):
    async with asyncio.timeout(2):
        job = asyncio.create_task(runtime.run("α", timeout=1.5))
        prompts = iter(controls)
        async for event in runtime.listen():
            if event.kind == "question":
                for control in next(prompts):
                    getattr(runtime, control)("β")
        return await job


async def test_retention_preserves_origin_without_implicitly_granting_access():
    calls, snapshots, approvals = [], [], []

    async def model(turn):
        snapshots.append(turn)
        if turn.revision == 1 and not turn.receipts:
            yield ToolCall("A", {"k": ["private"]})
            yield ToolCall("A", {"k": ["other"]})
        elif turn.revision < 3:
            yield Text("?", question=True)
        elif not turn.receipts:
            yield ToolCall("B")
        else:
            yield Text("ok")
            yield Finish()

    async def lookup(call):
        calls.append(call)
        return {"status": False, "x": ["0"]}

    def reuse(turn, evidence):
        assert not (turn.receipts or turn.retained or turn.pending)
        approvals.append((turn.revision, evidence.origin_revision))
        key = evidence.receipt.call.arguments["k"].pop()
        evidence.receipt.value["x"].clear()
        return key == "private"

    def verify(turn, answer):
        return turn.receipts[0].error == "DENIED" and turn.retained[0].receipt.value[
            "x"
        ] == ["0"]

    runtime = AgentRuntime(
        model,
        {
            "A": ReadTool(lookup, lambda t, c: True, reuse=reuse),
            "B": ReadTool(
                lookup, lambda t, c: any(r.call.name == "A" for r in t.receipts)
            ),
        },
        verify=verify,
        limits=Limits(max_tools=3),
    )
    result = await exercise(runtime, ["amend"], ["amend"])
    assert result.status == "COMPLETED" and len(calls) == 2
    assert len(result.retained) == 1 and len(result.receipts) == 1
    saved = result.retained[0]
    assert saved.origin_revision == 1
    assert saved.receipt.call.arguments == {"k": ["private"]}
    assert saved.receipt.call_id == "m1.t1"
    assert all(origin == 1 for revision, origin in approvals)
    assert snapshots[2].retained == snapshots[3].retained == result.retained
    trace = dump_trace(result)
    assert "private" not in trace
    events = replay_trace(trace)
    assert [(e.revision, e.source) for e in events if e.kind == "evidence.reused"] == [
        (2, "m1.t1"),
        (3, "m1.t1"),
    ]
    assert sum(e.kind == "tool.completed" for e in events) == 2
    assert sum(e.kind == "evidence.rejected" for e in events) == 1


def scenario(*, reuse, authorize=lambda t, c: True, read=None, revisions=2, count=1):
    async def model(turn):
        if turn.revision == 1 and not turn.receipts:
            for i in range(count):
                yield ToolCall("κ")
        elif turn.revision < revisions:
            yield Text("?", question=True)
        else:
            yield Text("ok")
            yield Finish()

    async def default(call):
        return None

    return AgentRuntime(
        model,
        {"κ": ReadTool(read or default, authorize, reuse=reuse, allow_repeated=True)},
        verify=lambda t, s: True,
    )


@pytest.mark.parametrize(
    "reason",
    ["missing", "revoked", "denied", "exception", "truthy", "failed", "timeout"],
)
async def test_no_implicit_permission_or_resurrection(reason):
    inspected = []

    def reuse(turn, evidence):
        inspected.append(turn.revision)
        if reason == "exception":
            raise ValueError("private")
        return 1 if reason == "truthy" else True

    def authorize(turn, call):
        return not ((turn.revision == 2 and reason == "revoked") or reason == "denied")

    async def read(call):
        if reason == "failed":
            raise ValueError
        if reason == "timeout":
            raise TimeoutError
        return 5

    runtime = scenario(
        reuse=None if reason == "missing" else reuse,
        authorize=authorize,
        read=read,
        revisions=3,
    )
    result = await exercise(runtime, ["amend"], ["amend"])
    assert result.text == "ok" and not result.retained and not result.receipts
    assert inspected == ([2] if reason in ("exception", "truthy") else [])
    assert "private" not in dump_trace(result)
    replay_trace(dump_trace(result))


@pytest.mark.parametrize(
    "commands", [["revise"], ["amend", "revise", "amend"], ["amend", "amend"]]
)
async def test_replacement_or_skipped_version_clears_evidence(commands):
    inspected = []

    def reuse(turn, evidence):
        inspected.append(evidence)
        return True

    runtime = scenario(reuse=reuse)
    result = await exercise(runtime, commands)
    assert result.text == "ok" and not inspected and not result.retained
    replay_trace(dump_trace(result))


@pytest.mark.parametrize("action", ["cancel", "revise", "amend"])
async def test_control_from_callback_cannot_reintroduce_old_receipt(action):
    def decide(turn, evidence):
        if action == "cancel":
            runtime.cancel()
        else:
            getattr(runtime, action)("changed")
        return True

    runtime = scenario(reuse=decide)
    result = await exercise(runtime, ["amend"])
    assert not result.retained and not result.receipts
    assert result.status == ("CANCELLED" if action == "cancel" else "COMPLETED")
    assert not any(e.kind == "evidence.reused" for e in result.events)
    replay_trace(dump_trace(result))


async def test_samples_are_distinct_and_json_null_is_a_valid_result():
    runtime = scenario(reuse=lambda t, e: e.receipt.call_id == "m1.t2", count=2)
    result = await exercise(runtime, ["amend"])
    assert len(result.retained) == 1
    saved = result.retained[0].receipt
    assert saved.call_id == "m1.t2" and saved.value is None
    replay_trace(dump_trace(result))


@pytest.mark.parametrize("at", ["read", "finish", "question", "new_turn"])
async def test_withdrawn_evidence_cannot_drive_a_tool_question_or_answer(at):
    enabled, delivered, verified = True, [], []
    authorized = []

    async def read(call):
        nonlocal enabled
        delivered.append(call.name)
        if call.name == "next":
            enabled = False
        return [False]

    async def model(turn):
        nonlocal enabled
        if turn.revision == 1:
            if turn.receipts:
                yield Text("?", question=True)
            else:
                yield ToolCall("a")
        else:
            if at != "new_turn":
                enabled = False
            if at in ("read", "new_turn"):
                yield ToolCall("next")
            elif at == "question":
                yield Text("private?", question=True)
            else:
                yield Text("private")
                yield Finish()

    runtime = AgentRuntime(
        model,
        {
            "a": ReadTool(read, lambda t, c: True, reuse=lambda t, e: enabled),
            "next": ReadTool(read, lambda t, c: authorized.append(c.name) is None),
        },
        verify=lambda t, s: verified.append(s) is None,
    )
    result = await exercise(runtime, ["amend"])
    assert result.reason == "EVIDENCE_INVALIDATED"
    assert not result.text and not result.retained and not verified
    assert delivered == (["a", "next"] if at == "new_turn" else ["a"])
    assert authorized == (["next"] if at == "new_turn" else [])
    replay_trace(dump_trace(result))


async def test_chat_only_exposes_revalidated_evidence_in_a_separate_field():
    contexts = []

    async def model(messages):
        contexts.append(json.loads(messages[1]["content"]))
        if len(contexts) == 1:
            yield '{"type":"TOOL_CALL","name":"δ","arguments":{}}'
        elif len(contexts) == 2:
            yield '{"type":"TEXT","text":"?","question":true}'
        else:
            yield '{"type":"TEXT","text":"ok"}\n{"type":"FINISH"}'

    async def read(call):
        return {"status": False, "error": "x"}

    async with Agent(
        model,
        {"δ": ReadTool(read, lambda t, c: True, reuse=lambda t, e: True)},
        verify=lambda t, s: len(t.retained) == 1,
    ).start("alpha", timeout=2) as session:
        async for event in session.events():
            if event.kind == "question":
                session.amend("edit")
        result = await session.result()
    assert result.text == "ok"
    assert not contexts[-1]["receipts"] and "retained" not in contexts[1]
    assert contexts[-1]["retained"] == [
        {"origin_revision": 1, "receipt": contexts[1]["receipts"][0]}
    ]


@pytest.mark.parametrize(
    "fault", ["missing", "duplicate", "gap", "not_success", "replacement"]
)
async def test_trace_cannot_invent_reuse(fault):
    runtime = scenario(reuse=lambda t, e: True, revisions=3)
    result = await exercise(runtime, ["amend"], ["amend"])
    doc = json.loads(dump_trace(result))
    rows = doc["events"]
    first, _second = [e for e in rows if e["kind"] == "evidence.reused"]
    if fault == "missing":
        first["source"] = "m8.t4"
    elif fault == "gap":
        first["kind"] = "evidence.rejected"
    elif fault == "duplicate":
        rows.insert(rows.index(first), dict(first))
        for i, row in enumerate(rows, 1):
            row["seq"] = i
    elif fault == "not_success":
        next(e for e in rows if e["kind"] == "tool.completed")["kind"] = "tool.failed"
    else:
        next(e for e in rows if e["kind"] == "user.amendment")["kind"] = "user.revision"
    with pytest.raises(ValueError):
        replay_trace(json.dumps(doc))
