"""Portable event replay must be independent from input text and live workers."""

import asyncio
import json
from dataclasses import asdict

import pytest

from streampilot.agent import Agent, Event, ReadTool, dump_trace, replay_trace


async def example():
    chats = iter(
        (
            '{"type":"TEXT","text":"private question","question":true}',
            '{"type":"TOOL_CALL","name":"private tool","arguments":{"n":"private key"}}',
            '{"type":"TEXT","text":"private answer"}\n{"type":"FINISH"}',
        )
    )

    async def model(messages):
        yield next(chats)

    async def read(call):
        await asyncio.sleep(0)
        return "private value"

    agent = Agent(
        model,
        {"private tool": ReadTool(read, lambda t, c: True)},
        verify=lambda t, text: True,
    )
    async with agent.start("private message", timeout=2) as session:
        async for event in session.events():
            if event.kind == "question":
                session.reply(event.seq, "private reply")
        return await session.result()


async def test_replay_retains_relative_timing_and_ids_without_model_or_user_content():
    result = await example()
    trace = dump_trace(result)
    assert "private" not in trace
    assert "private question" in [e.detail for e in result.events]
    events = replay_trace(trace)
    assert events[0].at_ns == 0
    assert len(events) == len(result.events)
    for live, saved in zip(result.events, events, strict=True):
        assert (live.seq, live.kind, live.revision, live.source) == (
            saved.seq,
            saved.kind,
            saved.revision,
            saved.source,
        )
        assert live.at_ns - result.events[0].at_ns == saved.at_ns
        if live.kind.startswith(("idle.", "park.")):
            assert live.detail == saved.detail
    assert events[-1].kind == "run.completed" and events[-1].detail == "VERIFIED"


@pytest.mark.parametrize(
    "fault",
    [
        "truncated",
        "sequence",
        "time",
        "revision",
        "wake",
        "duplicate",
        "body",
        "source",
        "terminal",
        "extra",
        "reply_before_question",
        "foreign_question",
        "double_reply",
        "missing_worker",
        "wrong_wake",
        "early_retirement",
        "cancel_then_finish",
        "missing_question_source",
        "partial_without_read",
        "partial_without_timer",
        "unknown_wake",
    ],
)
async def test_replay_rejects_broken_event_order_and_incomplete_timelines(fault):
    doc = json.loads(dump_trace(await example()))
    events = doc["events"]
    match fault:
        case "truncated":
            events.pop()
        case "sequence":
            events[3]["seq"] = True
        case "time":
            events[-1]["at_ns"] = 0
        case "revision":
            events[-1]["revision"] = 2
        case "wake":
            next(e for e in events if e["kind"] == "idle.end")["kind"] = "park.end"
        case "duplicate":
            next(e for e in events if e["kind"] == "tool.completed")["kind"] = (
                "tool.started"
            )
        case "body":
            events[1] = None
        case "source":
            next(e for e in events if e["kind"] == "tool.completed")["source"] = (
                "missing"
            )
        case "terminal":
            events[-1]["detail"] = "DENIED"
        case "extra":
            events[2]["other"] = "unrecognized"
        case "reply_before_question":
            question = next(e for e in events if e["kind"] == "question")
            reply = next(e for e in events if e["kind"] == "user.reply")
            for key in ("kind", "source"):
                question[key], reply[key] = reply[key], question[key]
            next(
                e
                for e in events
                if e["kind"] == "inference.started" and e["source"] == "m2"
            )["detail"] = str(question["seq"])
        case "foreign_question":
            next(e for e in events if e["kind"] == "question")["source"] = "other"
        case "double_reply":
            next(e for e in events if e["kind"] == "question").update(
                kind="user.reply", source="user"
            )
        case "missing_worker":
            next(e for e in events if e["kind"] == "park.start")["detail"] = "ghost"
        case "wrong_wake":
            next(e for e in events if e["kind"] == "idle.end")["detail"] = (
                "user.amendment"
            )
        case "missing_question_source":
            next(e for e in events if e["kind"] == "idle.start")["detail"] = (
                "question:999"
            )
        case "partial_without_read":
            next(e for e in events if e["kind"] == "idle.start")["detail"] += ",partial"
        case "partial_without_timer":
            next(e for e in events if e["kind"] == "idle.end")["detail"] = "partial"
        case "unknown_wake":
            next(e for e in events if e["kind"] == "idle.end")["detail"] = "ghost"
        case "early_retirement" | "cancel_then_finish":
            incoming = (
                {"kind": "tool.retired", "source": "m2.t1"}
                if fault == "early_retirement"
                else {"kind": "user.cancel", "source": "user"}
            )
            events.insert(-3, events[-4] | incoming | {"detail": ""})
            for i, e in enumerate(events, 1):
                e["seq"] = i
    with pytest.raises(ValueError):
        replay_trace(json.dumps(doc))


@pytest.mark.parametrize(
    "fault", ["bare", "unknown", "failed", "missing", "stale", "earlier"]
)
async def test_replay_rejects_verified_completion_without_clean_current_inference(
    fault,
):
    doc = json.loads(dump_trace(await example()))
    events = doc["events"]
    if fault == "bare":
        doc["events"] = [events[0], events[-1] | {"seq": 2}]
    elif fault == "failed":
        next(e for e in reversed(events) if e["kind"] == "inference.completed")[
            "kind"
        ] = "inference.failed"
    else:
        finish = next(e for e in events if e["kind"] == "finish.proposed")
        if fault == "unknown":
            finish["kind"] = "inference.hallucinated"
        elif fault == "missing":
            events.remove(finish)
            for i, e in enumerate(events, 1):
                e["seq"] = i
        elif fault == "stale":
            finish["kind"] = "finish.stale"
        else:
            finish["source"] = "m1"
    with pytest.raises(ValueError):
        replay_trace(json.dumps(doc))


@pytest.mark.parametrize(
    "fault",
    [
        "unresolved",
        "unproposed",
        "failed_eos",
        "unconfirmed",
        "duplicate",
        "old_snapshot",
    ],
)
def test_replay_rejects_an_invented_write_or_silent_new_inference(fault):
    frames = [
        ("user.message", "user", ""),
        ("inference.started", "m1", "1"),
        ("write.proposed", "m1.t1", ""),
        ("inference.completed", "m1", ""),
        ("write.checking", "m1.t1", ""),
        ("write.resolved", "m1.t1", "APPLIED"),
    ]
    if fault == "unresolved":
        del frames[4:]
    elif fault == "unproposed":
        del frames[2]
    elif fault == "failed_eos":
        frames[3] = ("inference.failed", "m1", "")
    elif fault == "unconfirmed":
        frames[-1] = ("write.resolved", "m1.t1", "UNKNOWN")
    elif fault == "duplicate":
        frames.append(frames[-1])
    else:
        del frames[2]
        del frames[3:]
    frames += [
        ("inference.started", "m2", "1" if len(frames) < 5 else str(len(frames))),
        ("finish.proposed", "m2", ""),
        ("inference.completed", "m2", ""),
        ("run.completed", "", "VERIFIED"),
    ]
    with pytest.raises(ValueError):
        replay_trace(v1_trace(frames))


def v1_trace(frames):
    events = []
    revision = 1
    for i, (kind, source, detail) in enumerate(frames, 1):
        if kind in ("user.revision", "user.amendment"):
            revision += 1
        events.append(asdict(Event(i, i - 1, kind, revision, source, detail)))
    return json.dumps({"format": "streampilot.events.v1", "events": events})


@pytest.mark.parametrize("decision", ["evidence.reused", "evidence.rejected"])
def test_v1_evidence_is_an_input_but_only_reused_evidence_can_be_invalidated(decision):
    frames = [
        ("user.message", "user", ""),
        ("inference.started", "m1", "1"),
        ("tool.proposed", "m1.t1", ""),
        ("tool.started", "m1.t1", ""),
        ("tool.completed", "m1.t1", ""),
        ("inference.completed", "m1", ""),
        ("user.amendment", "user", ""),
        (decision, "m1.t1", ""),
    ]
    blocked = ("run.blocked", "", "NO_PROGRESS")
    start = ("inference.started", "m2", "8")
    failed = ("inference.failed", "m2", "")
    replay_trace(v1_trace([*frames, start, failed, blocked]))
    with pytest.raises(ValueError):
        replay_trace(v1_trace([*frames, ("inference.started", "m2", "7"), blocked]))

    amendment = ("user.amendment", "user", "")
    reuse = ("evidence.reused", "m1.t1", "")
    with pytest.raises(ValueError):
        replay_trace(v1_trace([*frames, reuse, blocked]))
    with pytest.raises(ValueError):
        replay_trace(v1_trace([*frames, amendment, amendment, reuse, blocked]))
    invalidated = ("evidence.invalidated", "m1.t1", "")
    if decision == "evidence.reused":
        replay_trace(v1_trace([*frames, invalidated, blocked]))
        replay_trace(v1_trace([*frames, amendment, reuse, blocked]))
    else:
        with pytest.raises(ValueError):
            replay_trace(v1_trace([*frames, amendment, reuse, blocked]))
        with pytest.raises(ValueError):
            replay_trace(v1_trace([*frames, invalidated, blocked]))
    with pytest.raises(ValueError):
        replay_trace(v1_trace([*frames, invalidated, start, blocked]))


async def test_replay_rejects_calls_assigned_to_another_model():
    doc = json.loads(dump_trace(await example()))
    shifted = json.dumps(doc).replace("m2.t1", "m1.t1")
    with pytest.raises(ValueError):
        replay_trace(shifted)
