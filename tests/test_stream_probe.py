"""Counterexamples for the v0.1 read-only streaming example."""

import asyncio
import json
from copy import deepcopy
from pathlib import Path

import pytest


@pytest.fixture
def probe(monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1] / "eval"))
    import stream_01

    return stream_01


def call(name):
    return json.dumps(
        {"type": "TOOL_CALL", "name": name, "arguments": {"city": "Osaka"}}
    )


async def test_sealed_frames_and_a_coalesced_answer(probe):
    entered = asyncio.Event()
    seen = []

    async def read(name):
        seen.append(name)
        if len(seen) == 3:
            entered.set()
        await entered.wait()
        return probe.FACTS[name]

    async def model(chat, usage):
        if len(chat) == 2:
            for name in probe.FACTS:
                yield call(name) + "\n"
            await entered.wait()
            yield "\n"
        else:
            assert all(v in chat[-1]["content"] for v in probe.FACTS.values())
            yield (
                json.dumps({"type": "TEXT", "text": " / ".join(probe.FACTS.values())})
                + "\n"
            )
            yield '{"type":"FINISH"}'

    async with asyncio.timeout(2):
        result = await probe.run(model, read=read)
    assert result["result"] == "COMPLETED" and len(result["turns"]) == 2
    assert len(seen) == len(set(seen)) == 3
    assert probe.audit(result) == 3
    for field in ("value", "time", "input", "seal", "answer", "trace", "usage"):
        tampered = deepcopy(result)
        if field == "value":
            tampered["receipts"][0]["value"] = "changed"
        if field == "time":
            tampered["turns"][0]["deltas"][-1][0] = -1
        if field == "input":
            tampered["turns"][1]["request"] = "changed"
        if field == "seal":
            tampered["turns"][0]["deltas"][0][1] = " "
        if field == "answer":
            tampered["answer"] = "changed"
        if field == "trace":
            tampered["events"] = [
                e for e in result["events"] if e["kind"] != "tool.started"
            ]
        if field == "usage":
            tampered["provider"] = probe.QWEN4
            tampered["options"] = probe.SETTINGS
        with pytest.raises(ValueError):
            probe.audit(tampered)


@pytest.mark.parametrize(
    "text",
    [
        "",
        '{"type":"FINISH"}',
        '{"type":"WAIT"}',
        call("send"),
        call("weather") + "\n" + call("weather"),
        '{"type":"TEXT","text":"OK"}\n{"type":"FINISH"}',
    ],
)
async def test_no_false_finish_or_unbounded_inference(probe, text):
    async def model(chat, usage):
        yield text

    result = await probe.run(model)
    assert result["result"] == "BLOCKED" and not result["answer"]
    assert not any(
        e["kind"] == "tool.started" and e["detail"] == "send" for e in result["events"]
    )
    assert len(result["turns"]) <= 4


@pytest.mark.parametrize("suffix", ['{"type":"TOOL_CALL"', "bad\n"])
async def test_bad_last_frame_does_not_undo_dispatched_read(probe, suffix):
    async def model(chat, usage):
        yield call("weather") + "\n" + suffix

    result = await probe.run(model)
    assert result["result"] == "BLOCKED" and result["answer"] is None
    assert [e["detail"] for e in result["events"] if e["kind"] == "tool.started"] == [
        "weather"
    ]


async def test_fixture_uses_the_same_wire_and_event_loop(probe):
    record = await probe.run()
    assert record["provider"] == "fixture"
    assert probe.audit(json.loads(json.dumps(record))) == 2


@pytest.mark.parametrize("bad", ["finish", "unexpected", "wake", "incomplete"])
async def test_verify_checks_terminal_and_scheduler_events(probe, bad):
    record = await probe.run()
    events = record["events"]
    if bad == "finish":
        events[-1]["detail"] = "REJECTED"
    if bad == "unexpected":
        next(e for e in events if e["kind"] == "finish.proposed")["kind"] = (
            "tool.failed"
        )
    if bad == "wake":
        next(e for e in events if e["kind"] == "park.start")["detail"] = ""
    if bad == "incomplete":
        next(e for e in events if e["kind"] == "park.end")["kind"] = "idle.end"
    with pytest.raises(ValueError):
        probe.audit(record)


async def test_timeline_shows_actual_handoffs_against_the_wire(probe):
    record = await probe.run()
    timeline = list(probe.timeline(record))
    assert timeline == sorted(timeline, key=lambda row: row[0])
    starts = [
        (at, detail) for at, kind, _, detail in timeline if kind == "tool.started"
    ]
    assert len(starts) == 3 and [name for _, name in starts] == list(probe.FACTS)
    markers = [when for when, kind, *_ in timeline if kind == "last.delta"]
    assert len(markers) == 2 and starts[1][0] < markers[0] <= starts[2][0]
