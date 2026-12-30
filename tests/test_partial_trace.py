"""Replay checks for serial inference over overlapping reads."""

import asyncio
import json
from dataclasses import asdict

import pytest

from streampilot.agent import (
    AgentRuntime,
    Event,
    Finish,
    ReadTool,
    Text,
    ToolCall,
    dump_trace,
    replay_trace,
)
from streampilot.replay_view import render_agent


async def test_partial_trace_exposes_only_ids_and_projects_overlapping_intervals():
    release = asyncio.Event()

    async def read(call):
        if call.name == "private slow":
            await release.wait()
        if call.name == "private follow":
            release.set()
        return "private result"

    async def model(turn):
        if turn.inference_id == "m1":
            yield ToolCall("private fast")
            yield ToolCall("private slow", {"private": 1})
        elif turn.inference_id == "m2":
            yield ToolCall("private slow", {"private": 1})
            yield ToolCall("private follow")
        else:
            yield Text("private answer")
            yield Finish()

    tool = ReadTool(
        read,
        lambda *_: True,
        deduplicate=lambda *_: ("private task", "private version"),
    )
    runtime = AgentRuntime(
        model,
        {f"private {k}": tool for k in ("fast", "slow", "follow")},
        verify=lambda *_: True,
        partial_reads=True,
    )
    result = await runtime.run("private message", timeout=2)
    assert result.reason == "VERIFIED"
    raw = dump_trace(result)
    assert "private" not in raw
    assert json.loads(raw)["format"] == "streampilot.events.v2"
    saved = replay_trace(raw)
    marker = next(e for e in saved if e.kind == "reads.pending")
    assert (marker.source, marker.detail) == ("m2", "m1.t2")
    assert [(e.source, e.detail) for e in saved if e.kind == "tool.coalesced"] == [
        ("m2.t1", "m1.t2")
    ]
    html = render_agent({"agent": {"partial": raw}})
    payload = html.split('id="records" type="application/json">')[1].split("</script>")[
        0
    ]
    run = json.loads(payload)[0]["runs"][0]
    assert run["events"] == json.loads(raw)["events"]
    assert any(
        s["lane"] == "tool"
        and saved[s["start"] - 1].source == "m1.t2"
        and s["start"] < marker.seq < s["end"]
        for s in run["spans"]
    )


# The queued t2 and the running t3 are both visible, in proposal order.
_FIRST = [
    ("user.message", "user", ""),
    ("inference.started", "m1", "1"),
    ("tool.proposed", "m1.t1", ""),
    ("tool.proposed", "m1.t2", ""),
    ("tool.proposed", "m1.t3", ""),
    ("tool.started", "m1.t3", ""),
    ("tool.started", "m1.t1", ""),
    ("tool.completed", "m1.t1", ""),
    ("inference.completed", "m1", ""),
]
_PARTIAL = [
    ("reads.pending", "m2", "m1.t2,m1.t3"),
    ("inference.started", "m2", "8"),
]
_DRAIN = [
    ("tool.started", "m1.t2", ""),
    ("tool.completed", "m1.t2", ""),
    ("tool.completed", "m1.t3", ""),
]
_BLOCK = ("run.blocked", "", "NO_PROGRESS")


def _trace(frames, version=2):
    rows = [
        asdict(Event(i, i - 1, kind, 1, source, detail))
        for i, (kind, source, detail) in enumerate(frames, 1)
    ]
    return json.dumps({"format": f"streampilot.events.v{version}", "events": rows})


def test_version_and_marker_must_agree():
    full = _FIRST + _DRAIN + [_BLOCK]
    partial = _FIRST + _PARTIAL + [("inference.completed", "m2", ""), *_DRAIN, _BLOCK]
    replay_trace(_trace(full, 1))
    replay_trace(_trace(partial))
    for frames, version in ((full, 2), (partial, 1)):
        with pytest.raises(ValueError, match="unsupported event format"):
            replay_trace(_trace(frames, version))
    with pytest.raises(ValueError, match="invalid event order"):
        replay_trace(_trace([*_FIRST, _PARTIAL[0]]))


def test_window_timer_requires_an_idle_interval_with_new_input_and_open_reads():
    timer = [("idle.start", "", "m1.t3,coalesce"), ("idle.end", "", "coalesce")]
    end = _PARTIAL + [("inference.completed", "m2", ""), *_DRAIN, _BLOCK]
    valid = [*_FIRST, *timer, *end]
    replay_trace(_trace(valid, 3))
    with pytest.raises(ValueError, match="unsupported event format"):
        replay_trace(_trace(valid, 2))
    with pytest.raises(ValueError, match="unpaired wakeup"):
        replay_trace(_trace([*_FIRST, ("idle.start", "", "m1.t3"), timer[1], *end]))
    for bad in (
        [
            *_FIRST[:-1],
            ("park.start", "", "m1,m1.t3,coalesce"),
            _FIRST[-1],
            *timer,
            *end,
        ],
        [*_FIRST, *end[:3], *timer, *_DRAIN, _BLOCK],
        [*_FIRST, *_DRAIN, ("idle.start", "", "coalesce"), timer[1], _BLOCK],
    ):
        with pytest.raises(ValueError, match="invalid collection window"):
            replay_trace(_trace(bad, 3))


@pytest.mark.parametrize(
    "change",
    [
        "omitted",
        "extra",
        "reversed",
        "duplicate",
        "foreign",
        "interrupted",
        "parallel",
        "wrong_input",
    ],
)
def test_partial_marker_requires_the_exact_snapshot_and_a_new_input(change):
    frames = _FIRST + _PARTIAL + [("inference.completed", "m2", ""), *_DRAIN, _BLOCK]
    if change == "parallel":
        del frames[8]
    elif change == "interrupted":
        frames.insert(10, frames.pop(12))
    elif change == "wrong_input":
        frames[10] = ("inference.started", "m2", "10")
    elif change == "foreign":
        frames[9] = ("reads.pending", "m1", "m1.t2,m1.t3")
    else:
        detail = {
            "omitted": "m1.t2",
            "extra": "m1.t1,m1.t2,m1.t3",
            "reversed": "m1.t3,m1.t2",
            "duplicate": "m1.t2,m1.t2,m1.t3",
        }[change]
        frames[9] = ("reads.pending", "m2", detail)
    with pytest.raises(ValueError, match="invalid (pending reads|inference snapshot)"):
        replay_trace(_trace(frames))


def test_coalescing_requires_a_proposal_and_does_not_create_new_input():
    prefix = _FIRST + _PARTIAL + [("tool.proposed", "m2.t1", "")]
    end = [("inference.completed", "m2", ""), *_DRAIN, _BLOCK]
    merge = ("tool.coalesced", "m2.t1", "m1.t3")
    replay_trace(_trace([*prefix, merge, *end]))
    for forged in [
        [("tool.started", "m2.t1", ""), merge],
        [("tool.coalesced", "m2.t1", "m1.t1")],
        [("tool.coalesced", "m2.t1", "m1.t2")],
        [merge, ("tool.completed", "m2.t1", "")],
    ]:
        with pytest.raises(ValueError):
            replay_trace(_trace([*prefix, *forged, *end]))
    again = [
        *prefix,
        merge,
        ("inference.completed", "m2", ""),
        ("reads.pending", "m3", "m1.t2,m1.t3"),
        ("inference.started", "m3", "13"),
        ("inference.completed", "m3", ""),
        *_DRAIN,
        _BLOCK,
    ]
    with pytest.raises(ValueError, match="invalid pending reads"):
        replay_trace(_trace(again))


@pytest.mark.parametrize("kind", ["question", "run.completed", "write.checking"])
def test_partial_decision_is_stale_even_if_only_a_coalesced_call_remains(kind):
    # m2.t1 was proposed while m1.t3 was running. Its worker resolves in m3,
    # after m1.t3 settled, without producing a new receipt.
    frames = [
        *_FIRST,
        *_PARTIAL,
        ("tool.proposed", "m2.t1", ""),
        ("inference.completed", "m2", ""),
        *_DRAIN,
        ("reads.pending", "m3", "m2.t1"),
        ("inference.started", "m3", "16"),
        ("park.start", "", "m3,m2.t1"),
        ("park.end", "", "tool.coalesced"),
        ("tool.coalesced", "m2.t1", "m1.t3"),
    ]
    if kind == "run.completed":
        frames.append(("finish.proposed", "m3", ""))
        invalid = [("run.completed", "", "VERIFIED")]
    elif kind == "write.checking":
        frames.append(("write.proposed", "m3.t1", ""))
        invalid = [(kind, "m3.t1", ""), ("write.resolved", "m3.t1", "APPLIED"), _BLOCK]
    else:
        invalid = [(kind, "m3", ""), _BLOCK]
    frames.append(("inference.completed", "m3", ""))
    replay_trace(_trace([*frames, ("finish.stale", "m3", ""), _BLOCK]))
    with pytest.raises(ValueError, match="fresh|exclusive"):
        replay_trace(_trace(frames + invalid))
