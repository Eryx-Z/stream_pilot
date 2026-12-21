"""Hold provider line times fixed while changing only the scheduling policy."""

import json
from pathlib import Path

import pytest


@pytest.fixture
def overlap(monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1] / "eval"))
    import architecture_overlap

    return architecture_overlap


def recording(durations=(1500, 100), *, last_newline=True):
    ms = 10**6
    calls = []
    events = []
    frames = []
    for i, duration in enumerate(durations):
        frames.append(
            json.dumps({"type": "TOOL_CALL", "name": "lookup", "arguments": {"x": i}})
        )
        calls.append(
            {"start": 3000 * ms, "stop": (3000 + duration) * ms, "value": str(i)}
        )
        for kind in ("proposed", "started", "completed"):
            events.append({"kind": "tool." + kind, "source": f"m1.t{i + 1}"})
    return {
        "turns": [
            {"eos": True, "output": "\n".join(frames) + ("\n" if last_newline else "")}
        ],
        "wire": [
            {
                "start": 1000 * ms,
                "lines": [1500 * ms, 2200 * ms][: 1 + last_newline],
                "end": 3000 * ms,
            }
        ],
        "calls": calls,
        "trace": {"events": events},
    }


def test_first_tool_start_and_next_inference_are_different_quantities(overlap):
    early = overlap.replay(recording(), grace_ms=200)
    assert early["B"]["first_ms"] == 2000
    assert early["C"]["first_ms"] == 500
    assert early["B"]["next_ms"] == 3500
    assert early["C"]["next_ms"] == 2000
    assert early["D"]["next_ms"] == 2000
    assert early["C"]["receipts"] == ["m1.t2", "m1.t1"]


def test_unterminated_last_line_waits_for_clean_end(overlap):
    late = overlap.replay(recording((100, 1500), last_newline=False), grace_ms=200)
    assert late["B"]["next_ms"] == late["C"]["next_ms"] == 3500
    assert late["D"]["next_ms"] == 2200
    assert late["D"]["pending"] == ["m1.t2"]


def test_eligibility_ignores_final_score_but_requires_complete_first_reads(overlap):
    row = recording()
    row["trace"]["events"].append({"kind": "run.blocked", "source": ""})
    assert not overlap.exclusion(row)
    row["trace"]["events"][2]["kind"] = "tool.failed"
    assert overlap.exclusion(row) == "incomplete_read"
    row["turns"][0]["eos"] = False
    assert overlap.exclusion(row) == "incomplete_stream"
