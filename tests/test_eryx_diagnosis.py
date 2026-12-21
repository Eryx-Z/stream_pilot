import gzip
import json
from pathlib import Path

import pytest


@pytest.fixture
def diagnosis(monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1] / "eval"))
    import eryx_diagnosis

    return eryx_diagnosis


def test_pending_is_measured_at_request_start_not_first_chunk(diagnosis):
    def event(kind, source, at):
        return {"kind": kind, "source": source, "at_ns": at}

    events = [
        event("inference.started", "m1", 0),
        event("tool.proposed", "m1.t1", 6),
        event("tool.proposed", "m1.t2", 7),
        event("inference.started", "m2", 10),
        event("tool.completed", "m1.t1", 12),
        event("tool.completed", "m1.t2", 16),
        event("tool.proposed", "m2.t1", 20),
        event("tool.started", "m2.t1", 21),
        event("inference.started", "m3", 22),
        event("tool.completed", "m2.t1", 26),
        event("tool.proposed", "m3.t1", 30),
        event("inference.started", "m4", 32),
        event("tool.denied", "m3.t1", 33),
    ]
    wire = [{"first": 4}, {"first": 18}, {"first": 24}, {"first": 35}]
    rows = list(diagnosis.partial(events, wire))
    assert [r["remaining_ns"] for r in rows] == [6, 4, 1]
    assert [r["before_text"] for r in rows] == [True, False, True]
    assert [r["no_read"] for r in rows] == [False, True, True]
    assert [r["only_denied"] for r in rows] == [False, False, True]
    # A cancelled read does not supply a usable receipt even if it ends early.
    events[-1] = event("tool.discarded", "m3.t1", 33)
    assert list(diagnosis.partial(events, wire))[-1]["remaining_ns"] is None
    assert not list(diagnosis.partial(events, wire))[-1]["before_text"]
    wire[1] = {}
    assert not next(diagnosis.partial(events, wire))["before_text"]


def test_disjoint_cost_contributions_recover_paired_effect(diagnosis):
    def row(ok, cost, requests):
        return {
            "strict": str(ok),
            "cost_ns": str(cost * 10**9),
            "requests": str(requests),
        }

    pairs = [
        (row(1, 10, 2), row(1, 8, 3)),
        (row(1, 12, 2), row(0, 60, 3)),
        (row(0, 60, 4), row(1, 20, 3)),
        (row(0, 60, 3), row(0, 60, 7)),
    ]
    result = diagnosis.decompose(pairs)
    assert result["both"]["mean_contribution_s"] == 0.5
    assert result["only_B"]["mean_contribution_s"] == -12
    assert result["only_D"]["mean_contribution_s"] == 10
    assert result["neither"]["extra_requests"] == 4
    assert sum(g["cases"] for g in result.values()) == 4


def test_diagnosis_counts_only_out_of_set_ids_on_denials(diagnosis):
    text = "\n".join(
        json.dumps(
            {
                "type": "TOOL_CALL",
                "name": "lookup",
                "arguments": {"task_id": key, "params": {}},
            }
        )
        for key in ("opaque", "ok", "unreleased")
    )
    row = {
        "names": {"arm": "stream", "delay_ms": {"ok": 1200}},
        "turns": [{"output": text, "eos": True}],
        "wire": [{"first": 1, "lines": [2, 3], "last": 6, "end": 8}],
        "trace": {
            "events": [
                {"kind": "tool.denied", "source": "m1.t1"},
                {"kind": "tool.denied", "source": "m1.t2"},
            ]
        },
    }
    assert diagnosis.unmatched_ids(row) == 1
    row["names"]["delay_ms"]["opaque"] = 100
    assert diagnosis.unmatched_ids(row) == 0


def test_paused_diagnosis_keeps_failures_without_comparing_partial_cases(
    diagnosis, tmp_path
):
    def row(i, reason):
        return {
            "index": i,
            "case": "one",
            "names": {"profile": "native", "policy": "BD"[i]},
            "trace": {
                "events": [{"kind": "run.blocked", "detail": reason, "source": ""}]
            },
            "turns": [],
            "wire": [],
        }

    with gzip.open(tmp_path / "journal.jsonl.gz", "wt") as out:
        for i, reason in enumerate(["DEADLINE", "INFERENCE_FAILED"]):
            print(json.dumps(row(i, reason)), file=out)
    result = diagnosis.diagnose(tmp_path, paused=True)
    assert result["terminals"] == {"DEADLINE": 1, "INFERENCE_FAILED": 1}
    assert result["complete_cases"] == 0
    assert "D_vs_B" not in result["native"]
    assert result["native"]["D_partial"]["turns"] == 0
