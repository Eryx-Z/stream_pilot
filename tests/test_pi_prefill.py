"""Pi prefill trial balance and pairing, without a model server."""

from collections import Counter
from itertools import batched
from pathlib import Path

import pytest


@pytest.fixture
def report(monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1] / "eval"))
    import pi_prefill_report

    return pi_prefill_report


def test_balanced_schedule(report):
    jobs = list(report.schedule())
    assert jobs == list(report.schedule())
    assert len(jobs) == 480
    first = Counter()
    for a, b in batched(jobs, 2):
        assert {**a, "enabled": not a["enabled"]} == b
        first[a["tokens"], a["delay"], a["count"], a["enabled"]] += 1
    assert len(first) == 120
    assert set(first.values()) == {2}


def test_pairing_and_cancelled_preview(report):
    common = {
        "hash": "identical",
        "rep": 0,
        "tokens": 4096,
        "count": 2,
        "delay": 100,
        "finishes": [1, 100],
        "formal": {"text": "7", "cached": 0},
    }
    off = {**common, "enabled": False, "ms": 500, "delta": {report.KV: 4300}}
    on = {
        **common,
        "enabled": True,
        "ms": 450,
        "warm": {"stop": "aborted", "output": 0},
        "delta": {report.KV: 5200},
        "formal": {"text": "7", "cached": 2176},
    }
    stats = report.summarize(list(report.paired([on, off])))
    assert stats["completed"] == 0
    assert stats["started"] == stats["hits"] == stats["wins"] == 1
    assert stats["kv_on"] - stats["kv_off"] == 900
    assert stats["saved_ms"] == stats["tail_saved_ms"] == 50
    assert stats["saved_pct"] == 10
    with pytest.raises(ValueError, match="different formal inputs"):
        list(report.paired([off, {**on, "hash": "changed"}]))


def test_published_grid_rebuilds(report, tmp_path):
    root = Path(__file__).resolve().parents[1] / "reports" / "pi-prefill"
    for name in ("calibration.jsonl", "prefixes.json", "trials.jsonl"):
        (tmp_path / name).write_bytes((root / name).read_bytes())
    report.report(tmp_path)
    for name in ("cells.csv", "summary.json"):
        assert (tmp_path / name).read_bytes() == (root / name).read_bytes()
