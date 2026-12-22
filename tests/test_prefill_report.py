"""Offline checks on prefill accounting, isolation and pairing."""

from collections import Counter
from pathlib import Path

import pytest


@pytest.fixture
def report(monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1] / "eval"))
    import prefill_report

    return prefill_report


def test_cancelled_preview_can_still_cost_tokens(report):
    stats = Counter(
        requests=2, prompt=8367, generated=21, hit=6528, computed=10142, prefill_count=2
    )
    turns = [{"usage": {"input_tokens": 8367, "output_tokens": 21}}]
    cancelled = [{"request": 1, "cancelled": True}]
    result = report.check_counts(stats.copy(), turns, cancelled)
    assert result["computed"] == 10142 and result["cancelled"] == 1
    with pytest.raises(ValueError, match="counts"):
        report.check_counts(stats.copy(), turns, [])
    stats["requests"] = 3
    with pytest.raises(ValueError, match="counts"):
        report.check_counts(stats, turns, cancelled)


def test_aggregate_must_cover_both_stages(report):
    turns = [{"usage": {"input_tokens": 8367, "output_tokens": 21}}]
    warm = [{"request": 1, "usage": {"prompt_tokens": 6529, "completion_tokens": 1}}]
    stats = Counter(
        requests=2, prompt=14896, generated=22, hit=6528, computed=8368, prefill_count=2
    )
    assert (
        report.check_counts(stats.copy(), turns, warm)["warm_completed_tokens"] == 6529
    )
    stats["computed"] -= 1
    with pytest.raises(ValueError, match="prefill"):
        report.check_counts(stats, turns, warm)


def test_audit_rejects_wrong_preview_and_early_formal(report, monkeypatch):
    prompt = [42, 43]
    monkeypatch.setattr(report, "proposal", lambda *_: (prompt, "clipped"))
    example = {"case": "x", "variant": "file", "line": 1, "final": [1, 2, 3]}
    header = {"token_ids": {"0": report.fingerprint(example["final"])}}
    batch = {"start": 1, "stop": 2000010, "job": {"gap": 1}}
    row = {
        "case": "x",
        "variant": "file",
        "attempt": {
            "decision": "clipped",
            "prompt": report.fingerprint(prompt),
            "usage": {"prompt_tokens": 2},
            "request": 2,
            "stop": 5,
        },
        "turn": {
            "start": 1000001,
            "first": 1000010,
            "stop": 2000000,
            "prompt": header["token_ids"]["0"],
            "usage": {"input_tokens": 3},
            "output": '{"type":"TEXT","text":"PASS,1"}\n{"type":"FINISH"}',
        },
    }

    def check():
        return report.check_sample(row, example, header, 0, batch, list)

    assert check()["matched"]
    row["turn"]["start"] -= 1
    with pytest.raises(ValueError, match="timing"):
        check()
    row["turn"]["start"] += 1
    row["attempt"]["prompt"] = report.fingerprint([42, 44])
    with pytest.raises(ValueError, match="prefill"):
        check()


def test_bootstrap_groups_repeated_symbols(report):
    rows = [
        {"case": case, "arm": arm, "latency": elapsed}
        for case, ad in [
            ("one", (4, 1)),
            ("two", (1, 2)),
            ("one", (4, 3)),
            ("two", (2, 3)),
        ]
        for arm, elapsed in zip("AD", ad, strict=True)
    ]
    result = report.paired(rows, "A", "D", "latency")
    assert result == {"n": 2, "faster": 1, "saved_ms": 0.5, "ci95_ms": [-1, 2]}
