"""Verification of the published Pi crossover uses logs only, with no candidate execution."""

import json
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[3]
FOLDER = ROOT / "reports/pi-native-20261228/coding"


@pytest.fixture
def study(monkeypatch):
    monkeypatch.syspath_prepend(str(ROOT / "eval"))
    from pi_coding import report

    manifest = json.loads((FOLDER / "manifest.json").read_bytes())
    rows = [
        json.loads(line) for line in (FOLDER / "trials.jsonl").read_bytes().splitlines()
    ]
    return report, manifest, rows, report.load_cases()


def test_published_pi_crossover(study):
    report, manifest, rows, cases = study
    summary = json.loads((FOLDER / "summary.json").read_bytes())
    assert len(cases) == summary["tasks"] == 12
    assert summary["pairs"] == 24
    assert report.report(FOLDER) == summary
    assert summary["both"] + summary["C_only"] == summary["C"]["passed"]
    assert summary["both"] + summary["B_only"] == summary["B"]["passed"]
    for arm in "BC":
        assert (
            sum(r[arm]["passed"] for r in summary["rounds"]) == summary[arm]["passed"]
        )
        counts = summary[arm]
        assert (
            sum(
                counts[k]
                for k in ("normal_stop", "turn_limit", "output_limit", "timeout")
            )
            == 24
        )
    assert len(rows) == 2 * len(manifest["plan"])


def test_paired_arms_must_share_inputs_and_swap_order(study):
    report, manifest, rows, cases = study
    with pytest.raises(ValueError, match="incomplete batch"):
        list(report.pairs(manifest, rows[:-1], cases))
    with pytest.raises(ValueError, match="assignment"):
        list(report.pairs(manifest, rows[1::-1] + rows[2:], cases))
    with pytest.raises(ValueError, match="different source"):
        list(
            report.pairs(
                manifest, [rows[0], rows[1] | {"baseHash": "altered"}, *rows[2:]], cases
            )
        )
    rows[1]["requests"][0]["hash"] = "0" * 64
    with pytest.raises(ValueError, match="unmatched first request"):
        list(report.pairs(manifest, rows, cases))


def test_pi_normal_termination_and_actual_execution_are_separate(study):
    report, _, rows, cases = study
    row = next(
        r
        for r in rows
        if r["arm"] == "B" and r["grade"]["passed"] and r["status"] == "stop"
    )
    case = cases[row["id"]]
    result = report.measure(row | {"status": "timeout"}, case)
    assert result["tests_passed"] and not result["passed"]
    with pytest.raises(ValueError, match="receipt"):
        report.measure(row | {"receipts": []}, case)
    row["tools"][0]["start"] = row["calls"][0]["at"]
    with pytest.raises(ValueError, match="unexpected early"):
        report.measure(row, case)
