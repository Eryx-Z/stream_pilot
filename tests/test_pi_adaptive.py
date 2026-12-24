"""Rebuild the Pi prefill policy comparison from archived triples."""

import json
from itertools import batched, permutations
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / "reports" / "pi-adaptive"


@pytest.fixture
def report(monkeypatch, tmp_path):
    monkeypatch.syspath_prepend(str(ROOT / "eval"))
    import pi_adaptive_report
    from archived_sdk import restore

    # The published reference is an AST line number in the original test tree.
    restore(tmp_path)
    monkeypatch.chdir(tmp_path)
    return pi_adaptive_report


def test_balanced_real_tasks(report):
    jobs = list(report.schedule())
    assert len(jobs) == 90
    for scenario in report.SCENARIOS:
        subset = [j for j in jobs if j["scenario"] == scenario]
        orders = {tuple(j["arm"] for j in triple) for triple in batched(subset, 3)}
        assert orders == set(permutations("ABC"))
        assert len({report.expected(j) for j in subset}) == 6


def test_published_results(report, tmp_path):
    (tmp_path / "trials.jsonl").write_bytes((DATA / "trials.jsonl").read_bytes())
    report.report(tmp_path)
    assert json.loads((tmp_path / "summary.json").read_bytes()) == json.loads(
        (DATA / "summary.json").read_bytes()
    )


def test_reject_different_prompts_and_counter_drift(report, tmp_path):
    rows = [json.loads(s) for s in (DATA / "trials.jsonl").read_text().splitlines()]
    rows[0]["final"]["hash"] = "other"
    (tmp_path / "trials.jsonl").write_text("".join(json.dumps(r) + "\n" for r in rows))
    with pytest.raises(ValueError, match="formal request changed"):
        report.load(tmp_path)
    rows[0]["delta"]["requests"] += 1
    with pytest.raises(ValueError, match="service counters"):
        report.verify(rows[0], next(report.schedule()))
