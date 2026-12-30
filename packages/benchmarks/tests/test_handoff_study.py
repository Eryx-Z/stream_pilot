"""Check the frozen pair design and offline scoring without a model or AsyncTool."""

import json
from collections import Counter
from dataclasses import replace
from pathlib import Path

import pytest
from test_handoff_cases import record


@pytest.fixture
def report(monkeypatch):
    root = Path(__file__).resolve().parents[3]
    monkeypatch.chdir(root)
    monkeypatch.syspath_prepend(str(root / "eval"))
    import handoff_report

    return handoff_report


def test_transfer_excludes_every_shared_subtask(report):
    from handoff_study import disjoint

    e1, e2 = (
        json.loads(Path(f"reports/m6/{s}.json").read_bytes()) for s in ("e1", "e2")
    )
    names = disjoint(e1, e2)
    archived = json.loads((report.REPORT / "transfer/manifest.json").read_bytes())
    assert len(names) == len(set(names)) == 74
    assert archived["definitions"] == {n: e2["cases"][n] for n in names}
    pilot = {t for c in e1["cases"].values() for t in c["tasks"]}
    selected = [t for n in names for t in e2["cases"][n]["tasks"]]
    assert len(selected) == 186 and len(set(selected)) == 106
    assert pilot.isdisjoint(selected)
    assert all(
        pilot.intersection(c["tasks"]) for n, c in e2["cases"].items() if n not in names
    )
    strata = report.groups(archived["definitions"], {})
    assert len(strata["conflict"]) == 34
    assert strata["other"] == set(names) - strata["conflict"]


@pytest.mark.parametrize("suite", ["novel", "transfer"])
def test_arms_are_paired_and_reversed_each_round(report, suite):
    plan = json.loads((report.REPORT / suite / "manifest.json").read_bytes())
    names = set(plan["definitions"])
    expected = Counter((n, a) for n in names for a in ("base", "hint"))
    orders = []
    for jobs in plan["rotations"].values():
        assert Counter(tuple(key) for _, key, _ in jobs) == expected
        assert all(arm == "JSONL" for _, _, arm in jobs)
        waves = [{n: a for w, (n, a), _ in jobs if w == wave} for wave in (0, 1)]
        for wave in waves:
            assert wave.keys() == names
            assert list(wave.values()).count("base") == len(names) // 2
        assert all(waves[0][n] != waves[1][n] for n in names)
        orders.append(waves)
    assert orders[0] == orders[1][::-1]


async def test_regrade_includes_failures_and_rejects_missing_pairs(report):
    plan, cases, _, synthetic = report.prepare("novel")
    names = report.groups(plan["definitions"], synthetic)["transform"]
    jobs = [job for job in plan["rotations"]["2"] if job[1][0] in names]
    rows = []
    for wave, key, _ in jobs:
        case = replace(synthetic[key[0]], problem=cases[key])
        incorrect = key in {("HC1_6", "hint"), ("HC1_5", "base")}
        row = await record(case, copy_receipt=incorrect)
        rows.append({"wave": wave, **row})
    scores = await report.grade_novel(rows, jobs, cases, synthetic)
    paired = report.paired(scores, names)
    assert paired["both"] == 14
    assert paired["neither"] == 0
    assert paired["wins"] == ["HC1_5"]
    assert paired["losses"] == ["HC1_6"]
    failure = scores["hint"]["HC1_6"]
    assert failure["reason"] == "VERIFIED"
    assert failure["strict"] == 0 and failure["cost_s"] == 60
    del scores["hint"]["HC1_6"]
    with pytest.raises(ValueError, match="unmatched"):
        report.paired(scores, names)
    with pytest.raises(ValueError, match="assignment"):
        await report.grade_novel(rows[1:2], jobs[:1], cases, synthetic)
    with pytest.raises(ValueError, match="zip"):
        await report.grade_novel([], jobs[:1], cases, synthetic)
    rows[0]["turns"][0]["input"] = "edited"
    with pytest.raises(ValueError, match="input"):
        await report.grade_novel(rows[:1], jobs[:1], cases, synthetic)
