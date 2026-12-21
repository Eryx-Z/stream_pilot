"""Paired cost uses every assigned subject, including failures and early stops."""

from pathlib import Path

import pytest


@pytest.fixture
def analysis(monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1] / "eval"))
    import architecture_report

    return architecture_report


def trials():
    rows, grades = [], []
    for case in ("both", "gain", "loss", "neither"):
        for profile in ("skew", "native"):
            for p in "ABDC":
                success = (
                    case == "both"
                    or (case == "gain" and p == "D")
                    or (case == "loss" and p != "D")
                )
                elapsed = (12 if p == "D" else 17) if success else 1
                end = {
                    "kind": "run.completed" if success else "run.blocked",
                    "detail": "VERIFIED" if success else "NO_PROGRESS",
                    "at_ns": elapsed * 10**9,
                }
                rows.append(
                    {
                        "index": len(rows),
                        "case": case,
                        "names": {
                            "case": case,
                            "profile": profile,
                            "policy": p,
                            "delay_ms": {"x": 1200, "y": 100}
                            if profile == "skew"
                            else {"x": 0, "y": 0},
                        },
                        "trace": {"events": [end]},
                        "calls": [],
                        "turns": [
                            {"input": case, "output": "test", "usage": {}, "eos": True}
                        ],
                        "wire": [{"start": 0, "end": 10**9}],
                    }
                )
                grades.append(
                    {
                        "id": case,
                        "index": len(grades),
                        "acc_final": int(success),
                        "subtasks_passed": 2 * int(success),
                        "pending_turns": int(p == "D"),
                        "pending_without_read": 0,
                        "repeated": 0,
                    }
                )
    return rows, grades


def test_primary_includes_both_successes_gains_losses_and_neither(analysis):
    rows, grades = trials()
    table = analysis.records(rows, grades)
    stats = analysis.summarize(table, draws=1000)
    assert stats == analysis.summarize(table, draws=1000)
    assert len(table) == 32
    assert stats["primary"] == stats["profiles"]["skew"]["comparisons"]["D_vs_B"]
    assert set(stats["profiles"]["skew"]["comparisons"]) == {
        "B_vs_A",
        "C_vs_B",
        "D_vs_C",
        "D_vs_B",
        "D_vs_A",
    }
    primary = stats["primary"]
    assert [primary[k] for k in ("both", "wins", "losses", "neither")] == [1] * 4
    # (17-12) + (60-12) + (17-60) + (60-60), divided by all four cases.
    assert primary["mean_saved_s"] == 2.5
    assert primary["both_mean_saved_s"] == 5
    assert primary["ci95_s"][0] < 0 < primary["ci95_s"][1]
    policies = stats["profiles"]["skew"]["policies"]
    assert policies["D"]["pending_turns"] == 4 and policies["B"]["pending_turns"] == 0
    assert policies["D"]["mean_cost_s"] == 36
    assert policies["D"]["strict"] == policies["B"]["strict"] == 2
    assert policies["D"]["cases"] == 4


@pytest.mark.parametrize(
    "mistake",
    ["short", "missing_profile", "duplicate", "case", "first", "delay", "grade"],
)
def test_incomplete_or_contaminated_comparisons_fail_closed(analysis, mistake):
    rows, grades = trials()
    if mistake == "short":
        rows.pop()
    elif mistake == "missing_profile":
        del rows[4:8]
        del grades[4:8]
    elif mistake == "duplicate":
        rows[1]["names"]["policy"] = "A"
    elif mistake == "case":
        rows[1]["case"] = "other"
    elif mistake == "first":
        rows[1]["turns"][0]["input"] = "different prompt"
    elif mistake == "delay":
        rows[1]["names"]["delay_ms"]["x"] = 0
    else:
        grades[1]["id"] = "other"
    with pytest.raises(ValueError):
        analysis.summarize(analysis.records(rows, grades), draws=10)


def test_score_groups_preserve_upstream_order_even_when_the_schedule_is_shuffled(
    analysis,
):
    rows, _ = trials()
    tasks = [{"id": name} for name in ("loss", "both", "neither", "gain")]
    calls = [[(r["case"], r["names"]["policy"])] for r in rows]
    extras = [{"repeated": i} for i in range(len(rows))]
    seen = []

    def oracle(items, group):
        assert [r["id"] for r in items] == [g[0][0] for g in group]
        seen.append(group[0][0][1])
        return {"tasks": [{"id": t["id"], "acc_final": 1} for t in items]}

    grades = analysis.grade(tasks, rows, calls, extras, scorer=oracle)
    assert sorted(seen) == list("AABBCCDD")
    assert [g["id"] for g in grades] == [r["case"] for r in rows]
    assert [g["repeated"] for g in grades] == list(range(len(rows)))
    with pytest.raises(ValueError):
        analysis.grade(tasks, rows[:-1], calls[:-1], extras[:-1], scorer=oracle)


def test_incomplete_runs_cannot_be_graded_and_reports_are_immutable(analysis, tmp_path):
    import json

    rows, grades = trials()
    path = tmp_path / "trials.jsonl"
    plan = {"jobs": [r["names"] for r in rows]}
    for row in rows:
        row["manifest"] = "stamp"
    text = "".join(json.dumps(r) + "\n" for r in rows)
    for partial in ("", text.rstrip(), text + text, text.replace("stamp", "wrong", 1)):
        path.write_text(partial)
        with pytest.raises(ValueError):
            analysis.read_trials(path, plan, "stamp")
    path.write_text(text)
    assert analysis.read_trials(path, plan, "stamp") == rows
    data = analysis.records(rows, grades)
    summary = analysis.summarize(data, draws=1000)
    analysis.seal_report(tmp_path, grades, data, summary, create=True)
    analysis.seal_report(tmp_path, grades, data, summary, create=False)
    with pytest.raises(FileExistsError):
        analysis.seal_report(tmp_path, grades, data, summary, create=True)
    csv = tmp_path / "sessions.csv"
    assert len(csv.read_text().splitlines()) == len(rows) + 1
    csv.write_text("partial")
    with pytest.raises(ValueError, match="sessions.csv"):
        analysis.seal_report(tmp_path, grades, data, summary, create=False)


def test_wire_control_never_changes_primary_count_or_rescues_failures(analysis):
    rows, grades = trials()
    table = analysis.records(rows, grades)
    stats = analysis.summarize(table, draws=100, missed={"both"})
    assert stats["primary"]["pairs"] == 4 and stats["primary"]["both"] == 1
    assert stats["reference_passed_only"]["pairs"] == 3
    assert stats["reference_passed_only"]["both"] == 0
    assert (
        stats["reference_passed_only"]["wins"]
        == stats["reference_passed_only"]["losses"]
        == 1
    )
    with pytest.raises(ValueError, match="control"):
        analysis.summarize(table, draws=100, missed={"unseen"})
