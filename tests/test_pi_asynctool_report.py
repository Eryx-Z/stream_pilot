"""Small synthetic Pi pairs. No network, simulator, SDK or real scores needed."""

import json
import subprocess
import sys
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parents[1] / "eval/pi_asynctool_report.py"


@pytest.fixture
def report(monkeypatch):
    monkeypatch.syspath_prepend(str(SCRIPT.parent))
    import pi_asynctool_report

    return pi_asynctool_report


def fixture(path, jobs):
    ids = ["one", "two", "three"]
    plan = {"task_ids": ids, "assignments": jobs}
    schema = {
        "rows": [
            {
                "index": i,
                "id": name,
                "calls": 3,
                "rejected": int(i == 1),
                "coerced": int(i == 0),
            }
            for i, name in enumerate(ids)
        ]
    }
    for name, data in [("plan", plan), ("schema", schema)]:
        (path / f"{name}.json").write_text(json.dumps(data))
    rows = []
    for i, first, d in jobs:
        for arm in ("baseline", "streampilot"):
            baseline = arm == "baseline"
            passed = int(i == 0 or (i == 1 and not baseline))
            calls = 2 + (d + i) * baseline
            rows.append(
                {
                    "index": i,
                    "id": ids[i],
                    "arm": arm,
                    "delay": d,
                    "historyHash": str(i) * 64,
                    "started": 1 if first == arm else 10,
                    "elapsed": 4 if baseline else 2,
                    "inference_seconds": 1,
                    "turns": calls + 1,
                    "calls": calls,
                    "returned": calls - d,
                    "repeats": calls - 2,
                    "rep_writes": calls - 2,
                    "blocked": 0,
                    "switches": 1,
                    "opportunities": calls - 1,
                    "input_tokens": 100,
                    "output_tokens": 10,
                    "acc_task": passed,
                    "acc_config": 1,
                    "acc_final": passed,
                    "subtask_count": 2,
                    "subtasks_passed": passed + 1,
                    "stop": "all_completed",
                    "finish": 1,
                    "false_finish": 1 - passed,
                    "invalid": 0,
                    "invalid_finish": 0,
                    "coerced": 0,
                }
            )
    return rows


def write(path, rows):
    (path / "outcomes.jsonl").write_text("".join(json.dumps(r) + "\n" for r in rows))


def test_delay_interaction_pairs_common_tasks_only(tmp_path, report):
    jobs = [
        (1, "streampilot", 1),
        (0, "baseline", 0),
        (0, "baseline", 1),
        (2, "baseline", 1),
    ]
    rows = fixture(tmp_path, jobs)
    # A passing state is possible without a valid finish.
    rows[1].update(stop="invalid_action", invalid=1, invalid_finish=1, finish=0)
    write(tmp_path, reversed(rows))
    results = report.summary(tmp_path)
    assert results["calls_interaction"] == {
        "n": 1,
        "mean_saved": 1,
        "lower": 1,
        "upper": 1,
    }
    d = results["1"]
    assert d["both_pass"]["n"] == 1
    assert d["both_finished"]["n"] == 2
    assert results["repeats_interaction"]["mean_saved"] == 1
    assert results["turns_interaction"]["mean_saved"] == 1
    assert results["switch_interaction_pp"] == {
        "n": 1,
        "mean_pp": 50,
        "lower": 50,
        "upper": 50,
    }
    assert d["reference_clean"]["n"] == 2
    table = d["all"]
    assert table["binary"]["acc_final"] == {
        "only_pilot": 1,
        "only_baseline": 0,
        "delta_pp": 100 / 3,
        "both": 1,
        "neither": 1,
        "p": 1,
    }
    assert table["paired"]["calls"] == {"mean_saved": 2, "lower": 1, "upper": 3}
    assert table["paired"]["elapsed"] == {"mean_saved": 2, "lower": 2, "upper": 2}
    assert (
        table["streampilot"]["finished_pass"]
        == table["streampilot"]["false_finish"]
        == 1
    )
    assert table["baseline"]["rep_writes"] == 6
    assert table["baseline"]["tokens"] == 330
    assert table["baseline"]["switch_rate"] == 1 / 3


def test_single_delayed_pair_cli(tmp_path):
    rows = fixture(tmp_path, [(1, "streampilot", 1)])
    for r in rows:
        r.update(
            duplicate_events=r["rep_writes"],
            event_calls=r["calls"],
            retry_events=0,
            blocked_events=0,
        )
    write(tmp_path, rows)
    out = json.loads(
        subprocess.check_output([sys.executable, "-B", "-S", SCRIPT, tmp_path])
    )
    assert list(out) == ["1"]
    assert out["1"]["all"]["paired"]["calls"]["lower"] == 2
    assert out["1"]["both_pass"] == out["1"]["reference_clean"] == {"n": 0}


@pytest.mark.parametrize(
    "change",
    [
        {"historyHash": "e" * 64},
        {"historyHash": "short"},
        {"started": 12},
        {"input_tokens": 0},
        {"output_tokens": 10000},
        {"turns": 2},
        {"returned": 0},
        {"stop": "turn_limit"},
        {"acc_final": 0},
        {"id": "other"},
        {"opportunities": 0},
        {"rep_writes": 2},
        {"invalid": 1},
    ],
)
def test_bad_row_rejected(tmp_path, report, change):
    rows = fixture(tmp_path, [(0, "baseline", 1)])
    rows[0].update(change)
    write(tmp_path, rows)
    with pytest.raises(ValueError):
        report.summary(tmp_path)


def test_missing_or_duplicate_pair_rejected(tmp_path, report):
    rows = fixture(tmp_path, [(0, "baseline", 1)])
    for broken in (rows[:1], rows[:1] * 2):
        write(tmp_path, broken)
        with pytest.raises(ValueError):
            report.summary(tmp_path)


def test_invalid_first_turn_and_guard_stall_are_counted(tmp_path, report):
    rows = fixture(tmp_path, [(2, "baseline", 1)])
    for r in rows:
        r.update(finish=0, false_finish=0, rep_writes=0, repeats=0)
    rows[0].update(
        stop="invalid_action",
        invalid=1,
        turns=1,
        calls=0,
        returned=0,
        switches=0,
        opportunities=0,
    )
    rows[1].update(stop="guard_stalled", turns=5, blocked=3)
    write(tmp_path, rows)
    delayed = report.summary(tmp_path)["1"]
    assert delayed["switch_change_pp"] == {"n": 0}
    table = delayed["all"]
    assert table["baseline"]["switch_rate"] is None
    assert table["baseline"]["invalid"] == 1
    assert table["streampilot"]["blocked"] == 3
    assert table["paired"]["calls"]["mean_saved"] == -2
