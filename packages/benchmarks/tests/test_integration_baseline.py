"""T23 and T16. No external benchmark checkout or model required."""

from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[3]


@pytest.fixture
def baseline(monkeypatch):
    monkeypatch.syspath_prepend(str(ROOT / "eval"))
    import integration_baseline

    return integration_baseline


def test_t23_two_historical_splits_and_independent_pool(baseline):
    report = baseline.audit()
    assert report["subtasks"] == 349
    assert report["development_ids"] == 285
    assert report["exact_overlap"] == 33
    assert report["no_shared_id"] == 7
    delayed = report["delays"]["1"]
    assert [row["tasks"] for row in delayed.values()] == [
        712,
        84,
        628,
        112,
        600,
        492,
        108,
    ]
    assert delayed["after112_disjoint"] == {
        "tasks": 108,
        "passed": [49, 45],
        "gains": 4,
        "losses": 8,
        "calls": [1137, 798],
    }
    assert report["delays"]["0"]["after112_disjoint"]["passed"] == [50, 51]
    baseline.check_holdout(["a#b"], ["c#d"])
    with pytest.raises(ValueError, match="b"):
        baseline.check_holdout(["a#b"], ["c#b"])


def test_t16_replay_sanitized_v3_proposals():
    import csv
    import json

    from streampilot_benchmarks._json import digest
    from streampilot_benchmarks.asynctool.agent import DONE, GuardStalled
    from streampilot_benchmarks.asynctool.policy import StreamPilot, _invocation

    cases = json.loads((ROOT / "eval/fixtures/v3-delay1.json").read_bytes())
    assert [c["id"] for c in cases] == [
        "NAMO_0#NAMO_4",
        "SM_4#travel_16",
        "message_10#TAFC_38",
    ]
    with (ROOT / "reports/benchmarks/guard-v3/online/outcomes.csv").open(
        newline=""
    ) as f:
        frozen = {
            r["task"]: r
            for r in csv.DictReader(f)
            if r["delay"] == "1" and r["policy"] == "v3"
        }
    for case in cases:
        row = frozen[case["id"]]
        assert (case["passed"], case["stop"], case["calls"], len(case["turns"])) == (
            int(row["passed"]),
            row["stop"],
            int(row["calls"]),
            int(row["turns"]),
        )
        pilot = StreamPilot(None, version=3)
        messages = case["prompt"].copy()
        calls = []
        stop = None
        for turn in case["turns"]:
            assert stop is None
            assert digest(pilot.request(messages)) == turn["request_sha256"]
            reply = pilot.submit(json.dumps(turn["proposal"]))
            if reply is None:
                assert turn["dispatch"] == "skip"
                continue
            if isinstance(reply, GuardStalled):
                stop = "guard_stalled"
            elif json.loads(reply) == DONE:
                stop = "all_completed"
            if stop:
                assert turn["dispatch"] == stop
                continue
            assert turn["dispatch"] == "submit"
            calls.append(json.loads(reply))
            if len(calls) > 1:
                previous = calls[-2]
                assert turn["feedback"]["id"] == previous["id"]
                assert turn["feedback"]["function name"] == _invocation(previous)
            messages.extend(
                [
                    {"role": "assistant", "content": reply},
                    {"role": "user", "content": json.dumps(turn["feedback"])},
                ]
            )
        assert (len(calls), stop) == (case["calls"], case["stop"])


def test_t23_holdout_cannot_hide_overlap_in_an_iterator_or_padding(baseline):
    with pytest.raises(ValueError):
        baseline.check_holdout(iter(["a#b"]), iter(["b#c"]))
    with pytest.raises(ValueError):
        baseline.check_holdout(["a#b"], [" b#c"])


def test_t23_frozen_data_drift_is_rejected(baseline, tmp_path, monkeypatch):
    (tmp_path / "asynctool-tasks.csv").write_text("task\na#b\n")
    monkeypatch.setattr(baseline, "DATA", tmp_path)
    with pytest.raises(ValueError, match="changed historical input"):
        baseline.audit()
