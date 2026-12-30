"""Verify timer behavior and compare the replay to the independent request audit."""

import csv
from pathlib import Path

from replay import Prefix, fire, stress, summarize, timers

HERE = Path(__file__).parent


def read(path):
    with path.open() as stream:
        return list(csv.DictReader(stream))


def test_timers_credit_age_and_cancel_individually():
    p = Prefix((145, 10), (100, 90, 300), 700)
    deadlines = timers(p, "recent", 1.5)
    assert deadlines == (5, 140)
    assert fire(deadlines, (5, 120)) is None
    assert fire(deadlines, (5, 141)) == 140
    assert fire(deadlines, (6, 141)) == 5
    assert fire(timers(p, "age", 100), (1, 200)) == 0
    assert fire(timers(p, "off", 0), (1, 200)) is None
    assert timers(Prefix((50,), (), 700), "recent", 1.5) == (0,)


def test_collection_already_elapsed_and_continuation_only():
    first = Prefix((25,), (100,), 600, floor_ms=20)
    later = Prefix((25,), (100,), 600, floor_ms=20, adaptive_eligible=True)
    assert timers(first, "fixed", 100) == (80,)
    assert timers(first, "existing_adaptive", 100) == (0,)
    assert timers(later, "existing_adaptive", 100) == (75,)
    assert timers(first, "recent", 1.5) == (125,)


def test_real_early_start_can_be_lost_even_when_woken():
    # Positive control. A 150 ms delay would put the new start exactly at drain.
    prefix = Prefix((50,), (100,), 600)
    outcome = {
        "status": "actual",
        "instance_id": "sample",
        "mode": "control",
        "outcome": "calls",
        "novel": 1,
        "early": 1,
        "earliest_call_ms": 850,
        "earliest_novel_ms": 850,
        "novel_overlap_ms": 900,
        "ttft_ms": 300,
        "wait_tail_ms": 0,
        "tokens": 100,
    }
    rows = [(prefix, (1000,), outcome)]
    assert summarize(rows, "age", 199)["missed_early_turns"] == 0
    slow = summarize(rows, "age", 200)
    assert slow["wake"] == slow["ttft_fit"] == slow["missed_early_turns"] == 1
    assert summarize(rows, "off", 0)["missed_early_turns"] == 1
    risk = stress(rows, "age", 200)
    assert risk["missed_if_lead_150ms"] == 1
    assert risk["kept_lead_200ms"] == 50


def test_published_replay_matches_independent_audit():
    def key(row):
        return tuple(row[k] for k in ("instance_id", "mode", "session", "turn"))

    audit = {key(r): r for r in read(HERE.parent / "partials.csv")}
    windows = read(HERE / "windows.csv")
    actual = [r for r in windows if r["status"] == "actual"]
    assert len(actual) == len(audit) == 91
    assert {key(r) for r in actual} == set(audit)
    assert sum(r["cross_batch"] == "True" for r in actual) == 10
    assert sum(r["status"] == "shadow" for r in windows) == 54
    assert all(not r["tokens"] for r in windows if r["status"] != "actual")
    for r in actual:
        orig = audit[key(r)]
        assert (r["outcome"] == "WAIT") == (orig["wait"] == "True")
        assert r["tokens"] == orig["tokens"]
        assert r["early"] == orig["starts_before_drain"]
        assert float(r["ttft_ms"]) == float(orig["ttft_ms"])
        assert abs(float(r["remaining_ms"]) - float(orig["remaining_ms"])) < 0.001
        assert (
            abs(float(r["wait_tail_ms"]) - float(orig["wait_after_drain_ms"] or 0))
            < 0.001
        )


def test_same_batch_gaps_reconcile():
    gaps = {
        (r["instance_id"], r["mode"], r["session"], r["turn"]): float(r["gap_ms"])
        for r in read(HERE.parent / "opportunities.csv")
    }
    for r in read(HERE / "windows.csv"):
        if r["cross_batch"] == "False":
            gap = gaps.pop((r["instance_id"], r["mode"], r["session"], r["issuer"]))
            assert abs(float(r["floor_ms"]) + float(r["remaining_ms"]) - gap) < 0.001
    assert not gaps


def test_accounting_and_first_decisions():
    actual = [r for r in read(HERE / "windows.csv") if r["status"] == "actual"]
    first = {}
    for r in actual:
        first.setdefault((r["instance_id"], r["mode"]), r)
    assert len(first) == 32
    assert all(r["outcome"] == "WAIT" for r in first.values())
    assert sum(r["recent_1.5_ms"] == "skip" for r in first.values()) == 31
    skipped = [r for r in actual if r["recent_1.5_ms"] == "skip"]
    waits = [r for r in skipped if r["outcome"] == "WAIT"]
    assert len(skipped) == 87 and len(waits) == 73
    assert sum(int(r["tokens"]) for r in waits) == 344289
    assert sum(int(r["tokens"]) for r in skipped) == 427163
    assert sum(int(r["novel"]) for r in skipped) == 11
    assert sum(int(r["early"]) for r in actual) == 0
    runs = [r for r in read(HERE.parent / "attempts.csv") if r["mode"] in ("B", "C")]
    missing = {r["instance_id"] for r in runs if int(r["missing_usage"])}
    assert len(missing) == 1
    assert (
        sum(int(r["total_tokens"]) for r in runs if r["instance_id"] not in missing)
        == 1616408
    )
    assert (
        sum(int(r["tokens"]) for r in waits if r["instance_id"] not in missing)
        == 281905
    )
