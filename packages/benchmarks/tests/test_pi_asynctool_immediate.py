"""Regression diagnostics use submitted calls, not the interleaving across tasks."""

from pathlib import Path

import pytest


@pytest.fixture
def audit(monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[3] / "eval"))
    import pi_asynctool_immediate

    return pi_asynctool_immediate


def test_gap_preserves_multiplicity_arguments_and_order(audit):
    x = ("lookup", {"keys": ["a"]})
    y = ("lookup", {"keys": ["b"]})
    assert audit.gap([x, x], [x]) == ("missing", ["lookup"])
    assert audit.gap([x, y], [x, x]) == ("arguments", ["lookup"])
    assert audit.gap([x, y], [y, x]) == ("order", ["lookup"])
    assert audit.gap([x, y], [y, x, x, y]) is None


def test_interleaving_and_first_divergence(audit):
    actions = [
        ("read", {"task_id": k, "key": v}) for k, v in (("x", 1), ("x", 2), ("y", 3))
    ]
    interleaved = [actions[0], actions[2], actions[1]]
    assert audit.divergence(actions, interleaved) == (2, True)
    assert audit.divergence(interleaved, actions) == (2, False)
    assert audit.divergence(actions, actions) == (None, False)
    assert audit.divergence(actions, [actions[0], ("finish", {})]) == (2, False)
    task = {
        "id": "x#y",
        "raw_data": [
            {"id": "x", "ground_truth": ["read(key=1)", "read(key=2)"]},
            {"id": "y", "ground_truth": ["read(key=3)"]},
        ],
    }
    row = {
        "id": "x#y",
        "index": 0,
        "arm": "baseline",
        "blocked": 0,
        "delay": 0,
        "turns": 3,
        "calls": 3,
        "returned": 3,
        "historyHash": "h",
        "acc_task": 1,
    }
    turns = [
        {"name": name, "args": args, "historyHash": "h"} for name, args in interleaved
    ]
    assert audit.inspect(row, turns, task) == {}
    with pytest.raises(ValueError, match="coverage disagrees"):
        audit.inspect(row, turns[::-1], task)


def test_disjoint_categories_prefer_invalid_then_missing(audit):
    gaps = {"x": {"kind": "arguments"}, "y": {"kind": "missing"}}
    assert audit.failure({"invalid": 1}, gaps) == "invalid"
    assert audit.failure({"invalid": 0}, gaps) == "missing"
    assert audit.failure({"invalid": 0}, {}) == "state"


def test_priority_uses_previous_calls_only_and_preserves_task_order(audit):
    task = {"raw_data": [{"id": k} for k in ("z", "a", "m")]}
    actions = [("read", {"task_id": k}) for k in ("m", "z", "a")]
    assert [audit.preferred_before(task, actions, i) for i in range(1, 5)] == [
        "z",
        "z",
        "a",
        "m",
    ]
