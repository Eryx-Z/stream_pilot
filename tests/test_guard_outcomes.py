"""Offline outcome diagnostics with a small mutable simulator. No benchmark files."""

from pathlib import Path
from types import SimpleNamespace

import pytest


@pytest.fixture
def outcomes(monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1] / "eval"))
    import guard_outcomes

    return guard_outcomes


class Handler:
    def __init__(self, calls, state):
        self.class_instance = state["log"]

    def _execute_funcs(self, calls):
        self.class_instance.extend(c for c in calls if c != "read()")


def simulate(outcomes, calls, *, shared=False, valid=True):
    def check(name, state, reference, attempts):
        assert not state["log"]
        left = Handler(reference, state)
        right = Handler(attempts, state if shared else {"log": []})
        left._execute_funcs(reference)
        right._execute_funcs(attempts)
        return {"valid": left.class_instance == right.class_instance}

    checks = {"api": SimpleNamespace(executer_handler=Handler)}, check
    raw = {
        "id": "one",
        "involved_classes": ["api"],
        "initial_config": {"log": []},
        "ground_truth": ["write()"],
    }
    steps = outcomes.reference_steps({"id": "one", "ground_truth": calls})
    score = {
        "check_execute_result": {"valid": "write()" in calls},
        "check_class_instance": {"valid": valid},
    }
    result = outcomes.inspect_subtask(checks, raw, score, steps, calls)
    assert raw["initial_config"]["log"] == []
    return result


def test_continuation_is_measured_after_the_first_passing_prefix(outcomes):
    read = simulate(outcomes, ["read()", "write()", "read()"])
    assert read.extra == 1 and not read.damaged
    broken = simulate(outcomes, ["write()", "read()", "write()"], valid=False)
    assert broken.extra == 2 and broken.damaged and broken.isolated_damaged
    assert not simulate(outcomes, ["read()"], valid=False).extra
    assert not simulate(outcomes, ["other()", "write()", "read()"], valid=False).extra


def test_shared_state_disagreement_is_separate_from_the_recorded_verdict(outcomes):
    result = simulate(outcomes, ["write()", "write()"], shared=True)
    assert result.extra == 1 and not result.damaged
    assert result.isolated_extra == 1 and result.isolated_damaged
    assert result.disagreement
    with pytest.raises(ValueError, match="state drift"):
        simulate(outcomes, ["write()", "write()"], shared=True, valid=False)


def test_event_audit_separates_pending_calls_and_explicit_retries(outcomes):
    write = {"id": "one", "func_name": "comment", "params": {"text": "hi"}}
    other = {**write, "id": "two"}
    read = {"id": "two", "func_name": "read", "params": {}}
    calls = [write, write, other, other, read, other, write]
    replies = ["{}", "{}", '{"error": "no"}', '{"error": "no"}', "{}", "{}"]
    counts = outcomes.event_repeats(calls, replies, delay=1)
    assert counts == {1: "pending", 3: "pending", 5: "retry", 6: "returned"}
    replies[2] = "{}"
    assert outcomes.event_repeats(calls, replies, delay=1)[5] == "returned"


def test_schedule_audit_maps_vetoes_and_receipts_to_actual_submissions(outcomes):
    first = {"id": "one"}
    second = {"id": "two"}
    unavailable = {"closed": [], "finishing": ["one"]}
    done = {"closed": ["one"], "finishing": []}
    entries = [
        {"closed": [], "finishing": []},
        {**unavailable, "guard": {"decision": "skip"}},
        unavailable,
        {**done, "guard": {"decision": "stop"}},
    ]
    assert outcomes.schedule_counts(entries, [first, second]) == (1, 1, 1)
    with pytest.raises(ValueError, match="submitted"):
        outcomes.schedule_counts(entries, [first, first])
    with pytest.raises(ValueError, match="submitted"):
        outcomes.schedule_counts([entries[0], done], [first, first])
