import json
from pathlib import Path

import pytest


@pytest.fixture
def policy(monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1] / "eval"))
    import prefill_policy

    monkeypatch.setattr(prefill_policy, "BLOCK", 4)
    return prefill_policy


HISTORY = [[{"content": "rules"}, {"content": "old"}]]
READ = [{"call_id": "m1.t2", "value": 9}]


def test_arm_inputs_do_not_mutate_the_context(policy):
    def unused(*_):
        raise AssertionError("should not tokenize")

    prompt, reason = policy.select("A", HISTORY, READ, unused, budget_ms=900)
    assert prompt is None and reason == "baseline"
    for arm in ("B", "C"):
        prompt, _ = policy.select(arm, HISTORY, READ, unused, budget_ms=900)
        if arm == "B":
            assert "m1.t2" not in prompt[1]["content"]
        else:
            delta = json.loads(prompt[1]["content"].splitlines()[-1])
            assert delta["append"]["receipts"] == READ
    assert HISTORY[0][-1]["content"] == "old"


@pytest.mark.parametrize(
    "length,ms,reason",
    [
        (4, 900, "short"),
        (5, 449, "time"),
        (5, 450, "clipped"),
        (11, 799, "time"),
        (11, 800, "clipped"),
    ],
)
def test_selective_warm_on_stable_boundary(policy, length, ms, reason):
    def encode(prompt):
        return list(range(2 if prompt == HISTORY[0] else length))

    ids, decision = policy.select("D", HISTORY, READ, encode, budget_ms=ms)
    assert decision == reason
    assert ids == (
        list(range((length - 1) // 4 * 4 + 1)) if reason == "clipped" else None
    )


def test_tail_or_old_hit_cannot_trigger_a_request(policy):
    def unstable(prompt):
        if prompt == HISTORY[0]:
            return [1]
        return [1, 2, 3, 4, 5 if "{}" not in prompt[-1]["content"] else 7]

    assert policy.select("D", HISTORY, READ, unstable, budget_ms=900) == (None, "tail")
    assert policy.select(
        "D", HISTORY, READ, lambda _: list(range(6)), budget_ms=900
    ) == (None, "cached")
