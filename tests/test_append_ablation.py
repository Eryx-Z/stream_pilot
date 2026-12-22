"""Check the two experimental prompt representations without network access."""

import json
from pathlib import Path

import pytest


@pytest.fixture
def study(monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1] / "eval"))
    import append_ablation

    return append_ablation


def messages(state):
    return [
        {"role": "system", "content": "fixed"},
        {"role": "user", "content": json.dumps(state, sort_keys=True)},
    ]


def test_replay_only_the_differences(study):
    a, b = (study.Context(arm) for arm in study.ARMS)
    first = {"goal": "A+B", "pending": [], "receipts": [], "amendments": []}
    pending = [{"call_id": "b"}]
    receipt = {"call_id": "a", "value": "42\nline 2"}
    second = dict(first, pending=pending, receipts=[receipt])
    third = dict(
        first,
        amendments=["Drop B and add C"],
        retained=[{"origin_revision": 1, "receipt": receipt}],
        progress={"revision": 2, "tasks": {"B": "cancelled", "C": "not_started"}},
    )
    fourth = dict(
        third, progress={"revision": 2, "tasks": {"B": "cancelled", "C": "in_progress"}}
    )
    previous = ""
    for i, state in enumerate([first, second, third, fourth]):
        original = messages(state)
        snapshot, append = a.render(original), b.render(original)
        assert original == messages(state)
        assert snapshot[1] == original[1]
        assert snapshot[0] == append[0]
        if not i:
            assert snapshot == append
        text = append[1]["content"]
        assert text.startswith(previous + ("\n" if i else ""))
        assert len(text.split("\n")) == i + 1
        assert study.reconstruct(text) == state
        previous = text
    updates = [json.loads(line) for line in previous.split("\n")]
    assert updates[2]["remove"] == {"pending": ["b"], "receipts": ["a"]}
    assert updates[3] == {"progress": {"revision": 2, "tasks": {"C": "in_progress"}}}


def test_append_fails_closed_on_changed_receipt_or_goal(study):
    original = {"goal": "test", "receipts": [{"call_id": "a", "value": 1}]}
    renderer = study.Context("append")
    renderer.render(messages(original))
    for changed in (
        dict(original, goal="another"),
        dict(original, receipts=[{"call_id": "a", "value": 2}]),
    ):
        with pytest.raises(ValueError):
            renderer.render(messages(changed))


def test_paired_resampling_unit_is_the_task(study):
    from append_ablation_report import paired_interval

    stats = paired_interval([1 / 3] * 17)
    assert stats["n_tasks"] == 17
    assert stats["paired_bootstrap_95"] == pytest.approx([1 / 3, 1 / 3])
