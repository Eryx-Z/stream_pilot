"""Offline attribution checks with synthetic data only."""

from collections import Counter, defaultdict
from pathlib import Path

import pytest


@pytest.fixture
def diagnosis(monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1] / "eval"))
    import trace_attribution

    return trace_attribution


def test_veto_threshold_resets_and_scores_the_prefix(diagnosis):
    raw = {
        "id": "first",
        "involved_classes": ["Test"],
        "initial_config": {},
        "ground_truth": ["read()"],
    }
    proposal = {"guard": {"proposal": "repeated"}}
    log = [proposal, proposal, {}, proposal, proposal, proposal, {}]
    stats = defaultdict(Counter)
    diagnosis.cutoffs(
        lambda *_: {"valid": True},
        [(raw, {"passed": 1})],
        diagnosis.reference_steps(raw),
        log,
        stats,
    )
    assert stats[2]["lost"] == 1
    assert stats[3]["lost"] == 0 and stats[3]["already_passed"] == 1
    assert stats[3]["saved_decisions"] == 1


def test_ready_is_a_hint_and_an_empty_list_does_not_veto(diagnosis):
    raw = {
        "id": "target",
        "involved_classes": ["Test"],
        "initial_config": {},
        "ground_truth": ["read()"],
    }

    def mask(ready):
        return diagnosis.ready_filter(
            lambda *_: {"valid": True},
            [(raw, {})],
            diagnosis.reference_steps(raw),
            [{"ready": ready}],
        )

    assert mask([]) == {"dropped": 0, "ready_only": 1}
    assert mask(["other"]) == {"dropped": 1, "ready_only": 0}


def test_token_alignment_bounds_exclude_ambiguous_turns(diagnosis):
    from trace_swe import earliest

    # Both streams can consume a 4 before or after the first cap. The second
    # cap is unambiguous even if the first two producers trade places.
    seq = [4, 4, 1024, 4, 4, 1024]
    lo = earliest([4], [4], seq)
    hi = [3 - x for x in reversed(earliest([4], [4], seq[::-1]))]
    assert lo == [0, 3] and hi == [2, 3]
    with pytest.raises(ValueError):
        earliest([1024], [], seq)
    with pytest.raises(ValueError):
        earliest([3], [], seq)


def test_schema_compares_nested_types_without_coercion(diagnosis):
    array = {"type": "array", "items": {"type": "integer"}}
    assert diagnosis.compatible([1, 2.0], array)
    assert not diagnosis.compatible([True], array)
    assert not diagnosis.compatible([1.5], array)
    assert not diagnosis.compatible("12", array)
