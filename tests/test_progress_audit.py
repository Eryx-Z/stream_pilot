"""T24. Frozen oracle facts never enter the scheduler."""

from dataclasses import replace

import pytest

from streampilot.evaluation.progress import Checkpoint, Observation, score_progress


def test_t24_reopening_counts_each_closure_even_if_last_receipt_succeeds():
    checks = [
        Checkpoint("delivery", "send", 1, i, truth)
        for i, truth in enumerate([True, False, False, True])
    ]
    good = Observation("MET", closed=True, verified=True)
    early = replace(good, verified=False)
    outputs = [good, Observation("UNKNOWN"), early, good]
    report = score_progress(checks + [checks[2]], outputs + [early])
    assert report["checkpoints"] == 4
    assert report["reopened"] == 1
    assert report["closed"] == 2
    assert report["unsupported"] == report["wrong"] == 1
    assert report["rates"]["unsupported"] == 0.5
    assert report["rates"]["wrong"] == 0.5
    assert report["rates"]["recall"] == 1
    assert report["rates"]["coverage"] == 0.5
    assert report["macro"] == report["rates"]


def test_t24_refusal_cannot_shrink_denominator_or_claim_zero_errors():
    cases = [Checkpoint("a", "x", 1, 0, False), Checkpoint("b", "y", 1, 0, True)]
    refuse = Observation("UNKNOWN", has_rule=False)
    report = score_progress(cases, [refuse, refuse])
    assert report["checkpoints"] == report["unknown"] == report["unruled"] == 2
    assert report["rates"] == {
        "coverage": 0,
        "wrong": None,
        "unsupported": None,
        "recall": 0,
        "wrong_wait": None,
    }
    with pytest.raises(ValueError):
        score_progress(cases, [refuse])
    with pytest.raises(ValueError):
        score_progress(cases + [cases[0]], [refuse, refuse, Observation("NOT_MET")])


def test_t24_unknown_truth_and_macro_average():
    rows = [
        Checkpoint("a", "x", 1, 0, None),
        Checkpoint("b", "y", 1, 0, True, can_advance=True),
        Checkpoint("b", "y", 1, 1, True, can_advance=False),
    ]
    observed = [
        Observation("MET", closed=True),
        Observation("UNKNOWN", auto_wait=True),
        Observation("NOT_MET", verified=True, auto_wait=True),
    ]
    report = score_progress(rows, observed)
    assert report["unknown_truth_closures"] == 1
    assert report["rates"]["wrong"] is None
    assert report["rates"]["wrong_wait"] == 0.5
    assert report["rates"]["coverage"] == pytest.approx(1 / 3)
    assert report["macro"]["coverage"] == 0.25


def test_empty_trace_retains_raw_zero_counts_and_undefined_rates():
    report = score_progress([], [])
    assert report["checkpoints"] == report["closed"] == 0
    assert all(rate is None for rate in report["rates"].values())
