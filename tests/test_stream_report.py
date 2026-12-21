"""Counterexamples to common mistakes in dispatch timing comparisons."""

from pathlib import Path

import pytest


@pytest.fixture
def report(monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1] / "eval"))
    import stream_report

    return stream_report


def test_overlap_counts_concurrent_calls_once_and_excludes_sse_shutdown(report):
    assert report.overlap_ns([(2, 9), (5, 12), (14, 15)], [(3, 7), (10, 14)]) == 6
    assert report.overlap_ns([], [(1, 2)]) == 0
    assert report.overlap_ns([(4, 6)], [(1, 4), (6, 8)]) == 0
    assert report.overlap_ns([(6, 9), (3, 4), (2, 8)], [(3, 8)]) == 5


def test_randomization_keeps_assignments_within_strata(report):
    # Each stratum has two allocations. Two of eight meet the two-sided cutoff.
    groups = [[(9, True), (-9, False)]] * 3
    p = report.randomization_p(groups, draws=10_000)
    assert 0.23 < p < 0.27
    assert p == report.randomization_p(groups, draws=10_000)
    # If the entire observed effect is due to position, all balanced relabelings tie.
    assert report.randomization_p([[(19, True), (19, False)]], draws=100) == 1


def test_equal_first_start_and_last_block_does_not_count_as_early(report):
    row = {
        "trace": {
            "events": [
                {"kind": "tool.started", "at_ns": 10, "source": "m1.t1"},
                {"kind": "tool.started", "at_ns": 30, "source": "m2.t1"},
                {"kind": "run.completed", "detail": "VERIFIED", "at_ns": 60},
            ]
        },
        "turns": [{"usage": {}}, {"usage": {}}],
        "wire": [
            {"start": 0, "first": 1, "last": 10, "end": 14},
            {"start": 17, "first": 20, "last": 40, "end": 44},
        ],
        "calls": [{"start": 11, "stop": 12}, {"start": 31, "stop": 43}],
    }
    facts = report.metrics(row, {"acc_final": 1, "subtasks_passed": 2})
    assert facts["first_ns"] == 10 and facts["early"] == 1
    assert facts["overlap_ns"] == 9 and facts["cost_ns"] == 60
    assert facts["strict"]
    failed = report.metrics(row, {"acc_final": 0, "subtasks_passed": 1})
    assert not failed["strict"] and failed["cost_ns"] == 60_000_000_000
    row["trace"]["events"].insert(1, {"kind": "tool.denied", "at_ns": 11})
    denied = report.metrics(row, {"acc_final": 1, "subtasks_passed": 2})
    totals = report.aggregate([facts, failed, denied])
    assert totals["terminal_counts"] == {"VERIFIED": 3}
    assert totals["verified_without_upstream"] == totals["upstream_without_strict"] == 1
    assert totals["strict"] == 1 and totals["upstream"] == 2


def test_matching_rejects_different_initial_inputs_and_keeps_later_differences(report):
    def trial(arm):
        return {
            "names": {
                "case": "a",
                "profile": "native",
                "arm": arm,
                "delay_ms": {"x": 0, "y": 0},
            },
            "turns": [
                {"input": "initial", "output": "same", "eos": True, "usage": {}},
                {"input": arm, "output": "last", "eos": True, "usage": {}},
            ],
            "wire": [{"start": 0, "end": 20}, {"start": 25, "end": 50}],
            "trace": {
                "events": [
                    {"kind": "run.blocked", "detail": "INFERENCE_LIMIT", "at_ns": 55}
                ]
            },
            "calls": [],
        }

    rows = [trial("stream"), trial("buffered")]
    grades = [
        {"id": "a", "index": i, "acc_final": 0, "subtasks_passed": 0} for i in (0, 1)
    ]
    strata = {"a": (2, False)}
    (pair,) = report.paired(rows, grades, strata)
    assert pair["first_arm"] == "stream" and not pair["same_turns"]
    assert pair["cost_saved_ns"] == 0
    assert pair["stream"]["first_ns"] is None
    with pytest.raises(ValueError, match="mismatched grade"):
        report.paired(rows, grades[::-1], strata)
    rows[0]["turns"][0]["input"] = "different"
    with pytest.raises(ValueError, match="unmatched pair"):
        report.paired(rows, grades, strata)


def test_primary_and_descriptive_paired_metrics_are_separate(report):
    def comparison(name, order, b_sec, s_sec, ok):
        return {
            "case": name,
            "profile": "skew",
            "width": 2,
            "mixed": False,
            "first_arm": order,
            "same_turns": True,
            "buffered": {
                "strict": ok[0],
                "elapsed_ns": b_sec * report.NS,
                "request_ns": 1 * report.NS,
                "cost_ns": (b_sec if ok[0] else 60) * report.NS,
            },
            "stream": {
                "strict": ok[1],
                "elapsed_ns": s_sec * report.NS,
                "request_ns": 1 * report.NS,
                "cost_ns": (s_sec if ok[1] else 60) * report.NS,
            },
        }

    pairs = [
        comparison("a", "buffered", 8, 4, (1, 1)),
        comparison("b", "stream", 8, 1, (1, 0)),
        comparison("c", "buffered", 3, 7, (0, 1)),
        comparison("d", "stream", 2, 1, (0, 0)),
    ]
    outcome = report.compare(pairs, draws=100)
    assert outcome["saved_s"] == (4 - 52 + 53 + 0) / 4
    assert outcome["cost_contribution_s"] == {
        "both": 1,
        "stream_only": 53 / 4,
        "buffered_only": -52 / 4,
        "neither": 0,
    }
    assert outcome["wins"] == outcome["losses"] == 1
    assert outcome["both"]["pairs"] == 1 and outcome["both"]["median_saved_s"] == 4
    assert outcome["both"]["fraction_saved"] == 0.5
    assert outcome["neither"] == 1
    assert not outcome["stable"]
    with pytest.raises(ValueError):
        report.compare([pairs[0], pairs[0]], draws=100)


def test_offline_comparison_hides_arguments_and_preserves_release_windows(report):
    import json

    from stream_view import render

    case_id = "A</script>#B"
    rows = [
        {
            "case": case_id,
            "index": i,
            "names": {"arm": arm, "delay_ms": {"A": 1200, "B": 100}},
            "wire": [
                {"start": 0, "first": 1000, "last": 1_000_000_000, "end": 1_100_000_000}
            ],
            "turns": [{"output": "private model text"}],
            "calls": [
                {
                    "task": "A",
                    "text": "call(x='private input')",
                    "start": a,
                    "stop": a + 1_200_000_000,
                    "value": "private result",
                }
            ],
        }
        for i, (arm, a) in enumerate(
            (("stream", 900_000_000), ("buffered", 1_200_000_000))
        )
    ]
    arm = {
        "elapsed_ns": 2_500_000_000,
        "strict": 1,
        "cost_ns": 2_500_000_000,
        "overlap_ns": 0,
        "upstream": 1,
        "subtasks": 2,
        "terminal": "VERIFIED",
    }
    pair = {
        "profile": "skew",
        "case": case_id,
        "same_turns": True,
        "stream": {**arm, "overlap_ns": 100_000_000},
        "buffered": arm,
    }
    page = render(rows, [pair])
    assert "private" not in page and case_id not in page
    assert "script src" not in page and "https:" not in page
    data = json.loads(
        page.split('id="records" type="application/json">')[1].split("</script>")[0]
    )
    assert data[0]["case"] == case_id
    assert data[0]["stream"]["calls"] == [["A", "call", 900, 2100]]
    assert data[0]["buffered"]["wire"] == [[0, 0.001, 1000, 1100]]
    assert data[0]["stream"]["overlap"] == 100
    assert data[0]["stream"]["miss"] == ""
    summary = {"skew": {"p_two_sided": 0.15, "stable": False}}
    formal = render(rows, [pair], summary=summary)
    assert '"p_two_sided":0.15,"stable":false' in formal
    assert "private" not in formal


def test_nontemporal_changes_in_model_work_are_separated_from_time_outside_requests(
    report,
):
    both = [
        {
            "buffered": {"elapsed_ns": 9 * report.NS, "request_ns": 6 * report.NS},
            "stream": {
                "elapsed_ns": 7 * report.NS,
                "request_ns": 6 * report.NS + report.NS // 2,
            },
        }
    ]
    group = report.decompose(both)
    assert group["mean_saved_s"] == 2
    assert group["request_saved_s"] == -0.5
    assert group["outside_saved_s"] == 2.5


def test_seed_sensitivity_probe_uses_only_reference_prefixes(report):
    from types import SimpleNamespace

    from stream_audit import seed_exposure

    p = SimpleNamespace(name="pair", domains={"x": "a", "y": "b"})
    task = {
        "id": "pair",
        "raw_data": [
            {"id": "x", "ground_truth": ["one(n=2)", "two(x=3)"]},
            {"id": "y", "ground_truth": ["one(n=3)", "three()"]},
        ],
    }

    def varied(domain, invocation, seed):
        assert invocation.startswith("one(")
        return "42" if domain == "a" else str(seed)

    assert seed_exposure([p], [task], varied) == {
        "pair": [{"task": "y", "step": 1, "function": "one"}]
    }
    assert seed_exposure([p], [task], lambda *_: "fixed") == {}


def test_misses_are_described_by_structure_without_interpreting_task_text(report):
    from stream_audit import upstream_miss

    task = {
        "raw_data": [
            {"id": "x", "ground_truth": ["one(n=2)", "two(x=3)"]},
            {"id": "y", "ground_truth": ["one(n=3)"]},
        ]
    }
    wrong = {"acc_task": 0, "acc_final": 0}
    assert upstream_miss(task, [], wrong) == "no_calls"
    calls = [("x", "two(x=3)"), ("x", "one(n=2)"), ("y", "one(n=3)")]
    assert upstream_miss(task, calls, wrong) == "function_sequence"
    calls.append(("y", "two(x=3)"))
    assert upstream_miss(task, calls, wrong) == "function_sequence"
    calls.append(("x", "two(x=4)"))
    assert upstream_miss(task, calls, wrong) == "arguments"
    calls.append(("x", "two(x=3)"))
    assert upstream_miss(task, calls, {**wrong, "acc_task": 1}) == "configuration"
    assert upstream_miss(task, calls, {"acc_task": 1, "acc_final": 1}) == ""
