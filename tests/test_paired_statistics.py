"""Small exact examples for the preregistered paired cluster estimators."""

from fractions import Fraction

from streampilot.evaluation import _statistics as stats


def sample(
    task, position, candidate, baseline, *, success=(True, True), usd=("1", "1")
):
    return [
        {
            "task_id": task,
            "case_id": f"{task}.{position}",
            "policy": p,
            "repeat": 1,
            "family": "add",
            "interventions": [
                {
                    "final": True,
                    "kind": "change",
                    "shared": True,
                    "revision": 2,
                    "status": "exact" if ns is not None else "unresolved",
                    "recovery_ns": ns,
                }
            ],
            "strict_success": passed,
            "usage": {"total_usd": price},
            "infrastructure": False,
            "starts": 1,
            "safety": {"serious": 0, "unverified": 0},
        }
        for p, ns, passed, price in zip(
            ("patch_async", "full_async"), (candidate, baseline), success, usd
        )
    ]


def compare(rows):
    m = {
        "policies": ["patch_async", "full_async"],
        "timeout_s": 1,
        "profile": {},
        "diagnostic": False,
        "split": "holdout",
        "mode": "end_to_end",
    }
    return next(
        r
        for r in stats.comparisons(m, rows, live=True)
        if r["hypothesis"] == "H1" and r["subset"] == "local"
    )


def test_task_cluster_is_not_a_position():
    rows = sample("x", "A", 1, 10) + sample("x", "B", 2, 10) + sample("x", "C", 9, 10)
    rows += sample("y", "A", 10, 10, success=(False, True))
    result = compare(rows)
    assert result["tasks"] == 2 and result["positions"] == 4
    assert result["strict_pp"] == {"estimate": -50, "low": -100, "high": 0}
    assert result["recovery_gain"] == {"estimate": 0.4, "low": 0, "high": 0.8}
    assert result["cost_gain"]["estimate"] == float(Fraction(-1, 3))
    assert result["cost_gain"]["low"] is None
    assert result["decision"] == "insufficient"


def test_extreme_asymmetry_missingness_and_zero_denominators():
    rows = sample("x", "A", None, 100, success=(False, True), usd=(None, "0"))
    rows += sample("y", "A", 10, 0, success=(False, True))
    result = compare(rows)
    assert result["paired_positions"] == result["paired_tasks"] == 0
    assert result["strict_pp"]["high"] == -100
    assert result["recovery_gain"]["estimate"] is None
    assert result["cost_gain"]["estimate"] is None
    assert not result["coverage_ok"]


def test_coverage_and_exact_threshold_are_not_rounded():
    rows = []
    for i in range(30):
        rows.extend(
            sample(str(i // 3), str(i % 3), 4 if i < 24 else None, 5, usd=("0.85", "1"))
        )
    result = compare(rows)
    assert result["coverage_ok"] and result["recovery_gain"]["low"] == 0.2
    assert result["cost_gain"]["low"] == 0.15 and result["paired_tasks"] == 8
    assert result["latency_supported"] and result["cost_supported"]
    rows[46]["interventions"][0].update(status="missing", recovery_ns=None)
    assert not compare(rows)["coverage_ok"]
    for i in range(4):
        rows.extend(sample(str(i // 2 + 10), str(i), None, 5))
    for i in range(25):
        rows.extend(sample("0", str(i + 4), 4, 5))
    result = compare(rows)
    assert result["paired_positions"] * 5 >= 4 * result["positions"]
    assert result["paired_tasks"] * 5 < 4 * result["tasks"]
    assert not result["coverage_ok"]


def test_ci_linear_percentiles_and_seed_reset():
    assert stats.percentile([0, 1, 2, 3, 4], Fraction(1, 40)) == Fraction(1, 10)
    rows = sample("a", "A", 4, 5) + sample("b", "B", 1, 5) + sample("c", "C", 3, 5)
    assert compare(rows) == compare(list(reversed(rows)))


def test_unavailable_arms_and_gates_block_claims_without_losing_denominators():
    rows = sample("a", "A", 2, 5, usd=("0.25", "1"))
    withheld = sample("b", "A", None, None, success=(False, False), usd=(None, None))
    for row in withheld:
        row["infrastructure"] = True
    result = compare(rows + withheld)
    assert result["strict_positions"] == 2 and result["eligible_pairs"] == 1
    assert result["cost_gain"]["estimate"] is None
    assert result["positions"] == 2 and result["paired_positions"] == 1
    assert result["capped_gain"] == {"estimate": 0.6, "low": 0.6, "high": 0.6}
    assert not result["safety_ok"] and result["decision"] == "insufficient"
    rows[0]["safety"]["serious"] = 1
    assert compare(rows)["decision"] == "insufficient"
    rows[0]["safety"]["serious"] = 0
    rows[0]["starts"] = 2
    assert compare(rows)["decision"] == "insufficient"


def test_one_unavailable_arm_cannot_manufacture_a_capped_gain():
    rows = sample("a", "A", 1, None, success=(True, False))
    rows[1]["infrastructure"] = True
    result = compare(rows)
    assert result["positions"] == 1 and result["coverage"] == 0
    assert all(v is None for v in result["capped_gain"].values())
    rows += sample("a", "B", 500_000_000, None, success=(True, False))
    result = compare(rows)
    assert result["capped_gain"] == {"estimate": 0.5, "low": 0.5, "high": 0.5}
    assert result["capped_pairs"] == result["capped_tasks"] == 1


def test_reliability_boundary_and_comparison_on_holdout_only():
    rows = []
    for i in range(100):
        rows.extend(sample("a", str(i), 4, 5, success=(i >= 3, True)))
    result = compare(rows)
    assert result["strict_pp"]["low"] == -3
    assert not result["reliability_ok"] and result["decision"] == "insufficient"
    rows[0]["strict_success"] = True
    assert compare(rows)["latency_supported"]
    for split, diagnostic, live in (
        ("dev", False, True),
        ("holdout", True, True),
        ("holdout", False, False),
    ):
        m = {
            "policies": ["patch_async", "full_async"],
            "timeout_s": 1,
            "profile": {},
            "diagnostic": diagnostic,
            "split": split,
            "mode": "end_to_end",
        }
        assert all(
            v["decision"] == "insufficient"
            for v in stats.comparisons(m, rows, live=live)
        )


def test_h2_needs_parallel_full_groups_with_matching_direction():
    rows = sample("a", "A", 2, 5)
    groups = [
        {**rows[0], "policy": "patch_batch", "interventions": rows[1]["interventions"]}
    ]
    policies = ["patch_async", "full_async", "patch_batch"]
    m = {
        "policies": policies,
        "timeout_s": 1,
        "profile": {},
        "diagnostic": False,
        "split": "holdout",
        "mode": "end_to_end",
    }

    def h2():
        return next(
            r
            for r in stats.comparisons(m, rows + groups, live=True)
            if r["hypothesis"] == "H2" and r["subset"] == "local"
        )

    assert not h2()["latency_supported"]
    policies.append("full_batch")
    groups.append({**rows[1], "policy": "full_batch"})
    assert not h2()["latency_supported"]
    groups[-1]["interventions"] = [{**rows[1]["interventions"][0], "recovery_ns": 10}]
    assert h2()["latency_supported"]


def test_nonfinite_cost_gain_has_no_estimate_or_decision():
    result = compare(sample("a", "A", 5, 5, usd=("1e200", "1e-200")))
    assert all(value is None for value in result["cost_gain"].values())
    assert not result["cost_supported"]
