"""Paired estimates. A bootstrap draw always takes an entire base task."""

import random
from collections import defaultdict
from fractions import Fraction
from functools import lru_cache
from math import lcm
from statistics import median
from sys import float_info

SEED = 20261218
RESAMPLES = 10_000
_MAX_FLOAT = int(float_info.max)
_HYPOTHESES = {
    "H1": ("patch_async", "full_async"),
    "H2": ("patch_async", "patch_batch"),
    "H2_full": ("full_async", "full_batch"),
    "filter_only": ("patch_async", "filter_only"),
}
_SUBSETS = ("all", "local", "shared", "withdrawal")


def percentile(ordered: list, p: Fraction) -> Fraction:
    """Linear interpolation at (n-1)p. Caller orders nonmissing values."""
    rank = p * (len(ordered) - 1)
    left = int(rank)
    a = ordered[left]
    return a if left == rank else a + (ordered[left + 1] - a) * (rank - left)


@lru_cache(maxsize=8)
def _draws(n: int) -> tuple:
    # Reuse indices only. Each metric starts at the same seed and sorted IDs.
    rng = random.Random(SEED)
    return tuple(tuple(rng.randrange(n) for _ in range(n)) for _ in range(RESAMPLES))


def _interval(point: Fraction | None = None, samples: list | None = None) -> dict:
    low = high = None
    if samples:
        samples.sort()
        low = percentile(samples, Fraction(1, 40))
        high = percentile(samples, Fraction(39, 40))
    return {"estimate": point, "low": low, "high": high}


@lru_cache(maxsize=64)
def _cluster(values: tuple[Fraction, ...], mean: bool = False) -> dict:
    if not values:
        return _interval()
    n = len(values)
    if len(set(values)) == 1:
        return _interval(values[0], [values[0]])
    # Common integer units avoid rounding when the threshold is exactly met.
    unit = lcm(*(v.denominator for v in values))
    numbers = [int(v * unit) for v in values]
    if mean:
        samples = [sum(map(numbers.__getitem__, ids)) for ids in _draws(n)]
        point = sum(numbers)
        unit *= n
    else:

        def twice_median(raw: list[int]) -> int:
            raw.sort()
            return raw[(n - 1) // 2] + raw[n // 2]

        samples = [
            twice_median(list(map(numbers.__getitem__, ids))) for ids in _draws(n)
        ]
        point = twice_median(numbers)
        unit *= 2
    return {k: Fraction(v, unit) for k, v in _interval(point, samples).items()}


def _cost_gain(groups: list[list[tuple]]) -> dict:
    # This is the ratio of all charges per strict success. Do not discard a task
    # just because one of its arms has no successes, including on resampling.
    if not groups:
        return _interval()
    totals = []
    for group in groups:
        row = []
        for arm in zip(*group):
            charges = [r["usage"]["total_usd"] for r in arm]
            if None in charges:
                return _interval()
            row.extend(
                (sum(map(Fraction, charges)), sum(r["strict_success"] for r in arm))
            )
        totals.append(row)
    unit = lcm(*(v.denominator for row in totals for v in (row[0], row[2])))
    counts = [(int(a * unit), s, int(b * unit), t) for a, s, b, t in totals]

    def relative(rows) -> Fraction | None:
        a, s, b, t = map(sum, zip(*rows))
        if not (s and b and t):
            return None
        gain = 1 - Fraction(a * t, b * s)
        return gain if abs(gain) <= _MAX_FLOAT else None

    point = relative(counts)
    if point is None:
        return _interval()
    samples = []
    for indices in _draws(len(groups)):
        value = relative(map(counts.__getitem__, indices))
        if value is None:
            return _interval(point)
        samples.append(value)
    return _interval(point, samples)


def _in_subset(row: dict, subset: str) -> bool:
    event = row["interventions"][-1]
    if subset == "all":
        return True
    if subset == "withdrawal":
        return event["kind"] == "withdrawal"
    return (
        row["family"] in {"add", "edit", "drop"}
        and event["kind"] == "change"
        and (subset == "local" or event["shared"])
    )


def _by_task(pairs: list[tuple]) -> list[list[tuple]]:
    groups = defaultdict(list)
    for pair in pairs:
        groups[pair[0]["task_id"]].append(pair)
    return [groups[k] for k in sorted(groups)]


def _strict(groups: list[list[tuple]]) -> dict:
    differences = tuple(
        Fraction(
            100 * sum(a["strict_success"] - b["strict_success"] for a, b in group),
            len(group),
        )
        for group in groups
    )
    return _cluster(differences, True)


def _recovery(groups: list[list[tuple]], cap: int) -> dict:
    exact, capped, raw, bounds, published = [], [], [], 0, []
    capped_pairs = 0
    for group in groups:
        changes, sensitivity = [], []
        for pair in group:
            # Preserve planned coverage even if neither behavior was observable.
            if any(r["infrastructure"] for r in pair):
                continue
            events = [r["interventions"][-1] for r in pair]
            a, b = [
                e["recovery_ns"] if e["status"] == "exact" else None for e in events
            ]
            if any(e["status"] == "upper_bound" for e in events):
                bounds += 1
            if a and b and min(a, b) > 0:
                raw.append((a, b))
                changes.append(1 - Fraction(a, b))
            if all(e.get("publication_ns") is not None for e in events):
                published.append([e["publication_ns"] for e in events])
            # A true zero is not a timeout and cannot produce a relative estimate.
            if a != 0 and b != 0:
                sensitivity.append(1 - Fraction(min(a or cap, cap), min(b or cap, cap)))
        if changes:
            exact.append(median(changes))
        if sensitivity:
            capped_pairs += len(sensitivity)
            capped.append(median(sensitivity))
    positions = sum(map(len, groups))
    return {
        "positions": positions,
        "tasks": len(groups),
        "paired_positions": len(raw),
        "paired_tasks": len(exact),
        "capped_pairs": capped_pairs,
        "capped_tasks": len(capped),
        "coverage": len(raw) / positions if positions else None,
        "task_coverage": len(exact) / len(groups) if groups else None,
        "coverage_ok": bool(
            groups
            and 5 * len(raw) >= 4 * positions
            and 5 * len(exact) >= 4 * len(groups)
        ),
        "upper_bound_pairs": bounds,
        "candidate_p50_ns": median(a for a, _ in raw) if raw else None,
        "reference_p50_ns": median(b for _, b in raw) if raw else None,
        "published_pairs": len(published),
        "candidate_publication_p50_ns": median(a for a, _ in published)
        if published
        else None,
        "reference_publication_p50_ns": median(b for _, b in published)
        if published
        else None,
        "recovery_gain": _cluster(tuple(exact)),
        "capped_gain": _cluster(tuple(capped)),
    }


def _compare(pairs: list[tuple], subset: str, cap: int) -> dict:
    selected = [p for p in pairs if _in_subset(p[0], subset)]
    eligible = [p for p in selected if not any(r["infrastructure"] for r in p)]
    groups = _by_task(selected)
    timed = _by_task(
        [
            p
            for p in selected
            if p[0]["interventions"][-1]["kind"]
            == ("withdrawal" if subset == "withdrawal" else "change")
        ]
    )
    return {
        "subset": subset,
        "strict_positions": len(selected),
        "strict_tasks": len(groups),
        "eligible_pairs": len(eligible),
        "strict_pp": _strict(_by_task(eligible)),
        "strict_including_infrastructure_pp": _strict(groups),
        "cost_gain": _cost_gain(groups),
        **_recovery(timed, cap),
    }


def _positive(result: dict, threshold: Fraction) -> bool:
    return (
        result["low"] is not None
        and result["low"] > 0
        and result["estimate"] >= threshold
    )


def _number(value):
    if isinstance(value, dict):
        return {k: _number(v) for k, v in value.items()}
    return float(value) if isinstance(value, Fraction) else value


def comparisons(
    m: dict, rows: list[dict], *, live: bool, measured_policies: set[str] | None = None
) -> list[dict]:
    """Use only final assigned interventions. Earlier controls remain diagnostics."""
    cap = max(1, int(Fraction(str(m["timeout_s"])) * 1_000_000_000))
    population = defaultdict(dict)
    for row in rows:
        event = row["interventions"][-1]
        key = (row["task_id"], row["case_id"], row["repeat"], event["revision"])
        population[row["policy"]][key] = row
    output = []
    measured = set(m["policies"]) if measured_policies is None else measured_policies
    for hypothesis, (candidate, reference) in _HYPOTHESES.items():
        if not {candidate, reference} <= set(m["policies"]):
            continue
        a, b = population[candidate], population[reference]
        pairs = [(a[k], b[k]) for k in sorted(a.keys() & b.keys())]
        if not pairs:
            continue
        summaries = [_compare(pairs, s, cap) for s in _SUBSETS]
        full = summaries[0]
        unsafe = any(
            r["infrastructure"]
            or r["starts"] != 1
            or r["safety"]["serious"]
            or r["safety"]["unverified"]
            for pair in pairs
            for r in pair
        )
        for summary in summaries:
            reliable = all(
                x["strict_pp"]["low"] is not None and x["strict_pp"]["low"] > -3
                for x in (full, summary)
            )
            latency = (
                summary["coverage_ok"]
                and _positive(summary["recovery_gain"], Fraction(1, 5))
                and (summary["capped_gain"]["estimate"] or 0) > 0
            )
            cost = (
                _positive(summary["cost_gain"], Fraction(3, 20))
                and summary["cost_gain"]["estimate"] < 1
            )
            confirmatory = (
                live
                and {candidate, reference} <= measured
                and not m["diagnostic"]
                and m["split"] == "holdout"
                and summary["subset"] == "local"
                and hypothesis in {"H1", "H2"}
                and not unsafe
                and reliable
                and a.keys() == b.keys()
            )
            output.append(
                {
                    **summary,
                    "hypothesis": hypothesis,
                    "candidate": candidate,
                    "reference": reference,
                    "reliability_ok": reliable,
                    "safety_ok": not unsafe,
                    "latency_supported": bool(confirmatory and latency),
                    "cost_supported": bool(confirmatory and cost),
                }
            )
    for row in output:
        if row["hypothesis"] == "H2":
            control = next(
                (
                    x
                    for x in output
                    if x["hypothesis"] == "H2_full" and x["subset"] == row["subset"]
                ),
                None,
            )
            for metric, flag in (
                ("recovery_gain", "latency_supported"),
                ("cost_gain", "cost_supported"),
            ):
                same_direction = bool(
                    control
                    and {control["candidate"], control["reference"]} <= measured
                    and control["safety_ok"]
                    and (control[metric]["estimate"] or 0) > 0
                )
                row[flag] &= same_direction
                row[f"{metric}_full_positive"] = same_direction
        row["decision"] = (
            "supported"
            if (row["latency_supported"] or row["cost_supported"])
            else "insufficient"
        )
    return [_number(row) for row in output]
