"""Verify and summarize complete Pi adaptive prefill triples without a model."""

import argparse
import json
from itertools import batched, product
from pathlib import Path
from statistics import mean, median

from pi_adaptive import ROOT, SCENARIOS, TARGETS, expected, schedule

KV = "request_prefill_kv_computed_tokens_sum"


def previews(row):
    return sum("warm" in row.get(p, {}) for p in ("old", "final"))


def verify(row, job):
    if any(row[k] != v for k, v in job.items()) or row["expected"] != expected(job):
        raise ValueError("unexpected task or reference")
    final = row["final"]
    if ("old" in row) != ("previous" in job) or final["module"] != job["subject"][
        "module"
    ]:
        raise ValueError("wrong target")
    if "old" in row:
        old = row["old"]
        if (
            old["module"] != job["previous"]["module"]
            or not old.get("edited")
            or "formal" in old
            or "pytest" in old
        ):
            raise ValueError("superseded run was not interrupted")
    formal = final["formal"]
    if row["arm"] == "A" and previews(row):
        raise ValueError("preview in control")
    for phase in (final, row.get("old", {})):
        if phase.get("measureError") not in (None, "aborted"):
            raise ValueError("token estimate failed")
        if row["arm"] == "C" and "warm" in phase and not phase.get("accepts"):
            raise ValueError("preview without approval")
        if "size" in phase:
            size = phase["size"]
            n = size["inputTokens"]
            boundary = (n - 1) // 2176 * 2176
            if (
                size["stableTokens"] != n - 32
                or size["cachedTokens"] != 0
                or phase["accepts"]
                != (0 < boundary <= n - 32 and n - boundary <= n * 0.15)
            ):
                raise ValueError("incorrect cache decision")
    if formal["cached"] and "warm" not in final:
        raise ValueError("unexpected cache hit")
    d = row["delta"]
    if (
        d["num_preemptions_total"]
        or d["prefix_cache_hits_total"] != formal["cached"]
        or d["requests"] != 1 + previews(row)
        or d["requests"] != d["request_prefill_kv_computed_tokens_count"]
        or d[KV] + formal["cached"] != d["prefix_cache_queries_total"]
        or d[KV] < formal["input"]
    ):
        raise ValueError(f"service counters do not reconcile for {job}")


def load(root):
    rows = [json.loads(s) for s in (root / "trials.jsonl").read_text().splitlines()]
    last = None
    for job, r in zip(schedule(), rows, strict=True):
        verify(r, job)
        if last is not None and last != r["requests_before"]:
            raise ValueError("unaccounted service requests")
        last = r["requests_before"] + r["delta"]["requests"]
    for group in batched(rows, 3):
        if len({r["final"]["hash"] for r in group}) != 1:
            raise ValueError("formal request changed across arms")
        if len({r["final"]["formal"]["input"] for r in group}) != 1:
            raise ValueError("formal length changed")
    return rows


def summarize(rows):
    result = {}
    by_arm = {arm: [r for r in rows if r["arm"] == arm] for arm in "ABC"}
    for arm, runs in by_arm.items():
        ms = [r["ms"] for r in runs]
        calls = sum(map(previews, runs))
        hits = sum(r["final"]["formal"]["cached"] > 0 for r in runs)
        savings = [a["ms"] - r["ms"] for a, r in zip(by_arm["A"], runs, strict=True)]
        edits = [r["ms"] - r["old"]["edited"] for r in runs if "old" in r]
        result[arm] = {
            "n": len(runs),
            "pass": sum(r["final"]["formal"]["text"] == r["expected"] for r in runs),
            "mean_ms": round(mean(ms), 2),
            "median_ms": round(median(ms), 2),
            "mean_after_edit_ms": round(mean(edits), 2) if edits else None,
            "wins_vs_A": sum(s > 0 for s in savings),
            "median_saved_ms": round(median(savings), 2),
            "time_saved_pct": round(
                100 * sum(savings) / sum(r["ms"] for r in by_arm["A"]), 2
            ),
            "estimates": sum(
                "measured" in r.get(k, {}) for r in runs for k in ("old", "final")
            ),
            "previews": calls,
            "hits": hits,
            "wasted": calls - hits,
            "superseded": sum("warm" in r.get("old", {}) for r in runs),
            "computed": int(sum(r["delta"][KV] for r in runs)),
            "cached": int(sum(r["final"]["formal"]["cached"] for r in runs)),
            "extra_pct": round(
                100
                * (
                    sum(r["delta"][KV] for r in runs)
                    / sum(r["delta"][KV] for r in by_arm["A"])
                    - 1
                ),
                2,
            ),
        }
    return result


def interval(rows, arm):
    """Enumerate the six-target paired bootstrap, retaining all scenarios per target."""
    totals = [
        tuple(
            sum(
                r["ms"]
                for r in rows
                if r["subject"]["module"] == module and r["arm"] == key
            )
            for key in ("A", arm)
        )
        for module in TARGETS
    ]
    gains = []
    for draw in product(totals, repeat=len(totals)):
        control, candidate = map(sum, zip(*draw, strict=True))
        gains.append(100 * (1 - candidate / control))
    gains.sort()
    tail = int(len(gains) * 0.025)
    return [round(gains[i], 2) for i in (tail, -tail - 1)]


def report(root):
    rows = load(root)
    data = {"all": summarize(rows)}
    for arm in "BC":
        data["all"][arm]["paired_target_interval_pct"] = interval(rows, arm)
    data["without_edits"] = summarize([r for r in rows if "old" not in r])
    for scenario in SCENARIOS:
        data[scenario] = summarize([r for r in rows if r["scenario"] == scenario])
    (root / "summary.json").write_text(json.dumps(data, indent=2) + "\n")
    print(json.dumps(data["all"], indent=2))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, default=ROOT)
    report(parser.parse_args().out)
