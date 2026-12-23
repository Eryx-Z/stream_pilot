"""Offline verification and paired analysis of Pi BFCL runs. Standard library only."""

import argparse
import json
from collections import Counter
from pathlib import Path
from random import Random
from statistics import mean, median


def load(folder):
    before = json.loads((folder / "before.json").read_text())
    after = json.loads((folder / "after.json").read_text())
    pairs = [json.loads(s) for s in (folder / "pairs.jsonl").read_text().splitlines()]
    for pair in pairs:
        if (
            len(pair) != 2
            or {r["arm"] for r in pair} != {"B", "C"}
            or pair[0]["id"] != pair[1]["id"]
        ):
            raise ValueError("Incomplete pair")
        for r in pair:
            if r["requests"][0]["cached"] or not r["done"]:
                raise ValueError("Bad isolation or truncated run")
            if not 0 <= r["early"] <= r["scheduled"] <= r["calls"]:
                raise ValueError("Invalid early-read counts")
            if r["arm"] == "B" and (r["scheduled"] or r["warm"]):
                raise ValueError("Baseline received speculative work")
    rows = [r for pair in pairs for r in pair]
    requests = [q for r in rows for q in r["requests"] + r["warm"] if q["input"]]
    totals = {
        "requests": len(requests),
        "prompt_tokens_total": sum(q["input"] for q in requests),
        "generation_tokens_total": sum(q["output"] for q in requests),
        "prefix_cache_hits_total": sum(q["cached"] for q in requests),
        "request_prefill_kv_computed_tokens_sum": sum(
            q["input"] - q["cached"] for q in requests
        ),
        "num_preemptions_total": 0,
    }
    residual = {
        k: after[k] - before["boundary"][k] - value for k, value in totals.items()
    }
    return pairs, {
        "pairs": len(pairs),
        "clients": before["clients"],
        "seconds": round(after["t"] - before["boundary"]["t"], 2),
        "server_minus_pi": residual,
    }


def summarize(rows):
    qs = [q for r in rows for q in r["requests"]]
    warm = [q for r in rows for q in r["warm"]]
    prompt = sum(q["input"] for q in qs)
    cached = sum(q["cached"] for q in qs)
    peaks = [max(q["input"] for q in r["requests"]) for r in rows]
    first = [q["firstMs"] for q in qs if "firstMs" in q]
    return {
        "n": len(rows),
        "passed": sum(r["passed"] for r in rows),
        "failures": Counter(
            r.get("failure") or r["error"] for r in rows if not r["passed"]
        ),
        "mean_ms": round(mean(r["ms"] for r in rows), 1),
        "median_ms": median(r["ms"] for r in rows),
        "median_first_delta_ms": median(first) if first else None,
        "user_turns": sum(1 for q in qs if not q["step"]),
        "requests": len(qs),
        "calls": sum(r["calls"] for r in rows),
        "scheduled": sum(r["scheduled"] for r in rows),
        "scheduled_sessions": sum(bool(r["scheduled"]) for r in rows),
        "early": sum(r["early"] for r in rows),
        "early_sessions": sum(bool(r["early"]) for r in rows),
        "warm": len(warm),
        "warm_stops": Counter(q["stop"] for q in warm),
        "warm_prompt": sum(q["input"] for q in warm),
        "prompt": prompt,
        "cached": cached,
        "cache_pct": round(100 * cached / prompt, 3),
        "computed_including_warm": prompt
        - cached
        + sum(q["input"] - q["cached"] for q in warm),
        "output": sum(q["output"] for q in qs),
        "median_peak": median(peaks),
        "max_peak": max(peaks),
        "at_least_16k": sum(x >= 16384 for x in peaks),
    }


def interval(diffs):
    rng = Random(20261218)
    n = len(diffs)
    samples = sorted(sum(rng.choices(diffs, k=n)) / n for _ in range(10000))
    return [round(v, 3) for v in (mean(diffs), samples[249], samples[9749])]


def analyze(pairs):
    if len({p[0]["id"] for p in pairs}) != len(pairs):
        raise ValueError("Repeated task")
    ordered = sorted(
        [sorted(pair, key=lambda r: r["arm"]) for pair in pairs],
        key=lambda p: p[0]["id"],
    )
    both = [(b, c) for b, c in ordered if b["passed"] and c["passed"]]
    result = {
        "B": summarize([b for b, c in ordered]),
        "C": summarize([c for b, c in ordered]),
        "B_first": sum(p[0]["arm"] == "B" for p in pairs),
        "same_trajectory": sum(b["trajectory"] == c["trajectory"] for b, c in ordered),
        "both_pass": len(both),
        "B_only": sum(b["passed"] and not c["passed"] for b, c in ordered),
        "C_only": sum(c["passed"] and not b["passed"] for b, c in ordered),
        "C_minus_B_pass_pp": interval(
            [100 * (c["passed"] - b["passed"]) for b, c in ordered]
        ),
    }
    for label, group in [("all", ordered), ("both_pass", both)]:
        if group:
            result[label + "_paired"] = {
                "B_mean_ms": round(mean(b["ms"] for b, c in group), 1),
                "C_mean_ms": round(mean(c["ms"] for b, c in group), 1),
                "C_minus_B_ms": interval([c["ms"] - b["ms"] for b, c in group]),
                "C_faster": sum(c["ms"] < b["ms"] for b, c in group),
            }
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folders", nargs="+", type=Path)
    args = parser.parse_args()
    runs = [load(folder) for folder in args.folders]
    print(
        json.dumps(
            {
                "audit": [audit for _, audit in runs],
                **analyze([p for pairs, _ in runs for p in pairs]),
            },
            indent=2,
        )
    )
