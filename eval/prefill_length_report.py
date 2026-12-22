"""Offline accounting for time-budgeted prefill length on the GB10."""

import argparse
import asyncio
import json
from collections import Counter
from itertools import batched
from pathlib import Path
from statistics import median

from agent_02 import fingerprint
from prefill_audit import audit_live
from prefill_cases import encoder
from prefill_length import choose
from prefill_length_fixed import GAPS, fixed_sources, jobs, prepare
from prefill_length_live import ROOT, schedule, sources
from prefill_probe import BLOCK, PLAN
from prefill_report import ROOT as OLD
from prefill_report import (
    check_counts,
    counters,
    live_rows,
    mean,
    p95,
    paired,
    read,
    summarize,
)
from prefill_windows import windows
from stream_trial import checksum, seal


def retrospective(encode):
    """Decide from the logged prefix before checking against the later input."""
    results = []
    for name in ("live", "repeat"):
        header, rows = read(OLD / f"{name}.jsonl.gz")
        samples = []

        def evaluate(arm, history, reads, encode, *, budget_ms, samples=samples):
            original = choose(arm, history, reads, encode, budget_ms=budget_ms)
            if arm == "D":
                candidate, reason = choose(
                    "E", history, reads, encode, budget_ms=budget_ms
                )
                if original[0] is not None and candidate != original[0]:
                    raise ValueError("changed existing D request")
                # The auditor appends future turns only after we have chosen.
                samples.append((candidate, reason, history, len(history)))
            return original

        audit_live(header, rows, encode, choose=evaluate)
        attempts = [(r, w) for r in rows if r["arm"] == "D" for w in r["attempts"]]
        for (row, log), (ids, reason, history, n) in zip(
            attempts, samples, strict=True
        ):
            if reason != "reduced":
                continue
            if log["decision"] != "time" or n >= len(history):
                raise ValueError("unexpected candidate")
            length = len(ids) - 1
            results.append(
                {
                    "round": name,
                    "case": row["case"],
                    "budget_ms": round(log["budget_ms"], 2),
                    "blocks": length // BLOCK,
                    "prefix": length,
                    "matches": ids[:length] == encode(history[n])[:length],
                }
            )
    return results


def live_result(header, rows, encode):
    if any(
        "origin" not in row
        or any("size" not in w or "decision_ns" not in w for w in row["attempts"])
        for row in rows
    ):
        raise ValueError("missing time budget audit fields")
    live_rows(
        header,
        rows,
        encode,
        choose=choose,
        jobs=asyncio.run(schedule()),
        sources=sources(),
    )
    summary = summarize(rows, arms="ADE", pairs=("AD", "AE", "DE"))
    # A negative control: short episodes cannot supply a full block.
    # Only compare subgroups when all arms sent the same formal inputs.
    if summary["equal_formal_inputs"] == len(rows) // 3:
        summary["by_final_length"] = {}
        for long, key in ((True, "long"), (False, "short")):
            split = summary["by_final_length"][key] = {}
            for arm in "ADE":
                group = [
                    r
                    for r in rows
                    if r["arm"] == arm and (r["turns"][-1]["tokens"] >= BLOCK) == long
                ]
                split[arm] = {
                    "n": len(group),
                    "elapsed_ms": mean([r["elapsed_ms"] for r in group]),
                    "post_ms": mean([r["post_ms"] for r in group]),
                    "prefill_ms": mean(
                        [r["stats"]["prefill_us"] / 1000 for r in group]
                    ),
                    "warm": sum(r["stats"]["warm"] for r in group),
                }
    summary["cases"] = {}
    for group in batched(rows, 3):
        by_arm = {}
        for row in group:
            by_arm[row["arm"]] = item = {
                "elapsed_ms": round(row["elapsed_ms"], 2),
                "post_ms": round(row["post_ms"], 2),
                "hit": row["stats"]["hit"],
                "passed": row["passed"],
                "tokens": row["turns"][-1]["tokens"],
            }
            for w in row["attempts"]:
                if w["pending"] == ["run_check"] and row["check_end_ns"] is not None:
                    item["window"] = {
                        "estimate_ms": round(w["budget_ms"], 2),
                        "actual_ms": round(
                            (row["check_end_ns"] - w["decision_ns"]) / 1e6, 2
                        ),
                        "decision": w["decision"],
                        "size": w["size"],
                    }
                    if "usage" in w:
                        item["window"]["warm_ms"] = round(
                            (w["stop"] - w["request"]) / 1e6, 2
                        )
                        item["window"]["headroom_ms"] = round(
                            (row["check_end_ns"] - w["stop"]) / 1e6, 2
                        )
        summary["cases"][group[0]["case"]] = by_arm
    return summary


def verify_fixed(row, job, example, ids, encode):
    turn = row["turn"]
    warm = row["attempt"]
    due = row["start"] + job["gap"] * 1_000_000
    if (
        any(row[k] != v for k, v in job.items())
        or row["case"] != example["case"]
        or turn["prompt"] != fingerprint(example["final"])
        or len(ids) != turn["usage"]["input_tokens"]
        or not due
        <= turn["start"]
        <= turn["first"]
        <= turn["stop"]
        <= row["stop"]
        <= row["cleanup"]
    ):
        raise ValueError("wrong replay order, input or timing")
    prompt, decision = prepare(example, job, encode)
    if warm["decision"] != decision:
        raise ValueError("wrong prefill decision")
    if prompt is None:
        if warm != {"decision": decision, "size": 0}:
            raise ValueError("unexpected prefill")
    elif (
        warm["size"] != len(prompt)
        or warm["prompt"] != fingerprint(prompt)
        or prompt[:-1] != ids[: len(prompt) - 1]
        or not row["start"] <= warm["request"] <= turn["start"]
        or not warm["request"] <= warm["stop"] <= row["cleanup"]
        or "error" in warm
        or ("usage" in warm) == (warm.get("cancelled") is True)
        or (
            "usage" in warm
            and (
                warm["usage"]["prompt_tokens"] != len(prompt)
                or warm["stop"] > turn["start"]
            )
        )
    ):
        raise ValueError("wrong prefill content or timing")
    frames = [json.loads(line) for line in turn["output"].splitlines()]
    return {
        "case": row["case"],
        "round": row["round"],
        "arm": row["arm"],
        "elapsed_ms": (row["stop"] - row["start"]) / 1e6,
        "post_ms": (turn["first"] - due) / 1e6,
        "dispatch_ms": (turn["start"] - due) / 1e6,
        "size": warm["size"],
        "passed": frames
        == [{"type": "TEXT", "text": f"PASS,{example['line']}"}, {"type": "FINISH"}],
    }


def paired_gap(rows):
    result = {}
    for arm in "DE":
        group = [r for r in rows if r["arm"] == arm]
        total = Counter()
        for r in group:
            total.update(r["stats"])
        times = [r["elapsed_ms"] for r in group]
        result[arm] = {
            "n": len(group),
            "mean_ms": mean(times),
            "median_ms": round(median(times), 2),
            "p95_ms": p95(times),
            "post_ms": mean([r["post_ms"] for r in group]),
            "hit_sessions": sum(r["stats"]["hit"] > 0 for r in group),
            "totals": total,
        }
    for key in ("elapsed_ms", "post_ms"):
        result[key] = paired(rows, "D", "E", key)
    gains = []
    repeats = [[], []]
    for group in batched(rows, 2):
        d, e = sorted(group, key=lambda r: r["arm"])
        if (d["arm"], e["arm"]) != ("D", "E") or any(
            d[k] != e[k] for k in ("case", "round", "budget", "gap")
        ):
            raise ValueError("lost pair")
        gain = d["elapsed_ms"] - e["elapsed_ms"]
        gains.append(gain)
        repeats[d["round"]].append(gain)
    result["mean_saved_by_round_ms"] = [mean(values) for values in repeats]
    result["gains_ms"] = [round(v, 2) for v in gains]
    result["wins"] = sum(v > 0 for v in gains)
    result["median_saved_ms"] = round(median(gains), 2)
    return result


def same_gap(data):
    """Exploratory comparison with the actual gap held at 500 ms."""
    values = {}
    for r in data:
        if r["arm"] == "E" and r["gap"] == 500:
            key = r["case"], r["round"]
            values.setdefault(key, {})[r["budget"]] = r["elapsed_ms"]
    gains = [v[500] - v[1250] for v in values.values()]
    return {
        "pairs": len(gains),
        "longer_faster": sum(v > 0 for v in gains),
        "mean_saved_ms": mean(gains),
        "median_saved_ms": round(median(gains), 2),
    }


def fixed_result(header, rows, encode):
    fixtures = windows()
    tokens = [encode(x["final"]) for x in fixtures]
    if (
        header["sources"] != fixed_sources()
        or header["options"] != PLAN
        or header["token_ids"] != [fingerprint(ids) for ids in tokens]
    ):
        raise ValueError("fixed replay workload changed")
    prev = header["first"]
    latest = 0
    data = []
    for row, job in zip(rows, jobs(), strict=True):
        i = job["index"]
        if row["start"] < latest:
            raise ValueError("overlapping jobs")
        latest = row["cleanup"]
        record = verify_fixed(row, job, fixtures[i], tokens[i], encode)
        stats = check_counts(
            counters(prev, row["after"]), [row["turn"]], [row["attempt"]]
        )
        if stats["hit"] > (record["size"] // BLOCK) * BLOCK or stats[
            "computed"
        ] + stats["hit"] < len(tokens[i]):
            raise ValueError("implausible replay counts")
        data.append(
            {**record, "budget": job["budget"], "gap": job["gap"], "stats": stats}
        )
        prev = row["after"]
    return {
        "passed": sum(s["passed"] for s in data),
        "n": len(data),
        "max_dispatch_ms": round(max(s["dispatch_ms"] for s in data), 2),
        "by_gap": {
            f"{budget}_{gap}": paired_gap(
                [s for s in data if (s["budget"], s["gap"]) == (budget, gap)]
            )
            for budget, gap in GAPS
        },
        "accurate_budget": paired_gap([s for s in data if s["gap"] == s["budget"]]),
        "exploratory_longer_at_500_ms": same_gap(data),
    }


def report(folder, root):
    encode = encoder(folder)
    live = root / "live.jsonl.gz"
    fixed = root / "fixed.jsonl.gz"
    h1, first = read(live)
    h2, second = read(fixed)
    if (
        h1["server"] != h2["server"]
        or h1["config"] != h2["config"]
        or 'enable_prefix_caching="True"' not in h1["config"]
        or f'cache_hit_alignment_tokens="{BLOCK}"' not in h1["config"]
        or len({row["salt"] for row in first + second}) != len(first) + len(second)
        or any(
            h2["first"][k] != v
            for k, v in first[-1]["after"].items()
            if k not in ("t", "kv_cache_usage_perc")
        )
    ):
        raise ValueError("service or cache isolation mismatch")
    return {
        "archives": {f.name: checksum(f) for f in (live, fixed)},
        "retrospective": retrospective(encode),
        "live": live_result(h1, first, encode),
        "fixed": fixed_result(h2, second, encode),
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path)
    parser.add_argument("--root", type=Path, default=ROOT)
    parser.add_argument("--create", action="store_true")
    args = parser.parse_args()
    data = report(args.folder, args.root)
    seal(args.root / "summary.json", data, create=args.create)
    print(json.dumps(data["live"]["paired"], indent=2))
    for name, g in data["fixed"]["by_gap"].items():
        print(name, g["elapsed_ms"])
