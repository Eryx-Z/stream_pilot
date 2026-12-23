"""Rebuild the paired prefill table offline, using only Python's standard library."""

import argparse
import csv
import json
from collections import defaultdict
from itertools import batched, product
from pathlib import Path
from statistics import median

from pi_prefill import COUNTS, DELAYS, ROOT, TOKENS, schedule

KV = "request_prefill_kv_computed_tokens_sum"


def read_rows(path):
    return [json.loads(line) for line in path.read_text().splitlines()]


def check_rows(root):
    calibration = read_rows(root / "calibration.jsonl")
    lengths = {}
    for row, key in zip(calibration, product(COUNTS, (0, *TOKENS)), strict=True):
        if (row["count"], row["tokens"]) != key or row["enabled"] or row["delay"]:
            raise ValueError("unexpected calibration")
        lengths[key] = row["formal"]["input"]
        if lengths[key] != lengths[key[0], 0] + key[1]:
            raise ValueError("wrong padding length")
    rows = read_rows(root / "trials.jsonl")
    prefixes = {
        (p["count"], p["tokens"]): p
        for p in json.loads((root / "prefixes.json").read_text())
    }
    last = calibration[-1]["requests_before"] + calibration[-1]["delta"]["requests"]
    for i, (row, job) in enumerate(zip(rows, schedule(), strict=True), 1):
        if not job.items() <= row.items():
            raise ValueError(f"unexpected trial {i}")
        formal, delta = row["formal"], row["delta"]
        if (
            formal["input"] != lengths[row["count"], row["tokens"]]
            or formal["output"] != 1
            or formal["stop"] not in ("length", "stop")
            or len(row["finishes"]) != row["count"]
            or max(row["finishes"]) > row["formalStart"]
            or row["formalStart"] > row["ms"]
        ):
            raise ValueError(f"bad formal request {i}")
        if "warm" in row:
            prefix = prefixes[row["count"], row["tokens"]]
            if (
                not row["enabled"]
                or row["count"] == 1
                or row["warm"]["stop"] not in ("length", "stop", "aborted")
                or prefix["formal"] != formal["input"]
                or row["warm"]["input"] not in (0, prefix["warm"])
                or formal["cached"] > prefix["common"]
            ):
                raise ValueError(f"bad preview {i}")
        elif formal["cached"]:
            raise ValueError(f"unexpected cache hit {i}")
        if (
            row["requests_before"] != last
            or delta["num_preemptions_total"]
            or delta["requests"] != 1 + int("warm" in row)
            or delta["prefix_cache_hits_total"] != formal["cached"]
            or delta["request_prefill_kv_computed_tokens_count"] != delta["requests"]
            or delta[KV] + formal["cached"] != delta["prefix_cache_queries_total"]
        ):
            raise ValueError(f"bad counters {i}")
        last += delta["requests"]
    return rows


def paired(rows):
    for pair in batched(rows, 2):
        off, on = sorted(pair, key=lambda r: r["enabled"])
        if (
            off["enabled"]
            or not on["enabled"]
            or any(off[k] != on[k] for k in ("hash", "rep", "tokens", "count", "delay"))
        ):
            raise ValueError("different formal inputs or unpaired arms")
        yield off, on


def summarize(pairs):
    off, on = zip(*pairs, strict=True)
    gains = [a["ms"] - b["ms"] for a, b in pairs]

    def tail(row):
        return row["ms"] - max(row["finishes"])

    return {
        "pairs": len(pairs),
        "started": sum("warm" in r for r in on),
        "completed": sum(r.get("warm", {}).get("output") == 1 for r in on),
        "hits": sum(r["formal"]["cached"] > 0 for r in on),
        "cached_median": median(r["formal"]["cached"] for r in on),
        "off_ms": round(median(r["ms"] for r in off), 2),
        "on_ms": round(median(r["ms"] for r in on), 2),
        "total_off_ms": round(sum(r["ms"] for r in off), 2),
        "total_on_ms": round(sum(r["ms"] for r in on), 2),
        "saved_ms": round(median(gains), 2),
        "saved_pct": round(
            median(100 * g / r["ms"] for g, r in zip(gains, off, strict=True)), 2
        ),
        "tail_saved_ms": round(median(tail(a) - tail(b) for a, b in pairs), 2),
        "wins": sum(g > 0 for g in gains),
        "output_matches": sum(
            a["formal"]["text"] == b["formal"]["text"] for a, b in pairs
        ),
        "kv_off": int(sum(r["delta"][KV] for r in off)),
        "kv_on": int(sum(r["delta"][KV] for r in on)),
    }


def breakdown(pairs):
    groups = defaultdict(list)
    for off, on in pairs:
        groups["all"].append((off, on))
        if off["count"] == 1:
            groups["single"].append((off, on))
            continue
        groups[f"delay_{off['delay']}"].append((off, on))
        if off["delay"] >= 500:
            groups["multi_at_least_500"].append((off, on))
        if "warm" not in on:
            continue
        groups["started"].append((off, on))
        status = "cancelled" if on["warm"]["stop"] == "aborted" else "finished"
        groups[status].append((off, on))
        hit = "hit" if on["formal"]["cached"] else "miss"
        window = "at_least_500" if off["delay"] >= 500 else "below_500"
        groups[f"{hit}_{window}"].append((off, on))
    return {k: summarize(v) for k, v in groups.items()}


def report(root):
    groups = defaultdict(list)
    pairs = list(paired(check_rows(root)))
    for off, on in pairs:
        groups[off["count"], off["tokens"], off["delay"]].append((off, on))
    summary = breakdown(pairs)
    (root / "summary.json").write_text(
        json.dumps(summary, indent=2, sort_keys=True) + "\n"
    )
    with (root / "cells.csv").open("w", newline="") as f:
        writer = csv.writer(f, lineterminator="\n")
        writer.writerow(["count", "tokens", "delay", *summary["all"]])
        for key in product(COUNTS, TOKENS, DELAYS):
            writer.writerow([*key, *summarize(groups[key]).values()])
    print(summary["all"])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, default=ROOT)
    report(parser.parse_args().out)
