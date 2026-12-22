"""Compute paired estimates from the public four-read comparison (stdlib only)."""

import argparse
import csv
import json
import math
import random
from collections import Counter
from pathlib import Path
from statistics import fmean, median

from asynctool_native_report import mcnemar

ROOT = Path(__file__).resolve().parents[1] / "reports/final-benchmark/sdk"
METRICS = ("elapsed", "score", "turns", "calls", "tokens", "lead")
TEXT_FIELDS = ("case", "domain", "profile", "policy", "reason", "first_request")
FLOAT_FIELDS = ("started", "elapsed", "score", "lead", "gap")


def paired(a, b, metrics=METRICS):
    """Bootstrap C minus B using the same cases for all metrics in a draw."""
    n = len(a)
    if not n:
        return {}
    rng = random.Random(20261222)
    # A closed stream has no individual usage. Its observed token subtotal
    # cannot be used as the full token cost of that session.
    if any(r["incomplete"] for r in (*a, *b)):
        metrics = tuple(k for k in metrics if k != "tokens")
    diffs = {k: [y[k] - x[k] for x, y in zip(a, b, strict=True)] for k in metrics}
    means = {k: [] for k in diffs}
    for _ in range(10000):
        indices = rng.choices(range(n), k=n)
        for k, values in diffs.items():
            means[k].append(sum(values[i] for i in indices) / n)
    results = {}
    for k, values in means.items():
        values.sort()
        results[k] = {
            "mean": fmean(diffs[k]),
            "lower": values[249],
            "upper": values[9749],
        }
    return results


def totals(rows):
    elapsed = sorted(r["elapsed"] for r in rows)
    gap = [r["gap"] for r in rows if r["turns"] > 1]
    return {
        **{
            k: sum(r[k] for r in rows)
            for k in (
                "strict",
                "correct",
                "calls",
                "turns",
                "incomplete",
                "proposed",
                "input_tokens",
                "output_tokens",
                "tokens",
                "errors",
                "early_reads",
            )
        },
        "reasons": dict(Counter(r["reason"] for r in rows)),
        "mean": fmean(elapsed),
        "p50": median(elapsed),
        "p95": elapsed[math.ceil(len(rows) * 0.95) - 1],
        "mean_score": fmean(r["score"] for r in rows),
        "median_lead": median(r["lead"] for r in rows),
        "mean_gap": fmean(gap) if gap else None,
        "with_second_request": len(gap),
    }


def describe(pairs):
    a, b = zip(*pairs, strict=True)
    return {
        "n": len(pairs),
        "B": totals(a),
        "C": totals(b),
        "elapsed_delta": fmean(y["elapsed"] - x["elapsed"] for x, y in pairs),
    }


def compare(pairs):
    a, b = zip(*pairs, strict=True)
    wins = sum(y["strict"] > x["strict"] for x, y in pairs)
    losses = sum(y["strict"] < x["strict"] for x, y in pairs)
    passed = [(x, y) for x, y in pairs if x["strict"] and y["strict"]]
    measured = [(x, y) for x, y in pairs if not x["incomplete"] and not y["incomplete"]]
    return {
        **describe(pairs),
        "only_C": wins,
        "only_B": losses,
        "p": mcnemar(wins, losses),
        "paired": paired(a, b),
        "complete_usage": {
            "n": len(measured),
            "B": sum(x["tokens"] for x, _ in measured),
            "C": sum(y["tokens"] for _, y in measured),
            "paired": paired(*zip(*measured, strict=True), metrics=("tokens",))
            if measured
            else {},
        },
        "both_pass": {**describe(passed), "paired": paired(*zip(*passed, strict=True))}
        if passed
        else {"n": 0},
        "by_domain": {
            k: describe([(x, y) for x, y in pairs if x["domain"] == k])
            for k in sorted({r["domain"] for r in a})
        },
        "by_block": {
            str(i): describe([(x, y) for x, y in pairs if x["wave"] // 4 == i])
            for i in range(5)
        },
        "by_slow_position": {
            str(i + 1): describe([(x, y) for x, y in pairs if x["slow_index"] == i])
            for i in range(4)
        }
        if a[0]["profile"] == "skew"
        else {},
    }


def summary(path):
    records = {}
    with path.open() as f:
        for raw in csv.DictReader(f):
            row = {
                k: v if k in TEXT_FIELDS else float(v) if k in FLOAT_FIELDS else int(v)
                for k, v in raw.items()
            }
            key = row["case"], row["profile"], row["policy"]
            if (
                key in records
                or row["strict"] not in (0, 1)
                or row["correct"] not in (0, 1)
                or row["strict"] > row["correct"]
                or not 0 < row["elapsed"] < math.inf
                or row["score"] != (row["elapsed"] if row["strict"] else 60)
                or not 1 <= row["turns"] <= 4
                or row["incomplete"] not in (0, 1)
                or row["incomplete"]
                and (
                    row["policy"] != "C"
                    or row["reason"] != "TOOL_LIMIT"
                    or row["proposed"] != 8
                    or row["strict"]
                )
                or not 0 <= row["early_reads"] <= row["calls"] <= row["proposed"] <= 8
                or row["tokens"] != row["input_tokens"] + row["output_tokens"]
            ):
                raise ValueError("invalid SDK row")
            records[key] = row
    cases = sorted({key[0] for key in records})
    if len(records) != 240 or len(cases) != 60:
        raise ValueError("incomplete comparison")
    for name in cases:
        rows = [
            records[name, profile, policy]
            for profile in ("native", "skew")
            for policy in ("B", "C")
        ]
        if (
            len(
                {
                    (
                        r["domain"],
                        r["first_request"],
                        r["slow_index"],
                        r["lane"],
                        r["wave"] // 4,
                    )
                    for r in rows
                }
            )
            != 1
        ):
            raise ValueError("inputs or assignment differ within a case")
    return {
        profile: compare(
            [
                (records[name, profile, "B"], records[name, profile, "C"])
                for name in cases
            ]
        )
        for profile in ("native", "skew")
    }


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--root", type=Path, default=ROOT)
    root = cli.parse_args().root
    data = summary(root / "outcomes.csv")
    if data != json.loads((root / "summary.json").read_bytes()):
        raise ValueError("SDK summary differs from outcomes")
    for profile, group in data.items():
        print(
            profile,
            group["B"]["strict"],
            group["C"]["strict"],
            group["paired"]["score"],
        )
