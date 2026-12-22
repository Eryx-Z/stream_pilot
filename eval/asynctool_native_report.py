"""Recompute the native AsyncTool tables from public row-level data (stdlib)."""

import argparse
import csv
import json
import math
import random
from collections import Counter
from operator import itemgetter
from pathlib import Path
from statistics import fmean, median

REPORT = Path(__file__).resolve().parents[1] / "reports/asynctool-native"
CATALOG = REPORT.parent / "benchmarks/asynctool-tasks.csv"
ARMS = ("baseline", "streampilot")
STOPS = {
    "all_completed",
    "turn_limit",
    "guard_limit",
    "guard_stalled",
    "invalid_action",
    "output_limit",
}
BINARY = ("acc_final", "false_finish", "attempted_false_finish", "finished_pass")
USAGE = (
    "turns",
    "calls",
    "repeats",
    "duplicate_events",
    "input_tokens",
    "output_tokens",
    "tokens",
    "elapsed",
)
COUNT = (
    "subtask_count",
    "subtasks_passed",
    "finish",
    "blocked",
    "invalid_finish",
    "event_calls",
    "blocked_events",
    "retry_events",
)
DRAWS = 10_000


def check(row):
    if (
        row["stop"] not in STOPS
        or row["arm"] not in ARMS
        or row["delay"] not in (0, 1)
        or row["finish"] != int(row["stop"] == "all_completed")
        or row["invalid_finish"] not in (0, 1)
        or row["invalid_finish"]
        and row["stop"] not in {"invalid_action", "output_limit"}
        or row["false_finish"] != row["finish"] * (1 - row["acc_final"])
        or row["acc_final"] != int(row["subtasks_passed"] == row["subtask_count"])
        or row["acc_final"] != row["acc_task"] * row["acc_config"]
        or not 0 <= row["subtasks_passed"] <= row["subtask_count"]
        or not 1 <= row["turns"] <= 26
        or row["turns"]
        != row["calls"]
        + row["blocked"]
        + int(row["stop"] in {"all_completed", "invalid_action", "output_limit"})
        or row["stop"] in {"turn_limit", "guard_limit"}
        and row["turns"] != 26
        or (
            row["arm"] == "baseline"
            and (row["blocked"] or row["stop"].startswith("guard"))
        )
        or row["returned"] != max(0, row["calls"] - row["delay"])
        or not 0 <= row["repeats"] <= row["calls"]
        or not 0
        <= row["duplicate_events"] + row["retry_events"]
        <= min(row["event_calls"], row["repeats"])
        or not 0 <= row["blocked_events"] <= row["blocked"]
        or not 0 <= row["event_calls"] <= row["calls"]
        or min(row["duplicate_events"], row["retry_events"]) < 0
        or row["input_tokens"] <= 0
        or not 0 < row["output_tokens"] <= row["turns"] * 1024
        or not 0 < row["inference_seconds"] <= row["elapsed"] < math.inf
        or not 0 < row["started"] < math.inf
    ):
        raise ValueError(
            f"inconsistent session {row['id']} / {row['delay']} / {row['arm']}"
        )


def parse(path, *, delays=(0, 1)):
    with CATALOG.open(encoding="utf-8") as f:
        catalog = [(r["task"], int(r["subtask_count"])) for r in csv.DictReader(f)]
    if (
        len(catalog) != 712
        or len({k for k, _ in catalog}) != 712
        or sum(n for _, n in catalog) != 1884
    ):
        raise ValueError("invalid task population")
    records = {}
    with path.open(encoding="utf-8") as f:
        for raw in csv.DictReader(f):
            row = {}
            for key, value in raw.items():
                if key in ("id", "arm", "stop"):
                    row[key] = value
                elif key in (
                    "inference_seconds",
                    "elapsed",
                    "started",
                    "func_f1score",
                    "param_f1score",
                ):
                    row[key] = float(value)
                else:
                    row[key] = int(value)
            check(row)
            i = row["index"]
            key = row["delay"], i, row["arm"]
            if (
                key in records
                or row["delay"] not in delays
                or not 0 <= i < len(catalog)
                or (row["id"], row["subtask_count"]) != catalog[i]
            ):
                raise ValueError("invalid task assignment")
            row["tokens"] = row["input_tokens"] + row["output_tokens"]
            row["attempted_false_finish"] = (
                row["false_finish"] + (1 - row["acc_final"]) * row["invalid_finish"]
            )
            row["finished_pass"] = row["finish"] * row["acc_final"]
            records[key] = row
    if len(records) != len(delays) * len(ARMS) * len(catalog):
        raise ValueError("incomplete study")
    return records


def mcnemar(wins, losses):
    discordant = wins + losses
    return min(
        1.0,
        2
        * sum(math.comb(discordant, k) for k in range(min(wins, losses) + 1))
        / 2**discordant,
    )


def effect(a, b, field):
    wins = sum(x[field] < y[field] for x, y in zip(a, b, strict=True))
    losses = sum(x[field] > y[field] for x, y in zip(a, b, strict=True))
    return {
        "only_pilot": wins,
        "only_baseline": losses,
        "delta_pp": 100 * (wins - losses) / len(a),
        "p": mcnemar(wins, losses),
    }


def totals(rows):
    seconds = sorted(r["elapsed"] for r in rows)
    counts = {k: sum(r[k] for r in rows) for k in (*BINARY, *USAGE, *COUNT)}
    return {
        **counts,
        "stops": dict(Counter(r["stop"] for r in rows)),
        "p50": median(seconds),
        "p95": seconds[math.ceil(0.95 * len(rows)) - 1],
        "mean": fmean(seconds),
    }


def interval(a, b):
    """Bootstrap paired mean differences. Each draw uses the same IDs across metrics."""
    n = len(a)
    rng = random.Random(20261221)
    diffs = {k: tuple(y[k] - x[k] for x, y in zip(a, b, strict=True)) for k in USAGE}
    draws = {k: [] for k in USAGE}
    domain = range(n)
    for _ in range(DRAWS):
        pick = itemgetter(*rng.choices(domain, k=n))
        for key, x in diffs.items():
            draws[key].append(sum(pick(x)) / n)
    result = {}
    for k, values in draws.items():
        values.sort()
        result[k] = {
            "delta_mean": fmean(diffs[k]),
            "lower": values[249],
            "upper": values[9749],
        }
    return result


def compare(pairs):
    a, b = zip(*pairs, strict=True)
    return {
        "n": len(a),
        "baseline": totals(a),
        "streampilot": totals(b),
        "binary": {k: effect(a, b, k) for k in BINARY},
        "paired": interval(a, b),
    }


def summary(path, *, delays=(0, 1)):
    records = parse(path, delays=delays)
    out = {}
    for delay in delays:
        pairs = [
            (records[delay, i, ARMS[0]], records[delay, i, ARMS[1]]) for i in range(712)
        ]
        if sum(a["started"] < b["started"] for a, b in pairs) != 356:
            raise ValueError("unbalanced order")
        for a, b in pairs:
            first, last = sorted((a, b), key=itemgetter("started"))
            if first["started"] + first["elapsed"] > last["started"] + 0.01:
                raise ValueError("overlapping paired sessions")
        out[str(delay)] = {
            "all": compare(pairs),
            "after_112": compare(pairs[112:]),
            # Post-hoc sensitivity check. The pinned posting simulator has a
            # mutable default list shared between sessions in a worker.
            "without_posting": compare(
                [
                    (a, b)
                    for a, b in pairs
                    if not any(s.startswith("posting_") for s in a["id"].split("#"))
                ]
            ),
            "both_pass": compare(
                [(a, b) for a, b in pairs if a["acc_final"] and b["acc_final"]]
            ),
            "by_first_arm": {
                arm: fmean(
                    b["elapsed"] - a["elapsed"]
                    for a, b in pairs
                    if min(a, b, key=itemgetter("started"))["arm"] == arm
                )
                for arm in ARMS
            },
        }
    return out


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--root", type=Path, default=REPORT)
    cli.add_argument(
        "--delayed-only", action="store_true", help="verify the isolated delay-1 retest"
    )
    cli.add_argument(
        "--write",
        action="store_true",
        help="create summary.json in a new evidence directory",
    )
    args = cli.parse_args()
    result = summary(
        args.root / "outcomes.csv", delays=(1,) if args.delayed_only else (0, 1)
    )
    path = args.root / "summary.json"
    if args.write:
        with path.open("x") as f:
            json.dump(result, f, ensure_ascii=False, indent=2, allow_nan=False)
            f.write("\n")
    elif json.loads(path.read_bytes()) != result:
        raise ValueError("published summary does not match paired sessions")
    for delay, group in result.items():
        table = group["all"]
        print(
            "delay",
            delay,
            "pairs",
            table["n"],
            "p",
            round(table["binary"]["acc_final"]["p"], 6),
        )
        for arm in ARMS:
            data = table[arm]
            print(
                arm,
                {
                    k: data[k]
                    for k in (
                        "acc_final",
                        "false_finish",
                        "calls",
                        "repeats",
                        "tokens",
                        "mean",
                    )
                },
            )


if __name__ == "__main__":
    main()
