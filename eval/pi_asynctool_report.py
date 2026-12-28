"""Recompute paired Pi AsyncTool scores from public JSON files, using only stdlib.

Savings are baseline minus StreamPilot. For matched tasks the calls interaction
is delay-1 savings minus delay-0 savings. Resample tasks, never individual arms.
"""

import argparse
import json
import re
from collections import Counter, defaultdict
from pathlib import Path
from random import Random
from statistics import fmean, median

if __package__:
    from .asynctool_native_report import ARMS, DRAWS, check, effect
else:
    from asynctool_native_report import ARMS, DRAWS, check, effect

BINARY = ("acc_final", "false_finish", "finished_pass")
BRIEF = (*BINARY, "calls", "repeats", "rep_writes", "tokens", "mean", "p50")
COUNTS = (
    "finish",
    "invalid_finish",
    "invalid",
    "coerced",
    "subtask_count",
    "subtasks_passed",
    "turns",
    "calls",
    "returned",
    "repeats",
    "rep_writes",
    "blocked",
    "switches",
    "opportunities",
    "input_tokens",
    "output_tokens",
)


def counts(row, fields):
    return all(type(row.get(k)) is int and row[k] >= 0 for k in fields)


def validate(row):
    # The collector may include the native audit's four event counters. For
    # compact rows check the known lower bounds only, without reporting guesses.
    events = ("duplicate_events", "retry_events", "event_calls", "blocked_events")
    audited = any(k in row for k in events)
    fields = (*COUNTS, "acc_task", "acc_config", "acc_final", "false_finish")
    if (
        not counts(row, fields)
        or (audited and not counts(row, events))
        or any(
            type(row.get(k)) not in (int, float)
            for k in ("inference_seconds", "elapsed", "started")
        )
        or not isinstance(row.get("historyHash"), str)
        or not re.fullmatch(r"[a-f0-9]{64}", row["historyHash"])
    ):
        raise ValueError("invalid session counts, clock or first request hash")
    check(
        row
        if audited
        else dict(
            row,
            duplicate_events=row["rep_writes"],
            retry_events=0,
            event_calls=row["rep_writes"],
            blocked_events=0,
        )
    )
    turns, stop = row["turns"], row["stop"]
    if (
        row["invalid"] != int(stop == "invalid_action")
        or max(row["acc_task"], row["acc_config"]) > 1
        or not row["subtask_count"]
        or row["input_tokens"] < turns
        or row["output_tokens"] < turns
        or stop == "output_limit"
        and row["output_tokens"] < 1024 + turns - 1
        or stop == "guard_stalled"
        and (turns == 26 or row["blocked"] < 3)
        or stop == "guard_limit"
        and not row["blocked"]
        or (audited and row["rep_writes"] != row["duplicate_events"])
        or row["repeats"] > max(0, row["calls"] - 1)
        or row["switches"] > row["opportunities"]
        or row["opportunities"] != max(0, row["calls"] - 1)
        or row["coerced"] > turns
    ):
        raise ValueError(
            f"inconsistent session {row['id']} / {row['delay']} / {row['arm']}"
        )
    row["finished_pass"] = row["finish"] * row["acc_final"]


def parse(path):
    plan = json.loads((path / "plan.json").read_bytes())
    schema = json.loads((path / "schema.json").read_bytes())
    ids = plan["task_ids"]
    if (
        not all(isinstance(s, str) and s for s in ids)
        or len(set(ids)) != len(ids)
        or not plan["assignments"]
    ):
        raise ValueError("invalid task population or empty plan")
    if (
        "data_sha256" in schema
        and "data_sha256" in plan
        and schema["data_sha256"] != plan["data_sha256"]
    ):
        raise ValueError("schema and plan use different tasks")
    reference = {}
    for r in schema["rows"]:
        i = r["index"]
        if (
            not counts(r, ("index", "calls", "rejected", "coerced"))
            or i >= len(ids)
            or i in reference
            or r["id"] != ids[i]
            or r["rejected"] + r["coerced"] > r["calls"]
        ):
            raise ValueError("invalid reference")
        reference[i] = r

    jobs = {}
    for i, first, delay in plan["assignments"]:
        if (
            type(i) is not int
            or i not in reference
            or first not in ARMS
            or type(delay) is not int
            or delay not in (0, 1)
            or (delay, i) in jobs
        ):
            raise ValueError("invalid or duplicate assignment")
        jobs[delay, i] = first

    records = {}
    sizes = {}
    with (path / "outcomes.jsonl").open("rb") as f:
        for r in map(json.loads, f):
            d, i, arm = key = r["delay"], r["index"], r["arm"]
            if (
                not counts(r, ("index", "delay"))
                or (d, i) not in jobs
                or arm not in ARMS
                or key in records
                or ids[i] != r["id"]
                or sizes.setdefault(i, r["subtask_count"]) != r["subtask_count"]
            ):
                raise ValueError("unexpected or duplicate outcome")
            validate(r)
            records[key] = r
    if len(records) != 2 * len(jobs):
        raise ValueError("incomplete pairs")

    groups = defaultdict(dict)
    for (d, i), first in sorted(jobs.items()):
        a, b = (records[d, i, arm] for arm in ARMS)
        if a["historyHash"] != b["historyHash"]:
            raise ValueError("unmatched first request")
        x, y = (a, b) if a["arm"] == first else (b, a)
        if (
            x["started"] >= y["started"]
            or x["started"] + x["elapsed"] > y["started"] + 0.01
        ):
            raise ValueError("wrong order or overlapping sessions")
        groups[d][i] = a, b
    return groups, reference


def saving(diffs):
    """Fixed-seed percentile interval on the paired mean, including singleton sets."""
    rng = Random(20261221)
    n = len(diffs)
    draws = sorted(sum(rng.choices(diffs, k=n)) / n for _ in range(DRAWS))
    return {
        "mean_saved": fmean(diffs),
        "lower": draws[DRAWS // 40 - 1],
        "upper": draws[39 * DRAWS // 40 - 1],
    }


def switch_changes(group):
    """Within-task percentage point change. One call offers no next-action choice."""
    return {
        i: 100
        * (y["switches"] / y["opportunities"] - x["switches"] / x["opportunities"])
        for i, (x, y) in group.items()
        if x["opportunities"] and y["opportunities"]
    }


def points(values):
    if not values:
        return {"n": 0}
    estimates = saving(values)
    return {"n": len(values), "mean_pp": estimates.pop("mean_saved"), **estimates}


def totals(rows):
    out = {k: sum(r[k] for r in rows) for k in (*BINARY, *COUNTS)}
    seconds = [r["elapsed"] for r in rows]
    return {
        **out,
        "tokens": out["input_tokens"] + out["output_tokens"],
        "switch_rate": out["switches"] / out["opportunities"]
        if out["opportunities"]
        else None,
        "mean": fmean(seconds),
        "p50": median(seconds),
        "stops": dict(Counter(r["stop"] for r in rows)),
    }


def compare(pairs, *, brief=False):
    if not pairs:
        return {"n": 0}
    a, b = zip(*pairs, strict=True)
    table = {"n": len(pairs)}
    for arm, rows in zip(ARMS, (a, b), strict=True):
        data = totals(rows)
        table[arm] = {k: data[k] for k in BRIEF} if brief else data
    if brief:
        return table
    table["binary"] = {
        k: {
            **effect(a, b, k),
            "both": sum(x[k] == y[k] == 1 for x, y in pairs),
            "neither": sum(x[k] == y[k] == 0 for x, y in pairs),
        }
        for k in BINARY
    }
    table["paired"] = {
        k: saving([x[k] - y[k] for x, y in pairs])
        for k in ("elapsed", "calls", "repeats", "turns")
    }
    return table


def summary(path):
    groups, reference = parse(path)
    result = {}
    for d, group in groups.items():
        pairs = list(group.values())
        result[str(d)] = {
            "all": compare(pairs),
            "switch_change_pp": points(list(switch_changes(group).values())),
            "both_pass": compare(
                [(a, b) for a, b in pairs if a["acc_final"] and b["acc_final"]],
                brief=True,
            ),
            "both_finished": compare(
                [(a, b) for a, b in pairs if a["finish"] and b["finish"]],
                brief=True,
            ),
            "reference_clean": compare(
                [pair for i, pair in group.items() if not reference[i]["rejected"]],
                brief=True,
            ),
        }
    if len(groups) == 2:
        delayed, instant = switch_changes(groups[1]), switch_changes(groups[0])
        result["switch_interaction_pp"] = points(
            [delayed[i] - instant[i] for i in sorted(delayed.keys() & instant.keys())]
        )
        common = sorted(groups[1].keys() & groups[0].keys())
        for k in ("calls", "repeats", "turns"):
            changes = []
            for i in common:
                b1, c1 = groups[1][i]
                b0, c0 = groups[0][i]
                changes.append((b1[k] - c1[k]) - (b0[k] - c0[k]))
            if changes:
                result[k + "_interaction"] = {"n": len(changes), **saving(changes)}
    return result


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("path", type=Path)
    print(json.dumps(summary(cli.parse_args().path), indent=2, allow_nan=False))
