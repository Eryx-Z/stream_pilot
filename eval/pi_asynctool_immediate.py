"""Diagnose discordant immediate-receipt pairs offline using the pinned references."""

import argparse
import gzip
import json
from collections import Counter, defaultdict
from hashlib import sha256
from pathlib import Path

from streampilot_benchmarks.asynctool.agent import reference_steps

if __package__:
    from .pi_asynctool_report import ARMS, parse
else:
    from pi_asynctool_report import ARMS, parse


def gap(expected, actual):
    """Match within one subtask. Preserve multiplicity and allow extra calls."""
    missing = Counter(k for k, _ in expected) - Counter(k for k, _ in actual)
    if missing:
        return "missing", list(missing.elements())
    remaining = list(actual)
    for action in expected:
        if action not in remaining:
            return "arguments", [action[0]]
        remaining.remove(action)
    sequence = iter(actual)
    for action in expected:
        if action not in sequence:
            return "order", [action[0]]
    return None


def inspect(row, turns, task):
    if (
        row["id"] != task["id"]
        or row["blocked"]
        or row["delay"] != 0
        or row["turns"] != len(turns)
        or row["returned"] != row["calls"]
        or row["historyHash"] != turns[0]["historyHash"]
    ):
        raise ValueError("unexpected tape or dispatch")
    runs = defaultdict(list)
    for turn in turns[: row["calls"]]:
        args = dict(turn["args"])
        runs[args.pop("task_id")].append((turn["name"], args))
    gaps = {}
    for part in task["raw_data"]:
        expected = [(s["func_name"], s["params"]) for s in reference_steps(part)]
        mismatch = gap(expected, runs[part["id"]])
        if mismatch:
            category, tools = mismatch
            gaps[part["id"]] = {"kind": category, "tools": tools}
    if bool(row["acc_task"]) != (not gaps):
        raise ValueError(f"coverage disagrees for {row['index']}, {row['arm']}")
    return gaps


def failure(row, gaps):
    if row["invalid"]:
        return "invalid"
    kinds = {g["kind"] for g in gaps.values()}
    return next((k for k in ("missing", "arguments", "order") if k in kinds), "state")


def group(baseline, pilot):
    if baseline and pilot:
        return "both"
    if baseline or pilot:
        return "baseline_only" if baseline else "pilot_only"
    return "neither"


def divergence(baseline, pilot):
    """First unequal Pi decision, counting only switches from the same prior call."""
    for turn, (b, c) in enumerate(zip(baseline, pilot)):
        if b == c:
            continue
        switched = False
        if turn:
            previous = (baseline[turn - 1][1] or {}).get("task_id")
            left, right = ((args or {}).get("task_id") for _, args in (b, c))
            switched = bool(previous and right and left == previous != right)
        return turn + 1, switched
    if len(baseline) != len(pilot):
        return min(len(baseline), len(pilot)) + 1, False
    return None, False


def preferred_before(task, actions, turn):
    """Reconstruct v3's first ready task when no call is pending or blocked."""
    last = {part["id"]: 0 for part in task["raw_data"]}
    for n, (_, args) in enumerate(actions[: turn - 1], 1):
        last[args["task_id"]] = n
    return min(last, key=last.__getitem__)


def diagnose(folder, data):
    raw = data.read_bytes()
    plan = json.loads((folder / "plan.json").read_bytes())
    if plan["policy_version"] != 3:
        raise ValueError("expected scheduling policy v3")
    if sha256(raw).hexdigest() != plan["data_sha256"]:
        raise ValueError("wrong reference data")
    tasks = json.loads(raw)
    pairs = parse(folder)[0][0]
    if set(pairs) != set(range(len(tasks))):
        raise ValueError("incomplete immediate-receipt cohort")
    gaps, actions = {}, {}
    with gzip.open(folder / "turns.jsonl.gz") as tape:
        for (i, arm, delay), turns in map(json.loads, tape):
            if delay:
                continue
            if (i, arm) in gaps:
                raise ValueError("duplicate session")
            row = pairs[i][ARMS.index(arm)]
            gaps[i, arm] = inspect(row, turns, tasks[i])
            actions[i, arm] = [(t["name"], t["args"]) for t in turns]

    lost = {a: Counter() for a in ARMS}
    checks = {k: Counter() for k in ("acc_task", "acc_config", "acc_final")}
    paired = defaultdict(Counter)
    finished_gaps = Counter()
    cases = []
    for i, (b, c) in sorted(pairs.items()):
        for field, counts in checks.items():
            counts[group(b[field], c[field])] += 1
        if b["finish"] and c["finish"]:
            missing = [
                any(g["kind"] == "missing" for g in gaps[i, a].values()) for a in ARMS
            ]
            finished_gaps[group(*missing)] += 1
        stats = paired[group(b["acc_final"], c["acc_final"])]
        stats["n"] += 1
        stats["more_switches"] += c["switches"] > b["switches"]
        turn, switched = divergence(*(actions[i, a] for a in ARMS))
        stats["different_first_decision"] += turn == 1
        stats["only_pilot_switched_at_divergence"] += switched
        preferred = None
        if switched:
            pilot = actions[i, ARMS[1]]
            preferred = preferred_before(tasks[i], pilot, turn)
            stats["switched_to_first_preference"] += (
                pilot[turn - 1][1]["task_id"] == preferred
            )
        if b["acc_final"] == c["acc_final"]:
            continue
        row = c if b["acc_final"] else b
        arm = row["arm"]
        issues = gaps[i, arm]
        kind = failure(row, issues)
        lost[arm][kind] += 1
        stats["false_finish"] += row["false_finish"]
        stats["state_matches"] += row["acc_config"]
        stats["one_subtask_failed"] += (
            row["subtask_count"] - row["subtasks_passed"] == 1
        )
        cases.append(
            {
                "index": i,
                "id": row["id"],
                "loser": arm,
                "category": kind,
                "gaps": issues,
                "state_matches": bool(row["acc_config"]),
                "stop": row["stop"],
                "first_different_turn": turn,
                "only_pilot_switched_at_divergence": switched,
                "first_preference_if_switched": preferred,
                "switches": {x["arm"]: x["switches"] for x in (b, c)},
            }
        )
    return {
        "checks": checks,
        "failures_when_other_passed": lost,
        "paired": paired,
        "missing_when_both_finished": finished_gaps,
        "cases": cases,
    }


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("folder", type=Path)
    cli.add_argument(
        "--data",
        type=Path,
        default=Path("runs/benchmarks/asynctool/AsyncTool/data/bench/712/bench.json"),
    )
    args = cli.parse_args()
    print(json.dumps(diagnose(args.folder, args.data), indent=2))
