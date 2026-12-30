"""Recompute the full paired report and reconcile the Pi tape with vLLM offline.

Run with Python's standard library. The separate Pi validator produces
validation.json. This check compares its counts against the recorded dispatches.
"""

import gzip
import json
import math
import re
import sys
from collections import Counter, defaultdict
from itertools import accumulate, pairwise
from pathlib import Path
from random import Random

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parents[2] / "eval"))

from eryx_evidence import counters, server_info
from pi_asynctool_report import ARMS, summary


def read(name):
    return json.loads((HERE / name).read_bytes())


def check(ok, reason):
    if not ok:
        raise ValueError(reason)


def verify_plan(plan, schema):
    ids, rows = plan["task_ids"], schema["rows"]
    check(
        plan["revision"] == schema["source"]
        and plan["data_sha256"] == schema["data_sha256"]
        and plan["pi"] == schema["pi_ai_version"] == "1.10.0"
        and plan["model"] == "Qwen/Qwen4-35B-A3B"
        and plan["seed"] == 20261228
        and plan["policy_version"] == 3
        and plan["max_turns"] == 26
        and plan["hash_seed"] == 10
        and plan["simulator_seed"] == 42
        and type(plan["clients"]) is int
        and plan["clients"] > 0
        and plan["generation"]
        == {
            "temperature": 0,
            "seed": 20261218,
            "max_tokens": 1024,
            "stream": True,
            "chat_template_kwargs": {"enable_thinking": False},
            "tool_choice": "required",
            "parallel_tool_calls": False,
        }
        and len(rows) == schema["tasks"] == len(ids) == len(set(ids)) == 712,
        "different population, versions or settings",
    )
    for field in ("calls", "rejected", "coerced"):
        check(sum(r[field] for r in rows) == schema[field], "reference " + field)
    for field, key in (
        ("rejected", "tasks_with_rejections"),
        ("coerced", "tasks_with_coercions"),
    ):
        check(sum(r[field] > 0 for r in rows) == schema[key], key)
    check(
        sum(r["rejected"] == r["coerced"] == 0 for r in rows)
        == schema["tasks_unchanged"],
        "reference changes",
    )

    # In this corpus each subtask ID is domain_number. Recreate the seeded
    # stratified permutation independently of the frozen assignment order.
    groups = defaultdict(list)
    for i, task in enumerate(ids):
        parts = task.split("#")
        groups[len(parts), len({p.rsplit("_", 1)[0] for p in parts}) > 1].append(i)
    rng = Random(plan["seed"])
    order, strata = [], []
    for (n, cross), indices in sorted(groups.items()):
        size = len(indices)
        order.extend(rng.sample(indices, size))
        strata.append(
            {"subtasks": n, "cross_domain": cross, "population": size, "selected": size}
        )
    rng.shuffle(order)
    expected = [
        [i, ARMS[(j + 1 - d) % 2], d] for d in (1, 0) for j, i in enumerate(order)
    ]
    check(
        plan["strata"] == strata and plan["assignments"] == expected,
        "strata, delay or first arm",
    )


def canonical(value):
    return json.dumps(value, sort_keys=True, allow_nan=False)


def submissions(row, turns, blocked, totals=None):
    """Return one session's in-flight repeats, optionally accumulating Pi counts."""
    if totals is None:
        totals = Counter()
    key = row["index"], row["arm"], row["delay"]
    ids = row["id"].split("#")
    check(
        len(turns) == row["turns"]
        and len(ids) == row["subtask_count"]
        and len(blocked) == row["blocked"]
        and all(type(i) is int and 0 <= i < len(turns) for i in blocked)
        and blocked == sorted(set(blocked))
        and turns[0]["historyHash"] == row["historyHash"]
        and sum(t["input"] for t in turns) == row["input_tokens"]
        and sum(t["output"] for t in turns) == row["output_tokens"]
        and math.isclose(sum(t["seconds"] for t in turns), row["inference_seconds"])
        and row["invalid_finish"]
        == int(
            not row["finish"] and any(c["name"] == "finish" for c in turns[-1]["raw"])
        ),
        f"Pi usage, blocks or terminal decision for {key}",
    )
    calls = []
    coerced = streak = 0
    stop = None
    totals["sessions"] += 1
    totals["turns"] += len(turns)
    for i, t in enumerate(turns):
        name, args, raw = t["name"], t["args"], t["raw"]
        check(
            stop is None
            and all(
                re.fullmatch("[a-f0-9]{64}", t[k])
                for k in ("requestHash", "historyHash", "messageHash")
            )
            and (t["historyHash"] == t["requestHash"]) == (row["arm"] == "baseline")
            and (
                not i
                or (turns[i - 1]["historyHash"] == t["historyHash"])
                == (i - 1 in blocked)
            )
            and t["stop"] in ("toolUse", "stop", "length")
            and type(t["input"]) is type(t["output"]) is int
            and t["input"] > 0
            and 0 < t["output"] <= 1024
            and t["cached"] == 0
            and 0 < t["seconds"] < math.inf,
            f"Pi history, usage or extra decision for {key} turn {i}",
        )
        if name is None:
            check(args is None and i not in blocked, f"invalid dispatch for {key}")
            if t["stop"] == "length":
                check(t["output"] == 1024, f"unexpected truncation for {key}")
                totals["truncated"] += 1
                stop = "output_limit"
            else:
                totals[("no_call", "single", "multiple")[min(len(raw), 2)]] += 1
                stop = "invalid_action"
            continue

        check(
            t["stop"] != "length"
            and len(raw) == 1
            and raw[0]["name"] == name
            and isinstance(args, dict),
            f"ambiguous dispatch for {key}",
        )
        totals["dispatched"] += 1
        coerced += canonical(args) != canonical(raw[0]["arguments"])
        if name == "finish":
            check(
                args == {"content": "ALL COMPLETED"} and i not in blocked,
                f"invalid finish for {key}",
            )
            totals["finish_dispatched"] += 1
            stop = "all_completed"
            continue
        check(args["task_id"] in ids, f"wrong subtask for {key}")
        # The Python adapter forbids the host-write parameter even when null.
        if name == "integer_list_to_string" and "file_path" in args:
            check(i not in blocked, f"host path counted as veto for {key}")
            totals["host_path"] += 1
            stop = "invalid_action"
        elif i in blocked:
            check(
                row["arm"] == "streampilot" and (name, args) in calls,
                f"invalid veto for {key}",
            )
            streak += 1
            if i == 25:
                stop = "guard_limit"
            elif streak == 3:
                stop = "guard_stalled"
            else:
                check(i + 1 < len(turns), f"missing turn after veto for {key}")
        else:
            calls.append((name, args))
            streak = 0

    keys = list(map(canonical, calls))
    totals["coerced"] += coerced
    check(
        (stop or "turn_limit") == row["stop"]
        and len(calls) == row["calls"]
        and coerced == row["coerced"]
        and sum(a["task_id"] != b["task_id"] for (_, a), (_, b) in pairwise(calls))
        == row["switches"]
        and len(keys) - len(set(keys)) == row["repeats"],
        f"submissions or stop for {key}",
    )
    # Delay 1 leaves exactly the previous submission outstanding. A veto
    # consumes a model turn but does not advance the simulator's clock.
    return sum(a == b for a, b in pairwise(keys)) if row["delay"] else 0


def sessions(rows):
    """Yield (outcome, Pi turns, veto indices) in outcomes.jsonl order."""
    with (
        gzip.open(HERE / "turns.jsonl.gz") as events,
        (HERE / "blocks.jsonl").open("rb") as blocks,
    ):
        for row, (key, turns), (label, vetoes) in zip(
            rows, map(json.loads, events), map(json.loads, blocks), strict=True
        ):
            check(
                key == label == [row["index"], row["arm"], row["delay"]],
                "misaligned tape",
            )
            yield row, turns, vetoes


def verify_usage(rows, validation, report):
    pending = {arm: {"repeats": 0, "tasks": 0} for arm in ARMS}
    rejected_tasks = {r["index"] for r in read("schema.json")["rows"] if r["rejected"]}
    counts = defaultdict(Counter)
    first, histories = {}, {}
    for row, turns, vetoes in sessions(rows):
        i, arm, delay = row["index"], row["arm"], row["delay"]
        group = counts[str(delay), arm]
        adjacent = submissions(row, turns, vetoes, group)
        last = turns[-1]
        if (
            i in rejected_tasks
            and last["name"] is None
            and last["stop"] != "length"
            and len(last["raw"]) == 1
        ):
            # Only the Pi validator has the catalog to distinguish unknown tools.
            group["single_on_reference_tasks"] += 1
        pending[arm]["repeats"] += adjacent
        pending[arm]["tasks"] += int(adjacent > 0)
        start = turns[0]
        initial = start["requestHash"], start["messageHash"], start["input"]
        check(
            histories.setdefault(i, start["historyHash"]) == start["historyHash"]
            and first.setdefault((i, arm), initial) == initial,
            f"unmatched first input for {i} / {arm} / {delay}",
        )

    protected = {d: {} for d in ("1", "0")}
    for (d, arm), c in counts.items():
        measured = report[d]["all"][arm]
        audit = validation[d][arm]
        protected[d][arm] = c["host_path"]
        check(
            all(type(n) is int and n >= 0 for n in audit.values())
            and all(
                audit[k] == c[k]
                for k in (
                    "sessions",
                    "turns",
                    "dispatched",
                    "coerced",
                    "finish_dispatched",
                    "multiple",
                    "no_call",
                    "truncated",
                )
            )
            and audit["rejected"] + audit["unknown"] == c["single"]
            and 0
            <= c["single_on_reference_tasks"] - audit["rejected_on_reference_tasks"]
            <= audit["unknown"]
            and audit["rejected_same_call"]
            <= audit["rejected_same_tool"]
            <= audit["rejected_on_reference_tasks"]
            <= audit["rejected"]
            and c["dispatched"]
            == measured["calls"]
            + measured["blocked"]
            + measured["finish"]
            + c["host_path"]
            and measured["invalid"]
            == c["single"] + c["no_call"] + c["multiple"] + c["host_path"],
            f"Pi validation or Python protection for {d} / {arm}",
        )
    return {
        "repeated_while_pending": pending,
        "host_path_rejections": sum(c["host_path"] for c in counts.values()),
        "host_path_rejections_by_group": protected,
    }


def service(rows, plan):
    with gzip.open(HERE / "server.jsonl.gz") as service:
        info = server_info(json.loads(next(service)))
        samples = list(map(json.loads, service))
    valid = [s for s in samples if "unavailable" not in s]
    result = counters(
        valid,
        {
            "requests": sum(r["turns"] for r in rows),
            "incomplete": 0,
            "input": sum(r["input_tokens"] for r in rows),
            "output": sum(r["output_tokens"] for r in rows),
        },
    )
    # Intervals are half open. At a tie, release the finished client first.
    boundaries = sorted(
        (t, delta)
        for r in rows
        for t, delta in ((r["started"], 1), (r["started"] + r["elapsed"], -1))
    )
    peak = max(accumulate(delta for _, delta in boundaries))
    start, end = boundaries[0][0], boundaries[-1][0]
    check(
        valid[0]["t"] <= start < end <= valid[-1]["t"]
        and peak <= plan["clients"]
        and result["peak"] <= plan["clients"]
        and result["prefix_hits"] == result["preemptions"] == 0
        and info["model"] == plan["model"],
        "sampling window, concurrency, cache, preemption or model",
    )
    return {
        **info,
        **result,
        "unavailable": len(samples) - len(valid),
        "sessions": len(rows),
        "client_peak": peak,
        "client_seconds": end - start,
    }


def verify():
    plan = read("plan.json")
    verify_plan(plan, read("schema.json"))
    report = summary(HERE)
    check(report == read("summary.json"), "paired report changed")
    for d in ("1", "0"):
        check(
            report[d]["all"]["n"] == 712
            and all(report[d]["all"][arm]["subtask_count"] == 1884 for arm in ARMS),
            "wrong study size",
        )
    outcomes = list(
        map(json.loads, (HERE / "outcomes.jsonl").read_bytes().splitlines())
    )
    check(len(outcomes) == 2848, "wrong session count")
    return {
        **service(outcomes, plan),
        **verify_usage(outcomes, read("validation.json"), report),
    }


if __name__ == "__main__":
    print(json.dumps(verify(), indent=2, allow_nan=False))
