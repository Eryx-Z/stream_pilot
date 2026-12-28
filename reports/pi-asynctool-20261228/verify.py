"""Recompute the paired scores, match Pi decisions to usage, and reconcile vLLM."""

import gzip
import json
import math
import sys
from collections import Counter
from itertools import pairwise
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parents[1] / "eval"))

from eryx_evidence import counters, server_info
from pi_asynctool_report import ARMS, summary


def read(name):
    return json.loads((HERE / name).read_bytes())


def check(ok, reason):
    if not ok:
        raise ValueError(reason)


def verify_plan(plan):
    sample = read("sample.json")
    schema = read("schema.json")
    check(
        plan["revision"] == schema["source"] == sample["source"]
        and plan["data_sha256"] == schema["data_sha256"] == sample["source_sha256"]
        and plan["pi"] == schema["pi_ai_version"] == "1.10.0"
        and plan["strata"] == sample["strata"]
        and plan["seed"] == sample["seed"] == 20261228
        and len(sample["task_ids"]) == sample["task_count"] == 48,
        "different samples or versions",
    )
    ids = plan["task_ids"]
    expected = [
        [ids.index(task), ARMS[(j + 1 - d) % 2], d]
        for d in (1, 0)
        for j, task in enumerate(sample["task_ids"])
    ]
    check(plan["assignments"] == expected, "crossed conditions or first arm")
    rows = schema["rows"]
    check(len(rows) == schema["tasks"] == len(ids) == 712, "reference population")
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
    controls = read("controls.json")
    conditions = [(d, m) for d in (0, 1) for m in ("negative", "reference")]
    for r, (d, mode) in zip(controls, conditions, strict=True):
        check(
            r["input_sha256"] == sample["input_sha256"]
            and r["source"] == plan["revision"]
            and (r["delay"], r["mode"]) == (d, mode)
            and r["offline"]
            and r["model"] is None
            and r["passed"] == 48 * int(mode == "reference")
            and r["subtasks_passed"] == 127 * int(mode == "reference")
            and (r["task_count"], r["subtask_count"]) == (48, 127),
            "offline control",
        )


def verify_usage(rows, validation, report):
    pending = {arm: {"repeats": 0, "tasks": 0} for arm in ARMS}
    dispatched, protected = Counter(), Counter()
    with gzip.open(HERE / "turns.jsonl.gz") as events:
        for row, (key, turns) in zip(rows, map(json.loads, events), strict=True):
            check(
                key == [row["index"], row["arm"], row["delay"]]
                and len(turns) == row["turns"]
                and turns[0]["historyHash"] == row["historyHash"]
                and sum(t["input"] for t in turns) == row["input_tokens"]
                and sum(t["output"] for t in turns) == row["output_tokens"]
                and math.isclose(
                    sum(t["seconds"] for t in turns), row["inference_seconds"]
                )
                and all(
                    (t["historyHash"] == t["requestHash"]) == (row["arm"] == "baseline")
                    and t["input"] > 0
                    and 0 < t["output"] <= 1024
                    and t["cached"] == 0
                    and t["seconds"] > 0
                    for t in turns
                ),
                f"Pi usage or turn mismatch for {key}",
            )
            group = str(row["delay"]), row["arm"]
            dispatched[group] += sum(t["name"] is not None for t in turns)
            if row["invalid"] and turns[-1]["name"] is not None:
                # The shared adapter prohibits this optional host path even
                # when Pi validated it as a nullable field. No tool was run.
                check(
                    row["index"] == 683
                    and turns[-1]["name"] == "integer_list_to_string"
                    and turns[-1]["args"]["file_path"] is None,
                    "unexplained post-validation rejection",
                )
                protected[group] += 1
            if row["delay"] == 1:
                # With no veto in this cohort, the first N decisions are exactly
                # the N submissions. The last of them still awaits its receipt.
                check(row["blocked"] == 0, "cannot infer submissions after veto")
                calls = [(t["name"], t["args"]) for t in turns[: row["calls"]]]
                check(
                    all(name and name != "finish" for name, _ in calls),
                    "not a submission",
                )
                check(
                    sum(
                        a["task_id"] != b["task_id"]
                        for (_, a), (_, b) in pairwise(calls)
                    )
                    == row["switches"],
                    "wrong subtask switch count",
                )
                keys = [json.dumps(c, sort_keys=True) for c in calls]
                check(
                    len(keys) - len(set(keys)) == row["repeats"], "wrong repeat count"
                )
                adjacent = sum(a == b for a, b in pairwise(keys))
                pending[row["arm"]]["repeats"] += adjacent
                pending[row["arm"]]["tasks"] += int(adjacent > 0)
    for (d, arm), n in dispatched.items():
        measured = report[d]["all"][arm]
        audit = validation[d][arm]
        rejected = protected[d, arm]
        check(
            n == audit["dispatched"]
            and n - rejected
            == measured["calls"] + measured["blocked"] + measured["finish"]
            and measured["invalid"] == audit["rejected"] + rejected,
            "Pi dispatch or host-write protection",
        )
    with gzip.open(HERE / "server.jsonl.gz") as service:
        info = server_info(json.loads(next(service)))
        samples = list(map(json.loads, service))
    check(
        all(
            samples[0]["t"]
            <= r["started"]
            < r["started"] + r["elapsed"]
            <= samples[-1]["t"]
            for r in rows
        ),
        "session outside sampling window",
    )
    usage = {
        "requests": sum(r["turns"] for r in rows),
        "incomplete": 0,
        "input": sum(r["input_tokens"] for r in rows),
        "output": sum(r["output_tokens"] for r in rows),
    }
    valid = [s for s in samples if "unavailable" not in s]
    result = counters(valid, usage)
    check(
        result["prefix_hits"] == result["preemptions"] == 0, "cache hits or preemption"
    )
    return {
        **info,
        **result,
        "unavailable": len(samples) - len(valid),
        "repeated_while_pending": pending,
        "host_path_rejections": sum(protected.values()),
    }


if __name__ == "__main__":
    plan = read("plan.json")
    verify_plan(plan)
    report = summary(HERE)
    check(report == read("summary.json"), "paired report changed")
    validation = read("validation.json")
    for d in ("1", "0"):
        for arm in ARMS:
            measured = report[d]["all"][arm]
            audit = validation[d][arm]
            check(measured["subtask_count"] == 127, "wrong task mix")
            check(
                audit["sessions"] == 48
                and audit["turns"] == measured["turns"]
                and audit["coerced"] == measured["coerced"]
                and audit["finish_dispatched"] == measured["finish"]
                and audit["turns"]
                == sum(
                    audit[k]
                    for k in (
                        "dispatched",
                        "rejected",
                        "unknown",
                        "no_call",
                        "multiple",
                        "truncated",
                    )
                )
                and 0
                <= audit["rejected_same_call"]
                <= audit["rejected_same_tool"]
                <= audit["rejected_on_reference_tasks"]
                <= audit["rejected"]
                <= measured["invalid"],
                "inconsistent Pi validation summary",
            )
    outcomes = list(
        map(json.loads, (HERE / "outcomes.jsonl").read_bytes().splitlines())
    )
    evidence = verify_usage(outcomes, validation, report)
    check(evidence == read("evidence.json"), "service or decision evidence changed")
    check(
        evidence["model"] == plan["model"] and evidence["peak"] <= plan["clients"],
        "model or concurrency",
    )
    print(json.dumps(evidence, indent=2))
