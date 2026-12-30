"""Audit accepted calls and task outcomes separately from rejected proposals."""

import argparse
import csv
import json
import sys
from collections import Counter
from copy import deepcopy
from dataclasses import dataclass
from functools import partial
from pathlib import Path

from diagnose_pilot import WRITES, match, read
from replay_guard import BASE, DATA, PILOT, ROOT, SOURCE, run, sources
from streampilot_benchmarks._json import digest
from streampilot_benchmarks.asynctool._v2 import targets
from streampilot_benchmarks.asynctool.agent import reference_steps
from streampilot_benchmarks.asynctool.compare import _load
from streampilot_benchmarks.asynctool.guard import _EVENTS, failed
from streampilot_benchmarks.asynctool.policy import POLICY_VERSION
from streampilot_benchmarks.benchmarks import verify_source

RUN = ROOT / "sp-guard-20261219"
CURRENT = ROOT / "sp-v3-online-20261219"


def upstream():
    verify_source("asynctool", SOURCE)
    sys.dont_write_bytecode = True
    sys.path.insert(0, str(SOURCE / "AsyncTool"))
    from constants.executer_config import EXECUTER_CONFIG_MAPPING
    from eval.utils_check import check_class_instance

    return EXECUTER_CONFIG_MAPPING, check_class_instance


@dataclass(frozen=True)
class Outcome:
    extra: int = 0
    damaged: bool = False
    isolated_extra: int = 0
    isolated_damaged: bool = False
    disagreement: bool = False


def inspect_subtask(checks, raw, score, steps, texts) -> Outcome:
    """The initial state and reference are available only to this offline audit."""
    classes, check = checks
    (name,) = raw["involved_classes"]
    reference = reference_steps(raw)
    if reference_steps({"id": raw["id"], "ground_truth": texts}) != steps:
        raise ValueError("action text drift")
    covered, end = match(reference, steps)
    if (covered == len(reference)) != score["check_execute_result"]["valid"]:
        raise ValueError("coverage drift")
    if covered != len(reference):
        return Outcome()

    def official(prefix):
        # The scorer passes one config to both handlers. Start each comparison
        # fresh, but preserve that sharing within the upstream call.
        result = check(
            name, deepcopy(raw["initial_config"]), raw["ground_truth"], prefix
        )
        if "error" in result:
            raise ValueError(f"state check failed for {raw['id']}")
        return result["valid"]

    def isolated(prefix):
        handler = classes[name].executer_handler(
            prefix, deepcopy(raw["initial_config"])
        )
        handler._execute_funcs(prefix)
        return handler.class_instance

    def extra(passed):
        for stop in range(end, len(steps)):
            if passed(texts[:stop]):
                return len(steps) - stop
        return 0

    valid = official(texts)
    if valid != score["check_class_instance"]["valid"]:
        raise ValueError(f"upstream state drift for {raw['id']}")
    after = extra(official)
    expected = isolated(raw["ground_truth"])
    independent = isolated(texts) == expected
    independent_after = extra(lambda prefix: isolated(prefix) == expected)
    return Outcome(
        after,
        bool(after and not valid),
        independent_after,
        bool(independent_after and not independent),
        independent != valid,
    )


def event_repeats(calls, replies, delay):
    """Use actual submissions and the receipts available before each submission."""
    kinds = {}
    for index, action in enumerate(calls):
        if action["func_name"] not in _EVENTS:
            continue
        prior = [i for i in range(index) if calls[i] == action]
        if not prior:
            continue
        if prior[-1] + delay >= index:
            kinds[index] = "pending"
        elif all(failed(replies[i]) for i in prior):
            kinds[index] = "retry"
        else:
            kinds[index] = "returned"
    return kinds


def schedule_counts(entries, calls):
    """A failed final submission can reopen, so compare at the time of dispatch."""
    closed, finishing = set(), set()
    submitted = 0
    for turn in entries:
        closed.update(turn.get("closed", ()))
        finishing.update(turn.get("finishing", ()))
        if "guard" in turn or submitted == len(calls):
            continue
        task = calls[submitted]["id"]
        if task in turn.get("closed", ()) or task in turn.get("finishing", ()):
            raise ValueError("submitted a call to a closed or finishing task")
        submitted += 1
    if entries and submitted != len(calls):
        raise ValueError("schedule does not cover submitted calls")
    return len(closed), len(finishing), len(closed | finishing)


def inspect(checks, row, simple, valid, scores, delay):
    calls = [json.loads(reply) for reply in simple["result"][: row["calls"]]]
    grouped = {
        key: values
        for block in valid["valid_data"]["current_model_response_extract"]
        for key, values in block.items()
    }
    receipts = [
        tool["response"]
        for message in simple["interaction_log"]["inference_data"][2:]
        if message["role"] == "user"
        for tool in json.loads("[" + message["content"] + "]")
        if "id" in tool
    ]
    events = event_repeats(calls, receipts, delay)
    kinds = Counter(events.values())
    duplicates = [i for i in events if calls[i]["func_name"] in WRITES]
    entries = simple["interaction_log"].get("streampilot", [])
    closed, finishing, locked = schedule_counts(entries, calls)
    vetoes = [t["guard"] for t in entries if "guard" in t]
    reasons = Counter(v["reason"] for v in vetoes)
    skipped = [v for v in vetoes if v["decision"] == "skip"]
    if len(simple["result"]) + len(skipped) != row["turns"]:
        raise ValueError("unaccounted model turn")
    guarded_tools = Counter(json.loads(v["proposal"])["func_name"] for v in vetoes)
    damaged, independent_damage, differences = [], [], []
    post = after_count = stateful = post_events = independent_post = 0
    recognized = recognized_post = 0
    for raw, score in zip(valid["raw_data"], scores, strict=True):
        steps = [c for c in calls if c["id"] == raw["id"]]
        result = inspect_subtask(checks, raw, score, steps, grouped.get(raw["id"], []))
        # Frozen v2 coverage metric, even on baseline and newer trajectories.
        if targets(raw["question"]):
            recognized += 1
            recognized_post += bool(result.extra)
        if result.extra:
            post += 1
            after_count += result.extra
            stateful += bool(raw["initial_config"])
            post_events += sum(
                s["func_name"] in _EVENTS for s in steps[-result.extra :]
            )
        independent_post += bool(result.isolated_extra)
        if result.damaged:
            damaged.append(raw["id"])
        if result.isolated_damaged:
            independent_damage.append(raw["id"])
        if result.disagreement:
            differences.append(raw["id"])
    return {
        "passed": row["acc_final"],
        "subtasks": row["subtask_count"],
        "subtasks_passed": row["subtasks_passed"],
        "turns": row["turns"],
        "calls": row["calls"],
        "input_tokens": row["input_tokens"],
        "output_tokens": row["output_tokens"],
        "repeated_calls": sum(len(v) - len(set(v)) for v in grouped.values()),
        "event_calls": sum(c["func_name"] in _EVENTS for c in calls),
        "duplicate_events": len(events),
        "pending_events": kinds["pending"],
        "returned_events": kinds["returned"],
        "retry_events": kinds["retry"],
        "writes": sum(c["func_name"] in WRITES for c in calls),
        "duplicate_writes": len(duplicates),
        "pending_duplicates": sum(events[i] == "pending" for i in duplicates),
        "retry_writes": sum(events[i] == "retry" for i in duplicates),
        "tasks_with_duplicate_writes": int(bool(duplicates)),
        "ever_passed": row["subtasks_passed"] + len(damaged),
        "continued_subtasks": post,
        "continued_stateful": stateful,
        "post_success_calls": after_count,
        "post_success_events": post_events,
        "damaged_subtasks": len(damaged),
        "tasks_with_damage": int(bool(damaged)),
        "isolated_continued": independent_post,
        "isolated_damaged": len(independent_damage),
        "isolated_disagreements": len(differences),
        "recognizable_requests": recognized,
        "recognizable_continued": recognized_post,
        "observed_closed": closed,
        "observed_finishing": finishing,
        "observed_either": locked,
        "blocked_proposals": len(vetoes),
        "blocked_four_writes": sum(guarded_tools[k] for k in WRITES),
        "tasks_with_block": int(bool(vetoes)),
        "blocked_pending": reasons["pending_write"],
        "blocked_returned": reasons["repeated_write"],
        "blocked_closed": reasons["completed_task"],
        "blocked_finishing": reasons["final_pending"],
        "model_turns_skipped_dispatch": len(skipped),
        "stop": row["stop"],
        "damaged_ids": "|".join(damaged),
        "isolated_damaged_ids": "|".join(independent_damage),
        "isolated_disagreement_ids": "|".join(differences),
    }


def measure(folder, rows, checks, delay):
    scores = {
        s["id"]: s["sub_task"]
        for group in read(folder / "process_list.json")
        for s in group
    }
    (path,) = folder.glob("*/result_valid.json")
    result = {}
    for row, simple, item in zip(
        rows,
        read(path.with_name("result_simple.json"))["items"],
        read(path)["items"],
        strict=True,
    ):
        key = row["id"]
        if key in result or key != simple["id"] or key != item["id"]:
            raise ValueError("task order changed")
        result[key] = inspect(checks, row, simple, item["valid"], scores[key], delay)
    return result


def audit(folders, label, checks, delay):
    result = {}
    for folder in folders:
        settings, rows, totals = _load(folder, delay, require_trace=True)
        version = (
            settings.get("policy_version", 1)
            if settings["policy"] == "streampilot"
            else 0
        )
        if version != label or result.keys() & rows.keys():
            raise ValueError("wrong policy version or duplicate task")
        result.update(measure(folder, rows.values(), checks, delay))
        if sum(result[k]["repeated_calls"] for k in rows) != totals["repeated_calls"]:
            raise ValueError("duplicate call counts disagree")
    return result


def summarize(data, ids):
    keys = [k for k, v in data[ids[0]].items() if isinstance(v, int)]
    return {
        "tasks": len(ids),
        **{k: sum(data[i][k] for i in ids) for k in keys},
        "stops": dict(Counter(data[i]["stop"] for i in ids)),
    }


def compare(a, b, ids):
    return {
        "gained": [i for i in ids if a[i]["passed"] < b[i]["passed"]],
        "lost": [i for i in ids if a[i]["passed"] > b[i]["passed"]],
        "new_damage": [
            i for i in ids if not a[i]["damaged_subtasks"] and b[i]["damaged_subtasks"]
        ],
        "new_duplicates": [
            i for i in ids if not a[i]["duplicate_writes"] and b[i]["duplicate_writes"]
        ],
    }


def shards(root, delay):
    return [
        root / "async" / key
        for _, key in sorted(read(root / "verified.json")[delay].items())
    ]


def replay_with_audit(out, checks, target_version):
    """Keep offline and online results separate. Never retain raw replay data."""
    out.mkdir(mode=0o700, parents=True, exist_ok=False)
    summary = {
        "offline": True,
        **({"policy_version": target_version} if target_version != 2 else {}),
        "event_tools": sorted(_EVENTS),
        "four_writes": sorted(WRITES),
    }
    for version, label in enumerate(("baseline", "streampilot")):
        for delay in (0, 1):
            before = audit(sources(label, delay), version, checks, delay)
            after = run(
                label,
                delay,
                out,
                version=target_version,
                audit=partial(measure, checks=checks, delay=delay),
            )
            ids = list(before)
            if list(after) != ids:
                raise ValueError("replay changed task order")
            key = f"{label}-{delay}"
            summary[key] = {
                "before": summarize(before, ids),
                "after": summarize(after, ids),
                "changes": compare(before, after, ids),
            }
            # The old usage belongs to the original prompts, not to new inferences.
            for side in ("before", "after"):
                for metric in ("input_tokens", "output_tokens"):
                    del summary[key][side][metric]
    (out / "outcomes.json").write_text(json.dumps(summary, indent=2) + "\n")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run", type=Path)
    parser.add_argument("--out", type=Path, required=True)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--partial", action="store_true")
    mode.add_argument(
        "--replay", action="store_true", help="Audit frozen proposals only"
    )
    parser.add_argument(
        "--version",
        type=int,
        choices=(2, POLICY_VERSION),
        default=POLICY_VERSION,
        help="Policy to replay or verify",
    )
    args = parser.parse_args()
    checks = upstream()
    if args.replay:
        replay_with_audit(args.out, checks, args.version)
        return
    root = args.run or (RUN if args.version == 2 else CURRENT)
    ids = [x["id"] for x in read(DATA)]
    table, summary = (
        [],
        {
            "partial": args.partial,
            "task_ids_sha256": digest(ids),
            "event_tools": sorted(_EVENTS),
            "four_writes": sorted(WRITES),
            "delays": [],
        },
    )
    label = f"v{args.version}"
    for delay in (0, 1):
        folders = (
            shards(root, delay) if args.partial else [root / "final" / f"async-{delay}"]
        )
        baseline = audit([BASE / "final" / f"async-{delay}"], 0, checks, delay)
        pilot = audit(shards(PILOT, delay), 1, checks, delay)
        current = audit(folders, args.version, checks, delay)
        if (
            list(baseline) != ids
            or list(pilot) != ids[:84]
            or (not args.partial and list(current) != ids)
        ):
            raise ValueError("ordered inputs do not match the fixed protocol")
        groups = {}
        for name, keys in (("all", ids), ("pilot", ids[:84]), ("remaining", ids[84:])):
            subset = [i for i in keys if i in current]
            if not subset:
                continue
            counts = {
                "baseline": summarize(baseline, subset),
                label: summarize(current, subset),
                "vs_baseline": compare(baseline, current, subset),
            }
            if name == "pilot":
                counts.update(
                    v1=summarize(pilot, subset), vs_v1=compare(pilot, current, subset)
                )
            groups[name] = counts
        for i in ids:
            if i in current:
                for policy, rows in [
                    ("baseline", baseline),
                    ("v1", pilot),
                    (label, current),
                ]:
                    if i in rows:
                        table.append(
                            {"task": i, "delay": delay, "policy": policy, **rows[i]}
                        )
        summary["delays"].append(groups)
    if not table:
        raise ValueError("no scored tasks")
    args.out.mkdir(parents=True, exist_ok=False)
    with (args.out / "outcomes.csv").open("x", encoding="utf-8", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=list(table[0]), lineterminator="\n")
        writer.writeheader()
        writer.writerows(table)
    (args.out / "outcomes.json").write_text(
        json.dumps(summary, indent=2, ensure_ascii=False) + "\n"
    )
    for delay, groups in enumerate(summary["delays"]):
        if "all" in groups:
            print(
                delay,
                {k: groups["all"][k]["passed"] for k in ["baseline", label]},
                groups["all"][label]["tasks"],
            )


if __name__ == "__main__":
    main()
