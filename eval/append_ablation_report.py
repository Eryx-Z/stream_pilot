"""Recreate both the agent snapshots and the model inputs, then grade offline."""

import argparse
import asyncio
import gzip
import json
from collections import Counter, defaultdict
from pathlib import Path
from random import Random
from statistics import median

from agent_02 import fingerprint
from append_ablation import ARMS, REPEATS, REPORT, Context, prepare
from asynctool_revision_report import inspect
from handoff_report import service
from stream_score import controls, upstream
from stream_trial import checksum, seal

from streampilot._json import load_object


def paired_interval(differences):
    # One observation per task, keeping the repeated A/B runs together.
    rng = Random(20261218)
    n = len(differences)
    if not n:
        raise ValueError("no pairs")
    means = sorted(sum(rng.choices(differences, k=n)) / n for _ in range(20000))
    return {
        "n_tasks": n,
        "append_minus_snapshot": sum(differences) / n,
        "paired_bootstrap_95": [means[500], means[19499]],
    }


def summarize(group):
    keys = (
        "amended",
        "verified",
        "passed",
        "false_finish",
        "reads",
        "requests",
        "repeat_executions",
        "denied",
        "late",
        "retained",
        "pending_views",
    )
    totals = {k: sum(row[k] for row in group) for k in keys}
    totals["median_elapsed_s"] = median(row["elapsed_s"] for row in group)
    totals["reasons"] = Counter(row["reason"] for row in group)
    return totals


def compare(group):
    a, b = (group[arm] for arm in ARMS)
    if [r["after"] for r in a] != [r["after"] for r in b]:
        raise ValueError("different targets")
    outcomes = Counter({"both": 0, "neither": 0, "snapshot": 0, "append": 0})
    labels = {
        (True, True): "both",
        (False, False): "neither",
        (True, False): "snapshot",
        (False, True): "append",
    }
    for x, y in zip(a, b, strict=True):
        outcomes[labels[x["passed"], y["passed"]]] += 1
    return dict({arm: summarize(group[arm]) for arm in ARMS}, paired=outcomes)


async def audit(root, *, prepare_study=prepare, renderer=None, cache_enabled=False):
    plan, cases, tasks = prepare_study()
    seal(root / "manifest.json", plan)
    with gzip.open(root / "service.jsonl.gz") as f:
        next(f)
        points = [p for p in map(load_object, f) if "unavailable" not in p]
    config = load_object((root / "cache.json").read_bytes())["config"]
    if not points or f'enable_prefix_caching="{cache_enabled}"' not in config:
        raise ValueError("unexpected cache configuration")
    queries = [p["prefix_cache_queries_total"] for p in points]
    hits = [p["prefix_cache_hits_total"] for p in points]
    if cache_enabled:
        if queries[-1] <= queries[0]:
            raise ValueError("no prefix cache lookups")
    elif len(set(queries)) != 1 or len(set(hits)) != 1:
        raise ValueError("unexpected prefix cache activity")

    client, first, trials = Counter(), defaultdict(dict), defaultdict(dict)
    path = root / "sessions.jsonl.gz"
    with gzip.open(path) as tape:
        for job, row in zip(plan["jobs"], map(load_object, tape), strict=True):
            if (
                row["names"] != job
                or row["case"] != job["before"]
                or row["model"] != plan["model"]
                or row["options"] != plan["generation"]
            ):
                raise ValueError("assignment mismatch")
            n, target, arm = job["repeat"], job["after"], job["arm"]
            context = renderer(job) if renderer else Context(arm)
            pending = 0
            for turn in row["turns"]:
                messages = turn["messages"]
                if (
                    fingerprint(messages) != turn["input"]
                    or fingerprint(context.render(messages)) != turn["wire_input"]
                ):
                    raise ValueError("prompt mismatch")
                pending += int(bool(json.loads(messages[-1]["content"])["pending"]))
                u = turn["usage"]
                client.update(
                    requests=1,
                    incomplete=int(not u),
                    input=u.get("input_tokens", 0),
                    output=u.get("output_tokens", 0),
                )
            first[(n, target)][arm] = row["turns"][0]
            detail, reads = await inspect(
                row, cases[job["before"]], cases[target], True, progress=True
            )
            events = row["trace"]["events"]
            detail.update(
                repeat=n,
                arm=arm,
                denied=sum(e["kind"] == "tool.denied" for e in events),
                pending_views=pending,
                elapsed_s=events[-1]["at_ns"] / 1e9,
                repeat_executions=len(reads) - len(set(reads)),
            )
            trials[n, arm][target] = detail, reads

    same = 0
    for prompts in first.values():
        a, b = (prompts[arm] for arm in ARMS)
        if a["wire_input"] != b["wire_input"]:
            raise ValueError("first prompts differ")
        same += int(a["output"] == b["output"])
    names = sorted(trials[1, "snapshot"])
    targets = [tasks[name] for name in names]
    report = {
        "official": False,
        "manifest_sha256": checksum(root / "manifest.json"),
        "sessions_sha256": checksum(path),
        "cache_sha256": checksum(root / "cache.json"),
        "service": service(root, client),
        "controls": controls(targets),
        "pairs": len(first),
        "same_first_output": same,
        "repeats": [],
        "cases": [],
        "sessions": [],
    }
    complete = defaultdict(list)
    success = {arm: Counter() for arm in ARMS}
    for n in range(1, REPEATS + 1):
        group = defaultdict(list)
        for arm in ARMS:
            sessions = trials[n, arm]
            grades = upstream(targets, [sessions[name][1] for name in names])["tasks"]
            for name, grade in zip(names, grades, strict=True):
                if grade["id"] != name:
                    raise ValueError("wrong target")
                detail, _ = sessions[name]
                scored = bool(grade["acc_final"])
                passed = detail["amended"] and detail["verified"] and scored
                detail.update(
                    upstream=scored,
                    passed=passed,
                    false_finish=detail["verified"] and not scored,
                )
                success[arm][name] += int(passed)
                group[arm].append(detail)
                complete[arm].append(detail)
                report["sessions"].append(detail)
        report["repeats"].append(compare(group))
    report["overall"] = compare(complete)
    differences = []
    for name in names:
        counts = {arm: success[arm][name] for arm in ARMS}
        differences.append((counts["append"] - counts["snapshot"]) / REPEATS)
        report["cases"].append(dict(after=name, **counts))
    report["effect"] = paired_interval(differences)
    return report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=REPORT)
    parser.add_argument("--create", action="store_true")
    args = parser.parse_args()
    report = asyncio.run(audit(args.root))
    seal(args.root / "summary.json", report, create=args.create)
    print(
        json.dumps(
            {k: v for k, v in report.items() if k not in ("sessions", "cases")},
            indent=2,
        )
    )
