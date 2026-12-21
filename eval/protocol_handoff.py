"""Exploratory E1 pair. Vary one user instruction, keep the JSONL adapter fixed."""

import argparse
import asyncio
import gzip
import os
from dataclasses import replace
from functools import cache
from pathlib import Path

from architecture_plan import DEFAULT, cohort, design, selected
from protocol_e1 import collect, inspect
from stream_audit import upstream_miss
from stream_benchmark import inputs
from stream_score import adjudicate, upstream
from stream_trial import ROOT, calculate, checksum, seal, sources, tool_rng

from streampilot._json import load_object
from streampilot.providers.streaming import loopback

HINT = (
    "When a step uses a previous result, pass the entire returned value as one "
    "argument, preserving its type, structure, order, precision and whitespace "
    "unless the task explicitly requests a transformation."
)
CONDITIONS = ("base", "hint")


def assignment(public, blocks, repeat):
    cases = {(c.name, "base"): c for c in public}
    jobs = []
    for wave in range(2):
        for i, block in enumerate(blocks):
            name = block["case"]
            base = cases[name, "base"]
            cases[name, "hint"] = replace(base, goal=base.goal + "\n\n" + HINT)
            condition = CONDITIONS[(i + wave + repeat - 1) % 2]
            jobs.append((wave, (name, condition), "JSONL"))
    return jobs, cases


async def grade(path, cases, jobs, tasks):
    recompute = cache(calculate)
    checked = {}
    with gzip.open(path, "rb") as stream:
        for line, (wave, key, arm) in zip(stream, jobs, strict=True):
            row = load_object(line)
            if (row["wave"], row["case"], row["arm"]) != (
                wave,
                key[0],
                arm,
            ) or key in checked:
                raise ValueError("wrong handoff assignment")
            calls, reasons = await inspect(cases[key], row, recompute)
            checked[key] = row, calls, reasons
    results = {}
    for condition in CONDITIONS:
        ordered = [checked[t["id"], condition] for t in tasks]
        scores = upstream(tasks, [calls for _, calls, _ in ordered])["tasks"]
        table = results[condition] = {}
        for task, (row, calls, reasons), score in zip(
            tasks, ordered, scores, strict=True
        ):
            if task["id"] != score["id"]:
                raise ValueError("score order mismatch")
            events = row["trace"]["events"]
            ok, cost = adjudicate(events, score["acc_final"])
            table[task["id"]] = {
                "strict": int(ok),
                "upstream": score["acc_final"],
                "subtasks": score["subtasks_passed"],
                "miss": upstream_miss(task, calls, score),
                "reason": events[-1]["detail"],
                "cost_s": cost / 1e9,
                "denied": reasons.total(),
                "reads": len(calls),
                "requests": len(row["turns"]),
                "tokens": sum(t["usage"].get("total_tokens", 0) for t in row["turns"]),
                "missing_usage": sum(not t["usage"] for t in row["turns"]),
            }
        print(
            condition,
            {
                k: sum(r[k] for r in table.values())
                for k in (
                    "strict",
                    "subtasks",
                    "requests",
                    "denied",
                    "tokens",
                    "missing_usage",
                )
            },
        )
    return {"sessions_sha256": checksum(path), "scores": results}


async def main():
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--live", metavar="LOOPBACK_URL")
    mode.add_argument("--verify", action="store_true")
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--repeat", type=int, choices=(1, 2), required=True)
    args = parser.parse_args()
    if os.getenv("PYTHONHASHSEED") != "10":
        parser.error("set PYTHONHASHSEED=10")
    public, tasks = inputs(ROOT / "asynctool")
    plan = design(cohort(public), "e1")
    seal(DEFAULT / "e1.json", plan)
    jobs, cases = assignment(public, plan["blocks"], args.repeat)
    files = [
        Path("eval") / f"{name}.py"
        for name in (
            "protocol_handoff",
            "protocol_e1",
            "architecture",
            "architecture_plan",
            "architecture_trial",
            "stream_audit",
        )
    ]
    manifest = {
        "plan_sha256": checksum(DEFAULT / "e1.json"),
        "tool_rng": tool_rng(),
        "jobs": jobs,
        "hint": HINT,
        "repeat": args.repeat,
        "sources": sources() | {str(p): checksum(p) for p in files},
    }
    live = args.live is not None
    path = args.root / "sessions.jsonl.gz"
    if live:
        url = loopback(args.live)
        args.root.mkdir(parents=True, exist_ok=False)
    seal(args.root / "manifest.json", manifest, create=live)
    if live:
        await collect(path, jobs, cases, url)
    scores = await grade(path, cases, jobs, selected(plan, tasks))
    seal(args.root / "scores.json", scores, create=live)


if __name__ == "__main__":
    asyncio.run(main())
