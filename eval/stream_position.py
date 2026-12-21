"""Secondary positive and negative scheduling controls, separate from AsyncTool.

16 synthetic triplets, three fixed-order independent math_sqrt calls in the
first response. Each triplet has two adjacent arm pairs in randomized order.
1200 ms on the first or last task, 100 ms on each other task. No oracle for
the model. Compare buffered minus streaming time under the same 60 s failure
rule, then first minus last within each triplet. Report all assignments and
strict outcomes. This mechanism check is descriptive, not a second primary.
"""

import argparse
import asyncio
import gzip
import os
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path
from random import Random
from statistics import fmean, median

from stream_audit import (
    inspect_trial,
    legacy_protocol,
    replay,
    seal_analysis,
    server_evidence,
)
from stream_benchmark import Problem, inputs, schedule
from stream_report import NS, aggregate, compare, paired
from stream_trial import DEFAULT, ROOT, calculate, checksum, collect, manifest, seal

from streampilot._json import load_object

FAMILY = "Numeric & Mathematical Operations"


def assignments():
    public, expected = [], {}
    doc = {
        "name": "math_sqrt",
        "description": "Calculate the square root of x.",
        "parameters": {"x": {"type": "integer"}},
    }
    numbers = iter(Random(20261222).sample(range(32, 100), 48))
    for i in range(1, 17):
        name = f"position-{i:02d}"
        roots = {key: next(numbers) for key in ("A", "B", "C")}
        goal = (
            "Run three independent math_sqrt calls in a single response, in this order. "
            + " ".join(f"Task ID {k} uses x={v * v}." for k, v in roots.items())
        )
        public.append(Problem(name, goal, dict.fromkeys(roots, FAMILY), [doc]))
        expected[name] = [
            (k, f"math_sqrt(x={v * v})", str(float(v))) for k, v in roots.items()
        ]
    jobs = schedule(public)
    for job in jobs:
        first = job["profile"] == "native"
        job.update(
            profile="first" if first else "last",
            delay_ms={
                "A": 1200 if first else 100,
                "B": 100,
                "C": 100 if first else 1200,
            },
        )
    return public, expected, jobs


def plan_for(public, jobs):
    plan = manifest(public)
    plan.update(
        track="synthetic-position",
        filter_func=False,
        families=[FAMILY],
        jobs=jobs,
        number_seed=20261222,
    )
    plan.pop("input_sha256")
    plan["sources"]["eval/stream_position.py"] = checksum(Path(__file__))
    return plan


async def verify(root, plan, public, expected, *, full, create):
    async def compute(*args):
        return calculate(*args)

    cases = {p.name: p for p in public}
    stamp = checksum(root / "manifest.json")
    with gzip.open(root / "trials.jsonl.gz", "rb") as file:
        rows = [load_object(line) for line in file]
    server_evidence(root / "timing.log.gz", rows)
    grades = []
    legacy = legacy_protocol(plan)
    for i, (row, job) in enumerate(zip(rows, plan["jobs"], strict=True)):
        accepted = inspect_trial(row, job, i, stamp, legacy=legacy)
        if full:
            await replay(cases[row["case"]], row, compute, accepted, legacy=legacy)
        calls = [
            (*a, b.get("value")) for a, b in zip(accepted, row["calls"], strict=True)
        ]
        first_turn = all(
            e["source"].startswith("m1.")
            for e in row["trace"]["events"]
            if e["kind"] == "tool.started"
        )
        correct = first_turn and calls == expected[row["case"]]
        grades.append(
            {
                "id": row["case"],
                "index": i,
                "acc_final": int(correct),
                "subtasks_passed": sum(v in calls for v in expected[row["case"]]),
            }
        )
    pairs = paired(rows, grades, {k: (3, False) for k in cases})
    summary = {}
    deltas = {}
    for name in ("first", "last"):
        group = [p for p in pairs if p["profile"] == name]
        summary[name] = compare(group)
        for arm in ("buffered", "stream"):
            summary[name][arm] = aggregate([p[arm] for p in group])
        deltas[name] = {p["case"]: p["cost_saved_ns"] for p in group}
    effect = [(deltas["first"][k] - deltas["last"][k]) / NS for k in cases]
    summary.update(
        mean_difference_s=fmean(effect),
        median_difference_s=median(effect),
        positive=sum(x > 0 for x in effect),
        evidence={
            n: checksum(root / n)
            for n in ("manifest.json", "trials.jsonl.gz", "timing.log.gz")
        },
    )
    seal_analysis(root, rows, pairs, summary, create=create)
    print(
        "position controls",
        len(rows),
        "trials, mean difference",
        summary["mean_difference_s"],
        "seconds",
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=DEFAULT / "position")
    modes = parser.add_mutually_exclusive_group()
    for name in ("freeze", "live", "resume", "create", "full"):
        modes.add_argument("--" + name, action="store_true")
    args = parser.parse_args()
    public, expected, jobs = assignments()
    path = args.root / "manifest.json"
    if not any((args.freeze, args.live, args.resume, args.full, args.create)):
        plan = load_object(path.read_bytes())
        if plan["jobs"] != jobs:
            raise ValueError("position assignment changed")
    else:
        if os.getenv("PYTHONHASHSEED") != "10":
            parser.error("set PYTHONHASHSEED=10")
        inputs(ROOT / "asynctool")
        plan = plan_for(public, jobs)
        if args.freeze:
            args.root.mkdir(parents=True, exist_ok=True)
        seal(path, plan, create=args.freeze)
    print(len(jobs), "position assignments", checksum(path), flush=True)
    if args.live or args.resume:
        with ProcessPoolExecutor(max_workers=4) as pool:
            list(pool.map(abs, range(4)))
            asyncio.run(collect(args.root, plan, public, pool, resume=args.resume))
    elif not args.freeze:
        asyncio.run(
            verify(
                args.root,
                plan,
                public,
                expected,
                full=args.full or args.create,
                create=args.create,
            )
        )


if __name__ == "__main__":
    main()
