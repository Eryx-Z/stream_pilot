"""Run the delayed native comparison in one clean child per session (Linux)."""

import argparse
import csv
import multiprocessing
import os
import random
import time
from collections import deque
from multiprocessing.connection import wait
from pathlib import Path

import asynctool_native_run as run

SEED = 20261222
DELAY = 1
PLAN = Path(__file__).resolve().parents[1] / "reports/final-benchmark/plan.md"


def initialize(wheel):
    plan = run.initialize(wheel)
    indices = list(range(len(run.TASKS)))
    random.Random(SEED).shuffle(indices)
    return {
        **plan,
        "order_seed": SEED,
        "scheduler_sha256": run.checksum(Path(__file__)),
        "protocol_sha256": run.checksum(PLAN),
        "assignments": [[i, run.ARMS[j % 2], DELAY] for j, i in enumerate(indices)],
    }


def collect(path, i, arm):
    # Never run the upstream simulator in the parent. Some upstream tools
    # retain mutable defaults between calls inside the same interpreter.
    data = run.evaluate(i, arm, DELAY)
    run.store(path, {**data, "worker_pid": os.getpid()})


def schedule(folder, plan):
    ctx = multiprocessing.get_context("fork")
    pending = deque((i, first, True) for i, first, _ in plan["assignments"])
    active, results = {}, []
    start = time.monotonic()

    def complete(job, path):
        i, arm, first = job
        row = run.load(path)["row"]
        if (row["index"], row["arm"], row["delay"], row["id"]) != (
            i,
            arm,
            DELAY,
            plan["task_ids"][i],
        ):
            raise ValueError(f"wrong checkpoint {path}")
        results.append(row)
        if first:
            pending.appendleft((i, run.ARMS[1 - run.ARMS.index(arm)], False))
        print(
            len(results),
            round(time.monotonic() - start, 2),
            i,
            arm,
            row["stop"],
            row["turns"],
            flush=True,
        )

    try:
        while pending or active:
            while pending and len(active) < run.CLIENTS:
                job = pending.popleft()
                i, arm, _ = job
                path = folder / "sessions" / run.filename(i, arm, DELAY)
                if path.exists():
                    complete(job, path)
                    continue
                child = ctx.Process(target=collect, args=(path, i, arm))
                child.start()
                active[child.sentinel] = child, job, path
            if not active:
                break
            for fd in wait(list(active)):
                child, job, path = active.pop(fd)
                child.join()
                code = child.exitcode
                child.close()
                if code:
                    raise RuntimeError(f"session {path.name} exited with {code}")
                complete(job, path)
    finally:
        # Let in-flight sessions save their checkpoints even if another failed.
        for child, _, _ in active.values():
            child.join()
            child.close()
    return sorted(results, key=lambda r: (r["index"], r["arm"]))


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("folder", type=Path)
    ap.add_argument("--wheel", type=Path, required=True)
    args = ap.parse_args()
    os.umask(0o077)
    folder = args.folder.resolve()
    plan = initialize(args.wheel)
    manifest = folder / "plan.json"
    if manifest.exists():
        if run.read(manifest) != plan:
            raise ValueError("study plan changed")
    else:
        (folder / "sessions").mkdir(parents=True)
        run.write(manifest, plan)
    print("LIVE", len(plan["assignments"]), run.checksum(manifest), flush=True)
    results = schedule(folder, plan)
    if len(list((folder / "sessions").glob("*.json.gz"))) != len(results):
        raise ValueError("unexpected sessions")
    dest = folder / "live.csv"
    with dest.open("w") as f:
        w = csv.DictWriter(f, fieldnames=list(results[0]))
        w.writeheader()
        w.writerows(results)
    print("OK", len(results), run.checksum(dest), flush=True)


if __name__ == "__main__":
    main()
