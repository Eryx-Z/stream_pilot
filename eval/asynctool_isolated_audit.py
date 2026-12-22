"""Recompute the delay-1 trial from fresh processes without contacting a model."""

import argparse
import csv
import gzip
import json
import multiprocessing
import runpy
from pathlib import Path
from tempfile import TemporaryDirectory

import asynctool_isolated as trial
import asynctool_native_audit as audit
import asynctool_native_run as run
from asynctool_native_report import summary

ROOT = trial.PLAN.parent / "isolated"
PREVIOUS = ROOT.parents[1] / "asynctool-native"


def isolated(fn, jobs):
    # chunksize is significant: one task per child, including the two arms of
    # the same input. The parent must never run a simulator task of its own.
    with multiprocessing.get_context("fork").Pool(4, maxtasksperchild=1) as pool:
        return pool.map(fn, jobs, chunksize=1)


def control(job):
    check = runpy.run_path(str(PREVIOUS / "verify_controls.py"))["check"]
    index, positive = job
    return check(index, trial.DELAY, positive)


def controls():
    actual = []
    for positive in (True, False):
        rows = isolated(control, [(i, positive) for i in range(len(run.TASKS))])
        actual.append(
            {
                "delay": trial.DELAY,
                "positive": positive,
                "n": len(rows),
                "passed": sum(r["acc_final"] for r in rows),
                "subtasks_passed": sum(r["subtasks_passed"] for r in rows),
                "unexpected": [
                    r["id"] for r in rows if bool(r["acc_final"]) != positive
                ],
            }
        )
        print(actual[-1], flush=True)
    previous = run.read(PREVIOUS / "controls.json")
    if actual != [r for r in previous["runs"] if r["delay"] == trial.DELAY]:
        raise ValueError("isolated controls differ from prior study")


def assignment(plan, rows, workers):
    starts = {}
    times = []
    n = len(plan["assignments"]) * len(run.ARMS)
    if len(rows) != n or len(workers) != n or len(set(workers)) != n:
        raise ValueError("missing sessions or reused process id")
    for row in rows:
        i, arm = row["index"], row["arm"]
        if row["delay"] != trial.DELAY or plan["task_ids"][i] != row["id"]:
            raise ValueError("wrong session id or delay")
        starts[i, arm] = row["started"]
        times.extend(((row["started"], 1), (row["started"] + row["elapsed"], -1)))
    if len(starts) != n:
        raise ValueError("duplicate session")
    for i, first, _ in plan["assignments"]:
        if min(run.ARMS, key=lambda arm: starts[i, arm]) != first:
            raise ValueError("order differs from the plan")
    load = peak = 0
    for _, step in sorted(times):
        load += step
        peak = max(load, peak)
    if peak > plan["clients"] or load:
        raise ValueError("unexpected concurrency")
    return peak


def publish(folder, root, plan):
    if plan != run.read(folder / "plan.json"):
        raise ValueError("input plan changed")
    sessions = folder / "sessions"
    if len(list(sessions.glob("*.json.gz"))) != 2 * len(plan["assignments"]):
        raise ValueError("missing or additional sessions")
    rows, proof = audit.records(folder, plan)
    workers = [
        run.load(sessions / run.filename(r["index"], r["arm"], r["delay"]))[
            "worker_pid"
        ]
        for r in rows
    ]
    peak = assignment(plan, rows, workers)
    (samples,) = folder.glob("server-*.jsonl")
    service = audit.service(samples, rows)
    if service["model"] != plan["model"]:
        raise ValueError("model mismatch")
    root.mkdir(parents=True, exist_ok=False)
    path = root / "outcomes.csv"
    with path.open("x") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]), lineterminator="\n")
        w.writeheader()
        w.writerows(rows)
    run.write(root / "summary.json", summary(path, delays=(trial.DELAY,)))
    tape = root / "turns.jsonl.gz"
    audit.bundle(folder, rows, tape)
    (root / "server.jsonl.gz").write_bytes(gzip.compress(samples.read_bytes(), mtime=0))
    run.write(
        root / "evidence.json",
        {
            "plan": {
                k: v for k, v in plan.items() if k not in ("assignments", "task_ids")
            },
            "plan_sha256": run.checksum(folder / "plan.json"),
            "session_files_sha256": proof,
            "live_csv_sha256": run.checksum(folder / "live.csv"),
            "outcomes_sha256": run.checksum(path),
            "turns_sha256": run.checksum(tape),
            "worker_pids_in_csv_order": workers,
            "peak_sessions": peak,
            "audit": audit.request_stats(tape, rows),
            "server": service,
        },
    )
    print("Archived", len(rows), "sessions", flush=True)


def replay(root, plan):
    evidence = run.read(root / "evidence.json")
    tape, csv_path = root / "turns.jsonl.gz", root / "outcomes.csv"
    with TemporaryDirectory() as tmp:
        manifest = Path(tmp) / "plan.json"
        run.write(manifest, plan)
        if (
            run.checksum(manifest) != evidence["plan_sha256"]
            or {k: v for k, v in plan.items() if k not in ("assignments", "task_ids")}
            != evidence["plan"]
            or run.checksum(csv_path) != evidence["outcomes_sha256"]
            or run.checksum(tape) != evidence["turns_sha256"]
        ):
            raise ValueError("plan, model replies or outcomes changed")
        with csv_path.open() as f, gzip.open(tape, "rb") as stream:
            rows = isolated(
                audit.replay_session,
                list(zip(csv.DictReader(f), map(json.loads, stream), strict=True)),
            )
        samples = Path(tmp) / "server.jsonl"
        samples.write_bytes(gzip.decompress((root / "server.jsonl.gz").read_bytes()))
        if (
            assignment(plan, rows, evidence["worker_pids_in_csv_order"])
            != evidence["peak_sessions"]
            or audit.request_stats(tape, rows) != evidence["audit"]
            or audit.service(samples, rows) != evidence["server"]
            or summary(csv_path, delays=(trial.DELAY,))
            != run.read(root / "summary.json")
        ):
            raise ValueError("concurrency, request counts, server or summary differs")
    print(
        "Replayed", len(rows), "sessions and", sum(r["turns"] for r in rows), "requests"
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--wheel", type=Path, required=True)
    parser.add_argument("--root", type=Path, default=ROOT)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--controls", action="store_true")
    mode.add_argument(
        "--publish", type=Path, help="build an archive from a raw run, then replay"
    )
    args = parser.parse_args()
    plan = trial.initialize(args.wheel)
    if args.controls:
        controls()
        return
    if args.publish:
        publish(args.publish, args.root, plan)
    replay(args.root, plan)


if __name__ == "__main__":
    main()
