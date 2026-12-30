"""Check recorded native sessions against both the official trace and vLLM."""

import argparse
import csv
import gzip
import io
import json
import multiprocessing
from collections import Counter
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory

import asynctool_native_run as run
from asynctool_native_report import check, summary
from eryx_evidence import counters, server_info
from guard_outcomes import event_repeats
from streampilot_benchmarks.asynctool.compare import _verify_usage
from streampilot_benchmarks.asynctool.guard import _EVENTS
from streampilot_benchmarks.asynctool.policy import verify_policy


def writes(simple, row):
    calls = [json.loads(s) for s in simple["result"][: row["calls"]]]
    log = simple["interaction_log"]
    replies = [
        event["response"]
        for message in log["inference_data"][2:]
        if message["role"] == "user"
        for event in json.loads("[" + message["content"] + "]")
        if "id" in event
    ]
    blocked = [
        json.loads(s["guard"]["proposal"])
        for s in log.get("streampilot", [])
        if "guard" in s
    ]
    kinds = Counter(event_repeats(calls, replies, row["delay"]).values())
    if len(replies) != row["returned"] or len(blocked) != row["blocked"]:
        raise ValueError("inconsistent receipts or guard history")
    return {
        "event_calls": sum(c["func_name"] in _EVENTS for c in calls),
        "duplicate_events": kinds["pending"] + kinds["returned"],
        "retry_events": kinds["retry"],
        "blocked_events": sum(c["func_name"] in _EVENTS for c in blocked),
    }


def inspect(data, arm, delay):
    row, simple, valid = data["row"], data["simple"], data["valid"]
    verify_policy(simple, arm, max_turns=run.TURNS)
    _verify_usage(simple, valid, row, delay, run.TURNS)
    extended = {**row, **writes(simple, row)}
    check(extended)
    return extended


def records(folder, plan):
    proof = sha256()
    rows = []
    with (folder / "live.csv").open() as f:
        for raw in csv.DictReader(f):
            i, arm, delay = int(raw["index"]), raw["arm"], int(raw["delay"])
            path = folder / "sessions" / run.filename(i, arm, delay)
            proof.update(f"{path.name} {run.checksum(path)}\n".encode())
            data = run.load(path)
            row = data["row"]
            if {k: str(v) for k, v in row.items()} != raw or plan["task_ids"][i] != raw[
                "id"
            ]:
                raise ValueError(f"session differs from CSV: {path}")
            rows.append(inspect(data, arm, delay))
    return rows, proof.hexdigest()


def request_stats(tape, rows):
    """Recompute request metadata from the portable replies, including on replay."""
    shapes, reasons, fingerprints = Counter(), Counter(), Counter()
    keys = set()
    with gzip.open(tape, "rb") as f:
        for row, (key, _, turns) in zip(rows, map(json.loads, f), strict=True):
            if (
                key != [row["index"], row["arm"], row["delay"]]
                or len(turns) != row["turns"]
            ):
                raise ValueError("turn count or task assignment differs")
            for turn in turns:
                reply = turn["reply"]
                if reply["id"] in keys:
                    raise ValueError("duplicate request ID")
                keys.add(reply["id"])
                fingerprints[reply["system_fingerprint"]] += 1
                (choice,) = reply["choices"]
                reasons[choice["finish_reason"]] += 1
                shapes[len(choice["message"].get("tool_calls") or [])] += 1
    return {
        "requests": len(keys),
        "model_fingerprints": dict(fingerprints),
        "finish_reasons": dict(reasons),
        "tool_calls_per_response": {str(k): v for k, v in shapes.items()},
    }


def completion_order(folder, assignments):
    """Map the observed completion log to positions in the fixed job queue."""
    (path,) = folder.glob("live-*.log")
    ranks = {(d, i): n for n, (i, _, d) in enumerate(assignments)}
    completed = []
    for line in path.read_text().splitlines():
        fields = line.split()
        if not fields or not fields[0].isdigit():
            continue
        if int(fields[0]) != len(completed) + 1:
            raise ValueError("missing or reordered completion")
        completed.append(ranks[int(fields[2]), int(fields[3])])
    return completed


def worker_groups(assignments, completed, rows):
    """Preserve upstream process-local state without changing any tool replies.

    The first CLIENTS pairs start in separate processes. Each completion frees
    that worker for the next pair in the queue. This reconstruction must agree
    with the measured intervals AND every request hash and history on replay.
    """
    if sorted(completed) != list(range(len(assignments))):
        raise ValueError("invalid pair completion order")
    workers = list(range(run.CLIENTS))
    for prior in completed[: -run.CLIENTS]:
        if prior >= len(workers):
            raise ValueError("pair completed before assignment")
        workers.append(workers[prior])
    by_key = {(int(r["index"]), r["arm"], int(r["delay"])): r for r in rows}
    groups = [[] for _ in range(run.CLIENTS)]
    ends = [0.0] * run.CLIENTS
    for worker, (i, first, d) in zip(workers, assignments, strict=True):
        for arm in (first, run.ARMS[1 - run.ARMS.index(first)]):
            key = (i, arm, d)
            row = by_key.pop(key)
            start = float(row["started"])
            if start < ends[worker]:
                raise ValueError("overlapping sessions in worker history")
            ends[worker] = start + float(row["elapsed"])
            groups[worker].append(key)
    if by_key or sum(map(len, groups)) != len(rows):
        raise ValueError("unassigned session")
    return groups


def replay_groups(fn, batches):
    # One fresh process per recorded sequence. No worker state crosses groups.
    with multiprocessing.get_context("fork").Pool(
        run.CLIENTS, maxtasksperchild=1
    ) as pool:
        result = pool.map(fn, batches, chunksize=1)
    return sorted(
        (r for batch in result for r in batch),
        key=lambda r: (r["delay"], r["index"], r["arm"]),
    )


def replay_raw_group(job):
    folder, keys = job
    rows = []
    for i, first, d in keys[::2]:
        rows.extend(run.pair((folder, i, first, d, True)))
    return rows


def replay_raw(folder, groups):
    rows = replay_groups(replay_raw_group, [(folder, group) for group in groups])
    stream = io.StringIO()
    writer = csv.DictWriter(stream, fieldnames=list(rows[0]))
    writer.writeheader()
    writer.writerows(rows)
    data = stream.getvalue().encode()
    if data != (folder / "live.csv").read_bytes():
        raise ValueError("raw replay differs from live results")
    path = folder / "replay.csv"
    if not path.exists():
        with path.open("xb") as f:
            f.write(data)
    elif path.read_bytes() != data:
        raise ValueError("existing replay differs")
    print("Verified all raw histories and live.csv", flush=True)


def service(path, rows, *, incomplete=0):
    with path.open() as f:
        engine = server_info(json.loads(next(f)))
        samples = [json.loads(line) for line in f]
    client = {
        "requests": sum(r["turns"] for r in rows),
        "input": sum(r["input_tokens"] for r in rows),
        "output": sum(r["output_tokens"] for r in rows),
        "incomplete": incomplete,
    }
    points = [s for s in samples if "unavailable" not in s]
    if (
        samples[0] != points[0]
        or samples[-1] != points[-1]
        or any(
            not points[0]["t"]
            <= r["started"]
            < r["started"] + r["elapsed"]
            <= points[-1]["t"]
            for r in rows
        )
    ):
        raise ValueError("session outside sampling window")
    return {
        **engine,
        "samples": len(samples),
        "unavailable": len(samples) - len(points),
        "start": points[0]["t"],
        "end": points[-1]["t"],
        **counters(points, client),
        "samples_sha256": run.checksum(path),
    }


def bundle(folder, rows, path):
    """Include the model replies needed to re-score without a live service."""
    with gzip.GzipFile(str(path), "xb", mtime=0) as f:
        for r in rows:
            key = (r["index"], r["arm"], r["delay"])
            data = run.load(folder / "sessions" / run.filename(*key))
            proof = sha256(
                run.native.encode([data["simple"], data["valid"]])
            ).hexdigest()
            f.write(run.native.encode([key, proof, data["turns"]]) + b"\n")


def replay_session(job):
    raw, record = job
    (i, arm, delay), proof, turns = record
    if (str(i), arm, str(delay)) != (raw["index"], raw["arm"], raw["delay"]):
        raise ValueError("tape and CSV have different task assignments")
    data = run.evaluate(i, arm, delay, turns)
    if sha256(run.native.encode([data["simple"], data["valid"]])).hexdigest() != proof:
        raise ValueError(f"upstream history changed for {i}, {arm}, {delay}")
    # Wall times are observations, not replay measurements.
    for k in ("started", "elapsed"):
        data["row"][k] = float(raw[k])
    row = inspect(data, arm, delay)
    if {k: str(v) for k, v in row.items()} != raw:
        raise ValueError(f"session results changed for {i}, {arm}, {delay}")
    return row


def replay_archive_group(jobs):
    return [replay_session(job) for job in jobs]


def replay(root, wheel):
    evidence = run.read(root / "evidence.json")
    plan = run.initialize(wheel)
    assignments = run.schedule(False)
    with TemporaryDirectory() as tmp:
        manifest = Path(tmp) / "plan.json"
        run.write(manifest, {**plan, "assignments": assignments})
        if run.checksum(manifest) != evidence["plan_sha256"]:
            raise ValueError("study plan or task assignment changed")
    plan.pop("task_ids")
    if (
        plan != evidence["plan"]
        or run.checksum(root / "outcomes.csv") != evidence["outcomes_sha256"]
    ):
        raise ValueError("input plan or outcomes changed")
    tape = root / "turns.jsonl.gz"
    if run.checksum(tape) != evidence["turns_sha256"]:
        raise ValueError("model tape changed")
    with (root / "outcomes.csv").open() as f, gzip.open(tape, "rb") as stream:
        raw = list(csv.DictReader(f))
        groups = worker_groups(assignments, evidence["completion_order"], raw)
        jobs = {
            tuple(record[0]): (row, record)
            for row, record in zip(raw, map(json.loads, stream), strict=True)
        }
    rows = replay_groups(
        replay_archive_group, [[jobs[key] for key in group] for group in groups]
    )
    # The original per-session gzip files remain local. Their digest is provenance.
    audit = dict(evidence["audit"])
    audit.pop("session_files_sha256")
    if request_stats(tape, rows) != audit:
        raise ValueError("recorded response counts changed")
    with TemporaryDirectory() as tmp:
        samples = Path(tmp) / "samples.jsonl"
        samples.write_bytes(gzip.decompress((root / "server.jsonl.gz").read_bytes()))
        if service(samples, rows) != evidence["server"]:
            raise ValueError("server measurements changed")
    if summary(root / "outcomes.csv") != run.read(root / "summary.json"):
        raise ValueError("summary differs")
    print(
        "Replayed",
        len(rows),
        "sessions and",
        sum(r["turns"] for r in rows),
        "model requests",
    )


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("folder", type=Path)
    p.add_argument("--wheel", type=Path, help="installed wheel to verify raw sessions")
    mode = p.add_mutually_exclusive_group(required=True)
    mode.add_argument("--out", type=Path, help="create a portable evidence directory")
    mode.add_argument(
        "--replay-wheel",
        type=Path,
        help="verify a portable archive against this installed wheel",
    )
    args = p.parse_args()
    folder = args.folder
    if args.replay_wheel:
        replay(folder, args.replay_wheel)
        return
    if not args.wheel:
        p.error("--out requires --wheel for offline replay")
    plan = run.read(folder / "plan.json")
    expected = run.initialize(args.wheel)
    assignments = run.schedule(False)
    if (
        plan != {**expected, "assignments": [list(x) for x in assignments]}
        or len(list((folder / "sessions").glob("*.json.gz"))) != 2848
    ):
        raise ValueError("missing sessions or different study plan")
    rows, proof = records(folder, plan)
    completed = completion_order(folder, assignments)
    groups = worker_groups(assignments, completed, rows)
    (path,) = folder.glob("server-*.jsonl")
    metadata = service(path, rows)
    if metadata["model"] != plan["model"]:
        raise ValueError("model changed")
    replay_raw(folder, groups)
    evidence = {
        "plan": {k: v for k, v in plan.items() if k not in {"assignments", "task_ids"}},
        "plan_sha256": run.checksum(folder / "plan.json"),
        "completion_order": completed,
        "live_csv_sha256": run.checksum(folder / "live.csv"),
        "replay_csv_sha256": run.checksum(folder / "replay.csv"),
        "audit": {"session_files_sha256": proof},
        "server": metadata,
    }
    args.out.mkdir(parents=True, exist_ok=False)
    csv_path = args.out / "outcomes.csv"
    with csv_path.open("x") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0]), lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)
    table = summary(csv_path)
    run.write(args.out / "summary.json", table)
    evidence["outcomes_sha256"] = run.checksum(csv_path)
    tape = args.out / "turns.jsonl.gz"
    bundle(folder, rows, tape)
    evidence["audit"].update(request_stats(tape, rows))
    evidence["turns_sha256"] = run.checksum(tape)
    (args.out / "server.jsonl.gz").write_bytes(
        gzip.compress(path.read_bytes(), mtime=0)
    )
    run.write(args.out / "evidence.json", evidence)
    print(len(rows), metadata["requests"], evidence["outcomes_sha256"])


if __name__ == "__main__":
    main()
