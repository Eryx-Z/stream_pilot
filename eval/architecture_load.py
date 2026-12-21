"""Supplement to M6 for a shared, already-running vLLM endpoint on loopback."""

import argparse
import asyncio
import json
import os
import tarfile
from concurrent.futures import ProcessPoolExecutor
from functools import cache
from hashlib import sha256
from itertools import batched, groupby
from operator import itemgetter
from pathlib import Path
from time import monotonic_ns

from architecture import SLOTS
from architecture_audit import inspect
from architecture_plan import STAGES
from architecture_report import audit, read_trials, verify_manifest
from architecture_trial import manifest, measure
from stream_benchmark import inputs
from stream_trial import ROOT, calculate, checksum, seal, single_draw

from streampilot._json import load_object
from streampilot.agent.local import chat_text

CLIENTS = 32
ENDPOINT = "http://127.0.0.1:18086/v1"
PROTOCOL = Path("eval/fixtures/architecture-load.md")
ARCHIVED_RUNNER = Path("reports/eryx-32/collector-v1.txt")
V1 = Path("reports/eryx-32/sources-v1.tar.gz")
V2 = Path("reports/eryx-mini/sources-v2.tar.gz")


def tag(backend, *, runner=Path(__file__)):
    return _tag(backend, checksum(runner), checksum(PROTOCOL))


def _tag(backend, runner_digest, protocol_digest):
    if isinstance(backend, dict):
        backend = json.dumps(backend, sort_keys=True, separators=(",", ":"))
    return (
        f"M6-load/{CLIENTS} {ENDPOINT} {backend} "
        f"runner={runner_digest} protocol={protocol_digest}"
    )


def archived_sources(path, backend, server_tag):
    """Read source digests only. Never extract or import the old collectors."""
    files = {}
    with tarfile.open(path) as archive:
        for member in archive:
            if not member.isfile() or member.name in files:
                raise ValueError("invalid source archive entry")
            files[member.name] = sha256(archive.extractfile(member).read()).hexdigest()
    # The first release stored its collector separately.
    runner = (
        files.pop("eval/architecture_load.py", None)
        if isinstance(backend, dict)
        else checksum(ARCHIVED_RUNNER)
    )
    protocol = files.pop(str(PROTOCOL), None)
    if runner is None or protocol is None:
        raise ValueError("incomplete source archive")
    if server_tag != _tag(backend, runner, protocol):
        raise ValueError("changed archived concurrent protocol")
    return files


def transport(messages, *, base_url, **kwargs):
    return chat_text(messages, base_url=ENDPOINT, **kwargs)


def restore(path, jobs, stamp):
    results = [None] * len(jobs)
    with path.open("rb") as journal:
        for line in journal:
            row = load_object(line)
            i = row["index"]
            if (
                not line.endswith(b"\n")
                or type(i) is not int
                or not 0 <= i < len(jobs)
                or results[i] is not None
                or (i % 8 and not results[i - 1])
                or row["manifest"] != stamp
                or row["names"] != jobs[i]
                or row["case"] != jobs[i]["case"]
                or row["trace"]["events"][-1]["kind"]
                not in ("run.completed", "run.blocked", "run.cancelled")
            ):
                raise ValueError("invalid case prefix")
            results[i] = line
    return results


async def collect(folder, jobs, stamp, run, *, clients=CLIENTS, resume=False):
    """A slot owns one entire case. Journal completion order before sorting for M6."""
    slots = asyncio.Semaphore(clients)
    path = folder / "journal.jsonl"
    if (folder / "trials.jsonl").exists():
        raise FileExistsError("already collected")
    results = restore(path, jobs, stamp) if resume else [None] * len(jobs)
    done = sum(map(bool, results))
    paused = False
    with path.open("ab" if resume else "xb") as journal:

        async def block(indices):
            nonlocal done, paused
            async with slots:
                for i in indices:
                    if paused:
                        return
                    if results[i] is not None:
                        continue
                    job = jobs[i]
                    start = monotonic_ns()
                    row = await run(job)
                    row.update(index=i, manifest=stamp, load_ns=[start, monotonic_ns()])
                    data = (
                        json.dumps(
                            row,
                            ensure_ascii=False,
                            allow_nan=False,
                            separators=(",", ":"),
                        ).encode()
                        + b"\n"
                    )
                    results[i] = data
                    journal.write(data)
                    journal.flush()
                    os.fsync(journal.fileno())
                    done += 1
                    print(
                        done,
                        len(jobs),
                        i,
                        job["case"],
                        row["trace"]["events"][-1]["detail"],
                        flush=True,
                    )
                    if transport_failed(row):
                        # Stop admissions. Each sibling may finish its current session.
                        paused = True
                        return

        async with asyncio.TaskGroup() as group:
            for indices in batched(range(len(jobs)), 8):
                group.create_task(block(indices))
    if paused:
        raise RuntimeError("empty transport failure in journal")
    with (folder / "trials.jsonl").open("xb") as out:
        out.writelines(results)


def transport_failed(row):
    """The client can hit its own deadline before the last turn's first token."""
    end = row["trace"]["events"][-1]
    deadline = end.get("kind") == "run.blocked" and end["detail"] == "DEADLINE"
    for i, turn in enumerate(row["turns"]):
        if not turn["output"] and not turn["eos"]:
            return not (deadline and i == len(row["turns"]) - 1)
    return False


def validate_load(rows, *, clients=CLIENTS, prefix=False):
    """Check case order and the cross-session peak using one monotonic clock."""
    events = []
    seen = set()
    for case, group in groupby(rows, itemgetter("case")):
        block = list(group)
        if case in seen or len(block) > 8 or (not prefix and len(block) != 8):
            raise ValueError("broken case block")
        seen.add(case)
        prev = 0
        for row in block:
            start, end = row["load_ns"]
            elapsed = row["trace"]["events"][-1]["at_ns"]
            if not prev <= start < end or end - start < elapsed:
                raise ValueError("overlap or invalid case clock")
            prev = end
            events.extend([(start, 1), (end, -1)])
    peak = active = 0
    for _, change in sorted(events):
        active += change
        peak = max(peak, active)
    if peak > clients:
        raise ValueError("client budget exceeded")
    return peak


async def verify_prefix(folder, plan, stamp, archive):
    """Verify each committed row in a paused journal. Never score a subset."""
    public, _ = inputs(ROOT / "asynctool")
    verify_manifest(folder / "manifest.json", plan, public, archive)
    jobs = plan["jobs"]
    lines = restore(folder / "journal.jsonl", jobs, stamp)
    rows = [load_object(line) for line in lines if line is not None]
    if not rows or len(rows) == len(jobs):
        raise ValueError("expected a nonempty, incomplete journal")
    print("peak concurrent cases", validate_load(rows, prefix=True), flush=True)
    cases = {p.name: p for p in public}
    legacy = archive is not None
    local = cache(single_draw if legacy else calculate)
    for row in rows:
        i = row["index"]
        await inspect(cases[row["case"]], row, jobs[i], i, stamp, local, legacy=legacy)
    print(f"{len(rows)}/{len(jobs)} sessions checked, paused, no scores")


async def check(folder, *, create, prefix=False, snapshot=None):
    path = folder / "manifest.json"
    plan = load_object(path.read_bytes())
    backend = json.loads((folder / "backend.json").read_bytes())
    archive = None
    if not create and "tool_rng" not in plan:
        path_to_sources = snapshot or (V2 if isinstance(backend, dict) else V1)
        archive = archived_sources(path_to_sources, backend, plan["server_tag"])
    elif snapshot is not None or plan["server_tag"] != tag(backend):
        raise ValueError("changed concurrent protocol")
    if prefix:
        return await verify_prefix(folder, plan, checksum(path), archive)
    rows = read_trials(folder / "trials.jsonl", plan, checksum(path))
    print("peak concurrent cases", validate_load(rows), flush=True)
    summary = await audit(folder, create=create, archived_sources=archive)
    print(json.dumps(summary["primary"], indent=2))


def main():
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    modes = parser.add_mutually_exclusive_group(required=True)
    modes.add_argument("--live", action="store_true")
    modes.add_argument("--create", action="store_true")
    modes.add_argument("--verify", action="store_true")
    modes.add_argument("--verify-prefix", action="store_true")
    parser.add_argument("--resume", action="store_true")
    parser.add_argument("--stage", choices=STAGES)
    parser.add_argument("--backend")
    parser.add_argument("--partial-grace-ms", type=int, default=0)
    parser.add_argument("--root", type=Path, required=True)
    args = parser.parse_args()
    if os.getenv("PYTHONHASHSEED") != "10":
        parser.error("set PYTHONHASHSEED=10")
    if not args.live:
        if args.resume or args.partial_grace_ms:
            parser.error("collection options require --live")
        asyncio.run(check(args.root, create=args.create, prefix=args.verify_prefix))
        return
    if not args.stage or not (args.backend or "").strip():
        parser.error("supply --stage and --backend for collection")
    if args.partial_grace_ms < 0:
        parser.error("--partial-grace-ms must be nonnegative")
    backend = {"description": args.backend, "partial_grace_ms": args.partial_grace_ms}
    public, tasks = inputs(ROOT / "asynctool")
    del tasks
    cases = {case.name: case for case in public}
    plan = manifest(public, args.stage, tag(backend))
    if not args.resume:
        args.root.mkdir(parents=True, exist_ok=False)
    seal(args.root / "backend.json", backend, create=not args.resume)
    path = args.root / "manifest.json"
    seal(path, plan, create=not args.resume)
    with ProcessPoolExecutor(max_workers=SLOTS) as pool:
        list(pool.map(abs, range(SLOTS)))

        async def compute(*args):
            return await asyncio.get_running_loop().run_in_executor(
                pool, calculate, *args
            )

        async def run(job):
            return await measure(
                cases[job["case"]],
                job,
                compute,
                transport,
                partial_grace_s=args.partial_grace_ms / 1000,
            )

        asyncio.run(
            collect(args.root, plan["jobs"], checksum(path), run, resume=args.resume)
        )


if __name__ == "__main__":
    main()
