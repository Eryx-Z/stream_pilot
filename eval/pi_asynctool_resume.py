"""Recover a frozen full Pi study without changing its hashed collector.

The original directory is read-only. Complete pairs are copied; orphan arms
are retained only in the original evidence. Each new attempt has a separate
ledger and restarts the isolated session, never a partial tool conversation.
"""

import argparse
import collections
import json
import multiprocessing
import os
import shutil
import time
import traceback
from multiprocessing.connection import wait
from pathlib import Path

import pi_asynctool as live
from pi_asynctool_full import initialize

RETRY = 75
MAX_ATTEMPTS = 4
TRANSIENT = (
    "UND_ERR_SOCKET",
    "UND_ERR_CONNECT_TIMEOUT",
    "UND_ERR_HEADERS_TIMEOUT",
    "UND_ERR_BODY_TIMEOUT",
    "ECONNRESET",
    "ECONNREFUSED",
    "ETIMEDOUT",
    "EPIPE",
    "other side closed",
    "Connection error.",
)


def transient(exc):
    return isinstance(exc, (ConnectionError, TimeoutError)) or (
        isinstance(exc, RuntimeError) and any(t in str(exc) for t in TRANSIENT)
    )


def collect(path, index, arm, delay):
    try:
        live.collect(path, index, arm, delay, False)
    except Exception as exc:  # noqa: BLE001 - classify all child errors, retry only transport failures
        traceback.print_exc()
        raise SystemExit(RETRY if transient(exc) else 1) from None


def emit(log, event, job, attempt=0, **fields):
    i, arm, d, first = job
    record = dict(
        t=time.time(),
        event=event,
        index=i,
        arm=arm,
        delay=d,
        first=first,
        attempt=attempt,
        **fields,
    )
    log.write(json.dumps(record, sort_keys=True) + "\n")
    log.flush()
    os.fsync(log.fileno())


def checkpoint(folder, plan, job):
    i, arm, d, _ = job
    path = folder / "sessions" / live.run.filename(i, arm, d)
    if not path.exists():
        return None
    data = live.run.load(path)
    row = data["row"]
    if (row["index"], row["arm"], row["delay"], row["id"]) != (
        i,
        arm,
        d,
        plan["task_ids"][i],
    ):
        raise ValueError(f"wrong checkpoint {path}")
    turns = data["turns"]
    if len(turns) != row["turns"] or any(
        sum(t[k] for t in turns) != row[k + "_tokens"] for k in ("input", "output")
    ):
        raise ValueError(f"wrong checkpoint usage {path}")
    return row


def prepare(source, dest, plan):
    if live.run.read(source / "plan.json") != plan:
        raise ValueError("original plan/source changed")
    if dest.exists():
        raise FileExistsError(dest)
    dest.mkdir(mode=0o700)
    (dest / "sessions").mkdir()
    live.run.write(dest / "plan.json", plan)
    inherited, orphan = [], []
    for i, first, d in plan["assignments"]:
        jobs = [(i, a, d, a == first) for a in live.run.ARMS]
        present = [j for j in jobs if checkpoint(source, plan, j) is not None]
        if len(present) == 2:
            for i, arm, d, _ in present:
                name = live.run.filename(i, arm, d)
                shutil.copy2(source / "sessions" / name, dest / "sessions" / name)
                inherited.append(name)
        elif present:
            i, arm, d, _ = present[0]
            orphan.append(live.run.filename(i, arm, d))
    live.run.write(
        dest / "recovery.json",
        {
            "original": str(source),
            "inherited": inherited,
            "original_orphans": orphan,
            "clients": plan["clients"],
            "attempt_limit": MAX_ATTEMPTS,
            "note": "Inherited pairs and resumed pairs are separate timing cohorts. Retried sessions include only successful-attempt elapsed time; failure cost is in attempts and server metrics.",
        },
    )
    print(
        f"Inherited {len(inherited)} sessions; retained {len(orphan)} original orphan arms separately",
        flush=True,
    )


def schedule(
    folder,
    plan,
    log,
    *,
    worker=collect,
    clients=None,
    max_attempts=MAX_ATTEMPTS,
    backoff=5.0,
):
    """Keep the original arm order/concurrency; retry transport errors only."""
    clients = plan["clients"] if clients is None else clients
    ctx = multiprocessing.get_context("fork")
    pending = collections.deque((i, arm, d, True) for i, arm, d in plan["assignments"])
    active, results, attempts = {}, [], collections.Counter()
    pause_until, failure = 0.0, None
    start = time.monotonic()

    def complete(job, row):
        i, arm, d, first = job
        results.append(row)
        if first:
            pending.appendleft(
                (i, live.run.ARMS[1 - live.run.ARMS.index(arm)], d, False)
            )
        print(
            len(results),
            round(time.monotonic() - start, 2),
            i,
            arm,
            d,
            row["stop"],
            row["turns"],
            flush=True,
        )

    try:
        while active or (pending and not failure):
            while (
                pending
                and not failure
                and len(active) < clients
                and time.monotonic() >= pause_until
            ):
                job = pending.popleft()
                row = checkpoint(folder, plan, job)
                if row is not None:
                    complete(job, row)
                    continue
                i, a, d, _ = job
                path = folder / "sessions" / live.run.filename(i, a, d)
                attempts[job] += 1
                emit(log, "start", job, attempts[job])
                child = ctx.Process(target=worker, args=(path, i, a, d))
                child.start()
                active[child.sentinel] = (child, job)
            if not active:
                if pending and not failure:
                    time.sleep(max(0, min(1, pause_until - time.monotonic())))
                continue
            for fd in wait(list(active), timeout=1):
                child, job = active.pop(fd)
                child.join()
                code = child.exitcode
                child.close()
                if code == 0:
                    row = checkpoint(folder, plan, job)
                    if row is None:
                        raise ValueError(f"worker succeeded without checkpoint: {job}")
                    emit(
                        log,
                        "saved",
                        job,
                        attempts[job],
                        turns=row["turns"],
                        elapsed=row.get("elapsed"),
                    )
                    complete(job, row)
                elif code == RETRY and attempts[job] < max_attempts:
                    if checkpoint(folder, plan, job) is not None:
                        raise ValueError(f"failed worker left checkpoint: {job}")
                    delay = backoff * 2 ** (attempts[job] - 1)
                    pause_until = max(pause_until, time.monotonic() + delay)
                    emit(
                        log, "retry", job, attempts[job], exit_code=code, backoff=delay
                    )
                    pending.appendleft(job)
                else:
                    emit(log, "failed", job, attempts[job], exit_code=code)
                    failure = (
                        failure
                        or f"{job} exited {code} after {attempts[job]} attempt(s)"
                    )
        if failure:
            raise RuntimeError(failure)
    finally:
        for child, _ in active.values():
            child.join()
            child.close()
    if len(results) != 2 * len(plan["assignments"]):
        raise ValueError("incomplete coverage")
    return sorted(results, key=lambda r: (-r["delay"], r["index"], r["arm"]))


def main():
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("dest", type=Path)
    parser.add_argument("--prepare", action="store_true")
    args = parser.parse_args()
    source, dest = args.source.resolve(), args.dest.resolve()
    plan = initialize()
    if args.prepare:
        prepare(source, dest, plan)
        return
    if (
        live.run.read(dest / "plan.json") != plan
        or live.run.read(source / "plan.json") != plan
    ):
        raise ValueError("plan/source changed")
    if live.run.read(dest / "recovery.json")["original"] != str(source):
        raise ValueError("different source")
    import fcntl

    with (dest / "runner.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        with (dest / "attempts.jsonl").open("a", buffering=1) as log:
            rows = schedule(dest, plan, log)
        path = dest / "outcomes.jsonl"
        tmp = path.with_suffix(".tmp")
        tmp.write_bytes(b"".join(live.native.encode(row) + b"\n" for row in rows))
        tmp.replace(path)
        print(f"COMPLETE {len(rows)} sessions", flush=True)


if __name__ == "__main__":
    main()
