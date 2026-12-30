"""One real Pi loop per isolated AsyncTool session. Only --live contacts vLLM."""

import argparse
import json
import multiprocessing
import os
import random
import select
import subprocess
import sys
import time
from collections import deque
from contextlib import chdir, contextmanager, redirect_stderr, redirect_stdout
from copy import deepcopy
from itertools import pairwise
from multiprocessing.connection import wait
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

import asynctool_native as native
import asynctool_native_run as run
from asynctool_native_audit import inspect
from streampilot_benchmarks._json import digest
from streampilot_benchmarks.asynctool import guard, policy, runner
from streampilot_benchmarks.asynctool.agent import DONE, OutputLimit
from streampilot_benchmarks.asynctool.sample import draw

PI = Path(__file__).resolve().parent / "pi"
BRIDGE = PI / "asynctool-live.ts"
SEED = 20261228
CLIENTS = 16


def receive(process):
    if not select.select([process.stdout], [], [], 145)[0]:
        raise TimeoutError("Pi did not respond")
    record = json.loads(process.stdout.readline(2**20))
    if "error" in record:
        raise RuntimeError(record["error"])
    return record


def send(process, body):
    process.stdin.write(native.encode(body) + b"\n")
    process.stdin.flush()


@contextmanager
def bridge():
    with subprocess.Popen(
        ["node", BRIDGE, "--live"],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        env={"PATH": os.environ["PATH"]},
    ) as process:
        try:
            if receive(process) != {"ready": "1.10.0"}:
                raise RuntimeError("unexpected Pi version")
            yield process
            send(process, {"end": True})
            if process.wait(timeout=12) or process.stdout.read():
                raise RuntimeError("unexpected Pi termination")
        finally:
            if process.poll() is None:
                process.kill()


def decode(r):
    if r["stop"] == "length":
        return OutputLimit("{}")
    name = r["name"]
    if name is None:
        return "{}"
    args = dict(r["args"])
    if len(r["raw"]) != 1 or name != r["raw"][0]["name"]:
        raise ValueError("ambiguous dispatch")
    if name == "finish":
        return native.encode(DONE).decode() if args == DONE else "{}"
    return native.encode(
        {"id": args.pop("task_id"), "func_name": name, "params": args}
    ).decode()


class Pi:
    """Rendezvous between the stock Python simulation and the SDK's tool.execute."""

    def __init__(self, process, tape, arm):
        self.process, self.arm = process, arm
        self.tape = tape["turns"] if tape else None
        self.original = tape
        self.turns = []
        self.dispatched = 0
        self.error = None

    def request(self, messages):
        content = messages[-1]["content"]
        guidance = ""
        if self.arm == "streampilot":
            content, marker, note = content.rpartition("\n\n[StreamPilot] ")
            if not marker:
                raise ValueError("missing policy instruction")
            guidance = "[StreamPilot] " + note.replace(
                'Reply with one JSON call or {"content":"ALL COMPLETED"}',
                "Invoke one function or call finish with content='ALL COMPLETED'",
            ).replace(
                'reply {"content":"ALL COMPLETED"}',
                "call finish with content='ALL COMPLETED'",
            )
        count = len(messages) // 2 - 1
        if not self.turns:
            body = native.wire([messages[0], {"role": "user", "content": content}], [])
            return {
                "user": content,
                "system": body["messages"][0]["content"],
                "tools": [t["function"] for t in body["tools"]],
                "guidance": guidance,
            }
        if count == self.dispatched and self.arm == "streampilot":
            return {"event": None, "guidance": guidance}
        if count != self.dispatched + 1:
            raise ValueError("clock advanced out of sequence")
        self.dispatched = count
        return {"event": content, "guidance": guidance}

    def inference(self, messages):
        try:
            body = self.request(messages)
            fingerprint = digest(body)
            if self.tape is None:
                start = time.monotonic()
                send(self.process, body)
                result = receive(self.process)
                result.update(seconds=time.monotonic() - start, messageHash=fingerprint)
            else:
                result = self.tape[len(self.turns)]
                if result["messageHash"] != fingerprint:
                    raise ValueError("simulator or policy replay diverged")
            if (
                len(self.turns) >= run.TURNS
                or result["cached"] != 0
                or result["stop"] not in ("toolUse", "stop", "length")
                or not (result["input"] > 0 and 0 < result["output"] <= 1024)
                or (result["requestHash"] == result["historyHash"])
                != (not body["guidance"])
            ):
                raise ValueError("unexpected Pi request or usage")
            self.turns.append(result)
            return {
                "response": decode(result),
                "input_tokens": result["input"],
                "output_tokens": result["output"],
                "latency": result["seconds"],
            }
        except Exception as error:
            self.error = error
            raise


def evaluate(index, arm, delay, model):
    import numpy
    import runner as upstream

    original = upstream.Runner.process_single_task

    def timed(*args, **kwargs):
        model.started = time.time()
        start = time.monotonic()
        result = original(*args, **kwargs)
        model.elapsed = time.monotonic() - start
        if model.original:
            model.started = model.original["row"]["started"]
            model.elapsed = model.original["row"]["elapsed"]
        return result

    random.seed(42)
    numpy.random.seed(42)
    query = deepcopy(run.TASKS[index])
    with TemporaryDirectory() as work:
        folder = Path(work)
        run.write(folder / "config.json", run.config(folder, arm, delay))
        with (
            patch.object(upstream.Runner, "process_single_task", timed),
            chdir(folder),
            (folder / "upstream.log").open("w") as log,
            redirect_stdout(log),
            redirect_stderr(log),
        ):
            try:
                # The stock runner owns the clock, scoring and guard budget.
                result = runner.execute(run.SOURCE, folder, [query], "model", model)
            except Exception as exc:
                if model.error:
                    raise model.error from exc
                log.flush()
                raise RuntimeError(
                    (folder / "upstream.log").read_text()[-1000:]
                ) from exc
        (simple,) = run.read(next(folder.glob("*/result_simple.json")))["items"]
        (valid,) = run.read(next(folder.glob("*/result_valid.json")))["items"]
    (row,) = result["tasks"]
    turns = model.turns
    if len(turns) != row["turns"] or any(
        sum(r[key] for r in turns) != row[key + "_tokens"]
        for key in ("input", "output")
    ):
        raise ValueError("Pi request mismatch")
    actions = [json.loads(s) for s in simple["result"][: row["calls"]]]
    finished = row["stop"] == "all_completed"
    row.update(
        index=index,
        arm=arm,
        delay=delay,
        historyHash=turns[0]["historyHash"],
        invalid=int(row["stop"] == "invalid_action"),
        coerced=sum(
            t["name"] is not None
            and digest(t["args"]) != digest(t["raw"][0]["arguments"])
            for t in turns
        ),
        switches=sum(a["id"] != b["id"] for a, b in pairwise(actions)),
        opportunities=max(0, len(actions) - 1),
        repeats=len(actions) - len({digest(a) for a in actions}),
        blocked=sum(
            "guard" in s for s in simple["interaction_log"].get("streampilot", [])
        ),
        finish=int(finished),
        false_finish=int(finished and not row["acc_final"]),
        invalid_finish=int(
            not finished and any(c["name"] == "finish" for c in turns[-1]["raw"])
        ),
        started=model.started,
        elapsed=model.elapsed,
    )
    data = {"row": row, "simple": simple, "valid": valid, "turns": turns}
    data["row"] = inspect(data, arm, delay)
    data["row"]["rep_writes"] = data["row"]["duplicate_events"]
    return data


def initialize(smoke):
    revision = run.verify_source("asynctool", run.SOURCE)
    if os.environ.get("PYTHONHASHSEED") != "10" or policy.POLICY_VERSION != 3:
        raise ValueError("use PYTHONHASHSEED=10 and policy v3")
    os.environ["PYTHON_DOTENV_DISABLED"] = "1"
    sys.path.insert(0, str(run.SOURCE / "AsyncTool"))
    import evalResult  # noqa: F401
    import runner as upstream  # noqa: F401

    run.TASKS[:] = run.load_tasks(run.SOURCE, run.DATA.read_bytes(), None)
    if len(run.TASKS) != 712 or sum(len(q["raw_data"]) for q in run.TASKS) != 1884:
        raise ValueError("unexpected task population")
    ids = [t["id"] for t in run.TASKS]
    sample, strata = draw(run.TASKS, 48, SEED)
    indices = [ids.index(t["id"]) for t in sample]
    if smoke:
        indices = [next(i for i in range(len(ids)) if i not in indices)]
    inputs = [
        Path(__file__),
        BRIDGE,
        PI / "package-lock.json",
        *(Path(m.__file__) for m in (runner, guard, policy, run, native)),
    ]
    return {
        "revision": revision,
        "data_sha256": run.checksum(run.DATA),
        "sources": {p.name: run.checksum(p) for p in inputs},
        "model": native.QWEN4,
        "pi": "1.10.0",
        "generation": {**native.GENERATION, "stream": True},
        "max_turns": run.TURNS,
        "policy_version": policy.POLICY_VERSION,
        "clients": CLIENTS,
        "seed": SEED,
        "hash_seed": 10,
        "simulator_seed": 42,
        "task_ids": ids,
        "strata": [] if smoke else strata,
        "assignments": [
            [i, run.ARMS[(j + 1 - d) % 2], d]
            for d in ((1,) if smoke else (1, 0))
            for j, i in enumerate(indices)
        ],
    }


def collect(path, index, arm, delay, replay):
    if replay:
        saved = run.load(path)
        data = evaluate(index, arm, delay, Pi(None, saved, arm))
        if data != saved:
            raise ValueError(
                f"replay changed {[k for k in data if data[k] != saved[k]]}"
            )
    else:
        with bridge() as proc:
            data = evaluate(index, arm, delay, Pi(proc, None, arm))
        run.store(path, data)


def schedule(folder, plan, replay):
    # A new upstream interpreter snapshot per arm. Dispatch the other arm
    # only when its pair's first session has saved a complete record.
    ctx = multiprocessing.get_context("fork")
    pending = deque((i, arm, d, True) for i, arm, d in plan["assignments"])
    active, results = {}, []
    start = time.monotonic()

    def complete(job, path):
        i, arm, d, first = job
        row = run.load(path)["row"]
        if (row["index"], row["arm"], row["delay"], row["id"]) != (
            i,
            arm,
            d,
            plan["task_ids"][i],
        ):
            raise ValueError(f"wrong checkpoint {path}")
        results.append(row)
        if first:
            pending.appendleft((i, run.ARMS[1 - run.ARMS.index(arm)], d, False))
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
        while pending or active:
            while pending and len(active) < CLIENTS:
                job = pending.popleft()
                i, arm, d, _ = job
                path = folder / "sessions" / run.filename(i, arm, d)
                if not replay and path.exists():
                    complete(job, path)
                    continue
                child = ctx.Process(target=collect, args=(path, i, arm, d, replay))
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
        for child, _, _ in active.values():
            child.join()
            child.close()
    return sorted(results, key=lambda r: (-r["delay"], r["index"], r["arm"]))


def main():
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path)
    parser.add_argument("--smoke", action="store_true")
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--live", action="store_true")
    mode.add_argument("--replay", action="store_true")
    args = parser.parse_args()
    folder = args.folder.resolve()
    plan = initialize(args.smoke)
    manifest = folder / "plan.json"
    if args.replay or manifest.exists():
        if run.read(manifest) != plan:
            raise ValueError("plan changed")
    else:
        (folder / "sessions").mkdir(parents=True)
        run.write(manifest, plan)
    rows = schedule(folder, plan, args.replay)
    dest = folder / "outcomes.jsonl"
    content = b"".join(native.encode(r) + b"\n" for r in rows)
    if args.replay:
        if dest.read_bytes() != content:
            raise ValueError("outcomes changed")
    else:
        dest.write_bytes(content)


if __name__ == "__main__":
    main()
