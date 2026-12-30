"""Collect or re-score the full paired AsyncTool native function-calling study."""

import argparse
import csv
import gzip
import json
import multiprocessing
import os
import random
import sys
import time
from contextlib import chdir, redirect_stderr, redirect_stdout
from copy import deepcopy
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch
from zipfile import ZipFile

import asynctool_native as native
from streampilot_benchmarks._identity import code_identity
from streampilot_benchmarks._json import digest
from streampilot_benchmarks.asynctool.__main__ import load_tasks, write
from streampilot_benchmarks.asynctool.agent import reference_steps
from streampilot_benchmarks.asynctool.policy import POLICY_VERSION, verify_policy
from streampilot_benchmarks.asynctool.runner import execute
from streampilot_benchmarks.benchmarks import ROOT, verify_source

import streampilot

SOURCE = (ROOT / "asynctool").resolve()
DATA = SOURCE / "AsyncTool/data/bench/712/bench.json"
ARMS = ("baseline", "streampilot")
SEED = 20261221
TURNS = 26
TASKS = []
CLIENTS = 16


def checksum(p):
    return sha256(p.read_bytes()).hexdigest()


def read(path):
    return json.loads(path.read_bytes())


def load(path):
    with gzip.open(path, "rt") as f:
        return json.load(f)


def store(path, data):
    tmp = path.with_suffix(".part")
    with gzip.open(tmp, "wt", compresslevel=4) as f:
        json.dump(data, f, ensure_ascii=False, allow_nan=False, separators=(",", ":"))
    tmp.replace(path)


def release(wheel):
    root = Path(streampilot.__file__).resolve().parent.parent
    with ZipFile(wheel) as z:
        if "streampilot/__init__.py" not in z.namelist():
            raise ValueError("--wheel must be the StreamPilot SDK wheel")
        for fn in z.namelist():
            if (
                fn.startswith("streampilot/")
                and fn.endswith(".py")
                and (root / fn).read_bytes() != z.read(fn)
            ):
                raise ValueError(f"import tree differs from wheel: {fn}")
    return checksum(wheel)


def initialize(wheel):
    revision = verify_source("asynctool", SOURCE)
    if os.environ.get("PYTHONHASHSEED") != "10" or POLICY_VERSION != 3:
        raise ValueError("run with PYTHONHASHSEED=10 and v3")
    os.environ["PYTHON_DOTENV_DISABLED"] = "1"
    sys.path.insert(0, str(SOURCE / "AsyncTool"))
    import evalResult  # noqa: F401
    import runner

    TASKS.extend(load_tasks(SOURCE, DATA.read_bytes(), None))
    if len(TASKS) != 712 or sum(len(t["raw_data"]) for t in TASKS) != 1884:
        raise ValueError("unexpected task population")
    # Validate availability once, separately from the adapter and model.
    names = set()
    for task in TASKS:
        docs = [
            d
            for sub in task["raw_data"]
            for cls in sub["involved_classes"]
            for d in runner.get_func_content(sub["ground_truth"], cls, func_filter=True)
        ]
        tools = native.functions(docs, [s["id"] for s in task["raw_data"]])
        shown = {d["function"]["name"] for d in tools[:-1]}
        if shown != {
            s["func_name"] for sub in task["raw_data"] for s in reference_steps(sub)
        }:
            raise ValueError("catalog mismatch")
        names.update(shown)
    return {
        "revision": revision,
        "data_sha256": checksum(DATA),
        "wheel_sha256": release(wheel),
        "code_sha256": code_identity()["sha256"],
        "transport_sha256": checksum(Path(native.__file__)),
        "collector_sha256": checksum(Path(__file__)),
        "tool_count": len(names),
        "generation": native.GENERATION,
        "model": native.QWEN4,
        "max_turns": TURNS,
        "policy_version": POLICY_VERSION,
        "order_seed": SEED,
        "clients": CLIENTS,
        "hash_seed": 10,
        "simulator_seed": 42,
        "task_ids": [q["id"] for q in TASKS],
    }


def config(folder, arm, delay):
    return {
        "mode": "model",
        "policy": arm,
        "max_turns": TURNS,
        "delay": delay,
        **({"policy_version": POLICY_VERSION} if arm == "streampilot" else {}),
        "runner": {
            "model_name": native.QWEN4,
            "input_path": str(DATA),
            "save_path_dir": str(folder),
            "is_local": True,
            "temperature": 0,
            "task_nums": 1,
            "max_workers": 1,
            "filter_func": True,
            "timeout_seconds": 180,
            "max_interact_epoch": TURNS - 1,
            "min_time": delay,
            "max_time": delay,
        },
    }


def evaluate(idx, arm, delay, tape=None):
    import numpy
    import runner

    random.seed(42)
    numpy.random.seed(42)
    query = deepcopy(TASKS[idx])
    model = native.Native(tape)
    original = runner.Runner.process_single_task
    timing = {}

    def timed(*a, **kw):
        timing["started"] = time.time()
        t = time.monotonic()
        result = original(*a, **kw)
        timing["elapsed"] = time.monotonic() - t
        return result

    with TemporaryDirectory() as tmp:
        folder = Path(tmp)
        write(folder / "config.json", config(folder, arm, delay))
        with (
            chdir(folder),
            patch.object(runner.Runner, "process_single_task", timed),
            patch.object(sys, "path", sys.path.copy()),
            (folder / "upstream.log").open("w") as f,
            redirect_stdout(f),
            redirect_stderr(f),
        ):
            try:
                outcome = execute(SOURCE, folder, [query], "model", model)
            except Exception as error:
                if model.error:
                    raise model.error from error
                f.flush()
                raise RuntimeError(
                    (folder / "upstream.log").read_text()[-1000:]
                ) from error
        (simple,) = read(next(folder.glob("*/result_simple.json")))["items"]
        (valid,) = read(next(folder.glob("*/result_valid.json")))["items"]
        (row,) = outcome["tasks"]
        verify_policy(simple, arm, max_turns=TURNS)
        usage = [t["reply"]["usage"] for t in model.turns]
        if (
            len(usage) != row["turns"]
            or (tape is not None and len(tape) != len(usage))
            or sum(x["prompt_tokens"] for x in usage) != row["input_tokens"]
            or sum(x["completion_tokens"] for x in usage) != row["output_tokens"]
            or row["id"] != TASKS[idx]["id"]
        ):
            raise ValueError("incomplete native history")
        actions = [json.loads(s) for s in simple["result"][: row["calls"]]]
        guard = simple["interaction_log"].get("streampilot", [])
        last = model.turns[-1]["reply"]["choices"][0]["message"]
        attempted = any(
            c["function"]["name"] == "finish" for c in last.get("tool_calls") or []
        )
        row.update(
            invalid_finish=int(attempted and row["stop"] != "all_completed"),
            index=idx,
            arm=arm,
            delay=delay,
            **timing,
            repeats=len(actions) - len({digest(a) for a in actions}),
            blocked=sum("guard" in s for s in guard),
            finish=int(row["stop"] == "all_completed"),
            false_finish=int(row["stop"] == "all_completed" and not row["acc_final"]),
        )
        return {"row": row, "turns": model.turns, "simple": simple, "valid": valid}


def filename(idx, arm, delay):
    return f"{delay}-{idx:03d}-{arm}.json.gz"


def pair(job):
    folder, idx, first, delay, replay = job
    rows = []
    for arm in (first, ARMS[1 - ARMS.index(first)]):
        path = folder / "sessions" / filename(idx, arm, delay)
        if replay or path.exists():
            data = load(path)
            if replay:
                new = evaluate(idx, arm, delay, data["turns"])
                for k in ("started", "elapsed"):
                    new["row"][k] = data["row"][k]
                if new != data:
                    keys = [key for key in new if new[key] != data[key]]
                    raise ValueError(f"replay changed {keys}")
        else:
            data = evaluate(idx, arm, delay)
            store(path, data)
        r = data["row"]
        if (r["index"], r["arm"], r["delay"], r["id"]) != (
            idx,
            arm,
            delay,
            TASKS[idx]["id"],
        ):
            raise ValueError("wrong checkpoint")
        rows.append(r)
    return rows


def schedule(smoke):
    rng = random.Random(SEED)
    jobs = []
    for delay in (1, 0):
        indices = list(range(len(TASKS)))
        rng.shuffle(indices)
        if smoke:
            indices = [0, 97, 216, 453]
        jobs.extend((i, ARMS[j % 2], delay) for j, i in enumerate(indices))
    return jobs


def main():
    os.umask(0o077)
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("folder", type=Path)
    ap.add_argument("--wheel", type=Path, required=True)
    ap.add_argument("--smoke", action="store_true")
    ap.add_argument("--replay", action="store_true")
    args = ap.parse_args()
    folder = args.folder.resolve()
    plan = initialize(args.wheel)
    assignments = schedule(args.smoke)
    plan["assignments"] = [list(t) for t in assignments]
    manifest = folder / "plan.json"
    if args.replay or manifest.exists():
        if read(manifest) != plan:
            raise ValueError("study plan changed")
    else:
        (folder / "sessions").mkdir(parents=True)
        write(manifest, plan)
    start = time.monotonic()
    results = []
    jobs = [(folder, *j, args.replay) for j in assignments]
    print(
        "REPLAY" if args.replay else "LIVE", len(jobs), checksum(manifest), flush=True
    )
    workers = min(len(jobs), 6 if args.replay else CLIENTS)
    with multiprocessing.get_context("fork").Pool(workers) as pool:
        for pair_rows in pool.imap_unordered(pair, jobs):
            results.extend(pair_rows)
            print(
                len(results) // 2,
                round(time.monotonic() - start, 2),
                pair_rows[0]["delay"],
                pair_rows[0]["index"],
                *[
                    (r["arm"][0], r["acc_final"], r["stop"], r["turns"])
                    for r in pair_rows
                ],
                flush=True,
            )
    if len(list((folder / "sessions").glob("*.json.gz"))) != len(results):
        raise ValueError("unexpected sessions")
    dest = folder / ("replay.csv" if args.replay else "live.csv")
    with dest.open("w") as f:
        w = csv.DictWriter(f, fieldnames=list(results[0]))
        w.writeheader()
        w.writerows(sorted(results, key=lambda r: (r["delay"], r["index"], r["arm"])))
    if args.replay and (folder / "live.csv").read_bytes() != dest.read_bytes():
        raise ValueError("replay outcome mismatch")
    print("OK", len(results), checksum(dest), flush=True)


if __name__ == "__main__":
    main()
