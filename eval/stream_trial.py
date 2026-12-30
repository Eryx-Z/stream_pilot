"""Freeze or run the AsyncTool calculation subset, using its own Python environment."""

import argparse
import asyncio
import json
import os
import random
from concurrent.futures import ProcessPoolExecutor
from dataclasses import asdict
from functools import partial
from hashlib import sha256
from pathlib import Path

from stream_benchmark import (
    FAMILIES,
    LIMITS,
    SEED,
    TIMEOUT,
    TOOL_SEED,
    inputs,
    measure,
    schedule,
)
from stream_score import controls
from streampilot_benchmarks.benchmarks import ROOT, SOURCES

from streampilot.agent.local import options
from streampilot.providers.streaming import QWEN4

DEFAULT = Path("runs/stream")
MAX_DRAWS = 4


def tool_rng():
    return {"seed": TOOL_SEED, "max_draws": MAX_DRAWS}


def checksum(path):
    return sha256(path.read_bytes()).hexdigest()


def seal(path, data, *, create=False):
    blob = (
        json.dumps(
            data,
            sort_keys=True,
            ensure_ascii=False,
            separators=(",", ":"),
            allow_nan=False,
        )
        + "\n"
    ).encode()
    if create:
        with path.open("xb") as out:
            out.write(blob)
    elif path.read_bytes() != blob:
        raise ValueError(f"changed {path.name}")


def sources():
    files = [
        Path("eval") / name
        for name in (
            "stream_benchmark.py",
            "stream_trial.py",
            "stream_score.py",
            "agent_02.py",
            "fixtures/stream-plan.md",
        )
    ]
    base = Path("src/streampilot")
    files.extend((base / "agent").glob("*.py"))
    benchmarks = Path("packages/benchmarks/src/streampilot_benchmarks")
    files += [
        benchmarks / "asynctool/agent.py",
        benchmarks / "asynctool/policy.py",
        benchmarks / "asynctool/runner.py",
        benchmarks / "benchmarks.py",
        benchmarks / "_json.py",
        base / "providers/endpoints.py",
    ]
    files += [
        base / f
        for f in (
            "execution/limits.py",
            "providers/streaming.py",
            "providers/telemetry.py",
            "_json.py",
        )
    ]
    files += [
        Path("scripts/llama-lab.sh"),
        Path("uv.lock"),
        Path("packages/benchmarks/uv.lock"),
    ]
    return {str(p): checksum(p) for p in files}


def manifest(public):
    _, revision, _, data = SOURCES["asynctool"]
    return {
        "version": 2,
        "track": "asynctool-calculation-runtime",
        "official": False,
        "source": revision,
        "input_sha256": data,
        "families": FAMILIES,
        "filter_func": True,
        "model": QWEN4,
        "profile": "serve-benchmark Q4_K_M 2 x 65536",
        "generation": options(),
        "serial": True,
        "python_hash_seed": 10,
        "limits": asdict(LIMITS),
        "deadline_s": TIMEOUT,
        "concurrency": 4,
        "seed": SEED,
        "tool_rng": tool_rng(),
        "sources": sources(),
        "public_sha256": {
            p.name: sha256(
                json.dumps(asdict(p), ensure_ascii=False, sort_keys=True).encode()
            ).hexdigest()
            for p in public
        },
        "jobs": schedule(public),
    }


def calculate(family, invocation, seed, *, single_draw=False):
    """Run synchronously in a process worker, with a private sequence per read."""
    if family not in FAMILIES:
        raise ValueError("expected calculation family")
    state = random.getstate()
    try:
        from constants.executer_config import EXECUTER_CONFIG_MAPPING

        factory = EXECUTER_CONFIG_MAPPING[family].executer_handler
        random.seed(seed)
        for _ in range(MAX_DRAWS):
            handler = factory([], {})
            before = random.getstate()
            (value,) = handler._execute_funcs([invocation])
            if single_draw or value != "None" or random.getstate() == before:
                break
            # Some random draws fall through with no return. The executor also
            # serializes the literal string "None" this way. Only an explicitly
            # non-null numeric contract makes the missing draw unambiguous.
            method = vars(type(handler.class_instance)).get(
                invocation.partition("(")[0]
            )
            if getattr(method, "__annotations__", {}).get("return") not in (int, float):
                break
        return value
    finally:
        random.setstate(state)


# Use one draw for sensitivity probes.
single_draw = partial(calculate, single_draw=True)


def prefix(path, jobs, stamp):
    """Continue only after complete, committed trials. Do not truncate or rerun."""
    count = 0
    with path.open("rb") as reader:
        for index, line in enumerate(reader):
            row = json.loads(line)
            if (
                not line.endswith(b"\n")
                or index >= len(jobs)
                or row.get("index") != index
                or row.get("names") != jobs[index]
                or row.get("case") != jobs[index]["case"]
                or row.get("manifest") != stamp
                or not row.get("trace", {}).get("events")
                or not row["trace"]["events"][-1]["kind"].startswith("run.")
            ):
                raise ValueError(f"invalid committed trial at index {index}")
            count += 1
    if not 0 < count < len(jobs):
        raise ValueError("expected an incomplete run with committed trials")
    return count


async def collect(folder, plan, public, pool, *, resume=False):
    jobs = plan["jobs"]
    cases = {p.name: p for p in public}
    stamp = checksum(folder / "manifest.json")

    async def compute(*args):
        return await asyncio.get_running_loop().run_in_executor(pool, calculate, *args)

    path = folder / "trials.jsonl"
    start = prefix(path, jobs, stamp) if resume else 0
    with path.open("ab" if resume else "xb") as out:
        for i in range(start, len(jobs)):
            job = jobs[i]
            row = await measure(cases[job["case"]], job, compute)
            last = row["trace"]["events"][-1]
            row.update(index=i, manifest=stamp)
            out.write(
                (
                    json.dumps(
                        row, ensure_ascii=False, separators=(",", ":"), allow_nan=False
                    )
                    + "\n"
                ).encode()
            )
            out.flush()
            os.fsync(out.fileno())
            print(
                i + 1,
                len(jobs),
                job["profile"],
                job["arm"],
                row["case"],
                last["detail"],
                len(row["turns"]),
                len(row["calls"]),
                round(last["at_ns"] / 1e9, 3),
                flush=True,
            )
            if any(not turn["output"] and not turn["eos"] for turn in row["turns"]):
                raise RuntimeError(
                    "empty transport failure preserved, investigate service"
                )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=DEFAULT)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--freeze", action="store_true")
    mode.add_argument("--live", action="store_true")
    mode.add_argument("--resume", action="store_true")
    args = parser.parse_args()
    if os.getenv("PYTHONHASHSEED") != "10":
        parser.error("set PYTHONHASHSEED=10")
    public, tasks = inputs(ROOT / "asynctool")
    plan = manifest(public)
    dest = args.root
    if args.freeze:
        dest.mkdir(parents=True, exist_ok=True)
        seal(dest / "controls.json", controls(tasks), create=True)
    seal(dest / "manifest.json", plan, create=args.freeze)
    print(
        len(public),
        "cases",
        len(plan["jobs"]),
        "assignments",
        checksum(dest / "manifest.json"),
        flush=True,
    )
    if args.live or args.resume:
        del tasks
        with ProcessPoolExecutor(max_workers=4) as pool:
            # Start worker processes outside the timed session.
            list(pool.map(abs, range(4)))
            asyncio.run(collect(dest, plan, public, pool, resume=args.resume))


if __name__ == "__main__":
    main()
