"""Collect four-policy trials only on explicit --live. Never starts a server."""

import argparse
import asyncio
import json
import os
from concurrent.futures import ProcessPoolExecutor
from contextlib import aclosing
from pathlib import Path
from time import monotonic_ns

import agent_02
from architecture import SLOTS, run_policy
from architecture_plan import DEFAULT, STAGES, assignments, cohort, design
from stream_benchmark import INSTRUCTIONS, TOOL_SEED, action, catalog, inputs
from stream_trial import ROOT, calculate, checksum, prefix, seal, sources, tool_rng

from streampilot.asynctool.policy import _invocation


def declared(case, receipts, text):
    # A public end marker only. Upstream correctness is evaluated offline.
    return text == "ALL COMPLETED" and set(case.domains) == {
        r.call.arguments["task_id"] for r in receipts if not r.error
    }


async def measure(case, job, compute, transport, *, partial_grace_s=0):
    """Measure actual wire delivery before A/B buffering, including failed requests."""
    wire, calls = [], []

    async def read(call):
        key = call.arguments["task_id"]
        seed = TOOL_SEED
        text = _invocation(action(call))
        entry = {"task": key, "text": text, "seed": seed, "start": monotonic_ns()}
        calls.append(entry)
        await asyncio.sleep(job["delay_ms"][key] / 1000)
        value = await compute(case.domains[key], text, seed)
        entry.update(stop=monotonic_ns(), value=value)
        return value

    async def execute(case, model, job):
        async def observed(messages):
            timing = {"start": monotonic_ns(), "lines": []}
            wire.append(timing)
            try:
                async with aclosing(model(messages)) as stream:
                    async for chunk in stream:
                        if chunk:
                            now = monotonic_ns()
                            timing.setdefault("first", now)
                            timing["last"] = now
                            timing["lines"].extend([now] * chunk.count("\n"))
                        yield chunk
            finally:
                timing["end"] = monotonic_ns()

        result = await run_policy(
            job["policy"],
            case.goal,
            observed,
            catalog(case, read),
            verify=lambda turn, text: declared(case, turn.receipts, text),
            instructions=INSTRUCTIONS,
            partial_grace_s=partial_grace_s,
        )
        origin = result.events[0].at_ns
        for record in wire + calls:
            for key in ("start", "first", "last", "end", "stop"):
                if key in record:
                    record[key] -= origin
        for timing in wire:
            timing["lines"] = [t - origin for t in timing["lines"]]
        return result

    result = await agent_02.record(case, job, transport, execute=execute)
    return {**result, "wire": wire, "calls": calls}


def manifest(public, stage, server_tag, root=DEFAULT):
    if not server_tag.strip():
        raise ValueError("supply a backend build/configuration tag")
    plan = design(cohort(public), stage)
    path = root / f"{stage}.json"
    seal(path, plan)
    files = [
        Path("eval") / name
        for name in (
            "architecture.py",
            "architecture_plan.py",
            "architecture_trial.py",
            "architecture_audit.py",
            "architecture_controls.py",
            "architecture_report.py",
            "fixtures/architecture-plan.md",
            "stream_audit.py",
            "stream_report.py",
            "verify_paired.py",
        )
    ]
    return {
        "stage": stage,
        "tool_rng": tool_rng(),
        "design_sha256": checksum(path),
        "controls_sha256": checksum(root / f"{stage}-controls.json"),
        "wire_control_sha256": checksum(root / f"{stage}-wire.json"),
        "receipt_control_sha256": checksum(root / f"{stage}-receipts.json"),
        "server_tag": server_tag,
        "sources": sources() | {str(p): checksum(p) for p in files},
        "jobs": assignments(plan),
    }


async def collect(folder, plan, public, compute, transport, *, resume=False):
    jobs = plan["jobs"]
    cases = {p.name: p for p in public}
    stamp = checksum(folder / "manifest.json")
    path = folder / "trials.jsonl"
    start = prefix(path, jobs, stamp) if resume else 0
    with path.open("ab" if resume else "xb") as out:
        for i in range(start, len(jobs)):
            job = jobs[i]
            row = await measure(cases[job["case"]], job, compute, transport)
            row.update(index=i, manifest=stamp)
            out.write(
                (
                    json.dumps(
                        row, ensure_ascii=False, allow_nan=False, separators=(",", ":")
                    )
                    + "\n"
                ).encode()
            )
            out.flush()
            os.fsync(out.fileno())
            last = row["trace"]["events"][-1]
            print(
                i + 1,
                len(jobs),
                job["profile"],
                job["policy"],
                job["case"],
                last["detail"],
                len(row["turns"]),
                len(row["calls"]),
                round(last["at_ns"] / 1e9, 3),
                flush=True,
            )
            if any(not t["output"] and not t["eos"] for t in row["turns"]):
                raise RuntimeError("empty transport failure preserved, check service")


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument(
        "--live",
        action="store_true",
        required=True,
        help="send requests to an already running loopback service",
    )
    parser.add_argument("--resume", action="store_true")
    parser.add_argument("--stage", choices=STAGES, required=True)
    parser.add_argument("--server-tag", required=True)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args(argv)
    if os.getenv("PYTHONHASHSEED") != "10":
        parser.error("set PYTHONHASHSEED=10")
    from streampilot.agent.local import chat_text

    public, tasks = inputs(ROOT / "asynctool")
    del tasks
    plan = manifest(public, args.stage, args.server_tag)
    if not args.resume:
        args.out.mkdir(parents=True, exist_ok=False)
    seal(args.out / "manifest.json", plan, create=not args.resume)
    with ProcessPoolExecutor(max_workers=SLOTS) as pool:
        list(pool.map(abs, range(SLOTS)))

        async def compute(*args):
            return await asyncio.get_running_loop().run_in_executor(
                pool, calculate, *args
            )

        asyncio.run(
            collect(args.out, plan, public, compute, chat_text, resume=args.resume)
        )


if __name__ == "__main__":
    main()
