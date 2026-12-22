"""Measure the existing and length-adaptive schedulers on the same repository."""

import argparse
import asyncio
from contextlib import aclosing
from dataclasses import asdict
from itertools import permutations
from pathlib import Path
from time import monotonic_ns
from uuid import uuid4

from agent_02 import fingerprint
from append_ablation import Context
from append_cache import boundary
from prefill_cases import cases, encoder
from prefill_length import choose
from prefill_live import dispatch, source_hashes, stream, write
from prefill_probe import config
from prefill_tasks import execute
from stream_trial import checksum

from streampilot.agent.local import options

ROOT = Path("reports/incremental-prefill/length")


def sources():
    extra = (
        Path("eval/prefill_length.py"),
        Path("eval/prefill_length_live.py"),
        ROOT / "plan.md",
    )
    return source_hashes() | {str(p): checksum(p) for p in extra}


async def schedule():
    names = [r["case"] for r in await cases() if r["variant"] == "file"]
    orders = list(permutations("ADE"))
    return [
        [name, i % 4 < 2, arm]
        for i, name in enumerate(names)
        for arm in orders[i % len(orders)]
    ]


async def trial(symbol, check_first, arm, encode):
    history, turns, attempts = [], [], []
    salt = uuid4().hex
    context = Context("append")

    async def model(messages):
        wire = context.render(messages)
        history.append(wire)
        turns.append({})
        async with aclosing(stream(wire, salt, turns[-1])) as parts:
            async for text in parts:
                yield text

    async def warm(window):
        reads = [asdict(r) for r in window.receipts]
        waiting = [p.call.name for p in window.pending]
        now = monotonic_ns()
        budget = 0
        if not window.partial and waiting == ["run_check"]:
            budget = max(0, 2900 - (now - origin) / 1e6)
        prompt, decision = choose(arm, history, reads, encode, budget_ms=budget)
        log = {
            "inference": window.inference_id,
            "idle": window.at_ns,
            "partial": window.partial,
            "reads": [r["call_id"] for r in reads],
            "pending": waiting,
            "budget_ms": budget,
            "decision_ns": now,
            "decision": decision,
            "size": len(prompt) if prompt else 0,
        }
        attempts.append(log)
        if prompt:
            await dispatch(prompt, salt, log)

    origin = monotonic_ns()
    row = await execute(symbol, check_first, model, None if arm == "A" else warm)
    for turn, wire in zip(turns, history, strict=True):
        ids = encode(wire)
        turn.update(ids=fingerprint(ids), tokens=len(ids))
    return {
        **row,
        "origin": origin,
        "arm": arm,
        "salt": salt,
        "turns": turns,
        "attempts": attempts,
    }


async def collect(folder, output):
    info = config(True)
    encode = encoder(folder)
    jobs = await schedule()
    start = boundary()
    hashes = sources()
    with output.open("x") as out:
        write(
            out,
            {
                **info,
                "sources": hashes,
                "jobs": jobs,
                "first": start,
                "options": options(),
            },
        )
        for i, job in enumerate(jobs, 1):
            row = await trial(*job, encode)
            after = boundary()
            write(out, {**row, "after": after})
            print(
                i,
                row["case"],
                row["arm"],
                row["passed"],
                round(row["elapsed_ms"]),
                int(
                    after["prefix_cache_hits_total"] - start["prefix_cache_hits_total"]
                ),
                [
                    (w["decision"], round(w["budget_ms"]), w["size"])
                    for w in row["attempts"]
                ],
                flush=True,
            )
            start = after
    if hashes != sources() or info != config(True):
        raise ValueError("workload changed during trial")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    asyncio.run(collect(args.folder, args.output))
