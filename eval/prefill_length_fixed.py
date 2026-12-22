"""Paired replays with identical final inputs and scheduled receipt times."""

import argparse
import asyncio
from pathlib import Path
from time import monotonic_ns
from uuid import uuid4

from agent_02 import fingerprint
from append_cache import boundary
from prefill_cases import encoder
from prefill_length import choose
from prefill_length_live import sources
from prefill_live import dispatch, stream, write
from prefill_probe import BLOCK, PLAN, config
from prefill_windows import LIVE, windows
from prefix_tokens import tokenize
from stream_trial import checksum

GAPS = ((500, 500), (900, 900), (1250, 1250), (1250, 500))


def fixed_sources():
    files = (
        Path("eval/prefill_length_fixed.py"),
        Path("eval/prefill_windows.py"),
        LIVE,
    )
    return sources() | {str(p): checksum(p) for p in files}


def jobs():
    # Rotate the gap within each symbol and reverse pair order on repetition.
    for repeat in range(2):
        for cycle in range(4):
            for index in range(4):
                slot = (index + cycle) % 4
                budget, gap = GAPS[slot]
                for arm in "DE" if (cycle + repeat) % 2 == 0 else "ED":
                    yield {
                        "round": repeat,
                        "index": index,
                        "budget": budget,
                        "gap": gap,
                        "arm": arm,
                    }


def prepare(example, job, encode):
    return choose(
        job["arm"],
        example["history"],
        example["receipts"],
        encode,
        budget_ms=job["budget"],
    )


async def trial(example, job, encode):
    salt = uuid4().hex
    start = monotonic_ns()
    prompt, decision = prepare(example, job, encode)
    attempt = {"decision": decision, "size": len(prompt) if prompt else 0}
    task = asyncio.create_task(dispatch(prompt, salt, attempt)) if prompt else None
    turn = {}
    try:
        due = start + job["gap"] * 1_000_000
        await asyncio.sleep(max(0, (due - monotonic_ns()) / 1e9))
        if task is not None and not task.done():
            task.cancel()
        async for _ in stream(example["final"], salt, turn):
            pass
        stop = monotonic_ns()
    finally:
        if task is not None:
            if not task.done():
                task.cancel()
            await asyncio.gather(task, return_exceptions=True)
    return {
        **job,
        "case": example["case"],
        "salt": salt,
        "start": start,
        "stop": stop,
        "turn": turn,
        "attempt": attempt,
        "cleanup": monotonic_ns(),
    }


async def collect(folder, output):
    info = config(True)
    encode = encoder(folder)
    examples = windows()
    ids = []
    for ex in examples:
        if any(len(encode(h)) >= BLOCK for h in ex["history"]):
            raise ValueError("omitted previous request might provide a hit")
        tokens = encode(ex["final"])
        if tokens != tokenize(ex["final"], PLAN):
            raise ValueError("server tokenization differs")
        ids.append(fingerprint(tokens))
    hashes = fixed_sources()
    prev = boundary()
    with output.open("x") as out:
        write(
            out,
            {
                **info,
                "sources": hashes,
                "token_ids": ids,
                "first": prev,
                "options": PLAN,
            },
        )
        for i, job in enumerate(jobs(), 1):
            row = await trial(examples[job["index"]], job, encode)
            after = boundary()
            write(out, {**row, "after": after})
            attempt = row["attempt"]
            print(
                i,
                row["case"],
                job["arm"],
                job["budget"],
                job["gap"],
                attempt["size"],
                int(after["prefix_cache_hits_total"] - prev["prefix_cache_hits_total"]),
                round((row["stop"] - row["start"]) / 1e6),
                "cancelled" if attempt.get("cancelled") else attempt["decision"],
                flush=True,
            )
            prev = after
    if hashes != fixed_sources() or info != config(True):
        raise ValueError("workload changed during replay")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    asyncio.run(collect(args.folder, args.output))
