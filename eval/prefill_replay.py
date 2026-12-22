"""Real GPU with fixed final inputs and scheduled tool-response gaps."""

import argparse
import asyncio
import json
from pathlib import Path
from time import monotonic_ns
from uuid import uuid4

from agent_02 import fingerprint
from append_cache import boundary
from prefill_cases import cases, encoder
from prefill_live import ORDERS, dispatch, source_hashes, stream, write
from prefill_policy import select
from prefill_probe import BLOCK, PLAN, config, one_token
from prefix_tokens import tokenize
from stream_trial import checksum, seal


def batches():
    # Indices into the archived (source file, line only) pairs.
    for i, gap in enumerate((100, 500, 1500, 2500)):
        for arm in ORDERS[i]:
            yield {
                "phase": "single",
                "index": i,
                "arm": arm,
                "gap": gap,
                "budget": gap,
                "samples": [0],
            }
    for i, indices in enumerate(
        ((0, 4, 8, 3), (2, 10, 12, 7), (6, 14, 16, 1), (18, 4, 20, 15))
    ):
        for arm in ORDERS[i]:
            yield {
                "phase": "mixed",
                "index": i,
                "arm": arm,
                "gap": 500 if i == 3 else 1500,
                "budget": 1500,
                "samples": list(indices),
            }


def proposal(example, job, encode):
    # Use only the previously rendered prompt and the early receipt.
    delta = json.loads(example["probe"][-1]["content"].splitlines()[-1])
    return select(
        job["arm"],
        example["history"],
        delta["append"]["receipts"],
        encode,
        budget_ms=job["budget"],
    )


async def replay(example, job, encode, start):
    salt = uuid4().hex
    prompt, decision = proposal(example, job, encode)
    attempt = {"decision": decision}
    task = asyncio.create_task(dispatch(prompt, salt, attempt)) if prompt else None
    turn = {}
    try:
        await asyncio.sleep(
            max(0, (start + job["gap"] * 1_000_000 - monotonic_ns()) / 1e9)
        )
        if task is not None and not task.done():
            task.cancel()
        async for _ in stream(example["final"], salt, turn):
            pass
    finally:
        if task is not None:
            if not task.done():
                task.cancel()
            await asyncio.gather(task, return_exceptions=True)
    if "error" in attempt:
        raise RuntimeError(attempt)
    return {
        "case": example["case"],
        "variant": example["variant"],
        "salt": salt,
        "attempt": attempt,
        "turn": turn,
    }


async def collect(folder, path):
    info = config(True)
    fixtures = await cases()
    encode = encoder(folder)
    jobs = list(batches())
    tokens = {}
    for i in sorted({i for j in jobs for i in j["samples"]}):
        example = fixtures[i]
        if any(len(encode(w)) > BLOCK for w in example["history"]):
            raise ValueError("a skipped history request could supply a hit")
        ids = encode(example["final"])
        if ids != tokenize(example["final"], PLAN):
            raise ValueError("server tokenizer differs")
        tokens[i] = fingerprint(ids)
    sources = source_hashes()
    for src in (
        Path(__file__).relative_to(Path.cwd()),
        Path("reports/incremental-prefill/gb10/replay-plan.md"),
    ):
        sources[str(src)] = checksum(src)
    prev = boundary()
    with path.open("x") as out:
        write(out, {**info, "sources": sources, "token_ids": tokens, "first": prev})
        for job in jobs:
            start = monotonic_ns()
            rows = await asyncio.gather(
                *(replay(fixtures[i], job, encode, start) for i in job["samples"])
            )
            stop = monotonic_ns()
            after = boundary()
            write(
                out,
                {
                    "start": start,
                    "stop": stop,
                    "job": job,
                    "rows": rows,
                    "after": after,
                },
            )
            print(
                job["phase"],
                job["index"],
                job["arm"],
                round((stop - start) / 1e6),
                int(after["prefix_cache_hits_total"] - prev["prefix_cache_hits_total"]),
                [r["attempt"]["decision"] for r in rows],
                sum(bool(r["attempt"].get("cancelled")) for r in rows),
                flush=True,
            )
            prev = after
    if info != config(True):
        raise ValueError("service changed")


async def boundary_sweep(folder):
    """Supplementary check after observing a full hit for exactly one block."""
    encode = encoder(folder)
    case = (await cases())[0]
    ids = encode(case["probe"])
    final = case["final"]
    first = prev = boundary()
    rows = []
    for blocks in (1, 3):
        for offset in (-1, 0, 1):
            n = blocks * BLOCK + offset
            salt = uuid4().hex
            for prompt in (ids[:n], final):
                usage = await one_token(prompt, salt)
                after = boundary(prev["requests"] + 1)
                rows.append(
                    {
                        "warm_length": n,
                        "salt": salt,
                        "usage": usage,
                        "prompt": fingerprint(prompt),
                        "after": after,
                    }
                )
                print(
                    n,
                    usage["prompt_tokens"],
                    int(
                        after["prefix_cache_hits_total"]
                        - prev["prefix_cache_hits_total"]
                    ),
                    flush=True,
                )
                prev = after
    return {**config(True), "first": first, "rows": rows}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--sweep", action="store_true")
    args = parser.parse_args()
    if args.output.exists():
        raise FileExistsError(args.output)
    if args.sweep:
        config(True)
        seal(args.output, asyncio.run(boundary_sweep(args.folder)), create=True)
    else:
        asyncio.run(collect(args.folder, args.output))
