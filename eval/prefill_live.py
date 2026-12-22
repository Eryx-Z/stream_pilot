"""Interleaved live read+pytest trials on a dedicated loopback vLLM."""

import argparse
import asyncio
import json
from contextlib import aclosing
from dataclasses import asdict
from pathlib import Path
from time import monotonic_ns
from uuid import uuid4

import architecture_repo as repo
from agent_02 import fingerprint
from append_ablation import Context
from append_cache import boundary
from architecture_load import ENDPOINT
from prefill_cases import cases, encoder
from prefill_policy import select
from prefill_probe import config, one_token
from prefill_tasks import execute
from stream_trial import checksum

from streampilot.agent.local import _stream, options
from streampilot.providers.streaming import QWEN4, chat_deltas
from streampilot.providers.telemetry import Telemetry

ORDERS = ("ABDC", "BCAD", "CDBA", "DACB")


async def stream(messages, salt, record):
    """Keep the local adapter's wire format. Only add a per-session salt."""
    body = {"model": QWEN4, "messages": messages, "cache_salt": salt, **options()}
    profile = {"model": QWEN4, "max_output_tokens": body["max_tokens"]}
    telemetry = Telemetry(monotonic_ns)
    record.update(start=monotonic_ns(), prompt=fingerprint(messages), output="")
    try:
        async with (
            _stream(ENDPOINT + "/chat/completions", body) as res,
            aclosing(
                chat_deltas(res, profile, telemetry, context_tokens=65536)
            ) as parts,
        ):
            async for text in parts:
                if text:
                    record.setdefault("first", monotonic_ns())
                    record["output"] += text
                yield text
        record["usage"] = telemetry.fields["token_usage"]
    finally:
        record["stop"] = monotonic_ns()


async def dispatch(prompt, salt, log):
    log.update(request=monotonic_ns(), prompt=fingerprint(prompt))
    try:
        log["usage"] = await one_token(prompt, salt)
    except asyncio.CancelledError:
        log["cancelled"] = True
        raise
    except Exception as exc:
        log["error"] = type(exc).__name__
        raise
    finally:
        log["stop"] = monotonic_ns()


async def trial(symbol, check_first, arm, encode):
    salt = uuid4().hex
    context = Context("append")
    history, turns, attempts = [], [], []
    offered = set()

    async def model(messages):
        wire = context.render(messages)
        history.append(wire)
        turns.append({})
        async with aclosing(stream(wire, salt, turns[-1])) as parts:
            async for text in parts:
                yield text

    async def warm(window):
        if arm == "B" and window.inference_id in offered:
            return
        offered.add(window.inference_id)
        reads = [asdict(r) for r in window.receipts]
        waiting = [r.call.name for r in window.pending]
        budget = 0
        if not window.partial and waiting == ["run_check"]:
            budget = max(0, 2900 - (monotonic_ns() - origin) / 1e6)
        log = {
            "inference": window.inference_id,
            "idle": window.at_ns,
            "partial": window.partial,
            "reads": [r["call_id"] for r in reads],
            "pending": waiting,
            "budget_ms": budget,
        }
        attempts.append(log)
        prompt, log["decision"] = select(arm, history, reads, encode, budget_ms=budget)
        if prompt:
            await dispatch(prompt, salt, log)

    origin = monotonic_ns()
    row = await execute(
        symbol,
        check_first,
        model,
        None if arm == "A" else warm,
        include_history=arm == "B",
    )
    for turn, wire in zip(turns, history, strict=True):
        ids = encode(wire)
        turn.update(ids=fingerprint(ids), tokens=len(ids))
        if "usage" in turn and turn["usage"]["input_tokens"] != len(ids):
            raise ValueError("unexpected server token length")
    return {**row, "arm": arm, "salt": salt, "turns": turns, "attempts": attempts}


def source_hashes():
    paths = [
        *Path("src/streampilot").rglob("*.py"),
        *[
            Path("eval") / f"prefill_{name}.py"
            for name in ("live", "loop", "cases", "tasks", "policy", "probe")
        ],
        Path("eval/architecture_repo.py"),
        Path("eval/append_ablation.py"),
        Path("reports/incremental-prefill/gb10/plan.md"),
        *map(Path, repo.SUITE),
    ]
    return {str(p): checksum(p) for p in paths}


def write(out, row):
    print(
        json.dumps(row, separators=(",", ":"), sort_keys=True, allow_nan=False),
        file=out,
        flush=True,
    )


async def collect(folder, output, smoke):
    info = config(True)
    encode = encoder(folder)
    names = [r["case"] for r in await cases() if r["variant"] == "file"]
    jobs = [
        (name, i % 4 < 2, arm) for i, name in enumerate(names) for arm in ORDERS[i % 4]
    ]
    if smoke:
        jobs = [jobs[2], jobs[3]]
    before = boundary()
    sources = source_hashes()
    with output.open("x") as out:
        write(
            out,
            {
                **info,
                "sources": sources,
                "jobs": jobs,
                "first": before,
                "options": options(),
            },
        )
        for i, (symbol, first, arm) in enumerate(jobs):
            row = await trial(symbol, first, arm, encode)
            after = boundary()
            write(out, {**row, "after": after})
            hits = after["prefix_cache_hits_total"] - before["prefix_cache_hits_total"]
            print(
                i + 1,
                symbol,
                arm,
                row["passed"],
                round(row["elapsed_ms"]),
                int(hits),
                [t["tokens"] for t in row["turns"]],
                [a.get("decision") for a in row["attempts"]],
                flush=True,
            )
            before = after
    if source_hashes() != sources or info != config(True):
        raise ValueError("changed service or sources during collection")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--smoke", action="store_true")
    args = parser.parse_args()
    asyncio.run(collect(args.folder, args.output, args.smoke))
