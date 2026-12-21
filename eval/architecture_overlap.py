"""Replay one audited JSONL turn under B/C/D. No model or tool execution."""

import argparse
import asyncio
import gzip
import json
from collections import Counter
from hashlib import sha256
from pathlib import Path
from statistics import fmean, median

from architecture import run_policy
from architecture_fixtures import _loop
from architecture_plan import PROFILES
from stream_trial import seal

from streampilot.agent import ReadTool, ToolCall
from streampilot.agent.protocol import _parse


def exclusion(row):
    """Do not select on final success. Only the first stream and its reads matter."""
    turn = row["turns"][0]
    if not turn["eos"]:
        return "incomplete_stream"
    try:
        frames = [_parse(line) for line in turn["output"].split("\n") if line.strip()]
    except (TypeError, ValueError):
        return "malformed_stream"
    if not frames or not all(isinstance(frame, ToolCall) for frame in frames):
        return "not_read_only"
    complete = [
        e["source"]
        for e in row["trace"]["events"]
        if e["kind"] == "tool.completed" and e["source"].startswith("m1.")
    ]
    if len(complete) != len(frames):
        return "incomplete_read"
    return None


async def _measure(policy, turn, wire, readings, grace_ms):
    """Reproduce newline releases, not intermediate chunks that cannot start work."""
    clock = asyncio.get_running_loop().time
    start = clock()
    result = {}
    lines = turn["output"].split("\n")
    frames = [_parse(line) for line in lines if line.strip()]
    queue = iter(zip(frames, readings, strict=True))

    def elapsed_ms():
        return round((clock() - start) * 1000, 6)

    async def model(request):
        if "first_ms" in result:
            if "next_ms" not in result:
                state = json.loads(request[1]["content"])
                result.update(
                    next_ms=elapsed_ms(),
                    receipts=[r["call_id"] for r in state["receipts"]],
                    pending=[p["call_id"] for p in state["pending"]],
                )
            # No second model output. The runtime may drain outstanding reads.
            return
        previous = wire["start"]
        for line, release in zip(lines[:-1], wire["lines"], strict=True):
            await asyncio.sleep((release - previous) / 1e9)
            previous = release
            yield line + "\n"
        await asyncio.sleep((wire["end"] - previous) / 1e9)
        if lines[-1]:
            yield lines[-1]

    async def read(call):
        expected, record = next(queue)
        if call != expected:
            raise ValueError("reordered read")
        result.setdefault("first_ms", elapsed_ms())
        await asyncio.sleep((record["stop"] - record["start"]) / 1e9)
        return record["value"]

    tools = {f.name: ReadTool(read, lambda *_: True) for f in frames}
    run = await run_policy(
        policy,
        "replay",
        model,
        tools,
        verify=lambda *_: False,
        partial_grace_s=grace_ms / 1000,
    )
    if "next_ms" not in result or any(
        e.kind in ("tool.failed", "tool.timeout") for e in run.events
    ):
        raise ValueError(f"replay divergence in {policy}")
    return result


def replay(row, *, grace_ms):
    """Python's asyncio loop advances only to scheduled events, without wall sleeps."""
    if reason := exclusion(row):
        raise ValueError(reason)
    sources = [
        e["source"] for e in row["trace"]["events"] if e["kind"] == "tool.started"
    ]
    reads = [
        r for k, r in zip(sources, row["calls"], strict=True) if k.startswith("m1.")
    ]
    result = {}
    for policy in "BCD":
        with asyncio.Runner(loop_factory=_loop) as runner:
            result[policy] = runner.run(
                _measure(policy, row["turns"][0], row["wire"][0], reads, grace_ms)
            )
    return result


def summarize(rows):
    first = [r["B"]["first_ms"] - r["C"]["first_ms"] for r in rows]
    ready = [r["B"]["next_ms"] - r["C"]["next_ms"] for r in rows]
    partial = [r["C"]["next_ms"] - r["D"]["next_ms"] for r in rows]
    return {
        "turns": len(rows),
        "C_first_mean_lead_ms": fmean(first),
        "C_next_mean_lead_ms": fmean(ready),
        "C_next_median_lead_ms": median(ready),
        "C_changed_arrival_order": sum(
            r["B"]["receipts"] != r["C"]["receipts"] for r in rows
        ),
        "D_next_mean_lead_over_C_ms": fmean(partial),
        "D_partial": sum(bool(r["D"]["pending"]) for r in rows),
    }


def analyze(folder):
    """The raw archive must match the separately audited complete stage."""
    summary = json.loads((folder / "summary.json").read_bytes())
    backend = json.loads((folder / "backend.json").read_bytes())
    with gzip.open(folder / "trials.jsonl.gz") as stream:
        data = stream.read()
    if sha256(data).hexdigest() != summary["trials_sha256"]:
        raise ValueError("changed trials")
    profiles = {}
    rows = list(map(json.loads, data.splitlines()))
    for profile in PROFILES:
        skipped, trials = Counter(), []
        for row in rows:
            if row["names"]["profile"] != profile:
                continue
            if reason := exclusion(row):
                skipped[reason] += 1
                continue
            times = replay(row, grace_ms=backend["partial_grace_ms"])
            trials.append({"index": row["index"], **times})
        profiles[profile] = {
            "skipped": skipped,
            "summary": summarize(trials),
            "trials": trials,
        }
    return profiles


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--create", action="store_true")
    args = parser.parse_args()
    result = analyze(args.root)
    seal(args.root / "overlap.json", result, create=args.create)
    for profile, data in result.items():
        print(profile, data["summary"], data["skipped"])
