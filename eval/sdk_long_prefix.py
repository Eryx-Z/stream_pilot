"""Offline token-prefix diagnostic. Fixed model outputs, no latency prediction."""

import argparse
import asyncio
import json
from collections import Counter
from itertools import batched
from os.path import commonprefix
from pathlib import Path

import sdk_long as bench
from prefill_report import read
from sdk_long_report import audit
from stream_trial import checksum

from streampilot.agent import replay_trace
from streampilot.agent.protocol import freeze


def progress_last(wire):
    system, user = wire
    obj = json.loads(user["content"])
    progress = obj.pop("progress")
    obj["progress"] = progress
    content = freeze(obj, size=4 * 1024 * 1024, sort_keys=False)
    return [system, dict(user, content=content)]


def available(ids, previous):
    """Full blocks also present in at least one earlier formal input."""
    n = max((len(commonprefix([old, ids])) for old in previous), default=0)
    return min(len(ids) - 1, n) // bench.BLOCK * bench.BLOCK


async def analyze(rows, encode):
    data = {s: bench.index(s) for s in bench.CASES}
    result = {a: Counter() for a in "SAF"}
    matched = {a: Counter() for a in "SAF"}
    successful = {
        (r["job"]["target"], r["job"]["scenario"])
        for group in batched(rows, 3)
        if all(r["passed"] for r in group)
        for r in group
    }
    for row in rows:
        wires = []
        events = replay_trace(json.dumps(row["trace"]))
        await audit(row, data, events, wires)
        arm = row["job"]["arm"]
        totals = Counter()
        original, reordered = [], []
        revisions = [e.revision for e in events if e.kind == "inference.started"]
        for i, (wire, record, rev) in enumerate(
            zip(wires, row["turns"], revisions, strict=True)
        ):
            ids = encode(wire)
            if len(ids) != record["usage"]["input_tokens"]:
                raise ValueError("tokenizer disagreement")
            totals["verified"] += 1
            totals["formal_tokens"] += len(ids)
            totals["available"] += available(ids, original)
            if rev == 2:
                if revisions[i - 1] == 1:
                    totals["resets"] += 1
                    if (
                        len(wire[1]["content"].splitlines()) != 1
                        or json.loads(wire[1]["content"])["receipts"]
                    ):
                        raise ValueError("expected a fresh state after edit")
                totals["from_old_revision"] += available(
                    ids, original[: revisions.index(2)]
                )
            original.append(ids)
            if arm == "S":
                alt = encode(progress_last(wire))
                totals["progress_last_tokens"] += len(alt)
                totals["progress_last_available"] += available(alt, reordered)
                reordered.append(alt)
        result[arm].update(totals)
        if (row["job"]["target"], row["job"]["scenario"]) in successful:
            matched[arm].update(totals)
    return result, matched


def report(path, folder):
    header, rows = read(path)
    if header["sources"] != bench.sources() or [r["job"] for r in rows] != list(
        bench.jobs()
    ):
        raise ValueError("unexpected input or source revision")
    arms, matched = asyncio.run(analyze(rows, bench.encoder(folder)))
    return {
        "archive_sha256": checksum(path),
        "arms": arms,
        "matched_success": matched,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("path", type=Path)
    parser.add_argument("folder", type=Path)
    args = parser.parse_args()
    print(json.dumps(report(args.path, args.folder), sort_keys=True, indent=2))
