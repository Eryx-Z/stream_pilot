"""Measure timing opportunities and observed follow-up reads from saved SDK traces.

An opportunity is a gap inside one model-issued batch, after both the first
completion and the end of the issuing stream. Gaps can overlap across batches.
Neither gap length nor starting a new read during a gap proves a time saving.
"""

import argparse
import csv
import json
from collections import defaultdict
from hashlib import sha256
from pathlib import Path

from streampilot.agent import replay_trace

_SETTLED = {
    "tool.completed",
    "tool.denied",
    "tool.duplicate",
    "tool.failed",
    "tool.timeout",
    "tool.coalesced",
}
_USAGE = ("input_tokens", "output_tokens", "total_tokens")


def _is_wait(output: str) -> bool:
    try:
        return json.loads(output) == {"type": "WAIT"}
    except json.JSONDecodeError:
        return False


def _usage(stats, requests, pending, eos):
    stats["requests"] += len(requests)
    stats["partial_requests"] += len(pending)
    for i, request in enumerate(requests, 1):
        turn = f"m{i}"
        partial = turn in pending
        wait = partial and turn in eos and _is_wait(request["output"])
        stats["waits"] += wait
        counts = request.get("counts") or {}
        if any(counts.get(k) is None for k in _USAGE):
            stats["missing_usage"] += 1
            continue
        for k in _USAGE:
            stats[k] += counts[k]
        if partial:
            stats["partial_tokens"] += counts["total_tokens"]
        if wait:
            stats["wait_tokens"] += counts["total_tokens"]


def _gap(stats, ids, completed, settled, eos):
    first = min((completed[c] for c in ids if c in completed), default=None)
    if eos is None or first is None or not all(c in settled for c in ids):
        return
    gap = max(settled[c] for c in ids) - max(first, eos)
    if gap > 0:
        stats["opportunities"] += 1
        stats["gap_ms"] += gap / 1e6
        stats["max_gap_ms"] = max(stats["max_gap_ms"], gap / 1e6)
        for ms in (20, 100, 500):
            stats[f"over_{ms}ms"] += gap > ms * 1_000_000


def _session(stats, session):
    events = replay_trace(json.dumps(session["trace"]))
    receipts = {r["call_id"]: r for r in session["receipts"]}
    batches = defaultdict(list)
    eos, started, completed, settled, pending = {}, {}, {}, {}, {}
    for event in events:
        kind, source, ns = event.kind, event.source, event.at_ns
        if kind == "inference.completed":
            eos[source] = ns
        elif kind == "tool.proposed":
            batches[source.split(".")[0]].append(source)
        elif kind == "tool.started":
            started[source] = ns
        elif kind in _SETTLED:
            settled[source] = ns
            if kind == "tool.completed":
                completed[source] = ns
        elif kind == "reads.pending":
            pending[source] = event.detail.split(",")

    _usage(stats, session["requests"], pending, eos)
    stats["tools"] += len(started)
    stats["completed_tools"] += len(completed)
    stats["read_batches"] += len(batches)
    seen = set()
    for turn, ids in batches.items():
        if len(ids) > 1:
            stats["multiread_batches"] += 1
            _gap(stats, ids, completed, settled, eos.get(turn))

        # A partial turn may issue multiple reads, or may start after the
        # original batch has drained. Count actual starts, not proposals.
        last = max((settled.get(c, 0) for c in pending.get(turn, ())), default=0)
        novel = early = False
        for c in ids:
            if c not in started:
                continue
            stats["partial_calls"] += turn in pending
            if c not in receipts:
                continue
            receipt = receipts[c]
            stats["tests"] += receipt["call"]["name"] == "test"
            key = json.dumps(receipt["call"], sort_keys=True)
            repeated = key in seen
            seen.add(key)
            stats["repeated_tools"] += repeated
            value = receipt["value"]
            if (
                turn not in pending
                or repeated
                or c not in completed
                or receipt["error"]
                or (isinstance(value, dict) and "error" in value)
            ):
                continue
            stats["novel_calls"] += 1
            novel = True
            if started[c] < last:
                stats["early_calls"] += 1
                early = True
        stats["novel_turns"] += novel
        stats["early_turns"] += early


def metrics(row: dict) -> dict:
    """Summarize one attempt. Usage totals cover metered requests only."""
    stats = {
        "instance_id": row["instance_id"],
        "mode": row["mode"],
        "reason": row["reason"],
        "wall_ms": row["wall_ms"],
        "patch_bytes": len(row["model_patch"].encode()),
        "sessions": len(row["sessions"]),
        "requests": 0,
        "input_tokens": 0,
        "output_tokens": 0,
        "total_tokens": 0,
        "missing_usage": 0,
        "tools": 0,
        "repeated_tools": 0,
        "completed_tools": 0,
        "tests": 0,
        "read_batches": 0,
        "multiread_batches": 0,
        "opportunities": 0,
        "gap_ms": 0,
        "max_gap_ms": 0,
        "over_20ms": 0,
        "over_100ms": 0,
        "over_500ms": 0,
        "partial_requests": 0,
        "partial_tokens": 0,
        "waits": 0,
        "wait_tokens": 0,
        "partial_calls": 0,
        "novel_calls": 0,
        "early_calls": 0,
        "novel_turns": 0,
        "early_turns": 0,
    }
    for session in row["sessions"]:
        _session(stats, session)
    stats["gap_ms"] = round(stats["gap_ms"], 6)
    return stats


def attempts(runs: Path, grade_file: Path | None = None):
    """Yield the original attempt and statistics with the corresponding verdict."""
    grades = {}
    if grade_file:
        for line in grade_file.read_text().splitlines():
            grade = json.loads(line)
            key = grade["instance_id"], grade["mode"]
            if key in grades:
                raise ValueError(f"duplicate grade: {key}")
            grades[key] = grade

    for path in sorted(runs.glob("*.[ABC].json")):
        row = json.loads(path.read_text())
        stats = metrics(row)
        key = stats["instance_id"], stats["mode"]
        if path.name != f"{key[0]}.{key[1]}.json":
            raise ValueError(f"attempt does not match file: {path}")
        grade = grades.get(key, {})
        if (
            "patch_sha256" in grade
            and grade["patch_sha256"] != sha256(row["model_patch"].encode()).hexdigest()
        ):
            raise ValueError(f"grade does not match patch: {key}")
        if (
            "image_id" in grade
            and "image_id" in row
            and grade["image_id"] != row["image_id"]
        ):
            raise ValueError(f"grading image differs from attempt: {key}")
        stats.update(resolved=grade.get("resolved"), grade_status=grade.get("status"))
        yield row, stats


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--runs", type=Path, required=True)
    parser.add_argument("--grades", type=Path)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args(argv)
    rows = [stats for _, stats in attempts(args.runs, args.grades)]
    if not rows:
        parser.error("no attempts found")
    with args.out.open("w", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=rows[0], lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


if __name__ == "__main__":
    main()
