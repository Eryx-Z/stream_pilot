"""Rebuild every published E0/E2 request and effect offline with the pinned upstream clock."""

import argparse
import gzip
import os
import re
import sys
from pathlib import Path
from tempfile import TemporaryDirectory

from streampilot_benchmarks._json import digest, encode
from streampilot_benchmarks.asynctool.agent import OutputLimit
from streampilot_benchmarks.asynctool.clock import Clock
from streampilot_benchmarks.asynctool.paired import load
from streampilot_benchmarks.asynctool.paired_report import read_results
from streampilot_benchmarks.asynctool.pilot import trial
from streampilot_benchmarks.benchmarks import ROOT, verify_source


def replay(m, row, dest, manager):
    # Hand the policy only the next response, after binding the exact rendered input.
    requests = iter(row["requests"])

    def recorded(messages):
        item = next(requests, None)
        if item is None or digest(messages) != item["request"]:
            raise ValueError(f"request mismatch in {dest.name}")
        result = {
            k: item[k] for k in ("response", "input_tokens", "output_tokens", "latency")
        }
        if item["limited"]:
            result["response"] = OutputLimit(result["response"])
        return result

    actual = trial(m, row["task"], row["arm"], dest, recorded, manager, Clock)
    # Fresh SQLite run IDs, times and commit IDs differ. Each set is checked against
    # its own deliveries and readbacks by the independent scorer.
    if next(requests, None) is not None or not actual["evidence_ok"]:
        raise ValueError(f"incomplete replay in {dest.name}")
    for key, value in actual.items():
        if key in ("latency", "deliveries", "commits", "executions"):
            continue
        if encode(value) != encode(row[key]):
            raise ValueError(f"{dest.name} diverged at {key}")
    keys = ("target", "before_hash", "after_hash", "before_etag", "etag")
    for a, b in zip(actual["commits"], row["commits"], strict=True):
        if any(a[k] != b[k] for k in keys):
            raise ValueError(f"changed service effect in {dest.name}")


def verify(root):
    m = load(root / "manifest.json", for_comparison=True)
    if os.getenv("PYTHONHASHSEED") != str(m["hash_seed"]):
        raise ValueError("set PYTHONHASHSEED to the manifest value")
    _, rows = read_results(m, root)
    if None in rows:
        raise ValueError("incomplete set of assignments")
    source = (ROOT / "asynctool").resolve()
    verify_source("asynctool", source)
    sys.path.insert(0, str(source / "AsyncTool"))
    from extractManager import ExtractManager

    with TemporaryDirectory() as path:
        for i, row in enumerate(rows):
            replay(m, row, Path(path) / str(i), ExtractManager())
    print(
        m["experiment"],
        len(rows),
        "trials,",
        sum(len(r["requests"]) for r in rows),
        "requests,",
        sum(len(r["commits"]) for r in rows),
        "commits verified",
    )
    return [request for row in rows for request in row["requests"]]


def check_timings(path, requests, *continuations):
    """Serial requests in manifest order. Task IDs restart with a fresh server."""
    start = 0
    for log in (path, *continuations):
        with gzip.open(log, "rt", encoding="utf-8") as stream:
            lines = list(stream)
        if not lines or len(lines) % 3:
            raise ValueError("incomplete server timing log")
        end = start + len(lines) // 3
        _check_session(lines, requests[start:end])
        start = end
    if start != len(requests):
        raise ValueError("incomplete server timing log")


def _check_session(lines, requests):
    pattern = re.compile(
        r"\| task (\d+) \|\s*(prompt eval|eval|total) time =\s*[.0-9]+ ms /\s*(\d+) tokens"
    )
    matches = [pattern.search(line) for line in lines]
    if len(matches) != 3 * len(requests) or not all(matches):
        raise ValueError("incomplete server timing log")
    seen = set()
    for i, r in enumerate(requests):
        batch = [entry.groups() for entry in matches[3 * i : 3 * i + 3]]
        task = batch[0][0]
        if task in seen or batch != [
            (task, "prompt eval", str(r["input_tokens"])),
            (task, "eval", str(r["output_tokens"])),
            (task, "total", str(r["input_tokens"] + r["output_tokens"])),
        ]:
            raise ValueError(f"server usage mismatch at request {i + 1}")
        seen.add(task)
    print(len(seen), "server timings and token counts verified")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("results", type=Path, nargs="+")
    parser.add_argument("--timings", type=Path, nargs="+")
    args = parser.parse_args()
    requests = [request for root in args.results for request in verify(root)]
    if args.timings:
        check_timings(args.timings[0], requests, *args.timings[1:])
