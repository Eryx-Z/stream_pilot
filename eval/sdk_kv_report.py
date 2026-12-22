"""Verify the recorded SDK trials and rebuild paired latency and cache metrics."""

import argparse
import asyncio
import json
from collections import Counter, defaultdict
from itertools import batched
from pathlib import Path
from statistics import median

from architecture_repo import EXPECTED, SOURCE
from prefill_audit import audit_sdk
from prefill_probe import BLOCK
from prefill_report import counters, mean, p95, paired, read
from sdk_kv import CASES, jobs
from stream_trial import checksum

from streampilot.agent import replay_trace


def verify(row, sources, before):
    events = replay_trace(json.dumps(row["trace"]))
    turns, warm = row["turns"], row["prefill"]
    stats = counters(before, row["after"])
    stats["queried"] = int(
        row["after"]["prefix_cache_queries_total"]
        - before["prefix_cache_queries_total"]
    )
    formal = sum(t["usage"]["input_tokens"] for t in turns)
    generated = sum(t["usage"]["output_tokens"] for t in turns)
    # A cancellation can arrive after the server has processed the prefix.
    # Attribute the whole idle-to-idle counter delta, including aborted work.
    lower = len(turns) + warm["completed"]
    uncertain = warm["cancelled"] + warm["failed"]
    if (
        not lower <= stats["requests"] <= lower + uncertain
        or not generated + warm["completed"]
        <= stats["generated"]
        <= generated + warm["completed"] + uncertain
        or stats["prompt"] < formal + warm["prompt_tokens"]
        or (not uncertain and stats["prompt"] != formal + warm["prompt_tokens"])
        # Aborted prefill can be missing from prompt_tokens_total even
        # when every queried block was computed and reused by chat.
        or stats["computed"] + stats["hit"] != stats["queried"]
        or stats["queried"] < stats["prompt"]
        or (not uncertain and stats["queried"] != stats["prompt"])
        or (row["arm"] != "P" and any(warm.values()))
    ):
        raise ValueError("inconsistent engine and SDK counters")
    if (
        events[-1].at_ns != row["end_ns"] - row["start_ns"]
        or row["elapsed_ms"] != events[-1].at_ns / 1e6
        or sum(e.kind == "inference.started" for e in events) != len(turns)
        or any(
            not row["start_ns"]
            <= t["start"]
            <= t["first"]
            <= t["stop"]
            <= row["end_ns"]
            for t in turns
        )
    ):
        raise ValueError("inconsistent session times")
    if row["passed"]:
        calls = {c["name"]: c["value"] for c in row["calls"]}
        definition = calls["definition"]
        if (
            len(row["calls"]) != 3
            or events[-1].kind != "run.completed"
            or calls["run_check"] != EXPECTED["tests"]
            or definition["source_sha256"] != sources[str(SOURCE / calls["locate"])]
            or row["answer"] != row["expected"]
            or row["expected"] != f"PASS,{definition['line']}"
        ):
            raise ValueError("invalid successful task")
    last = max(c["stop"] for c in row["calls"])
    row["post_ms"] = (
        next(t["first"] for t in turns if t["start"] >= last) - last
    ) / 1e6
    stats["formal_requests"] = len(turns)
    stats["formal_tokens"] = formal
    row["stats"] = stats


def group(rows):
    result = {}
    for arm in "SAP":
        subset = [r for r in rows if r["arm"] == arm]
        times = [r["elapsed_ms"] for r in subset]
        engine, sdk = Counter(), Counter()
        for r in subset:
            engine.update(r["stats"])
            sdk.update(r["prefill"])
        result[arm] = {
            "n": len(times),
            "passed": sum(r["passed"] for r in subset),
            "mean_ms": mean(times),
            "median_ms": round(median(times), 2),
            "p95_ms": p95(times),
            "post_ms": mean([r["post_ms"] for r in subset]),
            "hit_sessions": sum(r["stats"]["hit"] > 0 for r in subset),
            "engine": engine,
            "sdk": sdk,
        }
    result["paired"] = {
        b + "_vs_" + a: paired(rows, a, b, "elapsed_ms") for a, b in ("SA", "AP", "SP")
    }
    return result


def report(path, check_sources=False):
    header, rows = read(path)
    schedule = list(jobs(len(rows) // (3 * len(CASES))))
    if (
        not schedule
        or schedule != header["jobs"]
        or 'enable_prefix_caching="True"' not in header["config"]
    ):
        raise ValueError("unexpected plan or cache mode")
    if check_sources:
        for name, digest in header["sources"].items():
            if checksum(Path(name)) != digest:
                raise ValueError(f"source changed since collection: {name}")
        asyncio.run(audit_sdk(rows))
    before = header["first"]
    for job, row in zip(schedule, rows, strict=True):
        if job != [row[k] for k in ("repeat", "case", "check_first", "arm")]:
            raise ValueError("trial order changed")
        verify(row, header["sources"], before)
        before = row["after"]
    groups = defaultdict(list)
    same_inputs = same_outputs = 0
    for triple in batched(rows, 3):
        arms = {r["arm"]: r["turns"] for r in triple}
        # Assign the entire triple by Append alone, independent of prefill success.
        size = arms["A"][-1]["usage"]["input_tokens"]
        groups["long" if size >= BLOCK else "short"].extend(triple)
        same_inputs += [t["prompt"] for t in arms["A"]] == [
            t["prompt"] for t in arms["P"]
        ]
        same_outputs += [t["output"] for t in arms["A"]] == [
            t["output"] for t in arms["P"]
        ]
    return {
        "archive_sha256": checksum(path),
        "block_tokens": BLOCK,
        "pairs": len(rows) // 3,
        "append_prefill_equal_inputs": same_inputs,
        "append_prefill_equal_outputs": same_outputs,
        "all": group(rows),
        "by_final_append_tokens": {
            name: group(items) for name, items in groups.items()
        },
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("path", type=Path)
    parser.add_argument("--check-sources", action="store_true")
    args = parser.parse_args()
    print(json.dumps(report(args.path, args.check_sources), sort_keys=True, indent=2))
