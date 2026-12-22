"""Recompute paired SDK performance from batch boundaries and session traces."""

import argparse
import asyncio
import json
from collections import Counter
from itertools import batched
from pathlib import Path
from statistics import median

from prefill_audit import audit_sdk
from prefill_live import source_hashes
from prefill_probe import BLOCK
from prefill_report import counters, mean, p95, read
from sdk_concurrency import CASES, jobs
from stream_trial import checksum

from streampilot.agent import replay_trace
from streampilot.agent.local import options


def reconcile(before, batch):
    rows = batch["rows"]
    stats = counters(before, batch["after"])
    queried = int(
        batch["after"]["prefix_cache_queries_total"]
        - before["prefix_cache_queries_total"]
    )
    formal = [t for r in rows for t in r["turns"]]
    warm = [r["prefill"] for r in rows]
    prompt = sum(t["usage"]["input_tokens"] for t in formal) + sum(
        w["prompt_tokens"] for w in warm
    )
    completed = sum(w["completed"] for w in warm)
    uncertain = sum(w["cancelled"] + w["failed"] for w in warm)
    output = sum(t["usage"]["output_tokens"] for t in formal) + completed
    minimum = len(formal) + completed
    if (
        not minimum <= stats["requests"] <= minimum + uncertain
        or not output <= stats["generated"] <= output + uncertain
        or stats["prompt"] < prompt
        or (not uncertain and (stats["prompt"] != prompt or queried != prompt))
        or queried < stats["prompt"]
        or stats["computed"] + stats["hit"] != queried
    ):
        raise ValueError("unexpected batch counters")
    stats.update(
        {
            "formal": len(formal),
            "queried": queried,
            "formal_tokens": sum(t["usage"]["input_tokens"] for t in formal),
            "remote": sum(len(r["remote"]) for r in rows),
            "local": sum(len(r["local"]) for r in rows),
        }
    )
    for name in ("completed", "failed", "skipped", "cancelled"):
        stats[name] = sum(w[name] for w in warm)
    return stats


def verify(header, batches, check_sources):
    if (
        list(jobs()) != header["jobs"]
        or header["options"] != options()
        or 'enable_prefix_caching="True"' not in header["config"]
        or f'cache_hit_alignment_tokens="{BLOCK}"' not in header["config"]
    ):
        raise ValueError("unexpected workload")
    if check_sources:
        sources = source_hashes()
        for path in (
            "eval/sdk_kv.py",
            "eval/sdk_concurrency.py",
            "reports/kv-cache/replay.py",
            "reports/sdk-concurrency/plan.md",
        ):
            sources[path] = checksum(Path(path))
        for name, digest in sources.items():
            if header["sources"].get(name) != digest:
                raise ValueError(f"changed source: {name}")
        asyncio.run(audit_sdk([row for batch in batches for row in batch["rows"]]))
    before, stop = header["first"], 0
    namespaces = set()
    for job, batch in zip(header["jobs"], batches, strict=True):
        if job != batch["job"] or batch["start"] < stop:
            raise ValueError("overlapping batches or changed schedule")
        for i, row in zip(job["indices"], batch["rows"], strict=True):
            events = replay_trace(json.dumps(row["trace"]))
            if (
                row["case"] != CASES[i]
                or row["check_first"] != (i % 4 < 2)
                or row["arm"] != job["arm"]
                or not batch["start"]
                <= row["start_ns"]
                < row["end_ns"]
                <= batch["stop"]
                or events[-1].at_ns != row["end_ns"] - row["start_ns"]
                or row["elapsed_ms"] != events[-1].at_ns / 1e6
                or row["passed"]
                != (
                    events[-1].kind == "run.completed"
                    and row["answer"] == row["expected"]
                    and len(row["calls"]) == 3
                )
                or len(row["namespaces"]) != len(row["turns"])
                or len(set(row["namespaces"])) != 1
                or row["namespaces"][0] in namespaces
            ):
                raise ValueError("invalid trial or cache isolation")
            namespaces.add(row["namespaces"][0])
            warm = row["prefill"]
            attempts = sum(
                warm[k] for k in ("completed", "failed", "skipped", "cancelled")
            )
            if (
                (row["arm"] == "A" and (row["remote"] or any(warm.values())))
                or (row["arm"] != "F" and row["local"])
                or (
                    row["arm"] == "F"
                    and not attempts - warm["cancelled"]
                    <= len(row["local"])
                    <= attempts
                )
                or not 2 * warm["completed"] <= len(row["remote"]) <= 2 * attempts
                or warm["prompt_tokens"] % BLOCK
                or any(
                    not row["start_ns"] <= t["request"] <= t["end"] <= row["end_ns"]
                    for t in row["remote"]
                )
            ):
                raise ValueError("wrong prefill arm")
            if (
                row["arm"] == "F"
                and len(row["local"]) == 1
                and row["remote"]
                and "tokens" in row["remote"][0]
                and row["remote"][0]["tokens"] != row["local"][0]["tokens"]
            ):
                raise ValueError("tokenizer disagreement")
        batch["stats"] = reconcile(before, batch)
        before, stop = batch["after"], batch["stop"]


def timing(rows):
    post, checks = [], []
    for row in rows:
        last = max((c["stop"] for c in row["calls"]), default=None)
        if last is not None:
            first = next(
                (
                    t["first"]
                    for t in row["turns"]
                    if t["start"] >= last and "first" in t
                ),
                None,
            )
            if first is not None:
                post.append((first - last) / 1e6)
        checks.extend(
            (c["stop"] - c["start"]) / 1e6
            for c in row["calls"]
            if c["name"] == "run_check"
        )
    return {
        "mean_ms": mean([r["elapsed_ms"] for r in rows]),
        "post_n": len(post),
        "post_ms": mean(post) if post else None,
        "pytest_ms": mean(checks) if checks else None,
    }


def summarize(batches):
    result = {}
    for arm in "APF":
        group = [b for b in batches if b["job"]["arm"] == arm]
        rows = [r for b in group for r in b["rows"]]
        times = [r["elapsed_ms"] for r in rows]
        duration = sum(b["stop"] - b["start"] for b in group) / 1e9
        passed = sum(r["passed"] for r in rows)
        total = Counter()
        for b in group:
            total.update(b["stats"])
        result[arm] = {
            "batches": len(group),
            "sessions": len(rows),
            "passed": passed,
            **timing(rows),
            "median_ms": round(median(times), 2),
            "p95_ms": p95(times),
            "seconds": round(duration, 3),
            "success_per_min": round(60 * passed / duration, 2),
            "totals": total,
        }
    pairs, durations = [], []
    for triple in batched(batches, 3):
        durations.append({b["job"]["arm"]: b["stop"] - b["start"] for b in triple})
        by_arm = {b["job"]["arm"]: b["rows"] for b in triple}
        for a, p, f in zip(by_arm["A"], by_arm["P"], by_arm["F"], strict=True):
            pairs.append({"A": a, "P": p, "F": f})
    result["paired_batches"] = {}
    for baseline, candidate in ("AP", "AF", "PF"):
        savings = [(d[baseline] - d[candidate]) / 1e6 for d in durations]
        result["paired_batches"][f"{candidate}_vs_{baseline}"] = {
            "faster": sum(delta > 0 for delta in savings),
            "median_saved_ms": round(median(savings), 2),
            "n": len(savings),
        }
    for field in ("prompt", "output"):
        result[f"same_{field}_PF"] = sum(
            [t[field] for t in pair["P"]["turns"]]
            == [t[field] for t in pair["F"]["turns"]]
            for pair in pairs
        )
    previews = [
        (pair["P"]["remote"][0]["tokens"], pair["F"]["local"][0]["tokens"])
        for pair in pairs
        if pair["P"]["remote"]
        and "tokens" in pair["P"]["remote"][0]
        and len(pair["F"]["local"]) == 1
    ]
    result["preview_comparisons"] = len(previews)
    result["same_preview_length_PF"] = sum(p == f for p, f in previews)
    small = [
        pair
        for pair in pairs
        if len(pair["F"]["local"]) == 1 and pair["F"]["local"][0]["tokens"] < BLOCK
    ]
    if small:
        result["short_preview"] = {
            "n": len(small),
            "crossed_after_tool": sum(
                pair["F"]["turns"][-1]["usage"]["input_tokens"] >= BLOCK
                for pair in small
            ),
            "remote_P": sum(len(pair["P"]["remote"]) for pair in small),
            "remote_F": sum(len(pair["F"]["remote"]) for pair in small),
            "mean_prefill_ms": {
                arm: mean([pair[arm]["prefill"]["elapsed_ms"] for pair in small])
                for arm in "PF"
            },
        }
    result["same_batch_hits_PF"] = sum(
        len({b["stats"]["hit"] for b in triple if b["job"]["arm"] in "PF"}) == 1
        for triple in batched(batches, 3)
    )
    result["length"] = {}
    for key, long in (("short", False), ("long", True)):
        subset = [
            p
            for p in pairs
            if (p["A"]["turns"][-1]["usage"]["input_tokens"] >= BLOCK) == long
        ]
        if subset:
            result["length"][key] = {
                arm: {
                    "n": len(subset),
                    **timing([p[arm] for p in subset]),
                    "remote": sum(len(p[arm]["remote"]) for p in subset),
                }
                for arm in "APF"
            }
    return result


def report(path, check_sources=False):
    header, batches = read(path)
    verify(header, batches, check_sources)
    return {
        "archive_sha256": checksum(path),
        "levels": {
            str(n): summarize([b for b in batches if len(b["rows"]) == n])
            for n in (1, 2, 4)
        },
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("path", type=Path)
    parser.add_argument("--check-sources", action="store_true")
    args = parser.parse_args()
    print(json.dumps(report(args.path, args.check_sources), sort_keys=True, indent=2))
