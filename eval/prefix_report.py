"""Reconstruct all four arms offline. Keep client latency and server counters separate."""

import argparse
import asyncio
import gzip
import json
from itertools import pairwise
from math import ceil
from pathlib import Path
from statistics import fmean, median
from unittest.mock import patch

import architecture_repo_report as oracle
from adaptive_report import wakeups
from agent_02 import fingerprint
from handoff_report import service
from prefix_study import ARMS, ROOT, pending_last, study
from prefix_tokens import ARCHIVE, SOURCE, prefixes
from stream_trial import checksum, seal

from streampilot._json import load_object
from streampilot.agent import replay_trace
from streampilot.providers.streaming import valid_usage


def stats(values):
    return {
        "mean": fmean(values),
        "median": median(values),
        "p95": sorted(values)[ceil(len(values) * 0.95) - 1],
    }


def metrics(root, totals):
    client = {
        "requests": totals["requests"],
        "incomplete": totals["incomplete"],
        "input": totals["input_tokens"],
        "output": totals["output_tokens"],
    }
    result = service(root, client)
    seal(study.ROOT / "server.json", result["server"])
    with gzip.open(root / "service.jsonl.gz") as stream:
        next(stream)
        queries = [
            p["prefix_cache_queries_total"]
            for p in map(load_object, stream)
            if "unavailable" not in p
        ]
    if any(b < a for a, b in pairwise(queries)):
        raise ValueError("prefix query counter reset")
    queried = int(queries[-1] - queries[0])
    hits = result["prefix_hits"]
    if not 0 <= hits <= queried:
        raise ValueError("invalid prefix hit count")
    gpu = root / "gpu.txt.gz"
    with gzip.open(gpu, "rt") as stream:
        samples = [line.split() for line in stream]
    if not samples or any(proc != "VLLM::EngineCore," for _, proc, _ in samples):
        raise ValueError("unexpected GPU process")
    times = [float(t) for t, _, _ in samples]
    if (
        abs(times[0] - result["start"]) > 3
        or abs(times[-1] - result["end"]) > 3
        or any(not 0 < b - a < 4 for a, b in pairwise(times))
    ):
        raise ValueError("GPU sampling gap")
    return {
        **result,
        "prefix_queries": queried,
        "hit_fraction": hits / queried if queried else None,
        "gpu_sha256": checksum(gpu),
        "gpu_samples": len(samples),
        "peak_engine_mib": max(int(value) for _, _, value in samples),
    }


async def audit(arm, jobs, expected):
    root = ROOT / arm
    path = root / "sessions.jsonl.gz"
    config = load_object((root / "config.json").read_bytes())
    enabled = arm.startswith("on")
    if config["enable_prefix_caching"] != str(enabled):
        raise ValueError("wrong cache mode")
    rows, first, followups, counts, prompts = [], [], [], [], []
    lengths = []

    def digest(messages):
        return fingerprint(
            pending_last(messages) if arm.endswith("-last") else messages
        )

    with gzip.open(path) as stream, patch.object(oracle, "fingerprint", digest):
        for job, row in zip(jobs, map(load_object, stream), strict=True):
            prompts.append([turn["input"] for turn in row["turns"]])
            for i, (turn, wire) in enumerate(
                zip(row["turns"], row["wire"], strict=True)
            ):
                usage = turn["usage"]
                if not valid_usage(usage):
                    raise ValueError("invalid token usage")
                # The historical oracle rejects any cache reuse. Check this
                # optional field here before passing it the original totals.
                lengths.append(usage["input_tokens"])
                counts.append(usage.pop("cached_tokens", None))
                (followups if i else first).append(
                    (wire["first"] - wire["start"]) / 1e6
                )
            record = await oracle.audit(job, row, expected[job["symbol"]])
            if job["schedule"] == "adaptive":
                events = replay_trace(json.dumps(row["trace"]))
                if sum(1 for _ in wakeups(events, validate=True)) != record["partial"]:
                    raise ValueError("adaptive wakeup mismatch")
            rows.append(record)
    totals = oracle.totals(rows)
    server = metrics(root, totals)
    reported = [n for n in counts if n is not None]
    if (not enabled and server["prefix_hits"]) or sum(reported) > server["prefix_hits"]:
        raise ValueError("inconsistent cache hit count")
    if len(reported) == len(counts) and sum(reported) != server["prefix_hits"]:
        raise ValueError("client/server cache disagreement")
    return (
        {
            "sessions_sha256": checksum(path),
            "config_sha256": checksum(root / "config.json"),
            "alignment_tokens": int(config["cache_hit_alignment_tokens"]),
            "totals": totals,
            "client_cache_reports": len(reported),
            "max_prompt": max(lengths),
            "service": server,
            "first_text_ms": stats(first + followups),
            "initial_ms": stats(first),
            "followup_ms": stats(followups),
            "session_s": stats([r["elapsed_ns"] / 1e9 for r in rows]),
            "checks": {
                key: oracle.totals([r for r in rows if r["check"] == key])
                for key in ("tests", "lint")
            },
        },
        rows,
        prompts,
    )


def control(mode):
    with (ROOT / f"probe-{mode}.jsonl").open("rb") as stream:
        previous = load_object(next(stream))
        seal(ROOT / mode / "config.json", load_object(next(stream)))
        trials = []
        for n, row in zip(
            (3000, 3000, 3000, 700, 700), map(load_object, stream), strict=True
        ):
            after = row["after"]
            if (
                row["repeat"] != n
                or not valid_usage(row["usage"])
                or after["requests"] != previous["requests"] + 1
            ):
                raise ValueError("invalid positive control")
            prompt = row["usage"]["input_tokens"]
            if after["prompt_tokens_total"] - previous["prompt_tokens_total"] != prompt:
                raise ValueError("control prompt counter mismatch")
            hits = int(
                after["prefix_cache_hits_total"] - previous["prefix_cache_hits_total"]
            )
            if not 0 <= hits <= prompt or (hits and mode == "off"):
                raise ValueError("invalid positive control hits")
            trials.append(
                {"tokens": prompt, "hits": hits, "first_text_ms": row["ttft_ms"]}
            )
            previous = after
        return trials


async def verify(*, create=False):
    plan = study.plan()
    seal(study.ROOT / "manifest.json", plan)
    expected = study.repo.symbols()
    arms, rows, prompts, pairs = {}, {}, {}, {}
    for arm in ARMS:
        arms[arm], rows[arm], prompts[arm] = await audit(arm, plan["jobs"], expected)
        result = arms[arm]
        print(
            arm,
            result["totals"]["strict"],
            "passed,",
            result["service"]["prefix_hits"],
            "tokens reused,",
            round(result["first_text_ms"]["median"], 2),
            "ms,",
            round(result["session_s"]["mean"], 3),
            "s",
        )
    for a, b in (
        ("off", "on"),
        ("off-last", "on-last"),
        ("off", "off-last"),
        ("on", "on-last"),
    ):
        saved = [
            (x["elapsed_ns"] - y["elapsed_ns"]) / 1e6
            for x, y in zip(rows[a], rows[b], strict=True)
        ]
        pairs[f"{b}_vs_{a}"] = {
            "saved_ms": stats(saved),
            "faster": sum(t > 0 for t in saved),
            "identical_prompts_by_session": sum(
                x == y for x, y in zip(prompts[a], prompts[b], strict=True)
            ),
        }
    report = {
        "sources": {
            str(p): checksum(p)
            for p in [
                Path("eval/prefix_study.py"),
                Path("eval/prefix_collect.sh"),
                Path("eval/prefix_probe.py"),
                ROOT / "probe-on.jsonl",
                ROOT / "probe-off.jsonl",
                ROOT / "plan.md",
                Path("eval/prefix_tokens.py"),
                Path("eval/prefix_report.py"),
                study.ROOT / "manifest.json",
                SOURCE,
                ARCHIVE,
            ]
        },
        "paired_prefixes": await prefixes(),
        "control": {mode: control(mode) for mode in ("off", "on")},
        "arms": arms,
        "pairs": pairs,
    }
    seal(ROOT / "summary.json", report, create=create)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--create", action="store_true")
    mode.add_argument("--verify", action="store_true")
    asyncio.run(verify(create=parser.parse_args().create))
