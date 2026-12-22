"""Audit both live arms and every one-token prefill window without a server."""

import argparse
import asyncio
import gzip
import json
from collections import Counter, defaultdict
from itertools import groupby, pairwise
from math import ceil
from pathlib import Path
from random import Random
from statistics import median

from agent_02 import fingerprint
from append_ablation import ARMS, REPEATS
from append_ablation_report import audit, paired_interval
from append_cache import REPORT, TaggedContext, prepare
from append_long import jobs
from append_sizes import SIZES, manifest, sized_jobs
from stream_trial import checksum, seal

FIELDS = {
    "requests": "requests",
    "input": "prompt_tokens_total",
    "output": "generation_tokens_total",
    "preemptions": "num_preemptions_total",
    "queries": "prefix_cache_queries_total",
    "hits": "prefix_cache_hits_total",
    "computed": "request_prefill_kv_computed_tokens_sum",
    "computed_count": "request_prefill_kv_computed_tokens_count",
    "prefill_s": "request_prefill_time_seconds_sum",
    "ttft_s": "time_to_first_token_seconds_sum",
    "ttft_count": "time_to_first_token_seconds_count",
}


def read(path):
    return json.loads(path.read_bytes())


def window(before, after, n, enabled):
    if before["t"] >= after["t"] or any(
        point["num_requests_running"] or point["num_requests_waiting"]
        for point in (before, after)
    ):
        raise ValueError("invalid idle boundaries")
    d = Counter({key: after[name] - before[name] for key, name in FIELDS.items()})
    if (
        min(d.values()) < 0
        or d["requests"] != n
        or d["computed_count"] != n
        or d["ttft_count"] != n
        or d["preemptions"]
        or d["queries"] != (d["input"] if enabled else 0)
        or d["hits"] > d["queries"]
        or d["computed"] + d["hits"] != d["input"]
    ):
        raise ValueError(f"inconsistent window for {n} requests: {d}")
    return d


def timing(values):
    return {
        "n": len(values),
        "median": median(values),
        "p95": sorted(values)[ceil(0.95 * len(values)) - 1],
    }


def totals(counts):
    return {
        **counts,
        "mean_ttft_ms": 1000 * counts["ttft_s"] / counts["ttft_count"],
        "mean_prefill_ms": 1000 * counts["prefill_s"] / counts["computed_count"],
    }


def matched_start(records, grades):
    """Post-hoc sensitivity check. Never exclude these pairs from primary scores."""
    pairs = defaultdict(dict)
    for row in records:
        job = row["names"]
        pairs[job["repeat"], job["after"]][job["arm"]] = row["turns"]
    same = set()
    for key, pair in pairs.items():
        a, b = (pair[arm] for arm in ARMS)
        if (
            min(len(a), len(b)) > 1
            and a[0]["output"] == b[0]["output"]
            and a[1]["input"] == b[1]["input"]
        ):
            same.add(key)
    return {
        "pairs": len(same),
        "passed": {
            arm: sum(
                r["passed"]
                for r in grades["sessions"]
                if r["arm"] == arm and (r["repeat"], r["after"]) in same
            )
            for arm in ARMS
        },
    }


def median_effect(grades):
    """Resample task pairs, keeping all repeats and failures together."""
    times = defaultdict(lambda: defaultdict(list))
    for s in grades["sessions"]:
        times[s["after"]][s["arm"]].append(s["elapsed_s"])
    tasks = sorted(times)

    def difference(draw):
        a, b = (median(t for task in draw for t in times[task][arm]) for arm in ARMS)
        return b - a

    rng = Random(20261218)
    samples = sorted(difference(rng.choices(tasks, k=len(tasks))) for _ in range(20000))
    return {
        "n_tasks": len(tasks),
        "append_minus_snapshot_s": difference(tasks),
        "paired_bootstrap_95_s": [samples[500], samples[19499]],
    }


def tool_proposals(records):
    """Count parseable post-amendment tool lines, including any rejected calls."""
    by_arm = {a: Counter(calls=0, revoked=0, unparsed_lines=0) for a in ARMS}
    for row in records:
        job = row["names"]
        counts = by_arm[job["arm"]]
        (cancelled,) = set(job["before"].split("#")) - set(job["after"].split("#"))
        for turn in row["turns"]:
            if not json.loads(turn["messages"][1]["content"])["amendments"]:
                continue
            for line in turn["output"].splitlines():
                if not line.strip():
                    continue
                try:
                    event = json.loads(line)
                except json.JSONDecodeError:
                    counts["unparsed_lines"] += 1
                    continue
                if isinstance(event, dict) and event.get("type") == "TOOL_CALL":
                    args = event.get("arguments")
                    counts["calls"] += 1
                    if isinstance(args, dict) and args.get("task_id") == cancelled:
                        counts["revoked"] += 1
    return by_arm


def batches(root, records, service, enabled):
    samples = read(root / "boundaries.json")
    stats = {arm: Counter() for arm in ARMS}
    text, elapsed = defaultdict(list), defaultdict(list)
    groups = groupby(records, lambda r: (r["names"]["batch"], r["names"]["arm"]))
    for ((_, arm), group), (before, after) in zip(
        groups, pairwise(samples), strict=True
    ):
        sessions = list(group)
        turns = [t for r in sessions for t in r["turns"]]
        d = window(before, after, len(turns), enabled)
        stats[arm].update(d)
        incomplete = sum(not t["usage"] for t in turns)
        for name in ("input", "output"):
            known = sum(t["usage"].get(name + "_tokens", 0) for t in turns)
            if known > d[name] or (not incomplete and known != d[name]):
                raise ValueError(f"batch and client disagree on {name}")
            stats[arm]["missing_" + name] += d[name] - known
        stats[arm]["missing_usage"] += incomplete
        stats[arm]["client_cache_fields"] += sum(
            "cached_tokens" in t["usage"] for t in turns
        )
        text[arm].extend(
            t["first_text_ns"] / 1e6 for t in turns if "first_text_ns" in t
        )
        elapsed[arm].extend(r["trace"]["events"][-1]["at_ns"] / 1e9 for r in sessions)
    for counter, key in (
        ("input", "prompt"),
        ("output", "generated"),
        ("hits", "prefix_hits"),
        ("requests", "requests"),
    ):
        if sum(stats[a][counter] for a in ARMS) != service[key]:
            raise ValueError(f"unaccounted service traffic: {counter}")
    return {
        arm: dict(
            totals(stats[arm]),
            first_text_ms=timing(text[arm]),
            elapsed_s=timing(elapsed[arm]),
        )
        for arm in ARMS
    }


def fixed(data, cohort, enabled):
    previous = data["first"]
    stats = {arm: Counter() for arm in ARMS}
    by_turn = {arm: defaultdict(Counter) for arm in ARMS}
    by_task = defaultdict(lambda: defaultdict(Counter))
    expected = (
        (case, arm, i, p) for case, arm, views in cohort for i, p in enumerate(views, 1)
    )
    for row, (case, arm, i, messages) in zip(data["rows"], expected, strict=True):
        d = window(previous, row["after"], 1, enabled)
        previous = row["after"]
        if (
            (case, arm, i) != (row["case"], row["arm"], row["turn"])
            or row["wire_input"] != fingerprint(messages)
            or row["usage"]["prompt_tokens"] != d["input"]
            or row["usage"]["completion_tokens"] != 1
            or d["output"] != 1
        ):
            raise ValueError("one-token replay mismatch")
        d["requests_with_hits"] = int(d["hits"] > 0)
        stats[arm].update(d)
        by_turn[arm][str(i)].update(d)
        by_task[case][arm].update(d)
    return {
        "arms": {arm: totals(stats[arm]) for arm in ARMS},
        "turns": {
            arm: {i: totals(d) for i, d in turns.items()}
            for arm, turns in by_turn.items()
        },
        "paired": {
            case: {
                k: pair["append"][k] - pair["snapshot"][k]
                for k in ("computed", "hits", "ttft_s")
            }
            for case, pair in by_task.items()
        },
    }


def check_probe(root, enabled):
    first, config, *rows = map(
        json.loads, (root / "probe.jsonl").read_text().splitlines()
    )
    if (
        config["enable_prefix_caching"] != str(enabled)
        or config["block_size"] != "2176"
    ):
        raise ValueError("incorrect probe mode")
    if enabled and config["cache_hit_alignment_tokens"] != "2176":
        raise ValueError("unexpected match alignment")
    points = [first, *(row["after"] for row in rows)]
    hits = []
    for (a, b), row, n in zip(
        pairwise(points), rows, (3039, 3039, 3039, 739, 739), strict=True
    ):
        if b["requests"] != a["requests"] + 1 or row["usage"]["input_tokens"] != n:
            raise ValueError("probe request mismatch")
        hits.append(b["prefix_cache_hits_total"] - a["prefix_cache_hits_total"])
    if hits != ([0, 2176, 2176, 0, 0] if enabled else [0] * 5):
        raise ValueError(f"unexpected probe hits {hits}")
    return hits, points[-1]


async def mode_report(root, enabled):
    seal(root / "sizes-plan.json", manifest())
    grades = await audit(
        root, prepare_study=prepare, renderer=TaggedContext, cache_enabled=enabled
    )
    probes, last = check_probe(root, enabled)
    points = read(root / "boundaries.json")
    if points[0]["requests"] != last["requests"]:
        raise ValueError("traffic between probe and live")
    with gzip.open(root / "sessions.jsonl.gz") as f:
        records = list(map(json.loads, f))
    grades["matched_start"] = matched_start(records, grades)
    result = {
        "live": batches(root, records, grades["service"], enabled),
        "median_effect": median_effect(grades),
        "post_amendment": tool_proposals(records),
        "grades": grades,
        "probe_hits": probes,
        "fixed": {},
    }
    last = points[-1]
    for name, cohort in [
        ("long", jobs()),
        *((f"size-{n}", sized_jobs(n)) for n in SIZES),
    ]:
        data = read(root / f"{name}.json")
        if any(last[k] != data["first"][k] for k in FIELDS.values()):
            raise ValueError("traffic between windows")
        result["fixed"][name] = fixed(data, cohort, enabled)
        last = data["rows"][-1]["after"]
    result["files"] = {
        p.name: checksum(p)
        for p in sorted(root.iterdir())
        if p.name
        in {
            "probe.jsonl",
            "engine-args.txt",
            "boundaries.json",
            "sizes-plan.json",
            "long.json",
            *(f"size-{n}.json" for n in SIZES),
        }
    }
    return result


async def compare(root):
    before, after = (
        (root / mode / "engine-args.txt").read_bytes() for mode in ("off", "on")
    )
    flag = b"'enable_prefix_caching': False"
    if (
        before.count(flag) != 1
        or before.replace(flag, b"'enable_prefix_caching': True") != after
    ):
        raise ValueError("unexpected difference between engine arguments")
    result = {
        mode: await mode_report(root / mode, mode == "on") for mode in ("off", "on")
    }
    off, on = result["off"]["grades"], result["on"]["grades"]
    if (
        off["service"]["server"] != on["service"]["server"]
        or off["manifest_sha256"] != on["manifest_sha256"]
    ):
        raise ValueError("backend or assignments changed")
    initial = []
    for mode in ("off", "on"):
        with gzip.open(root / mode / "sessions.jsonl.gz") as fp:
            initial.append([r["turns"][0]["wire_input"] for r in map(json.loads, fp)])
    if initial[0] != initial[1]:
        raise ValueError("different first prompts across cache modes")
    effects = []
    for a, b in zip(off["cases"], on["cases"], strict=True):
        if a["after"] != b["after"]:
            raise ValueError("different tasks")
        effects.append(
            ((b["append"] - b["snapshot"]) - (a["append"] - a["snapshot"])) / REPEATS
        )
    result["pass_rate_interaction"] = paired_interval(effects)
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=REPORT)
    parser.add_argument("--create", action="store_true")
    args = parser.parse_args()
    result = asyncio.run(compare(args.root))
    seal(args.root / "summary.json", result, create=args.create)
    for mode in ("off", "on"):
        report = result[mode]
        print(mode, report["grades"]["effect"])
        for label, group in [
            ("live", report["live"]),
            *((k, v["arms"]) for k, v in report["fixed"].items()),
        ]:
            print(
                label,
                [
                    (
                        a,
                        group[a]["input"],
                        group[a]["hits"],
                        group[a]["computed"],
                        round(group[a]["mean_ttft_ms"], 1),
                    )
                    for a in ARMS
                ],
            )
