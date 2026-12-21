"""Paired shadow evaluation of read-only runtime monitoring and optional heartbeat."""

import argparse
import asyncio
import gzip
import json
import math
from collections import defaultdict
from contextlib import aclosing
from dataclasses import asdict, dataclass
from hashlib import sha256
from pathlib import Path
from random import Random
from statistics import median
from time import monotonic_ns

from agent_02 import fingerprint
from heartbeat_cases import trials
from verify_paired import check_timings

from streampilot._json import load_object
from streampilot.agent.local import chat_text, options
from streampilot.agent.monitor import (
    HealthSample,
    HealthStatus,
    RuntimeMonitor,
    assess,
    heartbeat_messages,
)
from streampilot.providers.streaming import valid_usage

TICK_NS = 250_000_000
TIMEOUT_NS = 2_000_000_000
MODELS = {"2b": "Qwen/Qwen3.5-2B", "9b": "Qwen/Qwen3.5-9B"}
PORTS = {"2b": 18083, "9b": 18082}


@dataclass(frozen=True)
class Window:
    sample: HealthSample | None
    tick: int | None
    expires: int | None
    silence: int | None


def inspect_window(events, *, after: Window | None = None):
    """At a tie, ingest every event before the timer or a model response."""
    monitor = RuntimeMonitor()
    sample = tick = expires = silence = None
    at = TICK_NS
    for event in events:
        while at < event.at_ns:
            current = monitor.sample(at)
            if current:
                if silence is None and current.quiet_ms >= 2000:
                    silence = at
                if (
                    not sample
                    and current.uncertain
                    and (
                        after is None
                        or (
                            at >= after.tick + 2 * TICK_NS
                            and (current.revision, current.inferences)
                            > (after.sample.revision, after.sample.inferences)
                        )
                    )
                ):
                    sample, tick = current, at
            at += TICK_NS
        monitor.observe(event)
        if sample and expires is None:
            current = monitor.sample(event.at_ns)
            if not current or (current.revision, current.seq) != (
                sample.revision,
                sample.seq,
            ):
                expires = event.at_ns
    if not monitor.closed or (sample and expires is None):
        raise ValueError("unsealed session")
    return Window(sample, tick, expires, silence)


def plan(root, cases, windows):
    """Freeze labels, clocks, the rule and every permitted model input before collection."""
    sessions = []
    jobs = []
    for i, (case, w) in enumerate(zip(cases, windows, strict=True)):
        if w.sample:
            jobs.append(i)
        sessions.append(
            {
                "cohort": case.cohort,
                "family": case.family,
                "index": case.index,
                "onset": case.onset,
                "trace": fingerprint([asdict(e) for e in case.events]),
                "window": asdict(w),
                "rule": w.sample.rule if w.sample else None,
                "input": fingerprint(heartbeat_messages(w.sample))
                if w.sample
                else None,
            }
        )
    Random(20261220).shuffle(jobs)
    return {
        "main_sha256": sha256((root / "main.jsonl").read_bytes()).hexdigest(),
        "tick_ns": TICK_NS,
        "timeout_ns": TIMEOUT_NS,
        "models": MODELS,
        "options": options(),
        "jobs": jobs,
        "sessions": sessions,
    }


def validate_file(path, expected, *, create=False):
    data = (
        json.dumps(expected, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
        + "\n"
    )
    if create:
        with path.open("x", encoding="utf-8") as stream:
            stream.write(data)
    elif path.read_bytes() != data.encode():
        raise ValueError(f"replay mismatch in {path.name}")


async def probe(sample, model, transport=chat_text):
    """The transport receives only the same public snapshot as the live monitor."""
    row = {"model": MODELS[model], "usage": {}, "output": "", "eos": False}

    async def chat(messages):
        row["input"] = fingerprint(messages)
        async with aclosing(
            transport(
                messages,
                base_url=f"http://127.0.0.1:{PORTS[model]}/v1",
                model=MODELS[model],
                counts=row["usage"],
            )
        ) as stream:
            async for chunk in stream:
                row["output"] += chunk
                yield chunk
        row["eos"] = True

    start = monotonic_ns()
    row["status"] = await assess(sample, chat, timeout_s=TIMEOUT_NS / 1e9)
    row["elapsed_ns"] = monotonic_ns() - start
    return row


async def check_probe(sample, model, row):
    if (
        row.keys()
        != {"input", "model", "usage", "output", "eos", "status", "elapsed_ns"}
        or row["model"] != MODELS[model]
        or row["input"] != fingerprint(heartbeat_messages(sample))
        or type(row["elapsed_ns"]) is not int
        or row["elapsed_ns"] <= 0
        or not isinstance(row["output"], str)
        or type(row["eos"]) is not bool
    ):
        raise ValueError("invalid heartbeat record")
    usage = row["usage"]
    if row["eos"]:
        if (
            not valid_usage(usage)
            or not usage["input_tokens"]
            or not 0 < usage["output_tokens"] <= options()["max_tokens"]
            or usage["total_tokens"] > 8192
        ):
            raise ValueError("invalid heartbeat token counts")
    elif usage:
        raise ValueError("incomplete heartbeat usage")

    async def replay(messages):
        yield row["output"]
        if not row["eos"]:
            raise OSError("incomplete model stream")

    status = await assess(sample, replay)
    if row["elapsed_ns"] >= TIMEOUT_NS:
        status = HealthStatus.UNKNOWN
    if row["status"] != status:
        raise ValueError("heartbeat verdict mismatch")


def check_spans(path, durations_ns):
    """A complete client request must include server inference, allowing 1 ms rounding."""
    with gzip.open(path, "rt", encoding="utf-8") as stream:
        spans = [
            float(line.split("total time =")[1].split()[0])
            for line in stream
            if "total time =" in line
        ]
    for ms, ns in zip(spans, durations_ns, strict=True):
        if not 0 < ms <= ns / 1e6 + 1:
            raise ValueError(f"impossible client duration for {path.name}")


async def run_model(root, model, jobs, windows, *, live=False):
    path = root / f"{model}.jsonl"
    if live:
        with path.open("x", encoding="utf-8") as stream:
            for i in jobs:
                row = await probe(windows[i].sample, model)
                print(json.dumps(row, separators=(",", ":")), file=stream, flush=True)
    rows = {}
    for i, line in zip(jobs, path.read_bytes().splitlines(), strict=True):
        row = load_object(line)
        await check_probe(windows[i].sample, model, row)
        rows[i] = row
    if not live:
        log = root / f"{model}-timing.log.gz"
        completed = [r for r in rows.values() if r["eos"]]
        check_timings(log, [r["usage"] for r in completed])
        check_spans(log, [r["elapsed_ns"] for r in completed])
    return rows


ALARM = HealthStatus.SUSPECTED_STALL


def summarize(cases, windows, runs):
    groups = defaultdict(list)
    for i, case in enumerate(cases):
        groups[case.cohort].append(i)
        groups[f"{case.cohort}/{case.family}"].append(i)
        if case.cohort == "injected":
            group = "errors" if case.family in ("failures", "denials") else "semantic"
            groups[group].append(i)

    def valid(i, tick):
        onset = cases[i].onset
        return tick is not None and (onset is None or tick >= onset)

    def group_stats(ids):
        active = [i for i in ids if windows[i].sample]
        alarms = [i for i in active if windows[i].sample.rule == ALARM]
        stats = {
            "n": len(ids),
            "eligible": len(active),
            "distinct_inputs": len(
                {fingerprint(heartbeat_messages(windows[i].sample)) for i in active}
            ),
            "duration_ns": sum(cases[i].events[-1].at_ns for i in ids),
            "silence": sum(valid(i, windows[i].silence) for i in ids),
            "rule": sum(valid(i, windows[i].tick) for i in alarms),
            "early_windows": sum(not valid(i, windows[i].tick) for i in active),
        }
        for key, rows in runs.items():
            raw = [i for i in active if rows[i]["status"] == ALARM]
            stale = {
                i
                for i in active
                if windows[i].tick + rows[i]["elapsed_ns"] >= windows[i].expires
            }
            delivered = [i for i in raw if i not in stale and valid(i, windows[i].tick)]
            delays = [
                windows[i].tick + rows[i]["elapsed_ns"] - cases[i].onset
                for i in delivered
                if cases[i].onset is not None
            ]
            stats[key] = {
                "raw": len(raw),
                "alerts": len(delivered),
                "early": sum(not valid(i, windows[i].tick) for i in raw),
                "unknown": sum(
                    rows[i]["status"] == HealthStatus.UNKNOWN for i in active
                ),
                "stale": len(stale),
                "stale_alarms": len(stale.intersection(raw)),
                "detection_ms": round(median(delays) / 1e6, 2) if delays else None,
            }
        return stats

    return {name: group_stats(ids) for name, ids in groups.items()}


def metrics(rows):
    calls = list(rows.values())
    times = sorted(r["elapsed_ns"] for r in calls)
    return {
        "calls": len(calls),
        "incomplete": sum(not r["eos"] for r in calls),
        "invalid": sum(
            r["output"].strip() not in set(HealthStatus) for r in calls if r["eos"]
        ),
        "tokens_in": sum(r["usage"].get("input_tokens", 0) for r in calls),
        "tokens_out": sum(r["usage"].get("output_tokens", 0) for r in calls),
        "median_ms": round(median(times) / 1e6, 2),
        "p95_ms": round(times[math.ceil(0.95 * len(times)) - 1] / 1e6, 2),
    }


async def evaluate(args):
    root = args.root
    turns = [
        t["usage"]
        for line in (root / "main.jsonl").read_bytes().splitlines()
        for t in load_object(line)["turns"]
    ]
    check_timings(root / "main-timing.log.gz", turns)
    cases = await trials(root)
    elapsed = []
    for case in cases:
        if case.cohort in ("main", "unverified"):
            starts = {
                e.source: e.at_ns for e in case.events if e.kind == "inference.started"
            }
            elapsed.extend(
                e.at_ns - starts[e.source]
                for e in case.events
                if e.kind == "inference.completed"
            )
    check_spans(root / "main-timing.log.gz", elapsed)
    windows = [inspect_window(case.events) for case in cases]
    assignment = plan(root, cases, windows)
    validate_file(root / "manifest.json", assignment, create=args.freeze)
    jobs = assignment["jobs"]
    print(len(cases), "sessions,", len(jobs), "eligible windows", flush=True)
    if args.live:
        await run_model(root, args.live, jobs, windows, live=True)
    elif not args.freeze:
        rows = {key: await run_model(root, key, jobs, windows) for key in MODELS}
        groups = summarize(cases, windows, rows)
        costs = {k: metrics(v) for k, v in rows.items()}
        report = {
            "groups": groups,
            "costs": costs,
            "sha256": {
                p.name: sha256(p.read_bytes()).hexdigest()
                for p in (root / n for n in ("manifest.json", "2b.jsonl", "9b.jsonl"))
            },
        }
        validate_file(root / "summary.json", report, create=args.report)
        print("session counts    n  eligible   silence   rule    2b    9b")
        for name, item in groups.items():
            if "/" not in name:
                print(
                    f"{name:<14} {item['n']:4} {item['eligible']:9} {item['silence']:9} {item['rule']:6} {item['2b']['alerts']:5} {item['9b']['alerts']:5}"
                )
        print(costs)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path("reports/m4"))
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--freeze", action="store_true")
    mode.add_argument("--live", choices=MODELS)
    mode.add_argument("--report", action="store_true")
    asyncio.run(evaluate(parser.parse_args()))
