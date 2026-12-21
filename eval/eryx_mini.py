"""Offline replay of the paired E1 runs with 0 and 200 ms partial wakeups."""

import argparse
import asyncio
import csv
import gzip
import json
import shutil
from collections import Counter
from pathlib import Path
from tempfile import TemporaryDirectory

from architecture import POLICIES
from architecture_load import check, transport_failed
from architecture_plan import PROFILES
from architecture_report import DRAWS, compare
from eryx_diagnosis import diagnose
from eryx_evidence import counters, server_info
from stream_report import decompose
from stream_trial import checksum, seal


def overlapping_turns(row):
    """Count new inference turns that started a read during an older read."""
    sources = [
        e["source"].partition(".")[0]
        for e in row["trace"]["events"]
        if e["kind"] == "tool.started"
    ]
    reads = list(zip(sources, row["calls"], strict=True))
    return len(
        {
            turn
            for i, (turn, read) in enumerate(reads)
            for old, previous in reads[:i]
            if old != turn
            and "stop" in previous
            and previous["start"] <= read["start"] < previous["stop"]
        }
    )


def behavior(folder, ms):
    """Separate actual overlap from a wakeup or an early model token."""
    deadlines = []
    profiles = {
        p: {
            "grace_sessions": 0,
            "timer_wakes": 0,
            "overlapping_turns": 0,
            "missing_stops": 0,
        }
        for p in PROFILES
    }
    with gzip.open(folder / "trials.jsonl.gz") as traces:
        for row in map(json.loads, traces):
            if transport_failed(row):
                raise ValueError("unexpected transport interruption")
            if any(not t["output"] and not t["eos"] for t in row["turns"]):
                deadlines.append(row["index"])
            events = row["trace"]["events"]
            timer = any(
                e["kind"] == "idle.start" and "partial" in e["detail"].split(",")
                for e in events
            )
            wakes = sum(
                e["kind"] == "idle.end" and e["detail"] == "partial" for e in events
            )
            if (timer or wakes) and (ms == 0 or row["names"]["policy"] != "D"):
                raise ValueError("unexpected coalescing timer")
            if row["names"]["policy"] == "D":
                counts = profiles[row["names"]["profile"]]
                counts["grace_sessions"] += int(timer)
                counts["timer_wakes"] += wakes
                counts["overlapping_turns"] += overlapping_turns(row)
                counts["missing_stops"] += sum("stop" not in r for r in row["calls"])
    return {"empty_deadline_indices": deadlines, "D": profiles}


def timing(folder, summary):
    """Split client wall time only when both policies solved the same case."""
    rows = {}
    with (folder / "sessions.csv").open() as f:
        for row in csv.DictReader(f):
            if int(row["strict"]):
                key = row["profile"], row["case"]
                rows.setdefault(key, {})[row["policy"]] = {
                    k: int(row[k]) for k in ("elapsed_ns", "request_ns")
                }
    results = {}
    for profile in PROFILES:
        results[profile] = {}
        for policy in ("C", "D"):
            name = f"{policy}_vs_B"
            pairs = [
                {"buffered": arms["B"], "stream": arms[policy]}
                for (condition, _), arms in rows.items()
                if condition == profile and "B" in arms and policy in arms
            ]
            comparison = summary["profiles"][profile]["comparisons"][name]
            if len(pairs) != comparison["both"]:
                raise ValueError("mismatched double successes")
            results[profile][name] = decompose(pairs)
    return results


def service(path, summary):
    totals = Counter()
    for profile in summary["profiles"].values():
        for arm in profile["policies"].values():
            totals.update(
                requests=arm["requests"],
                input=arm["input_tokens"],
                output=arm["output_tokens"],
                incomplete=arm["incomplete"],
            )
    with gzip.open(path, "rt") as f:
        header = server_info(json.loads(next(f)))
        points = list(map(json.loads, f))
    samples = [p for p in points if "unavailable" not in p]
    if not samples or samples[0] != points[0] or samples[-1] != points[-1]:
        raise ValueError("missing boundary sample")
    return {
        "server": header,
        "start": samples[0]["t"],
        "end": samples[-1]["t"],
        "missing_samples": len(points) - len(samples),
        "samples_sha256": checksum(path),
        **counters(samples, totals),
    }


async def replay(folder):
    """Regrade in a scratch directory without modifying the published results."""
    with TemporaryDirectory() as temp:
        work = Path(temp)
        for name in (
            "backend.json",
            "manifest.json",
            "grades.json",
            "summary.json",
            "sessions.csv",
        ):
            shutil.copyfile(folder / name, work / name)
        with (
            gzip.open(folder / "trials.jsonl.gz") as f,
            (work / "trials.jsonl").open("xb") as out,
        ):
            shutil.copyfileobj(f, out)
        await check(work, create=False, snapshot=folder.parent / "sources-v2.tar.gz")


def matched(root):
    """Keep the negative controls visible alongside D in this fixed-order study."""
    runs = []
    for label in ("g0", "g200"):
        folder = root / label
        with (
            (folder / "sessions.csv").open() as f,
            gzip.open(folder / "trials.jsonl.gz") as traces,
        ):
            data = {}
            for score, row in zip(
                csv.DictReader(f), map(json.loads, traces), strict=True
            ):
                key = score["profile"], score["policy"], score["case"]
                if key in data or key != (
                    row["names"]["profile"],
                    row["names"]["policy"],
                    row["case"],
                ):
                    raise ValueError("unmatched or duplicate trial")
                data[key] = {
                    **{
                        k: int(score[k])
                        for k in ("cost_ns", "elapsed_ns", "strict", "requests")
                    },
                    "input": row["turns"][0]["input"],
                    "first_output": row["turns"][0]["output"],
                }
            runs.append(data)
    before, after = runs
    if before.keys() != after.keys() or any(
        before[k]["input"] != after[k]["input"] for k in before
    ):
        raise ValueError("changed cases or first inputs")
    result = {}
    for profile in PROFILES:
        result[profile] = {}
        for policy in POLICIES:
            pairs = [
                (before[k], after[k]) for k in before if k[:2] == (profile, policy)
            ]
            if len(pairs) != 20:
                raise ValueError("expected 20 complete case pairs")
            result[profile][policy] = {
                **compare(pairs, DRAWS),
                "first_outputs_differ": sum(
                    a["first_output"] != b["first_output"] for a, b in pairs
                ),
            }
    return result


async def report(root):
    results = {"plan_sha256": checksum(root / "plan.md")}
    for ms in (0, 200):
        label = f"g{ms}"
        folder = root / label
        backend = json.loads((folder / "backend.json").read_bytes())
        plan = json.loads((folder / "manifest.json").read_bytes())
        if plan["stage"] != "e1" or backend.pop("partial_grace_ms") != ms:
            raise ValueError("unexpected stage or window")
        del plan["server_tag"]
        if ms == 0:
            base = backend, plan
            results["sources_sha256"] = checksum(root / "sources-v2.tar.gz")
        elif (backend, plan) != base:
            raise ValueError("different backend, design or sources")
        await replay(folder)
        summary = json.loads((folder / "summary.json").read_bytes())
        results[label] = {
            "summary_sha256": checksum(folder / "summary.json"),
            "service": service(folder / "service.jsonl.gz", summary),
            "diagnosis": diagnose(folder),
            "behavior": behavior(folder, ms),
            "both_success_timing": timing(folder, summary),
        }
    a, b = (results[label]["service"] for label in ("g0", "g200"))
    if a["server"] != b["server"] or a["end"] >= b["start"]:
        raise ValueError("server changed or sampling windows overlap")
    results["g200_vs_g0"] = matched(root)
    return results


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path("reports/eryx-mini"))
    parser.add_argument("--create", action="store_true")
    args = parser.parse_args()
    results = asyncio.run(report(args.root))
    seal(args.root / "comparison.json", results, create=args.create)
    print(json.dumps(results["g200_vs_g0"], indent=2))
