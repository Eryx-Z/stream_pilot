"""Check paired sessions offline, plus a local diagnostic of older fixed timers."""

import argparse
import asyncio
import gzip
import json
from collections import Counter, defaultdict
from pathlib import Path

from adaptive_study import ROOT, SCHEDULES, plan, repo
from architecture_repo_report import audit, totals
from eryx_diagnosis import TERMINAL
from handoff_report import service
from stream_trial import checksum, seal

from streampilot._json import load_object
from streampilot.agent import replay_trace
from streampilot.scheduling import _window


def wakeups(events, *, validate=False):
    """Evaluate the rule at each observed partial turn, never simulate its future."""
    ends = {e.source: e for e in events if e.kind in TERMINAL}
    pending = set()
    start = None
    for i, e in enumerate(events):
        if e.kind == "tool.proposed":
            pending.add(e.source)
        elif e.kind in TERMINAL:
            pending.remove(e.source)
        elif e.kind == "idle.start" and "partial" in e.detail.split(","):
            if start is None:
                start = e.at_ns
        elif e.kind == "inference.started":
            if pending:
                delay = _window(events[:i], pending, repo.GRACE_MS / 1000)
                if start is None:
                    raise ValueError("partial wake without a timer")
                if delay is None or len(pending) >= repo.SLOTS:
                    if validate:
                        raise ValueError("ineligible adaptive wake")
                    yield "ineligible"
                else:
                    target = start + round(delay * 1e9)
                    # idle.start follows the driver's timer setup by a few us.
                    if validate and e.at_ns + 1_000_000 < target:
                        raise ValueError("early adaptive wake")
                    if any(ends[k].kind == "tool.discarded" for k in pending):
                        yield "unknown"
                    elif target >= max(ends[k].at_ns for k in pending):
                        yield "settled"
                    else:
                        yield "still_pending"
            start = None


def historical():
    report = {}
    for name in ("e2", "repo"):
        path = Path("reports/m6-full") / name / "trials.jsonl.gz"
        groups = defaultdict(Counter)
        with gzip.open(path) as stream:
            for row in map(load_object, stream):
                job = row["names"]
                if job["policy"] == "D":
                    group = job.get("profile") or job["check"]
                    events = replay_trace(json.dumps(row["trace"]))
                    groups[group].update(wakeups(events))
        report[name] = {"sha256": checksum(path), "local_outcomes": groups}
    return report


def summarize(rows):
    result = {}
    for check in ("tests", "lint"):
        arms = {
            key: [r for r in rows if r["check"] == check and r["schedule"] == key]
            for key in SCHEDULES
        }
        measures = {k: totals(group) for k, group in arms.items()}
        for key in ("wait", "fixed"):
            pairs = zip(arms[key], arms["adaptive"], strict=True)
            diffs = []
            for a, b in pairs:
                if a["symbol"] != b["symbol"]:
                    raise ValueError("mismatched pair")
                diffs.append(a["cost_ns"] - b["cost_ns"])
            measures["adaptive_vs_" + key] = {
                "faster": sum(d > 0 for d in diffs),
                "mean_saved_s": sum(diffs) / len(diffs) / 1e9,
                "requests_saved": measures[key]["requests"]
                - measures["adaptive"]["requests"],
            }
        result[check] = measures
    return result


async def verify(*, create=False):
    manifest = plan()
    seal(ROOT / "manifest.json", manifest)
    path = ROOT / "sessions.jsonl.gz"
    expected = repo.symbols()
    rows = []
    client = Counter()
    with gzip.open(path) as stream:
        for job, row in zip(manifest["jobs"], map(load_object, stream), strict=True):
            record = await audit(job, row, expected[job["symbol"]])
            events = replay_trace(json.dumps(row["trace"]))
            if (
                job["schedule"] == "adaptive"
                and sum(1 for _ in wakeups(events, validate=True)) != record["partial"]
            ):
                raise ValueError("partial count mismatch")
            rows.append(record)
            client.update(
                requests=record["requests"],
                incomplete=record["incomplete"],
                input=record["input_tokens"],
                output=record["output_tokens"],
            )
    report = {
        "manifest_sha256": checksum(ROOT / "manifest.json"),
        "sessions_sha256": checksum(path),
        "auditor_sha256": checksum(Path(__file__)),
        "historical": historical(),
        "service": service(ROOT, client),
        "checks": summarize(rows),
    }
    seal(ROOT / "summary.json", report, create=create)
    for check, groups in report["checks"].items():
        for key in SCHEDULES:
            g = groups[key]
            print(
                check,
                key,
                "passed",
                g["strict"],
                "requests",
                g["requests"],
                "mean seconds",
                round(g["mean_cost_s"], 3),
            )
    print("Verified", len(rows), "sessions and", client["requests"], "requests.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--create", action="store_true")
    mode.add_argument("--verify", action="store_true")
    asyncio.run(verify(create=parser.parse_args().create))
