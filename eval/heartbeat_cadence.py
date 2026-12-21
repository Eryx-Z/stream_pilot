"""Exploratory repeated checks on frozen traces, plus longer recoverable retries."""

import argparse
import asyncio
from collections import defaultdict
from dataclasses import asdict, replace
from hashlib import sha256
from pathlib import Path
from random import Random

from heartbeat_01 import (
    ALARM,
    MODELS,
    inspect_window,
    metrics,
    plan,
    run_model,
    validate_file,
)
from heartbeat_cases import controlled, trials

from streampilot._json import load_object


def check_primary(root):
    hashes = load_object((root / "summary.json").read_bytes())["sha256"]
    for name in ("manifest.json", "2b.jsonl", "9b.jsonl"):
        if sha256((root / name).read_bytes()).hexdigest() != hashes[name]:
            raise ValueError(f"changed primary evidence in {name}")


def cadence(case):
    windows = []
    window = inspect_window(case.events)
    while window.sample:
        windows.append(window)
        window = inspect_window(case.events, after=window)
    return windows


def score(case, windows, rows=None):
    """Count at most one alarm per session. Both confirmations must follow onset."""
    any_alarm = confirmed = False
    previous = None
    available = 0
    for i, window in enumerate(windows):
        sample = window.sample
        alarm = sample.rule == ALARM
        if rows is not None:
            row = rows[i]
            if window.tick < available:
                raise ValueError("overlapping probes in serial replay")
            available = window.tick + row["elapsed_ns"]
            alarm = row["status"] == ALARM and available < window.expires
        if alarm and (case.onset is None or window.tick >= case.onset):
            any_alarm = True
            if (
                previous
                and previous.revision == sample.revision
                and previous.inferences + 1 == sample.inferences
            ):
                confirmed = True
            previous = sample
        else:
            previous = None
    return any_alarm, confirmed


async def experiment(root, *, freeze=False, live=None, report=False):
    check_primary(root)
    cases = await trials(root)
    original = [inspect_window(c.events) for c in cases]
    primary = plan(root, cases, original)
    validate_file(root / "manifest.json", primary)
    folder = root / "cadence"
    for family in ("failures", "denials"):
        for depth in (4, 5):
            for seed in range(7):
                c = await controlled(family, seed, injected=False, recovery_after=depth)
                cases.append(replace(c, cohort="extended", family=f"{family}-{depth}"))

    sequences = [cadence(c) for c in cases]
    # Reuse the recorded first estimates, including their actual latency.
    extra, indices = [], []
    for i, windows in enumerate(sequences):
        start = int(i < len(original) and bool(windows))
        indices.append(list(range(len(extra), len(extra) + len(windows) - start)))
        extra.extend(windows[start:])
    jobs = list(range(len(extra)))
    Random(20261222).shuffle(jobs)
    validate_file(
        folder / "manifest.json",
        {
            "primary": sha256((root / "manifest.json").read_bytes()).hexdigest(),
            "jobs": jobs,
            "indices": indices,
            "windows": [asdict(w) for w in extra],
        },
        create=freeze,
    )
    print(len(extra), "additional windows", flush=True)
    if freeze:
        return
    if live:
        await run_model(folder, live, jobs, extra, live=True)
        return
    groups = defaultdict(list)
    for i, case in enumerate(cases):
        groups[case.cohort].append(i)
        if case.cohort in ("injected", "extended", "control"):
            groups[f"{case.cohort}/{case.family}"].append(i)
        if case.cohort == "injected":
            groups[
                "errors" if case.family in ("failures", "denials") else "semantic"
            ].append(i)
    summary = {
        k: {
            "n": len(ids),
            "eligible": sum(bool(sequences[i]) for i in ids),
            "windows": sum(len(sequences[i]) for i in ids),
        }
        for k, ids in groups.items()
    }
    cost = {}
    for key in ("rule", *MODELS):
        decisions = []
        if key != "rule":
            first = await run_model(root, key, primary["jobs"], original)
            additional = await run_model(folder, key, jobs, extra)
            cost[key] = metrics(additional)
            expired = [
                r
                for i, r in additional.items()
                if extra[i].tick + r["elapsed_ns"] >= extra[i].expires
            ]
            cost[key]["stale"] = len(expired)
            cost[key]["stale_alarms"] = sum(r["status"] == ALARM for r in expired)
        for i, windows in enumerate(sequences):
            rows = None
            if key != "rule":
                rows = ([first[i]] if i in first else []) + [
                    additional[j] for j in indices[i]
                ]
            decisions.append(score(cases[i], windows, rows))
        for k, ids in groups.items():
            summary[k][key] = [sum(decisions[i][arm] for i in ids) for arm in (0, 1)]
    for name, values in summary.items():
        if "/" not in name:
            print(name, values)
    validate_file(
        folder / "summary.json",
        {
            "groups": summary,
            "additional": cost,
            "sha256": {
                p.name: sha256(p.read_bytes()).hexdigest()
                for p in (folder / n for n in ("manifest.json", "2b.jsonl", "9b.jsonl"))
            },
        },
        create=report,
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path("reports/m4"))
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--freeze", action="store_true")
    mode.add_argument("--live", choices=MODELS)
    mode.add_argument("--report", action="store_true")
    asyncio.run(experiment(**vars(parser.parse_args())))
