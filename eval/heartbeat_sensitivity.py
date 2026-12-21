"""Post-hoc timing sensitivity at one unchanged three-failure prefix. No new sessions."""

import argparse
import asyncio
from collections import Counter
from dataclasses import replace
from hashlib import sha256
from pathlib import Path
from random import Random

from heartbeat_01 import MODELS, TICK_NS, inspect_window, run_model, validate_file
from heartbeat_cases import controlled

from streampilot.agent.monitor import HealthStatus


async def experiment(root, live, report):
    base = inspect_window((await controlled("failures", 0, injected=False)).events)
    # The next inference spans the entire 250 ms range. Score raw labels only.
    windows = [
        replace(
            base,
            sample=replace(base.sample, quiet_ms=ms),
            tick=base.tick + (ms - base.sample.quiet_ms) * 1_000_000,
        )
        for ms in range(TICK_NS // 1_000_000)
    ]
    if any(w.tick >= w.expires for w in windows):
        raise ValueError("perturbation crosses an event")
    jobs = list(range(len(windows)))
    Random(20261221).shuffle(jobs)
    if live:
        await run_model(root, live, jobs, windows, live=True)
        return
    results = {}
    for model in MODELS:
        rows = await run_model(root, model, jobs, windows)
        labels = [rows[i]["status"] for i in range(len(windows))]
        results[model] = {
            "sha256": sha256((root / f"{model}.jsonl").read_bytes()).hexdigest(),
            "labels": dict(Counter(labels)),
            "alarm_ms": [
                i for i, s in enumerate(labels) if s == HealthStatus.SUSPECTED_STALL
            ],
            "changes_ms": [
                i for i in range(1, len(labels)) if labels[i] != labels[i - 1]
            ],
        }
        print(
            model,
            results[model]["labels"],
            len(results[model]["changes_ms"]),
            "label changes",
        )
    validate_file(root / "summary.json", results, create=report)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path("reports/m4/sensitivity"))
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--live", choices=MODELS)
    mode.add_argument("--report", action="store_true")
    args = parser.parse_args()
    asyncio.run(experiment(args.root, args.live, args.report))
