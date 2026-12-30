"""Summarize aggregate vLLM load snapshots without individual request identifiers."""

import argparse
import csv
import json
from pathlib import Path


def summarize(path):
    with path.open() as file:
        data = list(csv.DictReader(file))
    samples = [r for r in data if r.get("queue_s") is not None]
    return {
        "from": samples[0]["time"],
        "until": samples[-1]["time"],
        "samples": len(samples),
        "unavailable": len(data) - len(samples),
        "concurrent_samples": sum(float(r["running"]) > 1 for r in samples),
        "waiting_samples": sum(float(r["waiting"]) > 0 for r in samples),
        "max_running": int(max(float(r["running"]) for r in samples)),
        "all_server_queue_seconds_delta": round(
            float(samples[-1]["queue_s"]) - float(samples[0]["queue_s"]), 4
        ),
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("log", type=Path)
    args = parser.parse_args()
    print(json.dumps(summarize(args.log), indent=2))
