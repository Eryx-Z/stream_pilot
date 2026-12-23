"""Paired Pi prefill experiment on the dedicated local Qwen4 server."""

import argparse
import json
import random
import subprocess
from itertools import product
from pathlib import Path
from time import sleep

ROOT = Path("reports/pi-prefill")
COUNTS = (1, 2, 4)
TOKENS = (512, 2048, 4096, 8192)
DELAYS = (0, 100, 500, 1000, 2000)
REPEATS = 4


def schedule():
    rng = random.Random(20261223)
    cells = list(product(COUNTS, TOKENS, DELAYS))
    order = {cell: rng.randrange(2) for cell in cells}
    for rep in range(REPEATS):
        rng.shuffle(cells)
        for cell in cells:
            count, tokens, delay = cell
            first = bool((order[cell] + rep) % 2)
            for enabled in (first, not first):
                yield {
                    "rep": rep,
                    "count": count,
                    "tokens": tokens,
                    "delay": delay,
                    "enabled": enabled,
                }


def run_one(child, job):
    from append_cache import boundary

    before = boundary()
    print(json.dumps(job), file=child.stdin, flush=True)
    reply = child.stdout.readline()
    if not reply:
        raise RuntimeError(f"Pi exited during {job}")
    row = json.loads(reply)
    sleep(0.04)
    after = boundary()
    if after["requests"] == before["requests"]:
        after = boundary(int(before["requests"]) + 1 + int("warm" in row))
    delta = {
        k: round(after[k] - before[k], 6)
        for k in after
        if k not in ("t", "kv_cache_usage_perc")
    }
    return {**job, **row, "requests_before": before["requests"], "delta": delta}


def collect(root):
    from prefill_probe import config

    server = config(True)
    root.mkdir(parents=True, exist_ok=True)
    with (root / "server.json").open("x") as f:
        print(json.dumps(server, indent=2), file=f)
    with subprocess.Popen(
        ["node", "integrations/pi/bench/prefill.mjs"],
        text=True,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
    ) as child:
        try:
            with (root / "calibration.jsonl").open("x") as f:
                for count in COUNTS:
                    for tokens in (0, *TOKENS):
                        job = {
                            "count": count,
                            "delay": 0,
                            "tokens": tokens,
                            "enabled": False,
                        }
                        row = run_one(child, job)
                        print(json.dumps(row), file=f, flush=True)
                        if not tokens:
                            base = row["formal"]["input"]
                        print("calibration", count, tokens, row["formal"])
                        if row["formal"]["input"] != base + tokens:
                            raise ValueError("unexpected tokenization")
            with (root / "trials.jsonl").open("x") as f:
                for i, job in enumerate(schedule(), 1):
                    row = run_one(child, job)
                    print(json.dumps(row), file=f, flush=True)
                    print(
                        i,
                        job,
                        row["ms"],
                        row["formal"]["cached"],
                        row.get("warm", {}).get("stop"),
                    )
        finally:
            child.stdin.close()
        if child.wait():
            raise RuntimeError("Pi exited with an error")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--live", action="store_true", required=True)
    parser.add_argument("--out", type=Path, default=ROOT)
    args = parser.parse_args()
    collect(args.out)
