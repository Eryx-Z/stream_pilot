"""Validate the Pi Responses crossover and apply the paired M6 cost estimator."""

import argparse
import itertools
import json
import subprocess
from collections import Counter, defaultdict
from pathlib import Path
from random import Random
from statistics import fmean, median

from stream_benchmark import SEED
from stream_report import NS
from stream_trial import checksum, seal

PI = Path(__file__).resolve().parent / "pi"
LIMIT = 60 * NS
DRAWS = 10_000


def compare(pairs, draws):
    """Positive = lower cost for the candidate. Resample whole matched cases."""
    counts = Counter((a["strict"], b["strict"]) for a, b in pairs)
    diff = [a["cost_ns"] - b["cost_ns"] for a, b in pairs]
    both = [
        a["elapsed_ns"] - b["elapsed_ns"]
        for a, b in pairs
        if a["strict"] and b["strict"]
    ]
    rng = Random(SEED)
    samples = sorted(sum(rng.choices(diff, k=len(diff))) for _ in range(draws))

    def bound(offset):
        return samples[offset] / len(diff) / NS

    base = sum(a["cost_ns"] for a, b in pairs)
    return {
        "pairs": len(diff),
        "both": counts[1, 1],
        "wins": counts[0, 1],
        "losses": counts[1, 0],
        "neither": counts[0, 0],
        "mean_saved_s": fmean(diff) / NS,
        "fraction_saved": sum(diff) / base if base else None,
        "ci95_s": [bound(draws // 40), bound(-1 - draws // 40)],
        "both_mean_saved_s": fmean(both) / NS if both else None,
        "both_median_saved_s": median(both) / NS if both else None,
        "extra_requests": sum(b["requests"] - a["requests"] for a, b in pairs),
    }


def metrics(r, sample):
    requests, turns = r["requests"], r["turns"]
    calls, reads = r["calls"], r["reads"]
    if not 1 <= len(requests) <= 2 or r["start"] >= r["end"]:
        raise ValueError("invalid session")
    if any(type(ack) is not bool for ack in r["receiptOK"]):
        raise ValueError("invalid receipt marker")
    prev = r["start"]
    for request, turn in zip(requests, turns, strict=True):
        if not prev <= request["at"] <= turn["at"] <= r["end"]:
            raise ValueError("request clock")
        if any(
            type(turn[k]) is not int or turn[k] < 0
            for k in ("input", "output", "cached")
        ):
            raise ValueError("invalid provider usage")
        prev = turn["at"]
    first = turns[0]["at"]
    resume = requests[1]["at"] if len(requests) > 1 else r["end"]
    prev = requests[0]["at"]
    for call in calls:
        if not prev <= call["at"] <= first:
            raise ValueError("invalid tool declaration")
        prev = call["at"]
    paths = [c["path"] for c in calls]
    for read in reads:
        i, start, end = read["file"], read["start"], read["end"]
        if not 0 <= i < r["width"]:
            raise ValueError("read outside snapshot")
        when = calls[paths.index(sample["paths"][i])]["at"]
        if (
            not when <= start <= end <= resume
            or end - start + 2000 < sample["delays"][i] * 1000
        ):
            raise ValueError("invalid read clock")
        if r["policy"] != "C" and start < first:
            raise ValueError("early baseline read")
    if r["policy"] == "A" and any(
        a["end"] > b["start"] for a, b in itertools.pairwise(reads)
    ):
        raise ValueError("parallel reads in A")
    try:
        answer = json.loads(r["answer"])
    except ValueError:
        answer = None
    ok = (
        [t["stop"] for t in turns] == ["toolUse", "stop"]
        and r["receiptOK"] == [True] * r["width"]
        and sorted(x["file"] for x in reads) == list(range(r["width"]))
        and paths == sample["paths"]
        and answer == sample["values"]
    )
    if ok is not r["ok"]:
        raise ValueError("score disagrees with transcript")
    elapsed = (r["end"] - r["start"]) * 1000
    return {
        "strict": int(ok),
        "elapsed_ns": elapsed,
        "cost_ns": min(LIMIT, elapsed) if ok else LIMIT,
        "early_us": max([0] + [first - x["start"] for x in reads]),
        "window_us": first - calls[0]["at"] if calls else 0,
        "before_us": first - r["start"],
        "barrier_us": resume - first,
        "after_us": r["end"] - resume,
        "requests": len(requests),
        "reads": len(reads),
        **{k: sum(t[k] for t in turns) for k in ("input", "output", "cached")},
    }


def groups(root):
    manifest = json.loads((root / "manifest.json").read_bytes())
    # Use only the data generator, never the live runner, for offline verification.
    expected = json.loads(
        subprocess.check_output(
            [
                "node",
                "--input-type=module",
                "-e",
                'import {waves,snapshot} from "./live-plan.ts"; const w=waves(); console.log(JSON.stringify([w,w.map(g=>g.map(snapshot))]))',
            ],
            cwd=PI,
        )
    )
    plan, samples = expected
    if (
        manifest["plan"] != plan
        or manifest["clients"] != 32
        or manifest["clock"] != "us"
        or manifest["pi"] != "1.10.0"
        or manifest["model"]["api"] != "openai-responses"
        or manifest["model"]["id"] != "Qwen/Qwen4-35B-A3B"
        or manifest["model"]["maxTokens"] != 384
    ):
        raise ValueError("not the planned 32-client crossover")
    for name in (
        "live-plan.ts",
        "live.ts",
        "package-lock.json",
        "index.ts",
        "bridge.ts",
        "../../src/streampilot/pi_bridge.py",
        "live-plan.md",
        *(["stagger.md"] if manifest.get("spacingMs") else []),
    ):
        source = PI / name
        if name == "live.ts" and (root / "collector-v1.txt").exists():
            source = root / "collector-v1.txt"
        if name == "index.ts" and (root.parent / "pi-index-v1.txt").exists():
            source = root.parent / "pi-index-v1.txt"
        if checksum(source) != manifest["sources"][name]:
            raise ValueError(f"changed Pi source {name}")
    results = defaultdict(dict)
    hashes = {}
    end = 0
    with (root / "trials.jsonl").open("rb") as f:
        for batch, jobs, snapshots in zip(f, plan, samples, strict=True):
            rows = json.loads(batch)
            spacing = manifest.get("spacingMs", 0)
            if spacing not in (0, 20):
                raise ValueError("unknown launch spacing")
            for lane, (r, job, sample) in enumerate(
                zip(rows, jobs, snapshots, strict=True)
            ):
                if r["start"] < end or any(r[k] != v for k, v in job.items()):
                    raise ValueError("invalid wave or assignment")
                if (
                    spacing
                    and r["start"] - rows[0]["start"] + 2000 < lane * spacing * 1000
                ):
                    raise ValueError("missing launch offset")
                digest = r["requests"][0]["hash"]
                if not digest or hashes.setdefault(r["id"], digest) != digest:
                    raise ValueError("unmatched first payload")
                results[r["width"], r["profile"], r["id"]][r["policy"]] = metrics(
                    r, sample
                )
            end = max(r["end"] for r in rows)
    return results


def summarize(groups, draws=DRAWS):
    def policy(rows):
        return {
            **{
                k: sum(r[k] for r in rows)
                for k in ("strict", "requests", "input", "output", "cached", "reads")
            },
            "early_over_10ms": sum(r["early_us"] > 10000 for r in rows),
            "median_early_s": median(r["early_us"] for r in rows) / 1e6,
            "median_window_s": median(r["window_us"] for r in rows) / 1e6,
            "mean_s": fmean(r["elapsed_ns"] for r in rows) / 1e9,
            "mean_cost_s": fmean(r["cost_ns"] for r in rows) / 1e9,
            **{
                f"mean_{k}_s": fmean(r[k + "_us"] for r in rows) / 1e6
                for k in ("before", "barrier", "after")
            },
        }

    result = {}
    for width in (4, 2):
        for profile in ("native", "skew"):
            cases = {
                i: g for (w, p, i), g in groups.items() if (w, p) == (width, profile)
            }

            def pair(base, candidate, slot=None, *, cases=cases, width=width):
                pairs = [
                    (g[base], g[candidate])
                    for i, g in cases.items()
                    if slot is None or i % width == slot
                ]
                return compare(pairs, draws)

            item = {
                "policies": {p: policy([g[p] for g in cases.values()]) for p in "ABC"},
                "C_vs_B": pair("B", "C"),
                "B_vs_A": pair("A", "B"),
                "C_vs_A": pair("A", "C"),
            }
            if profile == "skew":
                item["C_vs_B_by_slow_position"] = [
                    pair("B", "C", i) for i in range(width)
                ]
            result[f"{width}_{profile}"] = item
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--from-waves", type=Path, help="pack a completed live run")
    args = parser.parse_args()
    root = args.root
    if source := args.from_waves:
        manifest = (source / "manifest.json").read_bytes()
        waves = [
            source / f"wave-{i}.json" for i in range(len(json.loads(manifest)["plan"]))
        ]
        if set(waves) != set(source.glob("wave-*.json")):
            raise ValueError("incomplete or unexpected waves")
        root.mkdir(parents=True)
        (root / "manifest.json").write_bytes(manifest)
        (root / "trials.jsonl").write_bytes(b"".join(p.read_bytes() for p in waves))
    stats = summarize(groups(root))
    report = {
        "bootstrap_draws": DRAWS,
        "profiles": stats,
        "manifest_sha256": checksum(root / "manifest.json"),
        "trials_sha256": checksum(root / "trials.jsonl"),
    }
    seal(root / "summary.json", report, create=bool(source))
    print(json.dumps(stats["4_skew"]["C_vs_B"], indent=2))


if __name__ == "__main__":
    main()
