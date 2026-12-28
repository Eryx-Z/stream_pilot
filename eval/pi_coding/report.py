"""Recompute the paired Pi repair comparison. No tools, model or candidate code run."""

import argparse
import hashlib
import json
from collections import Counter, defaultdict
from pathlib import Path
from random import Random
from statistics import fmean, median

if __package__:
    from .judge import load_cases
else:
    from judge import load_cases


def check(ok, message):
    if not ok:
        raise ValueError(message)


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def measure(row, case):
    arm, requests, turns = row["arm"], row["requests"], row["turns"]
    check(row["caseHash"] == case["caseHash"], "changed task")
    check(row["seed"] == 20261228 + row["round"], "wrong seed")
    check(0 < len(requests) == len(turns) <= 6, "incomplete generation")
    check(row["opened"] <= row["start"] < row["end"] <= row["closed"], "loop clock")
    check(row["status"] in ("timeout", turns[-1]["stop"]), "final state")
    check(row["status"] in ("timeout", "stop", "length", "toolUse"), "provider failure")
    if row["status"] == "toolUse":
        check(len(turns) == 6, "unexplained early stop")
    prev = row["start"]
    for request, turn in zip(requests, turns, strict=True):
        check(prev <= request["at"] <= turn["at"] <= row["end"], "request clock")
        check(len(request["hash"]) == 64, "missing request digest")
        check(
            turn["cached"] == 0 and turn["input"] > 0 and 0 <= turn["output"] <= 1536,
            "usage",
        )
        prev = turn["at"]

    calls = {(c["turn"], c["id"]): c for c in row["calls"]}
    check(len(calls) == len(row["calls"]), "duplicate call")
    if row["status"] == "stop" and not any(t["stop"] == "length" for t in turns):
        check(
            [(t["id"], t["name"]) for t in row["calls"]]
            == [(t["id"], t["name"]) for t in row["receipts"]],
            "missing or reordered receipt",
        )
    keys = set()
    leads = []
    for tool in row["tools"]:
        i = tool["turn"]
        key = (i, tool["id"])
        call = calls[key]
        check(key not in keys and call["name"] == tool["name"], "mismatched execution")
        keys.add(key)
        boundary = requests[i + 1]["at"] if i + 1 < len(requests) else row["end"]
        check(
            requests[i]["at"] <= call["at"] <= tool["start"] <= tool["end"] <= boundary,
            "tool clock",
        )
        check(call["at"] <= turns[i]["at"], "late declaration")
        lead = turns[i]["at"] - tool["start"]
        if lead > 0:
            check(arm == "C" and tool["name"] == "read", "unexpected early execution")
            leads.append(lead)
    grade = row["grade"]
    check(grade["passed"] is (grade["status"] == "passed"), "grade mismatch")
    check(set(grade["changed"]) <= set(case["writable"]), "outside patch")
    names = Counter(t["name"] for t in row["tools"])
    if grade["changed"]:
        check(
            any(t["ok"] and t["name"] in ("edit", "write") for t in row["tools"]),
            "no successful edit",
        )
    else:
        check(grade["status"] == "unchanged", "missing patch")
    signatures = {(t["name"], t["argsHash"]) for t in row["tools"]}
    return {
        "passed": int(grade["passed"] and row["status"] == "stop"),
        "tests_passed": int(grade["passed"]),
        "normal_stop": int(row["status"] == "stop"),
        "turn_limit": int(row["status"] == "toolUse"),
        "output_limit": int(row["status"] == "length"),
        "timeout": int(row["status"] == "timeout"),
        "seconds": (row["end"] - row["start"]) / 1000,
        "cold_s": (row["closed"] - row["opened"]) / 1000,
        "requests": len(requests),
        "input": sum(t["input"] for t in turns),
        "output": sum(t["output"] for t in turns),
        "executions": len(row["tools"]),
        "read": names["read"],
        "edit": names["edit"],
        "write": names["write"],
        "duplicates": len(row["tools"]) - len(signatures),
        "tool_errors": sum(r["error"] for r in row["receipts"]),
        "early": len(leads),
        "early_over_10ms": sum(t > 10 for t in leads),
        "sessions_early": int(bool(leads)),
        "tool_ms": sum(t["end"] - t["start"] for t in row["tools"]),
        "read_ms": sum(
            t["end"] - t["start"] for t in row["tools"] if t["name"] == "read"
        ),
    }


def pairs(manifest, rows, cases):
    plan = [
        {"id": key, "round": n, "order": list("CB" if (n + i) % 2 else "BC")}
        for n in range(2)
        for i, key in enumerate(cases)
    ]
    check(manifest["plan"] == plan and not manifest["smoke"], "unplanned crossover")
    check(manifest["clients"] == 1 and manifest["clock"] == "ms", "run config")
    check(
        manifest["pi"] == "1.10.0"
        and manifest["model"]["id"] == "Qwen/Qwen4-35B-A3B"
        and manifest["model"]["maxTokens"] == 1536,
        "versions",
    )
    check(
        manifest["budget"] == {"turns": 6, "wallMs": 180000, "requestMs": 55000},
        "budget",
    )
    check(len(rows) == 2 * len(plan), "incomplete batch")
    previous = 0
    snapshots = {}
    for i, job in enumerate(plan):
        key = job["id"]
        pair = {}
        first = set()
        for row, arm in zip(rows[2 * i : 2 * i + 2], job["order"], strict=True):
            check(
                row["arm"] == arm and row["id"] == key and row["round"] == job["round"],
                "wrong assignment",
            )
            check(
                snapshots.setdefault(key, row["baseHash"]) == row["baseHash"],
                "different source",
            )
            check(previous <= row["opened"], "sessions overlap")
            previous = row["closed"]
            pair[arm] = measure(row, cases[key])
            first.add(row["requests"][0]["hash"])
        check(len(first) == 1, "unmatched first request")
        yield key, pair["B"], pair["C"]


def interval(by_task):
    # Both measurements of the same issue must stay together.
    means = [fmean(group) for group in by_task.values()]
    rng = Random(20261228)
    samples = sorted(fmean(rng.choices(means, k=len(means))) for _ in range(10000))
    return [samples[250], samples[9749]]


def aggregate(data):
    def totals(rows):
        result = {k: sum(row[k] for row in rows) for k in rows[0]}
        for k in ("seconds", "cold_s", "tool_ms", "read_ms"):
            result["mean_" + k] = result.pop(k) / len(rows)
        result["median_s"] = median(row["seconds"] for row in rows)
        return result

    wins = Counter()
    saved = defaultdict(list)
    gains = defaultdict(list)
    for task, b, c in data:
        wins[b["passed"], c["passed"]] += 1
        saved[task].append(b["seconds"] - c["seconds"])
        gains[task].append(c["passed"] - b["passed"])
    b = totals([left for _, left, _ in data])
    c = totals([right for _, _, right in data])
    both = [
        (left, right) for _, left, right in data if left["passed"] and right["passed"]
    ]
    return {
        "tasks": len(saved),
        "pairs": len(data),
        "B": b,
        "C": c,
        "both": wins[1, 1],
        "B_only": wins[1, 0],
        "C_only": wins[0, 1],
        "neither": wins[0, 0],
        "mean_saved_s": b["mean_seconds"] - c["mean_seconds"],
        "saved_ci95_s": interval(saved),
        "success_gain_ci95": interval(gains),
        "both_totals": {
            arm: totals([t[i] for t in both]) if both else None
            for i, arm in enumerate("BC")
        },
        "C_faster": sum(r["seconds"] < l["seconds"] for _, l, r in data),
        "by_task": {
            task: {
                arm: {
                    "passed": sum(
                        pair[i]["passed"] for pair in data if pair[0] == task
                    ),
                    "mean_s": fmean(
                        pair[i]["seconds"] for pair in data if pair[0] == task
                    ),
                }
                for i, arm in enumerate("BC", 1)
            }
            for task in saved
        },
    }


def report(folder, sources=False):
    manifest = json.loads((folder / "manifest.json").read_bytes())
    rows = [
        json.loads(line) for line in (folder / "trials.jsonl").read_bytes().splitlines()
    ]
    if sources:
        pi = Path(__file__).resolve().parents[2] / "integrations/pi"
        for path, digest in manifest["sources"].items():
            check(sha(pi / path) == digest, f"source changed: {path}")
    cases = load_cases()
    data = list(pairs(manifest, rows, cases))
    stats = aggregate(data)
    stats["rounds"] = [
        {
            arm: {
                "passed": sum(pair[index]["passed"] for pair in batch),
                "mean_s": fmean(pair[index]["seconds"] for pair in batch),
            }
            for index, arm in enumerate("BC", 1)
        }
        for batch in (data[: len(cases)], data[len(cases) :])
    ]
    stats["sha256"] = {
        name: sha(folder / name) for name in ("manifest.json", "trials.jsonl")
    }
    stats["same_patch"] = sum(
        a["grade"]["hash"] == b["grade"]["hash"] and bool(a["grade"]["changed"])
        for a, b in zip(rows[::2], rows[1::2], strict=True)
    )
    return stats


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path)
    parser.add_argument(
        "--sources", action="store_true", help="also check the collection code"
    )
    args = parser.parse_args()
    print(json.dumps(report(args.folder, args.sources), indent=2))
