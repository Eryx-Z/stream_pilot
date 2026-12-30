"""Audit the native Pi workflow crossover offline. All times in the report are seconds.

Savings are B minus C, including unsuccessful sessions. Throughput divides
sessions by total active wave time. Resample paired waves, keeping the same
four tasks together across loads and slow positions in the pooled interval.
"""

import argparse
import gzip
import json
import math
import re
import sys
from collections import Counter, defaultdict
from hashlib import sha256
from pathlib import Path
from random import Random
from statistics import fmean, median

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "eval"))
from eryx_evidence import counters, server_info

USAGE = ("requests", "input", "output", "cached")
DRAWS = 10_000


def check(ok, message):
    if not ok:
        raise ValueError(message)


def digest(value):
    raw = json.dumps(value, separators=(",", ":"), ensure_ascii=False).encode()
    return sha256(raw).hexdigest()


def schedule(manifest):
    smoke = manifest["smoke"]
    n = 4 if smoke else 16
    model = manifest["model"]
    check(
        type(smoke) is bool
        and manifest["clock"] == "ms"
        and manifest["clients"] == [1, 4]
        and manifest["seed"] == 20261228
        and manifest["requestMs"] == 55000
        and manifest["pi"] == "1.10.0"
        and model["api"] == "openai-responses"
        and model["id"] == "Qwen/Qwen4-35B-A3B"
        and model["maxTokens"] == 512
        and model["contextWindow"] == 65536,
        "unexpected model or run configuration",
    )
    tasks = manifest["tasks"]
    ids = [t["id"] for t in tasks]
    check(manifest["taskCount"] == n and ids == list(range(n)), "task coverage")
    for t in tasks:
        check(
            len(t["targets"]) == len(set(t["targets"])) == len(t["values"]) == 4
            and t["targets"][0] == "check"
            and all(type(v) is int for v in t["values"]),
            "invalid task snapshot",
        )
    plan = []
    for r, slow in enumerate(("first", "last")):
        for load in (1, 4):
            if smoke and load != (1, 4)[r]:
                continue
            for offset in range(0, load if smoke else n, load):
                for arm in "CB" if (r + offset // load) % 2 else "BC":
                    plan.append(
                        {
                            "round": r,
                            "slow": slow,
                            "arm": arm,
                            "load": load,
                            "ids": ids[offset : offset + load],
                        }
                    )
    check(manifest["plan"] == plan, "unexpected crossover schedule")
    return plan, dict(zip(ids, tasks, strict=True))


def measure(row, task):
    start, end = row["start"], row["end"]
    turns, requests = row["turns"], row["requests"]
    check(
        0 <= start < end < math.inf and 1 <= len(turns) == len(requests) <= 2,
        "session clock or requests",
    )
    prev = start
    for request, turn in zip(requests, turns, strict=True):
        check(prev <= request["at"] <= turn["at"] <= end, "request clock")
        check(re.fullmatch(r"[a-f0-9]{64}", request["hash"]), "request hash")
        check(
            all(type(turn[k]) is int for k in ("input", "output", "cached"))
            and 0 <= turn["cached"] <= turn["input"]
            and turn["input"] > 0
            and 0 <= turn["output"] <= 512,
            "model usage",
        )
        check(turn["stop"] in ("stop", "toolUse", "length"), "model error")
        prev = turn["at"]
    stops = [t["stop"] for t in turns]
    check(row["status"] == stops[-1], "session status")
    r = row["round"]
    targets = task["targets"][r:] + task["targets"][:r]
    expected = task["values"][r:] + task["values"][:r]
    check(
        row["targets"] == targets
        and row["expected"] == expected
        and all(type(n) is int for n in row["expected"]),
        "changed expected result",
    )

    calls = {}
    prev = start
    for c in row["calls"]:
        key, i = c["id"], c["turn"]
        check(
            key and key not in calls and 0 <= i < len(turns),
            "duplicate or invalid declaration",
        )
        check(
            prev <= c["at"] <= turns[i]["at"] and requests[i]["at"] <= c["at"],
            "declaration clock",
        )
        prev = c["at"]
        calls[key] = c

    def boundary(i):
        return requests[i + 1]["at"] if i + 1 < len(requests) else end

    tools = {}
    for t in row["tools"]:
        key = t["id"]
        check(key in calls and key not in tools, "unknown or duplicate execution")
        c = calls[key]
        i = c["turn"]
        check(
            t["name"] == "inspect"
            and t["target"] in targets
            and all(t[k] == c[k] for k in ("turn", "name", "target", "argsHash"))
            and t["argsHash"] == digest({"target": t["target"]}),
            "tool arguments",
        )
        check(c["at"] <= t["start"] <= t["end"] <= boundary(i), "tool clock")
        check(row["arm"] == "C" or t["start"] >= turns[i]["at"], "early baseline tool")
        check(type(t["ok"]) is bool, "tool status")
        if t["ok"]:
            check(
                type(t["value"]) is int
                and t["resultHash"]
                == digest([{"type": "text", "text": str(t["value"])}]),
                "tool result",
            )
        tools[key] = t

    receipts = row["receipts"]
    ids = [receipt["id"] for receipt in receipts]
    # Truncated streams can declare tools that never execute.
    check(
        ids == list(calls)[: len(ids)]
        and ("length" in stops or len(ids) == len(calls)),
        "receipt order",
    )
    prev = start
    for receipt in receipts:
        key = receipt["id"]
        c, tool = calls[key], tools.get(key)
        i = c["turn"]
        check(
            prev <= receipt["at"] <= boundary(i)
            and receipt["at"] >= turns[i]["at"]
            and receipt["name"] == c["name"]
            and type(receipt["error"]) is bool,
            "receipt clock or name",
        )
        prev = receipt["at"]
        if tool is None:
            check(receipt["error"], "successful receipt without execution")
        else:
            check(receipt["at"] >= tool["end"], "premature receipt")
            check(receipt["error"] is not tool["ok"], "unmatched receipt status")
            if tool["ok"]:
                check(
                    receipt["value"] == tool["value"]
                    and type(receipt["value"]) is int
                    and receipt["resultHash"] == tool["resultHash"],
                    "receipt content",
                )

    try:
        answer = json.loads(row["answer"])
    except ValueError:
        answer = None
    answer_ok = answer == expected and all(type(v) in (int, float) for v in answer)
    check(row["answerOK"] is answer_ok, "answer score disagrees with trace")
    ok = (
        stops == ["toolUse", "stop"]
        and len(calls) == len(tools) == len(receipts) == 4
        and [c["target"] for c in calls.values()] == targets
        and all(c["turn"] == 0 for c in calls.values())
        and all(t["ok"] for t in tools.values())
        and [x["value"] for x in receipts] == expected
        and answer_ok
    )
    check(row["ok"] is ok, "score disagrees with trace")
    first = turns[0]["at"]
    early = max([0] + [first - t["start"] for t in tools.values()])
    slow = [t for t in tools.values() if t["target"] == "check"]
    lead = max([0] + [first - t["start"] for t in slow])
    check(
        row["earlyMs"] == lead and row["firstEarlyMs"] == early,
        "early-start measurement",
    )
    return {
        "passed": int(ok),
        "answer_ok": int(answer_ok),
        "s": (end - start) / 1000,
        "requests": len(requests),
        **{k: sum(t[k] for t in turns) for k in ("input", "output", "cached")},
        "tools": len(tools),
        "checks": len(slow),
        "check_s": sum(t["end"] - t["start"] for t in slow) / 1000,
        "lead_s": lead / 1000,
        "first_lead_s": early / 1000,
    }


def waves(folder, manifest):
    plan, tasks = schedule(manifest)
    archive = folder / "trials.jsonl"
    files = set(folder.glob("wave-*.json"))
    if archive.exists():
        check(not files, "ambiguous wave files")
        raw = archive.read_bytes()
        batches = raw.splitlines()
    else:
        paths = [folder / f"wave-{i}.json" for i in range(len(plan))]
        check(files == set(paths), "incomplete wave files")
        batches = [p.read_bytes().strip() for p in paths]
        raw = b"".join(b + b"\n" for b in batches)
    previous = 0
    hashes = {}
    result = []
    for i, (job, batch) in enumerate(zip(plan, batches, strict=True)):
        rows = json.loads(batch)
        start = min(r["start"] for r in rows)
        end = max(r["end"] for r in rows)
        check(
            previous <= start
            and max(r["start"] for r in rows) < min(r["end"] for r in rows),
            "wave overlap or missing concurrency",
        )
        previous = end
        measured = []
        for row, key in zip(rows, job["ids"], strict=True):
            check(
                row["id"] == key
                and all(row[k] == job[k] for k in ("round", "load", "slow", "arm")),
                "wrong wave assignment",
            )
            measured.append(measure(row, tasks[key]))
            h = row["requests"][0]["hash"]
            check(
                hashes.setdefault((key, job["round"]), h) == h,
                "unmatched first request",
            )
        result.append({**job, "wave": i, "s": (end - start) / 1000, "rows": measured})
    return result, sha256(raw).hexdigest()


def percentile95(values):
    return sorted(values)[math.ceil(len(values) * 0.95) - 1]


def usage(rows):
    return {k: sum(r[k] for r in rows) for k in USAGE}


def wave_stats(wave):
    rows = wave["rows"]
    return {
        **{k: v for k, v in wave.items() if k != "rows"},
        **usage(rows),
        "passed": sum(r["passed"] for r in rows),
        "session_s": [r["s"] for r in rows],
        "sessions_per_s": len(rows) / wave["s"],
    }


def totals(waves):
    rows = [r for wave in waves for r in wave["rows"]]
    seconds = [r["s"] for r in rows]
    spans = [w["s"] for w in waves]
    active = sum(spans)
    counts = {
        k: sum(r[k] for r in rows) for k in ("passed", "answer_ok", "tools", "checks")
    }
    return {
        **counts,
        **usage(rows),
        "sessions": len(rows),
        "mean_s": fmean(seconds),
        "median_s": median(seconds),
        "p95_s": percentile95(seconds),
        "waves": len(waves),
        "active_s": active,
        "mean_wave_s": fmean(spans),
        "median_wave_s": median(spans),
        "p95_wave_s": percentile95(spans),
        "sessions_per_s": len(rows) / active,
        "passed_per_s": counts["passed"] / active,
        "mean_check_s": sum(r["check_s"] for r in rows) / counts["checks"]
        if counts["checks"]
        else None,
        "checks_early_over_10ms": sum(r["lead_s"] > 0.01 for r in rows),
        "mean_check_lead_s": fmean(r["lead_s"] for r in rows),
        "mean_first_lead_s": fmean(r["first_lead_s"] for r in rows),
    }


def interval(clusters):
    # All observations in a matched batch share server load. A task observed
    # at both loads belongs to the same four-client batch throughout.
    means = [fmean(values) for values in clusters.values()]
    rng = Random(20261228)
    draws = sorted(fmean(rng.choices(means, k=len(means))) for _ in range(DRAWS))
    return [draws[DRAWS // 40 - 1], draws[39 * DRAWS // 40 - 1]]


def aggregate(pairs):
    wins = Counter()
    saved, spans = defaultdict(list), defaultdict(list)
    diffs, good = [], []
    width = max(pair["B"]["load"] for pair in pairs)
    for pair in pairs:
        b, c = pair["B"], pair["C"]
        block = b["ids"][0] // width
        spans[block].append(b["s"] - c["s"])
        for x, y in zip(b["rows"], c["rows"], strict=True):
            wins[x["passed"], y["passed"]] += 1
            delta = x["s"] - y["s"]
            diffs.append(delta)
            saved[block].append(delta)
            if x["passed"] and y["passed"]:
                good.append(delta)
    b, c = (totals([pair[arm] for pair in pairs]) for arm in "BC")
    return {
        "B": b,
        "C": c,
        "pairs": len(diffs),
        "bootstrap_blocks": len(saved),
        "both": wins[1, 1],
        "B_only": wins[1, 0],
        "C_only": wins[0, 1],
        "neither": wins[0, 0],
        "C_faster": sum(v > 0 for v in diffs),
        "mean_saved_s": fmean(diffs),
        "median_saved_s": median(diffs),
        "saved_ci95_s": interval(saved),
        "both_mean_saved_s": fmean(good) if good else None,
        "mean_wave_saved_s": b["mean_wave_s"] - c["mean_wave_s"],
        "wave_saved_ci95_s": interval(spans),
        "throughput_ratio": c["sessions_per_s"] / b["sessions_per_s"],
    }


def service(folder, model, client):
    path = folder / "server.jsonl.gz"
    with gzip.open(path) as f:
        engine = server_info(json.loads(next(f)))
        points = list(map(json.loads, f))
    check(
        engine["model"] == model["id"] and engine["context"] == model["contextWindow"],
        "different server model",
    )
    valid = [p for p in points if "unavailable" not in p]
    check(
        valid and valid[0] == points[0] and valid[-1] == points[-1],
        "missing boundary samples",
    )
    usage = counters(valid, {**client, "incomplete": 0})
    return {"server": engine, "missing": len(points) - len(valid), **usage}


def report(folder, *, sources=False, client_only=False):
    raw = (folder / "manifest.json").read_bytes()
    manifest = json.loads(raw)
    if sources:
        paths = manifest["sources"]
        check(
            "workflow-live.ts" in paths and "workflow-tools.ts" in paths,
            "missing collector sources",
        )
        for name, expected in paths.items():
            path = (ROOT / "eval/pi" / name).resolve()
            check(
                path.is_relative_to(ROOT)
                and sha256(path.read_bytes()).hexdigest() == expected,
                f"source changed: {name}",
            )
    batches, checksum = waves(folder, manifest)
    groups = defaultdict(list)
    pairs = []
    for i in range(0, len(batches), 2):
        wave = batches[i]
        pair = {w["arm"]: w for w in batches[i : i + 2]}
        pairs.append(pair)
        groups[f"{wave['slow']}_{wave['load']}"].append(pair)
    hashes = {"manifest.json": sha256(raw).hexdigest(), "trials.jsonl": checksum}
    result = {
        "smoke": manifest["smoke"],
        "sha256": hashes,
        "all": aggregate(pairs),
        "conditions": {name: aggregate(group) for name, group in groups.items()},
        "waves": [wave_stats(w) for w in batches],
    }
    if not client_only:
        hashes["server.jsonl.gz"] = sha256(
            (folder / "server.jsonl.gz").read_bytes()
        ).hexdigest()
        result["service"] = service(folder, manifest["model"], usage(result["waves"]))
    return result


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("folder", type=Path)
    cli.add_argument(
        "--sources", action="store_true", help="also check collection code hashes"
    )
    cli.add_argument(
        "--client-only", action="store_true", help="omit server counter reconciliation"
    )
    cli.add_argument(
        "--verify", action="store_true", help="compare against summary.json"
    )
    args = cli.parse_args()
    result = report(args.folder, sources=args.sources, client_only=args.client_only)
    if args.verify:
        check(
            result == json.loads((args.folder / "summary.json").read_bytes()),
            "published summary changed",
        )
        print(result["all"]["pairs"], "matched Pi workflow pairs verified")
    else:
        print(json.dumps(result, indent=2, allow_nan=False))
