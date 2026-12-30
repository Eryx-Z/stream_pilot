"""Reconstruct paired handoff trials and score them offline, including failures."""

import argparse
import asyncio
import gzip
import os
from collections import Counter
from pathlib import Path
from statistics import fmean

from eryx_evidence import counters, server_info
from handoff_study import CONTRACTS, REPORT, prepare
from protocol_e1 import inspect
from protocol_handoff import CONDITIONS, grade
from stream_score import adjudicate
from stream_trial import checksum, seal
from streampilot_benchmarks._json import load_object


def groups(definitions, synthetic):
    names = set(definitions)
    if synthetic:
        direct = {name for name, case in synthetic.items() if not case.transform}
        return {"all": names, "direct": direct, "transform": names - direct}
    issues = load_object(CONTRACTS.read_bytes())["all"]["issues"]
    conflict = names.intersection(issue["case"] for issue in issues)
    return {"all": names, "conflict": conflict, "other": names - conflict}


def paired(scores, names):
    def aggregate(table):
        rows = [table[name] for name in sorted(names)]
        return {
            **{
                key: sum(row[key] for row in rows)
                for key in (
                    "strict",
                    "subtasks",
                    "requests",
                    "tokens",
                    "missing_usage",
                    "reads",
                    "denied",
                )
            },
            "mean_cost_s": fmean(row["cost_s"] for row in rows),
            "terminals": Counter(row["reason"] for row in rows),
            "miss": Counter(row["miss"] for row in rows if row["miss"]),
        }

    base, hint = (scores[c] for c in CONDITIONS)
    if base.keys() != hint.keys() or not names <= base.keys():
        raise ValueError("unmatched handoff pair")
    success = [{n for n in names if table[n]["strict"]} for table in (base, hint)]
    a, b = success
    return {
        "pairs": len(names),
        "base": aggregate(base),
        "hint": aggregate(hint),
        "both": len(a & b),
        "neither": len(names - a - b),
        "wins": sorted(b - a),
        "losses": sorted(a - b),
    }


async def grade_novel(rows, jobs, cases, synthetic):
    scores = {condition: {} for condition in CONDITIONS}
    for row, (wave, key, arm) in zip(rows, jobs, strict=True):
        name, condition = key
        if (row["wave"], row["case"], row["arm"]) != (
            wave,
            name,
            arm,
        ) or name in scores[condition]:
            raise ValueError("invalid handoff assignment")
        fixture = synthetic[name]
        calls, denied = await inspect(cases[key], row, fixture.calculate)
        exact = fixture.correct(row)
        events = row["trace"]["events"]
        ok, cost = adjudicate(events, exact)
        usage = [t["usage"] for t in row["turns"]]
        scores[condition][name] = {
            "strict": int(ok),
            "subtasks": int(exact),
            "miss": "" if exact else "chain",
            "reason": events[-1]["detail"],
            "cost_s": cost / 1e9,
            "requests": len(usage),
            "tokens": sum(u.get("total_tokens", 0) for u in usage),
            "missing_usage": sum(not u for u in usage),
            "denied": denied.total(),
            "reads": len(calls),
        }
    return scores


def service(root, client):
    path = root / "service.jsonl.gz"
    with gzip.open(path) as fp:
        server = server_info(load_object(next(fp)))
        points = list(map(load_object, fp))
    seal(root / "server.json", server)
    samples = [p for p in points if "unavailable" not in p]
    if not samples or samples[0] != points[0] or samples[-1] != points[-1]:
        raise ValueError("missing boundary samples")
    return {
        "samples_sha256": checksum(path),
        "missing": len(points) - len(samples),
        "server": server,
        "start": samples[0]["t"],
        "end": samples[-1]["t"],
        **counters(samples, client),
    }


async def audit(root, suite, create):
    manifest, cases, tasks, synthetic = prepare(suite)
    seal(root / "manifest.json", manifest)
    strata = groups(manifest["definitions"], synthetic)
    report = {
        "manifest_sha256": checksum(root / "manifest.json"),
        "scorer_sha256": checksum(Path(__file__)),
        "rounds": {},
    }
    client = Counter()
    details = {}
    for repeat, jobs in manifest["rotations"].items():
        path = root / f"rep{repeat}.jsonl.gz"
        with gzip.open(path) as fp:
            rows = list(map(load_object, fp))
        for row in rows:
            for turn in row["turns"]:
                usage = turn["usage"]
                client.update(
                    requests=1,
                    incomplete=int(not usage),
                    input=usage.get("input_tokens", 0),
                    output=usage.get("output_tokens", 0),
                )
        if synthetic:
            scores = await grade_novel(rows, jobs, cases, synthetic)
        else:
            scores = (await grade(path, cases, jobs, tasks))["scores"]
        if any(table.keys() != strata["all"] for table in scores.values()):
            raise ValueError("incomplete cohort")
        details[repeat] = {"scores": scores, "sessions_sha256": checksum(path)}
        summary = {k: paired(scores, ids) for k, ids in strata.items()}
        report["rounds"][repeat] = summary
        for k, pair in summary.items():
            print(
                suite,
                repeat,
                k,
                pair["base"]["strict"],
                "->",
                pair["hint"]["strict"],
                "/",
                pair["pairs"],
                "wins",
                len(pair["wins"]),
                "losses",
                len(pair["losses"]),
                flush=True,
            )
    report["service"] = service(root, client)
    server = report["service"]["server"]
    if server["model"] != manifest["model"] or server["context"] != 65536:
        raise ValueError("different model or context")
    for repeat, data in details.items():
        seal(root / f"rep{repeat}.json", data, create=create)
    seal(root / "summary.json", report, create=create)
    print(suite, client["requests"], "requests checked")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--create", action="store_true")
    mode.add_argument("--verify", action="store_true")
    parser.add_argument("--root", type=Path, default=REPORT)
    parser.add_argument("--suite", choices=("novel", "transfer"))
    args = parser.parse_args()
    if os.getenv("PYTHONHASHSEED") != "10":
        parser.error("set PYTHONHASHSEED=10")
    for suite in [args.suite] if args.suite else ("novel", "transfer"):
        asyncio.run(audit(args.root / suite, suite, args.create))
