"""Diagnostics on the complete E2 archive and the separate single-client probe."""

import argparse
import csv
import gzip
import json
from collections import Counter, defaultdict
from pathlib import Path
from statistics import median

from architecture import POLICIES
from architecture_load import validate_load
from architecture_plan import DEFAULT, PROFILES
from architecture_report import DRAWS, compare
from eryx_diagnosis import diagnose
from eryx_mini import behavior, service, timing
from stream_trial import checksum, seal

from streampilot.agent.protocol import _parse

ROOT = Path(__file__).parent


def read(path):
    return json.loads(path.read_bytes())


def breakdown(score, events):
    """One category per failure, even when more than one check fails."""
    if score["strict"]:
        return "passed"
    if score["terminal"] != "VERIFIED":
        return score["terminal"]
    for kind in ("tool.denied", "tool.failed", "tool.timeout", "tool.discarded"):
        if any(e["kind"] == kind for e in events):
            return kind
    if not score["upstream_miss"]:
        raise ValueError("unexplained strict failure")
    return score["upstream_miss"]


def active_reads(row):
    """Use actual start/stop times, excluding reads without observed completion."""
    names = (
        e["source"].partition(".")[0]
        for e in row["trace"]["events"]
        if e["kind"] == "tool.started"
    )
    spans = list(zip(names, row["calls"], strict=True))
    for event in row["trace"]["events"]:
        if event["kind"] != "inference.started":
            continue
        start = event["at_ns"]
        old = [c["stop"] for _, c in spans if c["start"] <= start < c.get("stop", 0)]
        if old:
            new = [c["start"] for src, c in spans if src == event["source"]]
            yield max(old) - start, min(new) - start if new else None


def read_summary(times):
    delays = [d for _, d in times if d is not None]
    gaps = [d - r for r, d in times if d is not None]
    return {
        "active": len(times),
        "with_new_read": len(delays),
        "cross_round": sum(g < 0 for g in gaps),
        "median_remaining_ms": median(r for r, _ in times) / 1e6 if times else None,
        "median_dispatch_ms": median(delays) / 1e6 if delays else None,
        "median_gap_ms": median(gaps) / 1e6 if gaps else None,
        "minimum_gap_ms": min(gaps) / 1e6 if gaps else None,
    }


def subset(groups):
    return {
        "cases": len(groups),
        "strict": {a: sum(g[a]["strict"] for g in groups) for a in POLICIES},
        "requests": {a: sum(g[a]["requests"] for g in groups) for a in POLICIES},
        "D_vs_B": compare([(g["B"], g["D"]) for g in groups], DRAWS),
        "C_vs_B": compare([(g["B"], g["C"]) for g in groups], DRAWS),
    }


def scored(folder):
    seen = set()
    with (
        (folder / "sessions.csv").open() as f,
        gzip.open(folder / "trials.jsonl.gz") as raw,
    ):
        for score, row in zip(csv.DictReader(f), map(json.loads, raw), strict=True):
            key = score["case"], score["profile"], score["policy"]
            job = row["names"]
            if key != (row["case"], job["profile"], job["policy"]) or key in seen:
                raise ValueError("mismatched assignment")
            seen.add(key)
            for k in ("strict", "cost_ns", "requests", "elapsed_ns", "request_ns"):
                score[k] = int(score[k])
            yield key, (row, score)


def table_details(folder, omitted):
    table = {p: defaultdict(dict) for p in PROFILES}
    failure = {p: {a: Counter() for a in POLICIES} for p in PROFILES}
    active = defaultdict(list)
    subtasks = {}
    for (name, p, a), (row, score) in scored(folder):
        table[p][name][a] = score
        ids = frozenset(row["names"]["delay_ms"])
        if subtasks.setdefault(name, ids) != ids:
            raise ValueError("inconsistent subtask assignment")
        failure[p][a][breakdown(score, row["trace"]["events"])] += 1
        if a == "D":
            active[p].extend(active_reads(row))
    profiles = {}
    for p, groups in table.items():
        if not omitted < groups.keys() or any(
            g.keys() != set(POLICIES) for g in groups.values()
        ):
            raise ValueError("incomplete assignments")
        previous = set().union(*(subtasks[k] for k in omitted))
        profiles[p] = {
            "outcomes": failure[p],
            "reads": read_summary(active[p]),
            "distinct_subtasks": len(set().union(*subtasks.values())),
            "E1_distinct_subtasks": len(previous),
            "excluding_E1": subset([g for n, g in groups.items() if n not in omitted]),
            "no_E1_subtasks": subset(
                [g for n, g in groups.items() if previous.isdisjoint(subtasks[n])]
            ),
        }
    return profiles


def parse_issue(row):
    """Classify only lines released to the decoder, never an unfinished suffix."""
    turn = row["turns"][-1]
    lines = turn["output"].split("\n")
    if not turn["eos"]:
        if row["names"]["arm"] == "buffered":
            return "undetermined"
        lines.pop()
    for line in lines:
        if line.strip():
            try:
                _parse(line)
            except json.JSONDecodeError:
                return "json"
            except (ValueError, TypeError):
                return "frame"
    return "undetermined"


def failure_patterns(folder):
    """Post-hoc splits only. Do not refit the scheduler or adjust any score."""
    contracts = Path("reports/protocol-e1/ordered/contracts.json")
    audit = read(contracts)["all"]
    conflicting = {x["case"] for x in audit["issues"]}
    scores = {p: defaultdict(dict) for p in PROFILES}
    calls = {}
    failed_streams = defaultdict(list)
    for key, (row, score) in scored(folder):
        name, profile, policy = key
        scores[profile][name][policy] = score
        if score["terminal"] == "INFERENCE_FAILED":
            failed_streams[parse_issue(row)].append(row["index"])
        # The scorer preserves order within a subtask, ignoring interleaving.
        calls[key] = defaultdict(list)
        for call in row["calls"]:
            calls[key][call["task"]].append(call["text"])
    profiles = {}
    for p, groups in scores.items():
        if (
            len(groups) != audit["cases"]
            or len(conflicting) != audit["conflicting_cases"]
            or not conflicting < groups.keys()
            or any(g.keys() != set(POLICIES) for g in groups.values())
        ):
            raise ValueError("catalog and evaluation cohorts differ")
        shared = {}
        for arm in ("C", "D"):
            failed = [
                n
                for n, g in groups.items()
                if not g["B"]["strict"] and not g[arm]["strict"]
            ]
            shared[f"{arm}_vs_B"] = {
                "neither": len(failed),
                "same_per_task": sum(
                    calls[n, p, "B"] == calls[n, p, arm] for n in failed
                ),
            }
        profiles[p] = {
            "both_failed": shared,
            "none_passed": sum(
                not any(t["strict"] for t in g.values()) for g in groups.values()
            ),
            "conflicting": subset([g for n, g in groups.items() if n in conflicting]),
            "other": subset([g for n, g in groups.items() if n not in conflicting]),
        }
    return {
        "contracts_sha256": checksum(contracts),
        "profiles": profiles,
        "inference_failed_indices": failed_streams,
    }


def matched_load(full, single):
    """Use E1 order in both samples. Never compare unmatched tasks or tool delays."""
    baseline = dict(scored(full))
    probe = dict(scored(single))
    if len(probe) != 160 or not probe.keys() < baseline.keys():
        raise ValueError("incomplete single-client cohort")
    peak = validate_load([r for r, _ in probe.values()], clients=1)
    if peak != 1:
        raise ValueError("incorrect client count")
    for key, (r, _) in probe.items():
        other = baseline[key][0]
        if (
            r["names"] != other["names"]
            or r["turns"][0]["input"] != other["turns"][0]["input"]
        ):
            raise ValueError("changed initial input or assignment")
    result = {}
    for label, data in (("shared", baseline), ("single", probe)):
        result[label] = {}
        for p in PROFILES:
            groups = defaultdict(dict)
            spans = []
            for key in probe:
                name, profile, arm = key
                if profile != p:
                    continue
                row, score = data[key]
                groups[name][arm] = score
                if arm == "D":
                    spans.extend(active_reads(row))
            result[label][p] = {
                **subset(list(groups.values())),
                "D_partial": sum(int(g["D"]["pending_turns"]) for g in groups.values()),
                "reads": read_summary(spans),
            }
    return result


def check_single(root):
    single = root / "single"
    full = root / "e2"
    backend = read(single / "backend.json")
    plan = read(single / "manifest.json")
    reference = read(full / "manifest.json")
    if (
        plan["stage"] != "e1"
        or any(plan[k] != reference[k] for k in ("sources", "tool_rng"))
        or backend["clients"] != 1
        or backend["partial_grace_ms"] != 200
        or backend["single_runner_sha256"] != checksum(ROOT / "single.py")
        or backend["single_plan_sha256"] != checksum(ROOT / "single-plan.md")
    ):
        raise ValueError("different single-client protocol")
    stats = service(single / "service.jsonl.gz", read(single / "summary.json"))
    previous = read(root / "analysis.json")["service"]
    if previous["server"] != stats["server"] or previous["end"] >= stats["start"]:
        raise ValueError("service changed or sampling windows overlap")
    return {
        "service": stats,
        "matched": matched_load(full, single),
        "behavior": behavior(single, 200),
    }


def analyze(folder):
    plan = read(folder / "manifest.json")
    summary = read(folder / "summary.json")
    if plan["stage"] != "e2" or len(plan["jobs"]) != 1440:
        raise ValueError("expected the full E2 stage")
    if f"M6-full-plan={checksum(ROOT / 'plan.md')}" not in plan["server_tag"]:
        raise ValueError("different full-stage plan")
    earlier = read(Path("reports/protocol-e1/ordered/rep2/manifest.json"))
    if earlier["sources"] != plan["sources"] or earlier["tool_rng"] != plan["tool_rng"]:
        raise ValueError("E1 code or calculation policy changed")
    omitted = set(read(DEFAULT / "e1.json")["cases"])
    if len(omitted) != 20:
        raise ValueError("changed E1 cohort")
    traces = behavior(folder, 200)
    profiles = table_details(folder, omitted)
    for p in PROFILES:
        if profiles[p]["reads"]["cross_round"] != traces["D"][p]["overlapping_turns"]:
            raise ValueError("inconsistent cross-round read counts")
    primary = summary["primary"]
    if primary["pairs"] != 180:
        raise ValueError("unexpected primary denominator")
    return {
        "profiles": profiles,
        "positive": primary["ci95_s"][0] > 0 and primary["wins"] >= primary["losses"],
        "service": service(folder / "service.jsonl.gz", summary),
        "behavior": traces,
        "diagnosis": diagnose(folder),
        "both": timing(folder, summary),
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--root", type=Path, default=ROOT, help="parent of e2 and single"
    )
    parser.add_argument("--create", action="store_true")
    branch = parser.add_mutually_exclusive_group()
    branch.add_argument("--single", action="store_true")
    branch.add_argument("--failures", action="store_true")
    args = parser.parse_args()
    if args.single:
        result = check_single(args.root)
        seal(args.root / "single" / "comparison.json", result, create=args.create)
        print("Matched load checked", json.dumps(result["matched"], indent=2))
    elif args.failures:
        result = failure_patterns(args.root / "e2")
        seal(args.root / "failures.json", result, create=args.create)
        print("Checked failure patterns against the earlier catalog audit")
    else:
        result = analyze(args.root / "e2")
        seal(args.root / "analysis.json", result, create=args.create)
        print("E2 evidence checked", json.dumps(result["profiles"]["skew"], indent=2))
