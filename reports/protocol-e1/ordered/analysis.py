"""Summarize the independently graded recordings without contacting any service."""

import argparse
import gzip
import json
from collections import Counter, defaultdict
from hashlib import sha256
from pathlib import Path
from statistics import fmean, median

from eryx_diagnosis import diagnose
from eryx_evidence import counters, server_info
from eryx_mini import behavior, service, timing
from stream_audit import sealed_calls
from stream_trial import checksum, seal

ROOT = Path(__file__).parent


def read(path):
    return json.loads(path.read_bytes())


def recording_manifest():
    """First pair was collected before a one-line fix to grade's parameter order."""
    folder = ROOT / "hint1"
    manifest = read(folder / "manifest.json")
    key = "eval/protocol_handoff.py"
    current = Path(key).read_bytes()
    fixed = b"async def grade(path, cases, jobs, tasks):"
    old = b"async def grade(path, jobs, cases, tasks):"
    if current.count(fixed) != 1:
        raise ValueError("unexpected handoff grader")
    manifest["sources"][key] = sha256(current.replace(fixed, old)).hexdigest()
    seal(folder / "recording.json", manifest)


def rollup(table, conflicts):
    keys = (
        "upstream",
        "strict",
        "subtasks",
        "requests",
        "denied",
        "reads",
        "missing_usage",
    )
    totals = {k: sum(v[k] for v in table.values()) for k in keys}
    affected = sum(table[name]["strict"] for name in conflicts)
    return {
        **totals,
        "strict_conflicts": affected,
        "strict_other": totals["strict"] - affected,
        "mean_cost_s": fmean(v["cost_s"] for v in table.values()),
        "terminal": Counter(v["reason"] for v in table.values()),
        "miss": Counter(v["miss"] for v in table.values() if v["miss"]),
        "observed_tokens": sum(
            v.get("tokens", v.get("total_tokens", 0)) for v in table.values()
        ),
    }


def user_instruction(folder, conflicts):
    data = read(folder / "scores.json")["scores"]
    base, hint = data["base"], data["hint"]
    if base.keys() != hint.keys():
        raise ValueError("unmatched hint scores")
    changes = defaultdict(list)
    both = []
    for name, row in base.items():
        change = hint[name]["strict"] - row["strict"]
        if change:
            changes["wins" if change > 0 else "losses"].append(name)
        elif row["strict"]:
            both.append(row["cost_s"] - hint[name]["cost_s"])
    with gzip.open(folder / "sessions.jsonl.gz") as f:
        usage = [t["usage"] for row in map(json.loads, f) for t in row["turns"]]
    client = {
        "requests": len(usage),
        "incomplete": sum(not u for u in usage),
        **{k: sum(u.get(k + "_tokens", 0) for u in usage) for k in ("input", "output")},
    }
    with gzip.open(folder / "service.jsonl.gz") as f:
        info = server_info(json.loads(next(f)))
        stats = counters(list(map(json.loads, f)), client)
    return {
        **{k: rollup(v, conflicts) for k, v in data.items()},
        "changes": dict(changes),
        "both": len(both),
        "both_mean_saved_s": fmean(both) if both else None,
        "server": info,
        "service": stats,
    }


def first_turn(folder):
    with gzip.open(folder / "trials.jsonl.gz") as f:
        rows = list(map(json.loads, f))
    result = {}
    for profile, recorded in read(folder / "overlap.json").items():
        errors, same_count, same_order = [], 0, 0
        last_newline = 0
        by_position = defaultdict(list)
        for turn in recorded["trials"]:
            row = rows[turn["index"]]
            last_newline += row["turns"][0]["output"].endswith("\n")
            if profile == "skew":
                delays = row["names"]["delay_ms"]
                calls = row["calls"][: len(turn["B"]["receipts"])]
                slow = [delays[c["task"]] == max(delays.values()) for c in calls]
                group = "last" if slow[-1] else "earlier" if any(slow) else "absent"
                by_position[group].append(turn["B"]["next_ms"] - turn["C"]["next_ms"])
            policy = row["names"]["policy"]
            wire = row["wire"]
            if policy == "A" or len(wire) < 2:
                continue
            actual = (wire[1]["start"] - wire[0]["start"]) / 1e6
            errors.append(abs(actual - turn[policy]["next_ms"]))
            receipts = [
                e["source"]
                for e in row["trace"]["events"]
                if e["at_ns"] <= wire[1]["start"]
                and e["kind"] == "tool.completed"
                and e["source"].startswith("m1.")
            ]
            same_count += len(receipts) == len(turn[policy]["receipts"])
            same_order += receipts == turn[policy]["receipts"]
        result[profile] = {
            "last_newline": last_newline,
            "slow_call": {
                k: {"n": len(v), "mean_lead_ms": fmean(v), "median_lead_ms": median(v)}
                for k, v in by_position.items()
            },
            "calibration": {
                "n": len(errors),
                "median_abs_ms": median(errors),
                "max_abs_ms": max(errors),
                "same_count": same_count,
                "same_order": same_order,
            },
        }
    return result


def partial_read_timing(folder):
    """Compare time left on running reads with time to the first new read."""
    remaining, dispatch, gap = [], [], []
    with gzip.open(folder / "trials.jsonl.gz") as stream:
        for row in map(json.loads, stream):
            if row["names"]["policy"] != "D" or row["names"]["profile"] != "skew":
                continue
            events = row["trace"]["events"]
            origins = (
                e["source"].partition(".")[0]
                for e in events
                if e["kind"] == "tool.started"
            )
            reads = list(zip(origins, row["calls"], strict=True))
            for event in events:
                if event["kind"] != "inference.started":
                    continue
                t = event["at_ns"]
                old = [c["stop"] for _, c in reads if c["start"] <= t < c["stop"]]
                if not old:
                    continue
                remaining.append((max(old) - t) / 1e6)
                new = [c["start"] for origin, c in reads if origin == event["source"]]
                if new:
                    dispatch.append((min(new) - t) / 1e6)
                    gap.append((min(new) - max(old)) / 1e6)
    return {
        "turns": len(remaining),
        "new_read": len(dispatch),
        "median_remaining_ms": median(remaining),
        "median_dispatch_ms": median(dispatch),
        "median_gap_ms": median(gap),
        "min_gap_ms": min(gap),
    }


def experiment(folder):
    summary = read(folder / "summary.json")
    diagnosis = diagnose(folder)
    measured = partial_read_timing(folder)
    partial = diagnosis["skew"]["D_partial"]
    if (
        measured["turns"] != partial["turns"]
        or measured["new_read"] != partial["turns"] - partial["no_new_read"]
    ):
        raise ValueError("partial read clocks disagree with the event trace")
    return {
        "service": service(folder / "service.jsonl.gz", summary),
        "overlap": behavior(folder, 200),
        "diagnosis": diagnosis,
        "partial_read_timing": measured,
        "timing": timing(folder, summary),
        "first_turn": first_turn(folder),
    }


def protocol_summary(conflicts):
    folder = ROOT / "protocol"
    scores = read(folder / "scores.json")["scores"]
    result = {k: rollup(v, conflicts) for k, v in scores.items()}

    def finished(name):
        return {
            line.split('finished_reason="')[1].split('"')[0]: int(line.split()[-1])
            for line in (folder / name).read_text().splitlines()
            if line.startswith("vllm:request_success_total{")
        }

    start, end = finished("start.txt"), finished("end.txt")
    counts = {k: end[k] - start[k] for k in end}
    if sum(counts.values()) != sum(v["requests"] for v in result.values()):
        raise ValueError("protocol request totals disagree")
    probe = read(ROOT / "last-turn.json")
    with gzip.open(folder / "sessions.jsonl.gz") as f:
        expected = {
            (r["case"], r["arm"], r["turns"][-1]["input"], i)
            for r in map(json.loads, f)
            if r["trace"]["events"][-1]["detail"] == "INFERENCE_FAILED"
            for i in range(2)
        }
    if probe["sessions_sha256"] != checksum(folder / "sessions.jsonl.gz"):
        raise ValueError("changed last-turn source")
    for r in probe["rows"]:
        expected.remove((r["case"], r["arm"], r["input"], r["repeat"]))
    if expected:
        raise ValueError("missing last-turn results")
    return {
        "scores": result,
        "service": counts,
        "probe_errors": Counter(r["error"] for r in probe["rows"] if "error" in r),
    }


def denied_arguments(row, events):
    """Read only rejected proposals. The two recording formats store them differently."""
    denied = [e["source"] for e in events if e["kind"] == "tool.denied"]
    if not denied:
        return
    if "denied" in row:
        for key in denied:
            yield row["denied"][key]["arguments"]
        return
    starts = (e["source"] for e in events if e["kind"] == "inference.started")
    calls = {
        key: call.arguments
        for source, turn, wire in zip(starts, row["turns"], row["wire"], strict=True)
        for key, (call, _) in sealed_calls(source, turn, wire, row["names"]["arm"])
    }
    for key in denied:
        yield calls[key]


def totals(protocol, pairs, scheduling):
    """Cross-check the report totals against all seven sets of client and server logs."""
    server = {"protocol": sum(protocol["service"].values())}
    server.update(
        {
            name: group["service"]["requests"]
            for name, group in (pairs | scheduling).items()
        }
    )
    counts, reasons = Counter(), Counter()
    for name, requests in server.items():
        archive = "trials.jsonl.gz" if name in scheduling else "sessions.jsonl.gz"
        with gzip.open(ROOT / name / archive) as stream:
            n = 0
            for row in map(json.loads, stream):
                events = row["trace"]["events"]
                counts.update(e["kind"] for e in events)
                counts["sessions"] += 1
                counts["missing_usage"] += sum(not t["usage"] for t in row["turns"])
                n += len(row["turns"])
                for args in denied_arguments(row, events):
                    if "params" not in args:
                        reasons["missing_params"] += 1
                    elif "task_id" not in args:
                        nested = "task_id" in args["params"]
                        reasons["nested_task_id" if nested else "missing_task_id"] += 1
                    else:
                        reasons["other"] += 1
            if n != requests:
                raise ValueError(f"{name} request totals disagree")
    if (
        counts["inference.started"] != sum(server.values())
        or counts["tool.denied"] != reasons.total()
        or counts["tool.started"] != counts["tool.completed"]
        or counts["tool.proposed"] != counts["tool.completed"] + reasons.total()
    ):
        raise ValueError("unexpected E1 event totals")
    return {
        "sessions": counts["sessions"],
        "verified": counts["run.completed"],
        "requests": counts["inference.started"],
        "service_requests": sum(server.values()),
        "missing_usage": counts["missing_usage"],
        "proposed": counts["tool.proposed"],
        "completed": counts["tool.completed"],
        "denied": counts["tool.denied"],
        "denials": reasons,
    }


def analyze():
    recording_manifest()
    conflicts = {r["case"] for r in read(ROOT / "contracts.json")["e1"]["issues"]}
    protocol = protocol_summary(conflicts)
    pairs = {
        name: user_instruction(ROOT / name, conflicts)
        for name in ("hint1", "hint2", "transfer-Message", "transfer-Finish")
    }
    scheduling = {k: experiment(ROOT / k) for k in ("rep1", "rep2")}
    return {
        "protocol": protocol,
        "pairs": pairs,
        "scheduling": scheduling,
        "totals": totals(protocol, pairs, scheduling),
        "evidence": {
            str(p.relative_to(ROOT)): checksum(p)
            for p in sorted(ROOT.rglob("*"))
            if p.is_file()
            and p.suffix in (".gz", ".json", ".csv", ".txt")
            and p.name != "analysis.json"
        },
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--create", action="store_true")
    args = parser.parse_args()
    result = analyze()
    seal(ROOT / "analysis.json", result, create=args.create)
    for name, data in result["pairs"].items():
        print(
            name, data["base"]["strict"], "->", data["hint"]["strict"], data["changes"]
        )
    print("Verified E1 metrics and service counters", result["totals"])
