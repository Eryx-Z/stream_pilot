"""Audit each real SDK request, argument, receipt and actual cross-turn overlap."""

import argparse
import json
import sys
from collections import Counter, defaultdict
from pathlib import Path
from random import Random
from statistics import median, quantiles

from streampilot import Agent

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
from collect_wake import FILES, application, sha
from plan import CASES, MODES, SYMBOLS, plan, schedule
from trace_prompts import receipts, reconstruct
from wake_stats import decisions, ms, paired, pure_wait, records, write

DEPENDS = {
    "class_line": ("locate_export", "ref"),
    "class_end": ("class_line", "ticket"),
    "package_count": ("package_check", "ticket"),
}
TOOLS = {
    "locate_export": "A",
    "package_check": "B",
    "class_line": "C",
    "class_end": "D",
    "package_count": "D",
}


def audit(run, job):
    symbol, case, mode = job
    assert (run["symbol"], run["mode"]) == (symbol, mode)
    assert all(run[k] == v for k, v in {**case._asdict(), **schedule(mode)}.items())
    tools, goal, verify = application(None, symbol, case)
    assert run["goal"] == goal
    adapter = Agent(None, tools, verify=verify).adapter()
    calls, recs = receipts(run)
    events = run["trace"]["events"]
    eos = {
        e["source"]: e["at_ns"] for e in events if e["kind"] == "inference.completed"
    }
    start = {e["source"]: e["at_ns"] for e in events if e["kind"] == "tool.started"}
    infer = {
        e["source"]: e["at_ns"] for e in events if e["kind"] == "inference.started"
    }
    end = {e["source"]: e["at_ns"] for e in events if e["kind"] == "tool.completed"}
    assert all(recs[c].error is None for c in end)
    assert all(recs[c].value != "FAIL" for c in end if calls[c].name == "package_check")
    gates = {d["turn"]: d for d in decisions(run, mode == "adaptive")}
    info = {
        "scenario": case.scenario,
        "group": case.group,
        "symbol": symbol,
        "mode": mode,
    }
    totals = Counter()
    seen, early, ready, rows, edges = set(), set(), set(), [], []
    check_ms = None
    depth = case.branch == "C"
    goals = {
        "A": ["class_line"],
        "B": ["class_line", "package_count"],
        "C": ["class_line", "class_end"],
        "none": [],
    }[case.branch]
    for turn, req, _ in reconstruct(run, goal, adapter, verify):
        mid = turn.inference_id
        usage = req["counts"]
        partial = bool(turn.pending)
        wait = partial and mid in eos and pure_wait(req["output"])
        assert partial == (mid in gates and gates[mid]["partial"])
        assert mode != "batch" or not partial
        assert usage.get("total_tokens", 0) == usage.get("input_tokens", 0) + usage.get(
            "output_tokens", 0
        )
        totals["missing_usage"] += not usage
        totals["requests"] += 1
        totals["partial"] += partial
        totals["waits"] += wait
        tokens = usage.get("total_tokens", 0)
        totals["wait_tokens"] += tokens * wait
        totals["partial_tokens"] += tokens * partial
        for key in ("input_tokens", "output_tokens", "total_tokens"):
            totals[key] += usage.get(key, 0)
        facts = {r.call.name: r for r in turn.receipts if not r.error}
        pending = {p.call_id: p.call.name for p in turn.pending}
        outstanding = set(facts) | set(pending.values())
        available = {
            name
            for name in goals
            if name not in outstanding and DEPENDS[name][0] in facts
        }
        if partial:
            ready.update(available)
        old = [c for c in pending if c in end]
        tail_ms = None
        if wait and old and len(old) == len(pending):
            last = max(end[c] for c in old)
            tail_ms = ms(max(0, eos[mid] - last))
            totals["wait_tail_ms"] += tail_ms
            totals["hidden_waits"] += eos[mid] <= last
        issued = set()
        for child, child_start in start.items():
            if not child.startswith(mid + ".") or child not in end:
                continue
            call = calls[child]
            assert tools[call.name].authorize(turn, call) is True
            if call.name in seen:
                totals["repeated"] += 1
                continue
            seen.add(call.name)
            if call.name == "package_check":
                check_ms = ms(end[child] - child_start)
            if call.name not in goals:
                continue
            parent, key = DEPENDS[call.name]
            parent_id = facts[parent].call_id
            assert end[parent_id] <= child_start
            assert call.arguments == {key: facts[parent].value[key]}
            assert parent_id.split(".")[0] != mid
            issued.add(call.name)
            # Success requires a new call with the right capability and a
            # running, independent tool present in the initiating snapshot.
            overlaps = [
                p
                for p in old
                if start[p] <= child_start < end[p] and pending[p] != call.name
            ]
            overlap = max(
                (ms(min(end[p], end[child]) - child_start) for p in overlaps),
                default=0,
            )
            if overlaps:
                early.add(call.name)
                totals["overlap_ms"] += overlap
            if any(pending[p] == "package_check" for p in overlaps):
                totals[TOOLS[call.name] + "_during_B"] += 1
            edges.append(
                {
                    **info,
                    "call": child,
                    "name": call.name,
                    "parent": parent,
                    "after_parent_ms": ms(child_start - end[parent_id]),
                    "partial": partial,
                    "early": bool(overlaps),
                    "overlap_with": " ".join(pending[p] for p in overlaps),
                    "overlap_ms": overlap,
                    "versus_B_ms": max(
                        (
                            ms(end[p] - child_start)
                            for p in old
                            if pending[p] == "package_check"
                        ),
                        default=None,
                    ),
                }
            )
        totals["ready_turns"] += partial and bool(available)
        totals["ready_advanced"] += partial and bool(available & issued)
        totals["ready_waits"] += wait and bool(available)
        totals["no_child"] += partial and not issued
        if issued and old and mid in eos:
            # At most once per turn, even if it issued several new reads.
            totals["reasoning_during_B_ms"] += max(
                (
                    ms(max(0, min(eos[mid], end[c]) - max(infer[mid], start[c])))
                    for c in old
                    if pending[c] == "package_check"
                ),
                default=0,
            )
        gate = gates.get(mid, {})
        rows.append(
            {
                **info,
                "turn": mid,
                "partial": partial,
                "wait": wait,
                "wait_tail_ms": tail_ms,
                "pending": " ".join(pending.values()),
                "eligible": " ".join(sorted(available)),
                "called": " ".join(sorted(issued)),
                "threshold_ms": gate.get("threshold_ms"),
                "age_ms": gate.get("age_ms"),
                "wait_ms": gate.get("wait_ms"),
                "remaining_ms": gate.get("remaining_ms"),
                "projected_delay_ms": gate.get("projected_delay_ms"),
                "ttft_ms": req.get("ttft_ms"),
                "request_ms": req["duration_ms"],
                "tokens": usage.get("total_tokens"),
                "prompt_sha256": req["prompt_sha256"],
            }
        )
    ok = run["reason"] == "VERIFIED"
    if ok:
        assert verify(turn, run["text"]) is True and not turn.pending
        assert seen.issuperset(goals)
    assert early <= set(goals)
    assert not totals["D_during_B"] or depth
    fork_pair = [e["call"] for e in edges] if case.branch == "B" else []
    same_turn = False
    sibling_overlap = 0
    if len(fork_pair) == 2:
        x, y = fork_pair
        same_turn = x.split(".")[0] == y.split(".")[0]
        sibling_overlap = ms(max(0, min(end[x], end[y]) - max(start[x], start[y])))
    stats = {
        **info,
        "reason": run["reason"],
        "verified": ok,
        "wall_ms": run["wall_ms"],
        "first_ttft_ms": run["requests"][0].get("ttft_ms"),
        "check_ms": check_ms,
        "failed_reads": sum(bool(r.error) for r in recs.values()),
        "gated": sum(d["waited"] for d in gates.values()),
        "drained": sum(not d["partial"] for d in gates.values()),
        "gate_ms": round(sum(d["wait_ms"] for d in gates.values()), 3),
        "early": len(early),
        "early_session": bool(early),
        "possible": len(goals),
        "visible": len(ready),
        "both_during_B": bool(totals["C_during_B"] and totals["D_during_B"]),
        "same_turn_fork": same_turn,
        "fork_overlap_ms": sibling_overlap,
        "reasoning_during_B_ms": round(totals["reasoning_during_B_ms"], 3),
    }
    for k in (
        "requests",
        "partial",
        "waits",
        "hidden_waits",
        "ready_waits",
        "no_child",
        "ready_turns",
        "ready_advanced",
        "repeated",
        "C_during_B",
        "D_during_B",
        "missing_usage",
        "input_tokens",
        "output_tokens",
        "total_tokens",
        "wait_tokens",
        "partial_tokens",
        "overlap_ms",
        "wait_tail_ms",
    ):
        stats[k] = round(totals[k], 3)
    return stats, rows, edges


def summarize(label, mode, pairs):
    rows = [p[mode] for p in pairs.values()]
    first = [r["first_ttft_ms"] for r in rows if r["first_ttft_ms"] is not None]
    stats = {
        "subset": label,
        "mode": mode,
        "n": len(rows),
        "mean_ms": round(sum(r["wall_ms"] for r in rows) / len(rows), 3),
        "median_ms": round(median(r["wall_ms"] for r in rows), 3),
        "median_first_ttft_ms": round(median(first), 3) if first else None,
    }
    for k in rows[0]:
        if k not in (
            "scenario",
            "group",
            "symbol",
            "mode",
            "reason",
            "check_ms",
            "first_ttft_ms",
        ):
            stats[k] = round(sum(r[k] for r in rows), 3)
    stats["saved_ms"] = round(
        sum(p["batch"]["wall_ms"] - p[mode]["wall_ms"] for p in pairs.values()), 3
    )
    stats["median_saved_ms"] = round(
        median(p["batch"]["wall_ms"] - p[mode]["wall_ms"] for p in pairs.values()), 3
    )
    return stats


def retention_interval(pairs, draws=10000):
    """Keep all arms and all scenarios for one symbol in the same draw."""
    clusters = defaultdict(lambda: [0.0, 0.0])
    for (_, symbol), pair in pairs.items():
        for i, mode in enumerate(MODES[1:]):
            clusters[symbol][i] += pair["batch"]["wall_ms"] - pair[mode]["wall_ms"]
    rng = Random(20261230)
    samples = list(clusters.values())
    ratios = []
    for _ in range(draws):
        x, y = zip(*rng.choices(samples, k=len(samples)), strict=True)
        if sum(x) <= 0:
            # A ratio of savings is unstable when the denominator crosses zero.
            return None, None
        ratios.append(100 * sum(y) / sum(x))
    q = quantiles(ratios, n=40, method="inclusive")
    return round(q[0], 3), round(q[-1], 3)


def compare(label, pairs, flags, interval):
    keys = [(k, name) for k in pairs for name in DEPENDS]
    b, c = [{key for key in keys if (*key, m) in flags} for m in MODES[1:]]
    a, b_ms, c_ms = [sum(p[m]["wall_ms"] for p in pairs.values()) for m in MODES]
    low, high = retention_interval(pairs) if interval and a > b_ms else (None, None)
    same_reply = sum(
        pairs[k]["adaptive"]["same_turn_fork"]
        and pairs[k]["adaptive"]["fork_overlap_ms"] > 0
        for k, _ in b - c
    )
    return {
        "subset": label,
        "n": len(pairs),
        "early_immediate": len(b),
        "early_adaptive": len(c),
        "retained": len(b & c),
        "lost": len(b - c),
        "lost_but_parallel_in_reply": same_reply,
        "new": len(c - b),
        "immediate_gain_ms": round(a - b_ms, 3),
        "adaptive_gain_ms": round(a - c_ms, 3),
        "time_retained_pct": round(100 * (a - c_ms) / (a - b_ms), 3)
        if a > b_ms
        else None,
        "time_low_pct": low,
        "time_high_pct": high,
    }


def analyze(root, out, preview):
    runs = records(root / "sessions.jsonl")
    jobs = list(plan())
    env = json.loads((root / "environment.json").read_text())
    assert env["sources_sha256"] == {str(f): sha(f.read_binary()) for f in FILES}
    assert all(
        sha((HERE.parent / path).read_bytes()) == digest
        for path, digest in env["scripts_sha256"].items()
    )
    if not preview:
        assert len(runs) == len(jobs) == env["sessions"]
    else:
        runs = runs[: len(runs) // 3 * 3]
    out.mkdir(exist_ok=True, parents=True)
    stats, turns, edges, flags = [], [], [], set()
    pairs = {}
    first = {}
    outputs = {}
    for run, job in zip(runs, jobs[: len(runs)], strict=True):
        s, t, e = audit(run, job)
        stats.append(s)
        turns.extend(t)
        edges.extend(e)
        key = s["scenario"], s["symbol"]
        pairs.setdefault(key, {})[s["mode"]] = s
        outputs.setdefault(key, set()).add(run["requests"][0]["output"])
        assert first.setdefault(key, t[0]["prompt_sha256"]) == t[0]["prompt_sha256"]
        flags.update((key, x["name"], s["mode"]) for x in e if x["early"])
    common = {k: p for k, p in pairs.items() if all(r["verified"] for r in p.values())}
    groups = list(dict.fromkeys(c.group for c in CASES))
    # Sensitivity only. Do not select the headline sample on model behavior.
    clean = {
        k: p
        for k, p in common.items()
        if len(outputs[k]) == 1
        and all(not (r["repeated"] or r["failed_reads"]) for r in p.values())
    }
    subsets = {"all": pairs, "common": common, "clean": clean}
    # Each half contains all six permutations of the arms in every case.
    # Compare them separately because service speed varies over time.
    mid = len(SYMBOLS) // 2
    for label, half in (("first_half", SYMBOLS[:mid]), ("second_half", SYMBOLS[mid:])):
        subsets[label] = {k: v for k, v in common.items() if k[1] in half}
    for group in ["wide+pytest", *groups]:
        label = "boundary" if group == "edge" else group
        planned = {
            k: p for k, p in pairs.items() if p["batch"]["group"] in group.split("+")
        }
        subsets[label] = {k: p for k, p in planned.items() if k in common}
        if len(planned) != len(subsets[label]):
            subsets["all_" + label] = planned
    aggregate = set(subsets)
    for case in CASES:
        assert case.scenario not in subsets
        subsets[case.scenario] = {
            k: p for k, p in common.items() if k[0] == case.scenario
        }
    summary, effects, retention = [], [], []
    comparisons = []
    for (scenario, symbol), p in pairs.items():
        key = scenario, symbol
        _, b, c = (p[m] for m in MODES)
        early = [{n for n in DEPENDS if (key, n, m) in flags} for m in MODES[1:]]
        comparisons.append(
            {
                "scenario": scenario,
                "symbol": symbol,
                "group": b["group"],
                "common": key in common,
                "same_first_output": len(outputs[key]) == 1,
                "clean": key in clean,
                "retained": " ".join(sorted(early[0] & early[1])),
                "lost": " ".join(sorted(early[0] - early[1])),
                "new": " ".join(sorted(early[1] - early[0])),
                "parallel_in_reply": c["same_turn_fork"] and c["fork_overlap_ms"] > 0,
                "immediate_gain_ms": round(p["batch"]["wall_ms"] - b["wall_ms"], 3),
                "adaptive_gain_ms": round(p["batch"]["wall_ms"] - c["wall_ms"], 3),
                "waits_saved": b["waits"] - c["waits"],
                "tokens_saved": b["total_tokens"] - c["total_tokens"]
                if not (b["missing_usage"] or c["missing_usage"])
                else None,
            }
        )
    for label, subset in subsets.items():
        if not subset:
            continue
        summary.extend(summarize(label, m, subset) for m in MODES)
        interval = not preview and label in aggregate
        retention.append(compare(label, subset, flags, interval))
        if interval:
            for a, b in (
                ("batch", "immediate"),
                ("batch", "adaptive"),
                ("immediate", "adaptive"),
            ):
                for key in ("wall_ms", "total_tokens", "requests"):
                    if key == "total_tokens" and any(
                        p[m]["missing_usage"] for p in subset.values() for m in (a, b)
                    ):
                        continue
                    clustered = [(k[1], p) for k, p in subset.items()]
                    effects.append({"subset": label, **paired(clustered, a, b, key)})
    for name, rows in [
        ("results", stats),
        ("turns", turns),
        ("edges", edges),
        ("pairs", comparisons),
        ("summary", summary),
        ("retention", retention),
        ("effects", effects),
    ]:
        if rows:
            write(out, name, rows)
    for row in summary[:3]:
        print(
            *(
                row[k]
                for k in (
                    "mode",
                    "n",
                    "verified",
                    "requests",
                    "partial",
                    "waits",
                    "early",
                    "D_during_B",
                    "mean_ms",
                    "missing_usage",
                    "total_tokens",
                )
            )
        )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run", type=Path)
    parser.add_argument("out", type=Path)
    parser.add_argument("--preview", action="store_true")
    args = parser.parse_args()
    analyze(args.run, args.out, args.preview)
