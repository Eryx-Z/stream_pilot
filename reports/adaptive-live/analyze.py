"""Audit recorded model proposals, SDK traces and paired timing. No model calls."""

import csv
import json
import sys
from collections import Counter, defaultdict
from itertools import pairwise
from math import ceil
from pathlib import Path
from statistics import mean, median

from streampilot.agent import replay_trace

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT))
from design import CASES, MODES, SYMBOLS, plan


def responses(run, events):
    starts = [e for e in events if e.kind == "inference.started"]
    frames = {}
    counts = Counter()
    for e, req in zip(starts, run["requests"], strict=True):
        usage = req["counts"]
        if usage:
            assert (
                usage["input_tokens"] + usage["output_tokens"] == usage["total_tokens"]
            )
            counts.update(usage)
        else:
            assert run["reason"] != "VERIFIED"
            counts["missing_usage"] += 1
        try:
            frames[e.source] = [
                json.loads(s) for s in req["output"].splitlines() if s.strip()
            ]
        except json.JSONDecodeError:
            assert e == starts[-1] and run["reason"] == "INFERENCE_FAILED"
            frames[e.source] = []
            counts["malformed"] += 1
    return starts, frames, counts


def verify_answer(run, events, frames, t, pending):
    receipts = {}
    assert len(run["receipts"]) == sum(e.kind == "tool.proposed" for e in events)
    for r in run["receipts"]:
        m = r["id"].split(".")[0]
        assert {
            "type": "TOOL_CALL",
            "name": r["name"],
            "arguments": r["arguments"],
        } in frames[m]
        if r["error"] == "DENIED":
            assert ("tool.denied", r["id"]) in t and r["value"] is None
            assert ("tool.started", r["id"]) not in t
            continue
        assert ("tool.completed", r["id"]) in t and not r["error"]
        first = receipts.setdefault(r["name"], r)
        assert first["arguments"] == r["arguments"] and first["value"] == r["value"]
    a, b = receipts["locate_export"], receipts["package_check"]
    assert a["arguments"] == {"symbol": run["symbol"]} and b["arguments"] == {}
    assert a["id"].startswith("m1.")
    answer = a["value"]["path"]
    branch = run["branch"]
    if branch != "none":
        c = receipts["class_line"]
        check_handoff(a, c, "ref", t)
        answer += ":" + str(c["value"]["line"] if branch == "C" else c["value"])
    assert (b["value"]["status"] if branch == "B" else b["value"]) == "OK"
    answer += " OK"
    if branch in ("B", "C"):
        d = receipts["package_count" if branch == "B" else "class_end"]
        check_handoff(b if branch == "B" else c, d, "ticket", t)
        answer += " " + str(d["value"])
    assert len(receipts) == {"none": 2, "A": 3, "B": 4, "C": 4}[branch]
    last = next(reversed(frames))
    assert last not in pending and run["text"].strip() == answer
    assert t["inference.started", last] >= max(
        t["tool.denied" if r["error"] else "tool.completed", r["id"]]
        for r in run["receipts"]
    )
    assert frames[last][-1] == {"type": "FINISH"}
    assert "".join(f.get("text", "") for f in frames[last]).strip() == answer


def check_handoff(parent, child, key, t):
    m = child["id"].split(".")[0]
    assert t["tool.completed", parent["id"]] < t["inference.started", m]
    assert child["arguments"] == {key: parent["value"][key]}


def window_stats(events, mode, pending, t):
    duration = expired = 0
    start = None
    windows = set()
    for e in events:
        if e.kind == "inference.started":
            previous = e.source
        if e.kind == "idle.start" and "coalesce" in e.detail.split(","):
            assert mode in ("fixed", "adaptive")
            windows.add(previous)
            start = e.at_ns
            if mode == "adaptive":
                assert previous in pending and len(windows) == 1
                end = t["inference.completed", previous]
                assert all(t["tool.completed", i] < end for i in pending[previous])
                live = [
                    i
                    for (kind, i), at in t.items()
                    if kind == "tool.started"
                    and at < end < t.get(("tool.completed", i), float("inf"))
                ]
                assert len(live) == 1 and live[0].startswith(previous + ".")
        if e.kind == "idle.end" and start is not None:
            duration += (e.at_ns - start) / 1e6
            expired += e.detail == "coalesce"
            start = None
    assert start is None
    return len(windows), expired, duration


def chain_turn(run, frames, pending, t):
    """First chance to use C's ticket with the original B still pending."""
    if run["branch"] != "C":
        return None
    checks = {
        f"m1.t{i}"
        for i, frame in enumerate(frames["m1"], 1)
        if frame.get("name") == "package_check"
    }
    lines = [
        t["tool.completed", r["id"]]
        for r in run["receipts"]
        if r["name"] == "class_line" and not r["error"] and "ticket" in r["value"]
    ]
    for m, ids in pending.items():
        if (
            checks.intersection(ids)
            and lines
            and min(lines) < t["inference.started", m]
        ):
            return m
    return None


def measure(run):
    events = replay_trace(json.dumps(run["trace"]))
    t = {(e.kind, e.source): e.at_ns / 1e6 for e in events}
    starts, frames, counts = responses(run, events)
    mode = run["mode"]
    pending = {
        e.source: e.detail.split(",") for e in events if e.kind == "reads.pending"
    }
    waits = [m for m, f in frames.items() if f == [{"type": "WAIT"}]]
    assert all(m in pending for m in waits)
    assert mode != "batch" or not pending
    windows, expired, collect = window_stats(events, mode, pending, t)
    ok = run["reason"] == "VERIFIED"
    assert ok == (run["status"] == "COMPLETED")
    if ok:
        verify_answer(run, events, frames, t, pending)

    completed = [r for r in run["receipts"] if not r["error"]]
    turn = chain_turn(run, frames, pending, t)
    row = {
        "scenario": run["scenario"],
        "symbol": run["symbol"],
        "mode": mode,
        "reason": run["reason"],
        "ok": int(ok),
        "requests": len(starts),
        "partial": len(pending),
        "waits": len(waits),
        "chain_ready": int(turn is not None),
        "chain_wait": int(turn in waits),
        "chain_call": int(
            any(f.get("name") == "class_end" for f in frames.get(turn, []))
        ),
        "chain_failed": int(("inference.failed", turn) in t),
        "malformed": counts["malformed"],
        "missing_usage": counts["missing_usage"],
        "denied": sum(e.kind == "tool.denied" for e in events),
        "repeats": len(completed) - len({r["name"] for r in completed}),
        "input_tokens": counts["input_tokens"],
        "output_tokens": counts["output_tokens"],
        "tokens": counts["total_tokens"],
        "windows": windows,
        "expired": expired,
        "collect_ms": round(collect, 3),
        "wall_ms": run["wall_ms"],
    }
    # Keep every failure in reliability and cost. Their truncated wall times
    # never enter paired latency, even if an early failure looks very fast.
    if not ok:
        return row

    # A model can ask for the same read again. Use its first completion in
    # the dependency timings but charge every request and preserve all reads.
    ids = {r["name"]: r["id"] for r in reversed(completed)}
    a, b = ids["locate_export"], ids["package_check"]
    c, d = ids.get("class_line"), ids.get("class_end") or ids.get("package_count")
    ready = max(t["tool.completed", a], t["inference.completed", "m1"])

    def start_of(tool):
        return t["tool.started", tool]

    def finish(tool):
        return t["tool.completed", tool]

    def overlap(x, y):
        return max(0, min(finish(x), finish(y)) - max(start_of(x), start_of(y)))

    row["m2_ms"] = round(t["inference.started", "m2"] - ready, 3)
    row["to_final_ms"] = round(starts[-1].at_ns / 1e6 - ready, 3)
    row["wait_tail_ms"] = round(
        max(
            [0]
            + [
                t["inference.completed", m] - max(finish(r["id"]) for r in completed)
                for m in waits
            ]
        ),
        3,
    )
    if c:
        row["c_ms"] = round(start_of(c) - ready, 3)
        row["bc_overlap_ms"] = round(overlap(b, c), 3)
        row["c_before_b"] = int(start_of(c) < finish(b))
    if d:
        row["d_ms"] = round(start_of(d) - ready, 3)
        other = c if run["branch"] == "B" else b
        row["d_overlap_ms"] = round(overlap(d, other), 3)
        row["d_early"] = int(start_of(d) < finish(other))
        row["cd_same_turn"] = int(c.split(".")[0] == d.split(".")[0])
    return row


def summarize(scenario, mode, pairs):
    rows = [p[mode] for p in pairs]
    common = [p for p in pairs if all(r["ok"] for r in p.values())]
    sample = [p[mode] for p in common]
    stats = {"scenario": scenario, "mode": mode, "n": len(rows)}
    for key in (
        "ok",
        "requests",
        "partial",
        "waits",
        "chain_ready",
        "chain_wait",
        "chain_call",
        "chain_failed",
        "malformed",
        "missing_usage",
        "denied",
        "repeats",
        "input_tokens",
        "output_tokens",
        "tokens",
        "windows",
        "expired",
    ):
        stats[key] = sum(r[key] for r in rows)
    stats["paired_n"] = len(sample)
    for key in (
        "requests",
        "partial",
        "waits",
        "tokens",
        "windows",
        "expired",
        "c_before_b",
        "d_early",
        "cd_same_turn",
    ):
        stats["paired_" + key] = sum(r.get(key, 0) for r in sample)
    if not sample:
        return stats
    for key in (
        "wall_ms",
        "m2_ms",
        "to_final_ms",
        "c_ms",
        "d_ms",
        "bc_overlap_ms",
        "d_overlap_ms",
        "collect_ms",
        "wait_tail_ms",
    ):
        values = [r[key] for r in sample if key in r]
        if values:
            stats[key] = round(median(values), 3)
    times = sorted(r["wall_ms"] for r in sample)
    stats["mean_ms"] = round(mean(times), 3)
    stats["p95_ms"] = times[ceil(0.95 * len(times)) - 1]
    for base in ("batch", "immediate", "fixed"):
        diff = [p[base]["wall_ms"] - p[mode]["wall_ms"] for p in common]
        stats["wins_vs_" + base] = sum(x > 0 for x in diff)
        stats["saved_ms_vs_" + base] = round(median(diff), 3)
        stats["mean_saved_ms_vs_" + base] = round(mean(diff), 3)
        for key in ("m2_ms", "c_ms", "d_ms", "to_final_ms"):
            changes = [p[mode][key] - p[base][key] for p in common if key in p[mode]]
            if changes:
                stats[key + "_change_vs_" + base] = round(median(changes), 3)
    return stats


def save(name, rows):
    keys = dict.fromkeys(k for row in rows for k in row)
    with (ROOT / name).open("w", newline="") as out:
        writer = csv.DictWriter(out, fieldnames=keys, lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


def main():
    runs = list(map(json.loads, (ROOT / "sessions.jsonl").read_text().splitlines()))
    assert {r["model"] for r in runs} == {
        json.loads((ROOT / "models.json").read_text())["data"][0]["id"]
    }
    matched = defaultdict(dict)
    prompts = defaultdict(set)
    answers = defaultdict(set)
    rows = []
    for run, (symbol, case, mode) in zip(runs, plan(), strict=True):
        assert (run["symbol"], run["mode"]) == (symbol, mode)
        assert all(run[k] == v for k, v in case._asdict().items())
        assert run["partial_reads"] == (mode != "batch")
        assert run["coalesce_ms"] == (20 if mode in ("adaptive", "fixed") else 0)
        assert run["adaptive_coalesce"] == (mode == "adaptive")
        row = measure(run)
        rows.append(row)
        key = case.scenario, symbol
        assert mode not in matched[key]
        matched[key][mode] = row
        prompts[key].add((run["goal"], run["requests"][0]["prompt_sha256"]))
        if row["ok"]:
            answers[key].add(run["text"].strip())
        else:
            print(
                "Failure:",
                *key,
                mode,
                row["reason"],
                repr(run["requests"][-1]["output"])[:120],
            )
    groups = defaultdict(list)
    for key, pair in matched.items():
        assert (
            pair.keys() == set(MODES)
            and len(prompts[key]) == 1
            and len(answers[key]) <= 1
        )
        groups[key[0]].append(pair)
    for pairs in groups.values():
        assert len(pairs) == len(SYMBOLS)
        for column in zip(*pairs, strict=True):
            assert set(Counter(column).values()) == {2}
        transitions = Counter(t for pair in pairs for t in pairwise(pair))
        assert len(transitions) == 12 and set(transitions.values()) == {2}
    assert len(groups) == len(CASES)
    for label, scenarios in (
        ("long-check", ("slow-fast", "edge", "slow-slow")),
        ("fork", ("fork-short", "fork-long")),
        ("chain", ("chain-early", "chain-late")),
    ):
        groups[label] = [p for s in scenarios for p in groups[s]]
    groups["all"] = list(matched.values())
    summaries = [summarize(s, m, ps) for s, ps in groups.items() for m in MODES]
    save("sessions.csv", rows)
    save("summary.csv", summaries)
    print(f"Audited {len(rows)} sessions, {len(matched)} matched sets.")
    for r in summaries[-4:]:
        print(
            r["mode"],
            "verified",
            r["ok"],
            "requests",
            r["requests"],
            "paired",
            r["paired_n"],
            "requests",
            r["paired_requests"],
            "WAIT",
            r["paired_waits"],
            "tokens",
            r["paired_tokens"],
            "wall ms",
            r.get("wall_ms"),
            "saved vs batch",
            r.get("saved_ms_vs_batch"),
        )


if __name__ == "__main__":
    main()
