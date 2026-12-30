"""Recheck the recorded traces and compute paired changes. No model calls."""

import csv
import json
from collections import defaultdict
from pathlib import Path
from statistics import median

from streampilot.agent import replay_trace


def frames(request):
    return [json.loads(line) for line in request["output"].splitlines() if line.strip()]


def measure(run):
    events = replay_trace(json.dumps(run["trace"]))
    requests = run["requests"]
    starts = [e for e in events if e.kind == "inference.started"]
    assert len(starts) == len(requests)
    index = {(e.kind, e.source): e for e in events}
    replies = {e.source: frames(r) for e, r in zip(starts, requests, strict=True)}
    waits = [k for k, output in replies.items() if output == [{"type": "WAIT"}]]
    wait_requests = [
        r for e, r in zip(starts, requests, strict=True) if e.source in waits
    ]
    pending = {
        e.source: e.detail.split(",") for e in events if e.kind == "reads.pending"
    }
    assert all(w in pending for w in waits)
    if not run["partial_reads"]:
        assert not pending
    assert all(
        r["counts"]["input_tokens"] + r["counts"]["output_tokens"]
        == r["counts"]["total_tokens"]
        for r in requests
    )
    # This application expects one successful call per required tool. Fail
    # closed on any error or additional call rather than dropping the run.
    by_name = {r["name"]: r for r in run["receipts"]}
    assert run["status"] == "COMPLETED" and run["reason"] == "VERIFIED"
    assert not any(r["error"] for r in run["receipts"])
    assert len(by_name) == len(run["receipts"]) == 2 + int(run["need_line"])
    assert sum(e.kind == "tool.proposed" for e in events) == len(by_name)
    assert not any(e.kind == "finish.stale" for e in events)
    a, b = by_name["locate_export"], by_name["package_check"]
    a_end = index["tool.completed", a["id"]]
    b_start = index["tool.started", b["id"]]
    b_end = index["tool.completed", b["id"]]
    assert a["id"].startswith("m1.") and b["id"].startswith("m1.")
    assert a["arguments"] == {"symbol": run["symbol"]} and b["value"] == "OK"
    expected = a["value"]["path"]
    picked, overlap, lead = False, 0, None
    if run["need_line"]:
        c = by_name["class_line"]
        expected += f":{c['value']}"
        model_id = c["id"].split(".")[0]
        decision = index["inference.started", model_id]
        c_start = index["tool.started", c["id"]]
        c_end = index["tool.completed", c["id"]]
        assert a_end.seq < decision.seq < c_start.seq
        assert c["arguments"] == {"ref": a["value"]["ref"]}
        assert {
            "type": "TOOL_CALL",
            "name": c["name"],
            "arguments": c["arguments"],
        } in replies[model_id]
        picked = b["id"] in pending.get(model_id, []) and decision.seq < b_end.seq
        lead = (b_end.at_ns - c_start.at_ns) / 1e6
        overlap = (
            max(0, min(b_end.at_ns, c_end.at_ns) - max(b_start.at_ns, c_start.at_ns))
            / 1e6
        )
        assert (overlap == 0 and not picked) or run["partial_reads"]
    assert run["text"].strip() == expected + " OK"
    last = max(e.at_ns for e in events if e.kind == "tool.completed")
    assert starts[-1].at_ns >= last and starts[-1].source not in pending
    wait_tail = (
        max([0] + [index["inference.completed", w].at_ns - last for w in waits]) / 1e6
    )
    return {
        "symbol": run["symbol"],
        "setting": f"{run['check_ms']}/{run['line_ms'] if run['need_line'] else '-'}",
        "on": run["partial_reads"],
        "wall_ms": run["wall_ms"],
        "to_final_ms": round((starts[-1].at_ns - b_start.at_ns) / 1e6, 3),
        "requests": len(requests),
        "partial": len(pending),
        "waits": len(waits),
        "wait_tokens": sum(r["counts"]["total_tokens"] for r in wait_requests),
        "wait_ms": round(sum(r["duration_ms"] for r in wait_requests), 3),
        "wait_tail_ms": round(wait_tail, 3),
        "second_ttft_ms": requests[1]["ttft_ms"],
        "used_pending": picked,
        "lead_ms": round(lead, 3) if lead is not None else None,
        "overlap_ms": round(overlap, 3),
        "model_ms": round(sum(r["duration_ms"] for r in requests), 3),
        **{
            key: sum(r["counts"][key] for r in requests)
            for key in ("input_tokens", "output_tokens", "total_tokens")
        },
    }


def describe(pairs):
    off, on = zip(*pairs, strict=True)
    stats = {
        "n": len(pairs),
        "wins": sum(b["wall_ms"] < a["wall_ms"] for a, b in pairs),
    }
    for key in ("wall_ms", "to_final_ms", "model_ms"):
        stats[key] = [round(median(r[key] for r in group), 1) for group in (off, on)]
        stats["saved_" + key] = round(median(a[key] - b[key] for a, b in pairs), 1)
    stats["saved_pct"] = round(
        median(100 * (1 - b["wall_ms"] / a["wall_ms"]) for a, b in pairs), 1
    )
    for key in ("requests", "input_tokens", "output_tokens", "total_tokens"):
        stats[key] = [sum(r[key] for r in group) for group in (off, on)]
    for key in ("partial", "used_pending", "waits", "wait_tokens"):
        stats[key] = sum(r[key] for r in on)
    stats["second_ttft_ms"] = [
        round(median(r["second_ttft_ms"] for r in group), 1) for group in (off, on)
    ]
    stats["wait_ms"] = round(median(r["wait_ms"] for r in on), 1)
    stats["overlaps"] = sum(r["overlap_ms"] > 0 for r in on)
    stats["overlap_ms"] = round(median(r["overlap_ms"] for r in on), 1)
    stats["wait_tail_ms"] = round(median(r["wait_tail_ms"] for r in on), 1)
    return stats


def main():
    grouped = defaultdict(list)
    with Path("sessions.jsonl").open() as f:
        runs = list(map(json.loads, f))
    assert len(runs) % 2 == 0 and len({run["model"] for run in runs}) == 1
    rows = []
    for i in range(0, len(runs), 2):
        a, b = runs[i : i + 2]
        assert a["partial_reads"] != b["partial_reads"]
        assert a["goal"] == b["goal"] and a["text"] == b["text"]
        assert a["requests"][0]["prompt_sha256"] == b["requests"][0]["prompt_sha256"]
        pair = sorted((measure(a), measure(b)), key=lambda row: row["on"])
        assert pair[0]["setting"] == pair[1]["setting"]
        grouped[pair[0]["setting"]].append(pair)
        rows.extend(pair)
    with Path("sessions.csv").open("w", newline="") as file:
        writer = csv.DictWriter(file, fieldnames=rows[0].keys(), lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)
    for name, pairs in grouped.items():
        print(name, json.dumps(describe(pairs)))
    print("All", json.dumps(describe([p for group in grouped.values() for p in group])))


if __name__ == "__main__":
    main()
