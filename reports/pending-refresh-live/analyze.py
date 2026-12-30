"""Audit two SDK runs offline. Use --partial [--new PATH] to check a live prefix.

all includes costs of failures. paired requires both runs to pass for that
scenario, symbol and mode. common requires all eight runs on that input to pass.
paired_ready restricts paired to sessions with a C-to-D opportunity in both
protocols. same_batch restricts common to identical batch prompts and outputs.
Savings use paired differences (old minus new, or batch minus mode). The
change in savings vs batch is new savings minus old savings for each input.
"""

import argparse
import csv
import hashlib
import json
import sys
from collections import defaultdict
from importlib import import_module
from math import ceil
from pathlib import Path
from statistics import mean, median

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT.parent))
original = import_module("adaptive-live.analyze")

COSTS = ("requests", "input_tokens", "output_tokens", "tokens")
COUNTS = (
    "ok",
    *COSTS,
    "partial",
    "partial_input",
    "partial_output",
    "waits",
    "wait_tokens",
    "chain_ready",
    "chain_call",
    "chain_wait",
    "chain_failed",
    "chain_other",
    "wait_after_d",
    "malformed",
    "missing_usage",
    "denied",
    "repeats",
    "b_later",
    "windows",
    "expired",
    "c_before_b",
    "d_early",
    "cd_same_turn",
    "d_before_b",
    "d_after_b",
    "bd_full",
)
EARLIER = ("wall_ms", "d_ms", "to_final_ms", "c_to_d_ms")
TIMES = (
    *EARLIER,
    "first_ms",
    "first_ttft_ms",
    "model_ms",
    "output_per_model_s",
    "m2_ms",
    "c_ms",
    "bc_overlap_ms",
    "d_overlap_ms",
    "bd_overlap_ms",
    "wait_tail_ms",
    "collect_ms",
)
GROUPS = {
    "long-check": ("slow-fast", "edge", "slow-slow"),
    "fork": ("fork-long", "fork-short"),
    "chain": ("chain-early", "chain-late"),
    "all": tuple(c.scenario for c in original.CASES),
}


def frames(output):
    """Keep proposals that the SDK received before a malformed final line."""
    for line in output.splitlines():
        if line.strip():
            try:
                yield json.loads(line)
            except json.JSONDecodeError:
                yield None
                return


def measure(run):
    # Reuse the original event replay, receipt handoff, answer and window checks.
    # No historical totals or expectations about the model's choice are required.
    row = original.measure(run)
    requests = run["requests"]
    row["first_ms"] = requests[0]["duration_ms"]
    row["first_ttft_ms"] = requests[0].get("ttft_ms")
    row["model_ms"] = round(sum(q["duration_ms"] for q in requests), 3)
    if not row["missing_usage"] and row["model_ms"]:
        # End-to-end model stream throughput, including TTFT and transport.
        row["output_per_model_s"] = round(
            1000 * row["output_tokens"] / row["model_ms"], 3
        )
    events = run["trace"]["events"]
    pending = {
        e["source"]: e["detail"].split(",")
        for e in events
        if e["kind"] == "reads.pending"
    }
    dialog = [(q["prompt_sha256"], q["output"]) for q in requests]
    row["dialog_sha256"] = hashlib.sha256(json.dumps(dialog).encode()).hexdigest()
    row["first_sha256"] = hashlib.sha256(requests[0]["output"].encode()).hexdigest()
    turns = {f"m{i}": req for i, req in enumerate(requests, 1)}
    outputs = {m: list(frames(req["output"])) for m, req in turns.items()}
    waits = [m for m in pending if outputs[m] == [{"type": "WAIT"}]]
    row["wait_tokens"] = sum(turns[m]["counts"].get("total_tokens", 0) for m in waits)
    for kind in ("input", "output"):
        row["partial_" + kind] = sum(
            turns[m]["counts"].get(kind + "_tokens", 0) for m in pending
        )
    reads = {r["name"]: r for r in reversed(run["receipts"]) if not r["error"]}
    if "locate_export" in reads:
        row["ref"] = reads["locate_export"]["value"]["ref"]
    if "package_check" in reads:
        row["b_later"] = int(not reads["package_check"]["id"].startswith("m1."))
    if row["ok"]:
        row["answer"] = run["text"].strip()
    if run["branch"] == "C" and "class_line" in reads:
        t = {(e["kind"], e["source"]): e["at_ns"] / 1e6 for e in events}
        chain_stats(row, reads["class_line"], t, turns, outputs, pending, waits)
    return row


def chain_stats(row, c, t, turns, outputs, pending, waits):
    """Check the ticket and actual start, even if a later request failed."""
    ticket = row["ticket"] = c["value"]["ticket"]
    ready = t["tool.completed", c["id"]]
    # A discarded in-flight read has no receipt. Recover IDs from the
    # individual requests, as the SDK does when numbering proposals.
    started = {}
    for m, items in outputs.items():
        calls = (
            f for f in items if isinstance(f, dict) and f.get("type") == "TOOL_CALL"
        )
        for i, f in enumerate(calls, 1):
            call_id = f"{m}.t{i}"
            if ("tool.started", call_id) in t:
                started.setdefault(f["name"], (call_id, f["arguments"]))
    b, _ = started.get("package_check", (None, None))
    d, args = started.get("class_end", (None, None))
    turn = next(
        (
            m
            for m, ids in pending.items()
            if b in ids
            and ready < t["inference.started", m]
            and (not d or t["inference.started", m] < t["tool.started", d])
        ),
        None,
    )
    # B can be requested on a later turn than A. Count its actual first
    # opportunity, including when it was launched alongside C.
    row["chain_ready"] = int(turn is not None)
    row["chain_wait"] = int(turn in waits)
    row["chain_call"] = int(bool(d and d.split(".")[0] == turn))
    row["chain_failed"] = int(not row["chain_call"] and ("inference.failed", turn) in t)
    row["chain_other"] = (
        row["chain_ready"] - row["chain_call"] - row["chain_wait"] - row["chain_failed"]
    )
    assert row["chain_other"] >= 0
    if turn:
        row["opportunity"] = turn
        row["opportunity_input"] = turns[turn]["counts"].get("input_tokens")
    if not d:
        return
    assert args == {"ticket": ticket}
    assert ready < t["inference.started", d.split(".")[0]]
    start = t["tool.started", d]
    row["c_to_d_ms"] = start - ready
    row["wait_after_d"] = sum(t["inference.started", m] > start for m in waits)
    if ("tool.completed", b) not in t:
        return
    end = t["tool.completed", b]
    row["d_before_b"] = int(start < end)
    row["d_after_b"] = int(start >= end)
    if ("tool.completed", d) in t:
        stop = t["tool.completed", d]
        row["bd_overlap_ms"] = max(0, min(stop, end) - max(t["tool.started", b], start))
        row["bd_full"] = int(t["tool.started", b] <= start and stop <= end)


def load(path, protocol, inputs, partial=False):
    runs = {}
    jobs = list(original.plan())
    with path.open() as stream:
        for i, line in enumerate(stream):
            if partial and not line.endswith("\n"):
                break
            if i >= len(jobs):
                raise ValueError(f"{path} contains extra sessions after {len(jobs)}")
            run = json.loads(line)
            symbol, case, mode = jobs[i]
            key = case.scenario, symbol, mode
            assert key == (run["scenario"], run["symbol"], run["mode"]), (i + 1, key)
            assert all(run[k] == v for k, v in case._asdict().items())
            assert run["partial_reads"] == (mode != "batch")
            assert run["coalesce_ms"] == (20 if mode in ("fixed", "adaptive") else 0)
            assert run["adaptive_coalesce"] == (mode == "adaptive")
            prompt = (run["model"], run["goal"], run["requests"][0]["prompt_sha256"])
            # The tools read the same frozen SDK in both runs. Check each
            # observed success, including receipts from failed sessions.
            expected = inputs.setdefault(key[:2], {"prompt": prompt})
            assert expected["prompt"] == prompt, (
                key,
                "model, goal or initial prompt changed",
            )
            for r in run["receipts"]:
                if not r["error"]:
                    fact = r["arguments"], r["value"]
                    assert expected.setdefault(r["name"], fact) == fact, (
                        key,
                        r["name"],
                    )
            row = measure(run)
            if row["ok"]:
                assert expected.setdefault("answer", row["answer"]) == row["answer"]
            runs[key] = {"protocol": protocol, "line": i + 1, **row}
    if not partial and len(runs) != len(jobs):
        raise ValueError(f"{path} contains {len(runs)} of {len(jobs)} sessions")
    return runs


def compare(old, new):
    common = {
        k[:2]
        for k in new
        if all(
            old[*k[:2], m]["ok"] and new.get((*k[:2], m), {}).get("ok")
            for m in original.MODES
        )
    }
    for key in new:
        a, b = old[key], new[key]
        row = {k: b[k] for k in ("scenario", "symbol", "mode", "line")}
        row["paired"] = a["ok"] and b["ok"]
        row["common"] = int(key[:2] in common)
        row["paired_ready"] = row["paired"] and a["chain_ready"] and b["chain_ready"]
        batch = *key[:2], "batch"
        row["same_batch"] = int(
            row["common"] and old[batch]["dialog_sha256"] == new[batch]["dialog_sha256"]
        )
        row["same_dialog"] = int(a["dialog_sha256"] == b["dialog_sha256"])
        row["same_first"] = int(a["first_sha256"] == b["first_sha256"])
        for protocol, runs in (("old", old), ("new", new)):
            r = runs[key]
            for k in ["reason", *COUNTS, *TIMES]:
                if r.get(k) is not None:
                    row[f"{protocol}_{k}"] = r[k]
            if row["common"]:
                base = runs[batch]
                row[f"{protocol}_saved_vs_batch_ms"] = base["wall_ms"] - r["wall_ms"]
                row[f"{protocol}_extra_vs_batch_tokens"] = r["tokens"] - base["tokens"]
        if row["common"]:
            row["gain_vs_batch_ms"] = (
                row["new_saved_vs_batch_ms"] - row["old_saved_vs_batch_ms"]
            )
        for k in COSTS:
            row["extra_" + k] = b[k] - a[k]
        if row["paired"]:
            for k in EARLIER:
                if k in a and k in b:
                    row["saved_" + k] = a[k] - b[k]
        yield row


def summarize(group, mode, cohort, rows):
    stats = {"scenario": group, "mode": mode, "cohort": cohort, "n": len(rows)}
    stats["same_dialog"] = sum(r["same_dialog"] for r in rows)
    stats["same_first"] = sum(r["same_first"] for r in rows)
    timings = cohort != "all"
    for protocol in ("old", "new"):
        for k in COUNTS:
            name = f"{protocol}_{k}"
            stats[name] = sum(r.get(name, 0) for r in rows)
        if not timings:
            continue
        for k in TIMES:
            name = f"{protocol}_{k}"
            values = [r[name] for r in rows if name in r]
            if values:
                stats[name] = round(median(values), 3)
        wall = sorted(r[f"{protocol}_wall_ms"] for r in rows)
        stats[f"{protocol}_mean_ms"] = round(mean(wall), 3)
        stats[f"{protocol}_p95_ms"] = wall[ceil(0.95 * len(wall)) - 1]
        if cohort in ("common", "same_batch"):
            savings = [r[f"{protocol}_saved_vs_batch_ms"] for r in rows]
            stats[f"{protocol}_saved_vs_batch_ms"] = round(median(savings), 3)
            stats[f"{protocol}_mean_saved_vs_batch_ms"] = round(mean(savings), 3)
            stats[f"{protocol}_wins_vs_batch"] = sum(x > 0 for x in savings)
            stats[f"{protocol}_extra_vs_batch_tokens"] = sum(
                r[f"{protocol}_extra_vs_batch_tokens"] for r in rows
            )
    for k in COSTS:
        stats["extra_" + k] = sum(r["extra_" + k] for r in rows)
    if cohort in ("common", "same_batch"):
        gains = [r["gain_vs_batch_ms"] for r in rows]
        stats["gain_vs_batch_ms"] = round(median(gains), 3)
        stats["mean_gain_vs_batch_ms"] = round(mean(gains), 3)
    if timings:
        for time in EARLIER:
            k = "saved_" + time
            values = [r[k] for r in rows if k in r]
            if values:
                stats[k] = round(median(values), 3)
        stats["mean_saved_ms"] = round(mean(r["saved_wall_ms"] for r in rows), 3)
        stats["wins"] = sum(r["saved_wall_ms"] > 0 for r in rows)
    return stats


def summaries(pairs):
    groups = defaultdict(list)
    for r in pairs:
        scenarios = [
            r["scenario"],
            *(g for g, cases in GROUPS.items() if r["scenario"] in cases),
        ]
        modes = [r["mode"], "all"]
        if r["mode"] != "batch":
            modes.append("partial")
        for group in scenarios:
            for mode in modes:
                for cohort in ("all", "paired", "common", "paired_ready", "same_batch"):
                    if cohort == "all" or r[cohort]:
                        groups[group, mode, cohort].append(r)
    return [summarize(*key, rows) for key, rows in groups.items()]


def save(path, rows):
    with path.open("w", newline="") as out:
        writer = csv.DictWriter(
            out,
            fieldnames=dict.fromkeys(k for r in rows for k in r),
            lineterminator="\n",
        )
        writer.writeheader()
        for row in rows:
            writer.writerow(
                {k: round(v, 3) if isinstance(v, float) else v for k, v in row.items()}
            )


def main():
    if not __debug__:
        raise RuntimeError("Run with Python assertions enabled")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--old", type=Path, default=original.ROOT / "sessions.jsonl")
    parser.add_argument("--new", type=Path, default=ROOT / "sessions.jsonl")
    parser.add_argument(
        "--partial",
        action="store_true",
        help="accept a new run prefix, skip default CSVs",
    )
    parser.add_argument("--out", type=Path, help="directory for all three CSVs")
    args = parser.parse_args()
    inputs = {}
    old = load(args.old, "old", inputs)
    new = load(args.new, "new", inputs, args.partial)
    pairs = list(compare(old, new))
    summary = summaries(pairs)
    out = args.out or (None if args.partial else ROOT)
    if out and pairs:
        out.mkdir(exist_ok=True, parents=True)
        save(out / "sessions.csv", [runs[k] for runs in (old, new) for k in new])
        save(out / "pairs.csv", pairs)
        save(out / "summary.csv", summary)
    print(
        f"Matched {len(pairs)}/{len(old)} sessions, {sum(r['paired'] for r in pairs)} both passed, {sum(r['common'] for r in pairs) // 4} inputs passed all eight."
    )
    for r in summary:
        if r["mode"] == "partial" and r["scenario"] in ("chain-early", "all"):
            print(
                r["scenario"],
                r["cohort"],
                r["n"],
                f"D calls while B pending {r['old_chain_call']}/{r['old_chain_ready']} -> {r['new_chain_call']}/{r['new_chain_ready']}",
                f"WAIT {r['new_chain_wait']}, failed {r['new_chain_failed']}, D before B {r['new_d_before_b']}",
                f"extra tokens {r['extra_tokens']}, saved ms {r.get('saved_wall_ms', '-')}",
            )


if __name__ == "__main__":
    main()
