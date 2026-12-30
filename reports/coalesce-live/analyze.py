"""Recompute the SDK comparison from recorded responses and trace events."""

import csv
import json
import sys
from collections import defaultdict
from pathlib import Path
from statistics import median

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT.parent / "partial-reads-live"))
from summarize import measure

MODES = ("batch", 0, 2, 5, 10, 20)


def inspect_run(run):
    # Existing SDK check replays all events, matches C's arguments to the
    # actual A receipt and raw model output, and checks delivery and usage.
    row = measure(run)
    mode = run["coalesce_ms"] if run["partial_reads"] else "batch"
    events = run["trace"]["events"]
    index = {(e["kind"], e["source"]): e["at_ns"] / 1e6 for e in events}
    tool = {r["name"]: r["id"] for r in run["receipts"]}
    a, b, c = (tool[k] for k in ("locate_export", "package_check", "class_line"))
    assert c.startswith("m2.")
    ready = max(index["inference.completed", "m1"], index["tool.completed", a])
    m2 = index["inference.started", "m2"]
    b_end = index["tool.completed", b]
    c_start = index["tool.started", c]
    # Arrival of B during m2 can make C start too late for physical overlap.
    assert row["used_pending"] == (m2 < b_end)
    windows = []
    start = None
    expiries = 0
    for e in events:
        if e["kind"] == "idle.start" and "coalesce" in e["detail"].split(","):
            start = e["at_ns"]
        if e["kind"] == "idle.end":
            if e["detail"] == "coalesce":
                expiries += 1
            if start is not None:
                windows.append((e["at_ns"] - start) / 1e6)
                start = None
    assert not windows or mode not in ("batch", 0)
    return {
        "mode": mode,
        **row,
        "ready_to_m2_ms": round(m2 - ready, 3),
        "b_remaining_ms": round(b_end - ready, 3),
        "m2_to_c_ms": round(c_start - m2, 3),
        "collection_ms": round(sum(windows), 3),
        "expired": expiries,
    }


def describe(setting, mode, pairs):
    rows = [p[mode] for p in pairs]
    out = {"setting": setting, "mode": mode, "n": len(rows)}
    for key in (
        "requests",
        "waits",
        "partial",
        "used_pending",
        "input_tokens",
        "output_tokens",
        "total_tokens",
        "expired",
    ):
        out[key] = sum(r[key] for r in rows)
    out["overlaps"] = sum(r["overlap_ms"] > 0 for r in rows)
    for key in (
        "wall_ms",
        "to_final_ms",
        "ready_to_m2_ms",
        "m2_to_c_ms",
        "overlap_ms",
        "lead_ms",
        "collection_ms",
        "wait_tail_ms",
    ):
        out[key] = round(median(r[key] for r in rows), 2)
    for other in ("batch", 0):
        out[f"wins_vs_{other}"] = sum(
            p[mode]["wall_ms"] < p[other]["wall_ms"] for p in pairs
        )
        for key in ("wall_ms", "to_final_ms"):
            out[f"saved_{key}_vs_{other}"] = round(
                median(p[other][key] - p[mode][key] for p in pairs), 2
            )
        out[f"saved_pct_vs_{other}"] = round(
            median(100 * (1 - p[mode]["wall_ms"] / p[other]["wall_ms"]) for p in pairs),
            2,
        )
    return out


def write_csv(name, rows):
    with (ROOT / name).open("w", newline="") as file:
        writer = csv.DictWriter(file, fieldnames=rows[0].keys(), lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


def main():
    runs = list(map(json.loads, (ROOT / "sessions.jsonl").read_text().splitlines()))
    assert len({r["model"] for r in runs}) == 1
    groups = defaultdict(dict)
    prompts = defaultdict(set)
    rows = []
    for run in runs:
        r = inspect_run(run)
        key = r["setting"], r["symbol"]
        assert r["mode"] not in groups[key]
        groups[key][r["mode"]] = r
        prompts[key].add(
            (run["goal"], run["requests"][0]["prompt_sha256"], run["text"])
        )
        rows.append(r)
    assert len(groups) == 30 and all(len(p) == 1 for p in prompts.values())
    settings = defaultdict(list)
    for (setting, _), pairs in groups.items():
        assert pairs.keys() == set(MODES)
        settings[setting].append(pairs)
    assert len(settings) == 5
    for pairs in settings.values():
        assert len(pairs) == 6
        for position in zip(*pairs, strict=True):
            assert set(position) == set(MODES)
    settings["all"] = list(groups.values())
    summary = [
        describe(s, mode, pairs) for s, pairs in settings.items() for mode in MODES
    ]
    write_csv("sessions.csv", rows)
    write_csv("summary.csv", summary)
    print(f"Verified {len(rows)} sessions, {len(groups)} matched groups.")
    for row in summary:
        print(
            row["setting"],
            row["mode"],
            "ms",
            row["wall_ms"],
            "WAIT",
            row["waits"],
            "saved vs batch/0",
            row["saved_wall_ms_vs_batch"],
            row["saved_wall_ms_vs_0"],
        )


if __name__ == "__main__":
    main()
