"""Generate a standalone, aligned view of every measured SDK triplet."""

import argparse
import csv
import json
import runpy
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
from plan import CASES, MODES, SYMBOLS
from wake_stats import records

intervals = runpy.run_path(str(HERE.parent / "adaptive-live/timeline.py"))["intervals"]


def overview(folder):
    with (folder / "summary.csv").open() as stream:
        rows = {(r["subset"], r["mode"]): r for r in csv.DictReader(stream)}
    with (folder / "retention.csv").open() as stream:
        retention = {r["subset"]: r for r in csv.DictReader(stream)}
    output = []
    for name in ["common", *(c.scenario for c in CASES)]:
        if name not in retention:
            continue
        x = retention[name]
        group = [rows[name, m] for m in MODES]
        output.append(
            {
                "name": name,
                "n": int(x["n"]),
                "mean": [float(r["mean_ms"]) for r in group],
                "waits": [int(r["waits"]) for r in group],
                "tokens": [int(r["total_tokens"]) for r in group]
                if all(r["missing_usage"] == "0" for r in group)
                else None,
                "retained": int(x["retained"]),
                "early": int(x["early_immediate"]),
            }
        )
    return output


def build(root, folder):
    with (folder / "turns.csv").open() as stream:
        turns = {
            (r["scenario"], r["symbol"], r["mode"], r["turn"]): r
            for r in csv.DictReader(stream)
        }
    groups = {}
    for r in records(root / "sessions.jsonl"):
        key = r["scenario"], r["symbol"], r["mode"]
        if (*key, "m1") not in turns:
            continue
        bars = []
        anchor = {}
        for lane, label, klass, start, end, info in intervals(r):
            if lane == "收集":
                lane, label = "计时", "等"
            if lane == "模型":
                rec = turns[*key, label]
                intro = "完整快照"
                if rec["partial"] == "True":
                    intro = "在途  " + rec["pending"]
                    if rec["remaining_ms"]:
                        intro += f" · 还剩 {rec['remaining_ms']} ms"
                if r["mode"] == "adaptive" and rec["threshold_ms"]:
                    intro += (
                        f"\n门槛 {rec['threshold_ms']} ms · 实际等 {rec['wait_ms']} ms"
                    )
                info = intro + "\n" + info
            if lane in ("A", "B") and klass == "tool":
                anchor.setdefault(lane, round(end, 3))
            bars.append(
                [lane or "?", label, klass, round(start, 3), round(end, 3), info]
            )
        groups.setdefault(key[0] + "/" + key[1], {})[key[2]] = {
            "bars": bars,
            "wall": r["wall_ms"],
            "reason": r["reason"],
            "anchor": anchor,
            "tokens": sum(t["counts"].get("total_tokens", 0) for t in r["requests"])
            if all(t["counts"] for t in r["requests"])
            else None,
            "goal": r["goal"],
        }
    with (folder / "pairs.csv").open() as stream:
        pairs = {
            r["scenario"] + "/" + r["symbol"]: {
                "retained": r["retained"],
                "lost": r["lost"],
                "new": r["new"],
                "sameReply": r["parallel_in_reply"] == "True",
            }
            for r in csv.DictReader(stream)
        }
    payload = {
        "cases": [c._asdict() for c in CASES],
        "symbols": SYMBOLS,
        "overview": overview(folder),
        "pairs": pairs,
        "groups": {k: [v[m] for m in MODES] for k, v in groups.items() if len(v) == 3},
    }
    source = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).replace(
        "<", "\\u003c"
    )
    html = (HERE / "timeline.html.in").read_text().replace("__TRIPLETS__", source)
    (folder / "timeline.html").write_text(html)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run", type=Path)
    parser.add_argument("out", type=Path)
    args = parser.parse_args()
    build(args.run, args.out)
