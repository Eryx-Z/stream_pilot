"""Post-hoc diagnostics on audited M6-load traces. Never used to score or dispatch."""

import argparse
import csv
import gzip
import json
from collections import Counter, defaultdict
from pathlib import Path
from statistics import median

from stream_audit import sealed_calls
from stream_trial import seal

TERMINAL = {
    "tool.completed",
    "tool.failed",
    "tool.timeout",
    "tool.denied",
    "tool.discarded",
}


def partial(events, wire):
    """Measure outstanding calls when a turn starts, before its snapshot is fixed."""
    ends = {e["source"]: e for e in events if e["kind"] in TERMINAL}
    starts = {e["source"].split(".")[0] for e in events if e["kind"] == "tool.started"}
    pending = set()
    requests = iter(wire)
    for e in events:
        kind, source = e["kind"], e["source"]
        if kind == "tool.proposed":
            pending.add(source)
        elif kind in TERMINAL:
            pending.remove(source)
        elif kind == "inference.started":
            first = next(requests).get("first")
            if not pending:
                continue
            latest = max(ends[k]["at_ns"] for k in pending)
            kinds = {ends[k]["kind"] for k in pending}
            settled = "tool.discarded" not in kinds
            yield {
                "remaining_ns": latest - e["at_ns"] if settled else None,
                "before_text": settled and first is not None and latest <= first,
                "no_read": source not in starts,
                "only_denied": kinds == {"tool.denied"},
            }


def decompose(pairs):
    """Contributions add to the frozen all-case mean, including failed trials."""
    parts = defaultdict(Counter)
    for b, d in pairs:
        kind = ("neither", "only_D", "only_B", "both")[
            2 * int(b["strict"]) + int(d["strict"])
        ]
        g = parts[kind]
        g["cases"] += 1
        g["saved_ns"] += int(b["cost_ns"]) - int(d["cost_ns"])
        g["extra_requests"] += int(d["requests"]) - int(b["requests"])
    return {
        k: {
            "cases": g["cases"],
            "mean_contribution_s": g["saved_ns"] / len(pairs) / 1e9,
            "extra_requests": g["extra_requests"],
        }
        for k, g in parts.items()
    }


def unmatched_ids(row):
    """Count only denied proposals with an explicit string outside the allowed set."""
    job = row["names"]
    denied = {e["source"] for e in row["trace"]["events"] if e["kind"] == "tool.denied"}
    if not denied:
        return 0
    count = 0
    for i, (turn, wire) in enumerate(zip(row["turns"], row["wire"], strict=True), 1):
        for source, (call, _) in sealed_calls(f"m{i}", turn, wire, job["arm"]):
            key = call.arguments.get("task_id")
            if source in denied and isinstance(key, str) and key not in job["delay_ms"]:
                count += 1
    return count


def partial_summary(turns):
    times = [t["remaining_ns"] for t in turns if t["remaining_ns"] is not None]
    return {
        "turns": len(turns),
        "settled": len(times),
        "median_remaining_ms": median(times) / 1e6 if times else None,
        "only_denied": sum(t["only_denied"] for t in turns),
        "no_new_read": sum(t["no_read"] for t in turns),
        "settled_before_first_text": sum(t["before_text"] for t in turns),
        "settled_before_first_text_wo_new_read": sum(
            t["before_text"] and t["no_read"] for t in turns
        ),
    }


def diagnose(folder, *, paused=False):
    groups = defaultdict(lambda: defaultdict(dict))
    partials = defaultdict(list)
    denials = defaultdict(lambda: defaultdict(Counter))
    terminals, sizes = Counter(), Counter()
    if not paused:
        with (folder / "sessions.csv").open() as table:
            scores = list(csv.DictReader(table))
    source = "journal.jsonl.gz" if paused else "trials.jsonl.gz"
    with gzip.open(folder / source, "rt") as traces:
        for i, row in enumerate(map(json.loads, traces)):
            profile, policy = row["names"]["profile"], row["names"]["policy"]
            events = row["trace"]["events"]
            terminals[events[-1]["detail"]] += 1
            sizes[row["case"]] += 1
            count = unmatched_ids(row)
            d = denials[profile][policy]
            d["denied"] += sum(e["kind"] == "tool.denied" for e in events)
            d["unknown_id"] += count
            d["cases_with_unknown_id"] += int(count > 0)
            turns = list(partial(events, row["wire"]))
            if turns and policy != "D":
                raise ValueError("partial turn outside D")
            partials[profile].extend(turns)
            if paused:
                continue
            score = scores[i]
            if (
                int(score["index"]) != row["index"]
                or score["case"] != row["case"]
                or (score["profile"], score["policy"]) != (profile, policy)
                or len(turns) != int(score["pending_turns"])
                or sum(t["no_read"] for t in turns)
                != int(score["pending_without_read"])
            ):
                raise ValueError("mismatched scored trial")
            groups[profile][score["case"]][policy] = score
    if not paused and terminals.total() != len(scores):
        raise ValueError("missing trial")
    result = {
        "terminals": terminals,
        "complete_cases": sum(n == 8 for n in sizes.values()),
        "sessions": terminals.total(),
    }
    for profile, turns in partials.items():
        result[profile] = {
            "denials": denials[profile],
            "D_partial": partial_summary(turns),
        }
        if not paused:
            result[profile]["D_vs_B"] = decompose(
                [(g["B"], g["D"]) for g in groups[profile].values()]
            )
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path("reports/eryx-32"))
    parser.add_argument("--create", action="store_true")
    args = parser.parse_args()
    results = {
        "e1": diagnose(args.root / "e1"),
        "e2-paused": diagnose(args.root / "e2-paused", paused=True),
    }
    seal(args.root / "diagnosis.json", results, create=args.create)
    print(json.dumps(results["e2-paused"]["skew"], indent=2))
