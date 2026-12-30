"""Audit the new three-way coding experiment without exporting problems or patches."""

import argparse
import json
import runpy
import sys
from collections import Counter
from hashlib import sha256
from pathlib import Path
from statistics import median

from streampilot_benchmarks._json import digest
from streampilot_benchmarks.swe_verified.dataset import load, load_sample, sample
from streampilot_benchmarks.swe_verified.metrics import attempts

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "adaptive-wake-live"))
from wake_stats import decisions, paired, records, write

previous = runpy.run_path(str(HERE.parent / "swe-verified-live/analyze.py"))
audit = runpy.run_path(str(HERE.parent / "swe-verified-p01/trace_audit.py"))["audit"]
ARMS = {
    m: {"partial_reads": m != "A", "coalesce_ms": 0, "adaptive_wake": m == "C"}
    for m in "ABC"
}


def grades(root, expected, rows):
    control = {
        r["instance_id"]: r for r in records(root / "controls/gold/grades.jsonl")
    }
    grades = records(root / "live/grades/grades.jsonl")
    assert len(grades) == len(expected)
    assert {(g["instance_id"], g["mode"]) for g in grades} == expected
    supplemental = json.loads((root / "httpbin/check.json").read_text())
    assert set(supplemental) == {"psf__requests-1766"}
    for g in grades:
        k, m = g["instance_id"], g["mode"]
        ref, task = control[k], rows[k]
        assert ref["task_sha256"] == g["task_sha256"] == digest(task)
        assert ref["patch_sha256"] == sha256(task["patch"].encode()).hexdigest()
        assert type(g["resolved"]) is bool
        if k not in supplemental:
            assert ref["resolved"]
        else:
            local = supplemental[k]
            assert (
                not ref["resolved"]
                and not local["base"]["resolved"]
                and local["reference"]["resolved"]
            )
            assert local["reference"]["patch_sha256"] == ref["patch_sha256"]
            assert local[m]["patch_sha256"] == g["patch_sha256"]
            assert all(x["image_id"] == ref["image_id"] for x in local.values())
    return supplemental


def summarize(label, mode, pairs):
    rows = [p[mode] for p in pairs.values()]
    stats = {
        "subset": label,
        "mode": mode,
        "n": len(rows),
        "mean_s": round(sum(r["wall_ms"] for r in rows) / len(rows) / 1000, 3),
        "median_s": round(median(r["wall_ms"] for r in rows) / 1000, 3),
    }
    for k in (
        "resolved",
        "assessed",
        "wall_ms",
        "requests",
        "missing_usage",
        "input_tokens",
        "output_tokens",
        "total_tokens",
        "minimum_tokens",
        "maximum_tokens",
        "partial_requests",
        "partial_tokens",
        "waits",
        "wait_tokens",
        "wait_after_drain_ms",
        "early_calls",
        "novel_calls",
        "tools",
        "tests",
        "mixed",
        "test_file_ms",
        "opportunities",
        "gap_ms",
        "windows",
        "drained_in_window",
        "collection_ms",
        "pending_test",
        "projected_drains",
        "projected_waits_removed",
        "projected_wait_tokens_removed",
    ):
        stats[k] = round(sum((r[k] or 0) for r in rows), 3)
    return stats


def analyze(root, out, preview):
    live = root / "live"
    config = json.loads((live / "config.json").read_text())
    tasks = load(root / "data.jsonl")
    manifest = load_sample(root / "sample.jsonl")
    assert manifest == sample(tasks) and config["manifest"] == digest(manifest)
    assert config["arms"] == ARMS and len(manifest) == 20
    for name, sha in config["sources"].items():
        assert sha == digest((root / "frozen/swe_verified" / name).read_text())
    ids = [r["instance_id"] for r in manifest]
    expected = {(k, m) for k in ids for m in "ABC"}
    control = {
        x["instance_id"]: x for x in records(root / "controls/gold/grades.jsonl")
    }
    supplement = (
        {} if preview else grades(root, expected, {r["instance_id"]: r for r in tasks})
    )
    data = {
        (r["instance_id"], r["mode"]): (r, stats)
        for r, stats in attempts(
            live / "attempts", None if preview else live / "grades/grades.jsonl"
        )
    }
    cache = root / "input_counts.jsonl"
    counts = dict(records(cache)) if cache.exists() else {}
    if not preview:
        assert set(data) == expected
        predictions = records(live / "predictions.jsonl")
        assert len(predictions) == len(expected)
        assert {
            (r["instance_id"], r["model_name_or_path"]): r["model_patch"]
            for r in predictions
        } == {k: v[0]["model_patch"] for k, v in data.items()}
    out.mkdir(exist_ok=True, parents=True)
    by_issue = {}
    costs = {}
    flat, partials, windows, gaps, batches, comparisons = [], [], [], [], [], []
    for i, item in enumerate(manifest):
        k = item["instance_id"]
        if preview and not all((k, m) in data for m in "ABC"):
            continue
        order = config["orders"][i % len(config["orders"])]
        assert sorted("ABC", key=lambda m: data[k, m][0]["started"]) == list(order)
        seq = {}
        by_issue[k] = {}
        for m in "ABC":
            r, s = data[k, m]
            assert (
                r["image_id"] == control[k]["image_id"]
                and r["base_commit"] == item["base_commit"]
            )
            assert r["model"] == config["model"]
            assert all(r[key] == value for key, value in ARMS[m].items())
            assert (
                s["requests"] <= config["requests"]
                and s["tests"] <= s["tools"] <= config["tools"]
            )
            assert s["input_tokens"] + s["output_tokens"] == s["total_tokens"]
            seq[m] = list(previous["requests"](r))
            assert seq[m][0][0]["prompt_sha256"] == seq["A"][0][0]["prompt_sha256"]
            if not preview:
                assert all(req["prompt_sha256"] in counts for req, _ in seq[m])
                assert all(
                    counts[req["prompt_sha256"]] == req["counts"]["input_tokens"]
                    for req, _ in seq[m]
                    if req["counts"]
                )
            lost_input = sum(
                counts.get(req["prompt_sha256"], 0)
                for req, _ in seq[m]
                if not req["counts"]
            )
            s.update(
                order=order,
                **ARMS[m],
                **previous["collection"](r),
                assessed=supplement[k][m]["resolved"]
                if k in supplement
                else s["resolved"],
                minimum_tokens=s["total_tokens"] + lost_input,
                maximum_tokens=s["total_tokens"]
                + lost_input
                + s["missing_usage"] * 1024,
            )
            avail = list(previous["opportunities"](r))
            assert len(avail) == s["opportunities"]
            gaps.extend(avail)
            stage, batch, _ = audit(r, s)
            batches.extend(batch)
            s.update(
                mixed=sum(b["mixed"] for b in batch),
                test_file_ms=stage["test_file_ms"],
                pending_test=sum("test" in b["pending"].split("+") for b in batch),
            )
            candidates = {}
            for n, session in enumerate(r["sessions"], 1):
                for record in decisions(session, m == "C"):
                    record = {"instance_id": k, "mode": m, "session": n, **record}
                    candidates[n, record["turn"]] = record
                    windows.append(record)
            assert sum(x["waited"] for x in candidates.values()) == s["windows"]
            assert (
                sum(not x["partial"] for x in candidates.values())
                == s["drained_in_window"]
            )
            turns = []
            for req, d in seq[m]:
                group = (
                    "settled" if not d else ("wait" if d["wait"] else "other_partial")
                )
                cost = costs.setdefault((m, group), Counter())
                billed = req["counts"]
                cost["requests"] += 1
                cost["missing_usage"] += not billed
                cost["input_tokens"] += billed.get(
                    "input_tokens", counts.get(req["prompt_sha256"], 0)
                )
                cost["known_output_tokens"] += billed.get("output_tokens", 0)
                if not d:
                    continue
                gate = candidates[d["session"], d["turn"]]
                assert gate["partial"] and gate["remaining_ms"] == d["remaining_ms"]
                d.update(
                    threshold_ms=gate["threshold_ms"],
                    age_ms=gate["age_ms"],
                    wait_ms=gate["wait_ms"],
                    projected_delay_ms=gate["projected_delay_ms"],
                )
                turns.append(d)
            assert (
                len(turns)
                == s["partial_requests"]
                == sum(x["partial"] for x in candidates.values())
            )
            assert sum(d["wait"] for d in turns) == s["waits"]
            removed = [d for d in turns if d["projected_delay_ms"] == "drain"]
            s.update(
                wait_after_drain_ms=round(
                    sum(d["wait_after_drain_ms"] or 0 for d in turns), 3
                ),
                projected_drains=len(removed),
                projected_waits_removed=sum(d["wait"] for d in removed),
                projected_wait_tokens_removed=sum(
                    d["tokens"] or 0 for d in removed if d["wait"]
                ),
            )
            partials.extend(turns)
            flat.append(s)
            by_issue[k][m] = s
        for a, b in ("AB", "AC", "BC"):
            n, why = previous["compare"](seq[a], seq[b])
            x, y = by_issue[k][a], by_issue[k][b]
            comparisons.append(
                {
                    "instance_id": k,
                    "from": a,
                    "to": b,
                    "order": order,
                    "first_difference_or_end": n,
                    "comparison": why,
                    "same_patch": data[k, a][0]["model_patch"]
                    == data[k, b][0]["model_patch"],
                    "passes_from": x["resolved"],
                    "passes_to": y["resolved"],
                    "saved_ms": round(x["wall_ms"] - y["wall_ms"], 3),
                    "saved_tokens": x["total_tokens"] - y["total_tokens"]
                    if not (x["missing_usage"] or y["missing_usage"])
                    else None,
                    "waits_saved": x["waits"] - y["waits"],
                    "wait_tokens_saved": x["wait_tokens"] - y["wait_tokens"],
                }
            )
    summary, effects, leave_one_out = [], [], []
    subsets = {
        "all": by_issue,
        "metered": {
            k: p
            for k, p in by_issue.items()
            if not any(r["missing_usage"] for r in p.values())
        },
        "resolved": {
            k: p for k, p in by_issue.items() if all(r["resolved"] for r in p.values())
        },
        "supplemented": {
            k: p for k, p in by_issue.items() if all(r["assessed"] for r in p.values())
        },
    }
    for label, subset in subsets.items():
        if not subset:
            continue
        summary.extend(summarize(label, m, subset) for m in "ABC")
        if not preview:
            for a, b in ("AB", "AC", "BC"):
                for key in ("wall_ms", "total_tokens", "requests"):
                    if key == "total_tokens" and any(
                        p[m]["missing_usage"] for p in subset.values() for m in (a, b)
                    ):
                        continue
                    effects.append(
                        {"subset": label, **paired(subset.items(), a, b, key)}
                    )
    if not preview:
        for label in ("all", "metered"):
            subset = subsets[label]
            for excluded in subset:
                paired_issues = [p for k, p in subset.items() if k != excluded]
                for a, b in ("AB", "AC", "BC"):

                    def total(mode, key, rows=paired_issues):
                        return sum(p[mode][key] for p in rows)

                    leave_one_out.append(
                        {
                            "subset": label,
                            "excluded": excluded,
                            "from": a,
                            "to": b,
                            "n": len(paired_issues),
                            "time_saved_pct": round(
                                100 * (1 - total(b, "wall_ms") / total(a, "wall_ms")), 3
                            ),
                            "token_saved_low_pct": round(
                                100
                                * (
                                    1
                                    - total(b, "maximum_tokens")
                                    / total(a, "minimum_tokens")
                                ),
                                3,
                            ),
                            "token_saved_high_pct": round(
                                100
                                * (
                                    1
                                    - total(b, "minimum_tokens")
                                    / total(a, "maximum_tokens")
                                ),
                                3,
                            ),
                        }
                    )
    breakdown = []
    for (m, group), cost in sorted(costs.items()):
        low = cost["input_tokens"] + cost["known_output_tokens"]
        breakdown.append(
            {
                "mode": m,
                "kind": group,
                **cost,
                "minimum_tokens": low,
                "maximum_tokens": low + cost["missing_usage"] * 1024,
            }
        )
    for row in summary[:3]:
        mode_costs = [x for x in breakdown if x["mode"] == row["mode"]]
        for field in ("requests", "missing_usage", "minimum_tokens", "maximum_tokens"):
            assert row[field] == sum(x[field] for x in mode_costs)
        assert row["wait_tokens"] == sum(
            x["minimum_tokens"] for x in mode_costs if x["kind"] == "wait"
        )
    for name, rows in [
        ("attempts", flat),
        ("gaps", gaps),
        ("partials", partials),
        ("decisions", windows),
        ("batches", batches),
        ("pairs", comparisons),
        ("summary", summary),
        ("costs", breakdown),
        ("effects", effects),
        ("leave-one-out", leave_one_out),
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
                    "resolved",
                    "requests",
                    "partial_requests",
                    "waits",
                    "early_calls",
                    "mean_s",
                    "missing_usage",
                    "total_tokens",
                )
            )
        )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run", type=Path)
    parser.add_argument("out", type=Path)
    parser.add_argument(
        "--preview",
        action="store_true",
        help="Private progress check, without grades or token bounds",
    )
    args = parser.parse_args()
    analyze(args.run, args.out, args.preview)
