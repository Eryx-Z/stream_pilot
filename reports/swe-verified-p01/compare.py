"""Recompute the original metrics and compare identical tasks with the previous run."""

import argparse
import csv
import json
import runpy
from pathlib import Path
from statistics import median
from tempfile import TemporaryDirectory

from streampilot_benchmarks._json import digest

HERE = Path(__file__).resolve().parent
pilot = runpy.run_path(str(HERE.parent / "swe-verified-live/analyze.py"))
analyze, write = pilot["analyze"], pilot["write"]
audit = runpy.run_path(str(HERE / "trace_audit.py"))["audit"]


def load(root, folder):
    config = json.loads((root / "live/config.json").read_text())
    for name, fingerprint in config["sources"].items():
        source = root / "frozen/swe_verified" / name
        assert digest(source.read_text()) == fingerprint
    analyze(root, folder)
    rows, stages, batches, tests = {}, [], [], []
    with (folder / "attempts.csv").open() as f:
        for record in csv.DictReader(f):
            key = record["instance_id"], record["mode"]
            run = json.loads(
                (root / "live/attempts" / (".".join(key) + ".json")).read_text()
            )
            stats = {
                k: int(record[k])
                for k in (
                    "tools",
                    "multiread_batches",
                    "partial_requests",
                    "requests",
                    "early_calls",
                    "total_tokens",
                    "partial_tokens",
                    "missing_usage",
                    "waits",
                    "repeated_tools",
                    "read_batches",
                    "tests",
                    "novel_calls",
                    "over_500ms",
                )
            }
            stats["resolved"] = record["resolved"] == "True"
            stage, batch, decisions = audit(run, stats)
            stages.append(stage)
            batches.extend(batch)
            tests.extend(decisions)
            first = run["sessions"][0]["requests"][0]
            rows[key] = dict(
                **stats,
                patch_sha256=record["patch_sha256"],
                image=run["image_id"],
                seconds=run["wall_ms"] / 1000,
                initial_input=first["counts"].get("input_tokens"),
                discovery_ms=run.get("discovery_ms", 0),
                environment=run.get("test_environment"),
                pre_edit_tests=stage["pre_edit_tests"],
                started_batches=sum(b["started"] > 0 for b in batch),
                multi_started=sum(b["started"] > 1 for b in batch),
                mixed_intent=sum(b["mixed_intent"] for b in batch),
                mixed=sum(b["mixed"] for b in batch),
                real_overlap=sum(b["test_file_ms"] > 0 for b in batch),
                test_file_ms=stage["test_file_ms"],
                test_intents=sum(b["test_intents"] for b in batch),
                pending_test=sum("test" in b["pending"].split("+") for b in batch),
                test_first=sum(b["test_first"] is True for b in batch),
                overlap_batches=sum(b["overlap_ms"] > 0 for b in batch),
            )
    for table, data in [
        ("test-trajectories", stages),
        ("tool-batches", batches),
        ("test-decisions", tests),
    ]:
        if data:
            write(folder, table, data)
    return rows, config


def behavior(version, mode, runs):
    def total(field):
        return sum(r[field] for r in runs)

    def count(field):
        return sum(bool(r[field]) for r in runs)

    return dict(
        version=version,
        mode=mode,
        n=len(runs),
        intent_runs=count("test_intents"),
        test_runs=count("tests"),
        pre_edit_runs=count("pre_edit_tests"),
        mixed_runs=count("mixed"),
        overlap_runs=count("test_file_ms"),
        test_file_ms=round(total("test_file_ms"), 3),
        discovery_ms=round(total("discovery_ms"), 3),
        **{
            k: total(k)
            for k in (
                "requests",
                "missing_usage",
                "tools",
                "repeated_tools",
                "read_batches",
                "multiread_batches",
                "started_batches",
                "multi_started",
                "overlap_batches",
                "test_intents",
                "tests",
                "pre_edit_tests",
                "mixed_intent",
                "mixed",
                "test_first",
                "real_overlap",
                "over_500ms",
                "partial_requests",
                "pending_test",
                "waits",
                "novel_calls",
                "early_calls",
                "partial_tokens",
            )
        },
    )


def compare(label, subset, pairs):
    x, y = zip(*pairs)
    delta = [b["seconds"] - a["seconds"] for a, b in pairs]
    timed = [
        (a, b) for a, b in pairs if not a["missing_usage"] and not b["missing_usage"]
    ]
    result = {
        "comparison": label,
        "subset": subset,
        "n": len(pairs),
        "wins": sum(not a["resolved"] and b["resolved"] for a, b in pairs),
        "losses": sum(a["resolved"] and not b["resolved"] for a, b in pairs),
        "faster": sum(d < 0 for d in delta),
        "median_delta_s": round(median(delta), 3),
        "metered_n": len(timed),
    }
    for field in ("seconds", "requests", "total_tokens"):
        a, b = zip(*timed) if timed and field == "total_tokens" else (x, y)
        if field == "total_tokens" and not timed:
            continue
        left = sum(r[field] for r in a)
        right = sum(r[field] for r in b)
        result["base_mean_" + field] = round(left / len(a), 3)
        result["mean_" + field] = round(right / len(b), 3)
        result[field + "_pct"] = round(100 * (right / left - 1), 2)
    return result


def main(old, new, out):
    assert (old / "sample.jsonl").read_bytes() == (new / "sample.jsonl").read_bytes()
    with TemporaryDirectory() as tmp:
        before, baseline = load(old, Path(tmp))
    after, current = load(new, out)
    assert before.keys() == after.keys()
    for name in set(baseline) | set(current):
        if name not in {"instructions", "sources"}:
            assert baseline[name] == current[name]
    ids = [i for i, m in before if m == "A"]
    metered = {
        i
        for i in ids
        if not any(r[i, m]["missing_usage"] for r in (before, after) for m in "ABC")
    }
    for i in ids:
        env = after[i, "A"]["environment"]
        assert env and all(after[i, m]["environment"] == env for m in "ABC")
    # These are labels from an earlier, independent audit, never solver inputs.
    with (HERE.parent / "swe-verified-live/test-controls.csv").open() as f:
        controls = list(csv.DictReader(f))
    examples = {
        i: sorted(
            {
                r["control"].removesuffix("_retry")
                for r in controls
                if r["instance_id"] == i and r["same_read"] == "True"
            }
        )
        for i in ids
    }
    changes, profiles, comparisons = [], [], []
    for key in before:
        a, b = before[key], after[key]
        assert a["image"] == b["image"]
        changes.append(
            {
                "instance_id": key[0],
                "mode": key[1],
                "previous_controls": " ".join(examples[key[0]]),
                "old_pass": a["resolved"],
                "new_pass": b["resolved"],
                "complete_six": key[0] in metered,
                "delta_s": round(b["seconds"] - a["seconds"], 3),
                "delta_requests": b["requests"] - a["requests"],
                "delta_tokens": b["total_tokens"] - a["total_tokens"]
                if not (a["missing_usage"] or b["missing_usage"])
                else None,
                "delta_initial_input": b["initial_input"] - a["initial_input"]
                if a["initial_input"] and b["initial_input"]
                else None,
                "probe_ms": b["discovery_ms"],
                "old_tests": a["tests"],
                "new_tests": b["tests"],
                "new_pre_edit_tests": b["pre_edit_tests"],
                "old_mixed": a["mixed"],
                "new_mixed": b["mixed"],
                "old_early": a["early_calls"],
                "new_early": b["early_calls"],
            }
        )

    for label, rows in (("original", before), ("P0+P1", after)):
        for mode in ("A", "B", "C", "ABC"):
            profiles.append(
                behavior(label, mode, [r for (i, m), r in rows.items() if m in mode])
            )

    def add(label, selected):
        for subset, pairs in (
            ("all", [(a, b) for i, a, b in selected]),
            ("all_six_metered", [(a, b) for i, a, b in selected if i in metered]),
            (
                "both_pass",
                [(a, b) for i, a, b in selected if a["resolved"] and b["resolved"]],
            ),
            (
                "same_passing_patch",
                [
                    (a, b)
                    for i, a, b in selected
                    if a["resolved"]
                    and b["resolved"]
                    and a["patch_sha256"] == b["patch_sha256"]
                ],
            ),
        ):
            if pairs:
                comparisons.append(compare(label, subset, pairs))

    for mode in ("A", "B", "C", "ABC"):
        add(
            "new_vs_old_" + mode,
            [(i, before[i, m], after[i, m]) for i in ids for m in mode],
        )
    for m in "BC":
        add("new_" + m + "_vs_A", [(i, after[i, "A"], after[i, m]) for i in ids])
    write(out, "changes", changes)
    write(out, "behavior", profiles)
    write(out, "comparisons", comparisons)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("old", type=Path)
    parser.add_argument("new", type=Path)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    main(args.old, args.new, args.out)
