"""Offline audit, upstream grading and matched comparisons for a complete stage."""

import argparse
import asyncio
import csv
import io
import json
import os
from collections import Counter
from functools import cache
from hashlib import sha256
from pathlib import Path
from random import Random
from statistics import fmean, median

from architecture import POLICIES
from architecture_audit import inspect
from architecture_controls import checked_receipts, wire_control
from architecture_plan import DEFAULT, PROFILES, selected
from architecture_trial import manifest
from stream_audit import server_evidence, upstream_miss
from stream_benchmark import SEED, inputs
from stream_report import NS, aggregate, metrics
from stream_score import controls, upstream
from stream_trial import ROOT, calculate, checksum, seal, single_draw

from streampilot._json import load_object

COMPARISONS = ("BA", "CB", "DC", "DB", "DA")
EXTRA = ("repeated", "pending_turns", "pending_without_read", "stale_finishes")
DRAWS = 10_000
# Both published collectors used the same 32 paths. New adapters belong to
# live manifests only. seal() still checks the digest of every archived file.
ARCHIVED_PATHS_SHA256 = (
    "a59877f36894fa22975090f5a3f5e777d6eb6c321cf91db0f377366021a97c67"
)


def grade(tasks, rows, accepted, extras, *, scorer=upstream):
    """Never use reference answers as scheduler input or pool the two stages."""
    expected = {item["id"] for item in tasks}
    if (
        len(rows) != len(expected) * 8
        or len(rows) != len(accepted)
        or len(rows) != len(extras)
    ):
        raise ValueError("incomplete stage")
    grades = [None] * len(rows)
    for profile in PROFILES:
        for policy in POLICIES:
            indices = {
                r["case"]: i
                for i, r in enumerate(rows)
                if (r["names"]["profile"], r["names"]["policy"]) == (profile, policy)
            }
            if indices.keys() != expected:
                raise ValueError("missing or duplicate case")
            calls = [accepted[indices[item["id"]]] for item in tasks]
            scored = scorer(tasks, calls)
            for task, result in zip(tasks, scored["tasks"], strict=True):
                if result["id"] != task["id"]:
                    raise ValueError("score order mismatch")
                i = indices[task["id"]]
                grades[i] = {
                    **result,
                    **extras[i],
                    "index": i,
                    "upstream_miss": upstream_miss(task, accepted[i], result),
                }
    if None in grades:
        raise ValueError("ungraded session")
    return grades


def records(rows, grades):
    """Reject a broken block. No dropping unmatched observations."""
    if not rows or len(rows) != len(grades) or len(rows) % 8:
        raise ValueError("incomplete comparison")
    table = []
    seen = set()
    for start in range(0, len(rows), 8):
        block = rows[start : start + 8]
        case = block[0]["case"]
        if (
            case in seen
            or len({r["turns"][0]["input"] for r in block}) != 1
            or {r["names"]["profile"] for r in block} != set(PROFILES)
        ):
            raise ValueError("unmatched case or initial input")
        seen.add(case)
        for i in (start, start + 4):
            group = rows[i : i + 4]
            first = group[0]["names"]
            if {r["names"]["policy"] for r in group} != set(POLICIES):
                raise ValueError("missing or duplicate policy")
            for j, row in enumerate(group, i):
                job, score = row["names"], grades[j]
                if (
                    job["profile"] != first["profile"]
                    or job["delay_ms"] != first["delay_ms"]
                    or not (case == row["case"] == score["id"] == job["case"])
                    or not (row["index"] == score["index"] == j)
                ):
                    raise ValueError(f"unmatched trial at {j}")
                table.append(
                    {
                        "index": j,
                        "case": case,
                        "profile": job["profile"],
                        "policy": job["policy"],
                        "position": j - i + 1,
                        "subtask_count": len(job["delay_ms"]),
                        "slow_task": next(
                            (k for k, v in job["delay_ms"].items() if v == 1200), ""
                        ),
                        **metrics(row, score),
                        **{key: score[key] for key in EXTRA if key != "stale_finishes"},
                        "stale_finishes": sum(
                            e["kind"] == "finish.stale" for e in row["trace"]["events"]
                        ),
                    }
                )
    return table


def compare(pairs, draws):
    """Positive = lower cost for the candidate. Resample whole matched cases."""
    counts = Counter((a["strict"], b["strict"]) for a, b in pairs)
    diff = [a["cost_ns"] - b["cost_ns"] for a, b in pairs]
    both = [
        a["elapsed_ns"] - b["elapsed_ns"]
        for a, b in pairs
        if a["strict"] and b["strict"]
    ]
    rng = Random(SEED)
    samples = sorted(sum(rng.choices(diff, k=len(diff))) for _ in range(draws))

    def bound(offset):
        return samples[offset] / len(diff) / NS

    base = sum(a["cost_ns"] for a, b in pairs)
    return {
        "pairs": len(diff),
        "both": counts[1, 1],
        "wins": counts[0, 1],
        "losses": counts[1, 0],
        "neither": counts[0, 0],
        "mean_saved_s": fmean(diff) / NS,
        "fraction_saved": sum(diff) / base if base else None,
        "ci95_s": [bound(draws // 40), bound(-1 - draws // 40)],
        "both_mean_saved_s": fmean(both) / NS if both else None,
        "both_median_saved_s": median(both) / NS if both else None,
        "extra_requests": sum(b["requests"] - a["requests"] for a, b in pairs),
    }


def summarize(table, *, draws=DRAWS, missed=frozenset()):
    profiles = {}
    sensitivity = None
    for profile in PROFILES:
        values = [r for r in table if r["profile"] == profile]
        by_case = {}
        for r in values:
            by_case.setdefault(r["case"], {})[r["policy"]] = r
        if (
            not values
            or len(by_case) * 4 != len(values)
            or any(group.keys() != set(POLICIES) for group in by_case.values())
        ):
            raise ValueError("incomplete profile")
        policies = {}
        for p in POLICIES:
            items = [group[p] for group in by_case.values()]
            policies[p] = {
                **aggregate(items),
                **{
                    key: sum(r[key] for r in items) for key in (*EXTRA, "subtask_count")
                },
                "mean_elapsed_s": fmean(r["elapsed_ns"] for r in items) / NS,
                "mean_request_s": fmean(r["request_ns"] for r in items) / NS,
            }
        comparisons = {
            f"{candidate}_vs_{baseline}": compare(
                [(g[baseline], g[candidate]) for g in by_case.values()], draws
            )
            for candidate, baseline in COMPARISONS
        }
        profiles[profile] = {"policies": policies, "comparisons": comparisons}
        if profile == "skew" and missed:
            if not missed < by_case.keys():
                raise ValueError("invalid reference control cases")
            sensitivity = compare(
                [(g["B"], g["D"]) for name, g in by_case.items() if name not in missed],
                draws,
            )
    return {
        "bootstrap_draws": draws,
        "primary": profiles["skew"]["comparisons"]["D_vs_B"],
        "reference_passed_only": sensitivity,
        "profiles": profiles,
    }


def read_trials(path, plan, stamp):
    rows = []
    with path.open("rb") as reader:
        for i, (line, job) in enumerate(zip(reader, plan["jobs"], strict=True)):
            row = load_object(line)
            if (
                not line.endswith(b"\n")
                or row["manifest"] != stamp
                or row["index"] != i
                or row["names"] != job
            ):
                raise ValueError(f"incomplete or mismatched trial at {i}")
            rows.append(row)
    return rows


def seal_report(root, grades, table, summary, *, create):
    text = io.StringIO()
    writer = csv.DictWriter(text, fieldnames=list(table[0]), lineterminator="\n")
    writer.writeheader()
    writer.writerows(table)
    path = root / "sessions.csv"
    data = text.getvalue().encode()
    seal(root / "grades.json", grades, create=create)
    if create:
        with path.open("xb") as out:
            out.write(data)
    elif path.read_bytes() != data:
        raise ValueError("changed sessions.csv")
    seal(root / "summary.json", summary, create=create)


def verify_manifest(path, plan, public, archived_sources):
    expected = manifest(public, plan["stage"], plan["server_tag"])
    if archived_sources is not None:
        paths = json.dumps(sorted(archived_sources)).encode()
        if sha256(paths).hexdigest() != ARCHIVED_PATHS_SHA256:
            raise ValueError("changed source archive inventory")
        expected["sources"] = archived_sources
        del expected["tool_rng"]
        del expected["receipt_control_sha256"]
    seal(path, expected)


async def audit(root, *, create=False, archived_sources=None):
    if create and archived_sources is not None:
        raise ValueError("archived sources are for verification only")
    if os.getenv("PYTHONHASHSEED") != "10":
        raise ValueError("set PYTHONHASHSEED=10")
    path = root / "manifest.json"
    plan = load_object(path.read_bytes())
    stamp = checksum(path)
    rows = read_trials(root / "trials.jsonl", plan, stamp)
    public, tasks = inputs(ROOT / "asynctool")
    stage = plan["stage"]
    verify_manifest(path, plan, public, archived_sources)
    design = load_object((DEFAULT / f"{stage}.json").read_bytes())
    tasks = selected(design, tasks)
    seal(DEFAULT / f"{stage}-controls.json", controls(tasks))
    reference = wire_control(tasks)
    seal(DEFAULT / f"{stage}-wire.json", reference)
    if archived_sources is None:
        seal(
            DEFAULT / f"{stage}-receipts.json",
            checked_receipts(public, tasks, reference),
        )
        reference = reference["without_nested_sort"]
    timing = root / "timing.log.gz"
    if timing.exists():
        server_evidence(timing, rows)
    cases = {p.name: p for p in public}
    accepted, extras = [], []
    legacy = archived_sources is not None
    local = cache(single_draw if legacy else calculate)
    for i, (row, job) in enumerate(zip(rows, plan["jobs"], strict=True)):
        try:
            calls, extra = await inspect(
                cases[job["case"]], row, job, i, stamp, local, legacy=legacy
            )
        except Exception as exc:
            raise ValueError(f"audit failed at trial {i}") from exc
        accepted.append(calls)
        extras.append(extra)
    print(len(rows), "sessions checked", flush=True)
    grades = grade(tasks, rows, accepted, extras)
    table = records(rows, grades)
    summary = {
        **summarize(table, missed=set(reference["missed"])),
        "wire_control": reference,
        "stage": stage,
        "server_tag": plan["server_tag"],
        "server_timing_verified": timing.exists(),
        "manifest_sha256": stamp,
        "trials_sha256": checksum(root / "trials.jsonl"),
        "timing_sha256": checksum(timing) if timing.exists() else None,
    }
    seal_report(root, grades, table, summary, create=create)
    return summary


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--create", action="store_true", help="first report generation")
    args = parser.parse_args(argv)
    result = asyncio.run(audit(args.root, create=args.create))
    print(json.dumps(result, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
