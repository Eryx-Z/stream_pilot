"""Independently replay and grade both sides of the paired continuations."""

import argparse
import asyncio
import gzip
from collections import Counter, defaultdict
from pathlib import Path

from asynctool_completion import REPORT, acceptance, baseline, prepare
from asynctool_progress import ARMS, flags
from asynctool_revision_report import inspect
from handoff_report import service
from stream_score import controls, upstream
from stream_trial import checksum, seal

from streampilot._json import load_object


def score(targets, group):
    grades = upstream(targets, [reads for _, reads in group])["tasks"]
    rows = []
    for (detail, _), grade in zip(group, grades, strict=True):
        if detail["after"] != grade["id"]:
            raise ValueError("wrong grade target")
        correct = bool(grade["acc_final"])
        rows.append(
            dict(
                detail,
                upstream=correct,
                passed=detail["amended"] and detail["verified"] and correct,
                false_finish=detail["verified"] and not correct,
            )
        )
    return {
        "sessions": rows,
        "totals": {
            key: sum(d[key] for d in rows)
            for key in (
                "passed",
                "false_finish",
                "verified",
                "requests",
                "reads",
                "feedback",
            )
        },
        "terminals": Counter(d["reason"] for d in rows),
    }


async def audit(create):
    plan, cases, tasks = prepare()
    seal(REPORT / "manifest.json", plan)
    path = REPORT / "sessions.jsonl.gz"
    client = Counter()
    groups = defaultdict(list)
    with gzip.open(path) as f:
        for (job, first), row in zip(baseline(plan), map(load_object, f), strict=True):
            if any(
                row[key] != first[key] for key in ("names", "case", "model", "options")
            ):
                raise ValueError("unmatched sessions")
            old, new = cases[job["before"]], cases[job["after"]]
            arm = job["arm"]
            for turn in row["turns"]:
                usage = turn["usage"]
                client.update(
                    requests=1,
                    incomplete=int(not usage),
                    input=usage.get("input_tokens", 0),
                    output=usage.get("output_tokens", 0),
                )
            extended = dict(row, turns=first["turns"] + row["turns"])
            feedback = [
                e for e in row["trace"]["events"] if e["kind"] == "finish.incomplete"
            ]
            if (row["turns"] and not feedback) or (
                feedback and feedback[0]["source"] != f"m{len(first['turns'])}"
            ):
                raise ValueError("unexpected intervention")
            for side, session, check in (
                ("before", first, None),
                ("after", extended, acceptance),
            ):
                detail, reads = await inspect(
                    session, old, new, True, acceptance=check, **flags(arm)
                )
                detail["feedback"] = len(feedback) if check else 0
                groups[arm, side].append((detail, reads))

    for group in groups.values():
        group.sort(key=lambda entry: entry[0]["after"])
    targets = [tasks[d["after"]] for d, _ in groups["base", "before"]]
    report = {
        "official": False,
        "manifest_sha256": checksum(REPORT / "manifest.json"),
        "sessions_sha256": checksum(path),
        "scorer_sha256": checksum(Path(__file__)),
        "service": service(REPORT, client),
        "controls": controls(targets),
    }
    for arm in ARMS:
        before, after = (
            score(targets, groups[arm, side]) for side in ("before", "after")
        )
        a, b = (
            {d["after"] for d in group["sessions"] if d["passed"]}
            for group in (before, after)
        )
        report[arm] = {
            "before": before,
            "after": after,
            "gained": sorted(b - a),
            "lost": sorted(a - b),
        }
        print(
            arm,
            before["totals"],
            "->",
            after["totals"],
            "gains",
            len(b - a),
            "losses",
            len(a - b),
        )
    seal(REPORT / "summary.json", report, create=create)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--create", action="store_true")
    asyncio.run(audit(parser.parse_args().create))
