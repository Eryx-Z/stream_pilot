"""Replay each intervention, check boundary events and score only actual reads."""

import argparse
import asyncio
import gzip
from collections import Counter, defaultdict
from hashlib import sha256
from pathlib import Path

from asynctool_progress import ARMS, REPORT, flags, prepare
from asynctool_revision_report import inspect
from handoff_report import service
from stream_score import controls, upstream
from stream_trial import checksum, seal

from streampilot._json import load_object


async def audit(create):
    plan, cases, tasks = prepare()
    # Keep the live source pinned and independently check the reviewed runtime
    # by rebuilding all prompts, calls and terminal decisions with it.
    source = "src/streampilot/agent/progress.py"
    replay_digest = plan["sources"][source]
    archive = REPORT / "progress-live.py.gz"
    if archive.exists():
        plan["sources"][source] = sha256(
            gzip.decompress(archive.read_bytes())
        ).hexdigest()
    seal(REPORT / "manifest.json", plan)
    path = REPORT / "sessions.jsonl.gz"
    client = Counter()
    groups = defaultdict(list)
    first = defaultdict(set)
    prompts = defaultdict(set)
    with gzip.open(path) as f:
        for job, row in zip(plan["jobs"], map(load_object, f), strict=True):
            if (
                row["names"] != job
                or row["case"] != job["before"]
                or row["model"] != plan["model"]
                or row["options"] != plan["generation"]
            ):
                raise ValueError("assignment mismatch")
            old, new = cases[job["before"]], cases[job["after"]]
            arm = job["arm"]
            detail, accepted = await inspect(row, old, new, True, **flags(arm))
            first[old.name].add(row["turns"][0]["output"])
            prompts[old.name].add(row["turns"][0]["input"])
            for turn in row["turns"]:
                usage = turn["usage"]
                client.update(
                    requests=1,
                    incomplete=int(not usage),
                    input=usage.get("input_tokens", 0),
                    output=usage.get("output_tokens", 0),
                )
            detail["suppressed"] = sum(
                e["kind"] == "tool.duplicate" for e in row["trace"]["events"]
            )
            if detail["suppressed"] and not flags(arm)["dedup"]:
                raise ValueError("unexpected suppression")
            detail["repeat_executions"] = len(accepted) - len(set(accepted))
            groups[arm].append((detail, accepted))

    if any(len(p) != 1 for p in prompts.values()):
        raise ValueError("first prompts diverged")
    for group in groups.values():
        group.sort(key=lambda entry: entry[0]["after"])
    targets = [tasks[d["after"]] for d, _ in groups["base"]]
    report = {
        "official": False,
        "progress_replay_sha256": replay_digest,
        "manifest_sha256": checksum(REPORT / "manifest.json"),
        "sessions_sha256": checksum(path),
        "scorer_sha256": checksum(Path(__file__)),
        "replay_sha256": checksum(Path("eval/asynctool_revision_report.py")),
        "service": service(REPORT, client),
        "controls": controls(targets),
        "same_first_output": sum(len(values) == 1 for values in first.values()),
    }
    baseline = set()
    for arm in ARMS:
        group = groups[arm]
        grades = upstream(targets, [reads for _, reads in group])["tasks"]
        rows = []
        for (detail, _), grade in zip(group, grades, strict=True):
            if detail["after"] != grade["id"]:
                raise ValueError("wrong grade target")
            passed = bool(grade["acc_final"])
            rows.append(
                dict(
                    detail,
                    upstream=passed,
                    passed=detail["amended"] and detail["verified"] and passed,
                    false_finish=detail["verified"] and not passed,
                )
            )
        successes = {d["after"] for d in rows if d["passed"]}
        if arm == "base":
            baseline = successes
        totals = {
            key: sum(d[key] for d in rows)
            for key in rows[0]
            if isinstance(rows[0][key], int)
        }
        print(arm, totals)
        report[arm] = {
            "sessions": rows,
            "totals": totals,
            "gained": sorted(successes - baseline),
            "lost": sorted(baseline - successes),
        }
    seal(REPORT / "summary.json", report, create=create)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--create", action="store_true")
    asyncio.run(audit(parser.parse_args().create))
