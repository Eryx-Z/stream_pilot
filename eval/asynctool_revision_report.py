"""Audit the revision trial without model access and grade the updated tasks."""

import argparse
import asyncio
import gzip
import json
from collections import Counter
from hashlib import sha256
from pathlib import Path

from agent_02 import fingerprint
from asynctool_revision import REPORT, prepare, run
from handoff_report import service
from stream_score import controls, upstream
from stream_trial import checksum, seal

from streampilot._json import load_object
from streampilot.agent import dump_trace, replay_trace


def decisions(events):
    # Completion order relative to SSE delivery may differ on offline replay.
    return Counter(
        (e.kind, e.revision, e.source, e.detail)
        for e in events
        if e.kind.startswith(
            ("tool.", "evidence.", "run.", "user.", "finish.incomplete")
        )
    )


async def inspect(row, old, new, reuse, **options):
    events = replay_trace(json.dumps(row["trace"]))
    seen, calls, snapshots = [], [], []

    async def replay(messages):
        turn = row["turns"][len(seen)]
        seen.append(fingerprint(messages))
        snapshots.append(load_object(messages[-1]["content"]))
        for line in turn["output"].splitlines(keepends=True):
            yield line
            # A synchronous calculation can finish before the next streamed line.
            # Let the owner dispatch, then deliver the worker and its done callback.
            for _ in range(4):
                await asyncio.sleep(0)

    result = await run(old, new, reuse, replay, calls, **options)
    if (
        seen != [t["input"] for t in row["turns"]]
        or calls != row["calls"]
        or result.text != row["answer"]
        or decisions(replay_trace(dump_trace(result))) != decisions(events)
    ):
        raise ValueError(f"transcript mismatch: {old.name}, reuse={reuse}")

    def ids(kind, revision):
        return {e.source for e in events if e.kind == kind and e.revision == revision}

    amended = bool(ids("user.amendment", 2))
    retained = ids("evidence.reused", 2)
    earlier = ids("tool.started", 1)
    later = ids("tool.started", 2)
    for view in snapshots:
        if view["amendments"]:
            old_ids = {x["receipt"]["call_id"] for x in view.get("retained", [])}
            current = {r["call_id"] for r in view["receipts"] if not r["error"]}
            if old_ids != retained or not current <= later:
                raise ValueError("stale evidence in model input")
    late = {c["source"] for c in calls if c.get("late")}
    revoked = {
        e.source
        for e in events
        if e.kind == "tool.discarded" and e.detail == "REVISION"
    }
    if (
        not retained <= ids("tool.completed", 1)
        or (retained and not reuse)
        or late != revoked
        or not late <= ids("tool.retired", 1)
        or amended != bool(late)
        or {c["source"] for c in calls} != earlier | later
    ):
        raise ValueError("inconsistent revision boundary")
    accepted = []
    previous = {(c["task"], c["text"]) for c in calls if c["source"] in earlier}
    for call in calls:
        source, task = call["source"], call["task"]
        if task not in (old.domains if source in earlier else new.domains):
            raise ValueError("out-of-scope read")
        if source in late and task in new.domains:
            raise ValueError("unexpected cancellation")
        if source in retained | ids("tool.completed", 2):
            if task not in new.domains or source in late:
                raise ValueError("stale receipt")
            accepted.append((task, call["text"]))
    return {
        "before": old.name,
        "after": new.name,
        "amended": amended,
        "late": len(late),
        "retained": len(retained),
        "repeated_read": any(
            (c["task"], c["text"]) in previous for c in calls if c["source"] in later
        ),
        "reads": len(calls),
        "requests": len(seen),
        "reason": result.reason,
        "verified": result.reason == "VERIFIED",
    }, accepted


async def audit(create):
    manifest, cases, tasks = prepare()
    # Keep the exact live source pinned across a post-run formatting pass.
    runner = "eval/asynctool_revision.py"
    replay_digest = manifest["sources"][runner]
    archive = REPORT / "collector-v1.py.gz"
    if archive.exists():
        manifest["sources"][runner] = sha256(
            gzip.decompress(archive.read_bytes())
        ).hexdigest()
    seal(REPORT / "manifest.json", manifest)
    path = REPORT / "sessions.jsonl.gz"
    client = Counter()
    groups = {"recompute": [], "reuse": []}
    initial = {}
    same_first_output = 0
    with gzip.open(path) as f:
        for job, row in zip(manifest["jobs"], map(load_object, f), strict=True):
            if (
                job != row["names"]
                or row["case"] != job["before"]
                or row["options"] != manifest["generation"]
                or row["model"] != manifest["model"]
            ):
                raise ValueError("unexpected trial")
            first = row["turns"][0]
            if row["case"] in initial:
                other = initial.pop(row["case"])
                if other["input"] != first["input"]:
                    raise ValueError("different initial prompts")
                same_first_output += other["output"] == first["output"]
            else:
                initial[row["case"]] = first
            for t in row["turns"]:
                usage = t["usage"]
                client.update(
                    requests=1,
                    incomplete=int(not usage),
                    input=usage.get("input_tokens", 0),
                    output=usage.get("output_tokens", 0),
                )
            group = groups["reuse" if job["reuse"] else "recompute"]
            group.append(
                await inspect(
                    row, cases[job["before"]], cases[job["after"]], job["reuse"]
                )
            )
    targets = [tasks[d["after"]] for d, _ in groups["recompute"]]
    report = {
        "official": False,
        "sessions_sha256": checksum(path),
        "manifest_sha256": checksum(REPORT / "manifest.json"),
        "scorer_sha256": checksum(Path(__file__)),
        "replay_sha256": replay_digest,
        "same_first_output": same_first_output,
        "service": service(REPORT, client),
        "controls": controls(targets),
    }
    outcomes = {}
    for arm, group in groups.items():
        grades = upstream(targets, [accepted for _, accepted in group])["tasks"]
        rows = []
        for (detail, _), grade in zip(group, grades, strict=True):
            if grade["id"] != detail["after"]:
                raise ValueError("wrong target")
            passed = bool(grade["acc_final"])
            verified = detail["verified"]
            rows.append(
                dict(
                    detail,
                    upstream=passed,
                    passed=detail["amended"] and verified and passed,
                    false_finish=verified and not passed,
                )
            )
        keys = (
            "amended",
            "late",
            "retained",
            "repeated_read",
            "reads",
            "requests",
            "verified",
            "upstream",
            "passed",
            "false_finish",
        )
        totals = {k: sum(d[k] for d in rows) for k in keys}
        print(arm, totals)
        report[arm] = {"totals": totals, "sessions": rows}
        outcomes[arm] = {d["after"] for d in rows if d["passed"]}
    report["paired"] = {
        "both": len(set.intersection(*outcomes.values())),
        "recompute_only": sorted(outcomes["recompute"] - outcomes["reuse"]),
        "reuse_only": sorted(outcomes["reuse"] - outcomes["recompute"]),
    }
    seal(REPORT / "summary.json", report, create=create)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--create", action="store_true")
    asyncio.run(audit(parser.parse_args().create))
