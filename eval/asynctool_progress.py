"""Paired 2x2 ablation with unchanged AsyncTool amendment and acceptance rules."""

import argparse
import asyncio
import gzip
import json
from pathlib import Path

from agent_02 import record
from architecture_load import transport
from asynctool_revision import prepare as revision_plan
from asynctool_revision import run
from handoff_study import idle_server
from stream_trial import checksum, seal

REPORT = Path("reports/asynctool-progress")
ARMS = ("base", "progress", "dedup", "both")


def flags(arm):
    return {"progress": arm in ("progress", "both"), "dedup": arm in ("dedup", "both")}


def prepare():
    manifest, cases, tasks = revision_plan()
    pairs = [j for j in manifest.pop("jobs") if j["reuse"]]
    manifest["jobs"] = [
        dict(job, arm=ARMS[(i + wave) % len(ARMS)])
        for wave in range(len(ARMS))
        for i, job in enumerate(pairs)
    ]
    manifest["clients"] = len(ARMS)
    for path in (REPORT / "plan.md", Path("eval/asynctool_progress.py")):
        manifest["sources"][str(path)] = checksum(path)
    return manifest, cases, tasks


async def collect(manifest, cases):
    seal(REPORT / "server.json", idle_server(), create=True)
    jobs = manifest["jobs"]
    rows = [None] * len(jobs)

    async def sample(job):
        calls = []

        async def execute(old, model, assignment):
            return await run(
                old,
                cases[assignment["after"]],
                True,
                model,
                calls,
                **flags(assignment["arm"]),
            )

        row = await record(cases[job["before"]], job, transport, execute=execute)
        print(
            job["after"],
            job["arm"],
            row["trace"]["events"][-1]["detail"],
            len(calls),
            flush=True,
        )
        return dict(row, calls=calls)

    async def client(start):
        for i in range(start, len(jobs), manifest["clients"]):
            rows[i] = await sample(jobs[i])

    with gzip.open(REPORT / "sessions.jsonl.gz", "xt") as out:
        await asyncio.gather(*(client(i) for i in range(manifest["clients"])))
        for row in rows:
            print(json.dumps(row), file=out)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--freeze", action="store_true")
    mode.add_argument("--live", action="store_true")
    args = parser.parse_args()
    manifest, cases, _ = prepare()
    seal(REPORT / "manifest.json", manifest, create=args.freeze)
    if args.live:
        asyncio.run(collect(manifest, cases))
