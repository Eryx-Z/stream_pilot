"""Run a paired repository workload using the existing M6 recorder and oracle."""

import argparse
import asyncio
import gzip
import json
from itertools import permutations
from pathlib import Path
from unittest.mock import patch

import architecture_repo as repo
from handoff_study import idle_server
from stream_trial import checksum, seal

from streampilot.agent import Agent
from streampilot.scheduling import adaptive_start

ROOT = Path("reports/adaptive")
SCHEDULES = ("wait", "fixed", "adaptive")


def plan():
    manifest = repo.manifest()
    names = list(dict.fromkeys(j["symbol"] for j in manifest["jobs"]))[:12]
    orders = list(permutations(SCHEDULES))
    jobs = []
    for i, name in enumerate(names):
        checks = ("tests", "lint") if i % 2 else ("lint", "tests")
        for check in checks:
            order = orders[(i + (3 if check == "tests" else 0)) % 6]
            for schedule in order:
                jobs.append(
                    {
                        "symbol": name,
                        "check": check,
                        "check_first": (i % 4 < 2),
                        "policy": "C" if schedule == "wait" else "D",
                        "schedule": schedule,
                    }
                )
    manifest["jobs"] = jobs
    for path in [
        ROOT / "plan.md",
        Path("eval/adaptive_study.py"),
        Path("eval/handoff_study.py"),
    ]:
        manifest["sources"][str(path)] = checksum(path)
    return manifest


async def run_adaptive(policy, message, model, tools, *, verify, partial_grace_s):
    if policy != "D":
        raise ValueError("expected a partial scheduler")
    agent = Agent(
        model,
        tools,
        verify=verify,
        limits=repo.LIMITS,
        concurrency=repo.SLOTS,
        partial_grace_s=partial_grace_s,
    )
    async with adaptive_start(agent, message, timeout=repo.TIMEOUT) as session:
        async for event in session.events():
            if event.kind == "question":
                session.cancel()
                break
        return await session.result()


async def live(jobs):
    server = idle_server()
    seal(ROOT / "server.json", server, create=True)
    with gzip.open(ROOT / "sessions.jsonl.gz", "xt", encoding="utf8") as out:
        for i, job in enumerate(jobs):
            # The historical recorder has a module-level driver. Change only
            # that dependency in this single-client collector, never the tools.
            if job["schedule"] == "adaptive":
                with patch.object(repo, "run_policy", run_adaptive):
                    row = await repo.measure(job, repo.transport)
            else:
                row = await repo.measure(job, repo.transport)
            print(
                json.dumps(row, allow_nan=False, ensure_ascii=False),
                file=out,
                flush=True,
            )
            end = row["trace"]["events"][-1]
            print(
                i + 1,
                job["check"],
                job["schedule"],
                end["detail"],
                len(row["turns"]),
                flush=True,
            )
    if idle_server() != server:
        raise ValueError("changed service")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--freeze", action="store_true")
    mode.add_argument("--live", action="store_true")
    args = parser.parse_args()
    manifest = plan()
    seal(ROOT / "manifest.json", manifest, create=args.freeze)
    if args.live:
        asyncio.run(live(manifest["jobs"]))
