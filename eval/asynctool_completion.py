"""Continue archived AsyncTool sessions only after an incomplete finish."""

import argparse
import asyncio
import gzip
import json
from contextlib import aclosing
from pathlib import Path

from agent_02 import fingerprint, record
from architecture_load import transport
from archived_sdk.agent import Incomplete
from asynctool_progress import REPORT as BASE
from asynctool_progress import flags
from asynctool_progress import prepare as progress_plan
from asynctool_revision import run
from handoff_study import idle_server
from stream_trial import checksum, seal

from streampilot._json import load_object

REPORT = Path("reports/asynctool-completion")
PREFIX = BASE / "sessions.jsonl.gz"


def acceptance(active, successful):
    # Study-specific coverage proxy. No reference functions or text matching.
    observed = {task: set() for task in active}
    for call in successful:
        observed[call.arguments["task_id"]].add(call.name)
    missing = tuple(
        f"{task} requires two distinct successful functions"
        for task, names in observed.items()
        if len(names) < 2
    )
    return Incomplete(missing) if missing else True


def prepare():
    plan, cases, tasks = progress_plan()
    plan["clients"] = 1
    plan["baseline_sha256"] = checksum(PREFIX)
    if (
        plan["baseline_sha256"]
        != load_object((BASE / "summary.json").read_bytes())["sessions_sha256"]
    ):
        raise ValueError("unexpected baseline")
    for path in (
        REPORT / "plan.md",
        Path("eval/asynctool_completion.py"),
        Path("eval/asynctool_revision_report.py"),
    ):
        plan["sources"][str(path)] = checksum(path)
    return plan, cases, tasks


def baseline(plan):
    with gzip.open(PREFIX) as f:
        for job, row in zip(plan["jobs"], map(load_object, f), strict=True):
            if (
                row["names"] != job
                or row["case"] != job["before"]
                or row["model"] != plan["model"]
                or row["options"] != plan["generation"]
            ):
                raise ValueError("assignment mismatch")
            yield job, row


async def sample(job, cases, prefix):
    calls = []
    consumed = 0

    async def execute(old, model, assignment):
        async def feed(messages):
            nonlocal consumed
            if consumed < len(prefix):
                turn = prefix[consumed]
                if fingerprint(messages) != turn["input"]:
                    raise ValueError("prefix request changed")
                consumed += 1
                for line in turn["output"].splitlines(keepends=True):
                    yield line
                    for _ in range(4):
                        await asyncio.sleep(0)
            else:
                if consumed == len(prefix) and "finish_feedback" not in load_object(
                    messages[-1]["content"]
                ):
                    raise ValueError("unexpected continuation")
                consumed += 1
                async with aclosing(model(messages)) as stream:
                    async for chunk in stream:
                        yield chunk

        return await run(
            old,
            cases[assignment["after"]],
            True,
            feed,
            calls,
            acceptance=acceptance,
            **flags(assignment["arm"]),
        )

    row = await record(cases[job["before"]], job, transport, execute=execute)
    if consumed != len(prefix) + len(row["turns"]):
        raise ValueError("prefix not consumed")
    return dict(row, calls=calls)


async def collect(plan, cases):
    seal(REPORT / "server.json", idle_server(), create=True)
    with gzip.open(REPORT / "sessions.jsonl.gz", "xt") as out:
        for job, first in baseline(plan):
            row = await sample(job, cases, first["turns"])
            print(json.dumps(row), file=out, flush=True)
            print(
                job["after"],
                job["arm"],
                row["trace"]["events"][-1]["detail"],
                len(row["turns"]),
                flush=True,
            )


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
