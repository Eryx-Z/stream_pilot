"""Run an in-flight amendment between two existing AsyncTool calculation tasks."""

import argparse
import asyncio
import gzip
import json
from dataclasses import asdict, replace
from itertools import combinations
from pathlib import Path

from agent_02 import record
from architecture_load import transport
from archived_sdk.agent import Agent, ReadTool, TaskProgress
from handoff_study import idle_server
from stream_benchmark import (
    INSTRUCTIONS,
    LIMITS,
    TIMEOUT,
    TOOL_SEED,
    action,
    catalog,
    inputs,
)
from stream_trial import ROOT, calculate, checksum, seal, sources, tool_rng

from streampilot.agent.local import options
from streampilot.asynctool.policy import _invocation
from streampilot.benchmarks import SOURCES
from streampilot.providers.streaming import QWEN4

REPORT = Path("reports/asynctool-revision")


def pairs(public):
    used = set()
    for old, new in combinations((p for p in public if len(p.domains) == 2), 2):
        shared = old.domains.keys() & new.domains.keys()
        if len(shared) == 1 and used.isdisjoint(old.domains | new.domains):
            used.update(old.domains | new.domains)
            yield old, new


def prepare():
    public, raw = inputs(ROOT / "asynctool")
    cases = {p.name: p for p in public}
    tasks = {t["id"]: t for t in raw}
    jobs = []
    for i, (old, new) in enumerate(pairs(public)):
        a, b = (tasks[p.name]["raw_data"] for p in (old, new))
        if len([item for item in a if item in b]) != 1:
            raise ValueError("shared task definition changed")
        for reuse in (True, False) if i % 2 else (False, True):
            jobs.append({"before": old.name, "after": new.name, "reuse": reuse})
    _, revision, _, digest = SOURCES["asynctool"]
    files = [
        REPORT / "plan.md",
        Path("eval/asynctool_revision.py"),
        Path("eval/architecture_load.py"),
    ]
    manifest = {
        "official": False,
        "source": revision,
        "input_sha256": digest,
        "jobs": jobs,
        "model": QWEN4,
        "generation": options(),
        "limits": asdict(LIMITS),
        "timeout": TIMEOUT,
        "rng": tool_rng(),
        "sources": sources() | {str(p): checksum(p) for p in files},
    }
    return manifest, cases, tasks


async def run(
    old, new, reuse, model, calls, *, progress=False, dedup=False, acceptance=None
):
    (keep,) = old.domains.keys() & new.domains.keys()
    (drop,) = old.domains.keys() - new.domains.keys()
    change = f"Cancel task {drop}. Keep {keep} unchanged. The complete updated task list is: {new.goal}"
    docs = {}
    for doc in old.docs + new.docs:
        if docs.setdefault(doc["name"], doc) != doc:
            raise ValueError("ambiguous tool declaration")
    case = replace(
        old, domains=old.domains | new.domains, docs=[docs[k] for k in sorted(docs)]
    )
    held = set()

    async def evaluate(call):
        key = call.arguments["task_id"]
        text = _invocation(action(call))
        source = asyncio.current_task().get_name()
        entry = {"source": source, "task": key, "text": text}
        calls.append(entry)
        value = calculate(case.domains[key], text, TOOL_SEED)
        entry["value"] = value
        if key == drop:
            held.add(source)
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                # Simulate an adapter that returns despite cancellation.
                entry["late"] = True
        return value

    def task_id(call):
        key = call.arguments.get("task_id")
        return key if isinstance(key, str) else None

    def status(turn):
        if turn.revision == 2:
            return TaskProgress(tuple(new.domains), task_id, cancelled=(drop,))
        return None

    def identity(turn, call):
        # Each computation uses a fresh executor with the same dependency and seed.
        key = call.arguments["task_id"]
        return key, f"{case.domains[key]}:{TOOL_SEED}"

    def scoped(tool):
        def grant(turn, call):
            allowed = old.domains if turn.revision == 1 else new.domains
            return tool.authorize(turn, call) and call.arguments["task_id"] in allowed

        def retain(turn, evidence):
            return (
                reuse
                and evidence.origin_revision == 1
                and turn.revision == 2
                and evidence.receipt.call.arguments["task_id"] == keep
            )

        return ReadTool(
            tool.execute,
            grant,
            description=tool.description,
            parameters=tool.parameters,
            reuse=retain,
            deduplicate=identity if dedup else None,
        )

    def declared(turn, text):
        if turn.revision != 2 or text != "ALL COMPLETED":
            return False
        receipts = [*turn.receipts, *(item.receipt for item in turn.retained)]
        successful = [r.call for r in receipts if r.error is None]
        if acceptance is not None:
            return acceptance(tuple(new.domains), successful)
        return {call.arguments["task_id"] for call in successful} == set(new.domains)

    tools = {name: scoped(t) for name, t in catalog(case, evaluate).items()}
    agent = Agent(
        model,
        tools,
        verify=declared,
        progress=status if progress else None,
        instructions=INSTRUCTIONS,
        limits=LIMITS,
        concurrency=4,
        wake_on_partial=False,
    )
    pending = set()
    settled = amended = False
    async with agent.start(old.goal, timeout=TIMEOUT) as session:
        async for event in session.events():
            if event.kind == "question":
                session.cancel()
                break
            if amended:
                continue
            if event.kind == "tool.proposed":
                pending.add(event.source)
            elif event.kind in {
                "tool.completed",
                "tool.failed",
                "tool.denied",
                "tool.duplicate",
                "tool.timeout",
                "tool.discarded",
            }:
                pending.discard(event.source)
            elif event.kind in {"inference.started", "inference.completed"}:
                settled = event.kind == "inference.completed"
            if settled and pending and pending <= held:
                session.amend(change)
                amended = True
        return await session.result()


async def collect(manifest, cases):
    seal(REPORT / "server.json", idle_server(), create=True)
    with gzip.open(REPORT / "sessions.jsonl.gz", "xt") as out:
        for job in manifest["jobs"]:
            calls = []

            async def execute(old, model, assignment, calls=calls):
                return await run(
                    old, cases[assignment["after"]], assignment["reuse"], model, calls
                )

            row = await record(cases[job["before"]], job, transport, execute=execute)
            print(json.dumps(dict(row, calls=calls)), file=out, flush=True)
            print(job, row["trace"]["events"][-1]["detail"], len(calls), flush=True)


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
