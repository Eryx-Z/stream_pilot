"""Paired goal-to-finish read trials. Only --live sends model requests."""

import argparse
import asyncio
import gzip
import json
import random
from contextlib import aclosing
from dataclasses import asdict, replace
from itertools import batched
from pathlib import Path

from agent_02 import fingerprint
from guarded_handoff import build_agent
from handoff_cases import Case, suite
from handoff_study import idle_server
from protocol_e1 import INSTRUCTIONS
from stream_benchmark import LIMITS, TIMEOUT, TOOL_SEED, action, catalog, declared
from stream_trial import checksum, seal, sources
from streampilot_benchmarks.asynctool.policy import _invocation

from streampilot.agent import Agent, dump_trace
from streampilot.agent.local import chat_text, options
from streampilot.providers.streaming import QWEN4

ROOT = Path("reports/references")
ARMS = ("base", "guard", "ref")
WIDTH = 16


def cases():
    tasks = suite()
    rng = random.Random(20261221)
    for i in range(12):
        template = tasks[i % 4]
        name, key = f"Long{i + 1}", f"L{721 + i}"
        value = [f"{rng.randrange(1000000):06}" for _ in range(48)]
        lookup, preview = template.problem.docs
        problem = replace(
            template.problem,
            name=name,
            domains={name: template.kind},
            goal=template.problem.goal.replace(template.problem.name, name).replace(
                template.key, key
            ),
            docs=[
                dict(
                    lookup,
                    description="Look up badge IDs by key. Returns a JSON-encoded array of strings.",
                ),
                preview,
            ],
        )
        tasks.append(Case(problem, template.kind, False, key, value, value))
    return {c.problem.name: c for c in tasks}


def group(case):
    if case.problem.name.startswith("Long"):
        return "encoded"
    return "transform" if case.transform else "direct"


def plan(tasks):
    files = [
        Path(__file__).relative_to(Path.cwd()),
        ROOT / "plan.md",
        *Path("src/streampilot/reads").glob("*.py"),
        *(
            Path("eval") / f"{n}.py"
            for n in (
                "guarded_handoff",
                "handoff_cases",
                "handoff_study",
                "protocol_e1",
                "vllm_sample",
            )
        ),
    ]
    return {
        "model": QWEN4,
        "sampling": options(),
        "limits": asdict(LIMITS),
        "timeout": TIMEOUT,
        "width": WIDTH,
        "sources": sources() | {str(p): checksum(p) for p in files},
        "cases": {k: asdict(v) for k, v in tasks.items()},
        "jobs": [
            [rep, wave, name, ARMS[(i + wave) % 3]]
            for rep in (1, 2)
            for wave in (range(3) if rep == 1 else reversed(range(3)))
            for i, name in enumerate(tasks)
        ],
    }


def encoded(case, value):
    return json.dumps(value) if group(case) == "encoded" else value


def score(case, arm, row):
    # Reuse the original strict oracle. Remove only rejected proposals, which
    # never reached a tool, for the separate recovery-aware measure.
    receipts = row["receipts"]
    denied = {r["call_id"] for r in receipts if r["error"] == "DENIED"}
    calls = [
        {"call": r["call"], "value": r["value"]}
        for r in receipts
        if r["call_id"] not in denied
    ]
    events = [e for e in row["trace"]["events"] if e["source"] not in denied]
    if arm == "base":
        case = replace(case, receipt=encoded(case, case.receipt))
    verified = row["reason"] == "VERIFIED"
    ok = verified and case.correct(
        {"case": row["job"][2], "calls": calls, "trace": {"events": events}}
    )
    return {
        "success": int(ok),
        "strict": int(ok and not denied),
        "false_finish": int(verified and not ok),
        "denied": len(denied),
    }


async def session(case, job, model):
    arm = job[-1]
    problem = case.problem

    async def read(call):
        value = case.calculate(case.kind, _invocation(action(call)), TOOL_SEED)
        if call.name == problem.docs[0]["name"]:
            return encoded(case, value)
        return value

    if arm == "base":
        agent = Agent(
            model,
            catalog(problem, read),
            verify=lambda t, text: declared(problem, t.receipts, text),
            instructions=INSTRUCTIONS,
            limits=LIMITS,
        )
    else:
        agent = build_agent(
            problem,
            model,
            read,
            direct=not case.transform,
            references=arm == "ref",
            encoded_array=group(case) == "encoded",
        )
    async with agent.start(problem.goal, timeout=TIMEOUT) as run:
        async for event in run.events():
            if event.kind == "question":
                run.cancel()
        result = await run.result()
    row = {
        "job": job,
        "reason": result.reason,
        "receipts": [asdict(r) for r in result.receipts],
        "trace": json.loads(dump_trace(result)),
    }
    return row | {"score": score(case, arm, row)}


async def record(case, job):
    turns = []

    async def model(messages):
        turn = {"input": fingerprint(messages), "output": "", "usage": {}, "eos": False}
        turns.append(turn)
        async with aclosing(
            chat_text(
                messages,
                base_url="http://127.0.0.1:18086/v1",
                context_tokens=65536,
                counts=turn["usage"],
            )
        ) as stream:
            async for chunk in stream:
                turn["output"] += chunk
                yield chunk
            turn["eos"] = True

    return await session(case, job, model) | {"turns": turns}


async def live(root, tasks, jobs):
    server = idle_server()
    seal(root / "server.json", server, create=True)
    with gzip.open(root / "sessions.jsonl.gz", "xt", encoding="utf8") as out:
        for wave in batched(jobs, len(tasks)):
            for batch in batched(wave, WIDTH):
                rows = await asyncio.gather(*(record(tasks[j[2]], j) for j in batch))
                for row in rows:
                    print(
                        json.dumps(row, ensure_ascii=False, allow_nan=False), file=out
                    )
                out.flush()
                print(
                    batch[0][:2],
                    len(batch),
                    [r["reason"] for r in rows if r["reason"] != "VERIFIED"],
                    flush=True,
                )
    if idle_server() != server:
        raise ValueError("changed service")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--freeze", action="store_true")
    mode.add_argument("--live", action="store_true")
    parser.add_argument("--root", type=Path, required=True)
    args = parser.parse_args()
    root = args.root
    if args.freeze:
        root.mkdir(parents=True, exist_ok=False)
    tasks = cases()
    manifest = plan(tasks)
    seal(root / "manifest.json", manifest, create=args.freeze)
    if args.live:
        asyncio.run(live(root, tasks, manifest["jobs"]))
