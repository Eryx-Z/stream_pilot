"""E1 protocol pilot. No model connection unless --live LOOPBACK_URL is supplied."""

import argparse
import asyncio
import gzip
import json
import os
from collections import Counter
from concurrent.futures import ProcessPoolExecutor
from contextlib import aclosing
from dataclasses import asdict
from functools import cache, partial
from pathlib import Path
from statistics import fmean

from agent_02 import fingerprint
from architecture import SLOTS, run_policy
from architecture_plan import DEFAULT, cohort, design, selected
from architecture_trial import declared
from stream_audit import upstream_miss
from stream_benchmark import LIMITS, TOOL_SEED, action, catalog, inputs
from stream_score import adjudicate, upstream
from stream_trial import ROOT, calculate, checksum, seal, sources, tool_rng

from streampilot._json import load_object
from streampilot.agent import (
    Agent,
    JsonlProtocol,
    NativeProtocol,
    Receipt,
    ToolCall,
    Turn,
    dump_trace,
    local,
    replay_trace,
)
from streampilot.agent.protocol import checked
from streampilot.asynctool.policy import _invocation
from streampilot.providers.streaming import loopback, valid_usage

ARMS = ("JSONL", "Message", "Finish")
INSTRUCTIONS = """Perform each task using the supplied functions, including intermediate steps.
Use arguments {"task_id":"the task id","params":{"parameter name":"value"}}.
Use the exact parameter names and types. Make independent calls together
in the same turn. Use receipts for dependent steps on later turns.
Finish with text ALL COMPLETED once all tasks have been performed. No other answer."""


def rotation(blocks):
    size = len(ARMS)
    return [
        (wave, b["case"], ARMS[(i + (-wave if (i // size) % 2 else wave)) % size])
        for wave in range(size)
        for i, b in enumerate(blocks)
    ]


def protocol(arm):
    if arm not in ARMS:
        raise ValueError("unknown protocol arm")
    if arm == "JSONL":
        return JsonlProtocol()
    return NativeProtocol(
        question_tool=None, finish_tool="finish" if arm == "Finish" else None
    )


async def trial(case, arm, send, compute):
    """Keep typed tool arguments, never private assistant text or reasoning."""
    turns, calls = [], []

    async def model(request):
        record = {"input": fingerprint(request), "usage": {}}
        turns.append(record)
        try:
            async with aclosing(send(request, counts=record["usage"])) as stream:
                async for chunk in stream:
                    yield chunk
        except Exception as exc:
            record["transport_error"] = type(exc).__name__
            raise

    async def read(call):
        record = {"call": asdict(call)}
        calls.append(record)
        task = call.arguments["task_id"]
        record["value"] = await compute(
            case.domains[task], _invocation(action(call)), TOOL_SEED
        )
        return record["value"]

    exact = None

    def verify(turn, text):
        nonlocal exact
        exact = text == "ALL COMPLETED"
        return declared(case, turn.receipts, text)

    result = await run_policy(
        "C",
        case.goal,
        model,
        catalog(case, read),
        verify=verify,
        instructions=INSTRUCTIONS,
        protocol=protocol(arm),
    )
    return {
        "arm": arm,
        "case": case.name,
        "turns": turns,
        "calls": calls,
        "exact": exact,
        "denied": {
            r.call_id: asdict(r.call) for r in result.receipts if r.error == "DENIED"
        },
        "trace": json.loads(dump_trace(result)),
    }


def denial(case, tools, call):
    """Describe an observed refusal. Does not participate in authorization."""
    if call.name not in tools:
        return "unknown_tool"
    if "params" not in call.arguments:
        return "missing_params"
    try:
        item = action(call)
    except ValueError:
        return "invalid_shape"
    if item["id"] not in case.domains:
        return "unknown_id"
    schema = tools[call.name].parameters["properties"]
    if item["id"] not in schema["task_id"]["enum"]:
        return "wrong_family"
    if not schema["params"]["properties"] and item["params"]:
        return "extra_params"
    raise ValueError("unexplained denial")


async def inspect(case, row, recompute):
    """Rebuild policy C inputs from receipt arrival order. Never execute archive text."""
    events = replay_trace(json.dumps(row["trace"]))
    starts = [e.source for e in events if e.kind == "inference.started"]
    reads = [e.source for e in events if e.kind == "tool.started"]
    denied = {e.source for e in events if e.kind == "tool.denied"}
    turns = dict(zip(starts, row["turns"], strict=True))
    records = dict(zip(reads, row["calls"], strict=True))
    counts = Counter(e.kind for e in events)
    if (
        row["case"] != case.name
        or denied != row["denied"].keys()
        or not 1 <= len(starts) <= LIMITS.max_requests
        or counts["tool.proposed"] > LIMITS.max_tools
    ):
        raise ValueError("invalid trial")
    tools = catalog(case, None)
    accepted, receipts, reasons = [], [], Counter()
    calls, pending = {}, set()

    async def check_input(request):
        if fingerprint(request) != record["input"]:
            raise ValueError("changed model input")
        if row["arm"] == "JSONL":
            yield "\n"
        else:
            yield {
                "type": "response.completed",
                "response": {"status": "completed", "output": []},
            }

    generate = Agent(
        check_input,
        tools,
        verify=None,
        protocol=protocol(row["arm"]),
        instructions=INSTRUCTIONS,
    ).adapter()
    for event in events:
        kind, source = event.kind, event.source
        if event.revision != 1 or kind.startswith(("write.", "evidence.")):
            raise ValueError("unexpected control")
        if kind == "inference.started":
            if pending:
                raise ValueError("pending call in policy C")
            record = turns[source]
            if record["usage"] and not valid_usage(record["usage"]):
                raise ValueError("invalid token usage")
            turn = Turn(
                1, source, int(event.detail), (case.goal,), tuple(receipts), (), ()
            )
            async for _ in generate(turn):
                raise ValueError("unexpected replay output")
        elif kind == "inference.completed" and not turns[source]["usage"]:
            raise ValueError("missing token usage")
        elif kind == "tool.proposed":
            pending.add(source)
        elif kind == "tool.started":
            entry = records[source]
            call = calls[source] = checked(ToolCall(**entry["call"]))
            if call.name not in tools or not tools[call.name].authorize(turn, call):
                raise ValueError("unauthorized read")
            task, text = call.arguments["task_id"], _invocation(action(call))
            accepted.append((task, text))
            if "value" in entry and entry["value"] != recompute(
                case.domains[task], text, TOOL_SEED
            ):
                raise ValueError("changed tool result")
        elif kind == "tool.denied":
            pending.remove(source)
            call = checked(ToolCall(**row["denied"][source]))
            if call.name in tools and tools[call.name].authorize(turn, call):
                raise ValueError("spurious denial")
            reasons[denial(case, tools, call)] += 1
            receipts.append(Receipt(source, call, error="DENIED"))
        elif kind in (
            "tool.completed",
            "tool.failed",
            "tool.timeout",
            "tool.discarded",
        ):
            pending.remove(source)
            if kind == "tool.completed":
                receipts.append(
                    Receipt(source, calls[source], records[source]["value"])
                )
            elif kind != "tool.discarded":
                receipts.append(
                    Receipt(source, calls[source], error=kind.split(".")[1].upper())
                )
    end = events[-1]
    if end.kind == "run.completed" and not (
        row["exact"] is True and declared(case, turn.receipts, "ALL COMPLETED")
    ):
        raise ValueError("invalid completion")
    return accepted, reasons


async def collect(path, jobs, cases, url):
    with (
        ProcessPoolExecutor(SLOTS) as pool,
        gzip.open(path, "xt", encoding="utf-8") as out,
    ):
        list(pool.map(abs, range(SLOTS)))

        async def compute(*args):
            return await asyncio.get_running_loop().run_in_executor(
                pool, calculate, *args
            )

        async def run(wave, name, arm):
            send = (
                local.chat_text
                if arm == "JSONL"
                else partial(local.response_events, match_chat_sampling=True)
            )
            transport = partial(send, base_url=url, context_tokens=65536)
            row = await trial(cases[name], arm, transport, compute)
            print(
                wave,
                name,
                arm,
                row["trace"]["events"][-1]["detail"],
                len(row["denied"]),
                flush=True,
            )
            return {"wave": wave, **row}

        for wave in range(len(ARMS)):
            batch = await asyncio.gather(*(run(*job) for job in jobs if job[0] == wave))
            for row in batch:
                # Sorting would silently change nested tool arguments during audit.
                print(json.dumps(row, allow_nan=False, ensure_ascii=False), file=out)
            out.flush()


async def grade(path, cases, jobs, tasks):
    with gzip.open(path, "rb") as stream:
        rows = [load_object(line) for line in stream]
    if [(r["wave"], r["case"], r["arm"]) for r in rows] != jobs:
        raise ValueError("incomplete rotation")
    recompute = cache(calculate)
    results = {}
    for arm in ARMS:
        indexed = {r["case"]: r for r in rows if r["arm"] == arm}
        ordered = [indexed[t["id"]] for t in tasks]
        audited = [await inspect(cases[r["case"]], r, recompute) for r in ordered]
        scores = upstream(tasks, [calls for calls, _ in audited])["tasks"]
        table = results[arm] = {}
        for task, row, (calls, denials), score in zip(
            tasks, ordered, audited, scores, strict=True
        ):
            if not task["id"] == row["case"] == score["id"]:
                raise ValueError("score order mismatch")
            events = row["trace"]["events"]
            ok, cost = adjudicate(events, score["acc_final"])
            usage = Counter()
            for turn in row["turns"]:
                usage.update(turn["usage"])
            table[row["case"]] = dict(
                wave=row["wave"],
                reason=events[-1]["detail"],
                exact=row["exact"],
                upstream=score["acc_final"],
                subtasks=score["subtasks_passed"],
                strict=int(ok),
                miss=upstream_miss(task, calls, score),
                elapsed_s=events[-1]["at_ns"] / 1e9,
                cost_s=cost / 1e9,
                requests=len(row["turns"]),
                reads=len(calls),
                repeated=len(calls) - len(set(calls)),
                denied=denials.total(),
                refusals=denials,
                missing_usage=sum(not t["usage"] for t in row["turns"]),
                **usage,
            )
        totals = {
            k: sum(r.get(k, 0) for r in table.values())
            for k in (
                "upstream",
                "strict",
                "subtasks",
                "requests",
                "reads",
                "repeated",
                "denied",
                "missing_usage",
                "total_tokens",
            )
        }
        print(
            arm,
            totals,
            "mean cost",
            fmean(r["cost_s"] for r in table.values()),
            flush=True,
        )
    return {"sessions_sha256": checksum(path), "scores": results}


async def main():
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--live", metavar="LOOPBACK_URL")
    mode.add_argument(
        "--create", action="store_true", help="score an ungraded complete recording"
    )
    mode.add_argument("--verify", action="store_true")
    parser.add_argument("--root", type=Path, required=True)
    args = parser.parse_args()
    if os.getenv("PYTHONHASHSEED") != "10":
        parser.error("set PYTHONHASHSEED=10")
    public, tasks = inputs(ROOT / "asynctool")
    plan = design(cohort(public), "e1")
    seal(DEFAULT / "e1.json", plan)
    jobs = rotation(plan["blocks"])
    cases = {p.name: p for p in public}
    files = [
        Path("eval") / f"{name}.py"
        for name in (
            "protocol_e1",
            "architecture",
            "architecture_plan",
            "architecture_trial",
            "stream_audit",
        )
    ]
    manifest = {
        "plan_sha256": checksum(DEFAULT / "e1.json"),
        "tool_rng": tool_rng(),
        "jobs": jobs,
        "sources": sources() | {str(p): checksum(p) for p in files},
    }
    live = args.live is not None
    path = args.root / "sessions.jsonl.gz"
    if live:
        url = loopback(args.live)
        args.root.mkdir(parents=True, exist_ok=False)
    seal(args.root / "manifest.json", manifest, create=live)
    if live:
        await collect(path, jobs, cases, url)
    scores = await grade(path, cases, jobs, selected(plan, tasks))
    seal(args.root / "scores.json", scores, create=live or args.create)


if __name__ == "__main__":
    asyncio.run(main())
