"""Real repository navigation with a user edit during a live regression run."""

import argparse
import ast
import asyncio
import json
from dataclasses import asdict
from itertools import permutations
from pathlib import Path
from time import monotonic_ns

import architecture_repo as repo
from agent_02 import fingerprint
from append_cache import boundary
from architecture_load import ENDPOINT
from prefill_cases import encoder
from prefill_live import source_hashes, write
from prefill_probe import BLOCK, config
from sdk_concurrency import Measured
from stream_trial import checksum

from streampilot.agent import (
    Agent,
    Limits,
    ReadTool,
    TaskProgress,
    ToolCall,
    dump_trace,
)
from streampilot.agent.local import options

# Curated symbol -> regression test index, independent of the model.
CASES = {
    "AgentRuntime.revise": "test_t05_t06_edit_invalidates_stubborn_old_stream_and_result",
    "Agent.start": "test_start_is_immediately_controllable_and_sessions_are_independent",
    "AgentRuntime.cancel": "test_cancel_while_backpressured_drains_tasks",
    "Session.amend": "test_amend_preserves_only_user_instructions_across_rapid_changes",
    "AgentRuntime.reply": "test_answer_to_an_explicit_question_preserves_the_question",
    "Session.revise": "test_clarification_is_correlated_and_revision_removes_all_old_context",
}
SCENARIOS = ("steady", "revise", "amend")
ARMS = tuple(permutations("SAF"))
DELAY = 0.8
PARAMS = {
    "open_symbol": (
        "Read implementation and companion source. Returns module and definition line.",
        ("symbol",),
    ),
    "find_tests": (
        "Look up a regression case using the module from open_symbol. Returns file, test and suite.",
        ("symbol", "module"),
    ),
    "read_test": (
        "Read the indexed test file and get the test line.",
        ("file", "test"),
    ),
    "run_check": ("Execute the indexed suite and report status.", ("suite",)),
}


def jobs():
    for i, target in enumerate(CASES):
        for j in range(3):
            scenario = SCENARIOS[(i + j) % 3]
            initial = target if scenario == "steady" else list(CASES)[i - 1]
            for arm in ARMS[(i + SCENARIOS.index(scenario) * 2) % 6]:
                yield {
                    "initial": initial,
                    "target": target,
                    "scenario": scenario,
                    "arm": arm,
                }


def goal(symbol):
    return (
        f"Check regression coverage for {symbol}. Open this symbol, then find its tests "
        "using the returned module. Once indexed, start run_check and read_test together. "
        "Use each tool once. Return only status,definition_line,test_line separated "
        "by commas, for example PASS,27,94."
    )


def edit(job):
    if job["scenario"] == "revise":
        return goal(job["target"])
    return f"Switch the symbol to {job['target']} only. Keep the same checks and output format."


def index(symbol):
    module, line = repo.symbols()[symbol]
    filename = f"test_agent_{Path(module).stem}.py"
    test = CASES[symbol]
    path = Path("tests") / filename
    (test_line,) = [
        n.lineno
        for n in ast.parse(path.read_bytes()).body
        if getattr(n, "name", "") == test
    ]
    companion = "session.py" if module == "runtime.py" else "runtime.py"
    return {
        "open_symbol": {
            "module": module,
            "line": line,
            "source": (repo.SOURCE / module).read_text(),
            "companion": (repo.SOURCE / companion).read_text(),
        },
        "find_tests": {"file": filename, "test": test, "suite": "agent"},
        "read_test": {"line": test_line, "source": path.read_text()},
        "run_check": repo.EXPECTED["tests"],
    }


def answer(data):
    return f"PASS,{data['open_symbol']['line']},{data['read_test']['line']}"


def expected_calls(symbol, data):
    found = data["find_tests"]
    return {
        "open_symbol": {"symbol": symbol},
        "find_tests": {"symbol": symbol, "module": data["open_symbol"]["module"]},
        "read_test": {"file": found["file"], "test": found["test"]},
        "run_check": {"suite": found["suite"]},
    }


def progress(_turn):
    return TaskProgress(tuple(PARAMS), lambda call: call.name)


def tools(job, data, execute):
    def authorize(turn, call):
        symbol = job["initial" if turn.revision == 1 else "target"]
        args = expected_calls(symbol, data[symbol])
        need = {"open_symbol": None, "find_tests": "open_symbol"}.get(
            call.name, "find_tests"
        )
        return call.arguments == args[call.name] and (
            need is None
            or any(
                r.call == ToolCall(need, args[need])
                and r.value == data[symbol][need]
                and not r.error
                for r in turn.receipts
            )
        )

    return {
        name: ReadTool(
            execute,
            authorize,
            description=desc,
            parameters={
                "type": "object",
                "required": list(keys),
                "properties": {k: {"type": "string"} for k in keys},
                "additionalProperties": False,
            },
        )
        for name, (desc, keys) in PARAMS.items()
    }


def accepted(job, data, turn, text):
    symbol = job["target"]
    args = expected_calls(symbol, data[symbol])
    return (
        turn.revision == (1 if job["scenario"] == "steady" else 2)
        and text == answer(data[symbol])
        and len(turn.receipts) == len(args)
        and {
            r.call.name: r.value
            for r in turn.receipts
            if not r.error and r.call.arguments == args.get(r.call.name)
        }
        == data[symbol]
    )


def strict(job, events, text, expected):
    final = 1 if job["scenario"] == "steady" else 2
    return (
        text == expected
        and events[-1].kind == "run.completed"
        and events[-1].revision == final
        and not any(
            e.kind in ("tool.denied", "tool.failed", "tool.duplicate", "tool.timeout")
            for e in events
        )
        and all(
            sorted(
                e.detail for e in events if e.revision == v and e.kind == "tool.started"
            )
            == sorted(PARAMS)
            for v in range(1, final + 1)
        )
        and (
            final == 1
            or any(
                e.kind == "tool.discarded"
                and e.revision == 1
                and e.detail == "REVISION"
                for e in events
            )
        )
    )


async def session(job, encode):
    data = {s: index(s) for s in {job["initial"], job["target"]}}
    calls, local, drafts = [], [], []
    expected = answer(data[job["target"]])
    current = job["initial"]

    def count(messages):
        n = len(encode(messages))
        local.append(n)
        return n

    async def execute(call):
        symbol = current
        record = {
            "id": asyncio.current_task().get_name(),
            "symbol": symbol,
            "call": asdict(call),
            "start": monotonic_ns(),
        }
        calls.append(record)
        try:
            if call.name == "run_check":
                value = await repo.check_repo("tests")
            elif call.name == "find_tests":
                value = data[symbol][call.name]
            else:
                value = (await asyncio.to_thread(index, symbol))[call.name]
            record["value"] = fingerprint(value)
            return value
        except asyncio.CancelledError:
            record["cancelled"] = True
            raise
        finally:
            record["stop"] = monotonic_ns()

    def verify(turn, text):
        drafts.append({"revision": turn.revision, "text": text})
        return accepted(job, data, turn, text)

    arm = job["arm"]
    model = Measured(
        ENDPOINT, block_tokens=BLOCK, local_token_count=count if arm == "F" else None
    )
    agent = Agent(
        model,
        tools(job, data, execute),
        verify=verify,
        progress=progress,
        context_mode="snapshot" if arm == "S" else "append",
        async_prefill=arm == "F",
        limits=Limits(max_requests=10, max_tools=12, read_timeout_s=30),
    )
    active, done = {}, set()
    async with agent.start(goal(current), timeout=90) as run:
        async for event in run.events():
            if event.kind == "question":
                run.cancel()
                break
            if event.revision != 1 or job["scenario"] == "steady":
                continue
            if event.kind == "tool.started":
                active[event.source] = event.detail
            elif event.kind == "tool.completed":
                done.add(active.pop(event.source))
            elif (
                event.kind == "idle.start"
                and "read_test" in done
                and "run_check" in active.values()
            ):
                await asyncio.sleep(DELAY)
                if any(
                    c["call"]["name"] == "run_check" and "stop" not in c for c in calls
                ):
                    current = job["target"]
                    getattr(run, job["scenario"])(edit(job))
        result = await run.result()
    events = result.events
    return {
        "job": job,
        "amend_history": True,
        "calls": calls,
        "drafts": drafts,
        "expected": expected,
        "answer": result.text,
        "passed": strict(job, events, result.text, expected),
        "status": result.status,
        "reason": result.reason,
        "start": events[0].at_ns,
        "stop": events[-1].at_ns,
        "trace": json.loads(dump_trace(result)),
        "turns": model.turns,
        "namespaces": model.namespaces,
        "local": local,
        "remote": model.tokenizations,
        "prefill": asdict(run.prefill_stats),
    }


def sources():
    return source_hashes() | {
        p: checksum(Path(p))
        for p in (
            "eval/sdk_long.py",
            "eval/sdk_concurrency.py",
            "eval/sdk_kv.py",
            "reports/kv-cache/replay.py",
            "reports/sdk-long/plan.md",
        )
    }


async def collect(folder, path, smoke):
    info = config(True)
    encode = encoder(folder)
    plan = list(jobs())
    if smoke:
        plan = [plan[0], plan[5], plan[6]]
    before = boundary()
    with path.open("x") as out:
        write(
            out,
            {
                **info,
                "jobs": plan,
                "first": before,
                "sources": sources(),
                "options": options(),
            },
        )
        for i, job in enumerate(plan, 1):
            row = await session(job, encode)
            p = row["prefill"]
            after = boundary(
                None
                if p["cancelled"] or p["failed"]
                else before["requests"] + len(row["turns"]) + p["completed"]
            )
            write(out, row | {"after": after})
            print(
                i,
                job["scenario"],
                job["arm"],
                job["target"],
                row["passed"],
                row["reason"],
                len(row["turns"]),
                len(row["calls"]),
                round((row["stop"] - row["start"]) / 1e6),
                p["completed"],
                p["cancelled"],
                int(
                    after["prefix_cache_hits_total"] - before["prefix_cache_hits_total"]
                ),
                flush=True,
            )
            before = after


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--smoke", action="store_true")
    args = parser.parse_args()
    asyncio.run(collect(args.folder, args.output, args.smoke))
