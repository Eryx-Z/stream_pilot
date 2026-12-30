"""Collect four SDK schedules against a loopback vLLM without an evaluation package."""

import argparse
import ast
import asyncio
import hashlib
import json
import platform
import sys
from contextlib import aclosing
from dataclasses import replace
from importlib.util import find_spec
from pathlib import Path
from time import perf_counter

from streampilot import Agent, Limits, VllmChat, read_tool
from streampilot.agent import dump_trace, replay_trace

ROOT = Path(__file__).resolve().parent
BASE = ROOT.parent / "partial-reads-live"
sys.path[:0] = [str(ROOT), str(BASE)]
from design import CASES, plan
from run import DIST, FILES, application, check_package, floor, millis, schema, source


def task(symbol, case):
    tools, goal, verify = application(
        symbol, case.check_ms, case.line_ms, case.branch != "none"
    )
    if case.branch in ("none", "A"):
        return tools, goal, verify

    # Extend the same source inspection app with either a second independent
    # lookup or a further read consuming the line lookup's cursor.
    entry = source(symbol)
    path = DIST.locate_file(entry["path"])

    def class_node():
        return next(
            n
            for n in ast.parse(path.read_text()).body
            if isinstance(n, ast.ClassDef) and n.name == symbol
        )

    package = case.branch == "B"
    parent = "package_check" if package else "class_line"
    child = "package_count" if package else "class_end"
    original = tools[parent]
    key = "status" if package else "line"
    desc = (
        "Verify package files. Returns status and ticket for package_count."
        if package
        else "Look up the class definition using the ref from locate_export. Returns line and ticket for class_end."
    )

    def with_ticket(value):
        data = (DIST.version if package else entry["ref"]) + str(value)
        return {key: value, "ticket": hashlib.sha256(data.encode()).hexdigest()[:8]}

    async def lookup(call):
        return with_ticket(await original.execute(call))

    def inspect_extra():
        if package:
            return sum(f.locate().is_file() for f in FILES)
        return class_node().end_lineno

    async def extra(ticket):
        return await floor(case.extra_ms, inspect_extra)

    def authorized(turn, call):
        return any(
            r.call.name == parent
            and not r.error
            and call.arguments == {"ticket": r.value["ticket"]}
            for r in turn.receipts
        )

    tools[parent] = replace(original, execute=lookup, description=desc)
    tools[child] = read_tool(
        extra,
        description=(
            "Count the verified Python files using the ticket from package_check."
            if package
            else "Read the last line number of the class using the ticket from class_line."
        ),
        parameters=schema(ticket=f"Exact ticket from {parent}"),
        authorize=authorized,
    )
    extra_name = "校验的 Python 文件总数" if package else "该类定义的最后一行行号"
    goal = (
        f"请核查本机安装的 streampilot 包。找出公开类 {symbol} 的相对文件路径和 class 定义行号，"
        f"检查整个包的完整性，并查出{extra_name}。"
        f"只输出一行，格式为 <路径>:<行号> <完整性状态> <{extra_name}>。"
    )
    line = class_node().lineno
    value = len(FILES) if package else class_node().end_lineno
    required = {
        "locate_export": entry,
        "package_check": with_ticket("OK") if package else "OK",
        "class_line": line if package else with_ticket(line),
        child: value,
    }

    def complete(turn, text):
        facts = {r.call.name: r.value for r in turn.receipts if not r.error}
        return (
            facts == required and text.strip() == f"{entry['path']}:{line} OK {value}"
        )

    return tools, goal, complete


async def run(url, symbol, case, mode):
    tools, goal, verify = task(symbol, case)
    chat = VllmChat(url)
    requests = []

    async def model(messages):
        counts, chunks = {}, []
        request = {
            "start_ms": millis(perf_counter() - start),
            "counts": counts,
            "prompt_sha256": hashlib.sha256(
                json.dumps(messages, ensure_ascii=False).encode()
            ).hexdigest(),
        }
        requests.append(request)
        before = perf_counter()
        try:
            async with aclosing(chat(messages, counts=counts)) as stream:
                async for text in stream:
                    if not chunks:
                        request["ttft_ms"] = millis(perf_counter() - before)
                    chunks.append(text)
                    yield text
        finally:
            request.update(
                output="".join(chunks), duration_ms=millis(perf_counter() - before)
            )

    options = {
        "partial_reads": mode != "batch",
        "coalesce_ms": 20 if mode in ("fixed", "adaptive") else 0,
        "adaptive_coalesce": mode == "adaptive",
    }
    agent = Agent(
        model,
        tools,
        verify=verify,
        limits=Limits(max_requests=9, max_tools=10),
        **options,
    )
    start = perf_counter()
    async with agent.start(goal, timeout=45) as session:
        async for event in session.events():
            if event.kind == "question":
                session.cancel()
        result = await session.result()
    wall = millis(perf_counter() - start)
    raw = dump_trace(result)
    replay_trace(raw)
    return {
        "model": chat.model,
        "symbol": symbol,
        "mode": mode,
        **case._asdict(),
        **options,
        "goal": goal,
        "status": result.status,
        "reason": result.reason,
        "text": result.text,
        "wall_ms": wall,
        "requests": requests,
        "receipts": [
            {
                "id": r.call_id,
                "name": r.call.name,
                "arguments": r.call.arguments,
                "value": r.value,
                "error": r.error,
            }
            for r in result.receipts
        ],
        "trace": json.loads(raw),
    }


async def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", default="http://127.0.0.1:18088/v1")
    args = parser.parse_args()
    absent = ["streampilot_benchmarks", "eval", "pytest", "fastapi"]
    assert all(find_spec(name) is None for name in absent) and check_package() == "OK"
    with (ROOT / "environment.json").open("x") as f:
        json.dump(
            {
                "python": platform.python_version(),
                "sdk": DIST.version,
                "absent": absent,
                "scripts_sha256": {
                    p.name: hashlib.sha256(p.read_bytes()).hexdigest()
                    for p in (Path(__file__), ROOT / "design.py", BASE / "run.py")
                },
                "sources_sha256": {
                    str(p): hashlib.sha256(p.read_binary()).hexdigest() for p in FILES
                },
            },
            f,
            indent=2,
        )
        print(file=f)
    warmup = [("Agent", CASES[0], "adaptive")]
    for name, jobs in (("warmup", warmup), ("sessions", plan())):
        with (ROOT / f"{name}.jsonl").open("x") as f:
            for n, job in enumerate(jobs, 1):
                r = await run(args.url, *job)
                print(
                    json.dumps(r, ensure_ascii=False, separators=(",", ":")),
                    file=f,
                    flush=True,
                )
                print(
                    name,
                    n,
                    r["symbol"],
                    r["scenario"],
                    r["mode"],
                    r["reason"],
                    r["wall_ms"],
                    len(r["requests"]),
                    r["trace"]["format"],
                    flush=True,
                )


if __name__ == "__main__":
    asyncio.run(main())
