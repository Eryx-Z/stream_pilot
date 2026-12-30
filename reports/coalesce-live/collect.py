"""Measure the public SDK with a balanced order of six scheduling options."""

import argparse
import asyncio
import hashlib
import json
import platform
import sys
from contextlib import aclosing
from importlib.util import find_spec
from pathlib import Path
from time import perf_counter

from streampilot import Agent, Limits, VllmChat
from streampilot.agent import dump_trace, replay_trace

# Reuse the read-only application and its verifier from the earlier SDK run.
ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT.parent / "partial-reads-live"))
from run import DIST, FILES, application, check_package, millis

SYMBOLS = ("Agent", "Session", "NativeProtocol", "Limits", "ReadTool", "ToolCall")
DELAYS = ((0, 0), (8, 8), (16, 16), (360, 1000), (900, 1000))
MODES = (None, 0, 2, 5, 10, 20)


def plan():
    # For each setting, each option occupies each position once and follows
    # every other option once across the six inputs (Williams design).
    for i, symbol in enumerate(SYMBOLS):
        for j in range(len(DELAYS)):
            k = (i + j) % len(DELAYS)
            for offset in (0, 1, 5, 2, 4, 3):
                yield symbol, *DELAYS[k], MODES[(i + k + offset) % len(MODES)]


async def run(url, symbol, check_ms, line_ms, window):
    tools, goal, verify = application(symbol, check_ms, line_ms, True)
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

    agent = Agent(
        model,
        tools,
        verify=verify,
        partial_reads=window is not None,
        coalesce_ms=window or 0,
        limits=Limits(max_requests=7, max_tools=8),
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
        "goal": goal,
        "need_line": True,
        "check_ms": check_ms,
        "line_ms": line_ms,
        "partial_reads": window is not None,
        "coalesce_ms": window or 0,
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
    parser.add_argument("--url", default="http://127.0.0.1:18087/v1")
    args = parser.parse_args()
    absent = [
        name
        for name in ("streampilot_benchmarks", "eval", "pytest")
        if find_spec(name) is None
    ]
    assert len(absent) == 3 and check_package() == "OK"
    with (ROOT / "environment.json").open("x") as f:
        json.dump(
            {
                "python": platform.python_version(),
                "sdk": DIST.version,
                "absent": absent,
                "scripts_sha256": {
                    p.name: hashlib.sha256(p.read_bytes()).hexdigest()
                    for p in (
                        Path(__file__),
                        ROOT.parent / "partial-reads-live" / "run.py",
                    )
                },
                "sources_sha256": {
                    str(p): hashlib.sha256(p.read_binary()).hexdigest() for p in FILES
                },
            },
            f,
            indent=2,
        )
        print(file=f)
    for name, jobs in (("warmup", [("Agent", 0, 0, 5)]), ("sessions", plan())):
        with (ROOT / f"{name}.jsonl").open("x") as out:
            for n, job in enumerate(jobs, 1):
                r = await run(args.url, *job)
                print(
                    json.dumps(r, ensure_ascii=False, separators=(",", ":")),
                    file=out,
                    flush=True,
                )
                print(
                    name,
                    n,
                    job,
                    r["model"],
                    r["reason"],
                    r["wall_ms"],
                    len(r["requests"]),
                    flush=True,
                )


if __name__ == "__main__":
    asyncio.run(main())
