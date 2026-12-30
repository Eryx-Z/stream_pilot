"""Run three schedules on one non-editable SDK install, with no benchmark packages."""

import argparse
import asyncio
import hashlib
import json
import platform
import sys
from contextlib import aclosing
from dataclasses import replace
from datetime import UTC, datetime
from importlib.util import find_spec
from pathlib import Path
from time import perf_counter

from streampilot import Agent, Limits, VllmChat
from streampilot.agent import dump_trace, replay_trace
from streampilot.agent.local import options

HERE = Path(__file__).resolve().parent
OLD = HERE.parent / "adaptive-live"
sys.path[:0] = [str(HERE), str(OLD)]
from collect import DIST, FILES, check_package, floor, millis, source, task
from plan import CASES, SYMBOLS, TESTS, plan, schedule


def sha(blob):
    return hashlib.sha256(blob).hexdigest()


async def regression(tree):
    # No model-supplied path, command or input. Only this fixed suite in a
    # separate Python environment with the identical wheel sources.
    proc = await asyncio.create_subprocess_exec(
        tree / ".qa/bin/python",
        "-I",
        "-B",
        "-m",
        "pytest",
        "-q",
        "-p",
        "no:cacheprovider",
        *(f"tests/{name}.py" for name in TESTS),
        cwd=tree,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.STDOUT,
    )
    try:
        log, _ = await proc.communicate()
    finally:
        if proc.returncode is None:
            proc.kill()
            await proc.wait()
    return (
        "OK"
        if proc.returncode == 0 and b" passed" in log and b" skipped" not in log
        else "FAIL"
    )


def application(tree, symbol, case):
    tools, goal, verify = task(symbol, case)
    if case.locate_ms != 20:

        async def locate(call):
            return await floor(case.locate_ms, source, call.arguments["symbol"])

        tools["locate_export"] = replace(tools["locate_export"], execute=locate)
    if case.group == "pytest":
        assert case.branch in ("A", "C") and not any(case[3:])

        async def run_tests(call):
            return await regression(tree)

        tools["package_check"] = replace(
            tools["package_check"],
            execute=run_tests,
            description="Run the installed SDK regression tests. Returns test status (OK or FAIL).",
        )
        goal = goal.replace("检查整个包的完整性", "检查 SDK 回归测试是否通过").replace(
            "<完整性状态>", "<测试状态>"
        )
        assert "回归测试" in goal and "完整性" not in goal
    return tools, goal, verify


async def run(tree, url, symbol, case, mode):
    tools, goal, verify = application(tree, symbol, case)
    chat = VllmChat(url)
    requests = []

    async def model(messages):
        counts, chunks = {}, []
        request = {
            "start_ms": millis(perf_counter() - start),
            "counts": counts,
            "prompt_sha256": sha(json.dumps(messages, ensure_ascii=False).encode()),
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
        except Exception as exc:
            request["error"] = type(exc).__name__
            raise
        finally:
            request.update(
                output="".join(chunks), duration_ms=millis(perf_counter() - before)
            )

    agent = Agent(
        model,
        tools,
        verify=verify,
        limits=Limits(max_requests=9, max_tools=10),
        **schedule(mode),
    )
    started = datetime.now(UTC).isoformat()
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
        "started": started,
        "model": chat.model,
        "symbol": symbol,
        "mode": mode,
        **case._asdict(),
        **schedule(mode),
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


def environment(tree):
    absent = ["streampilot_benchmarks", "eval", "pytest", "fastapi"]
    assert all(find_spec(name) is None for name in absent) and check_package() == "OK"
    qa = next((tree / ".qa/lib").glob("python*/site-packages"))
    assert all(f.read_binary() == (qa / str(f)).read_bytes() for f in FILES)
    assert Path(DIST.locate_file("")).resolve().is_relative_to(tree / ".venv")
    scripts = [
        Path(__file__),
        HERE / "plan.py",
        OLD / "design.py",
        OLD / "collect.py",
        OLD.parent / "partial-reads-live/run.py",
    ]
    return {
        "python": platform.python_version(),
        "sdk": DIST.version,
        "absent": absent,
        "inference": options(),
        "sessions": len(list(plan())),
        "scripts_sha256": {
            str(p.relative_to(HERE.parent)): sha(p.read_bytes()) for p in scripts
        },
        "sources_sha256": {str(f): sha(f.read_binary()) for f in FILES},
        "test_sources_sha256": {
            str(p.relative_to(tree)): sha(p.read_bytes())
            for p in [tree / f"tests/{name}.py" for name in TESTS]
            + [tree / "tests/conftest.py", tree / "tests/support/clock.py"]
        },
    }


async def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", default="http://127.0.0.1:18088/v1")
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--check", action="store_true", help="Offline validation only")
    args = parser.parse_args()
    tree = Path(sys.prefix).resolve().parent
    config = environment(tree)
    if args.check:
        for case in CASES:
            for symbol in SYMBOLS:
                application(tree, symbol, case)
        assert await regression(tree) == "OK"
        print(
            len(CASES), "cases", len(SYMBOLS), "symbols", config["sessions"], "sessions"
        )
        return
    args.out.mkdir(parents=True, exist_ok=True)
    path = args.out / "environment.json"
    if path.exists():
        assert json.loads(path.read_text()) == config, "Source or configuration changed"
    else:
        path.write_text(json.dumps(config, indent=2) + "\n")
    for name, jobs in [
        ("warmup", [("Agent", CASES[10], "adaptive")]),
        ("sessions", list(plan())),
    ]:
        path = args.out / f"{name}.jsonl"
        rows = (
            [json.loads(x) for x in path.read_text().splitlines()]
            if path.exists()
            else []
        )
        assert len(rows) <= len(jobs)
        with path.open("a") as log:
            for n, job in enumerate(jobs, 1):
                symbol, case, mode = job
                if n <= len(rows):
                    r = rows[n - 1]
                    assert (r["symbol"], r["scenario"], r["mode"]) == (
                        symbol,
                        case.scenario,
                        mode,
                    )
                    continue
                r = await run(tree, args.url, *job)
                print(
                    json.dumps(r, ensure_ascii=False, separators=(",", ":")),
                    file=log,
                    flush=True,
                )
                print(
                    name,
                    n,
                    symbol,
                    case.scenario,
                    mode,
                    r["reason"],
                    r["wall_ms"],
                    len(r["requests"]),
                    flush=True,
                )


if __name__ == "__main__":
    asyncio.run(main())
