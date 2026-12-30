"""One pure SDK application, measured with paired partial_reads settings."""

import argparse
import ast
import asyncio
import base64
import hashlib
import inspect
import json
from contextlib import aclosing
from importlib.metadata import distribution
from importlib.util import find_spec
from pathlib import Path
from time import perf_counter

import streampilot
from streampilot import Agent, Limits, VllmChat, read_tool
from streampilot.agent import dump_trace, replay_trace

DIST = distribution("streampilot")
FILES = [
    f
    for f in DIST.files
    if str(f).startswith("streampilot/") and f.suffix == ".py" and f.hash
]
if not FILES or find_spec("streampilot_benchmarks") is not None:
    raise RuntimeError("Run in an isolated, non-editable SDK installation")


def check_package():
    """Compare installed Python sources to their wheel RECORD digests."""
    for f in FILES:
        digest = hashlib.new(f.hash.mode, f.read_binary()).digest()
        if base64.urlsafe_b64encode(digest).rstrip(b"=").decode() != f.hash.value:
            return "MISMATCH"
    return "OK"


def source(symbol):
    path = Path(inspect.getsourcefile(getattr(streampilot, symbol)))
    rel = str(path.relative_to(DIST.locate_file("")))
    ident = hashlib.sha256(path.read_bytes() + symbol.encode()).hexdigest()[:8]
    return {"path": rel, "ref": ident}


def schema(**fields):
    return {
        "type": "object",
        "properties": {
            k: {"type": "string", "description": v} for k, v in fields.items()
        },
        "additionalProperties": False,
        "required": list(fields),
    }


async def floor(ms, fn, *args):
    started = perf_counter()
    value = await asyncio.to_thread(fn, *args)
    await asyncio.sleep(max(0, ms / 1000 - (perf_counter() - started)))
    return value


def application(symbol, check_ms, line_ms, need_line):
    entry = source(symbol)
    path = DIST.locate_file(entry["path"])

    async def locate_export(symbol):
        return await floor(20, source, symbol)

    async def package_check():
        return await floor(check_ms, check_package)

    def definition():
        return next(
            n.lineno
            for n in ast.parse(path.read_text()).body
            if isinstance(n, ast.ClassDef) and n.name == symbol
        )

    async def class_line(ref):
        return await floor(line_ms, definition)

    def authorize_line(turn, call):
        return any(
            r.call.name == "locate_export"
            and r.error is None
            and call.arguments == {"ref": r.value["ref"]}
            for r in turn.receipts
        )

    tools = {
        "locate_export": read_tool(
            locate_export,
            description="Find a public streampilot class by name. Returns source path and an opaque ref for that definition.",
            parameters=schema(symbol="Public class name"),
            authorize=lambda t, c: c.arguments == {"symbol": symbol},
        ),
        "package_check": read_tool(
            package_check,
            description="Verify installed streampilot source files against package records. Returns integrity status.",
            parameters=schema(),
            authorize=lambda t, c: not c.arguments,
        ),
        "class_line": read_tool(
            class_line,
            description="Read the class definition line number using the ref returned by locate_export.",
            parameters=schema(ref="Exact definition ref"),
            authorize=authorize_line,
        ),
    }
    location = "相对文件路径和 class 定义行号" if need_line else "相对文件路径"
    pattern = "<路径>:<行号>" if need_line else "<路径>"
    goal = (
        f"请核查本机安装的 streampilot 包。找出公开类 {symbol} 的{location}，"
        f"并检查整个包的完整性。只输出一行，格式为 {pattern} <完整性状态>。"
    )

    def verify(turn, text):
        facts = {r.call.name: r.value for r in turn.receipts if not r.error}
        if facts.get("locate_export") != entry or facts.get("package_check") != "OK":
            return False
        if need_line and facts.get("class_line") != definition():
            return False
        suffix = f":{facts['class_line']}" if need_line else ""
        return text.strip() == f"{entry['path']}{suffix} OK"

    return tools, goal, verify


def millis(seconds):
    return round(seconds * 1000, 3)


async def run(url, symbol, check_ms, line_ms, need_line, enabled):
    tools, goal, verify = application(symbol, check_ms, line_ms, need_line)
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
        partial_reads=enabled,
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
        "need_line": need_line,
        "check_ms": check_ms,
        "line_ms": line_ms,
        "partial_reads": enabled,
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
    parser.add_argument("output", type=Path)
    parser.add_argument("--url", default="http://127.0.0.1:18086/v1")
    parser.add_argument("--symbols", nargs="+", default=["Agent"])
    parser.add_argument(
        "--settings",
        nargs="+",
        default=["3000/1000"],
        help="Package check / definition latency floors (ms), use - for path only",
    )
    args = parser.parse_args()
    print("SDK", DIST.version, len(FILES), "sources,", check_package())
    with args.output.open("x") as out:
        for i, symbol in enumerate(args.symbols):
            for j in range(len(args.settings)):
                k = (j + i) % len(args.settings)
                check, line = args.settings[k].split("/")
                first = bool((i + k) % 2)
                for enabled in (first, not first):
                    run_data = await run(
                        args.url,
                        symbol,
                        int(check),
                        int(line) if line != "-" else 0,
                        line != "-",
                        enabled,
                    )
                    print(
                        json.dumps(run_data, ensure_ascii=False, separators=(",", ":")),
                        file=out,
                        flush=True,
                    )
                    print(
                        symbol,
                        args.settings[k],
                        enabled,
                        run_data["reason"],
                        run_data["wall_ms"],
                        [
                            (
                                r["duration_ms"],
                                r["counts"].get("total_tokens"),
                                r["output"][:75],
                            )
                            for r in run_data["requests"]
                        ],
                        flush=True,
                    )


if __name__ == "__main__":
    asyncio.run(main())
