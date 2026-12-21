"""One interactive client, two real repository checks, three unmodified schedulers."""

import argparse
import ast
import asyncio
import json
import os
import sys
from collections import defaultdict
from contextlib import aclosing
from dataclasses import asdict
from itertools import permutations
from pathlib import Path
from random import Random
from tempfile import TemporaryDirectory
from time import monotonic_ns
from types import SimpleNamespace
from xml.etree import ElementTree

import agent_02
from architecture import SLOTS, run_policy
from architecture_load import ENDPOINT, transport, transport_failed
from stream_benchmark import LIMITS, TIMEOUT
from stream_trial import checksum, seal, sources

from streampilot._json import load_object
from streampilot.agent import ReadTool, ToolCall
from streampilot.agent.local import options
from streampilot.providers.streaming import QWEN4

SOURCE = Path("src/streampilot/agent")
SEED = 20261221


def definitions(path):
    tree = ast.parse(path.read_bytes())
    for item in tree.body:
        if isinstance(item, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            if item.name.startswith("_"):
                continue
            yield item.name, item.lineno
            if isinstance(item, ast.ClassDef):
                for child in item.body:
                    if isinstance(
                        child, (ast.FunctionDef, ast.AsyncFunctionDef)
                    ) and not child.name.startswith("_"):
                        yield f"{item.name}.{child.name}", child.lineno


def symbols():
    table = defaultdict(list)
    for path in sorted(SOURCE.glob("*.py")):
        for name, line in definitions(path):
            table[name].append((path.name, line))
    return {k: v[0] for k, v in table.items() if len(v) == 1}


def assignments():
    rng = Random(SEED)
    chosen = rng.sample(sorted(symbols()), 48)
    jobs = []
    # Cross all permutations with both mention and check orders, twice.
    orders = list(permutations("BCD"))
    counterbalance = rng.sample(range(24), 24) + rng.sample(range(24), 24)
    for i, name in zip(counterbalance, chosen, strict=True):
        checks = ("tests", "lint") if i % 2 else ("lint", "tests")
        for check in checks:
            offset = 0 if check == "tests" else 3
            for policy in orders[(i // 4 + offset) % 6]:
                jobs.append(
                    {
                        "symbol": name,
                        "check": check,
                        "check_first": bool(i % 4 < 2),
                        "policy": policy,
                    }
                )
    return jobs


def tools(job, execute):
    symbol = job["symbol"]
    check = job["check"]
    location = ToolCall("locate", {"symbol": symbol})

    def may_read(turn, call):
        return any(
            r.call == location
            and not r.error
            and call == ToolCall("definition", {"symbol": symbol, "file": r.value})
            for r in turn.receipts
        )

    def register(keys, description, authorize):
        return ReadTool(
            execute,
            authorize,
            description=description,
            parameters={
                "type": "object",
                "required": keys,
                "properties": {k: {"type": "string"} for k in keys},
                "additionalProperties": False,
            },
        )

    return {
        "run_check": register(
            ["check"],
            "Run one named repository check (tests or lint). Returns its status.",
            lambda _, c: c == ToolCall("run_check", {"check": check}),
        ),
        "locate": register(
            ["symbol"],
            "Find a Python symbol's source file. Returns the file name.",
            lambda _, c: c == location,
        ),
        "definition": register(
            ["file", "symbol"],
            "Get the line number of a symbol. Supply the filename returned by locate.",
            may_read,
        ),
    }


SUITE = [
    f"tests/test_agent_{name}.py"
    for name in (
        "adapters",
        "chat",
        "jsonl",
        "native_transport",
        "recovery",
        "replace",
        "responses",
        "runtime",
        "session",
        "trace",
        "write",
    )
]
EXPECTED = {
    "lint": {"status": "PASS", "issues": 0},
    "tests": {"status": "PASS", "tests": 414},
}
GRACE_MS = 200


def goal(job):
    clauses = [
        f"run the {job['check']} check",
        f"find the definition line number of {job['symbol']} by calling locate then definition",
    ]
    if not job["check_first"]:
        clauses.reverse()
    return (
        "Please " + " and ".join(clauses) + ". Use each tool once. "
        "Return only the check status and the line number, separated by a comma "
        "without spaces, for example PASS,27."
    )


async def check_repo(check):
    """Run a closed set of local commands. No model value becomes a path or command."""
    with TemporaryDirectory(
        dir="/dev/shm" if Path("/dev/shm").is_dir() else None
    ) as tmp:
        report = Path(tmp, "report.xml")
        if check == "tests":
            cmd = [
                sys.executable,
                "-P",
                "-m",
                "pytest",
                "-q",
                "-p",
                "no:cacheprovider",
                "-p",
                "pytest_asyncio.plugin",
                "--basetemp",
                f"{tmp}/data",
                "--junitxml",
                str(report),
                *SUITE,
            ]
        elif check == "lint":
            cmd = [
                str(Path(sys.executable).with_name("ruff")),
                "check",
                "--no-cache",
                "--output-format=json",
                str(SOURCE),
            ]
        else:
            raise ValueError("unknown repository check")
        proc = await asyncio.create_subprocess_exec(
            *cmd,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            env={
                "PATH": os.defpath,
                "HOME": tmp,
                "TMPDIR": tmp,
                "PYTHONHASHSEED": "10",
                "PYTEST_DISABLE_PLUGIN_AUTOLOAD": "1",
                "PYTHONNOUSERSITE": "1",
                "PYTHONPATH": "src",
                "PYTHONDONTWRITEBYTECODE": "1",
            },
        )
        try:
            out, err = await proc.communicate()
        finally:
            if proc.returncode is None:
                proc.kill()
                await proc.wait()
        if proc.returncode != 0:
            raise RuntimeError(f"{check} failed: {out[-300:]!r} {err[-300:]!r}")
        if check == "lint":
            return {"status": "PASS", "issues": len(json.loads(out))}
        suite = ElementTree.parse(report).find("testsuite")
        if any(int(suite.get(k)) for k in ("errors", "failures", "skipped")):
            raise ValueError("incomplete test suite")
        return {"status": "PASS", "tests": int(suite.get("tests"))}


def locate(symbol):
    return symbols()[symbol][0]


def verified(job, expected, receipts, text):
    file, line = expected
    values = {"run_check": EXPECTED[job["check"]], "locate": file, "definition": line}
    return (
        text == f"PASS,{line}"
        and len(receipts) == 3
        and {r.call.name: r.value for r in receipts if not r.error} == values
    )


async def measure(job, transport):
    symbol = job["symbol"]
    expected = symbols()[symbol]
    wire, calls = [], []

    async def read(call):
        entry = {"name": call.name, "start": monotonic_ns()}
        calls.append(entry)
        if call.name == "run_check":
            value = await check_repo(job["check"])
        elif call.name == "locate":
            value = await asyncio.to_thread(locate, symbol)
        else:
            value = dict(definitions(SOURCE / expected[0]))[symbol]
        entry.update(stop=monotonic_ns(), value=value)
        return value

    async def execute(case, model, job):
        async def observed(messages):
            timing = {"start": monotonic_ns(), "lines": []}
            wire.append(timing)
            try:
                async with aclosing(model(messages)) as stream:
                    async for chunk in stream:
                        if chunk:
                            now = monotonic_ns()
                            timing.setdefault("first", now)
                            timing["last"] = now
                            timing["lines"].extend([now] * chunk.count("\n"))
                        yield chunk
            finally:
                timing["end"] = monotonic_ns()

        result = await run_policy(
            job["policy"],
            goal(job),
            observed,
            tools(job, read),
            verify=lambda turn, text: verified(job, expected, turn.receipts, text),
            partial_grace_s=GRACE_MS / 1000,
        )
        origin = result.events[0].at_ns
        for record in wire + calls:
            for key in ("start", "first", "last", "end", "stop"):
                if key in record:
                    record[key] -= origin
        for timing in wire:
            timing["lines"] = [t - origin for t in timing["lines"]]
        return result

    row = await agent_02.record(
        SimpleNamespace(name=symbol), job, transport, execute=execute
    )
    return {**row, "wire": wire, "calls": calls}


def manifest():
    files = [
        Path("eval") / f"{name}.py"
        for name in (
            "architecture",
            "architecture_repo",
            "architecture_load",
            "vllm_sample",
        )
    ]
    files.extend(
        Path(s)
        for s in [
            *SUITE,
            "pyproject.toml",
            "tests/conftest.py",
            "reports/m6-full/repo-plan.md",
        ]
    )
    files.extend(Path("src/streampilot").rglob("*.py"))
    return {
        "jobs": assignments(),
        "seed": SEED,
        "model": QWEN4,
        "options": options(),
        "partial_grace_ms": GRACE_MS,
        "timeout": TIMEOUT,
        "limits": asdict(LIMITS),
        "slots": SLOTS,
        "clients": 1,
        "backend": ENDPOINT,
        "sources": sources() | {str(p): checksum(p) for p in files},
    }


def committed(path, jobs, stamp):
    previous = 0
    with path.open("rb") as f:
        for i, line in enumerate(f):
            row = load_object(line)
            start, stop = row["load_ns"]
            terminal = row["trace"]["events"][-1]
            if (
                not line.endswith(b"\n")
                or i >= len(jobs)
                or row["index"] != i
                or row["manifest"] != stamp
                or row["names"] != jobs[i]
                or row["case"] != jobs[i]["symbol"]
                or not previous <= start < stop
                or stop - start < terminal["at_ns"]
                or terminal["kind"]
                not in ("run.blocked", "run.completed", "run.cancelled")
            ):
                raise ValueError(f"invalid session at {i}")
            previous = stop
            yield row


async def collect(folder, resume):
    plan = manifest()
    jobs = plan["jobs"]
    if not resume:
        folder.mkdir(parents=True, exist_ok=False)
    path = folder / "manifest.json"
    seal(path, plan, create=not resume)
    stamp = checksum(path)
    journal = folder / "trials.jsonl"
    done = sum(1 for _ in committed(journal, jobs, stamp)) if resume else 0
    with journal.open("ab" if resume else "xb") as out:
        for index, job in enumerate(jobs[done:], done):
            t = monotonic_ns()
            row = await measure(job, transport)
            row.update(index=index, manifest=stamp, load_ns=[t, monotonic_ns()])
            out.write(
                json.dumps(row, separators=(",", ":"), allow_nan=False).encode() + b"\n"
            )
            out.flush()
            os.fsync(out.fileno())
            print(
                index + 1,
                len(jobs),
                job["symbol"],
                job["check"],
                job["policy"],
                row["trace"]["events"][-1]["detail"],
                flush=True,
            )
            if transport_failed(row):
                raise RuntimeError("interrupted request recorded, collection paused")


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    cli.add_argument("--live", action="store_true", required=True)
    cli.add_argument("--root", required=True, type=Path)
    cli.add_argument("--resume", action="store_true")
    args = cli.parse_args()
    asyncio.run(collect(args.root, args.resume))
