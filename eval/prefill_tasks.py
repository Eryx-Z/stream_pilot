"""Run one live read-only repository task with optional background prefill."""

import asyncio
import json
from dataclasses import asdict
from hashlib import sha256
from time import monotonic_ns

import architecture_repo as repo
from prefill_loop import prefill_start
from stream_trial import checksum

from streampilot.agent import Agent, dump_trace


async def execute(
    symbol: str,
    check_first: bool,
    model,
    warm,
    *,
    include_history=False,
    sdk_options=None,
) -> dict:
    """Time the session, including real pytest and an authorized full file read."""
    # Resolve the workload before timing. Neither the path nor the command
    # depends on text proposed by the model.
    job = {"symbol": symbol, "check": "tests", "check_first": check_first}
    filename, line = repo.symbols()[symbol]
    path = repo.SOURCE / filename
    digest = checksum(path)
    expected = f"PASS,{line}"
    calls = []
    check_end_ns = None

    async def read(call):
        nonlocal check_end_ns
        entry = {
            "name": call.name,
            "arguments": call.arguments,
            "start": monotonic_ns(),
        }
        calls.append(entry)
        try:
            if call.name == "run_check":
                value = await repo.check_repo("tests")
            elif call.name == "locate":
                value = await asyncio.to_thread(repo.locate, symbol)
            elif call.name == "definition":
                source = await asyncio.to_thread(path.read_bytes)
                if sha256(source).hexdigest() != digest:
                    raise ValueError("source changed during the task")
                entry["value"] = {
                    "line": line,
                    "source_sha256": digest,
                    "source_bytes": len(source),
                }
                return {"line": line, "source": source.decode()}
            else:
                raise ValueError("unknown tool")
            entry["value"] = value
            return value
        finally:
            entry["stop"] = monotonic_ns()
            if (
                call.name == "run_check"
                and entry.get("value") == repo.EXPECTED["tests"]
            ):
                check_end_ns = entry["stop"]

    def verified(receipts, text):
        values = {r.call.name: r.value for r in receipts if not r.error}
        return (
            text == expected
            and len(receipts) == 3
            and values.keys() == {"run_check", "locate", "definition"}
            and values["run_check"] == repo.EXPECTED["tests"]
            and values["locate"] == filename
            and values["definition"]["line"] == line
            and sha256(values["definition"]["source"].encode()).hexdigest() == digest
        )

    agent = Agent(
        model,
        repo.tools(job, read),
        verify=lambda turn, text: verified(turn.receipts, text),
        limits=repo.LIMITS,
        concurrency=repo.SLOTS,
        partial_grace_s=repo.GRACE_MS / 1000,
        **(sdk_options or {}),
    )
    async with prefill_start(
        agent,
        repo.goal(job),
        warm,
        timeout=repo.TIMEOUT,
        include_history=include_history,
    ) as session:
        async for event in session.events():
            if event.kind == "question":
                session.cancel()
                break
        result = await session.result()
    start_ns, end_ns = result.events[0].at_ns, result.events[-1].at_ns
    return {
        "case": symbol,
        "check_first": check_first,
        "passed": result.status == "COMPLETED"
        and len(calls) == 3
        and verified(result.receipts, result.text),
        "answer": result.text,
        "expected": expected,
        "start_ns": start_ns,
        "end_ns": end_ns,
        "elapsed_ms": (end_ns - start_ns) / 1e6,
        "check_end_ns": check_end_ns,
        "calls": calls,
        **(
            {"prefill": asdict(session.prefill_stats)}
            if sdk_options is not None
            else {}
        ),
        "trace": json.loads(dump_trace(result)),
    }
