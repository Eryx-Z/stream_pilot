"""Measure how a batch of reads delays an edit in another local Agent session."""

import argparse
import asyncio
import json
import platform
import tracemalloc
from statistics import median

from streampilot import Agent, Finish, ProposalProtocol, ReadTool, Text, ToolCall

FIRST = 20
FOLLOW_UP = 4
DELAY_MS = 5


async def trial(payload, protocol="proposal"):
    loop = asyncio.get_running_loop()
    ready = asyncio.Event()
    delay_ms = timer = None

    async def wait_for_edit(turn):
        if turn.revision == 1:
            ready.set()
            await asyncio.Event().wait()  # Interrupted by amend().
        yield Text(turn.messages[-1])
        yield Finish()

    def amend(due):
        nonlocal delay_ms
        delay_ms = max(0, loop.time() - due) * 1000
        editing.amend("edited")

    def next_batch(count):
        nonlocal timer
        if count == 0:
            return "seed", FIRST
        if count == FIRST:
            due = loop.time() + DELAY_MS / 1000
            timer = loop.call_at(due, amend, due)
            return "use", FOLLOW_UP
        if count != FIRST + FOLLOW_UP:
            raise RuntimeError("unexpected receipt count")

    async def load(turn):
        if batch := next_batch(len(turn.receipts)):
            name, size = batch
            for i in range(size):
                yield ToolCall(name, {"i": i})
        else:
            yield Text("done")
            yield Finish()

    async def chat(messages):
        # The prompt contains one goal followed exclusively by receipt lines.
        # Count them without deserializing a second copy of every result.
        if batch := next_batch(messages[1]["content"].count("\n")):
            name, size = batch
            for i in range(size):
                yield (
                    json.dumps(
                        {"type": "TOOL_CALL", "name": name, "arguments": {"i": i}}
                    )
                    + "\n"
                )
        else:
            yield '{"type":"TEXT","text":"done"}\n{"type":"FINISH"}'

    async def read(call):
        return payload if call.name == "seed" else 1

    tools = {k: ReadTool(read, lambda *_: True) for k in ("seed", "use")}
    if protocol == "jsonl":
        busy = Agent(chat, tools, verify=lambda *_: True)
    else:
        busy = Agent(load, tools, protocol=ProposalProtocol(), verify=lambda *_: True)
    other = Agent(
        wait_for_edit, {}, protocol=ProposalProtocol(), verify=lambda *_: True
    )
    async with asyncio.timeout(60), other.start("original") as editing:
        await ready.wait()
        try:
            started = loop.time()
            async with busy.start("load") as running:
                result = await running.result()
            elapsed_ms = (loop.time() - started) * 1000
            if (
                result.text != "done"
                or len(result.receipts) != FIRST + FOLLOW_UP
                or any(r.error for r in result.receipts)
            ):
                raise RuntimeError(f"incomplete read batch: {result.reason}")
            edited = await editing.result()
            if delay_ms is None or edited.revision != 2 or edited.text != "edited":
                raise RuntimeError(f"missing amendment: {edited.reason}")
        finally:
            if timer is not None:
                timer.cancel()
    return delay_ms, elapsed_ms


async def measure(size, runs, protocol="proposal"):
    array = list(range(size))
    nbytes = len(json.dumps(array).encode())
    # Both the JSON string quotes and the separators in the array count.
    payloads = {"string": "x" * (nbytes - 2), "array": array}
    samples = {kind: [] for kind in payloads}
    for i in range(runs):
        for kind in reversed(payloads) if i % 2 else payloads:
            samples[kind].append(await trial(payloads[kind], protocol))

    rows = []
    for kind, payload in payloads.items():
        # Tracing per-object allocations would distort event-loop measurements.
        tracemalloc.start()
        try:
            await trial(payload, protocol)
            _, peak = tracemalloc.get_traced_memory()
        finally:
            tracemalloc.stop()
        lags, times = zip(*samples[kind])
        elapsed = median(times)
        rows.append(
            {
                "items": size,
                "kind": kind,
                "json_bytes": nbytes,
                "amend_lag_ms": round(median(lags), 3),
                "session_ms": round(elapsed, 3),
                "reads_per_s": round(1000 * (FIRST + FOLLOW_UP) / elapsed, 1),
                "peak_bytes": peak,
            }
        )
    return rows


async def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--runs", type=int, default=9, help="timed runs per case")
    parser.add_argument(
        "--protocol",
        choices=("proposal", "jsonl"),
        default="proposal",
        help="busy session protocol, use jsonl to include prompt serialization",
    )
    args = parser.parse_args()
    if args.runs < 1:
        parser.error("--runs must be positive")
    if tracemalloc.is_tracing():
        parser.error("disable tracemalloc for timing")
    rows = []
    for size in (1000, 5000, 10000):
        rows.extend(await measure(size, args.runs, args.protocol))
    report = {
        "python": platform.python_version(),
        "protocol": args.protocol,
        "runs": args.runs,
        "first": FIRST,
        "follow_up": FOLLOW_UP,
        "delay_ms": DELAY_MS,
        "cases": rows,
    }
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    asyncio.run(main())
