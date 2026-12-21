"""Local Pi SDK sidecar. Schedule opaque read tickets, never evaluate tool arguments."""

import asyncio
import json
import os
import stat
import sys
from contextlib import suppress

from streampilot._json import load_object
from streampilot.agent import (
    AgentRuntime,
    Finish,
    Limits,
    ReadTool,
    Session,
    Text,
    ToolCall,
)

SLOTS = 4
LIMIT = 32


def send(kind, **fields):
    print(json.dumps({"type": kind, **fields}, separators=(",", ":")), flush=True)


async def receive(reader):
    line = await reader.readline()
    if not line:
        return None
    if not line.endswith(b"\n"):
        raise ValueError("truncated control")
    msg = load_object(line)
    if type(msg.get("turn")) is not int:
        raise ValueError("turn required")
    return msg


async def batch(reader, turn, *, read_timeout_s=15):
    """One Pi response is one scheduling scope. Pi owns the conversation."""
    proposals = asyncio.Queue()
    pending = {}
    count = 0
    cancelled = False

    async def stream(snapshot):
        if not snapshot.receipts:
            send("inference.dispatch", turn=turn)
            while (ticket := await proposals.get()) is not None:
                yield ToolCall("read", {"ticket": ticket})
            if count:
                return  # The runtime idles until every dispatched read settles.
        # Internal end of a scheduling batch, never an assistant response.
        yield Text("settled")
        yield Finish()

    async def dispatch(call):
        ticket = call.arguments["ticket"]
        pending[ticket] = asyncio.get_running_loop().create_future()
        send("tool.dispatch", turn=turn, id=ticket)
        try:
            await pending[ticket]
        except asyncio.CancelledError:
            # Retiring a Python worker does not stop the read still running in Pi.
            # Fail the whole batch before another ticket can reuse that slot.
            with suppress(RuntimeError):  # the session may already be closing
                runtime.cancel()
            raise
        return ticket

    def verified(snapshot, _):
        completed = {r.value for r in snapshot.receipts if not r.error}
        return len(snapshot.receipts) == count and completed == set(range(1, count + 1))

    runtime = AgentRuntime(
        stream,
        {"read": ReadTool(dispatch, lambda _, c: 1 <= c.arguments["ticket"] <= count)},
        verify=verified,
        concurrency=SLOTS,
        capacity=LIMIT,
        limits=Limits(
            max_requests=2,
            max_tools=LIMIT,
            model_timeout_s=60,
            read_timeout_s=read_timeout_s,
        ),
    )

    async def pump():
        nonlocal count, cancelled
        sealed = False
        remaining = 0
        while not sealed or remaining:
            msg = await receive(reader)
            if not msg or msg["turn"] != turn:
                raise ValueError("missing or stale control")
            if msg == {"type": "seal", "turn": turn} and not sealed:
                sealed = True
                proposals.put_nowait(None)
                continue
            if msg == {"type": "cancel", "turn": turn}:
                cancelled = True
                runtime.cancel()
                return
            if msg.keys() != {"type", "turn", "id"} or type(msg["id"]) is not int:
                raise ValueError("invalid ticket")
            ticket = msg["id"]
            if msg["type"] == "tool.proposed" and not sealed:
                if ticket != count + 1 or ticket > LIMIT:
                    raise ValueError("invalid proposal")
                count += 1
                remaining += 1
                proposals.put_nowait(ticket)
            elif msg["type"] == "tool.completed" and ticket in pending:
                pending.pop(ticket).set_result(None)
                remaining -= 1
            else:
                raise ValueError("unexpected control")

    async with (
        Session(runtime, "Pi read batch", timeout=90) as session,
        asyncio.TaskGroup() as group,
    ):
        pump_task = group.create_task(pump())
        result = await session.result()
        pump_task.cancel()
    if result.status == "CANCELLED" and cancelled:
        send("cancelled", turn=turn)
    elif result.reason == "VERIFIED":
        send("settled", turn=turn, count=count)
    else:
        raise ValueError("batch failed")


async def serve():
    # Node uses Unix socket pairs for child stdio. Other launchers use pipes.
    mode = os.fstat(sys.stdin.fileno()).st_mode
    if not (stat.S_ISFIFO(mode) or stat.S_ISSOCK(mode)):
        raise ValueError("Pi requires piped stdin")
    reader = asyncio.StreamReader(limit=1024)
    transport, _ = await asyncio.get_running_loop().connect_read_pipe(
        lambda: asyncio.StreamReaderProtocol(reader), sys.stdin.buffer
    )
    try:
        send("ready", version=1, slots=SLOTS, limit=LIMIT)
        turn = 0
        while (msg := await receive(reader)) is not None:
            turn += 1
            if msg != {"type": "begin", "turn": turn}:
                raise ValueError("unexpected turn")
            await batch(reader, turn)
    finally:
        transport.close()


if __name__ == "__main__":
    try:
        asyncio.run(serve())
    except (ValueError, ExceptionGroup, BrokenPipeError):
        sys.exit("Pi bridge stopped on invalid input or an unsettled batch")
