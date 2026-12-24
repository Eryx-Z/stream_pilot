"""Deterministic interleavings of public sessions. No model or network needed."""

import asyncio
from contextlib import AsyncExitStack
from itertools import permutations

from streampilot import (
    Agent,
    Finish,
    ProposalProtocol,
    Text,
    ToolCall,
    read_tool,
)
from streampilot.agent import dump_trace, replay_trace


def agent(model, tool, *, concurrency=4):
    return Agent(
        model,
        {"get": tool},
        protocol=ProposalProtocol(),
        concurrency=concurrency,
        verify=lambda *_: True,
    )


def inspect(result):
    events = replay_trace(dump_trace(result))
    return {
        "status": result.status,
        "revision": result.revision,
        "reads": sum(e.kind == "tool.started" for e in events),
        "discarded": sum(e.kind == "tool.discarded" for e in events),
        "retained": sum(e.kind == "evidence.reused" for e in events),
        "rejected": sum(e.kind == "evidence.rejected" for e in events),
        "receipts": len(result.receipts),
    }


async def interrupt(case):
    started, replanned, returned = (asyncio.Event() for _ in range(3))
    reads, snapshots = [], []

    async def get(key):
        reads.append(key)
        if key == "B":
            return "fresh"
        started.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            if case == "late":
                await replanned.wait()
            returned.set()
            return "obsolete"

    async def model(turn):
        snapshots.append(turn)
        if turn.revision == 1:
            yield ToolCall("get", {"key": "A"})
            yield ToolCall("get", {"key": "queued"})
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                yield ToolCall("get", {"key": "obsolete"})
                yield Text("stale")
                yield Finish()
        elif not turn.receipts:
            replanned.set()
            if case == "late":
                await returned.wait()
            yield ToolCall("get", {"key": "B"})
        else:
            yield Text(turn.receipts[0].value)
            yield Finish()

    worker = agent(model, read_tool(get, authorize=lambda *_: True), concurrency=1)
    async with worker.start("A", timeout=5) as session:
        await started.wait()
        if case == "cancel":
            session.cancel()
        else:
            session.revise("B")
        result = await session.result()
    assert returned.is_set()
    if case == "cancel":
        assert result.status == "CANCELLED" and result.text is None
        assert reads == ["A"] and not result.receipts and len(snapshots) == 1
    else:
        assert result.status == "COMPLETED" and result.text == "fresh"
        assert reads == ["A", "B"] and result.revision == 2
        assert [t.messages for t in snapshots] == [("A",), ("B",), ("B",)]
        assert not snapshots[1].pending and not snapshots[1].receipts
        assert [r.value for r in result.receipts] == ["fresh"]
    assert all(r.value != "obsolete" for t in snapshots for r in t.receipts)
    return {"case": case, "late_value_returned": True, **inspect(result)}


async def ordering(order):
    gates = [asyncio.Event() for _ in order]
    starts, snapshots = [], []

    async def get(key):
        starts.append(key)
        await gates[key].wait()
        return 10 + key

    async def model(turn):
        snapshots.append(turn)
        if not turn.receipts:
            for key in range(len(order)):
                yield ToolCall("get", {"key": key})
        else:
            yield Text("ok")
            yield Finish()

    worker = agent(model, read_tool(get, authorize=lambda *_: True))
    async with worker.start("order", timeout=5) as session:
        started = completed = 0
        async for e in session.events():
            if e.kind == "tool.started":
                started += 1
                if started == len(order):
                    gates[order[0]].set()
            if e.kind == "tool.completed":
                completed += 1
                if completed < len(order):
                    gates[order[completed]].set()
        result = await session.result()
    assert result.text == "ok" and sorted(starts) == [0, 1, 2]
    assert len(snapshots) == 2 and snapshots[1].receipts == result.receipts
    assert [(r.call_id, r.call.arguments["key"], r.value) for r in result.receipts] == [
        (f"m1.t{i + 1}", i, 10 + i) for i in order
    ]
    return {"case": "order", "order": list(order), **inspect(result)}


async def isolation():
    entered, release = asyncio.Event(), asyncio.Event()
    keys = [f"k{i}" for i in range(16)]
    calls = []

    async def get(key):
        calls.append(key)
        if len(calls) == len(keys):
            entered.set()
        await release.wait()
        return key

    async def model(turn):
        if not turn.receipts:
            yield ToolCall("get", {"key": turn.messages[0]})
        else:
            yield Text(turn.receipts[0].value)
            yield Finish()

    worker = agent(model, read_tool(get, authorize=lambda *_: True))
    async with AsyncExitStack() as stack:
        sessions = [
            await stack.enter_async_context(worker.start(k, timeout=5)) for k in keys
        ]
        await entered.wait()
        for session in sessions[::4]:
            session.cancel()
        release.set()
        results = await asyncio.gather(*(s.result() for s in sessions))
    assert sorted(calls) == sorted(keys)
    for i, result in enumerate(results):
        inspect(result)
        if i % 4 == 0:
            assert (
                result.status == "CANCELLED"
                and not result.receipts
                and result.text is None
            )
        else:
            (receipt,) = result.receipts
            assert result.status == "COMPLETED" and receipt.call_id == "m1.t1"
            assert receipt.call.arguments == {"key": keys[i]}
            assert result.text == receipt.value == keys[i]
    return {
        "case": "isolation",
        "sessions": len(keys),
        "cancelled": len(keys[::4]),
        "completed": sum(r.status == "COMPLETED" for r in results),
    }


async def reuse(mode):
    # Only these historical rows require the retired read policy API.
    from archived_sdk.agent import Agent, Finish, ReadTool, Text, ToolCall
    from archived_sdk.sdk import ProposalProtocol

    version = 1
    accessed, inspected, observed = [], [], []

    def grant(turn, _call):
        return turn.revision == 1 or mode != "revoked"

    async def read(_call):
        accessed.append(version)
        return {"version": version}

    def allow(turn, evidence):
        inspected.append((turn.revision, evidence.origin_revision))
        return evidence.receipt.value["version"] == version

    async def model(turn):
        observed.append(turn)
        if turn.revision == 1 and turn.receipts:
            yield Text("?", question=True)
        elif not (turn.retained or turn.receipts) and not (
            turn.revision > 1 and mode == "revoked"
        ):
            yield ToolCall("get")
        else:
            items = [*turn.receipts, *(e.receipt for e in turn.retained)]
            yield Text(str(items[0].value["version"]) if items else "none")
            yield Finish()

    tool = ReadTool(read, grant, reuse=None if mode == "no_policy" else allow)
    legacy = Agent(
        model, {"get": tool}, protocol=ProposalProtocol(), verify=lambda *_: True
    )
    async with legacy.start("A", timeout=5) as session:
        async for event in session.events():
            if event.kind == "question":
                if mode == "changed":
                    version = 2
                if mode == "replace":
                    session.revise("B")
                else:
                    session.amend("B")
                    if mode == "skipped":
                        session.amend("C")
        result = await session.result()
    keep = mode == "unchanged"
    assert result.status == "COMPLETED"
    assert result.text == ("none" if mode == "revoked" else str(version))
    assert result.revision == (3 if mode == "skipped" else 2)
    assert accessed == ([1] if keep or mode == "revoked" else [1, version])
    assert set(inspected) == ({(2, 1)} if mode in ("unchanged", "changed") else set())
    assert len(result.retained) == int(keep)
    assert all(not t.retained for t in observed if t.revision == 1 or not keep)
    if keep:
        assert result.retained[0].origin_revision == 1 and not result.receipts
    return {"case": "reuse", "mode": mode, "versions_read": accessed, **inspect(result)}


async def run_states():
    async with asyncio.timeout(12):
        return [
            *[await interrupt(case) for case in ("revise", "cancel", "late")],
            *[await ordering(order) for order in permutations(range(3))],
            await isolation(),
            *[
                await reuse(mode)
                for mode in (
                    "unchanged",
                    "changed",
                    "revoked",
                    "no_policy",
                    "replace",
                    "skipped",
                )
            ],
        ]
