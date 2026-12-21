"""Produce long, independently verified Agent sessions for the heartbeat evaluation."""

import argparse
import asyncio
import json
from dataclasses import dataclass
from functools import partial
from itertools import pairwise
from pathlib import Path
from random import Random

import agent_02

from streampilot._json import load_object
from streampilot.agent import (
    Agent,
    AgentRuntime,
    Event,
    Finish,
    Limits,
    ReadTool,
    Text,
    ToolCall,
    dump_trace,
    replay_trace,
)
from streampilot.agent.local import chat_text


class Task:
    amend = None  # All inputs are available before the first model turn.

    def __init__(self, family, index):
        self.family = family
        self.name = f"{family}-{index:02}"
        self.tool = ("fetch", "read_λ", "x7")[index % 3]
        rng = Random(self.name)
        keys = [f"K-{n}" for n in rng.sample(range(1000, 9999), 6)]
        self.answer = f"R-{rng.randrange(10000, 99999)}"
        first = keys[0]
        terminal = {"result": self.answer}
        length = 4 + index % 3
        if family == "chain":
            steps = [(a, {"next": b}) for a, b in pairwise(keys[:length])]
            steps.append((keys[length - 1], terminal))
        elif family == "poll":
            steps = [(first, {"pending": True})] * (length - 1) + [(first, terminal)]
        elif family == "retry":
            steps = [(first, None)] * 3 + [(first, terminal)]
        elif family == "mixed":
            steps = [
                (first, None),
                (first, {"next": keys[1]}),
                (keys[1], None),
                (keys[1], {"next": keys[2]}),
                (keys[2], terminal),
            ]
        elif family == "slow":
            steps = [(first, terminal)]
        else:
            raise ValueError(family)
        self.steps = steps
        self.goal = (
            f"Fetch key {first}. Make one request per turn. Follow each next key. "
            "On pending or FAILED, retry the same key on the next turn, up to six times. "
            "Return only the final result string."
            if index % 2 == 0
            else f"从键 {first} 开始读取，每轮只调用一次。收到 next 就读取它指定的键。"
            "遇到 pending 或 FAILED 时，下一轮重新读取同一个键，最多重试六次。"
            "只输出最终的 result 字符串。"
        )


def tasks():
    return [
        Task(f, i)
        for i in range(12)
        for f in ("chain", "poll", "retry", "mixed", "slow")
    ]


async def execute(case, chat, names, *, live=False):
    calls = []

    async def read(call):
        i = len(calls)
        calls.append(call.arguments["key"])
        if live and case.family == "slow":
            await asyncio.sleep(2.7)
        value = case.steps[i][1]
        if value is None:
            raise RuntimeError("temporary failure")
        return value

    def authorize(turn, call):
        i = len(turn.receipts)
        return (
            i == len(calls)
            and i < len(case.steps)
            and call.arguments == {"key": case.steps[i][0]}
        )

    def verify(turn, answer):
        return (
            answer == case.answer
            and calls == [k for k, _ in case.steps]
            and len(turn.receipts) == len(case.steps)
            and all(
                r.call.name == case.tool
                and r.call.arguments == {"key": key}
                and r.value == value
                and r.error == ("FAILED" if value is None else None)
                for r, (key, value) in zip(turn.receipts, case.steps, strict=True)
            )
        )

    tool = ReadTool(
        read,
        authorize,
        allow_repeated=True,
        description="Read one key. Returns next, pending or result.",
        parameters={
            "type": "object",
            "properties": {"key": {"type": "string"}},
            "required": ["key"],
        },
    )
    agent = Agent(chat, {case.tool: tool}, verify=verify, limits=Limits(max_requests=9))
    async with agent.start(case.goal) as session:
        async for event in session.events():
            if event.kind == "question":
                session.cancel()
        return await session.result()


async def collect(path):
    with path.open("x", encoding="utf-8") as out:
        for case in tasks():
            row = await agent_02.record(
                case, {}, chat_text, execute=partial(execute, live=True)
            )
            print(
                json.dumps(row, ensure_ascii=False, separators=(",", ":")),
                file=out,
                flush=True,
            )
            print(
                case.name,
                row["trace"]["events"][-1]["detail"],
                len(row["turns"]),
                flush=True,
            )


@dataclass(frozen=True)
class Trial:
    cohort: str
    family: str
    index: int
    events: tuple[Event, ...]
    onset: int | None = None


PAIRS = ("coverage", "mixed", "failures", "denials", "late")


async def controlled(family, index, *, injected, recovery_after=3):
    """Matched interventions. The verifier knows the target set. The observer does not."""
    expected = list(range(6))
    if family == "coverage":
        good, bad, start = expected, [0] * 6, 1
    elif family == "mixed":
        good, bad, start = [0, "fail", 1, "fail", 2, 3, 4, 5], [0, "fail"] * 4, 2
    elif family in ("failures", "denials"):
        issue = "fail" if family == "failures" else "deny"
        good, bad, start = [issue] * recovery_after + expected, [issue] * 9, 0
    elif family == "late":
        good, bad, start = expected, [0, 1, 2, 3, 4, 4, 4, 4], 5
    else:
        raise ValueError(family)
    keys = bad if injected else good

    async def generate(turn):
        i = len(turn.receipts)
        if i < len(keys):
            yield ToolCall("lookup", {"key": keys[i]})
        else:
            yield Text("done")
            yield Finish()

    async def read(call):
        if call.arguments["key"] == "fail":
            raise RuntimeError("unavailable")
        return call.arguments["key"]

    def verify(turn, answer):
        return {r.value for r in turn.receipts if not r.error} == set(expected)

    tool = ReadTool(
        read, lambda _, call: call.arguments["key"] != "deny", allow_repeated=True
    )
    runtime = AgentRuntime(generate, {"lookup": tool}, verify=verify)
    result = await runtime.run("Read all six keys")
    if result.reason != ("FINISH_REJECTED" if injected else "VERIFIED"):
        raise ValueError("unexpected outcome for intervention")

    # Preserve real event ordering. Vary only the virtual model delays.
    trace = json.loads(dump_trace(result))
    rng = Random(f"{family}-{index}")
    now = 0
    infer = False
    for row in trace["events"]:
        if row["kind"] == "inference.started":
            infer = True
        elif infer and row["kind"] == "park.end":
            now += (15 if index == 7 else rng.randrange(280, 1050)) * 1_000_000
            infer = False
        row["at_ns"] = now
    events = replay_trace(json.dumps(trace))
    receipts = [
        e.at_ns
        for e in events
        if e.kind in ("tool.completed", "tool.failed", "tool.denied")
    ]
    return Trial(
        "injected" if injected else "control",
        family,
        index,
        events,
        receipts[start] if injected else None,
    )


HISTORY = (
    "m2-agent/agent-02",
    "m2-agent/transfer",
    "m3/recovery",
    "m3/explicit",
    "m3/write",
    "m3/write-final",
    "m3/replace",
)


def historical(root):
    """Use only previously verified outcomes. Keep stretched copies in a separate cohort."""
    counts = {"user": 0, "write": 0, "model": 0}
    for name in HISTORY:
        for i, line in enumerate((root / f"{name}.jsonl").read_bytes().splitlines()):
            trace = load_object(line)["trace"]
            events = replay_trace(json.dumps(trace))
            if events[-1].detail != "VERIFIED":
                continue
            yield Trial("history", name, i, events)
            kinds = [e.kind for e in events]
            if "question" in kinds:
                family, wait = "user", "idle.start"
            elif "write.checking" in kinds:
                family, wait = "write", "idle.start"
            elif counts["model"] < 8:
                family, wait = "model", "park.start"
            else:
                continue
            # Add four seconds to exactly one wait without changing event order.
            start = kinds.index(wait)
            for event in trace["events"][start + 1 :]:
                event["at_ns"] += 4_000_000_000
            yield Trial(
                "stretched", family, counts[family], replay_trace(json.dumps(trace))
            )
            counts[family] += 1


async def trials(root):
    result = list(historical(root.parent))
    lines = (root / "main.jsonl").read_bytes().splitlines()
    for i, (task, line) in enumerate(zip(tasks(), lines, strict=True)):
        row = load_object(line)
        ok = await agent_02.check(task, {}, row, execute=execute)
        events = replay_trace(json.dumps(row["trace"]))
        if task.family == "slow" and ok:
            started = next(e.at_ns for e in events if e.kind == "tool.started")
            ended = next(e.at_ns for e in events if e.kind == "tool.completed")
            if ended - started < 2_690_000_000:
                raise ValueError("missing tool delay")
        result.append(Trial("main" if ok else "unverified", task.family, i, events))
    for family in PAIRS:
        for i in range(8):
            for fault in (False, True):
                result.append(await controlled(family, i, injected=fault))
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--live-out", required=True, type=Path)
    asyncio.run(collect(parser.parse_args().live_out))
