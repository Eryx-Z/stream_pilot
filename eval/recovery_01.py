"""Pair full restart with selective read recovery under the same user edit."""

import argparse
import asyncio
import json
from collections import Counter
from dataclasses import asdict, dataclass, replace
from functools import partial
from pathlib import Path
from statistics import median

from agent_02 import check, record
from archived_sdk.agent import Agent, Limits, ReadTool

from streampilot._json import load_object
from streampilot.agent import replay_trace
from streampilot.agent.local import chat_text


@dataclass(frozen=True)
class Case:
    name: str
    tool: str
    first_ms: int
    final_ms: int
    slots: int = 2
    change: bool = False
    goal: str = (
        "Read records A and B together. Return only the two integer values "
        "in A,B order, separated by a comma with no spaces."
    )
    amend: str = "Replace B with C. Keep A and the same output format."

    @property
    def answer(self):
        return "42,73" if self.change else "19,73"


CASES = (
    Case("short", "read", 25, 25),
    Case("expensive", "read", 1200, 25),
    Case("parallel", "read", 1200, 1200),
    Case("serial", "read", 650, 650, slots=1),
    Case(
        "renamed",
        "χ.7",
        1200,
        25,
        goal="同时查询记录 A 和 B。只输出 A、B 的整数值，中间用英文逗号，不要空格。",
        amend="将 B 改为 C。保留 A，其他要求不变。",
    ),
    Case("changed", "χ.7", 700, 25, change=True),
)


def explicit(case):
    """Keep the same keys, workload, outputs and grading. Make the IDs literal."""
    if case.name == "renamed":
        return replace(
            case,
            goal="同时读两条记录，ID 字符串分别是「A」和「B」。按此顺序只输出两个整数值，用英文逗号分隔，不要空格。",
            amend="把第二个 ID 换成「C」。现在的确切 ID 是「A」和「C」，输出格式不变。",
        )
    return replace(
        case,
        goal="Read two records together. Their exact ID strings are 'A' and 'B'. "
        "Return only their two integer values in that order, comma-separated without spaces.",
        amend="Change the second ID to 'C'. The exact IDs are now 'A' and 'C'. Keep the same format.",
    )


async def run(case, model, assignment, *, fast=False):
    """Simulate one blocked read. The edit follows clean EOS and receipt of A."""
    delivered = []
    values = {
        "A": {"version": "v1", "value": 19},
        "B": 51,
        "C": {"version": "v4", "value": 73},
    }
    revision = 1

    def grant(turn, call):
        return (
            set(call.arguments) == {"id"}
            and type(call.arguments["id"]) is str
            and call.arguments["id"] in ("AB" if turn.revision == 1 else "AC")
            and len(call.arguments["id"]) == 1
        )

    async def read(call):
        key = call.arguments["id"]
        delivered.append((revision, key))
        if key == "B":
            await asyncio.Event().wait()  # cancelled by the scripted edit
        if not fast:
            await asyncio.sleep((case.first_ms if key == "A" else case.final_ms) / 1000)
        return values[key]

    def reusable(turn, evidence):
        old = evidence.receipt
        return (
            assignment["reuse"]
            and old.value["version"] == values[old.call.arguments["id"]]["version"]
        )

    def verify(turn, text):
        keep = assignment["reuse"] and not case.change
        expected = [(1, "A"), (1, "B"), (2, "C")]
        if not keep:
            expected.append((2, "A"))
        if (
            text != case.answer
            or turn.revision != 2
            or turn.inference_id != "m3"
            or len(turn.retained) != int(keep)
            or Counter(delivered) != Counter(expected)
            or turn.pending
            or any(e.origin_revision != 1 for e in turn.retained)
        ):
            return False
        reads = [*turn.receipts, *(entry.receipt for entry in turn.retained)]
        return (
            len(reads) == 2
            and all(not r.error for r in reads)
            and {r.call.arguments["id"]: r.value for r in reads}
            == {k: values[k] for k in ("A", "C")}
        )

    tool = ReadTool(
        read,
        grant,
        reuse=reusable,
        description="Read one record by its id. It returns a version and an integer value.",
        parameters={
            "type": "object",
            "properties": {"id": {"type": "string"}},
            "required": ["id"],
            "additionalProperties": False,
        },
    )
    agent = Agent(
        model,
        {case.tool: tool},
        verify=verify,
        concurrency=case.slots,
        limits=Limits(max_requests=5, max_tools=7, read_timeout_s=4 if fast else 15),
    )
    seen = Counter()
    async with agent.start(case.goal, timeout=2 if fast else 65) as session:
        async for event in session.events():
            if event.kind == "question":
                session.cancel()
                break
            if revision == 1:
                seen[event.kind] += 1
                # An edit only measures recovery if the first response issued
                # both reads together, A completed and B is still in flight.
                if (
                    seen["inference.completed"] != seen["inference.started"]
                    or (1, "B") not in delivered
                    or seen["tool.started"] != len(delivered)
                ):
                    continue
                # The blocked B owns one slot. Let all other calls settle so
                # failed batches have the same outcome with or without streaming.
                failures = (
                    seen["tool.denied"] + seen["tool.failed"] + seen["tool.timeout"]
                )
                if (
                    case.slots > 1
                    and seen["tool.completed"] + failures + 1 < seen["tool.proposed"]
                ):
                    continue
                if (
                    seen["inference.completed"] != 1
                    or seen["tool.proposed"] != 2
                    or (case.slots == 1 and delivered[0][1] == "B")
                    or failures
                ):
                    session.cancel()
                    break
                if seen["tool.completed"] == 1 and seen["tool.started"] == 2:
                    revision = 2
                    if case.change:
                        values["A"] = {"version": "v2", "value": 42}
                    session.amend(case.amend)
        return await session.result()


async def capture(case, reuse, transport, *, fast=False):
    return await record(
        case,
        {**asdict(case), "reuse": reuse},
        transport,
        execute=partial(run, fast=fast),
    )


async def verify(case, reuse, row):
    events = replay_trace(json.dumps(row["trace"]))
    edited = any(e.kind == "user.amendment" for e in events)
    if not row["turns"] or (
        (edited or events[-1].kind == "run.completed")
        and row["turns"][0].get("eos") is not True
    ):
        raise ValueError("edit requires clean EOS")
    return await check(
        case,
        {**asdict(case), "reuse": reuse},
        row,
        execute=partial(run, fast=True),
    )


def metrics(row):
    events = replay_trace(json.dumps(row["trace"]))
    edit = next((e.at_ns for e in events if e.kind == "user.amendment"), None)
    return {
        "requests": len(row["turns"]),
        "retained": sum(e.kind == "evidence.reused" for e in events),
        "new_reads": sum(e.kind == "tool.started" and e.revision == 2 for e in events),
        "after_edit_ms": None
        if edit is None
        else round((events[-1].at_ns - edit) / 1e6, 1),
        "total_ms": round(events[-1].at_ns / 1e6, 1),
        **{
            key: sum(turn["usage"].get(key, 0) for turn in row["turns"])
            for key in ("input_tokens", "output_tokens")
        },
    }


def assignments(repetitions, *, explicit_ids=False):
    for i in range(repetitions):
        for j, case in enumerate(CASES):
            for reuse in (False, True) if (i + j) % 2 == 0 else (True, False):
                yield explicit(case) if explicit_ids else case, reuse


async def main(args):
    pairs = list(assignments(args.repetitions, explicit_ids=args.explicit_ids))
    if args.live_out:
        with args.live_out.open("x", encoding="utf-8") as out:
            for case, reuse in pairs:
                row = await capture(case, reuse, chat_text)
                print(
                    json.dumps(row, ensure_ascii=False, separators=(",", ":")),
                    file=out,
                    flush=True,
                )
                print(case.name, reuse, row["answer"], metrics(row), flush=True)
    rows = (args.live_out or args.verify).read_bytes().splitlines()
    scores = []
    for (case, reuse), line in zip(pairs, rows, strict=True):
        row = load_object(line)
        passed = await verify(case, reuse, row)
        scores.append((case.name, reuse, passed, metrics(row)))
    for case in CASES:
        for reuse in (False, True):
            group = [s for s in scores if s[:2] == (case.name, reuse)]
            good = [s[3] for s in group if s[2]]
            stats = (
                {k: round(median(g[k] for g in good), 1) for k in good[0]}
                if good
                else {}
            )
            print(
                case.name,
                "reuse" if reuse else "restart",
                f"{len(good)}/{len(group)}",
                stats,
            )
    print(f"{sum(s[2] for s in scores)}/{len(rows)} passed, all transcripts replayed")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--live-out", type=Path)
    group.add_argument("--verify", type=Path)
    parser.add_argument("--repetitions", type=int, choices=range(1, 21), default=3)
    parser.add_argument("--explicit-ids", action="store_true")
    asyncio.run(main(parser.parse_args()))
