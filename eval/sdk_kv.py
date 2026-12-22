"""Paired SDK sessions on a dedicated APC-enabled GB10 server."""

import argparse
import asyncio
from contextlib import aclosing
from dataclasses import dataclass, field
from itertools import permutations
from pathlib import Path
from time import monotonic_ns

from agent_02 import fingerprint
from append_cache import boundary
from architecture_load import ENDPOINT
from prefill_live import source_hashes, write
from prefill_probe import BLOCK, config
from prefill_tasks import execute
from stream_trial import checksum

from streampilot import VllmChat
from streampilot.agent.local import options

CASES = (
    "AgentRuntime",
    "AgentRuntime.listen",
    "AgentRuntime.revise",
    "AgentRuntime.run",
    "Binding.dispatch",
    "Binding.residual",
    "Binding.uncertain",
    "Binding.withdraw",
    "Session.revise",
    "decode",
    "freeze",
    "replay_trace",
)
ORDERS = tuple(permutations("SAP"))


@dataclass(frozen=True)
class Recorded(VllmChat):
    turns: list = field(default_factory=list, compare=False)

    async def __call__(self, messages):
        record = {
            "start": monotonic_ns(),
            "prompt": fingerprint(messages),
            "output": "",
        }
        self.turns.append(record)
        try:
            async with aclosing(super().__call__(messages)) as stream:
                async for text in stream:
                    if text:
                        record.setdefault("first", monotonic_ns())
                        record["output"] += text
                    yield text
            record["usage"] = dict(self._counts)
        finally:
            record["stop"] = monotonic_ns()


def jobs(rounds):
    for repeat in range(rounds):
        for i, symbol in enumerate(CASES):
            order = ORDERS[i % len(ORDERS)]
            for arm in order[::-1] if repeat % 2 else order:
                yield [repeat, symbol, i % 4 < 2, arm]


async def collect(output, rounds):
    info = config(True)
    before = boundary()
    schedule = list(jobs(rounds))
    sources = source_hashes() | {"eval/sdk_kv.py": checksum(Path(__file__))}
    with output.open("x") as out:
        write(
            out,
            {
                **info,
                "first": before,
                "jobs": schedule,
                "sources": sources,
                "options": options(),
            },
        )
        for repeat, symbol, check_first, arm in schedule:
            client = Recorded(ENDPOINT, block_tokens=BLOCK)
            result = await execute(
                symbol,
                check_first,
                client,
                None,
                sdk_options={
                    "context_mode": "snapshot" if arm == "S" else "append",
                    "async_prefill": arm == "P",
                },
            )
            stats = result["prefill"]
            expected = before["requests"] + len(client.turns) + stats["completed"]
            after = boundary(
                None if stats["cancelled"] or stats["failed"] else expected
            )
            write(
                out,
                {
                    **result,
                    "repeat": repeat,
                    "arm": arm,
                    "turns": client.turns,
                    "after": after,
                },
            )
            print(
                repeat,
                symbol,
                arm,
                result["passed"],
                round(result["elapsed_ms"]),
                stats,
                after["prefix_cache_hits_total"] - before["prefix_cache_hits_total"],
                flush=True,
            )
            before = after


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("--rounds", type=int, default=2)
    args = parser.parse_args()
    asyncio.run(collect(args.output, args.rounds))
