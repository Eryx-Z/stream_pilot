"""Isolated, synchronized groups of real SDK sessions with and without local filtering."""

import argparse
import asyncio
from contextlib import aclosing
from dataclasses import dataclass, field
from itertools import batched, permutations
from pathlib import Path
from time import monotonic_ns

from agent_02 import fingerprint
from append_cache import boundary
from architecture_load import ENDPOINT
from prefill_cases import encoder
from prefill_live import source_hashes, write
from prefill_probe import BLOCK, config
from prefill_tasks import execute
from sdk_kv import CASES, Recorded
from stream_trial import checksum

from streampilot.agent.local import options

# Mix long, short and intermediate definitions within each concurrency level.
ORDER = (0, 4, 9, 5, 1, 8, 2, 6, 3, 7, 10, 11)
ARMS = tuple(permutations("APF"))


def jobs():
    for clients in (1, 2, 4):
        for repeat in range(2 if clients == 4 else 1):
            for slot, indices in enumerate(batched(ORDER, clients)):
                if clients == 4:
                    # Three cyclic permutations, then their mirrors.
                    order = ARMS[(0, 3, 4)[slot]]
                else:
                    order = ARMS[slot % 6]
                for arm in order[::-1] if repeat else order:
                    yield {"indices": list(indices), "arm": arm, "repeat": repeat}


@dataclass(frozen=True)
class Measured(Recorded):
    tokenizations: list = field(default_factory=list, compare=False)
    namespaces: list = field(default_factory=list, compare=False)

    async def __call__(self, messages):
        self.namespaces.append(fingerprint(self._salt))
        async with aclosing(super().__call__(messages)) as stream:
            async for text in stream:
                yield text

    async def _tokenize(self, messages):
        log = {"request": monotonic_ns()}
        self.tokenizations.append(log)
        try:
            ids = await super()._tokenize(messages)
            log["tokens"] = len(ids)
            return ids
        finally:
            log["end"] = monotonic_ns()


async def session(i, arm, encode):
    local = []

    def count(messages):
        start = monotonic_ns()
        size = len(encode(messages))
        local.append({"tokens": size, "start": start, "end": monotonic_ns()})
        return size

    client = Measured(
        ENDPOINT, block_tokens=BLOCK, local_token_count=count if arm == "F" else None
    )
    result = await execute(
        CASES[i],
        i % 4 < 2,
        client,
        None,
        sdk_options={"context_mode": "append", "async_prefill": arm != "A"},
    )
    return {
        **result,
        "arm": arm,
        "turns": client.turns,
        "remote": client.tokenizations,
        "local": local,
        "namespaces": client.namespaces,
    }


async def collect(folder, path):
    info = config(True)
    encode = encoder(folder)
    plan = list(jobs())
    sources = source_hashes()
    for name in (
        "eval/sdk_kv.py",
        "eval/sdk_concurrency.py",
        "reports/kv-cache/replay.py",
        "reports/sdk-concurrency/plan.md",
    ):
        sources[name] = checksum(Path(name))
    prev = boundary()
    with path.open("x") as out:
        write(
            out,
            {
                **info,
                "first": prev,
                "jobs": plan,
                "sources": sources,
                "options": options(),
            },
        )
        for n, job in enumerate(plan, 1):
            arm = job["arm"]
            start = monotonic_ns()
            rows = await asyncio.gather(
                *(session(i, arm, encode) for i in job["indices"])
            )
            stop = monotonic_ns()
            expected = prev["requests"] + sum(
                len(r["turns"]) + r["prefill"]["completed"] for r in rows
            )
            uncertain = any(
                r["prefill"]["cancelled"] or r["prefill"]["failed"] for r in rows
            )
            after = boundary(None if uncertain else expected)
            write(
                out,
                {
                    "job": job,
                    "start": start,
                    "stop": stop,
                    "rows": rows,
                    "after": after,
                },
            )
            print(
                n,
                arm,
                len(rows),
                sum(r["passed"] for r in rows),
                round((stop - start) / 1e6),
                [len(r["remote"]) for r in rows],
                [r["prefill"]["failed"] for r in rows],
                int(after["prefix_cache_hits_total"] - prev["prefix_cache_hits_total"]),
                flush=True,
            )
            prev = after


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    asyncio.run(collect(args.folder, args.output))
