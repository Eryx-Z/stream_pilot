"""Positive control for native prefix reuse outside the repository trial."""

import asyncio
import json
from time import monotonic_ns

from architecture_load import ENDPOINT, transport
from prefix_study import config
from vllm_sample import sample


async def probe():
    print(json.dumps(sample()), flush=True)
    print(json.dumps(config()), flush=True)
    for value, n in ((" value", 3000), (" item", 700)):
        messages = [
            {
                "role": "system",
                "content": "Read this list of values. Reply with exactly OK.",
            },
            {"role": "user", "content": value * n},
        ]
        for _ in range(3 if n == 3000 else 2):
            usage = {}
            start = monotonic_ns()
            text = ""
            first = None
            async for part in transport(
                messages, base_url=ENDPOINT, context_tokens=65536, counts=usage
            ):
                if first is None and part:
                    first = (monotonic_ns() - start) / 1e6
                text += part
            row = {
                "repeat": n,
                "usage": usage,
                "ttft_ms": first,
                "text": text,
                "after": sample(),
            }
            print(json.dumps(row), flush=True)


if __name__ == "__main__":
    asyncio.run(probe())
