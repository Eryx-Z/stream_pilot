"""Check cross-endpoint prefix reuse, cache isolation and token boundaries."""

import argparse
import asyncio
import json
from pathlib import Path
from time import monotonic_ns
from uuid import uuid4

import httpcore
from agent_02 import fingerprint
from append_cache import boundary
from architecture_load import ENDPOINT
from handoff_study import idle_server
from prefill_cases import cases, encoder
from prefix_tokens import tokenize
from stream_trial import seal
from vllm_sample import get

from streampilot.agent.local import options
from streampilot.providers.streaming import QWEN4

BLOCK = 2176
PLAN = {"model": QWEN4, "options": options()}


def config(enabled):
    server = idle_server()
    (line,) = [
        s
        for s in get("/metrics").splitlines()
        if s.startswith("vllm:cache_config_info{")
    ]
    if (
        f'enable_prefix_caching="{enabled}"' not in line
        or f'block_size="{BLOCK}"' not in line
    ):
        raise ValueError("unexpected cache mode")
    if enabled and f'cache_hit_alignment_tokens="{BLOCK}"' not in line:
        raise ValueError("unexpected cache alignment")
    return {"server": server, "config": line}


async def one_token(prompt, salt):
    """One discarded sample. No tool dispatch, parser, or history update."""
    body = {
        "model": QWEN4,
        "temperature": 0,
        "seed": 20261218,
        "max_tokens": 1,
        "cache_salt": salt,
    }
    if isinstance(prompt[0], int):
        url = ENDPOINT + "/completions"
        body.update(prompt=prompt, add_special_tokens=False)
    else:
        url = ENDPOINT + "/chat/completions"
        body.update(messages=prompt, chat_template_kwargs={"enable_thinking": False})
    async with asyncio.timeout(30), httpcore.AsyncConnectionPool(retries=0) as pool:
        response = await pool.request(
            "POST",
            url,
            headers={"Content-Type": "application/json"},
            content=json.dumps(body).encode(),
        )
    if response.status != 200:
        raise RuntimeError(response.status, response.content[:250])
    usage = json.loads(response.content)["usage"]
    if usage["completion_tokens"] != 1:
        raise ValueError("expected exactly one sampled token")
    return usage


async def control(folder, enabled):
    info = config(enabled)
    encode = encoder(folder)
    example = (await cases())[0]
    final = example["final"]
    ids = encode(final)
    if tokenize(final, PLAN) != ids or len(ids) < 3 * BLOCK + 1:
        raise ValueError("tokenizer mismatch")
    salts = [uuid4().hex for _ in range(4)]
    first = prev = boundary()
    rows = []
    # Each pair begins in a fresh cache namespace. A warm request at
    # exactly one block is included to test the last-token reservation.
    for i, n in enumerate((BLOCK, BLOCK + 1, 3 * BLOCK + 1, None)):
        for prompt in (ids[:n] if n else example["probe"], final):
            t = monotonic_ns()
            usage = await one_token(prompt, salts[i])
            elapsed = (monotonic_ns() - t) / 1e6
            cur = boundary(prev["requests"] + 1)
            hit = cur["prefix_cache_hits_total"] - prev["prefix_cache_hits_total"]
            tokens = prompt if isinstance(prompt[0], int) else encode(prompt)
            if usage["prompt_tokens"] != len(tokens):
                raise ValueError("prompt size mismatch")
            rows.append(
                {
                    "pair": i,
                    "salt": salts[i],
                    "ids": fingerprint(tokens),
                    "elapsed_ms": elapsed,
                    "usage": usage,
                    "after": cur,
                }
            )
            prev = cur
            print(i, len(tokens), int(hit), round(elapsed), flush=True)
    return {**info, "case": example["case"], "first": first, "rows": rows}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path)
    parser.add_argument("mode", choices=["on", "off"])
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    if args.output.exists():
        raise FileExistsError(args.output)
    seal(args.output, asyncio.run(control(args.folder, args.mode == "on")), create=True)
