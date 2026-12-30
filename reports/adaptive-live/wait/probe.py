"""One chat completion per frozen input. Never run any proposed tools."""

import argparse
import asyncio
import hashlib
import json
import random
from collections import Counter
from pathlib import Path

from streampilot import ToolCall, VllmChat, Wait
from streampilot.agent import decode

ROOT = Path(__file__).resolve().parent
ARMS = ("original", "state", "rule", "rule_state", "goal", "format", "both", "contract")
FOLLOWUP = ("original", "state", "front", "append", "rule_append")
RULE = (
    "Before choosing WAIT, check each unfinished part of the goal. "
    "If any required read can be called using information already available, "
    "issue it now even if other reads are pending. "
    'Emit only {"type":"WAIT"} when every remaining required read depends on '
    "a pending result or is already pending."
)


def change(text, old, new):
    assert text.count(old) == 1
    return text.replace(old, new)


def variant(item, arm):
    system, user = (x["content"] for x in item["messages"])
    if arm in ("state", "rule_state", "front", "append", "rule_append"):
        lines = user.splitlines()
        pending = [l for l in lines if "pending" in json.loads(l)]
        facts = [l for l in lines if l not in pending]
        if arm == "front":
            user = "\n".join([facts[0], pending[-1], *facts[1:]])
        elif arm in ("append", "rule_append"):
            if lines[-1] != pending[-1]:
                user += "\n" + pending[-1]
        else:
            user = "\n".join([*facts, pending[-1]])
    if arm in ("rule", "rule_state", "rule_append"):
        system = change(
            system, 'If no useful read is ready, emit only {"type":"WAIT"}.', RULE
        )
    if arm in ("goal", "both"):
        user = change(
            user,
            "检查整个包的完整性，并查出该类定义的最后一行行号",
            "查出该类定义的最后一行行号，并检查整个包的完整性",
        )
    if arm in ("format", "both"):
        user = change(
            user,
            "<完整性状态> <该类定义的最后一行行号>",
            "<该类定义的最后一行行号> <完整性状态>",
        )
    if arm == "contract":
        system = change(
            system,
            "Read the last line number of the class using the ticket from class_line.",
            "Read the last line number of the class using the ticket from class_line. "
            "The ticket is the only prerequisite. This read is independent of package_check.",
        )
    return [{"role": "system", "content": system}, {"role": "user", "content": user}]


def plan(items, arms):
    rng = random.Random(20261229)
    for rep in (1, 2):
        jobs = [(rep, item, arm) for item in items for arm in arms]
        rng.shuffle(jobs)
        yield from jobs


async def score(text, item):
    async def chunks():
        yield text

    try:
        frames = [x async for x in decode(chunks(), allow_wait=True)]
    except (ValueError, TypeError):
        return "invalid"
    if frames == [Wait()]:
        return "wait"
    if item["ticket"] and frames == [ToolCall("class_end", {"ticket": item["ticket"]})]:
        return "exact"
    return "other"


async def run(url, followup):
    items = list(map(json.loads, (ROOT / "inputs.jsonl").read_text().splitlines()))
    arms = FOLLOWUP if followup else ARMS
    path = ROOT / ("followup.jsonl" if followup else "probes.jsonl")
    if url:
        assert len(items) == 16
        with path.open("x") as f:
            for n, (rep, item, arm) in enumerate(plan(items, arms), 1):
                counts = {}
                chat = VllmChat(url)
                msgs = variant(item, arm)
                async with asyncio.timeout(45):
                    text = "".join([s async for s in chat(msgs, counts=counts)])
                row = {
                    "rep": rep,
                    "state": item["state"],
                    "symbol": item["symbol"],
                    "arm": arm,
                    "prompt_sha256": hashlib.sha256(
                        json.dumps(msgs, ensure_ascii=False).encode()
                    ).hexdigest(),
                    "output": text,
                    "counts": counts,
                }
                print(json.dumps(row, ensure_ascii=False), file=f, flush=True)
                if n % 16 == 0:
                    print("Recorded", n, flush=True)
    records = list(map(json.loads, path.read_text().splitlines()))
    summary = Counter()
    for (rep, item, arm), r in zip(plan(items, arms), records, strict=True):
        assert (r["rep"], r["state"], r["symbol"], r["arm"]) == (
            rep,
            item["state"],
            item["symbol"],
            arm,
        )
        digest = hashlib.sha256(
            json.dumps(variant(item, arm), ensure_ascii=False).encode()
        ).hexdigest()
        assert digest == r["prompt_sha256"]
        if arm == "original":
            assert digest == item["prompt_sha256"]
        u = r["counts"]
        assert u["input_tokens"] + u["output_tokens"] == u["total_tokens"]
        result = await score(r["output"], item)
        summary[arm, r["state"], result] += 1
    print(len(records), "probes, exact / wait / invalid / other for ready and blocked")
    for arm in arms:
        print(
            arm,
            *[
                tuple(summary[arm, s, k] for k in ("exact", "wait", "invalid", "other"))
                for s in ("ready", "blocked")
            ],
        )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--url",
        help="Collect into a new directory. Without this option, only audit saved records.",
    )
    parser.add_argument("--followup", action="store_true")
    args = parser.parse_args()
    asyncio.run(run(args.url, args.followup))
