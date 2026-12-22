"""Two-arm input representation study. No changes to the agent or model policy."""

import argparse
import asyncio
import gzip
import json
from contextlib import aclosing
from copy import deepcopy
from itertools import batched
from pathlib import Path
from time import monotonic_ns

from agent_02 import fingerprint, record
from architecture_load import transport
from asynctool_revision import prepare as revision_plan
from asynctool_revision import run
from handoff_study import idle_server
from stream_trial import checksum, seal
from vllm_sample import get

REPORT = Path("reports/append-ablation")
ARMS = ("snapshot", "append")
REPEATS = 3
RULE = """
Input starts with a JSON snapshot. Apply any subsequent JSON update lines in order.
'clear' removes fields, 'remove' drops listed call IDs, 'append' adds list entries,
and 'progress' updates only the listed task statuses. Only current results count."""
LISTS = ("amendments", "clarifications", "pending", "receipts", "retained")


def key(item):
    return item.get("receipt", item)["call_id"]


def changes(old, new):
    """Encode only the changes visible to the model at inference boundaries."""
    delta = {}
    if absent := sorted(old.keys() - new.keys()):
        delta["clear"] = absent
    for field in LISTS:
        if field not in new or new[field] == old.get(field):
            continue
        prior = old.get(field, [])
        current = new[field]
        if field in ("receipts", "pending", "retained"):
            keep = {key(item) for item in current}
            removed = [key(item) for item in prior if key(item) not in keep]
            if removed:
                delta.setdefault("remove", {})[field] = removed
                prior = [item for item in prior if key(item) in keep]
        if current[: len(prior)] != prior:
            raise ValueError(f"unexpected change within {field}")
        if len(current) > len(prior) or field not in old:
            delta.setdefault("append", {})[field] = current[len(prior) :]
    if "progress" in new and old.get("progress") != new["progress"]:
        p = new["progress"]
        before = old.get("progress", {}).get("tasks", {})
        delta["progress"] = {
            "revision": p["revision"],
            "tasks": {k: v for k, v in p["tasks"].items() if before.get(k) != v},
        }
    return delta


def reconstruct(text):
    """Independently fold the exact serialized lines used by the experiment."""
    first, *updates = text.split("\n")
    state = json.loads(first)
    for line in updates:
        delta = json.loads(line)
        for field in delta.get("clear", []):
            del state[field]
        for field, ids in delta.get("remove", {}).items():
            state[field] = [r for r in state[field] if key(r) not in ids]
        for field, entries in delta.get("append", {}).items():
            state.setdefault(field, []).extend(entries)
        if p := delta.get("progress"):
            progress = state.setdefault("progress", {"tasks": {}})
            progress["revision"] = p["revision"]
            progress["tasks"].update(p["tasks"])
    return state


class Context:
    """One renderer per read-only session. Never share state across arms."""

    def __init__(self, arm):
        if arm not in ARMS:
            raise ValueError(arm)
        self.arm = arm
        self.previous = None
        self.text = ""

    def render(self, messages):
        system, user = messages
        text = user["content"]
        state = json.loads(text)
        if self.arm == "append" and self.previous is not None:
            delta = changes(self.previous, state)
            text = (
                self.text + "\n" + json.dumps(delta, ensure_ascii=False, sort_keys=True)
            )
        if reconstruct(text) != state:
            raise ValueError("model state differs from the current turn")
        self.previous = state
        self.text = text
        return [
            dict(system, content=system["content"] + RULE),
            dict(user, content=text),
        ]


def prepare():
    plan, cases, tasks = revision_plan()
    pairs = [j for j in plan.pop("jobs") if j["reuse"]]
    if len(pairs) != 17 or len({j["after"] for j in pairs}) != 17:
        raise ValueError("unexpected cohort")
    plan["jobs"] = [
        dict(job, repeat=r, arm=arm)
        for r in range(1, REPEATS + 1)
        for i, job in enumerate(pairs)
        for arm in (ARMS if (i + r) % 2 else ARMS[::-1])
    ]
    plan.update(clients=4, progress=True, dedup=False, wake_on_partial=False)
    for path in (REPORT / "plan.md", Path(__file__), Path("eval/vllm_sample.py")):
        plan["sources"][
            str(path.relative_to(Path.cwd()) if path.is_absolute() else path)
        ] = checksum(path)
    return plan, cases, tasks


async def collect(root, plan, cases):
    seal(root / "server.json", idle_server(), create=True)
    (config,) = [
        s
        for s in get("/metrics").splitlines()
        if s.startswith("vllm:cache_config_info{")
    ]
    if 'enable_prefix_caching="False"' not in config:
        raise ValueError("expected disabled prefix caching")
    seal(root / "cache.json", {"config": config}, create=True)

    async def sample(job):
        calls, sent = [], []
        context = Context(job["arm"])

        async def send(messages, **kwargs):
            wire = context.render(messages)
            item = {"messages": deepcopy(messages), "wire_input": fingerprint(wire)}
            sent.append(item)
            start = monotonic_ns()
            async with aclosing(transport(wire, **kwargs)) as stream:
                async for chunk in stream:
                    if chunk and "first_text_ns" not in item:
                        item["first_text_ns"] = monotonic_ns() - start
                    yield chunk

        async def execute(old, model, assignment):
            return await run(
                old, cases[assignment["after"]], True, model, calls, progress=True
            )

        row = await record(cases[job["before"]], job, send, execute=execute)
        for turn, item in zip(row["turns"], sent, strict=True):
            turn.update(item)
        return dict(row, calls=calls)

    with gzip.open(root / "sessions.jsonl.gz", "xt") as out:
        for batch in batched(plan["jobs"], plan["clients"]):
            rows = await asyncio.gather(*(sample(job) for job in batch))
            for row in rows:
                print(json.dumps(row, ensure_ascii=False), file=out, flush=True)
                job = row["names"]
                print(
                    job["repeat"],
                    job["after"],
                    job["arm"],
                    row["trace"]["events"][-1]["detail"],
                    len(row["turns"]),
                    flush=True,
                )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=REPORT)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--freeze", action="store_true")
    mode.add_argument("--live", action="store_true")
    args = parser.parse_args()
    plan, cases, _ = prepare()
    args.root.mkdir(exist_ok=True, parents=True)
    seal(args.root / "manifest.json", plan, create=args.freeze)
    if args.live:
        asyncio.run(collect(args.root, plan, cases))
