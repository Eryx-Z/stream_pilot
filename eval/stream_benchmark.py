"""Paired streaming vs buffered dispatch on the calculation families of AsyncTool.

Only public questions and the upstream filtered catalog cross the model boundary.
Scoring is separate. No changes to the original single-action runner or Agent.
"""

import asyncio
import json
import sys
from collections import defaultdict
from contextlib import aclosing
from dataclasses import dataclass
from functools import cache
from random import Random
from time import monotonic_ns

import agent_02

from streampilot.agent import Agent, Limits, ReadTool
from streampilot.agent.local import chat_text
from streampilot.asynctool.agent import _validate
from streampilot.asynctool.policy import _invocation

SEED = 20261220
# The five pinned calculation modules all initialize Python's RNG this way.
# Each independent scratch invocation starts there, including a repeated call.
TOOL_SEED = 42
LIMITS = Limits(max_requests=8, max_tools=24)
TIMEOUT = 60
ARMS = ("buffered", "stream")
INSTRUCTIONS = """Perform each task using the supplied functions, including intermediate steps.
Use arguments {"task_id":"the task id","params":{"parameter name":"value"}}.
Use the exact parameter names and types. Put independent calls on separate lines
in the same turn. Use receipts for dependent steps on later turns.
Finish with text ALL COMPLETED once all tasks have been performed. No other answer."""


@dataclass(frozen=True)
class Problem:
    name: str
    goal: str
    domains: dict[str, str]
    docs: list[dict]
    amend: None = None  # Static tasks, including during transcript replay.


def action(call, *, legacy=False):
    if call.arguments.keys() != {"task_id", "params"}:
        raise ValueError("task_id and params required")
    item = {
        "id": call.arguments["task_id"],
        "func_name": call.name,
        "params": call.arguments["params"],
    }
    _validate(item)
    # Keyword order is irrelevant. Values such as ordered input dictionaries
    # must reach the executor intact. Only archived runs sorted recursively.
    params = item["params"]
    item["params"] = (
        json.loads(json.dumps(params, sort_keys=True))
        if legacy
        else dict(sorted(params.items()))
    )
    return item


@cache
def _family_tools(loader, family):
    """Full public API for an executor, independent of the task's reference steps."""
    return frozenset(d["name"] for d in loader([], family, func_filter=False))


def catalog(case, execute, *, legacy=False):
    """Use the same argument contract for JSONL and native function calls."""
    # A single-family or synthetic catalog already applies to every task.
    families = set(case.domains.values())
    available = {}
    if not legacy and len(families) > 1 and families.intersection(FAMILIES):
        from runner import get_func_content

        available = {f: _family_tools(get_func_content, f) for f in families}

    def build(doc):
        name = doc["name"]
        allowed = tuple(
            key
            for key, family in case.domains.items()
            if not available or name in available[family]
        )
        if not allowed:
            raise ValueError(f"no executor for {name}")
        params = {"type": "object", "properties": doc["parameters"]}
        empty = not legacy and not doc["parameters"]
        if empty:
            params.update(
                additionalProperties=False,
                description="Required. Pass an empty object {} for this function.",
            )

        def grant(turn, call):
            try:
                item = action(call)
            except ValueError:
                return False
            return (
                call.name == name
                and item["id"] in allowed
                and (not empty or not item["params"])
            )

        return ReadTool(
            execute,
            grant,
            description=doc["description"],
            parameters={
                "type": "object",
                "properties": {
                    "task_id": {"type": "string"}
                    if legacy
                    else {"type": "string", "enum": list(allowed)},
                    "params": params,
                },
                "required": ["task_id", "params"],
            },
        )

    return {doc["name"]: build(doc) for doc in case.docs}


async def session(
    case, model, assignment, *, compute, calls, live, replay_seeds=None, legacy=False
):
    async def evaluate(call):
        key = call.arguments["task_id"]
        seed = TOOL_SEED
        if not live and replay_seeds is not None:
            seed = replay_seeds[key].popleft()
        text = _invocation(action(call, legacy=legacy))
        entry = {"task": key, "text": text, "seed": seed, "start": monotonic_ns()}
        calls.append(entry)
        if live:
            await asyncio.sleep(assignment["delay_ms"][key] / 1000)
        value = await compute(case.domains[key], text, seed)
        entry.update(stop=monotonic_ns(), value=value)
        return value

    def declared(turn, text):
        # This is only a public end marker. The external scorer judges correctness.
        return text == "ALL COMPLETED" and set(case.domains) == {
            r.call.arguments["task_id"] for r in turn.receipts if not r.error
        }

    agent = Agent(
        model,
        catalog(case, evaluate, legacy=legacy),
        verify=declared,
        instructions=INSTRUCTIONS,
        limits=LIMITS,
        concurrency=4,
        wake_on_partial=False,
    )
    async with agent.start(case.goal, timeout=TIMEOUT) as run:
        async for event in run.events():
            if event.kind == "question":
                run.cancel()  # No interactive user in either condition.
                break
        return await run.result()


async def measure(case, assignment, compute, transport=chat_text):
    """The only treatment is whether to release the same SSE client output before EOS."""
    arm = assignment["arm"]
    if arm not in ARMS:
        raise ValueError("unknown delivery mode")
    wire, calls = [], []

    async def execute(case, model, assignment):
        async def deliver(messages):
            timing = {"start": monotonic_ns(), "lines": []}
            wire.append(timing)
            chunks = []
            try:
                async with aclosing(model(messages)) as stream:
                    async for chunk in stream:
                        now = monotonic_ns()
                        if chunk:
                            timing.setdefault("first", now)
                            timing["last"] = now
                            timing["lines"].extend([now] * chunk.count("\n"))
                        if arm == "stream":
                            yield chunk
                        else:
                            chunks.append(chunk)
            finally:
                timing["end"] = monotonic_ns()
            if arm == "buffered":
                yield "".join(chunks)

        result = await session(
            case, deliver, assignment, compute=compute, calls=calls, live=True
        )
        origin = result.events[0].at_ns
        for rec in wire + calls:
            for key in ("start", "first", "last", "end", "stop"):
                if key in rec:
                    rec[key] -= origin
        for timing in wire:
            timing["lines"] = [t - origin for t in timing["lines"]]
        return result

    result = await agent_02.record(case, assignment, transport, execute=execute)
    return {**result, "wire": wire, "calls": calls}


FAMILIES = (
    "Data Structure & Collection Management",
    "Generation & Creation",
    "Numeric & Mathematical Operations",
    "String Manipulation",
    "Type & Format Conversion",
)


def problem(task, filtered):
    """Keep the stock filter_func=true catalog, sorted and pooled across task IDs."""
    domains, catalog = {}, {}
    for item in task["raw_data"]:
        (family,) = item["involved_classes"]
        if family not in FAMILIES or item["initial_config"]:
            raise ValueError("expected an isolated calculation task")
        domains[item["id"]] = family
        for doc in filtered(item["ground_truth"], family):
            name = doc["name"]
            if name in catalog and catalog[name] != doc:
                raise ValueError("ambiguous tool declaration")
            catalog[name] = doc
    return Problem(
        task["id"], task["question"], domains, [catalog[k] for k in sorted(catalog)]
    )


def schedule(problems):
    """Adjacent pairs. Balance position within width and single/mixed domain strata."""
    strata = defaultdict(list)
    for p in problems:
        strata[len(p.domains), len(set(p.domains.values())) > 1].append(p)
    rng = Random(SEED)
    blocks = []
    for items in strata.values():
        profiles = ("native", "skew")
        orders = {}
        for key in (*profiles, "profile"):
            orders[key] = [i % 2 for i in range(len(items))]
            rng.shuffle(orders[key])
        for i, p in enumerate(items):
            slow = rng.choice(list(p.domains))
            block = []
            for profile in profiles[::-1] if orders["profile"][i] else profiles:
                delays = {
                    k: (1200 if k == slow else 100) if profile == "skew" else 0
                    for k in p.domains
                }
                for arm in ARMS[::-1] if orders[profile][i] else ARMS:
                    block.append(
                        {
                            "case": p.name,
                            "profile": profile,
                            "arm": arm,
                            "delay_ms": delays,
                        }
                    )
            blocks.append(block)
    rng.shuffle(blocks)
    return [job for block in blocks for job in block]


def inputs(source):
    from streampilot.benchmarks import SOURCES, verify_source

    verify_source("asynctool", source)
    sys.path.insert(0, str((source / "AsyncTool").resolve()))
    from runner import get_func_content

    tasks = json.loads((source / SOURCES["asynctool"][2]).read_bytes())
    selected = [
        t
        for t in tasks
        if all(r["involved_classes"][0] in FAMILIES for r in t["raw_data"])
    ]
    public = [problem(t, get_func_content) for t in selected]
    if len(public) != 180 or sum(len(p.domains) for p in public) != 470:
        raise ValueError("incomplete calculation cohort")
    return public, selected
