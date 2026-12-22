"""Collect homogeneous live batches and one-token replays on an idle engine."""

import argparse
import asyncio
import gzip
import http.client
import json
from contextlib import aclosing
from copy import deepcopy
from itertools import batched, groupby
from pathlib import Path
from time import monotonic_ns, sleep, time

from agent_02 import fingerprint, record
from append_ablation import ARMS, Context
from append_ablation import REPORT as BASE
from append_ablation import prepare as base_plan
from append_long import jobs as long_jobs
from architecture_load import transport
from asynctool_revision import run
from handoff_study import idle_server
from stream_trial import checksum, seal
from vllm_sample import get, parse_metrics

REPORT = Path("reports/append-cache")
EXTRA = (
    "request_prefill_kv_computed_tokens_sum",
    "request_prefill_kv_computed_tokens_count",
    "request_prefill_time_seconds_sum",
    "time_to_first_token_seconds_sum",
    "time_to_first_token_seconds_count",
)


class TaggedContext(Context):
    def __init__(self, job):
        super().__init__(job["arm"])
        self.tag = f"Session {job['session']}.\n"

    def render(self, messages):
        system, user = super().render(messages)
        return [dict(system, content=self.tag + system["content"]), user]


def schedule(jobs, clients):
    pairs = list(batched(jobs, 2))
    index = 0
    for _, group in groupby(enumerate(pairs, 100), lambda p: p[1][0]["repeat"]):
        for batch in batched(group, clients):
            for arm in ARMS if index % 2 == 0 else ARMS[::-1]:
                for session, pair in batch:
                    (job,) = [j for j in pair if j["arm"] == arm]
                    yield dict(job, session=session, batch=index)
            index += 1


def prepare():
    plan, cases, tasks = base_plan()
    plan["jobs"] = list(schedule(plan["jobs"], plan["clients"]))
    plan["long_generation"] = {
        "max_tokens": 1,
        "temperature": 0,
        "seed": 20261218,
        "chat_template_kwargs": {"enable_thinking": False},
    }
    for path in (
        REPORT / "plan.md",
        Path("eval/append_cache.py"),
        Path("eval/append_long.py"),
        Path("eval/prefix_probe.py"),
        BASE / "sessions.jsonl.gz",
        BASE / "summary.json",
    ):
        plan["sources"][str(path)] = checksum(path)
    return plan, cases, tasks


def boundary(expected=None):
    for _ in range(30):
        try:
            text = get("/metrics")
        except (OSError, http.client.HTTPException):
            sleep(0.2)
            continue
        point = parse_metrics(text)
        for key in EXTRA:
            (value,) = [
                s.split()[-1]
                for s in text.splitlines()
                if s.startswith(f"vllm:{key}{{")
            ]
            point[key] = float(value)
        if (
            not point["num_requests_running"]
            and not point["num_requests_waiting"]
            and (expected is None or point["requests"] == expected)
        ):
            return dict(t=time(), **point)
        sleep(0.2)
    raise ValueError(f"could not establish idle boundary with {expected} requests")


async def live_session(job, cases):
    calls, sent = [], []
    context = TaggedContext(job)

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


async def collect(root, plan, cases):
    points = [boundary()]
    with gzip.open(root / "sessions.jsonl.gz", "xt") as out:
        for key, group in groupby(plan["jobs"], lambda j: (j["batch"], j["arm"])):
            rows = await asyncio.gather(*(live_session(job, cases) for job in group))
            for row in rows:
                print(json.dumps(row, ensure_ascii=False), file=out, flush=True)
            n = sum(len(row["turns"]) for row in rows)
            points.append(boundary(points[-1]["requests"] + n))
            print(
                key,
                n,
                points[-1]["requests"],
                points[-1]["prefix_cache_hits_total"],
                flush=True,
            )
    seal(root / "boundaries.json", points, create=True)


def one_token(plan, messages):
    body = dict(model=plan["model"], messages=messages, **plan["long_generation"])
    conn = http.client.HTTPConnection("127.0.0.1", 18086, timeout=30)
    try:
        conn.request(
            "POST",
            "/v1/chat/completions",
            json.dumps(body),
            {"Content-Type": "application/json"},
        )
        response = conn.getresponse()
        if response.status != 200:
            raise ValueError(response.status, response.read()[:300])
        return json.loads(response.read())["usage"]
    finally:
        conn.close()


def replay(root, plan):
    first = last = boundary()
    rows = []
    for case, arm, prompts in long_jobs():
        for turn, messages in enumerate(prompts, 1):
            usage = one_token(plan, messages)
            last = boundary(last["requests"] + 1)
            rows.append(
                {
                    "case": case,
                    "arm": arm,
                    "turn": turn,
                    "wire_input": fingerprint(messages),
                    "usage": usage,
                    "after": last,
                }
            )
        print(case, arm, last["requests"], last["prefix_cache_hits_total"], flush=True)
    seal(root / "long.json", {"first": first, "rows": rows}, create=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=REPORT)
    parser.add_argument("mode", choices=("off", "on"))
    parser.add_argument("stage", choices=("freeze", "live", "long"))
    args = parser.parse_args()
    root = args.root / args.mode
    root.mkdir(exist_ok=True, parents=True)
    plan, cases, _ = prepare()
    seal(root / "manifest.json", plan, create=args.stage == "freeze")
    if args.stage != "freeze":
        info = idle_server()
        (config,) = [
            s
            for s in get("/metrics").splitlines()
            if s.startswith("vllm:cache_config_info{")
        ]
        if f'enable_prefix_caching="{args.mode == "on"}"' not in config:
            raise ValueError("unexpected cache mode")
        seal(root / "server.json", info, create=args.stage == "live")
        seal(root / "cache.json", {"config": config}, create=args.stage == "live")
        if args.stage == "live":
            asyncio.run(collect(root, plan, cases))
        else:
            replay(root, plan)
