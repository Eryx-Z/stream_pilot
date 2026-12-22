"""Native Responses, four independent reads, two schedulers. Local fixtures only."""

import argparse
import asyncio
import json
import random
import time
from contextlib import aclosing
from dataclasses import asdict, dataclass
from functools import partial
from pathlib import Path

import architecture
from agent_02 import fingerprint
from asynctool_native_run import checksum, load, read, release, store, write

from streampilot import Limits, NativeProtocol, read_tool
from streampilot.agent import dump_trace, local
from streampilot.providers.streaming import QWEN4

ROOT = Path(__file__).resolve().parents[1] / "reports/final-benchmark"
SEED = 20261222
SLOTS = 4
TIMEOUT = 60
LIMITS = Limits(max_requests=4, max_tools=8, model_timeout_s=45, read_timeout_s=5)
PROTOCOL = NativeProtocol(question_tool=None)
DOMAINS = {
    "travel": (
        "flight_info",
        "flight_id",
        "minutes",
        "航班",
        "飞行时长（分钟）",
        "FL",
        45,
        960,
    ),
    "library": ("book_info", "book_id", "pages", "图书", "页数", "BK", 60, 1500),
    "finance": (
        "report_info",
        "report_id",
        "revenue",
        "财报",
        "营业收入（万元）",
        "FR",
        1000,
        99000,
    ),
}
CELLS = (("native", "B"), ("native", "C"), ("skew", "B"), ("skew", "C"))
# Williams design: each cell occupies each position once and follows each
# other cell once. All four observations of an input use the same client slot.
ORDERS = ((0, 1, 3, 2), (1, 2, 0, 3), (2, 3, 1, 0), (3, 0, 2, 1))


@dataclass(frozen=True)
class Case:
    name: str
    domain: str
    records: dict[str, int]

    @property
    def goal(self):
        _, _, _, label, field, *_ = DOMAINS[self.domain]
        ids = "、".join(self.records)
        return (
            f"请按顺序查询这四条{label}记录的{field}，编号为{ids}。"
            "首轮按所列顺序同时发出四个独立查询，每个编号查询一次。"
            "收到全部结果后，按题目顺序仅输出由四个整数组成的 JSON 数组。"
        )

    def value(self, key):
        _, param, field, *_ = DOMAINS[self.domain]
        return {param: key, field: self.records[key]}

    def key(self, call):
        name, param, *_ = DOMAINS[self.domain]
        if call.name != name or set(call.arguments) != {param}:
            return None
        key = call.arguments[param]
        return key if type(key) is str and key in self.records else None

    def tools(self, lookup):
        name, param, field, label, desc, *_ = DOMAINS[self.domain]

        async def read(**arguments):
            return await lookup(arguments[param])

        return {
            name: read_tool(
                read,
                authorize=lambda turn, call: self.key(call) is not None,
                description=f"按完整编号读取一条{label}记录，返回编号和{desc}，数值字段为 {field}。",
                parameters={
                    "type": "object",
                    "properties": {
                        param: {"type": "string", "description": f"一个{label}编号"}
                    },
                    "required": [param],
                    "additionalProperties": False,
                },
            )
        }

    def answer(self, text):
        try:
            answer = json.loads(text)
        except (ValueError, TypeError):
            return False
        return answer == list(self.records.values()) and all(
            type(v) is int for v in answer
        )

    def verified(self, receipts, text):
        if not self.answer(text) or len(receipts) != SLOTS:
            return False
        keys = [self.key(r.call) for r in receipts]
        return set(keys) == set(self.records) and all(
            not r.error and r.value == self.value(key)
            for r, key in zip(receipts, keys, strict=True)
        )


def questions():
    rng = random.Random(SEED)
    cases = {}
    for domain, fields in DOMAINS.items():
        prefix, low, high = fields[-3:]
        keys = iter(rng.sample(range(1000, 10000), 80))
        for i in range(20):
            name = f"{domain}-{i:02d}"
            values = rng.sample(range(low, high + 1), SLOTS)
            cases[name] = Case(
                name, domain, {f"{prefix}{next(keys)}": n for n in values}
            )
    return cases


def jobs(cases):
    rng = random.Random(SEED + 1)
    ids = {}
    for domain in DOMAINS:
        ids[domain] = [k for k in cases if cases[k].domain == domain]
        rng.shuffle(ids[domain])
    for block in range(5):
        lanes = [(d, row) for d in range(3) for row in range(4)]
        rng.shuffle(lanes)
        for position in range(4):
            wave = 4 * block + position
            for lane, (domain_id, row) in enumerate(lanes):
                name = ids[list(DOMAINS)[domain_id]][block * 4 + row]
                profile, policy = CELLS[ORDERS[row][position]]
                slow = (row + block + domain_id) % 4
                yield {
                    "case": name,
                    "wave": wave,
                    "lane": lane,
                    "policy": policy,
                    "profile": profile,
                    "slow_index": slow,
                    "stagger_ms": 20 * lane,
                    "delay_ms": {
                        key: (1200 if i == slow else 100) if profile == "skew" else 0
                        for i, key in enumerate(cases[name].records)
                    },
                }


def manifest(wheel, cases):
    if architecture.SLOTS != SLOTS:
        raise ValueError("unexpected read concurrency")
    options = local.options()
    return {
        "model": QWEN4,
        "seed": SEED,
        "context": 65536,
        "generation": {
            k: options[k]
            for k in ("temperature", "seed", "max_tokens", "chat_template_kwargs")
        },
        "limits": asdict(LIMITS),
        "timeout": TIMEOUT,
        "read_concurrency": SLOTS,
        "clients": 12,
        "wheel_sha256": release(wheel),
        "protocol_sha256": checksum(ROOT / "sdk-plan.md"),
        "runner_sha256": checksum(Path(__file__)),
        "schedulers_sha256": checksum(Path(architecture.__file__)),
        "cases": [asdict(c) | {"goal": c.goal} for c in cases.values()],
        "jobs": list(jobs(cases)),
    }


async def measure(case, job, transport):
    turns, calls, answers = [], [], []

    async def model(request):
        item = {
            "request": fingerprint(request),
            "start": now(),
            "frames": [],
            "usage": {},
        }
        turns.append(item)
        try:
            async with aclosing(transport(request, counts=item["usage"])) as stream:
                async for frame in stream:
                    item["frames"].append([now(), frame])
                    yield frame
        except Exception as exc:
            item["error"] = type(exc).__name__
            raise
        finally:
            item["end"] = now()

    async def lookup(key):
        item = {"key": key, "start": now()}
        calls.append(item)
        delay = job["delay_ms"][key]
        if delay:
            await asyncio.sleep(delay / 1000)
        value = case.value(key)
        item.update(end=now(), value=value)
        return value

    def verify(turn, text):
        answers.append(text)
        return case.verified(turn.receipts, text)

    tools = case.tools(lookup)
    started = time.time()
    origin = time.monotonic_ns()

    def now():
        return time.monotonic_ns() - origin

    result = await architecture.run_policy(
        job["policy"],
        case.goal,
        model,
        tools,
        verify=verify,
        protocol=PROTOCOL,
        limits=LIMITS,
        timeout=TIMEOUT,
    )
    elapsed = now()
    return {
        "job": job,
        "started": started,
        "elapsed_ns": elapsed,
        "trace_offset_ns": result.events[0].at_ns - origin,
        "trace": json.loads(dump_trace(result)),
        "turns": turns,
        "calls": calls,
        "candidates": answers,
        "published": result.text,
    }


async def collect(folder, plan, cases):
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / "manifest.json"
    if path.exists():
        if read(path) != plan:
            raise ValueError("frozen SDK plan changed")
    else:
        write(path, plan)
    transport = partial(
        local.response_events,
        base_url="http://127.0.0.1:18086/v1",
        model=QWEN4,
        context_tokens=plan["context"],
        match_chat_sampling=True,
    )

    async def run(job):
        await asyncio.sleep(job["stagger_ms"] / 1000)
        return await measure(cases[job["case"]], job, transport)

    n = plan["clients"]
    print("LIVE", len(plan["jobs"]), checksum(path), flush=True)
    for i in range(0, len(plan["jobs"]), n):
        path = folder / f"wave-{i // n:02d}.json.gz"
        batch = plan["jobs"][i : i + n]
        if path.exists():
            rows = load(path)
            if [r["job"] for r in rows] != batch:
                raise ValueError("wave changed")
        else:
            rows = await asyncio.gather(*(run(j) for j in batch))
            store(path, rows)
        print(
            i + n,
            "of",
            len(plan["jobs"]),
            "published",
            sum(r["published"] is not None for r in rows),
            "requests",
            sum(len(r["turns"]) for r in rows),
            "wave max",
            round(max(r["elapsed_ns"] for r in rows) / 1e9, 2),
            flush=True,
        )
        if any(not t["frames"] for r in rows for t in r["turns"]):
            raise RuntimeError("empty transport preserved, check server")


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("folder", type=Path)
    cli.add_argument("--wheel", type=Path, required=True)
    cli.add_argument(
        "--live", action="store_true", help="send the frozen plan to the local endpoint"
    )
    args = cli.parse_args()
    cases = questions()
    plan = manifest(args.wheel, cases)
    if args.live:
        asyncio.run(collect(args.folder, plan, cases))
    else:
        args.folder.mkdir(parents=True, exist_ok=True)
        path = args.folder / "manifest.json"
        if path.exists():
            raise FileExistsError(path)
        write(path, plan)
        print("FROZEN", len(plan["jobs"]), checksum(path))


if __name__ == "__main__":
    main()
