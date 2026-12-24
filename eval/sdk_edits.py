"""Paired mid-stream edits on a dedicated, loopback vLLM server with DFlash."""

import argparse
import asyncio
import hashlib
import json
from pathlib import Path
from statistics import mean, median
from time import monotonic_ns
from uuid import uuid4

import httpx
import sdk_long
from archived_sdk import agent as baseline

from streampilot import agent as current
from streampilot.agent.local import _stream, options
from streampilot.providers.streaming import events

MODEL = "Qwen/Qwen4-35B-A3B"
URL = "http://127.0.0.1:18086"
ARMS = {"old": baseline, "new": current}
NAMES = list(sdk_long.CASES)
SCENARIOS = ("extend", "switch", "double", "pending")
RULE = (
    "For each requested symbol, use lookup to get its definition_line. "
    "If a matching lookup already returned that number, use it. "
    "Return the definition_line numbers only, in the requested order, "
    "separated by commas without spaces. No other text."
)


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True).encode()).hexdigest()


def targets(i):
    return [NAMES[(i + j) % len(NAMES)] for j in range(3)]


def requests(scenario, i):
    a, b, c = targets(i)
    goal = f"Find the definition line for {a}."
    if scenario == "pending":
        return goal, [(a, f"Replace the target with {b} only.")], [b]
    if scenario == "switch":
        return goal, [(a, f"Ignore {a}. Find the definition line for {b} only.")], [b]
    updates = [
        (a, f"Also include {b}. Return both line numbers in this order: {a}, {b}.")
    ]
    if scenario == "extend":
        return goal, updates, [a, b]
    updates.append((b, f"Replace {b} with {c}. Final order: {a}, {c}."))
    return goal, updates, [a, c]


COUNTERS = {
    "spec_decode_num_drafts_total",
    "spec_decode_num_draft_tokens_total",
    "spec_decode_num_accepted_tokens_total",
    "prefix_cache_queries_total",
    "prefix_cache_hits_total",
    "request_prefill_kv_computed_tokens_sum",
    "generation_tokens_total",
}
BUSY = {"num_requests_running", "num_requests_waiting"}


def counters(text):
    values = {}
    for line in text.splitlines():
        if not line.startswith("vllm:"):
            continue
        name = line.partition("{")[0].split()[0].removeprefix("vllm:")
        if name in COUNTERS or name in BUSY:
            values[name] = values.get(name, 0) + float(line.split()[-1])
    if missing := (COUNTERS | BUSY) - values.keys():
        raise ValueError(f"Missing vLLM metrics: {sorted(missing)}")
    return values


def check_dflash(rows):
    totals = {k: sum(r["metrics"][k] for r in rows) for k in COUNTERS}
    drafts = totals["spec_decode_num_drafts_total"]
    proposed = totals["spec_decode_num_draft_tokens_total"]
    accepted = totals["spec_decode_num_accepted_tokens_total"]
    if not (0 < drafts <= proposed and 0 <= accepted <= proposed):
        raise ValueError("No valid speculative decoding activity in this run")
    return totals


async def empty_slot(client):
    for _ in range(200):
        values = counters((await client.get("/metrics")).raise_for_status().text)
        if not any(values[k] for k in BUSY):
            return {k: values[k] for k in COUNTERS}
        await asyncio.sleep(0.025)
    raise TimeoutError("engine remains busy")


async def stream(messages, record):
    body = dict(
        options(),
        model=MODEL,
        messages=messages,
        cache_salt=record["salt"],
        max_tokens=256,
    )
    body.pop("cache_prompt", None)
    async with _stream(URL + "/v1/chat/completions", body) as response:
        async for raw in events(response):
            if raw == b"[DONE]":
                break
            data = json.loads(raw)
            for k in ("usage", "timings"):
                if data.get(k):
                    record[k] = data[k]
            for choice in data.get("choices", []):
                text = choice.get("delta", {}).get("content")
                if text:
                    yield text


async def run(client, data, scenario, i, arm, delay=0):
    sdk = ARMS[arm]
    goal, changes, wanted = requests(scenario, i)
    if scenario == "cancel":
        # Same prompt after the edit in both arms, no previous results.
        _a, b, _ = targets(i)
        wanted, changes = [b], [(None, f"Find the definition line for {b} only.")]
    before = await empty_slot(client)
    salt = uuid4().hex
    start = monotonic_ns()
    calls, turns, edits, drafts = [], [], [], []

    def now():
        return (monotonic_ns() - start) / 1e6

    def amend():
        _, text = changes[len(edits)]
        edits.append(now())
        if scenario == "cancel":
            session.revise(text)
        else:
            session.amend(text)

    def ready():
        if len(edits) == len(changes):
            return False
        key = changes[len(edits)][0]
        return key is None or any(c["symbol"] == key and "done" in c for c in calls)

    async def chat(messages):
        rec = {
            "revision": len(edits) + 1,
            "start": now(),
            "prompt": digest(messages),
            "salt": salt,
            "output": "",
        }
        turns.append(rec)
        source = stream(messages, rec)
        try:
            async for text in source:
                if "first" not in rec:
                    rec["first"] = now()
                    if scenario != "pending" and ready():
                        rec["interrupted"] = True
                        amend()
                        # Yield to the owner so the old stream is cancelled here.
                        await asyncio.Event().wait()
                rec["output"] += text
                yield text
        except Exception as exc:
            rec["error"] = repr(exc)
            raise
        finally:
            await source.aclose()
            rec["closed"] = now()
            try:
                if delay and rec.get("interrupted"):
                    await asyncio.sleep(delay / 1000)
            finally:
                rec["exit"] = now()

    async def read(call):
        symbol = call.arguments["symbol"]
        rec = {"symbol": symbol, "revision": len(edits) + 1, "start": now()}
        calls.append(rec)
        try:
            if scenario == "pending" and not edits:
                amend()
                await asyncio.Event().wait()
            value = data[symbol]
            rec["done"] = now()
            return value
        except asyncio.CancelledError:
            rec["cancelled"] = now()
            raise

    expected = ",".join(str(data[k]["definition_line"]) for k in wanted)

    def verify(turn, text):
        drafts.append(text)
        return (
            len(edits) == len(changes)
            and text.strip() == expected
            and set(wanted) <= {c["symbol"] for c in calls if "done" in c}
        )

    tool = sdk.ReadTool(
        read,
        lambda _, c: set(c.arguments) == {"symbol"} and c.arguments["symbol"] in data,
        description="Find a Python symbol. Returns its source file and definition_line.",
        parameters={
            "type": "object",
            "required": ["symbol"],
            "properties": {"symbol": {"type": "string", "enum": NAMES}},
        },
    )
    agent = sdk.Agent(
        chat,
        {"lookup": tool},
        instructions=RULE,
        context_mode="append",
        verify=verify,
        limits=sdk.Limits(max_requests=8, max_tools=10, model_timeout_s=45),
    )
    async with agent.start(goal, timeout=90) as session:
        async for e in session.events():
            if e.kind == "question":
                session.cancel()
        result = await session.result()
    elapsed = now()
    end = await empty_slot(client)
    sdk.replay_trace(sdk.dump_trace(result))
    after = edits[-1] if edits else None

    def latency(values):
        return next(
            (v - after for v in values if after is not None and v >= after), None
        )

    def ms(kind):
        return latency((e.at_ns - start) / 1e6 for e in result.events if e.kind == kind)

    ok = result.status == "COMPLETED"
    return {
        "job": i,
        "scenario": scenario,
        "delay": delay,
        "arm": arm,
        "goal": goal,
        "updates": changes,
        "edits": edits,
        "attempted": len(changes),
        "expected": expected,
        "drafts": drafts,
        "answer": result.text,
        "status": result.reason,
        "ok": ok,
        "elapsed": elapsed,
        "metrics": {k: end[k] - v for k, v in before.items()},
        "post": elapsed - after if edits else None,
        "ttft": latency(
            t["first"] for t in turns if "first" in t and t["start"] > (after or 0)
        ),
        "dispatch": latency(t["start"] for t in turns),
        "proposal": ms("tool.proposed"),
        "repeated": sum(
            any(p["symbol"] == r["symbol"] and "done" in p for p in calls[:j])
            for j, r in enumerate(calls)
        ),
        "calls": calls,
        "turns": turns,
        "trace": json.loads(sdk.dump_trace(result)),
    }


def summary(rows):
    print("vLLM totals", json.dumps(check_dflash(rows), sort_keys=True))
    for scenario, delay in dict.fromkeys((r["scenario"], r["delay"]) for r in rows):
        group = [r for r in rows if (r["scenario"], r["delay"]) == (scenario, delay)]
        paired = {
            r["job"]
            for r in group
            if r["ok"]
            and any(
                z["job"] == r["job"] and z["arm"] != r["arm"] and z["ok"] for z in group
            )
        }
        for arm in ARMS:
            subset = [r for r in group if r["arm"] == arm]
            matched = [r for r in subset if r["job"] in paired]
            stats = {}
            for k in ("dispatch", "ttft", "proposal", "post", "elapsed"):
                vals = [r[k] for r in matched if r[k] is not None]
                if vals:
                    stats[k] = [round(f(vals), 2) for f in (mean, median)]
            print(
                scenario,
                delay,
                arm,
                f"{sum(r['ok'] for r in subset)}/{len(subset)}",
                "repeated",
                sum(r["repeated"] for r in subset),
                "matched",
                len(matched),
                stats,
            )


async def main(args):
    path = args.output
    if args.report:
        summary([json.loads(s) for s in path.read_text().splitlines()])
        return
    data = {}
    for symbol in NAMES:
        info = sdk_long.index(symbol)["open_symbol"]
        data[symbol] = {
            "symbol": symbol,
            "definition_line": info["line"],
            "source": info["source"],
        }
    async with httpx.AsyncClient(base_url=URL, trust_env=False, timeout=15) as client:
        models = (await client.get("/v1/models")).raise_for_status().json()["data"]
        assert [m["id"] for m in models] == [MODEL]
        rows = []
        with path.open("x") as f:
            for i in args.indices:
                for n, scenario in enumerate(args.scenarios):
                    for delay in [0, 250] if scenario == "cancel" else [0]:
                        for arm in list(ARMS)[
                            :: (-1 if (i + n + bool(delay)) % 2 else 1)
                        ]:
                            row = await run(client, data, scenario, i, arm, delay)
                            row["input_sha256"] = digest(data)
                            rows.append(row)
                            print(
                                json.dumps(row, ensure_ascii=False), file=f, flush=True
                            )
                            if len(rows) == 2:
                                check_dflash(rows)
                            print(
                                i,
                                scenario,
                                delay,
                                arm,
                                row["status"],
                                row["drafts"],
                                row["expected"],
                                [t["symbol"] for t in row["calls"]],
                                round(row["elapsed"]),
                                flush=True,
                            )
        summary(rows)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("output", type=Path)
    parser.add_argument("--report", action="store_true")
    parser.add_argument("--indices", type=int, nargs="+", default=range(len(NAMES)))
    parser.add_argument(
        "--scenarios",
        nargs="+",
        choices=(*SCENARIOS, "cancel"),
        default=(*SCENARIOS, "cancel"),
    )
    asyncio.run(main(parser.parse_args()))
