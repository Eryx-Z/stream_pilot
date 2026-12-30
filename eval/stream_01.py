"""Narrow v0.1 probe. SSE text carries line-delimited proposals for three fixture reads.

No business writes, native tool deltas, untrusted prompts or public streaming.
The model selects the reads. Only the fixture adapter knows their returned values.
"""

import argparse
import asyncio
import json
from collections import Counter
from contextlib import aclosing
from dataclasses import asdict
from pathlib import Path
from time import monotonic_ns

from streampilot_benchmarks._json import digest

from streampilot.agent import AgentRuntime, Limits, ReadTool, decode
from streampilot.agent.local import chat_text, options
from streampilot.providers.endpoints import QWEN4

FACTS = {"flight": "SP417", "weather": "18 C", "hotel": "Harbor Inn"}
GOAL = "Look up the flight, weather and hotel for Osaka. Report all three results."
READ = """Use only newline-delimited JSON. No Markdown, commentary or arrays.
Available independent read-only tools: flight, weather, hotel.
For each requested lookup not already returned, output exactly one line with this format:
{"type":"TOOL_CALL","name":"tool name","arguments":{"city":"Osaka"}}
Use the actual tool name. Put all requested calls on separate lines in this response."""
CLOSE = """Return exactly two lines of JSON. No Markdown or arrays.
First output {"type":"TEXT","text":"your answer"} with all three returned values copied exactly.
On the next line output {"type":"FINISH"}."""
SETTINGS = options()


def _unique(pairs):
    fields = dict(pairs)
    if len(fields) != len(pairs):
        raise ValueError("duplicate trace field")
    return fields


def live(chat, counts):
    return chat_text(chat, base_url="http://127.0.0.1:18085/v1", counts=counts)


async def fixture_read(name):
    return FACTS[name]


async def fixture(chat, counts):
    """Use the same wire protocol offline. Force two pre-EOS scheduling opportunities."""
    if len(chat) == 2:
        for i, name in enumerate(FACTS):
            frame = {"type": "TOOL_CALL", "name": name, "arguments": {"city": "Osaka"}}
            yield json.dumps(frame) + ("\n" if i < 2 else "")
            if i < 2:
                await asyncio.sleep(0)
                await asyncio.sleep(0)
    else:
        yield json.dumps({"type": "TEXT", "text": " / ".join(FACTS.values())}) + "\n"
        yield '{"type":"FINISH"}'


def prompt(history, known):
    return [
        {"role": "system", "content": CLOSE if known == FACTS else READ},
        *history,
    ]


def grant(turn, call):
    return call.arguments == {"city": "Osaka"} and all(
        r.call.name != call.name for r in turn.receipts
    )


def verified(turn, text):
    values = {r.call.name: r.value for r in turn.receipts if not r.error}
    return values == FACTS and all(v in text for v in values.values())


async def run(model=fixture, *, read=fixture_read):
    """The adapter owns the script, tool contracts and model telemetry only."""
    origin = monotonic_ns()
    turns = []
    history = [{"role": "user", "content": GOAL}]

    async def generate(turn):
        known = {r.call.name: r.value for r in turn.receipts if not r.error}
        if turns:
            history.extend(
                [
                    {
                        "role": "assistant",
                        "content": "".join(d[1] for d in turns[-1]["deltas"]),
                    },
                    {"role": "user", "content": json.dumps(known, sort_keys=True)},
                ]
            )
        chat = prompt(history, known)
        trace = {
            "id": turn.inference_id,
            "input_seq": turn.input_seq,
            "request": digest(chat),
            "deltas": [],
            "usage": {},
        }
        turns.append(trace)

        async def chunks():
            async with aclosing(model(chat, trace["usage"])) as source:
                async for delta in source:
                    if delta:
                        trace["deltas"].append([monotonic_ns() - origin, delta])
                        yield delta
            trace["eos_ns"] = monotonic_ns() - origin

        async with aclosing(decode(chunks())) as stream:
            async for frame in stream:
                yield frame

    async def execute(call):
        return await read(call.name)

    runtime = AgentRuntime(
        generate,
        {name: ReadTool(execute, grant) for name in FACTS},
        verify=verified,
        limits=Limits(max_requests=4, max_tools=3),
    )
    result = await runtime.run(GOAL, timeout=90)
    return {
        "provider": QWEN4 if model is live else "fixture",
        "options": SETTINGS if model is live else None,
        "turns": turns,
        "events": [asdict(e) | {"at_ns": e.at_ns - origin} for e in result.events],
        "receipts": [asdict(r) for r in result.receipts],
        "result": result.status,
        "reason": result.reason,
        "answer": result.text,
        "elapsed_ns": monotonic_ns() - origin,
    }


def frames(trace):
    """Independently locate the first wire delimiter for each proposed action."""
    pending = ""
    for when, chunk in trace["deltas"]:
        *lines, pending = (pending + chunk).split("\n")
        for line in lines:
            if line.strip():
                yield when, json.loads(line, object_pairs_hook=_unique)
    if pending.strip():
        yield trace["eos_ns"], json.loads(pending, object_pairs_hook=_unique)


def timeline(record):
    """Merge client-side wire markers with the scheduler's event clock."""
    rows = [
        (e["at_ns"], e["kind"], e["source"], e["detail"])
        for e in record["events"]
        if not e["kind"].startswith("park.")
    ]
    for trace in record["turns"]:
        rows.append((trace["deltas"][-1][0], "last.delta", trace["id"], ""))
        rows.append((trace["eos_ns"], "stream.eos", trace["id"], ""))
    return sorted(rows, key=lambda row: row[0])


def audit(record):
    """Count worker starts before the last nonempty model delta, excluding EOS."""
    history = [{"role": "user", "content": GOAL}]
    known = {}
    overlap = 0
    if (
        record["result"] != "COMPLETED"
        or record["reason"] != "VERIFIED"
        or record["provider"] not in ("fixture", QWEN4)
        or record["options"] != (SETTINGS if record["provider"] == QWEN4 else None)
        or len(record["receipts"]) != 3
        or not 2 <= len(record["turns"]) <= 4
    ):
        raise ValueError("incomplete run")
    events = record["events"]
    last = 0
    phase = None
    observed = Counter()
    for seq, event in enumerate(events, 1):
        if (
            event["seq"] != seq
            or event["revision"] != 1
            or not last <= event["at_ns"] <= record["elapsed_ns"]
        ):
            raise ValueError("out-of-order trace")
        last = event["at_ns"]
        kind = event["kind"]
        if kind in ("park.start", "idle.start"):
            if phase or not event["detail"]:
                raise ValueError("missing wakeup source")
            phase = kind.split(".")[0]
        elif kind in ("park.end", "idle.end"):
            if not event["detail"] or kind != f"{phase}.end":
                raise ValueError("unpaired wakeup")
            phase = None
        else:
            observed[kind] += 1
    if (
        not events
        or phase
        or events[0]["kind"] != "user.message"
        or events[-1]["kind"] != "run.completed"
        or events[-1]["detail"] != "VERIFIED"
    ):
        raise ValueError("missing boundaries")
    expected = {
        k: len(record["turns"]) for k in ("inference.started", "inference.completed")
    }
    expected.update({k: 3 for k in ("tool.proposed", "tool.started", "tool.completed")})
    expected.update(
        {k: 1 for k in ("user.message", "finish.proposed", "run.completed")}
    )
    if observed != expected:
        raise ValueError("event count mismatch")

    def find(kind, key):
        (one,) = (e for e in events if e["kind"] == kind and e["source"] == key)
        return one

    end = 0
    seq = 1
    for i, trace in enumerate(record["turns"], 1):
        key = f"m{i}"
        start = find("inference.started", key)
        stop = find("inference.completed", key)
        if (
            trace["id"] != key
            or trace["request"] != digest(prompt(history, known))
            or trace["input_seq"] != seq
            or start["detail"] != str(seq)
            or not end <= start["at_ns"] <= trace["eos_ns"] <= stop["at_ns"]
        ):
            raise ValueError("input or time mismatch")
        counts = trace["usage"]
        if record["provider"] == QWEN4:
            if not all(
                type(counts.get(k)) is int and counts[k] > 0
                for k in ("input_tokens", "output_tokens", "total_tokens")
            ) or (
                counts["input_tokens"] + counts["output_tokens"]
                != counts["total_tokens"]
            ):
                raise ValueError("invalid usage")
        elif counts:
            raise ValueError("unexpected usage")
        last = start["at_ns"]
        for when, delta in trace["deltas"]:
            if not last <= when <= trace["eos_ns"] or not delta:
                raise ValueError("invalid delta")
            last = when
        end = stop["at_ns"]
        proposals = list(frames(trace))
        if i == len(record["turns"]):
            if (
                known != FACTS
                or not all(v in record["answer"] for v in FACTS.values())
                or [f for _, f in proposals]
                != [{"type": "TEXT", "text": record["answer"]}, {"type": "FINISH"}]
                or not proposals[-1][0] <= find("finish.proposed", key)["at_ns"] <= end
            ):
                raise ValueError("unverified finish")
        else:
            for n, (sealed, frame) in enumerate(proposals, 1):
                source = f"{key}.t{n}"
                proposed = find("tool.proposed", source)
                begun = find("tool.started", source)
                completed = find("tool.completed", source)
                name = begun["detail"]
                (receipt,) = (r for r in record["receipts"] if r["call_id"] == source)
                if (
                    name not in FACTS
                    or name in known
                    or proposed["detail"] != name
                    or frame
                    != {
                        "type": "TOOL_CALL",
                        "name": name,
                        "arguments": {"city": "Osaka"},
                    }
                    or receipt["call"] != {"name": name, "arguments": {"city": "Osaka"}}
                    or receipt["value"] != FACTS[name]
                    or receipt["error"] is not None
                    or not sealed
                    <= proposed["at_ns"]
                    <= begun["at_ns"]
                    <= completed["at_ns"]
                ):
                    raise ValueError("unverified read")
                seq = max(seq, completed["seq"])
                end = max(end, completed["at_ns"])
                overlap += begun["at_ns"] < last
                known[name] = receipt["value"]
            history.extend(
                [
                    {
                        "role": "assistant",
                        "content": "".join(d[1] for d in trace["deltas"]),
                    },
                    {"role": "user", "content": json.dumps(known, sort_keys=True)},
                ]
            )
    return overlap


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--timeline",
        action="store_true",
        help="show client events in elapsed milliseconds",
    )
    group = parser.add_mutually_exclusive_group()
    group.add_argument("--verify", type=Path)
    group.add_argument(
        "--live-out", type=Path, help="query the forwarded Qwen4 endpoint"
    )
    args = parser.parse_args()
    if args.verify:
        record = json.loads(args.verify.read_bytes(), object_pairs_hook=_unique)
    elif args.live_out:
        with args.live_out.open("x", encoding="utf-8") as out:
            record = asyncio.run(run(live))
            json.dump(record, out, indent=2, ensure_ascii=False)
            out.write("\n")
    else:
        record = asyncio.run(run())
    print(
        len(record["turns"]),
        "inferences,",
        len(record["receipts"]),
        "reads,",
        audit(record),
        "tool starts before last model delta",
    )
    print(record["answer"])
    if args.timeline:
        for ns, kind, source, detail in timeline(record):
            print(f"{ns / 1e6:10.3f} ms  {kind:20} {source:8} {detail}".rstrip())
