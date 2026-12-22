"""Replay a native SDK trial at its observed receipt boundaries, without a model."""

import argparse
import asyncio
import csv
import gzip
import io
import json
from contextlib import aclosing
from pathlib import Path
from tempfile import TemporaryDirectory

import sdk_native as trial
import sdk_native_report as report
from agent_02 import fingerprint
from asynctool_native_audit import service
from asynctool_native_run import checksum, load, read, write

from streampilot import Agent, Finish, Receipt, Text, ToolCall, Turn
from streampilot.agent import replay_trace
from streampilot.providers.streaming import usage


def response_id(record):
    frames = record["frames"]
    return frames[-1 if record["usage"] else 0][1]["response"]["id"]


async def replay_model(case, record, turn, *, cut=False):
    """Use the release protocol for both the request and response side of this turn."""
    frames = record["frames"]
    times = [record["start"], *(ns for ns, _ in frames), record["end"]]
    if sorted(times) != times or not frames or "error" in record:
        raise ValueError("missing frames, transport error or invalid wire clock")
    last = frames[-1][1]
    if cut:
        # A streaming client can close the generator on the ninth tool call.
        # Verify the prefix only. Never invent a response.completed or usage.
        if (
            record["usage"] != {}
            or frames[0][1]["type"] != "response.created"
            or frames[0][1]["response"]["model"] != trial.QWEN4
            or last["type"] != "response.output_item.done"
            or last["item"]["type"] != "function_call"
        ):
            raise ValueError("invalid tool limit cutoff")
    else:
        if last["type"] != "response.completed":
            raise ValueError("missing end of stream")
        final = last["response"]
        if (
            final["model"] != trial.QWEN4
            or usage(final["usage"], chat=False) != record["usage"]
        ):
            raise ValueError("model name or usage changed")
    if not response_id(record):
        raise ValueError("missing model response id")
    emitted = []

    async def replay(request):
        if fingerprint(request) != record["request"]:
            raise ValueError("model input changed")
        for ns, frame in frames:
            emitted.append(ns)
            yield frame

    adapter = Agent(
        replay, case.tools(None), verify=None, protocol=trial.PROTOCOL
    ).adapter()
    proposed = []
    async with aclosing(adapter(turn)) as stream:
        async for p in stream:
            proposed.append((emitted[-1], p))
            if cut and len(emitted) == len(frames):
                break
    if cut and (not proposed or not isinstance(proposed[-1][1], ToolCall)):
        raise ValueError("cutoff without a complete call")
    return proposed


async def inspect(case, job, record):
    if job != record["job"]:
        raise ValueError("trial does not match plan")
    events = replay_trace(json.dumps(record["trace"]))
    turns, calls = record["turns"], record["calls"]
    models = dict(
        zip(
            (e.source for e in events if e.kind == "inference.started"),
            turns,
            strict=True,
        )
    )
    reads = dict(
        zip((e.source for e in events if e.kind == "tool.started"), calls, strict=True)
    )
    offset, elapsed = record["trace_offset_ns"], record["elapsed_ns"]
    if not 0 <= offset < offset + events[-1].at_ns <= elapsed:
        raise ValueError("trace outside measurement")
    pending, actions, receipts, candidates = set(), {}, [], []
    errors, early, proposed, incomplete = 0, 0, 0, 0
    for event in events:
        kind, source, when = event.kind, event.source, event.at_ns + offset
        if event.revision != 1 or kind.startswith(("write.", "evidence.")):
            raise ValueError("unexpected control in read-only trace")
        if kind == "inference.started":
            item = models[source]
            if pending or not when <= item["start"] <= item["end"] <= elapsed:
                raise ValueError("inference while pending or outside time window")
            turn = Turn(
                1, source, int(event.detail), (case.goal,), tuple(receipts), (), ()
            )
            cut = not item["usage"]
            if cut:
                if (
                    job["policy"] != "C"
                    or item is not turns[-1]
                    or events[-1].kind != "run.blocked"
                    or events[-1].detail != "TOOL_LIMIT"
                ):
                    raise ValueError("unexpected incomplete stream")
                incomplete += 1
            output = await replay_model(case, item, turn, cut=cut)
            i = 0
            for ns, p in output:
                if isinstance(p, ToolCall):
                    i += 1
                    actions[f"{source}.t{i}"] = (ns, p, item["end"])
            if output and isinstance(output[-1][1], Finish) and not i:
                candidates.append(
                    "".join(p.text for _, p in output if isinstance(p, Text))
                )
        elif kind == "inference.completed" and (
            not models[source]["usage"] or models[source]["end"] > when
        ):
            raise ValueError("model completed before transport ended")
        elif kind == "tool.proposed":
            proposed += 1
            pending.add(source)
            if actions[source][0] > when:
                raise ValueError("tool proposed before complete call arrived")
        elif kind == "tool.started":
            r = reads[source]
            _, call, end = actions[source]
            if source not in pending or case.key(call) != r["key"] or r["start"] < when:
                raise ValueError("unexpected read or authorization")
            if r["start"] < end:
                early += 1
                if job["policy"] == "B":
                    raise ValueError("buffered policy dispatched while streaming")
        elif kind.startswith("tool.") and kind != "tool.retired":
            pending.remove(source)
            call = actions[source][1]
            if kind == "tool.completed":
                r = reads[source]
                if (
                    case.value(r["key"]) != r["value"]
                    or not r["start"] <= r["end"] <= when
                    or r["end"] - r["start"] + 1_000_000
                    < job["delay_ms"][r["key"]] * 1_000_000
                ):
                    raise ValueError("read result or delay mismatch")
                receipts.append(Receipt(source, call, r["value"]))
            else:
                errors += 1
                if kind == "tool.denied" and case.key(call) is not None:
                    raise ValueError("permitted call denied")
                if kind != "tool.discarded":
                    receipts.append(
                        Receipt(source, call, error=kind.split(".")[1].upper())
                    )
    if pending or candidates != record["candidates"] or len(candidates) > 1:
        raise ValueError("unfinished reads or answer mismatch")
    if events[-1].detail == "TOOL_LIMIT":
        # Both loops check this limit before recording the excess proposal.
        limit = trial.LIMITS.max_tools
        if (
            proposed != limit
            or len(actions) <= limit
            or list(actions.values())[limit][0] > events[-1].at_ns + offset
            or (incomplete and len(actions) != limit + 1)
        ):
            raise ValueError("tool limit not supported by the wire trace")
    answer = candidates[0] if candidates else None
    validated = case.verified(receipts, answer)
    published = events[-1].kind == "run.completed"
    if (
        published != validated
        or record["published"] != (answer if validated else None)
        or (published and proposed != len(actions))
    ):
        raise ValueError("unaudited answer or missing proposal")
    strict = published and not errors
    return {
        "case": case.name,
        "domain": case.domain,
        "profile": job["profile"],
        "policy": job["policy"],
        "wave": job["wave"],
        "lane": job["lane"],
        "slow_index": job["slow_index"],
        "strict": int(strict),
        "correct": int(case.answer(answer)),
        "reason": events[-1].detail,
        "started": record["started"],
        "elapsed": elapsed / 1e9,
        "score": elapsed / 1e9 if strict else trial.TIMEOUT,
        "turns": len(turns),
        "incomplete": incomplete,
        "proposed": proposed,
        "calls": len(calls),
        "errors": errors,
        **{
            k: sum(t["usage"][k] for t in turns if t["usage"])
            for k in ("input_tokens", "output_tokens")
        },
        "tokens": sum(t["usage"]["total_tokens"] for t in turns if t["usage"]),
        "early_reads": early,
        "lead": max(0, turns[0]["end"] - calls[0]["start"]) / 1e9 if calls else 0,
        "gap": (turns[1]["start"] - turns[0]["end"]) / 1e9 if len(turns) > 1 else 0,
        "first_request": turns[0]["request"],
    }


def pack(folder, root, plan):
    if plan != read(folder / "manifest.json"):
        raise ValueError("frozen SDK configuration changed")
    paths = sorted(folder.glob("wave-*.json.gz"))
    if len(paths) != len(plan["jobs"]) // plan["clients"]:
        raise ValueError("missing waves")
    (samples,) = folder.glob("server-*.jsonl")
    root.mkdir(parents=True, exist_ok=False)
    write(root / "manifest.json", plan)
    with gzip.GzipFile(str(root / "sessions.jsonl.gz"), "xb", mtime=0) as f:
        for path in paths:
            for row in load(path):
                f.write(
                    json.dumps(
                        row, ensure_ascii=False, allow_nan=False, separators=(",", ":")
                    ).encode()
                    + b"\n"
                )
    (root / "server.jsonl.gz").write_bytes(gzip.compress(samples.read_bytes(), mtime=0))


async def verify(root, plan, cases, *, create=False):
    if read(root / "manifest.json") != plan:
        raise ValueError("archived manifest changed")
    rows, ids = [], set()
    with gzip.open(root / "sessions.jsonl.gz", "rb") as f:
        for job, record in zip(plan["jobs"], map(json.loads, f), strict=True):
            rows.append(await inspect(cases[job["case"]], job, record))
            for t in record["turns"]:
                key = response_id(t)
                if key in ids:
                    raise ValueError("duplicate model response")
                ids.add(key)
    n = plan["clients"]
    for i in range(n, len(rows), n):
        if max(r["started"] + r["elapsed"] for r in rows[i - n : i]) > min(
            r["started"] for r in rows[i : i + n]
        ):
            raise ValueError("overlapping waves")
    with TemporaryDirectory() as folder:
        samples = Path(folder) / "server.jsonl"
        samples.write_bytes(gzip.decompress((root / "server.jsonl.gz").read_bytes()))
        counters = service(samples, rows, incomplete=sum(r["incomplete"] for r in rows))
        if counters["model"] != plan["model"] or counters["requests"] != len(ids):
            raise ValueError("server does not match trial")
    out = io.StringIO()
    writer = csv.DictWriter(out, fieldnames=list(rows[0]), lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)
    path = root / "outcomes.csv"
    if create:
        with path.open("xb") as f:
            f.write(out.getvalue().encode())
    if path.read_bytes() != out.getvalue().encode():
        raise ValueError("outcomes changed")
    data = report.summary(path)
    if create:
        write(root / "summary.json", data)
    if data != read(root / "summary.json"):
        raise ValueError("statistics changed")
    evidence = {
        "server": counters,
        "sessions": len(rows),
        "responses": len(ids),
        "sha256": {
            name: checksum(root / name)
            for name in (
                "manifest.json",
                "sessions.jsonl.gz",
                "server.jsonl.gz",
                "outcomes.csv",
                "summary.json",
            )
        },
    }
    if create:
        write(root / "evidence.json", evidence)
    if evidence != read(root / "evidence.json"):
        raise ValueError("SDK evidence changed")
    print("Replayed", len(rows), "sessions and", len(ids), "model requests")


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--wheel", required=True, type=Path)
    cli.add_argument("--root", default=report.ROOT, type=Path)
    cli.add_argument("--publish", type=Path, help="archive a new trial and check it")
    args = cli.parse_args()
    cases = trial.questions()
    plan = trial.manifest(args.wheel, cases)
    if args.publish:
        pack(args.publish, args.root, plan)
    asyncio.run(verify(args.root, plan, cases, create=bool(args.publish)))


if __name__ == "__main__":
    main()
