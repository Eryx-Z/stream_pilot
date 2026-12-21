"""Reconstruct repository task inputs, permissions, evidence and paired wall times."""

import argparse
import asyncio
import json
from collections import Counter
from pathlib import Path
from statistics import fmean, median

import architecture_repo as repo
from agent_02 import fingerprint
from architecture_report import DRAWS, compare
from eryx_diagnosis import TERMINAL
from eryx_mini import overlapping_turns, service
from stream_audit import sealed_calls
from stream_benchmark import LIMITS
from stream_report import decompose
from stream_score import adjudicate
from stream_trial import checksum, seal

from streampilot.agent import (
    Agent,
    Finish,
    Pending,
    Receipt,
    Text,
    ToolCall,
    Turn,
    replay_trace,
)
from streampilot.agent.local import options
from streampilot.providers.streaming import QWEN4, valid_usage

COMPARISONS = ("DB", "CB", "DC")


async def audit(job, row, expected):
    """Check one immutable trajectory. Never execute a recorded command or filename."""
    if (
        row["names"] != job
        or row["case"] != job["symbol"]
        or row["model"] != QWEN4
        or row["options"] != options()
    ):
        raise ValueError("changed input or assignment")
    events = replay_trace(json.dumps(row["trace"]))
    turns = row["turns"]
    if not 1 <= len(turns) <= LIMITS.max_requests:
        raise ValueError("request budget")
    frames = {}
    times = {(e.source, e.kind): e.at_ns for e in events}
    elapsed = events[-1].at_ns
    usage = Counter()
    for i, (message, wire) in enumerate(zip(turns, row["wire"], strict=True), 1):
        source = f"m{i}"
        start, end = wire["start"], min(wire["end"], elapsed)
        if not times[source, "inference.started"] <= start <= end:
            raise ValueError("request time")
        if message["output"] and not start <= wire["first"] <= wire["last"] <= end:
            raise ValueError("wire time")
        if message["eos"]:
            if not valid_usage(message["usage"]) or message["usage"].get(
                "cached_tokens", 0
            ):
                raise ValueError("token counts")
            usage.update(message["usage"])
        elif message["usage"] or i != len(turns) or events[-1].kind != "run.blocked":
            raise ValueError("unexpected incomplete stream")
        arm = "buffered" if job["policy"] == "B" else "stream"
        frames.update(sealed_calls(source, message, wire, arm))

    file, line = expected
    oracle = {
        "run_check": repo.EXPECTED[job["check"]],
        "locate": file,
        "definition": line,
    }
    registry = repo.tools(job, None)
    pending, active, snapshots, replies = {}, {}, {}, {}
    receipts, partial, observed = [], set(), []
    calls = iter(row["calls"])

    async def replay(messages):
        if fingerprint(messages) != message["input"]:
            raise ValueError("changed model input")
        if (source, "inference.completed") in times:
            if not message["eos"] or wire["end"] > times[source, "inference.completed"]:
                raise ValueError("premature completion")
            yield message["output"]

    generate = Agent(replay, registry, verify=lambda *_: False).adapter()
    for e in events:
        source, kind = e.source, e.kind
        if e.revision != 1 or kind.startswith(("write.", "evidence.")):
            raise ValueError("unexpected revision or side effect")
        # dump_trace clears tool names. Bind the actual dispatch to the
        # decoded proposal below, never to arbitrary detail on an event.
        if kind in ("tool.proposed", "tool.started") and e.detail:
            raise ValueError("unredacted tool detail")
        if kind == "inference.started":
            if pending:
                if job["policy"] != "D":
                    raise ValueError("unexpected partial wakeup")
                partial.add(source)
            message, wire = turns[len(snapshots)], row["wire"][len(snapshots)]
            snapshot = Turn(
                1,
                source,
                int(e.detail),
                (repo.goal(job),),
                tuple(receipts),
                tuple(pending.values()),
                (),
            )
            snapshots[source] = snapshot
            replies[source] = [frame async for frame in generate(snapshot)]
            observed = []
        elif kind == "inference.completed":
            if observed != [f for f in replies[source] if isinstance(f, ToolCall)]:
                raise ValueError("changed proposals")
        elif kind == "tool.proposed":
            call, release = frames[source]
            if release > e.at_ns:
                raise ValueError("premature tool call")
            pending[source] = Pending(source, call)
            observed.append(call)
        elif kind == "tool.started":
            call = pending[source].call
            origin = source.partition(".")[0]
            if job["policy"] == "B" and e.at_ns < times[origin, "inference.completed"]:
                raise ValueError("round-based dispatch before completion")
            if call.name not in registry or not registry[call.name].authorize(
                snapshots[origin], call
            ):
                raise ValueError("unauthorized call")
            record = next(calls)
            if record["name"] != call.name or record["start"] < e.at_ns:
                raise ValueError("changed tool or start")
            active[source] = record
            if len(active) > repo.SLOTS:
                raise ValueError("tool concurrency")
        elif kind in TERMINAL:
            call = pending.pop(source).call
            record = active.pop(source, None)
            if record and record["start"] > e.at_ns:
                raise ValueError("negative duration")
            if kind == "tool.completed":
                if (
                    not record
                    or not record["start"] <= record["stop"] <= e.at_ns
                    or record["value"] != oracle[call.name]
                ):
                    raise ValueError("incorrect tool receipt")
                receipts.append(Receipt(source, call, record["value"]))
            elif kind != "tool.discarded":
                if (
                    kind == "tool.denied"
                    and call.name in registry
                    and registry[call.name].authorize(
                        snapshots[source.partition(".")[0]], call
                    )
                ):
                    raise ValueError("incorrect denial")
                receipts.append(Receipt(source, call, error=kind.split(".")[1].upper()))
    if (
        pending
        or active
        or next(calls, None)
        or len(snapshots) != len(turns)
        or sum(e.kind == "tool.proposed" for e in events) > LIMITS.max_tools
    ):
        raise ValueError("unmatched tool calls or requests")
    success = events[-1].kind == "run.completed"
    if success:
        last = events[-2].source
        answer = replies[last]
        visible = snapshots[last]
        if (
            not answer
            or not isinstance(answer[-1], Finish)
            or not all(isinstance(f, Text) and not f.question for f in answer[:-1])
            or "".join(f.text for f in answer[:-1]) != row["answer"]
            or visible.pending
            or visible.receipts != tuple(receipts)
            or not repo.verified(job, expected, receipts, row["answer"])
        ):
            raise ValueError("unsupported final answer")
    elif row["answer"] is not None:
        raise ValueError("published an unverified answer")
    strict, cost = adjudicate(row["trace"]["events"], success)
    checks = [
        (c["start"], c["stop"])
        for c in row["calls"]
        if c["name"] == "run_check" and "stop" in c
    ]
    return {
        **job,
        "strict": int(strict),
        "elapsed_ns": elapsed,
        "cost_ns": cost,
        "terminal": events[-1].detail,
        "check_ns": sum(stop - start for start, stop in checks),
        "request_ns": sum(min(w["end"], elapsed) - w["start"] for w in row["wire"]),
        "definition_during_check": int(
            any(
                start <= tool["start"] < stop
                for tool in row["calls"]
                if tool["name"] == "definition"
                for start, stop in checks
            )
        ),
        "requests": len(turns),
        "tools": len(row["calls"]),
        "input_tokens": usage["input_tokens"],
        "output_tokens": usage["output_tokens"],
        "incomplete": sum(not t["eos"] for t in turns),
        "partial": len(partial),
        "overlap_turns": overlapping_turns(row),
        "check_first_actual": bool(
            row["calls"] and row["calls"][0]["name"] == "run_check"
        ),
        "stale_finishes": sum(e.kind == "finish.stale" for e in events),
    }


def totals(rows):
    return {
        "cases": len(rows),
        "mean_cost_s": fmean(r["cost_ns"] for r in rows) / 1e9,
        "mean_request_s": fmean(r["request_ns"] for r in rows) / 1e9,
        "mean_check_s": fmean(r["check_ns"] for r in rows) / 1e9,
        "median_check_s": median(r["check_ns"] for r in rows) / 1e9,
        "terminals": Counter(r["terminal"] for r in rows),
        **{
            key: sum(r[key] for r in rows)
            for key in (
                "strict",
                "requests",
                "tools",
                "partial",
                "overlap_turns",
                "definition_during_check",
                "stale_finishes",
                "input_tokens",
                "output_tokens",
                "incomplete",
                "check_first_actual",
            )
        },
    }


def summarize(rows, *, draws=DRAWS):
    checks = ("tests", "lint")
    pairs = {}
    for row in rows:
        key = row["symbol"], row["check"]
        group = pairs.setdefault(key, {})
        if row["policy"] in group:
            raise ValueError("duplicate assignment")
        group[row["policy"]] = row
    names = list(dict.fromkeys(k[0] for k in pairs))
    if (
        not names
        or len(pairs) != 2 * len(names)
        or any(
            pairs.get((n, c), {}).keys() != set("BCD") for n in names for c in checks
        )
    ):
        raise ValueError("incomplete symbol")

    def contrasts(groups):
        return {
            f"{p}_vs_{b}": compare([(g[b], g[p]) for g in groups], draws)
            for p, b in COMPARISONS
        }

    profiles = {}
    for check in checks:
        groups = [pairs[n, check] for n in names]
        profiles[check] = {
            "policies": {p: totals([g[p] for g in groups]) for p in "BCD"},
            "comparisons": contrasts(groups),
            "both": {
                f"{p}_vs_{b}": decompose(
                    [
                        {"buffered": g[b], "stream": g[p]}
                        for g in groups
                        if g[b]["strict"] and g[p]["strict"]
                    ]
                )
                for p, b in COMPARISONS
            },
            "by_mention": {
                label: contrasts(subset)
                for flag, label in ((True, "check_first"), (False, "locate_first"))
                if (subset := [g for g in groups if g["B"]["check_first"] == flag])
            },
        }

    # Resample whole symbols, keeping both checks together in every draw.
    def combined(n, p):
        items = [pairs[n, c][p] for c in checks]
        return {
            "cost_ns": sum(r["cost_ns"] for r in items),
            "elapsed_ns": sum(r["elapsed_ns"] for r in items),
            "requests": sum(r["requests"] for r in items),
            "strict": int(all(r["strict"] for r in items)),
        }

    pooled = contrasts([{p: combined(n, p) for p in "BCD"} for n in names])
    # Each observation contains two checks. Report mean seconds per session.
    mixture = {
        key: {
            "symbols": len(names),
            "mean_saved_s": value["mean_saved_s"] / 2,
            "fraction_saved": value["fraction_saved"],
            "ci95_s": [v / 2 for v in value["ci95_s"]],
            "extra_requests": value["extra_requests"],
        }
        for key, value in pooled.items()
    }
    overall = mixture["D_vs_B"]
    quality = all(
        v["policies"]["D"]["strict"] >= v["policies"]["B"]["strict"]
        for v in profiles.values()
    )
    return {
        "profiles": profiles,
        "bootstrap_draws": draws,
        "combined": mixture,
        "primary": {
            **overall,
            "positive": quality and overall["ci95_s"][0] > 0,
        },
    }


async def report(folder, *, create):
    path = folder / "manifest.json"
    plan = repo.manifest()
    seal(path, plan)
    stamp = checksum(path)
    journal = folder / "trials.jsonl"
    rows = list(repo.committed(journal, plan["jobs"], stamp))
    if len(rows) != len(plan["jobs"]):
        raise ValueError("incomplete study")
    for check, expected in repo.EXPECTED.items():
        if await repo.check_repo(check) != expected:
            raise ValueError(f"changed repository check {check}")
    directory = repo.symbols()
    table = []
    inputs = {}
    for i, row in enumerate(rows):
        job = plan["jobs"][i]
        key = job["symbol"], job["check"]
        try:
            result = await audit(job, row, directory[job["symbol"]])
        except Exception as exc:
            raise ValueError(f"invalid repository trial {i}") from exc
        initial = row["turns"][0]["input"]
        if inputs.setdefault(key, initial) != initial:
            raise ValueError("unequal initial inputs")
        table.append(result)
    data = summarize(table)
    data.update(
        service=service(folder / "service.jsonl.gz", data),
        manifest_sha256=stamp,
        trials_sha256=checksum(journal),
    )
    seal(folder / "sessions.json", table, create=create)
    seal(folder / "summary.json", data, create=create)
    print(f"{len(table)} sessions checked", json.dumps(data["primary"], indent=2))


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    cli.add_argument("--root", type=Path, required=True)
    action = cli.add_mutually_exclusive_group(required=True)
    action.add_argument("--verify", action="store_true")
    action.add_argument("--create", action="store_true")
    args = cli.parse_args()
    asyncio.run(report(args.root, create=args.create))
