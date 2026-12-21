"""Verify paired dispatch evidence and regenerate the analysis without model access."""

import argparse
import asyncio
import csv
import gzip
import io
import json
import os
from collections import Counter, defaultdict, deque
from functools import cache, partial
from pathlib import Path
from random import Random

import agent_02
from stream_benchmark import LIMITS, SEED, TOOL_SEED, action, session
from stream_report import paired, summarize
from stream_score import controls, upstream
from stream_trial import (
    DEFAULT,
    ROOT,
    calculate,
    checksum,
    inputs,
    manifest,
    seal,
    single_draw,
    tool_rng,
)
from stream_view import render
from verify_paired import check_timings

from streampilot._json import load_object
from streampilot.agent import ToolCall, replay_trace
from streampilot.agent.local import options
from streampilot.agent.protocol import _parse
from streampilot.asynctool.agent import reference_steps
from streampilot.asynctool.policy import _invocation
from streampilot.providers.streaming import QWEN4, valid_usage


def sealed_calls(source, turn, wire, arm):
    """Derive the earliest possible handoff from the same JSON-lines protocol."""
    lines = turn["output"].split("\n")
    times = wire["lines"]
    if (
        len(times) != len(lines) - 1
        or times != sorted(times)
        or any(not wire["first"] <= t <= wire["last"] for t in times)
    ):
        raise ValueError("wire line timestamps")
    # An interrupted buffered response is never presented to the runtime.
    if arm == "buffered" and not turn["eos"]:
        return
    calls = 0
    for i, text in enumerate(lines):
        if not text.strip():
            continue
        if i == len(times) and not turn["eos"]:
            break
        try:
            proposal = _parse(text)
        except (TypeError, ValueError):
            # A rejected suffix cannot produce further accepted calls.
            break
        if isinstance(proposal, ToolCall):
            calls += 1
            release = wire["end"] if arm == "buffered" or i == len(times) else times[i]
            yield f"{source}.t{calls}", (proposal, release)


def legacy_protocol(plan):
    """Select one calculation protocol for the entire paired archive."""
    if plan["version"] == 1 and "tool_rng" not in plan:
        return True
    if plan["version"] == 2 and plan.get("tool_rng") == tool_rng():
        return False
    raise ValueError("unknown paired calculation protocol")


def legacy_read_seed(case_name, key, position):
    """Reconstruct pre-alignment evidence only. Never used by collection."""
    return Random(f"{SEED}/{case_name}/{key}/{position}").getrandbits(64)


def inspect_trial(row, job, index, stamp, *, legacy=False):
    """Rebuild accepted invocations. Never execute text copied out of the archive."""
    if (
        row["manifest"] != stamp
        or row["index"] != index
        or row["names"] != job
        or row["case"] != job["case"]
        or row["options"] != options()
        or row["model"] != QWEN4
    ):
        raise ValueError(f"wrong assignment at index {index}")
    events = replay_trace(json.dumps(row["trace"]))
    clock = {(e.source, e.kind): e.at_ns for e in events}
    elapsed = events[-1].at_ns
    sources = [e.source for e in events if e.kind == "inference.started"]
    if not 1 <= len(sources) <= LIMITS.max_requests:
        raise ValueError("wrong request count")
    frames = {}
    for source, turn, wire in zip(sources, row["turns"], row["wire"], strict=True):
        start, end = wire["start"], wire["end"]
        if not clock[source, "inference.started"] <= start <= end:
            raise ValueError("inference clock")
        if turn["output"] and not start <= wire["first"] <= wire["last"] <= min(
            end, elapsed
        ):
            raise ValueError("text clock")
        if turn["eos"]:
            if (
                end > clock.get((source, "inference.completed"), elapsed)
                or not valid_usage(turn["usage"])
                or turn["usage"].get("cached_tokens", 0)
            ):
                raise ValueError("unverified request")
        elif turn["usage"] or source != sources[-1] or events[-1].kind != "run.blocked":
            raise ValueError("unexpected incomplete response")
        frames.update(sealed_calls(source, turn, wire, job["arm"]))
    proposed = [e for e in events if e.kind == "tool.proposed"]
    if len(proposed) > LIMITS.max_tools:
        raise ValueError("tool budget")
    for e in proposed:
        if e.source not in frames or frames[e.source][1] > e.at_ns:
            raise ValueError(f"invalid release at {e.source}")

    started = [e for e in events if e.kind == "tool.started"]
    closed = {
        e.source: e
        for e in events
        if e.kind in ("tool.completed", "tool.discarded", "tool.failed", "tool.timeout")
    }
    accepted = []
    counts = Counter()
    for event, observed in zip(started, row["calls"], strict=True):
        proposal, _ = frames[event.source]
        item = action(proposal, legacy=legacy)
        key = item["id"]
        text = _invocation(item)
        seed = TOOL_SEED
        if legacy:
            seed = legacy_read_seed(job["case"], key, counts[key])
            counts[key] += 1
        if (
            key not in job["delay_ms"]
            or observed["task"] != key
            or observed["text"] != text
            or type(observed["seed"]) is not int
            or observed["seed"] != seed
        ):
            raise ValueError(f"mismatched invocation at {event.source}")
        end = closed[event.source]
        start = observed["start"]
        if not event.at_ns <= start <= end.at_ns:
            raise ValueError("tool start clock")
        if "stop" in observed:
            if (
                "value" not in observed
                or not start <= observed["stop"] <= end.at_ns
                or observed["stop"] - start + 1_000_000
                < job["delay_ms"][key] * 1_000_000
            ):
                raise ValueError("tool reply clock")
        elif "value" in observed or end.kind == "tool.completed":
            raise ValueError("missing tool result")
        accepted.append((key, text))
    return accepted


async def replay(case, row, compute, accepted, *, legacy=False):
    """Re-run the captured responses, checking fresh receipts and all input hashes."""
    # inspect_trial already validated the complete sequence against the protocol.
    # Group by subtask so replay scheduling cannot exchange two tasks' seeds.
    seeds = defaultdict(deque)
    for (task, _), call in zip(accepted, row["calls"], strict=True):
        seeds[task].append(call["seed"])
    execute = partial(
        session,
        compute=compute,
        calls=[],
        live=False,
        replay_seeds=seeds,
        legacy=legacy,
    )
    await agent_02.check(case, row["names"], row, execute=execute)
    permitted = {d["name"] for d in case.docs}
    # A rejected last turn may close before replay launches all its workers.
    # Check each actual invocation separately, even if no later turn consumed it.
    for (task, invocation), call in zip(accepted, row["calls"], strict=True):
        if invocation.partition("(")[0] not in permitted:
            raise ValueError("undeclared tool")
        if "value" in call:
            actual = await compute(case.domains[task], invocation, call["seed"])
            if call["value"] != actual:
                raise ValueError("tool result mismatch")


def server_evidence(path, rows):
    turns = [t for r in rows for t in r["turns"]]
    check_timings(path, [t["usage"] for t in turns])
    spans = [w["end"] - w["start"] for r in rows for w in r["wire"]]
    with gzip.open(path, "rt") as f:
        totals = [
            float(line.split("total time =")[1].split()[0])
            for line in f
            if "total time =" in line
        ]
    for span, duration in zip(spans, totals, strict=True):
        if not 0 < duration * 1_000_000 <= span + 1_000_000:
            raise ValueError("server time outside observed request")


def seed_exposure(public, tasks, run=single_draw, *, legacy=False):
    """Post-hoc probe. No model outputs or scores are used in selecting cases."""
    exposed = {}
    for p, task in zip(public, tasks, strict=True):
        if p.name != task["id"]:
            raise ValueError("case order mismatch")
        for sub in task["raw_data"]:
            key = sub["id"]
            for pos, step in enumerate(reference_steps(sub)[:-1]):
                args = p.domains[key], _invocation(step)
                seed = legacy_read_seed(p.name, key, pos) if legacy else TOOL_SEED
                baseline = run(*args, seed)
                if any(run(*args, seed) != baseline for seed in range(42, 50)):
                    exposed.setdefault(p.name, []).append(
                        {"task": key, "step": pos + 1, "function": step["func_name"]}
                    )
    return exposed


def upstream_miss(task, calls, score):
    """Describe a failed score, without changing the score or rerunning the agent."""
    if score["acc_final"]:
        return ""
    if not calls:
        return "no_calls"
    if score["acc_task"]:
        return "configuration"
    for sub in task["raw_data"]:
        # Match the scorer's subsequence rule, dropping only the arguments.
        names = (text.partition("(")[0] for key, text in calls if key == sub["id"])
        if any(step["func_name"] not in names for step in reference_steps(sub)):
            return "function_sequence"
    return "arguments"


async def grade(rows, accepted, public, tasks, *, legacy=False):
    cases = {p.name: p for p in public}
    # Repeated identical calculations are deterministic under the per-call seed.
    local = cache(calculate)

    async def compute(*args):
        return local(*args)

    for row, calls in zip(rows, accepted, strict=True):
        try:
            await replay(cases[row["case"]], row, compute, calls, legacy=legacy)
        except Exception as e:
            raise ValueError(f"replay failed at trial {row['index']}") from e
    print(len(rows), "sessions replayed", flush=True)
    local.cache_clear()
    grades = [None] * len(rows)
    for profile in ("native", "skew"):
        for arm in ("buffered", "stream"):
            by_case = {
                r["case"]: r["index"]
                for r in rows
                if r["names"]["profile"] == profile and r["names"]["arm"] == arm
            }
            # The same upstream input ordering and PRNG reset for all four groups.
            scored = upstream(tasks, [accepted[by_case[t["id"]]] for t in tasks])
            for task, result in zip(tasks, scored["tasks"], strict=True):
                if result["id"] != task["id"]:
                    raise ValueError("score order mismatch")
                index = by_case[result["id"]]
                grades[index] = {
                    **result,
                    "index": index,
                    "upstream_miss": upstream_miss(task, accepted[index], result),
                }
            print(profile, arm, scored["passed"], "/", len(tasks), flush=True)
    if None in grades:
        raise ValueError("incomplete grades")
    return {
        "seed_exposure": seed_exposure(public, tasks, cache(single_draw)),
        "strata": {
            p.name: [len(p.domains), len(set(p.domains.values())) > 1] for p in public
        },
        "results": grades,
    }


def csv_bytes(pairs):
    out = io.StringIO()
    writer = None
    for pair in pairs:
        flat = {k: v for k, v in pair.items() if k not in ("buffered", "stream")}
        for arm in ("buffered", "stream"):
            flat.update({f"{arm}_{key}": v for key, v in pair[arm].items()})
        if writer is None:
            writer = csv.DictWriter(out, fieldnames=list(flat), lineterminator="\n")
            writer.writeheader()
        writer.writerow(flat)
    return out.getvalue().encode()


def seal_analysis(root, rows, pairs, summary, *, create):
    for name, data in (
        ("pairs.csv", csv_bytes(pairs)),
        ("compare.html", render(rows, pairs, summary=summary).encode()),
    ):
        if create:
            with (root / name).open("xb") as out:
                out.write(data)
        elif (root / name).read_bytes() != data:
            raise ValueError(f"changed {name}")
    seal(root / "summary.json", summary, create=create)


def audit(root, *, full=False, create=False):
    evidence = (
        "controls.json",
        "manifest.json",
        "trials.jsonl.gz",
        "timing.log.gz",
        "grades.json",
    )
    manifest_path = root / "manifest.json"
    stamp = checksum(manifest_path)
    plan = load_object(manifest_path.read_bytes())
    legacy = legacy_protocol(plan)
    if len(plan["jobs"]) != 720:
        raise ValueError("expected 720 assignments")
    with gzip.open(root / "trials.jsonl.gz", "rb") as file:
        rows = [load_object(line) for line in file]
    accepted = [
        inspect_trial(row, job, i, stamp, legacy=legacy)
        for i, (row, job) in enumerate(zip(rows, plan["jobs"], strict=True))
    ]
    server_evidence(root / "timing.log.gz", rows)
    if full or create:
        if os.getenv("PYTHONHASHSEED") != "10":
            raise ValueError("set PYTHONHASHSEED=10")
        public, tasks = inputs(ROOT / "asynctool")
        seal(manifest_path, manifest(public))
        seal(root / "controls.json", controls(tasks))
        grades = asyncio.run(grade(rows, accepted, public, tasks, legacy=legacy))
        seal(root / "grades.json", grades, create=create)
    else:
        grades = load_object((root / "grades.json").read_bytes())
    pairs = paired(rows, grades["results"], grades["strata"])
    for pair in pairs:
        pair["seed_sensitive"] = pair["case"] in grades["seed_exposure"]
    summary = summarize(pairs)
    summary["evidence"] = {name: checksum(root / name) for name in evidence}
    seal_analysis(root, rows, pairs, summary, create=create)
    print(len(pairs), "pairs verified")
    return summary


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=DEFAULT)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument(
        "--full",
        action="store_true",
        help="also replay and regrade with the pinned upstream",
    )
    mode.add_argument(
        "--create",
        action="store_true",
        help="full replay and first-time report creation",
    )
    args = parser.parse_args()
    result = audit(args.root, full=args.full, create=args.create)
    print(json.dumps(result, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
