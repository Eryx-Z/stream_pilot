"""Rebuild formal and speculative requests offline. Never execute recorded calls."""

import asyncio
import json
from dataclasses import asdict
from hashlib import sha256

import architecture_repo as repo
from agent_02 import fingerprint
from append_ablation import Context
from prefill_cases import cases
from prefill_live import ORDERS, source_hashes
from prefill_policy import select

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


def _check_budget(row, log, event, idle_end):
    budget = log["budget_ms"]
    eligible = not log["partial"] and log["pending"] == ["run_check"]
    # Older archives only have relative event time. Their session clock
    # starts after the collector's, giving an upper bound on time left.
    limit = max(0, 2900 - event.at_ns / 1e6) if eligible else 0
    if not 0 <= budget <= limit:
        raise ValueError("unexpected time budget")
    if "origin" in row and "decision_ns" in log:
        origin, when = row["origin"], log["decision_ns"]
        if (
            type(origin) is not int
            or type(when) is not int
            or not 0 <= origin <= row["start_ns"]
            or not log["idle"] <= when <= log.get("request", idle_end)
            or when > idle_end
        ):
            raise ValueError("invalid prefill decision time")
        expected = max(0, 2900 - (when - origin) / 1e6) if eligible else 0
        if budget != expected and not (log["inference"] == "m1" and budget == 0):
            raise ValueError("incorrect prefill budget")


def _attempt(
    log, row, history, reads, pending, event, idle_end, deadline, encode, choose
):
    arm = row["arm"]
    partial = "partial" in event.detail.split(",")
    waiting = [p.call.name for p in pending.values()]
    if (
        arm == "A"
        or not waiting
        or log["inference"] != f"m{len(history)}"
        or log["partial"] is not partial
        or log["pending"] != waiting
        or log["reads"] != [r.call_id for r in reads]
        or (arm != "B" and not reads)
        or any(r.error for r in reads)
    ):
        raise ValueError("incorrect prefill window")
    _check_budget(row, log, event, idle_end)
    prompt, decision = choose(
        arm, history, [asdict(r) for r in reads], encode, budget_ms=log["budget_ms"]
    )
    if decision != log["decision"]:
        raise ValueError("changed prefill decision")
    size = 0
    if prompt is None:
        if log.keys() & {"prompt", "request", "stop", "usage", "cancelled", "error"}:
            raise ValueError("unexpected prefill request")
    elif (
        fingerprint(prompt) != log["prompt"]
        or not log["idle"] <= log["request"] <= idle_end
        or log["stop"] < log["request"]
        or (log["stop"] > deadline and log.get("cancelled") is not True)
        or len(log.keys() & {"usage", "cancelled", "error"}) != 1
    ):
        raise ValueError("invalid prefill prompt or timing")
    elif "usage" in log or "size" in log:
        tokens = prompt if isinstance(prompt[0], int) else encode(prompt)
        size = len(tokens)
        if "usage" in log and size != log["usage"]["prompt_tokens"]:
            raise ValueError("wrong live prefill length")
    if "size" in log and (type(log["size"]) is not int or log["size"] != size):
        raise ValueError("wrong prefill size")


async def _trial(row, location, encode, choose=select, *, sdk_mode=None):
    start = row["start_ns"]
    events = replay_trace(json.dumps(row["trace"]))
    if (
        start + events[-1].at_ns != row["end_ns"]
        or events[-1].at_ns / 1e6 != row["elapsed_ms"]
        or not 1 <= len(row["turns"]) <= repo.LIMITS.max_requests
        or sum(e.kind == "tool.proposed" for e in events) > repo.LIMITS.max_tools
    ):
        raise ValueError("invalid trial timing or budget")
    filename, line = location
    code = (repo.SOURCE / filename).read_bytes()
    values = {
        "definition": {"line": line, "source": code.decode()},
        "locate": filename,
        "run_check": repo.EXPECTED["tests"],
    }
    recorded = values | {
        "definition": {
            "line": line,
            "source_bytes": len(code),
            "source_sha256": sha256(code).hexdigest(),
        }
    }
    job = {"symbol": row["case"], "check_first": row["check_first"], "check": "tests"}
    registry = repo.tools(job, None)
    context = Context("append") if sdk_mode is None else None
    history, receipts = [], []
    pending, active, snapshots = {}, {}, {}
    calls, attempts = iter(row["calls"]), iter(row["attempts"])
    attempt = next(attempts, None)
    check_end = None

    async def replay(messages):
        wire = context.render(messages) if context else messages
        if fingerprint(wire) != record["prompt"]:
            raise ValueError("formal input mismatch")
        if context:
            ids = encode(wire)
            if fingerprint(ids) != record["ids"] or len(ids) != record["tokens"]:
                raise ValueError("formal input mismatch")
        history.append(wire)
        yield record["output"]

    generate = Agent(
        replay, registry, verify=lambda *_: False, context_mode=sdk_mode or "snapshot"
    ).adapter()
    for i, event in enumerate(events):
        src, kind, now = event.source, event.kind, start + event.at_ns
        if event.revision != 1 or kind.startswith(("write.", "evidence.")):
            raise ValueError("unexpected revision or write")
        if kind == "inference.started":
            record = row["turns"][len(history)]
            first = record["first"] if record["output"] else record["stop"]
            if not now <= record["start"] <= first <= record["stop"]:
                raise ValueError("formal request time")
            snapshots[src] = Turn(
                1,
                src,
                int(event.detail),
                (repo.goal(job),),
                tuple(receipts),
                tuple(pending.values()),
                (),
            )
            reply = []
            try:
                async for frame in generate(snapshots[src]):
                    reply.append(frame)
            except ValueError:
                if events[-1].kind != "run.blocked" or len(history) != len(
                    row["turns"]
                ):
                    raise
            proposed = iter(f for f in reply if isinstance(f, ToolCall))
            seen = len(receipts)
            last_offer = -1
        elif kind == "inference.completed":
            if record["stop"] > now or next(proposed, None) is not None:
                raise ValueError("unmatched model response")
        elif kind == "tool.proposed":
            call = next(proposed, None)
            if call is None or record["first"] > now:
                raise ValueError("no model proposal for this call")
            pending[src] = Pending(src, call)
        elif kind in ("tool.started", "tool.denied"):
            call = pending[src].call
            turn = snapshots[src.partition(".")[0]]
            allowed = call.name in registry and registry[call.name].authorize(
                turn, call
            )
            if allowed != (kind == "tool.started"):
                raise ValueError("tool authorization mismatch")
            if allowed:
                item = active[src] = next(calls, None)
                if (
                    item is None
                    or item["name"] != call.name
                    or item["arguments"] != call.arguments
                    or not now <= item["start"] <= item["stop"]
                    or len(active) > repo.SLOTS
                ):
                    raise ValueError("wrong tool invocation")
            else:
                receipts.append(Receipt(src, pending.pop(src).call, error="DENIED"))
        elif kind in (
            "tool.completed",
            "tool.failed",
            "tool.timeout",
            "tool.discarded",
        ):
            call = pending.pop(src).call
            item = active.pop(src, None)
            if kind == "tool.completed":
                if (
                    not item
                    or item["stop"] > now
                    or item["value"] != recorded[call.name]
                ):
                    raise ValueError("tool result mismatch")
                receipts.append(Receipt(src, call, values[call.name]))
                if call.name == "run_check":
                    check_end = item["stop"]
            elif kind != "tool.discarded":
                receipts.append(Receipt(src, call, error=kind.split(".")[1].upper()))
        elif kind == "idle.start" and attempt is not None and attempt["idle"] == now:
            if last_offer == len(receipts) or (row["arm"] == "B" and last_offer >= 0):
                raise ValueError("duplicate prefill")
            following = row["turns"][len(history) :]
            _attempt(
                attempt,
                row,
                history,
                receipts[seen:],
                pending,
                event,
                start + events[i + 1].at_ns,
                following[0]["start"] if following else row["end_ns"],
                encode,
                choose,
            )
            last_offer = len(receipts)
            attempt = next(attempts, None)

    if (
        pending
        or active
        or attempt is not None
        or next(calls, None) is not None
        or len(history) != len(row["turns"])
    ):
        raise ValueError("unmatched call, inference or prefill")
    expected = f"PASS,{line}"
    completed = events[-1].kind == "run.completed"
    if row["expected"] != expected or row["check_end_ns"] != check_end:
        raise ValueError("wrong reference answer or check end")
    if completed or events[-1].detail == "FINISH_REJECTED":
        final = snapshots[events[-2].source]
        if (
            not reply
            or not isinstance(reply[-1], Finish)
            or not all(isinstance(f, Text) and not f.question for f in reply[:-1])
            or final.pending
            or final.receipts != tuple(receipts)
        ):
            raise ValueError("unsupported final answer")
        accepted = (
            "".join(f.text for f in reply[:-1]) == expected
            and len(receipts) == 3
            and {r.call.name: r.value for r in receipts if not r.error} == values
        )
        if accepted != completed:
            raise ValueError("incorrect answer verification")
    if row["answer"] != (expected if completed else None) or row["passed"] is not (
        completed and len(row["calls"]) == 3
    ):
        raise ValueError("wrong publication or strict score")


async def audit_sdk(rows):
    """Replay SDK prompts and tool authorization without a server or tokenizer."""
    locations = repo.symbols()
    for row in rows:
        mode = "snapshot" if row["arm"] == "S" else "append"
        await _trial(
            row | {"attempts": []}, locations[row["case"]], None, sdk_mode=mode
        )


async def _audit(header, rows, encode, choose, jobs, sources):
    if sources is None:
        sources = source_hashes()
    if header["sources"] != sources or header["options"] != options():
        raise ValueError("changed workload or model options")
    if jobs is None:
        names = [r["case"] for r in await cases() if r["variant"] == "file"]
        jobs = [
            [s, i % 4 < 2, arm] for i, s in enumerate(names) for arm in ORDERS[i % 4]
        ]
    if header["jobs"] != jobs or len({r["salt"] for r in rows}) != len(jobs):
        raise ValueError("incorrect assignment or cache isolation")
    locations = repo.symbols()
    end = 0
    for row, job in zip(rows, jobs, strict=True):
        if [row["case"], row["check_first"], row["arm"]] != job or row[
            "start_ns"
        ] < end:
            raise ValueError("wrong live trial order")
        await _trial(row, locations[row["case"]], encode, choose)
        end = row["end_ns"]


def audit_live(
    header: dict, rows: list[dict], encode, *, choose=select, jobs=None, sources=None
) -> None:
    """Rebuild the paired workload, preserving recorded task failures."""
    asyncio.run(_audit(header, rows, encode, choose, jobs, sources))
