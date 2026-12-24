"""Offline source, event, prompt and server audit for the multi-turn benchmark."""

import argparse
import asyncio
import json
from collections import Counter
from dataclasses import asdict, replace
from itertools import batched
from pathlib import Path
from statistics import median

import sdk_long as bench
from agent_02 import fingerprint
from prefill_report import counters, mean, read
from stream_trial import checksum

from streampilot.agent import Agent, Finish, Receipt, Text, ToolCall, Turn, replay_trace
from streampilot.agent.local import options

PAIRED_TIMES = ("elapsed_ms", "edit_ms", "resume_ms", "proposal_ms", "post_ms")


async def audit(row, data, events, capture=None):
    """Reconstruct accepted inputs without executing tools, including pre-edit history."""
    job = row["job"]
    calls = {c["id"]: c for c in row["calls"]}
    if len(calls) != len(row["calls"]):
        raise ValueError("duplicate call ID")
    registry = bench.tools(job, data, None)
    messages = (bench.goal(job["initial"]),)
    previous, receipts, drafts, seen = [], [], [], set()
    pending = {}
    started = iter(row["turns"])

    async def replay(wire):
        if record["prompt"] != fingerprint(wire):
            raise ValueError("formal prompt differs from clean reconstruction")
        if capture is not None:
            capture.append(wire)
        yield record["output"]

    generate = Agent(
        replay,
        registry,
        verify=lambda *_: False,
        context_mode="snapshot" if job["arm"] == "S" else "append",
    ).adapter()
    for event in events:
        kind, source = event.kind, event.source
        now = row["start"] + event.at_ns
        if kind in ("user.amendment", "user.revision"):
            messages = (
                (bench.edit(job),)
                if kind == "user.revision"
                else messages + (bench.edit(job),)
            )
            # Earlier archives cleared all receipts on both kinds of edit.
            if kind == "user.amendment" and row.get("amend_history"):
                previous.extend(receipts)
            else:
                previous.clear()
            receipts = []
        elif kind == "inference.started":
            if pending:
                raise ValueError("inference with outstanding requests")
            record = next(started)
            if (
                not now
                <= record["start"]
                <= record.get("first", record["stop"])
                <= record["stop"]
                <= row["stop"]
            ):
                raise ValueError("invalid inference clock")
            turn = Turn(
                event.revision,
                source,
                int(event.detail),
                messages,
                tuple(receipts),
                (),
                (),
                amendments=messages[1:],
                previous_receipts=tuple(previous),
            )
            view = replace(turn, progress=bench.progress(turn).states(turn))
            frames = [frame async for frame in generate(view)]
            offers = iter(frame for frame in frames if isinstance(frame, ToolCall))
        elif kind == "tool.proposed":
            call = next(offers)
            pending[source] = call
        elif kind in ("tool.started", "tool.denied"):
            call = pending[source]
            allowed = call.name in registry and registry[call.name].authorize(
                turn, call
            )
            if allowed != (kind == "tool.started"):
                raise ValueError("authorization mismatch")
            if not allowed:
                receipts.append(Receipt(source, pending.pop(source), error="DENIED"))
                continue
            item = calls[source]
            seen.add(source)
            symbol = job["initial" if event.revision == 1 else "target"]
            if (
                item["symbol"] != symbol
                or item["call"] != asdict(call)
                or not now <= item["start"] <= item["stop"]
            ):
                raise ValueError("wrong execution")
        elif kind == "tool.completed":
            item = calls[source]
            call = pending.pop(source)
            value = data[item["symbol"]][call.name]
            if item["stop"] > now or item["value"] != fingerprint(value):
                raise ValueError("incorrect evidence")
            receipts.append(Receipt(source, call, value))
        elif kind == "tool.discarded":
            call = pending.pop(source)
            if (
                call.name != "run_check"
                or not calls[source].get("cancelled")
                or event.detail != "REVISION"
            ):
                raise ValueError("wrong cancelled check")
        elif kind in ("tool.failed", "tool.timeout"):
            receipts.append(
                Receipt(source, pending.pop(source), error=kind.split(".")[1].upper())
            )
        elif kind == "inference.completed":
            if next(offers, None) is not None or record["stop"] > now:
                raise ValueError("unmatched proposal")
            if (
                frames
                and isinstance(frames[-1], Finish)
                and not pending
                and len(receipts) == len(turn.receipts)
            ):
                draft = "".join(f.text for f in frames if isinstance(f, Text))
                drafts.append({"text": draft, "revision": event.revision})
                if bench.accepted(job, data, turn, draft) != (
                    events[-1].kind == "run.completed"
                ):
                    raise ValueError("wrong verifier decision")
    if row["reason"] == "DUPLICATE_CALL":
        proposals = [frame for frame in frames if isinstance(frame, ToolCall)]
        if len({fingerprint(asdict(p)) for p in proposals}) == len(proposals):
            raise ValueError("no duplicate proposal")
    if (
        pending
        or seen != set(calls)
        or next(started, None) is not None
        or drafts != row["drafts"]
    ):
        raise ValueError("unmatched tools, turns or drafts")


def accounting(row, before):
    stats = counters(before, row["after"])
    queried = int(
        row["after"]["prefix_cache_queries_total"]
        - before["prefix_cache_queries_total"]
    )
    turns, warm = row["turns"], row["prefill"]
    formal = sum(t["usage"]["input_tokens"] for t in turns)
    minimum = formal + warm["prompt_tokens"]
    requests = len(turns) + warm["completed"]
    generated = sum(t["usage"]["output_tokens"] for t in turns) + warm["completed"]
    doubtful = warm["cancelled"] + warm["failed"]
    if (
        not requests <= stats["requests"] <= requests + doubtful
        or not generated <= stats["generated"] <= generated + doubtful
        or not minimum <= stats["prompt"] <= queried
        or (not doubtful and minimum != queried)
        or (
            row["job"]["arm"] != "F"
            and (any(warm.values()) or row["local"] or row["remote"])
        )
    ):
        raise ValueError("unexplained service counters")
    stats.update(
        queried=queried,
        formal_tokens=formal,
        formal=len(turns),
        counter_gap=stats["computed"] + stats["hit"] - queried,
        remote=len(row["remote"]),
    )
    if stats["counter_gap"] and (
        not doubtful or abs(stats["counter_gap"]) > queried - formal
    ):
        raise ValueError("bad prefill accounting")
    for k in ("completed", "failed", "skipped", "cancelled"):
        stats[k] = warm[k]
    return stats


def metrics(row, events, data):
    job = row["job"]
    row["proposal_ms"] = row["resume_ms"] = None
    edited = [e for e in events if e.kind in ("user.revision", "user.amendment")]
    if edited:
        control = edited[0]
        when = control.at_ns
        active = [
            c for c in row["calls"] if c["start"] <= row["start"] + when <= c["stop"]
        ]
        read_ids = {c["id"] for c in row["calls"] if c["call"]["name"] == "read_test"}
        read_done = [
            e.at_ns
            for e in events
            if e.kind == "tool.completed" and e.source in read_ids and e.revision == 1
        ]
        if (
            len(edited) != 1
            or control.kind
            != {"revise": "user.revision", "amend": "user.amendment"}.get(
                job["scenario"]
            )
            or len(active) != 1
            or active[0]["call"]["name"] != "run_check"
            or active[0]["symbol"] != job["initial"]
            or not active[0].get("cancelled")
            or not read_done
            or not any(
                e.kind == "idle.start"
                and e.at_ns >= read_done[0]
                and active[0]["id"] in e.detail.split(",")
                and e.at_ns + bench.DELAY * 1e9 <= when + 1e6
                for e in events
            )
        ):
            raise ValueError("wrong edit or no pending check")
        row["edit_ms"] = (events[-1].at_ns - when) / 1e6
        row["before_ms"] = when / 1e6
        row["proposal_ms"] = next(
            (
                (e.at_ns - when) / 1e6
                for e in events
                if e.kind == "tool.proposed" and e.revision == 2
            ),
            None,
        )
    else:
        row["edit_ms"] = row["before_ms"] = None
    old = bench.answer(data[job["initial"]])
    row["stale_drafts"] = sum(
        d["revision"] == 2 and d["text"] == old for d in row["drafts"]
    )
    row["stale_published"] = int(bool(edited) and row["answer"] == old)
    row["old_tool_proposals"] = row["old_texts"] = 0
    for record, event in zip(
        row["turns"], (e for e in events if e.kind == "inference.started"), strict=True
    ):
        if event.revision != 2:
            continue
        if not edited:
            raise ValueError("new inference revision without user edit")
        if row["resume_ms"] is None and "first" in record:
            row["resume_ms"] = (record["first"] - row["start"] - when) / 1e6
        for line in record["output"].splitlines():
            if not line.strip():
                continue
            obj = json.loads(line)
            args = obj.get("arguments", {})
            found = data[job["initial"]]["find_tests"]
            if obj["type"] == "TOOL_CALL" and (
                args.get("symbol") == job["initial"]
                or args.get("test") == found["test"]
                or args.get("file") == found["file"]
            ):
                row["old_tool_proposals"] += 1
            if obj["type"] == "TEXT" and obj["text"].strip() == old:
                row["old_texts"] += 1
    row["stale_finishes"] = sum(e.kind == "finish.stale" for e in events)
    row["elapsed_ms"] = events[-1].at_ns / 1e6
    row["post_ms"] = None
    if row["calls"]:
        last = max(c["stop"] for c in row["calls"])
        post = [
            (t["first"] - last) / 1e6
            for t in row["turns"]
            if t["start"] >= last and "first" in t
        ]
        if post:
            row["post_ms"] = post[0]
    checked = [
        (c["stop"] - c["start"]) / 1e6
        for c in row["calls"]
        if c["call"]["name"] == "run_check" and "value" in c
    ]
    row["check_ms"] = sum(checked) if checked else None


def check_namespaces(rows):
    salts = set()
    for row in rows:
        keys = row["namespaces"]
        if len(row["turns"]) != len(keys) or len(set(keys)) != 1 or keys[0] in salts:
            raise ValueError("missing, changed or reused cache namespace")
        salts.add(keys[0])


async def verify(header, rows):
    if (
        header["jobs"] != list(bench.jobs())
        or header["options"] != options()
        or 'enable_prefix_caching="True"' not in header["config"]
        or f'cache_hit_alignment_tokens="{bench.BLOCK}"' not in header["config"]
    ):
        raise ValueError("incorrect experiment setup")
    if header["sources"] != bench.sources():
        raise ValueError("source changes since collection")
    data = {s: bench.index(s) for s in bench.CASES}
    before, stop = header["first"], 0
    check_namespaces(rows)
    for job, row in zip(header["jobs"], rows, strict=True):
        events = replay_trace(json.dumps(row["trace"]))
        calls = {c["id"]: c["call"]["name"] for c in row["calls"]}
        # dump_trace intentionally omits tool names. Recover from the execution log.
        named = [
            replace(e, detail=calls[e.source]) if e.kind == "tool.started" else e
            for e in events
        ]
        expected = bench.answer(data[job["target"]])
        if (
            job != row["job"]
            or row["start"] < stop
            or row["stop"] - row["start"] != events[-1].at_ns
            or row["expected"] != expected
            or row["status"].lower() != events[-1].kind.split(".")[1]
            or row["reason"] != events[-1].detail
            or row["answer"] != (expected if row["status"] == "COMPLETED" else None)
            or row["passed"] != bench.strict(job, named, row["answer"], expected)
        ):
            raise ValueError("invalid score or schedule")
        await audit(row, data, events)
        metrics(row, events, data)
        row["stats"] = accounting(row, before)
        stop, before = row["stop"], row["after"]


def group(rows):
    result = {}
    for arm in "SAF":
        subset = [r for r in rows if r["job"]["arm"] == arm]
        total = Counter()
        for r in subset:
            total.update(r["stats"])
        times = {}
        for field in (*PAIRED_TIMES, "before_ms", "check_ms"):
            values = [r[field] for r in subset if r[field] is not None]
            if values:
                times[field] = {
                    "mean": mean(values),
                    "median": round(median(values), 2),
                    "n": len(values),
                }
        result[arm] = {
            "sessions": len(subset),
            "passed": sum(r["passed"] for r in subset),
            "edits": sum(r["edit_ms"] is not None for r in subset),
            "drafts": sum(len(r["drafts"]) for r in subset),
            "stale_drafts": sum(r["stale_drafts"] for r in subset),
            "stale_published": sum(r["stale_published"] for r in subset),
            "old_tool_proposals": sum(r["old_tool_proposals"] for r in subset),
            "old_texts": sum(r["old_texts"] for r in subset),
            "stale_finishes": sum(r["stale_finishes"] for r in subset),
            "failures": Counter(r["reason"] for r in subset if not r["passed"]),
            "calls": sum(len(r["calls"]) for r in subset),
            "counter_gap_sessions": sum(
                bool(r["stats"]["counter_gap"]) for r in subset
            ),
            "times": times,
            "totals": total,
        }
    triples = [{r["job"]["arm"]: r for r in triple} for triple in batched(rows, 3)]
    # A rejected answer can look fast. Keep every trial above, and also compare
    # like-for-like successes across all three arms on exactly the same tasks.
    matched = [g for g in triples if all(r["passed"] for r in g.values())]
    result["matched_success"] = {"n": len(matched)}
    if matched:
        for arm in "SAF":
            subset = [g[arm] for g in matched]
            result["matched_success"][arm] = {
                key: mean(values)
                for key in (*PAIRED_TIMES, "check_ms")
                if (values := [r[key] for r in subset if r[key] is not None])
            }
            result["matched_success"][arm].update(
                {
                    key: sum(r["stats"][key] for r in subset)
                    for key in (
                        "hit",
                        "computed",
                        "queried",
                        "counter_gap",
                        "formal_tokens",
                    )
                }
            )
    for key in ("prompt", "output"):
        result["same_AF_" + key] = sum(
            [t[key] for t in g["A"]["turns"]] == [t[key] for t in g["F"]["turns"]]
            for g in triples
        )
    for a, b in ("SA", "AF", "SF"):
        pair = {}
        for field in PAIRED_TIMES:
            pairs = [
                (g[a][field], g[b][field])
                for g in triples
                if g[a]["passed"]
                and g[b]["passed"]
                and g[a][field] is not None
                and g[b][field] is not None
            ]
            if pairs:
                gains = [x - y for x, y in pairs]
                pair[field] = {
                    "means": {
                        a: mean(x for x, _ in pairs),
                        b: mean(y for _, y in pairs),
                    },
                    "mean_saved": mean(gains),
                    "median_saved": round(median(gains), 2),
                    "faster": sum(g > 0 for g in gains),
                    "n": len(gains),
                }
        result[f"{b}_vs_{a}"] = pair
    return result


def report(path):
    header, rows = read(path)
    asyncio.run(verify(header, rows))
    return {
        "archive_sha256": checksum(path),
        "successful_final_input_range": [
            f(r["turns"][-1]["usage"]["input_tokens"] for r in rows if r["passed"])
            for f in (min, max)
        ],
        "all": group(rows),
        "edits": group([r for r in rows if r["job"]["scenario"] != "steady"]),
        "scenarios": {
            key: group([r for r in rows if r["job"]["scenario"] == key])
            for key in bench.SCENARIOS
        },
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("path", type=Path)
    args = parser.parse_args()
    print(json.dumps(report(args.path), sort_keys=True, indent=2))
