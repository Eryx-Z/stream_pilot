"""Audit recorded JSONL and SDK events. No generated code or commands are run.

A test intent is a separately parseable test line with a string command. It
may be in a rejected tail. Started calls come only from tool.started. Timings
use completed calls only and union overlapping intervals within each session.
An exit code records shell behavior, not test validity or patch correctness.
The host can mention an incomplete test in retry feedback, so record the raw
name marker and the recorded feedback separately from parseable intents.
"""

import argparse
import csv
import json
import re
from dataclasses import dataclass
from itertools import combinations
from pathlib import Path

from streampilot_benchmarks.swe_verified.metrics import _is_wait, attempts

from streampilot.agent import replay_trace
from streampilot.agent.protocol import ToolCall, parse_proposal

FILES = {"files", "search", "read"}


@dataclass
class Call:
    request: int
    line: int
    name: str
    command: str | None
    source: str | None
    status: str
    start: int | None
    end: int | None
    value: object


def decode_calls(request, output, turn, times, receipts):
    # Tool IDs follow proposal order. The SDK stops at the first malformed
    # frame, but the host may still have recorded a tail for token accounting.
    invalid = False
    index = 0
    for line, text in enumerate(output.split("\n"), 1):
        if not text.strip():
            continue
        try:
            frame = parse_proposal(text, allow_wait=("reads.pending", turn) in times)
        except (ValueError, TypeError):
            invalid = True
            continue
        if not isinstance(frame, ToolCall):
            continue
        index += 1
        source = f"{turn}.t{index}"
        name, args = frame.name, frame.arguments
        command = args.get("command")
        if name != "test" or set(args) != {"command"} or not isinstance(command, str):
            command = None
        value = start = end = None
        if ("tool.proposed", source) in times:
            assert not invalid
            receipt = receipts.get(source)
            if receipt:
                assert receipt["call"] == {"name": name, "arguments": args}
                value = receipt["value"]
            start = times.get(("tool.started", source))
            end = times.get(("tool.completed", source))
            status = next(
                kind.removeprefix("tool.")
                for kind, src in times
                if src == source and kind not in {"tool.proposed", "tool.started"}
            )
        else:
            source = None
            status = "invalid_prefix" if invalid else "not_proposed"
        # Do not publish arbitrary generated tool names or arguments.
        yield Call(
            request,
            line,
            name if name in FILES | {"test"} else "unknown",
            command,
            source,
            status,
            start,
            end,
            value,
        )


def ms(ns):
    return round(ns / 1e6, 6)


def overlap(pairs):
    """Union of intersections. Three tools can be active at the same time."""
    intervals = []
    for a, b in pairs:
        if a.end is not None and b.end is not None:
            start, end = max(a.start, b.start), min(a.end, b.end)
            if start < end:
                intervals.append((start, end))
    right = total = 0
    for start, end in sorted(intervals):
        total += max(0, end - max(start, right))
        right = max(right, end)
    return total


def test_overlap(test, files):
    if test.end is not None:
        return ms(overlap((test, f) for f in files))


def outcome(call):
    if call.end is None:
        return call.status, None
    if isinstance(call.value, dict) and "error" in call.value:
        return "workspace_error", None
    if isinstance(call.value, str):
        if match := re.search(r"\nexit (\d+)\n?\Z", call.value):
            return "exit", int(match[1])
        if call.value.startswith("timeout after "):
            return "timeout", None
    return "no_exit_record", None


def action(session, request, final, completed, tools, has_intent):
    if tools:
        return tools
    if not completed:
        return "invalid_test" if has_intent else "invalid"
    if final and "applied" in session:
        return "edit" if session["applied"] else "rejected"
    if final and session["reason"] == "VERIFIED":
        return "done"
    if _is_wait(request["output"]):
        return "wait"
    if final and session["reason"] == "CANCELLED":
        return "question"
    return "other"


def audit_session(session, base, offset, batches, decisions):
    events = replay_trace(json.dumps(session["trace"]))
    times = {(e.kind, e.source): e.at_ns for e in events}
    pending = {
        e.source: e.detail.split(",") for e in events if e.kind == "reads.pending"
    }
    receipts = {r["call_id"]: r for r in session["receipts"]}
    all_calls = []
    requests = session["requests"]
    for j, req in enumerate(requests, 1):
        number, turn = offset + j, f"m{j}"
        calls = list(decode_calls(number, req["output"], turn, times, receipts))
        all_calls.extend(calls)
        started = [c for c in calls if c.start is not None]
        tests = [c for c in started if c.name == "test"]
        files = [c for c in started if c.name in FILES]
        intents = [c for c in calls if c.command is not None]
        mixed = bool(tests and files)
        names = {c.source: c.name for c in all_calls if c.source}
        tools = "+".join(c.name for c in started)
        complete = ("inference.completed", turn) in times
        final = j == len(requests)
        batches.append(
            dict(
                **base,
                request=number,
                turn=j,
                action=action(session, req, final, complete, tools, intents),
                complete=complete,
                host_retry=final and bool(session.get("retry")),
                test_mentioned=bool(re.search(r'"name"\s*:\s*"test"', req["output"])),
                test_not_started_feedback=final
                and "The test did not start." in session.get("retry_feedback", ""),
                pending="+".join(names[c] for c in pending.get(turn, [])),
                tool_lines="+".join(c.name for c in calls),
                proposed=sum(c.source is not None for c in calls),
                tools=tools,
                started=len(started),
                tests=len(tests),
                files=len(files),
                test_intents=len(intents),
                mixed_intent=bool(intents and any(c.name in FILES for c in calls)),
                mixed=mixed,
                test_first=(tests[0].line < files[0].line) if mixed else None,
                overlap_ms=ms(overlap(combinations(started, 2))),
                test_file_ms=ms(overlap((t, f) for t in tests for f in files)),
            )
        )
    proposed = {e.source for e in events if e.kind == "tool.proposed"}
    assert proposed == {c.source for c in all_calls if c.source}
    files = [c for c in all_calls if c.name in FILES and c.start is not None]
    tests = [c for c in all_calls if c.name == "test"]
    for test in tests:
        batch = batches[test.request - 1]
        turn = batch["turn"]
        start = times["inference.started", f"m{turn}"]
        result, code = outcome(test)
        same = [f for f in files if f.request == test.request]
        other = [f for f in files if f.request != test.request]
        decisions.append(
            dict(
                **base,
                request=test.request,
                turn=turn,
                line=test.line,
                call_id=test.source,
                valid_command=test.command is not None,
                _command=test.command,
                status="executed" if test.start is not None else test.status,
                result=result,
                exit_code=code,
                tool_lines=batch["tool_lines"],
                host_retry=batch["host_retry"],
                mixed=batch["mixed"],
                test_first=batch["test_first"],
                inference_to_test_ms=ms(test.start - start)
                if test.start is not None
                else None,
                test_duration_ms=ms(test.end - test.start)
                if test.end is not None
                else None,
                overlap_ms=test_overlap(test, files),
                same_batch_ms=test_overlap(test, same),
                cross_batch_ms=test_overlap(test, other),
                later_reads_before_test_end=" ".join(
                    f.source
                    for f in other
                    if f.request > test.request
                    and test.end is not None
                    and test.start <= f.start < test.end
                ),
            )
        )
    return overlap((t, f) for t in tests for f in files)


def audit(run, stats):
    base = {"instance_id": run["instance_id"], "mode": run["mode"]}
    batches, decisions, edits = [], [], []
    total = 0
    for i, session in enumerate(run["sessions"], 1):
        current = dict(**base, session=i, applied_edits_before=len(edits))
        total += audit_session(session, current, len(batches), batches, decisions)
        if session.get("applied"):
            edits.append(len(batches))
    assert sum(b["started"] for b in batches) == stats["tools"]
    assert sum(b["proposed"] > 1 for b in batches) == stats["multiread_batches"]
    assert sum(bool(b["pending"]) for b in batches) == stats["partial_requests"]
    for d in decisions:
        n = d["request"]
        later = [x for x in decisions if x["request"] > n and x["status"] == "executed"]
        d["next_action"] = batches[n]["action"] if n < len(batches) else "end"
        d["next_test_request"] = later[0]["request"] if later else None
        # Exact command reuse on the same revision. A different command may
        # still serve a similar purpose. Do not equate any test with a retry.
        command = d.pop("_command")
        d["same_command_request"] = next(
            (
                x["request"]
                for x in later
                if command is not None
                and x["_command"] == command
                and x["applied_edits_before"] == d["applied_edits_before"]
            ),
            None,
        )

    def where(key):
        return " ".join(str(b["request"]) for b in batches if b[key])

    first = edits[0] if edits else None
    stage = dict(
        **base,
        original_resolved=stats["resolved"],
        reason=run["reason"],
        requests=len(batches),
        first_edit=first,
        next_after_first_edit=batches[first]["action"]
        if first and first < len(batches)
        else None,
        any_tool_after_first_edit=any(b["started"] for b in batches[first:])
        if first
        else None,
        file_after_first_edit=any(b["files"] for b in batches[first:])
        if first
        else None,
        file_after_last_edit=any(b["files"] for b in batches[edits[-1] :])
        if edits
        else None,
        test_requests=where("tests"),
        test_intent_requests=where("test_intents"),
        invalid_test_requests=" ".join(
            dict.fromkeys(
                str(d["request"])
                for d in decisions
                if d["valid_command"] and d["status"] != "executed"
            )
        ),
        multi_requests=" ".join(str(b["request"]) for b in batches if b["started"] > 1),
        overlap_requests=where("overlap_ms"),
        mixed_requests=where("mixed"),
        partial_requests=where("pending"),
        tests=sum(b["tests"] for b in batches),
        pre_edit_tests=sum(
            b["tests"] for b in batches if not b["applied_edits_before"]
        ),
        test_file_ms=ms(total),
        actions=" ".join(b["action"] for b in batches),
    )
    return stage, batches, decisions


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    live = args.root / "live"
    grades = live / "grades/grades.jsonl"
    runs = list(attempts(live / "attempts", grades if grades.exists() else None))
    if not runs:
        parser.error("no attempts found")
    order = [
        json.loads(s)["instance_id"]
        for s in (args.root / "sample.jsonl").read_text().splitlines()
    ]
    runs.sort(key=lambda pair: (order.index(pair[0]["instance_id"]), pair[0]["mode"]))
    stages, batches, decisions = [], [], []
    for run, stats in runs:
        stage, requests, tests = audit(run, stats)
        stages.append(stage)
        batches.extend(requests)
        decisions.extend(tests)
    args.out.mkdir(parents=True, exist_ok=True)
    for name, rows in (
        ("test-trajectories", stages),
        ("tool-batches", batches),
        ("test-decisions", decisions),
    ):
        with (args.out / f"{name}.csv").open("w", newline="") as stream:
            if rows:
                writer = csv.DictWriter(stream, fieldnames=rows[0], lineterminator="\n")
                writer.writeheader()
                writer.writerows(rows)
        print(name, len(rows))


if __name__ == "__main__":
    main()
