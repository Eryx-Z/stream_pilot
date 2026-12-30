"""Use deterministic SDK traces to check millisecond boundaries without sleeps."""

import csv
import json

import pytest

from streampilot_benchmarks.swe_verified.metrics import main, metrics


def attempt(*sessions):
    return {
        "instance_id": "org__repo-42",
        "mode": "B",
        "reason": "DONE",
        "wall_ms": 900,
        "model_patch": "Δ",
        "sessions": list(sessions),
    }


def session(gap=100, *, partial=None, start=12, call="read", value="ok"):
    events, requests, receipts = [], [], []

    def event(ms, kind, source, detail=""):
        events.append(
            {
                "seq": len(events) + 1,
                "at_ns": ms * 1_000_000,
                "kind": kind,
                "source": source,
                "detail": detail,
                "revision": 1,
            }
        )

    def infer(ms, turn, output, pending=False):
        seq = len(events) - int(pending)
        if pending:
            event(ms, "reads.pending", turn, "m1.t2")
        event(ms, "inference.started", turn, str(seq))
        counts = {"input_tokens": 8, "output_tokens": 2, "total_tokens": 10}
        requests.append({"counts": counts, "output": output})

    def complete(ms, source, name, result):
        event(ms, "tool.completed", source)
        receipts.append(
            {
                "call_id": source,
                "call": {"name": name, "arguments": {}},
                "value": result,
                "error": None,
            }
        )

    event(0, "user.message", "user")
    infer(1, "m1", "two reads")
    for i in [1, 2]:
        event(i + 1, "tool.proposed", f"m1.t{i}")
        event(i + 1, "tool.started", f"m1.t{i}")
    complete(4, "m1.t1", "files", "file")
    event(10, "inference.completed", "m1")

    last = 10 + gap
    if partial is not None:
        infer(11, "m2", partial, pending=True)
        if partial == "call":
            event(11, "tool.proposed", "m2.t1")
            if start < last:
                event(start, "tool.started", "m2.t1")
            complete(last, "m1.t2", "test", "exit code 1")
            if start >= last:
                event(start, "tool.started", "m2.t1")
            last = max(last, start) + 1
            event(last, "inference.completed", "m2")
            complete(last, "m2.t1", call, value)
        else:
            event(12, "inference.completed", "m2")
            complete(last, "m1.t2", "test", "exit code 1")
    else:
        complete(last, "m1.t2", "test", "exit code 1")
    final = "m3" if partial is not None else "m2"
    infer(last + 1, final, "done")
    event(last + 2, "finish.proposed", final)
    event(last + 2, "inference.completed", final)
    event(last + 2, "run.completed", final, "VERIFIED")
    fmt = "v2" if partial is not None else "v1"
    return {
        "trace": {"format": f"streampilot.events.{fmt}", "events": events},
        "requests": requests,
        "receipts": receipts,
    }


def test_gaps_begin_at_eos_and_use_strict_thresholds():
    stats = metrics(attempt(*(session(ms) for ms in [0, 20, 100, 500, 501])))
    assert stats["read_batches"] == stats["multiread_batches"] == 5
    assert stats["opportunities"] == 4
    assert stats["gap_ms"] == 1121
    assert stats["max_gap_ms"] == 501
    assert [stats[f"over_{ms}ms"] for ms in [20, 100, 500]] == [3, 2, 1]
    assert stats["partial_requests"] == 0


def test_partial_starts_respect_queue_time_receipt_errors_and_revision_boundaries():
    stats = metrics(
        attempt(
            session(partial="call"),
            session(partial="call"),
            session(partial="call", start=110),
            session(partial="call", start=111),
            session(partial="call", call="test"),  # already pending
            session(partial="call", call="files"),  # already finished
            session(partial="call", value={"error": "no file"}),
        )
    )
    assert stats["tools"] == stats["completed_tools"] == 21
    assert stats["read_batches"] == 14
    assert stats["tests"] == 8
    assert stats["partial_requests"] == stats["partial_calls"] == 7
    assert stats["repeated_tools"] == 2
    assert stats["novel_calls"] == stats["novel_turns"] == 4
    assert stats["early_calls"] == stats["early_turns"] == 2


def test_missing_usage_is_visible_and_only_whole_wait_is_counted():
    run = session(partial=' {"type": "WAIT"}\n')
    run["requests"][-1]["counts"] = {}
    stats = metrics(attempt(run, session(partial='{"type":"WAIT"}\ninvalid')))
    assert stats["requests"] == 6 and stats["missing_usage"] == 1
    assert stats["total_tokens"] == 50 and stats["partial_tokens"] == 20
    assert stats["wait_tokens"] == 10 and stats["waits"] == 1
    assert stats["partial_calls"] == 0


def test_csv_keeps_ungraded_attempts_and_rejects_duplicate_grades(tmp_path):
    for mode in "BC":
        row = dict(attempt(session()), mode=mode)
        (tmp_path / f"org__repo-42.{mode}.json").write_text(json.dumps(row))
    grades = tmp_path / "grades.jsonl"
    grade = {
        "instance_id": "org__repo-42",
        "mode": "C",
        "resolved": False,
        "status": "unresolved",
    }
    grades.write_text(json.dumps(grade) + "\n")
    output = tmp_path / "stats.csv"
    args = ["--runs", str(tmp_path), "--grades", str(grades), "--out", str(output)]
    main(args)
    first, second = csv.DictReader(output.read_text().splitlines())
    assert first["resolved"] == "" and first["patch_bytes"] == "2"
    assert second["grade_status"] == "unresolved" and second["resolved"] == "False"
    grades.write_text(grades.read_text() * 2)
    with pytest.raises(ValueError, match="duplicate grade"):
        main(args)
    grade["patch_sha256"] = "stale"
    grades.write_text(json.dumps(grade))
    with pytest.raises(ValueError, match="grade does not match patch"):
        main(args)
