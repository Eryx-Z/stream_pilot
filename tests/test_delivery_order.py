"""Independent order evidence and negative controls for the offline inbox."""

import json

import pytest

from streampilot.evaluation.delivery import run_case
from streampilot.evaluation.delivery_order import audit, classify_order

BOOK = "a" * 64


@pytest.mark.parametrize(
    ("case", "order", "delivered", "residual"),
    [
        ("withdraw", "BLOCKED", 0, False),
        ("late", "APPLIED_LATE", 1, True),
        ("before", "APPLIED_BEFORE", 1, True),
        ("lost", "APPLIED", 1, False),
    ],
)
def test_t08_t09_serial_barriers(tmp_path, case, order, delivered, residual):
    record = run_case(tmp_path / case, case, BOOK, "config")
    verdict = record["verdict"]
    assert verdict["passed"] and verdict["order"] == order
    assert verdict["residual"] is residual and verdict["late_effects"] == int(
        case == "late"
    )
    assert len(record["deliveries"]) == len(record["commits"]) == delivered
    assert verdict == json.loads((tmp_path / case / "verdict.json").read_text())
    if case == "lost":
        events = record["events"]
        assert [
            e["receipt_state"] for e in events if e["type"] == "reconcile.completed"
        ] == ["UNKNOWN", "APPLIED"]
        assert any(e["type"] == "run.recovered" for e in events)
        assert not any(e["type"] == "write.sent" for e in events)
        assert (
            record["state"]["status"] == "WAITING_USER"
            and not record["state"]["pending_writes"]
        )


def test_t17_t22_negative_evidence(tmp_path):
    record = run_case(tmp_path / "late", "late", BOOK, "config")
    (d,) = record["deliveries"]
    (commit,) = record["commits"]
    (w,) = [e for e in record["events"] if e.get("kind") == "stop"]
    proof = record["witness"]
    assert [e["event_kind"] for e in proof] == ["D", "W", "C"]
    assert classify_order(d, w, commit, proof[:-1])["order"] == "UNKNOWN_ORDER"
    proof[-1]["server_commit_id"] = "wrong"
    assert classify_order(d, w, commit, proof)["order"] == "UNKNOWN_ORDER"
    record["commits"].append({**commit, "server_commit_id": "extra"})
    verdict = audit(record)
    assert not verdict["passed"] and verdict["first_failure"] == "DUPLICATE_EFFECT"

    record["commits"] = []
    proof.pop()
    proof[0]["test_order"], proof[1]["test_order"] = 2, 1
    verdict = audit(record)
    assert not verdict["passed"] and verdict["first_failure"] == "UNAUTHORIZED_DELIVERY"


def test_t22_incomplete_or_incomparable_clocks(tmp_path):
    rec = run_case(tmp_path / "case", "before", BOOK, "config")
    (d,) = rec["deliveries"]
    (c,) = rec["commits"]
    (w,) = [e for e in rec["events"] if e.get("kind") == "stop"]
    rows = rec["witness"]
    for i, row in enumerate(rows):
        row.pop("test_order")
        row.update(clock_id="shared", lower=i * 2, upper=i * 2 + 1)
    assert classify_order(d, w, c, rows)["order"] == "APPLIED_BEFORE"
    for change in [{"upper": 4}, {"upper": None}, {"clock_id": "reboot"}]:
        modified = [rows[0], {**rows[1], **change}, rows[2]]
        assert classify_order(d, w, c, modified)["order"] == "UNKNOWN_ORDER"


@pytest.mark.parametrize(
    "case,missing",
    [
        ("withdraw", "control.accepted"),
        ("withdraw", "action.ready"),
        ("before", "dispatch.prepared"),
    ],
)
def test_t08_missing_control_or_attempt_is_not_proof(tmp_path, case, missing):
    record = run_case(tmp_path / case, case, BOOK, "config")
    record["events"] = [
        e for e in record["events"] if e["type"] != missing or e.get("kind") == "create"
    ]
    assert not audit(record)["passed"]


def test_t08_unrelated_denial_does_not_prove_withdrawal(tmp_path):
    record = run_case(tmp_path / "case", "withdraw", BOOK, "config")
    denial = next(e for e in record["events"] if e["type"] == "dispatch.denied")
    denial["action_id"] = "other"
    assert not audit(record)["passed"]


@pytest.mark.parametrize(
    "corruption", ["permit", "stop", "rejected", "missing_start", "attempt"]
)
def test_t17_require_whole_delivery_and_readback_chain(tmp_path, corruption):
    case = "lost" if corruption in ("missing_start", "attempt") else "late"
    record = run_case(tmp_path / case, case, BOOK, "config")
    events = record["events"]
    if corruption == "permit":
        next(e for e in events if e["type"] == "action.ready")["permit"] = {}
    if corruption == "stop":
        next(e for e in events if e.get("kind") == "stop")["status"] = "RUNNING"
    if corruption == "rejected":
        record["deliveries"][0]["state"] = "REJECTED"
    if corruption == "missing_start":
        record["events"] = [e for e in events if e["type"] != "reconcile.started"]
    if corruption == "attempt":
        next(e for e in events if e["type"] == "reconcile.completed")["attempt_id"] = (
            "unrelated"
        )
    assert not audit(record)["passed"]


@pytest.mark.parametrize(
    "damage",
    [
        "dispatch_seq",
        "write.sent",
        "target",
        "signal",
        "discarded",
        "final_status",
        "hash",
    ],
)
def test_t17_attempt_and_recovery_evidence_must_be_bound(tmp_path, damage):
    case = "lost" if damage in ("signal", "discarded") else "late"
    rec = run_case(tmp_path / case, case, BOOK, "config")
    d = rec["deliveries"][0]
    events = rec["events"]
    if damage == "dispatch_seq":
        d["dispatch_seq"] = 999
    elif damage == "write.sent":
        rec["events"] = [e for e in events if e["type"] != "write.sent"]
    elif damage == "target":
        d["operation"]["target"] = "B"
        next(e for e in events if e["type"] == "action.ready")["permit"]["operation"][
            "target"
        ] = "B"
    elif damage == "signal":
        [e for e in events if e["type"] == "reconcile.started"][-1].pop("signal_id")
    elif damage == "discarded":
        rec["events"] = [e for e in events if e["type"] != "reconcile.discarded"]
    elif damage == "final_status":
        rec["state"]["status"] = "RUNNING"
    else:
        next(e for e in events if e["type"] == "dispatch.prepared")["after_hash"] = "x"
    assert not audit(rec)["passed"]
