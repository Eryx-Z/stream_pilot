"""P0.4 integration against two independent SQLite databases."""

import json
from dataclasses import replace

import pytest

from streampilot.asynctool.guard import failed
from streampilot.core import Coordinator, CoordinatorError
from streampilot.core.effects import classify_effect
from streampilot.execution.inbox import INBOX, Inbox, authorize

BOOK = "a" * 64


@pytest.fixture
def env(tmp_path):
    with Inbox(tmp_path / "service.db") as box, Coordinator(tmp_path) as c:
        box.seed("A", [])
        yield c, box


def test_t11_same_intent_conflicting_body_and_explicit_second_send(env):
    c, box = env
    run = authorize(c, box, BOOK, "u1")
    assert authorize(c, box, BOOK, "u1") == run
    sent = c.dispatch(c.issue(run, "send"), box.send)
    op = sent["operation_id"]
    assert c.reconcile(run, op, box)["receipt_state"] == "APPLIED"
    assert c.dispatch(c.issue(run, "send"), box.send)["reason"] == "ALREADY_APPLIED"
    with pytest.raises(ValueError, match="OPERATION_CONFLICT"):
        authorize(c, box, "b" * 64, "u1")
    run = authorize(c, box, BOOK, "u2")
    second = c.dispatch(c.issue(run, "send"), box.send)
    assert second["operation_id"] != op
    assert c.reconcile(run, second["operation_id"], box)["receipt_state"] == "APPLIED"
    assert len(box.commits()) == len(box.deliveries()) == 2
    assert box.read("A")["value"] == [BOOK, BOOK]
    assert not [e for e in c.events(run) if e["type"] == "effect.residual"]


@pytest.mark.parametrize(
    "idempotent,edited", [(True, False), (False, False), (True, True)]
)
def test_t10_rejection_allows_at_most_one_retry(env, idempotent, edited):
    c, box = env
    run = authorize(
        c, box, BOOK, "u1", contract=replace(INBOX, supports_idempotency=idempotent)
    )
    sent = c.dispatch(c.issue(run, "send"), box.handoff)
    box.reject(sent["attempt_id"])
    if edited:
        box.edit("A", [])
    result = c.reconcile(run, sent["operation_id"], box)
    if edited or not idempotent:
        assert result["reason"] == ("USER_EDIT" if edited else "RETRY_UNSAFE")
        assert not result["retry_eligible"]
    else:
        assert result["retry_eligible"]
        again = c.dispatch(c.issue(run, "send"), box.handoff)
        assert again["operation_id"] == sent["operation_id"]
        assert again["attempt_id"] != sent["attempt_id"]
        box.reject(again["attempt_id"])
        last = c.reconcile(run, sent["operation_id"], box)
        assert last["reason"] == "RETRY_UNSAFE" and not last["retry_eligible"]
    with pytest.raises(CoordinatorError):
        c.issue(run, "send")
    assert not box.commits()


def test_t12_no_conditional_write_no_delivery(env):
    c, box = env
    run = authorize(
        c, box, BOOK, "u1", contract=replace(INBOX, supports_conditional_write=False)
    )
    assert (
        c.dispatch(c.issue(run, "send"), box.send)["reason"]
        == "CONDITIONAL_WRITE_REQUIRED"
    )
    assert not box.deliveries()


@pytest.mark.parametrize("when", ["during_lookup", "before_commit"])
def test_t12_same_value_edit_fences_observation_and_service(env, when, monkeypatch):
    c, box = env
    run = authorize(c, box, BOOK, "u1")
    sent = c.dispatch(c.issue(run, "send"), box.handoff)
    op = sent["operation_id"]
    box.reject(sent["attempt_id"])
    if when == "during_lookup":
        lookup = box.lookup

        def race(key):
            result = lookup(key)
            box.edit("A", [])
            return result

        monkeypatch.setattr(box, "lookup", race)
    else:
        assert c.reconcile(run, op, box)["retry_eligible"]
        second = c.dispatch(c.issue(run, "send"), box.handoff)
        box.edit("A", [])
        box.apply(second["attempt_id"])
    assert c.reconcile(run, op, box)["reason"] == "USER_EDIT"
    assert box.read("A") == {"target": "A", "etag": "2", "value": []}
    assert not box.commits()


def test_t21_mixed_receipt_requires_matching_service_proof(env):
    c, box = env
    run = authorize(c, box, BOOK, "u1")
    sent = c.dispatch(c.issue(run, "send"), box.send)
    op = sent["operation_id"]
    operation = {
        **box.deliveries()[0]["operation"],
        "attempt_id": sent["attempt_id"],
        "send_count": 1,
    }
    observed = box.snapshot("A")
    mixed = {**box.lookup(op), "notification_status": False}
    assert failed(json.dumps(mixed))
    for raw in [mixed, dict(reversed(mixed.items()))]:
        result = classify_effect(operation, json.dumps(raw), observed)
        assert result.primary_effect == "APPLIED" and result.secondary_failures == (
            "notification_status",
        )
        assert result.evidence_refs and not result.retry_eligible
    for raw in [
        "bad",
        '{"success":false}',
        '{"sent_status":true,"sent_status":false}',
        {**mixed, "attempt_id": "wrong"},
        {**mixed, "sent_status": False},
        {**mixed, "server_commit_id": None},
    ]:
        result = classify_effect(operation, raw, observed)
        assert (
            result.primary_effect in ("UNKNOWN", "CONFLICT")
            and not result.retry_eligible
        )
    assert (
        classify_effect({**operation, "contract": None}, mixed, observed).primary_effect
        == "UNKNOWN"
    )
    assert c.reconcile(run, op, box)["secondary_failures"] == ["notification_status"]
    assert c.dispatch(c.issue(run, "send"), box.send)["type"] == "dispatch.denied"


def test_older_sent_operation_still_requires_consistent_sources(env):
    c, box = env
    run = authorize(c, box, BOOK, "u1")
    sent = c.dispatch(c.issue(run, "send"), box.send)
    op = box.deliveries()[0]["operation"]
    del op["service_id"]
    op.update(attempt_id=sent["attempt_id"], send_count=1)
    receipt = box.lookup(sent["operation_id"])
    observed = box.snapshot("A")
    assert classify_effect(op, receipt, observed).primary_effect == "APPLIED"
    for other in (observed | {"service_id": "other"}, box.read("A")):
        assert classify_effect(op, receipt, other).primary_effect == "UNKNOWN"
    # Earlier applications supplied neither identity.
    del receipt["service_id"]
    assert classify_effect(op, receipt, box.read("A")).primary_effect == "APPLIED"


def test_t09_check_signal_and_budget_survive_reopen(tmp_path):
    with Inbox(tmp_path / "box") as box:
        box.seed("A", [])
        with Coordinator(tmp_path) as c:
            run = authorize(c, box, BOOK, "u1")
            sent = c.dispatch(c.issue(run, "send"), box.handoff)
            op = sent["operation_id"]
            assert c.reconcile(run, op, box)["receipt_state"] == "UNKNOWN"
            assert c.reconcile(run, op, box)["type"] == "reconcile.discarded"
        with Coordinator(tmp_path) as c:
            assert (
                c.reconcile(run, op, box, signal_id="check")["receipt_state"]
                == "UNKNOWN"
            )
            for signal in ("check", "another"):
                assert (
                    c.reconcile(run, op, box, signal_id=signal)["type"]
                    == "reconcile.discarded"
                )
            assert c.snapshot(run)["pending_writes"]
            assert sum(e["type"] == "reconcile.started" for e in c.events(run)) == 2


def test_t09_expired_uncertainty_cannot_be_cleared(env, monkeypatch):
    c, box = env
    run = authorize(c, box, BOOK, "u1")
    sent = c.dispatch(c.issue(run, "send"), box.handoff)
    op = sent["operation_id"]
    c.reconcile(run, op, box)
    box.apply(sent["attempt_id"])
    monkeypatch.setattr("streampilot.core.effects.time_ns", lambda: 2**63 - 1)
    assert c.reconcile(run, op, box, signal_id="check")["reason"] == "DEADLINE"
    assert c.snapshot(run)["pending_writes"] and len(box.deliveries()) == 1


def test_t13_stop_preserves_pending_model_and_service(tmp_path):
    with Inbox(tmp_path / "box") as box:
        box.seed("A", [])
        with Coordinator(tmp_path) as c:
            run = authorize(c, box, BOOK, "u1")
            held = c.issue(run, "send")
            sent = c.dispatch(c.issue(run, "send"), box.handoff)
            old = {**c.snapshot(run), "request_id": "model-pending"}
            c.submit(run, {"kind": "stop", "client_event_id": "stop"})
            c.quiesce(
                run, keys_released=True, inflight_models=((old["request_id"], "call"),)
            )
            assert c.install(old, {}, [])["type"] == "plan.rejected"
        box.apply(sent["attempt_id"])
        with Coordinator(tmp_path) as c:
            (q,) = [e for e in c.events(run) if e["type"] == "control.quiesced"]
            assert q["inflight_external"] == [sent["attempt_id"], old["request_id"]]
            assert c.reconcile(run, sent["operation_id"], box)["residual"]
            assert c.dispatch(held, box.send)["type"] == "dispatch.denied"
            assert c.snapshot(run)["status"] == "STOPPED" and not c.publications(run)
            assert len(box.deliveries()) == 1


def test_t09_lost_readback_token_cannot_block_next_signal(tmp_path):
    class Interrupt:
        def lookup(self, key):
            raise InterruptedErrorFromCrash

    class InterruptedErrorFromCrash(BaseException):
        pass

    with Inbox(tmp_path / "box") as box:
        box.seed("A", [])
        with Coordinator(tmp_path) as c:
            run = authorize(c, box, BOOK, "u1")
            sent = c.dispatch(c.issue(run, "send"), box.send)
            op = sent["operation_id"]
            with pytest.raises(InterruptedErrorFromCrash):
                c.reconcile(run, op, Interrupt())
        with Coordinator(tmp_path) as c:
            assert (
                c.reconcile(run, op, box, signal_id="retry-check")["receipt_state"]
                == "APPLIED"
            )
            assert len(box.commits()) == 1


def test_t09_second_confirmation_requires_explicit_resume(env):
    c, box = env
    run = authorize(c, box, BOOK, "u1")
    sent = c.dispatch(c.issue(run, "send"), box.handoff)
    op = sent["operation_id"]
    c.reconcile(run, op, box)
    with pytest.raises(ValueError, match="RECONCILE_REQUIRED"):
        authorize(c, box, BOOK, "u2")
    box.apply(sent["attempt_id"])
    result = c.reconcile(run, op, box, signal_id="available")
    assert result["receipt_state"] == "APPLIED"
    with pytest.raises(CoordinatorError):
        c.issue(run, "send")
    resumed = c.submit(
        run,
        {"kind": "resume", "client_event_id": "resume"},
        observation=c.snapshot(run)["observation"],
    )
    assert resumed["status"] == "REPLANNING"
    snapshot = c.planning_snapshot(run)
    c.install(snapshot, snapshot["goal"], snapshot["nodes"])
    assert c.snapshot(run)["pending_writes"][0]["state"] == "RECHECK"
    assert (
        c.reconcile(run, op, box, signal_id="available")["type"]
        == "reconcile.discarded"
    )
    assert (
        c.reconcile(run, op, box, signal_id="resume-refresh")["operation_state"]
        == "APPLIED"
    )
    assert c.reconcile(run, op, box, signal_id="again")["type"] == "reconcile.discarded"
    assert not c.snapshot(run)["pending_writes"] and len(box.deliveries()) == 1


def test_t12_revision_during_readback_requires_fresh_evidence(env, monkeypatch):
    c, box = env
    run = authorize(c, box, BOOK, "u1")
    sent = c.dispatch(c.issue(run, "send"), box.send)
    op = sent["operation_id"]
    lookup = box.lookup

    def revise(key):
        result = lookup(key)
        c.submit(
            run, {"kind": "revise", "client_event_id": "pause", "text": "先等一下"}
        )
        return result

    monkeypatch.setattr(box, "lookup", revise)
    assert c.reconcile(run, op, box)["operation_state"] == "RECHECK"
    monkeypatch.setattr(box, "lookup", lookup)
    assert (
        c.reconcile(run, op, box, signal_id="refresh")["operation_state"] == "APPLIED"
    )
    assert len(box.deliveries()) == 1


def test_t09_expiry_at_handoff_prevents_delivery(tmp_path, monkeypatch):
    def expire(point):
        if point == "dispatch.before_handoff":
            monkeypatch.setattr("streampilot.core.effects.time_ns", lambda: 2**63 - 1)

    with Inbox(tmp_path / "box") as box, Coordinator(tmp_path, checkpoint=expire) as c:
        box.seed("A", [])
        run = authorize(c, box, BOOK, "u1")
        outcome = c.dispatch(c.issue(run, "send"), box.send)
        assert outcome["type"] == "dispatch.denied" and outcome["reason"] == "EXPIRED"
        assert not box.deliveries() and not c.snapshot(run)["pending_writes"]
        assert c.snapshot(run)["operations"][0]["send_count"] == 0


def test_t09_pending_write_blocks_preissued_other_inbox(env):
    c, box = env
    box.seed("B", [])
    a = authorize(c, box, BOOK, "u1")
    b = authorize(c, box, BOOK, "u2", target="B")
    held = c.issue(b, "send")
    sent = c.dispatch(c.issue(a, "send"), box.handoff)
    assert c.reconcile(a, sent["operation_id"], box)["receipt_state"] == "UNKNOWN"
    denied = c.dispatch(held, box.send)
    assert denied["type"] == "dispatch.denied" and denied["reason"] == "PENDING_WRITE"
    assert len(box.deliveries()) == 1 and not box.commits()
    box.apply(sent["attempt_id"])
    assert (
        c.reconcile(a, sent["operation_id"], box, signal_id="ready")["receipt_state"]
        == "APPLIED"
    )
    assert c.dispatch(c.issue(b, "send"), box.send)["type"] == "write.sent"


@pytest.mark.parametrize("during", [False, True])
def test_t10_permit_must_follow_absence(env, during):
    c, box = env
    run = authorize(c, box, BOOK, "u1")
    if not during:
        held = c.issue(run, "send")
    sent = c.dispatch(c.issue(run, "send"), box.handoff)
    if during:
        held = c.issue(run, "send")
    box.reject(sent["attempt_id"])
    assert c.reconcile(run, sent["operation_id"], box)["retry_eligible"]
    assert c.dispatch(held, box.send)["type"] == "dispatch.denied"
    assert c.dispatch(c.issue(run, "send"), box.send)["type"] == "write.sent"
    assert len(box.deliveries()) == 2 and len(box.commits()) == 1


def test_t09_stale_absence_on_second_check_allows_fresh_readback(env, monkeypatch):
    c, box = env
    run = authorize(c, box, BOOK, "u1")
    sent = c.dispatch(c.issue(run, "send"), box.handoff)
    op = sent["operation_id"]
    assert c.reconcile(run, op, box)["receipt_state"] == "UNKNOWN"
    box.reject(sent["attempt_id"])
    lookup = box.lookup

    def revise(key):
        result = lookup(key)
        c.submit(run, {"kind": "revise", "client_event_id": "rev", "text": "先等一下"})
        return result

    monkeypatch.setattr(box, "lookup", revise)
    result = c.reconcile(run, op, box, signal_id="available")
    assert (
        result["receipt_state"] == "ABSENT" and result["operation_state"] == "RECHECK"
    )
    monkeypatch.setattr(box, "lookup", lookup)
    assert (
        c.reconcile(run, op, box, signal_id="recheck").get("operation_state")
        == "ABSENT"
    )
    assert not c.snapshot(run)["pending_writes"] and not box.commits()
    assert len(box.deliveries()) == 1


def test_t09_crash_during_refresh_keeps_previously_confirmed_attempt(tmp_path):
    class Interrupted:
        def lookup(self, op):
            raise SystemExit

    with Inbox(tmp_path / "box") as box:
        box.seed("A", [])
        with Coordinator(tmp_path) as c:
            run = authorize(c, box, BOOK, "u1")
            sent = c.dispatch(c.issue(run, "send"), box.handoff)
            op = sent["operation_id"]
            c.reconcile(run, op, box)
            box.apply(sent["attempt_id"])
            c.reconcile(run, op, box, signal_id="available")
            c.submit(
                run,
                {"kind": "resume", "client_event_id": "resume"},
                observation=c.snapshot(run)["observation"],
            )
            state = c.planning_snapshot(run)
            c.install(state, state["goal"], state["nodes"])
            with pytest.raises(SystemExit):
                c.reconcile(run, op, Interrupted(), signal_id="refresh")
        with Coordinator(tmp_path) as c:
            assert (
                c.reconcile(run, op, box, signal_id="refresh")["type"]
                == "reconcile.discarded"
            )
            assert (
                c.reconcile(run, op, box, signal_id="after-restart").get(
                    "operation_state"
                )
                == "APPLIED"
            )
            assert len(box.commits()) == len(box.deliveries()) == 1


@pytest.mark.parametrize("off_loop", [False, True])
async def test_wrong_target_cannot_contribute_evidence_or_secondary_failures(
    env, off_loop
):
    c, box = env
    box.seed("B", ["unrelated"])
    run = authorize(c, box, BOOK, "u1")
    sent = c.dispatch(c.issue(run, "send"), box.send)
    op = sent["operation_id"]

    class WrongTarget:
        lookup = box.lookup

        def read(self, target):
            return box.snapshot("B")

    if off_loop:
        event = await c.reconcile_async(run, op, WrongTarget())
    else:
        event = c.reconcile(run, op, WrongTarget())
    assert event["operation_state"] == "UNKNOWN"
    assert event["evidence_refs"] == event["secondary_failures"] == []
    assert event["after_hash"] is None
    assert c.snapshot(run)["conflicts"][0]["current"] is None
    assert c.reconcile(run, op, box, signal_id="ready")["operation_state"] == "APPLIED"
