"""One permit per approval, including across revocation and process restart."""

import sqlite3
from contextlib import closing
from dataclasses import replace

import pytest

from streampilot.core import Coordinator, CoordinatorError
from streampilot.execution.inbox import INBOX, Inbox, authorize

DIGEST = "a" * 64


@pytest.fixture
def box(tmp_path):
    with Inbox(tmp_path / "service.db") as service:
        service.seed("A", [])
        yield service


def claim(c, run):
    return c.claim_write(run, ttl_ns=5_000_000_000)


def test_pending_write_blocks_other_permits_even_if_already_issued(tmp_path, box):
    with Coordinator(tmp_path, contracts=(INBOX,)) as c:
        box.seed("B", [])
        run = authorize(c, box, DIGEST, "one")
        held = claim(c, authorize(c, box, DIGEST, "two", target="B"))
        sent = c.dispatch(claim(c, run), box.handoff)
        assert c.dispatch(held, box.send)["reason"] == "PENDING_WRITE"
        box.apply(sent["attempt_id"])
        assert (
            c.reconcile(run, sent["operation_id"], box)["operation_state"] == "APPLIED"
        )
        assert c.dispatch(held, box.send)["type"] == "write.sent"
        assert len(box.deliveries()) == 2


def test_modified_and_spent_permits_cannot_deliver(tmp_path, box):
    with Coordinator(tmp_path, contracts=(INBOX,)) as c:
        run = authorize(c, box, DIGEST, "one")
        permit = claim(c, run)
        forged = permit | {"operation": permit["operation"] | {"body": ["other"]}}
        assert c.dispatch(forged, box.send)["reason"] == "INVALID_PERMIT"
        sent = c.dispatch(permit, box.handoff)
        box.reject(sent["attempt_id"])
        result = c.reconcile(run, sent["operation_id"], box)
        assert result["operation_state"] == "ABSENT" and not result["retry_eligible"]
        assert c.dispatch(permit, box.send)["reason"] == "CONSUMED"
        with pytest.raises(CoordinatorError):
            claim(c, run)
        assert len(box.deliveries()) == 1 and not box.commits()


def test_no_unconditional_write(tmp_path, box):
    with Coordinator(tmp_path, contracts=(INBOX,)) as c:
        unsupported = replace(INBOX, supports_conditional_write=False)
        run = authorize(c, box, DIGEST, "one", contract=unsupported)
        with pytest.raises(CoordinatorError):
            claim(c, run)
        assert not box.deliveries()


def test_expiry_between_durable_prepare_and_handoff(tmp_path, box):
    now = 0

    def tick(point):
        nonlocal now
        if point == "dispatch.before_handoff":
            now += 5_000_000_000

    with Coordinator(
        tmp_path, contracts=(INBOX,), clock=lambda: now, checkpoint=tick
    ) as c:
        run = authorize(c, box, DIGEST, "one")
        assert c.dispatch(claim(c, run), box.send)["reason"] == "EXPIRED"
        assert not box.deliveries() and not c.has_pending_writes()
        assert c.snapshot(run)["operations"][0]["send_count"] == 0


def test_failed_stop_freezes_before_gate_release_and_across_restart(tmp_path, box):
    stopping = False

    def fail(point):
        if stopping and point == "control.before_commit":
            raise OSError

    with Coordinator(tmp_path, contracts=(INBOX,), checkpoint=fail) as c:
        run = authorize(c, box, DIGEST, "one")
        permit = claim(c, run)
        stopping = True
        with pytest.raises(CoordinatorError):
            c.submit(run, {"kind": "stop", "client_event_id": "cancel"})
        assert c.dispatch(permit, box.send)["type"] == "dispatch.denied"
    with Coordinator(tmp_path, contracts=(INBOX,)) as c:
        assert c.dispatch(permit, box.send)["type"] == "dispatch.denied"
        assert not box.deliveries()


def test_interrupted_check_retains_signal_budget_and_stop(tmp_path, box):
    class Interrupted:
        def lookup(self, operation):
            raise SystemExit

    with Coordinator(tmp_path, contracts=(INBOX,)) as c:
        run = authorize(c, box, DIGEST, "one")
        sent = c.dispatch(claim(c, run), box.send)
        op = sent["operation_id"]
        c.submit(run, {"client_event_id": "cancel", "kind": "stop"})
        with pytest.raises(SystemExit):
            c.reconcile(run, op, Interrupted(), signal_id="first")
    with Coordinator(tmp_path, contracts=(INBOX,)) as c:
        assert (
            c.reconcile(run, op, box, signal_id="first")["reason"]
            == "CHECK_SIGNAL_REQUIRED"
        )
        result = c.reconcile(run, op, box, signal_id="second")
        assert result["operation_state"] == "APPLIED" and result["residual"]
        assert c.reconcile(run, op, box, signal_id="third")["reason"] == "CHECK_LIMIT"
        assert len(box.commits()) == 1


@pytest.mark.parametrize("legacy_contract", [True, False])
def test_reopen_ledger_without_agent_authorizations_is_readback_only(
    tmp_path, box, legacy_contract
):
    with Coordinator(tmp_path, contracts=(INBOX,)) as c:
        run = authorize(c, box, DIGEST, "once")
        permit = claim(c, run)
        sent = c.dispatch(permit, box.send)

    # Earlier ledgers have the same operation/attempt records but lack the
    # dedicated authorization table. Never infer a new permission from them.
    with closing(sqlite3.connect(tmp_path / "state.sqlite3")) as old, old:
        old.execute("DROP TABLE write_authorizations")
        old.execute("UPDATE operations SET spec=json_remove(spec,'$.service_id')")
        if not legacy_contract:
            old.execute("UPDATE operations SET spec=json_remove(spec,'$.contract')")

    with Coordinator(tmp_path, contracts=(INBOX,)) as c:
        assert authorize(c, box, DIGEST, "once") == run
        with pytest.raises(CoordinatorError):
            claim(c, run)
        assert c.dispatch(permit, box.send)["type"] == "dispatch.denied"
        with pytest.raises(ValueError, match="RECONCILE_REQUIRED"):
            authorize(c, box, DIGEST, "another")
        (pending,) = c.snapshot(run)["pending_writes"]
        assert pending["attempt_id"] == sent["attempt_id"]
        result = c.reconcile(run, pending["operation_id"], box)
        assert result["operation_state"] == "APPLIED" and not c.has_pending_writes()
        assert len(box.commits()) == len(box.deliveries()) == 1


def test_only_a_settled_attempt_allows_explicit_conflict_resolution(tmp_path, box):
    with Coordinator(tmp_path, contracts=(INBOX,)) as c:
        run = authorize(c, box, DIGEST, "one")
        sent = c.dispatch(claim(c, run), box.handoff)
        op = sent["operation_id"]
        assert c.reconcile(run, op, box)["operation_state"] == "UNKNOWN"

        def resolve():
            (conflict,) = c.snapshot(run)["conflicts"]
            return c.submit(
                run,
                {
                    "kind": "resolve",
                    "client_event_id": "keep",
                    "decision": "keep_current",
                    "conflict_id": conflict["conflict_id"],
                    "resource_version": conflict["resource_version"],
                },
            )

        with pytest.raises(CoordinatorError):
            resolve()
        assert c.has_pending_writes()
        box.edit("A", ["user"])
        box.apply(sent["attempt_id"])
        assert (
            c.reconcile(run, op, box, signal_id="edited")["operation_state"]
            == "CONFLICT"
        )
        resolve()
        assert not c.has_pending_writes()
        assert not box.commits() and box.read("A")["value"] == ["user"]


def test_expired_approval_cannot_clear_uncertainty(tmp_path, box, monkeypatch):
    with Coordinator(tmp_path, contracts=(INBOX,)) as c:
        run = authorize(c, box, DIGEST, "one")
        sent = c.dispatch(claim(c, run), box.handoff)
        op = sent["operation_id"]
        assert c.reconcile(run, op, box)["operation_state"] == "UNKNOWN"
        box.apply(sent["attempt_id"])
        monkeypatch.setattr("streampilot.core.effects.time_ns", lambda: 2**63 - 1)
        assert c.reconcile(run, op, box, signal_id="late")["reason"] == "DEADLINE"
        assert c.has_pending_writes() and len(box.deliveries()) == 1


@pytest.mark.parametrize("status, expected", [(None, "UNKNOWN"), (False, "CONFLICT")])
def test_inbox_requires_consistent_primary_status(tmp_path, box, status, expected):
    class BrokenReceipt:
        def lookup(self, key):
            return box.lookup(key) | {"sent_status": status}

        read = box.snapshot

    with Coordinator(tmp_path, contracts=(INBOX,)) as c:
        run = authorize(c, box, DIGEST, "one")
        sent = c.dispatch(claim(c, run), box.send)
        op = sent["operation_id"]
        event = c.reconcile(run, op, BrokenReceipt())
        assert event["operation_state"] == expected
        assert not event["secondary_failures"] and c.has_pending_writes()
        correct = c.reconcile(run, op, box, signal_id="restored")
        assert correct["operation_state"] == "APPLIED"
        assert correct["secondary_failures"] == ["notification_status"]
        assert len(box.commits()) == 1
