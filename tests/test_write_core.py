"""One permit per approval, including across revocation and process restart."""

import sqlite3
from contextlib import closing
from dataclasses import asdict, replace

import pytest

from streampilot.core import Coordinator, CoordinatorError
from streampilot.execution.conditional import authorize_replace, register
from streampilot.execution.contracts import REPLACE
from streampilot.execution.operations import LocalService


@pytest.fixture
def store(tmp_path):
    with LocalService(tmp_path / "service.db") as service:
        service.seed("A", 0)
        yield service


def claim(c, run):
    return c.claim_write(run, ttl_ns=5_000_000_000)


def test_pending_write_blocks_other_permits_even_if_already_issued(tmp_path, store):
    with Coordinator(tmp_path) as c:
        store.seed("B", 0)
        run = authorize_replace(c, store.snapshot("A"), 1, "one")
        held = claim(c, authorize_replace(c, store.snapshot("B"), 2, "two"))
        sent = c.dispatch(claim(c, run), store.handoff)
        assert c.dispatch(held, store.send)["reason"] == "PENDING_WRITE"
        store.apply(sent["attempt_id"])
        assert (
            c.reconcile(run, sent["operation_id"], store)["operation_state"]
            == "APPLIED"
        )
        assert c.dispatch(held, store.send)["type"] == "write.sent"
        assert len(store.deliveries()) == 2


def test_modified_and_spent_permits_cannot_deliver(tmp_path, store):
    with Coordinator(tmp_path) as c:
        run = authorize_replace(c, store.snapshot("A"), 1, "one")
        permit = claim(c, run)
        forged = permit | {"operation": permit["operation"] | {"body": ["other"]}}
        assert c.dispatch(forged, store.send)["reason"] == "INVALID_PERMIT"
        sent = c.dispatch(permit, store.handoff)
        store.reject(sent["attempt_id"])
        result = c.reconcile(run, sent["operation_id"], store)
        assert result["operation_state"] == "ABSENT" and not result["retry_eligible"]
        assert c.dispatch(permit, store.send)["reason"] == "CONSUMED"
        with pytest.raises(CoordinatorError):
            claim(c, run)
        assert len(store.deliveries()) == 1 and not store.commits()


def test_no_unconditional_write(tmp_path, store):
    with Coordinator(tmp_path) as c:
        unsupported = replace(REPLACE, supports_conditional_write=False)
        before = store.snapshot("A")
        run = register(
            c,
            "one",
            {"contract": asdict(unsupported)},
            fixture_id=unsupported.completion_validator,
            action="replace",
            namespace="resource",
            prepare=lambda: {
                "service_id": before["service_id"],
                "target": before["target"],
                "expected_etag": before["etag"],
                "before": before["value"],
                "body": 1,
            },
        )
        with pytest.raises(CoordinatorError):
            claim(c, run)
        assert not store.deliveries()


def test_expiry_between_durable_prepare_and_handoff(tmp_path, store):
    now = 0

    def tick(point):
        nonlocal now
        if point == "dispatch.before_handoff":
            now += 5_000_000_000

    with Coordinator(tmp_path, clock=lambda: now, checkpoint=tick) as c:
        run = authorize_replace(c, store.snapshot("A"), 1, "one")
        assert c.dispatch(claim(c, run), store.send)["reason"] == "EXPIRED"
        assert not store.deliveries() and not c.has_pending_writes()
        assert c.snapshot(run)["operations"][0]["send_count"] == 0


def test_failed_stop_freezes_before_gate_release_and_across_restart(tmp_path, store):
    stopping = False

    def fail(point):
        if stopping and point == "control.before_commit":
            raise OSError

    with Coordinator(tmp_path, checkpoint=fail) as c:
        run = authorize_replace(c, store.snapshot("A"), 1, "one")
        permit = claim(c, run)
        stopping = True
        with pytest.raises(CoordinatorError):
            c.submit(run, {"kind": "stop", "client_event_id": "cancel"})
        assert c.dispatch(permit, store.send)["type"] == "dispatch.denied"
    with Coordinator(tmp_path) as c:
        assert c.dispatch(permit, store.send)["type"] == "dispatch.denied"
        assert not store.deliveries()


def test_interrupted_check_retains_signal_budget_and_stop(tmp_path, store):
    class Interrupted:
        def lookup(self, operation):
            raise SystemExit

    with Coordinator(tmp_path) as c:
        run = authorize_replace(c, store.snapshot("A"), 1, "one")
        sent = c.dispatch(claim(c, run), store.send)
        op = sent["operation_id"]
        c.submit(run, {"client_event_id": "cancel", "kind": "stop"})
        with pytest.raises(SystemExit):
            c.reconcile(run, op, Interrupted(), signal_id="first")
    with Coordinator(tmp_path) as c:
        assert (
            c.reconcile(run, op, store, signal_id="first")["reason"]
            == "CHECK_SIGNAL_REQUIRED"
        )
        result = c.reconcile(run, op, store, signal_id="second")
        assert result["operation_state"] == "APPLIED" and result["residual"]
        assert c.reconcile(run, op, store, signal_id="third")["reason"] == "CHECK_LIMIT"
        assert len(store.commits()) == 1


@pytest.mark.parametrize("legacy_contract", [True, False])
def test_reopen_ledger_without_agent_authorizations_is_readback_only(
    tmp_path, store, legacy_contract
):
    with Coordinator(tmp_path) as c:
        before = store.snapshot("A")
        run = authorize_replace(c, before, 1, "once")
        permit = claim(c, run)
        sent = c.dispatch(permit, store.send)

    # Earlier ledgers have the same operation/attempt records but lack the
    # dedicated authorization table. Never infer a new permission from them.
    with closing(sqlite3.connect(tmp_path / "state.sqlite3")) as old, old:
        old.execute("DROP TABLE write_authorizations")
        old.execute("UPDATE operations SET spec=json_remove(spec,'$.service_id')")
        if not legacy_contract:
            old.execute("UPDATE operations SET spec=json_remove(spec,'$.contract')")

    with Coordinator(tmp_path) as c:
        assert authorize_replace(c, before, 1, "once") == run
        with pytest.raises(CoordinatorError):
            claim(c, run)
        assert c.dispatch(permit, store.send)["type"] == "dispatch.denied"
        with pytest.raises(ValueError, match="RECONCILE_REQUIRED"):
            authorize_replace(c, store.snapshot("A"), 2, "another")
        (pending,) = c.snapshot(run)["pending_writes"]
        assert pending["attempt_id"] == sent["attempt_id"]
        result = c.reconcile(run, pending["operation_id"], store)
        assert result["operation_state"] == "APPLIED" and not c.has_pending_writes()
        assert len(store.commits()) == len(store.deliveries()) == 1


def test_only_a_settled_attempt_allows_explicit_conflict_resolution(tmp_path, store):
    with Coordinator(tmp_path) as c:
        run = authorize_replace(c, store.snapshot("A"), 1, "one")
        sent = c.dispatch(claim(c, run), store.handoff)
        op = sent["operation_id"]
        assert c.reconcile(run, op, store)["operation_state"] == "UNKNOWN"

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
        store.edit("A", "user")
        store.apply(sent["attempt_id"])
        assert (
            c.reconcile(run, op, store, signal_id="edited")["operation_state"]
            == "CONFLICT"
        )
        resolve()
        assert not c.has_pending_writes()
        assert not store.commits() and store.read("A")["value"] == "user"


def test_expired_approval_cannot_clear_uncertainty(tmp_path, store, monkeypatch):
    with Coordinator(tmp_path) as c:
        run = authorize_replace(c, store.snapshot("A"), 1, "one")
        sent = c.dispatch(claim(c, run), store.handoff)
        op = sent["operation_id"]
        assert c.reconcile(run, op, store)["operation_state"] == "UNKNOWN"
        store.apply(sent["attempt_id"])
        monkeypatch.setattr("streampilot.core.effects.time_ns", lambda: 2**63 - 1)
        assert c.reconcile(run, op, store, signal_id="late")["reason"] == "DEADLINE"
        assert c.has_pending_writes() and len(store.deliveries()) == 1
