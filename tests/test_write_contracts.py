"""Write evidence and application contracts, with only the core SDK installed."""

import sqlite3
from contextlib import closing
from dataclasses import asdict, replace

import pytest

from streampilot.core import Coordinator, CoordinatorError
from streampilot.execution.conditional import authorize_replace, register
from streampilot.execution.contracts import REPLACE, Contract, ReceiptCheck
from streampilot.execution.operations import LocalService


@pytest.mark.parametrize("applied", [True, False])
def test_new_readback_clears_a_snapshot_mismatch_without_resuming(tmp_path, applied):
    with LocalService(tmp_path / "store") as db, Coordinator(tmp_path / "log") as c:
        db.seed("a", 0)
        before = db.snapshot("a")
        run = authorize_replace(c, before, 1, "approve")
        permit = c.claim_write(run, ttl_ns=10**9)
        sent = c.dispatch(permit, db.handoff)
        (db.apply if applied else db.reject)(sent["attempt_id"])
        op = sent["operation_id"]

        class Replica:
            lookup = db.lookup

            def read(self, target):
                return before if applied else before | {"etag": "other"}

        first = c.reconcile(run, op, Replica())
        assert first["operation_state"] == "CONFLICT"
        assert first["reason"] == "OBSERVATION_MISMATCH"
        (conflict,) = c.snapshot(run)["conflicts"]
        assert conflict["reason"] == first["reason"]
        assert not c.write_confirmed(permit, sent["attempt_id"])

        second = c.reconcile(run, op, db, signal_id="fresh")
        assert second["operation_state"] == ("APPLIED" if applied else "ABSENT")
        snapshot = c.snapshot(run)
        assert not snapshot["conflicts"] and not snapshot["pending_writes"]
        assert snapshot["status"] == "RECOVERED" and snapshot["dispatch_frozen"]
        assert not c.write_confirmed(permit, sent["attempt_id"])
        assert c.dispatch(permit, db.send)["type"] == "dispatch.denied"
        assert len(db.deliveries()) == 1
        assert len(db.commits()) == int(applied)


def test_reopen_old_mismatch_only_clears_after_confirmed_readback(tmp_path):
    log = tmp_path / "log"
    with LocalService(tmp_path / "store") as db, Coordinator(log) as c:
        db.seed("a", 0)
        before = db.snapshot("a")
        run = authorize_replace(c, before, 1, "approve")
        op = c.dispatch(c.claim_write(run, ttl_ns=10**9), db.send)["operation_id"]

        class Replica:
            lookup = db.lookup

            def read(self, target):
                return before

        c.reconcile(run, op, Replica())

    # Old versions used USER_EDIT even for replica lag. A confirmed operation
    # could leave that conflict open and no longer allow another readback.
    with closing(sqlite3.connect(log / "state.sqlite3")) as old, old:
        old.execute("UPDATE conflicts SET reason='USER_EDIT'")
    with LocalService(tmp_path / "store") as db, Coordinator(log) as c:
        assert c.snapshot(run)["conflicts"] and c.has_pending_writes()
        assert (
            c.reconcile(run, op, db, signal_id="fresh")["operation_state"] == "APPLIED"
        )
        assert not c.snapshot(run)["conflicts"]
    with closing(sqlite3.connect(log / "state.sqlite3")) as old, old:
        old.execute("UPDATE conflicts SET resolution=NULL")
        old.execute("UPDATE runs SET status='WAITING_USER'")
    with Coordinator(log) as c:
        state = c.snapshot(run)
        assert not state["conflicts"] and state["status"] == "RECOVERED"
        assert state["dispatch_frozen"] and not c.has_pending_writes()


class CheckedContract(Contract):
    def validate(self, receipt):
        if receipt.get("ack") is not True:
            return ReceiptCheck("UNKNOWN_EFFECT")
        return ReceiptCheck()


CHECKED = CheckedContract(
    "checked.v1", supports_lookup=True, supports_conditional_write=True
)


class CheckedStore(LocalService):
    _contract = CHECKED

    def lookup(self, operation_id):
        return super().lookup(operation_id) | {"ack": True}


def approve(c, db, event):
    before = db.snapshot("a")
    return register(
        c,
        event,
        {"contract": asdict(CHECKED)},
        fixture_id=CHECKED.completion_validator,
        action="replace",
        namespace="checked",
        prepare=lambda: {
            "service_id": db.service_id,
            "target": "a",
            "expected_etag": before["etag"],
            "before": before["value"],
            "body": 1,
        },
    )


def test_extra_contract_is_local_and_required_again_on_reopen(tmp_path):
    log = tmp_path / "log"
    with CheckedStore(tmp_path / "store") as db:
        db.seed("a", 0)
        with Coordinator(log, contracts=(CHECKED,)) as c:
            run = approve(c, db, "one")
            op = c.dispatch(c.claim_write(run, ttl_ns=10**9), db.send)["operation_id"]
        with Coordinator(log) as c:
            assert c.reconcile(run, op, db)["reason"] == "UNSUPPORTED_CONTRACT"
            assert c.has_pending_writes()
        with Coordinator(log, contracts=(CHECKED,)) as c:
            assert c.reconcile(run, op, db)["operation_state"] == "APPLIED"
        with Coordinator(tmp_path / "other") as c:
            with pytest.raises(CoordinatorError) as exc:
                c.claim_write(approve(c, db, "untrusted"), ttl_ns=10**9)
            assert exc.value.code == "WRITE_UNAVAILABLE"
        assert len(db.deliveries()) == 1


@pytest.mark.parametrize("extra", [(CHECKED, CHECKED), (replace(REPLACE),)])
def test_contract_names_cannot_shadow_another_validator(tmp_path, extra):
    with pytest.raises(ValueError, match="duplicate"):
        Coordinator(tmp_path, contracts=extra)


@pytest.mark.parametrize("failure", ["error", "invalid", "rewrite"])
def test_custom_validator_cannot_replace_or_corrupt_ledger_proof(tmp_path, failure):
    class Faulty(CheckedContract):
        def validate(self, receipt):
            if failure == "error":
                raise ValueError
            if failure == "invalid":
                return None
            receipt["attempt_id"] = sent["attempt_id"]
            return ReceiptCheck()

    with (
        CheckedStore(tmp_path / "store") as db,
        Coordinator(tmp_path / "log", contracts=(Faulty(**asdict(CHECKED)),)) as c,
    ):
        db.seed("a", 0)
        run = approve(c, db, "one")
        sent = c.dispatch(c.claim_write(run, ttl_ns=10**9), db.send)

        class Crossed:
            read = db.snapshot

            def lookup(self, key):
                return db.lookup(key) | {"attempt_id": "other"}

        result = c.reconcile(run, sent["operation_id"], Crossed())
        assert result["operation_state"] == (
            "CONFLICT" if failure == "rewrite" else "UNKNOWN"
        )
        assert c.snapshot(run)["operations"][0]["receipt"]["attempt_id"] == "other"
        assert c.has_pending_writes()
