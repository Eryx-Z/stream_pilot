"""Write ledger recovery after a crash, service outage or expired approval."""

import asyncio
import multiprocessing
import os
import threading

import pytest

from streampilot.core import Coordinator, CoordinatorError
from streampilot.execution.conditional import authorize_replace
from streampilot.execution.operations import LocalService


def _crash_writer(root, cut):
    def checkpoint(point):
        if cut == point:
            os._exit(69)

    with (
        Coordinator(root / "log", checkpoint=checkpoint) as c,
        LocalService(root / "db") as store,
    ):
        store.seed("key", 0)
        run = authorize_replace(c, store.snapshot("key"), 1, "approval")
        sent = c.dispatch(c.claim_write(run, ttl_ns=5_000_000_000), store.send)
        op = sent["operation_id"]
        c.reconcile(run, op, Unavailable())

        class Interrupted:
            lookup = store.lookup

            def read(self, target):
                checkpoint("recheck")

        c.reconcile(run, op, Interrupted(), signal_id="second")


@pytest.mark.parametrize(
    "cut", ["dispatch.before_handoff", "dispatch.after_handoff", "recheck"]
)
def test_crash_does_not_reissue_writes(tmp_path, cut):
    child = multiprocessing.get_context("spawn").Process(
        target=_crash_writer, args=(tmp_path, cut)
    )
    child.start()
    child.join(15)
    if child.is_alive():
        child.kill()
        child.join()
        pytest.fail(f"writer never reached {cut}")
    assert child.exitcode == 69

    with Coordinator(tmp_path / "log") as c, LocalService(tmp_path / "db") as store:
        (run,) = c.run_ids()
        state = c.snapshot(run)
        (pending,) = state["pending_writes"]
        assert state["epoch"] == 2 and state["dispatch_frozen"]
        assert pending["state"] == "UNKNOWN"
        with pytest.raises(CoordinatorError):
            c.claim_write(run, ttl_ns=10**9)
        op = pending["operation_id"]
        if cut == "recheck":
            assert (
                c.reconcile(run, op, store, signal_id="new")["reason"] == "CHECK_LIMIT"
            )
            result = c.reconcile(
                run,
                op,
                store,
                signal_id="proof",
                recovery_attempt_id=pending["attempt_id"],
            )
        else:
            result = c.reconcile(run, op, store)
        applied = cut != "dispatch.before_handoff"
        assert result["operation_state"] == ("APPLIED" if applied else "UNKNOWN")
        assert not result["retry_eligible"]
        assert len(store.deliveries()) == len(store.commits()) == int(applied)
        assert store.read("key")["value"] == int(applied)


def test_failed_recovery_releases_single_writer_and_rolls_back(tmp_path):
    with Coordinator(tmp_path) as c, LocalService(tmp_path / "db") as store:
        with pytest.raises(BlockingIOError):
            Coordinator(tmp_path)
        store.seed("key", 0)
        run = authorize_replace(c, store.snapshot("key"), 1, "approval")

    def broken_clock():
        raise OSError("clock unavailable")

    with pytest.raises(OSError, match="clock unavailable"):
        Coordinator(tmp_path, clock=broken_clock)
    with Coordinator(tmp_path) as reopened:
        assert reopened.snapshot(run)["epoch"] == 2
        assert [e["type"] for e in reopened.events(run)] == [
            "control.accepted",
            "run.recovered",
        ]


class Unavailable:
    def lookup(self, operation_id):
        raise TimeoutError

    def read(self, target):
        raise TimeoutError


def test_recover_after_two_timeouts_and_restart_without_another_delivery(tmp_path):
    log = tmp_path / "log"
    with LocalService(tmp_path / "db") as store:
        store.seed("a", 0)
        store.seed("b", 0)
        with Coordinator(log) as c:
            run = authorize_replace(c, store.snapshot("a"), 1, "first")
            permit = c.claim_write(run, ttl_ns=10**9)
            sent = c.dispatch(permit, store.send)
            op, attempt = sent["operation_id"], sent["attempt_id"]
            for signal in (None, "second"):
                check = c.reconcile(run, op, Unavailable(), signal_id=signal)
                assert check["operation_state"] == "UNKNOWN"

        with Coordinator(log) as c:
            assert (
                c.reconcile(run, op, store, signal_id="later")["reason"]
                == "CHECK_LIMIT"
            )
            with pytest.raises(ValueError, match="RECONCILE_REQUIRED"):
                authorize_replace(c, store.snapshot("b"), 2, "next")

            proof = store.lookup(op)["server_commit_id"]
            result = c.reconcile(
                run, op, store, signal_id=proof, recovery_attempt_id=attempt
            )
            assert result["operation_state"] == "APPLIED"
            assert result["server_commit_id"] == proof and not result["retry_eligible"]
            assert not c.has_pending_writes() and not c.snapshot(run)["conflicts"]
            assert c.snapshot(run)["dispatch_frozen"]
            assert not c.write_confirmed(permit, attempt)
            assert c.dispatch(permit, store.send)["type"] == "dispatch.denied"
            assert len(store.deliveries()) == len(store.commits()) == 1
            assert authorize_replace(c, store.snapshot("b"), 2, "next") != run


@pytest.mark.parametrize("applied", [True, False])
async def test_expired_delivery_can_only_be_audited_not_reauthorized(
    tmp_path, monkeypatch, applied
):
    with Coordinator(tmp_path) as c, LocalService(tmp_path / "db") as store:
        store.seed("a", 0)
        run = authorize_replace(c, store.snapshot("a"), 1, "first")
        permit = c.claim_write(run, ttl_ns=10**9)
        sent = c.dispatch(permit, store.handoff)
        op, attempt = sent["operation_id"], sent["attempt_id"]
        (store.apply if applied else store.reject)(attempt)
        monkeypatch.setattr("streampilot.core.effects.time_ns", lambda: 2**63 - 1)
        assert c.reconcile(run, op, store)["reason"] == "DEADLINE"
        assert (
            c.reconcile(run, op, store, recovery_attempt_id=attempt)["reason"]
            == "CHECK_SIGNAL_REQUIRED"
        )
        result = await c.reconcile_async(
            run, op, store, signal_id="ledger-1", recovery_attempt_id=attempt
        )
        assert result["operation_state"] == ("APPLIED" if applied else "ABSENT")
        assert result["recovery"] and not result["retry_eligible"]
        assert c.snapshot(run)["dispatch_frozen"] and not c.has_pending_writes()
        assert not c.write_confirmed(permit, attempt)
        assert len(store.deliveries()) == 1 and len(store.commits()) == int(applied)
        audit = [e for e in c.events(run) if e.get("recovery")]
        assert [e["type"] for e in audit] == [
            "reconcile.discarded",
            "reconcile.started",
            "reconcile.completed",
        ]
        assert all(
            e["attempt_id"] == attempt and e["signal_id"] == "ledger-1"
            for e in audit[1:]
        )


@pytest.mark.parametrize("recovery", [False, True])
def test_recheck_cannot_reverse_a_previous_definitive_refusal(tmp_path, recovery):
    with Coordinator(tmp_path) as c, LocalService(tmp_path / "db") as store:
        store.seed("a", 0)
        run = authorize_replace(c, store.snapshot("a"), 1, "first")
        sent = c.dispatch(c.claim_write(run, ttl_ns=10**9), store.send)
        op, attempt = sent["operation_id"], sent["attempt_id"]

        class InconsistentLedger:
            read = store.snapshot

            def lookup(self, key):
                return {
                    "service_id": store.service_id,
                    "operation_id": key,
                    "attempt_id": attempt,
                    "state": "ABSENT",
                }

        # A definitive refusal conflicts with the changed resource. Later
        # reads must not replace that transport outcome with the opposite one.
        first = c.reconcile(run, op, InconsistentLedger())
        assert first["reason"] == "OBSERVATION_MISMATCH"
        if recovery:
            second = c.reconcile(run, op, InconsistentLedger(), signal_id="second")
            assert second["reason"] == "OBSERVATION_MISMATCH"
        result = c.reconcile(
            run,
            op,
            store,
            signal_id="new",
            recovery_attempt_id=attempt if recovery else None,
        )
        assert result["reason"] == "RECEIPT_CONFLICT"
        assert result["operation_state"] == "CONFLICT"
        assert c.has_pending_writes() and not c.snapshot(run)["conflicts"][0]["choices"]


def test_recovery_preserves_commit_version_even_after_a_failed_read(tmp_path):
    with Coordinator(tmp_path) as c, LocalService(tmp_path / "db") as store:
        store.seed("a", 0)
        run = authorize_replace(c, store.snapshot("a"), 1, "first")
        sent = c.dispatch(c.claim_write(run, ttl_ns=10**9), store.send)
        op, attempt = sent["operation_id"], sent["attempt_id"]
        store.edit("a", 1)  # Same value, different version from the original commit.
        assert c.reconcile(run, op, store)["reason"] == "OBSERVATION_MISMATCH"
        assert (
            c.reconcile(run, op, store, signal_id="second")["reason"]
            == "OBSERVATION_MISMATCH"
        )

        class WrongVersion:
            read = store.snapshot

            def lookup(self, key):
                return store.lookup(key) | {"etag": store.snapshot("a")["etag"]}

        failed = c.reconcile(
            run, op, Unavailable(), signal_id="outage", recovery_attempt_id=attempt
        )
        assert failed["operation_state"] == "UNKNOWN"
        result = c.reconcile(
            run, op, WrongVersion(), signal_id="back", recovery_attempt_id=attempt
        )
        assert result["reason"] == "RECEIPT_CONFLICT"
        assert c.has_pending_writes() and not c.snapshot(run)["conflicts"][0]["choices"]
        assert c.snapshot(run)["operations"][0]["receipt"] == store.lookup(op)


def test_recovery_requires_current_attempt_new_signal_and_original_service(tmp_path):
    log = tmp_path / "log"
    with (
        LocalService(tmp_path / "db") as store,
        LocalService(tmp_path / "other") as other,
    ):
        store.seed("a", 0)
        other.seed("a", 1)
        with Coordinator(log) as c:
            run = authorize_replace(c, store.snapshot("a"), 1, "first")
            sent = c.dispatch(c.claim_write(run, ttl_ns=10**9), store.send)
            op, attempt = sent["operation_id"], sent["attempt_id"]
            early = c.reconcile(
                run, op, store, signal_id="early", recovery_attempt_id=attempt
            )
            assert early["reason"] == "CHECK_AVAILABLE"
            assert c.snapshot(run)["status"] == "RUNNING"
            c.reconcile(run, op, Unavailable())
            c.reconcile(run, op, Unavailable(), signal_id="second")
            for key, signal, reason in [
                ("other", "new", "ATTEMPT_MISMATCH"),
                (attempt, " ", "CHECK_SIGNAL_REQUIRED"),
                (attempt, "second", "CHECK_SIGNAL_REQUIRED"),
            ]:
                denied = c.reconcile(
                    run, op, store, signal_id=signal, recovery_attempt_id=key
                )
                assert (
                    denied["type"] == "reconcile.discarded"
                    and denied["reason"] == reason
                )
            result = c.reconcile(
                run, op, other, signal_id="third", recovery_attempt_id=attempt
            )
            assert (
                result["operation_state"] == "UNKNOWN" and not result["evidence_refs"]
            )
            assert c.has_pending_writes()

        with Coordinator(log) as c:
            duplicate = c.reconcile(
                run, op, store, signal_id="third", recovery_attempt_id=attempt
            )
            assert duplicate["reason"] == "CHECK_SIGNAL_REQUIRED"
            assert c.has_pending_writes()
            result = c.reconcile(
                run, op, store, signal_id="fourth", recovery_attempt_id=attempt
            )
            assert result["operation_state"] == "APPLIED"
            assert not c.has_pending_writes()
            assert len(store.deliveries()) == len(store.commits()) == 1


async def test_stop_during_recovery_records_exactly_one_residual(tmp_path):
    with Coordinator(tmp_path) as c, LocalService(tmp_path / "db") as store:
        store.seed("a", 0)
        run = authorize_replace(c, store.snapshot("a"), 1, "first")
        sent = c.dispatch(c.claim_write(run, ttl_ns=10**9), store.send)
        op, attempt = sent["operation_id"], sent["attempt_id"]
        c.reconcile(run, op, Unavailable())
        c.reconcile(run, op, Unavailable(), signal_id="second")
        loop = asyncio.get_running_loop()
        started = asyncio.Event()
        release = threading.Event()

        class SlowService:
            read = store.snapshot

            def lookup(self, key):
                loop.call_soon_threadsafe(started.set)
                if not release.wait(5):
                    raise TimeoutError
                return store.lookup(key)

        task = asyncio.create_task(
            c.reconcile_async(
                run, op, SlowService(), signal_id="third", recovery_attempt_id=attempt
            )
        )
        try:
            await asyncio.wait_for(started.wait(), 2)
            concurrent = c.reconcile(
                run, op, store, signal_id="fourth", recovery_attempt_id=attempt
            )
            assert concurrent["reason"] == "ALREADY_CHECKED"
            c.submit(run, {"kind": "stop", "client_event_id": "cancel"})
        finally:
            release.set()
        result = await task
        assert result["operation_state"] == "APPLIED" and result["residual"]
        assert c.snapshot(run)["status"] == "STOPPED" and not c.has_pending_writes()
        settled = c.reconcile(
            run, op, store, signal_id="fifth", recovery_attempt_id=attempt
        )
        assert settled["reason"] == "ALREADY_CHECKED"
        assert sum(e["type"] == "effect.residual" for e in c.events(run)) == 1
        assert len(store.deliveries()) == len(store.commits()) == 1
