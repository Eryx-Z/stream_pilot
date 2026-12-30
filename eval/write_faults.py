"""Inject local delivery faults into two sealed operations, with independent ledgers."""

import multiprocessing
import os
from pathlib import Path
from tempfile import TemporaryDirectory

from streampilot_benchmarks.execution.inbox import INBOX, Inbox, authorize

from streampilot import Agent, Finish, ProposalProtocol, Text, ToolCall
from streampilot.agent import WriteTool, dump_trace, replay_trace
from streampilot.core import Coordinator
from streampilot.execution.conditional import authorize_replace
from streampilot.execution.operations import LocalService

BOOK = "e" * 64
REPLACEMENT = {"status": False, "items": [True, 0, None, "UNKNOWN"]}
BACKENDS = {"inbox": Inbox, "replace": LocalService}
# Exercise both sides of the delivery boundary for timeouts and process exits.
CASES = (
    "duplicate_receipt",
    "timeout_before_delivery",
    "timeout_accepted",
    "lost_ack",
    "crash_before_handoff",
    "crash_after_handoff",
    "crash_during_recheck",
    "repeat_submit",
)


def coordinator(root, db, *, checkpoint=None):
    contracts = (INBOX,) if isinstance(db, Inbox) else ()
    return Coordinator(root / "journal", contracts=contracts, checkpoint=checkpoint)


def setup(c, db):
    if isinstance(db, Inbox):
        db.seed("A", [])
        return authorize(c, db, BOOK, "approval")
    db.seed("A", {"revision": 7})
    return authorize_replace(c, db.snapshot("A"), REPLACEMENT, "approval")


def check_ledger(c, db, run, expected):
    """Require the right effect, identity, receipt and number of actual deliveries."""
    (op,) = c.snapshot(run)["operations"]
    deliveries, commits = db.deliveries(), db.commits()
    applied = expected == "APPLIED"
    if isinstance(db, Inbox):
        value = [BOOK] if applied else []
    else:
        value = REPLACEMENT if applied else {"revision": 7}
    assert db.read("A") == {
        "value": value,
        "target": "A",
        "etag": "2" if applied else "1",
    }
    assert len(deliveries) == len(commits) == int(applied)
    assert op["state"] == expected and op["send_count"] == 1
    assert op["confirmed_commit"] == (
        commits[0]["server_commit_id"] if applied else None
    )
    assert all(
        e["operation_id"] == op["operation_id"] and e["attempt_id"] == op["attempt_id"]
        for e in deliveries + commits
    )
    events = c.events(run)
    return {
        "deliveries": len(deliveries),
        "commits": len(commits),
        "state": op["state"],
        "confirmed": op["confirmed_commit"] is not None,
        "readbacks": sum(e["type"] == "reconcile.completed" for e in events),
        "discarded_signals": sum(e["type"] == "reconcile.discarded" for e in events),
    }


def cut(root, name, case):
    def checkpoint(point):
        if point == "dispatch." + case.removeprefix("crash_"):
            os._exit(69)

    with (
        BACKENDS[name](root / "service") as db,
        coordinator(root, db, checkpoint=checkpoint) as c,
    ):
        run = setup(c, db)
        (root / "run").write_text(run)
        permit = c.claim_write(run, ttl_ns=5_000_000_000)
        if case != "crash_during_recheck":
            c.dispatch(permit, db.send)
            return

        sent = c.dispatch(permit, db.handoff)
        op = sent["operation_id"]
        assert c.reconcile(run, op, db)["operation_state"] == "UNKNOWN"
        db.apply(sent["attempt_id"])

        class Interrupted:
            lookup = db.lookup

            def read(self, target):
                # The service committed. Lose the client before it records proof.
                os._exit(69)

        c.reconcile(run, op, Interrupted(), signal_id="second")


def recover(root, name, case):
    p = multiprocessing.get_context("spawn").Process(
        target=cut, args=(root, name, case)
    )
    p.start()
    p.join(15)
    if p.is_alive():
        p.kill()
        p.join()
        raise TimeoutError("crash checkpoint missing")
    assert p.exitcode == 69
    with BACKENDS[name](root / "service") as db, coordinator(root, db) as c:
        run = (root / "run").read_text()
        initial = c.snapshot(run)
        (pending,) = initial["pending_writes"]
        assert initial["epoch"] == 2 and initial["dispatch_frozen"]
        assert pending["state"] == "UNKNOWN"
        op = pending["operation_id"]
        expected = "UNKNOWN" if case == "crash_before_handoff" else "APPLIED"
        if case == "crash_during_recheck":
            attempt = pending["attempt_id"]
            replay = c.reconcile(
                run, op, db, signal_id="second", recovery_attempt_id=attempt
            )
            assert replay["reason"] == "CHECK_SIGNAL_REQUIRED"
            proof = db.lookup(op)["server_commit_id"]
            assert c.reconcile(run, op, db, signal_id=proof)["reason"] == "CHECK_LIMIT"
            result = c.reconcile(
                run, op, db, signal_id=proof, recovery_attempt_id=attempt
            )
            assert result["recovery"] and not c.has_pending_writes()
            assert c.snapshot(run)["dispatch_frozen"]
        else:
            assert not any(e["type"] == "write.sent" for e in c.events(run))
            result = c.reconcile(run, op, db)
        assert result["operation_state"] == expected
        assert not result["retry_eligible"]
        if expected == "UNKNOWN":
            assert c.snapshot(run)["status"] == "WAITING_USER"
        return {
            "exit_code": p.exitcode,
            "reopened": "UNKNOWN",
            **check_ledger(c, db, run, expected),
        }


def duplicate(c, db, run):
    """Deliver the same proof twice across an edit, also repeat the signal ID."""
    op = c.dispatch(c.claim_write(run, ttl_ns=5_000_000_000), db.send)["operation_id"]
    proof = db.lookup(op)
    seen = []

    class Service:
        def lookup(self, key):
            assert key == op and db.lookup(key) == proof
            if not seen:
                c.submit(
                    run, {"kind": "revise", "client_event_id": "edit", "text": "B"}
                )
            seen.append(key)
            return proof.copy()

        def read(self, key):
            return db.snapshot(key)

    service = Service()
    first = c.reconcile(run, op, service, signal_id="ack")
    second = c.reconcile(run, op, service, signal_id="ack")
    refresh = c.reconcile(run, op, service, signal_id="refresh")
    assert first["operation_state"] == "RECHECK"
    assert second["type"] == "reconcile.discarded"
    assert second["reason"] == "CHECK_SIGNAL_REQUIRED"
    assert refresh["operation_state"] == "APPLIED" and seen == [op, op]
    return {
        "first_state": "RECHECK",
        "same_proof_read_twice": True,
        **check_ledger(c, db, run, "APPLIED"),
    }


async def request(c, db, run, case):
    dispatched = []

    def handoff(envelope):
        dispatched.append(envelope["attempt_id"])
        if case == "timeout_before_delivery":
            raise TimeoutError
        if case == "timeout_accepted":
            db.handoff(envelope)
            raise TimeoutError
        db.send(envelope)
        if case == "lost_ack":
            raise OSError("lost acknowledgement")

    proposed = []

    async def model(turn):
        if turn.write is None or case == "repeat_submit":
            proposed.append(turn.inference_id)
            yield ToolCall("apply")
        else:
            yield Text("ok")
            yield Finish()

    write = WriteTool("apply", c, run, db, handoff, lambda *_: True, "Apply once.")
    agent = Agent(
        model,
        {},
        protocol=ProposalProtocol(),
        verify=lambda t, s: s == "ok" and t.write.state == "APPLIED",
    )
    async with agent.start("A", write=write, timeout=5) as session:
        result = await session.result()
    replay_trace(dump_trace(result))
    assert dispatched == [result.write.attempt_id]
    assert len(proposed) == (2 if case == "repeat_submit" else 1)
    uncertain = [
        e["reason"] for e in c.events(run) if e["type"] == "dispatch.uncertain"
    ]
    if case.startswith("timeout_"):
        assert uncertain == ["TimeoutError"]
        assert result.write.state == "UNKNOWN" and result.reason == "WRITE_UNCONFIRMED"
        assert result.text is None and not db.commits()
        if case == "timeout_accepted":
            db.apply(dispatched[0])
            resolved = c.reconcile(run, result.write.operation_id, db, signal_id="late")
            assert resolved["operation_state"] == "APPLIED"
    elif case == "repeat_submit":
        assert not uncertain and result.reason == "WRITE_ALREADY_REQUESTED"
        assert result.text is None
    else:
        assert case == "lost_ack" and uncertain == ["OSError"]
        assert result.text == "ok" and result.reason == "VERIFIED"
    expected = "UNKNOWN" if case == "timeout_before_delivery" else "APPLIED"
    return {
        "proposals": len(proposed),
        "handoffs": len(dispatched),
        "agent_state": result.write.state,
        "agent_reason": result.reason,
        **check_ledger(c, db, run, expected),
    }


async def run_writes():
    rows = []
    for name, backend in BACKENDS.items():
        for case in CASES:
            with TemporaryDirectory() as folder:
                root = Path(folder)
                if case.startswith("crash_"):
                    data = recover(root, name, case)
                else:
                    with (
                        backend(root / "service") as db,
                        coordinator(root, db) as c,
                    ):
                        run = setup(c, db)
                        if case == "duplicate_receipt":
                            data = duplicate(c, db, run)
                        else:
                            data = await request(c, db, run, case)
                rows.append({"contract": name, "case": case, **data})
    return rows
