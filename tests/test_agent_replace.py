"""Conditional replacement relies only on the registered ledger proof."""

import json
from dataclasses import replace

import pytest
from support.model_context import records

from streampilot.agent import Agent, WriteTool, dump_trace, replay_trace
from streampilot.core import Coordinator
from streampilot.execution.conditional import authorize_replace
from streampilot.execution.contracts import REPLACE
from streampilot.execution.operations import LocalService


@pytest.fixture
def store(tmp_path):
    with Coordinator(tmp_path / "journal") as c, LocalService(tmp_path / "data") as db:
        db.seed("k.λ", {"status": "unknown", "revision": 17})
        yield c, db


@pytest.mark.parametrize(
    "case, state",
    [
        ("ok", "APPLIED"),
        ("lost_ack", "APPLIED"),
        ("unrelated_flags", "APPLIED"),
        ("no_commit_id", "UNKNOWN"),
        ("no_service_id", "UNKNOWN"),
        ("wrong_service_id", "UNKNOWN"),
        ("wrong_attempt", "CONFLICT"),
        ("same_value_edit", "CONFLICT"),
        ("pending", "UNKNOWN"),
        ("absent", "ABSENT"),
    ],
)
async def test_replace_checks_only_the_registered_ledger_proof(store, case, state):
    c, db = store
    original = db.snapshot("k.λ")
    body = {"error": True, "custom_status": False, "note": ["WAIT", 0, None]}
    run = authorize_replace(c, original, body, "edit-1")
    if case == "same_value_edit":
        db.edit("k.λ", original["value"])

    def handoff(envelope):
        if case in ("pending", "absent"):
            db.handoff(envelope)
            if case == "absent":
                db.reject(envelope["attempt_id"])
        else:
            db.send(envelope)
        if case == "lost_ack":
            raise OSError("lost")

    class Readback:
        def lookup(self, op):
            receipt = db.lookup(op)
            if case == "unrelated_flags":
                receipt.update(error=True, custom_status=False, cache_status=False)
            if case == "no_commit_id":
                receipt.pop("server_commit_id")
                receipt.update(success=True, custom_status=True)
            if case == "no_service_id":
                del receipt["service_id"]
            if case == "wrong_service_id":
                receipt["service_id"] = "another"
            if case == "wrong_attempt":
                receipt.update(attempt_id="other")
            return receipt

        def read(self, target):
            return db.snapshot(target)

    seen = []

    async def chat(messages):
        seen.append(messages)
        if not any("write" in line for line in records(messages[1]["content"])):
            yield '{"type":"TOOL_CALL","name":"ζ.04","arguments":{}}'
        else:
            yield '{"type":"TEXT","text":"OK"}\n{"type":"FINISH"}'

    action = WriteTool(
        "ζ.04", c, run, Readback(), handoff, lambda t, call: True, "Apply one change."
    )
    agent = Agent(chat, {}, verify=lambda t, text: text == "OK")
    async with agent.start("apply", write=action) as session:
        result = await session.result()
    assert result.write.state == state
    assert result.write.secondary_failures == ()
    assert (result.text == "OK") == (state == "APPLIED")
    assert len(seen) == (2 if state == "APPLIED" else 1)
    assert len(db.deliveries()) == 1
    committed = case not in ("pending", "absent", "same_value_edit")
    assert len(db.commits()) == int(committed)
    assert db.read("k.λ")["value"] == (body if committed else original["value"])
    assert c.snapshot(run)["operations"][0]["state"] == state
    replay_trace(dump_trace(result))
    for private in (
        "k.λ",
        "custom_status",
        "cache_status",
        "edit-1",
        run,
        db.service_id,
    ):
        assert private not in str(seen) + dump_trace(result)


def test_replace_is_bound_to_exact_input_version_and_payload(store):
    c, db = store
    current = db.snapshot("k.λ")
    body = [{"v": False}]
    run = authorize_replace(c, current, body, "edit-1")
    body[0]["v"] = True
    assert authorize_replace(c, current, [{"v": False}], "edit-1") == run
    for before, after in (
        (current, body),
        (current | {"etag": "2"}, [{"v": False}]),
        (current | {"target": "x"}, [{"v": False}]),
        (current | {"value": None}, [{"v": False}]),
    ):
        with pytest.raises(ValueError, match="OPERATION_CONFLICT"):
            authorize_replace(c, before, after, "edit-1")
    assert len(c.run_ids()) == 1
    assert c.snapshot(run)["authorization"]["body"] == [{"v": False}]


@pytest.mark.parametrize(
    "change, value",
    [
        ({"etag": ""}, None),
        ({"target": " "}, 42),
        ({"value": object()}, []),
        ({}, {1: "implicit coercion"}),
        ({}, float("inf")),
        ({}, "\ud800"),
    ],
)
def test_invalid_conditional_input_never_creates_an_authority(store, change, value):
    c, db = store
    with pytest.raises(ValueError):
        authorize_replace(c, db.snapshot("k.λ") | change, value, "invalid")
    assert not c.run_ids() and not db.deliveries()


def test_simultaneous_authorizations_install_exactly_one_version(store):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Barrier

    c, db = store
    before = db.snapshot("k.λ")
    ready = Barrier(6, timeout=5)

    def register(_):
        ready.wait()
        return authorize_replace(c, before, None, "event")

    with ThreadPoolExecutor(6) as pool:
        (run,) = set(pool.map(register, range(6)))
    assert c.run_ids() == [run]
    assert c.snapshot(run)["authorization"]["body"] is None
    assert len([e for e in c.events(run) if e["type"] == "control.accepted"]) == 1
    assert not db.deliveries()


def test_replacement_cannot_target_another_copy_of_the_same_key(store, tmp_path):
    c, db = store
    snapshot = db.snapshot("k.λ")
    run = authorize_replace(c, snapshot, 18, "edit-1")
    with LocalService(tmp_path / "other") as other:
        other.seed("k.λ", snapshot["value"])
        assert db.read("k.λ") == other.read("k.λ")
        assert db.snapshot("k.λ") != other.snapshot("k.λ")
        with pytest.raises(ValueError, match="OPERATION_CONFLICT"):
            authorize_replace(c, other.snapshot("k.λ"), 18, "edit-1")
        event = c.dispatch(c.claim_write(run, ttl_ns=10**9), other.send)
        assert event["reason"] == "SERVICE_MISMATCH"
        assert not c.snapshot(run)["pending_writes"]
        assert not other.deliveries() and db.read("k.λ") == other.read("k.λ")
    with LocalService(tmp_path / "data") as again:
        assert again.snapshot("k.λ") == snapshot
        new = authorize_replace(c, snapshot, 18, "edit-2")
        sent = c.dispatch(c.claim_write(new, ttl_ns=10**9), again.send)
        assert (
            c.reconcile(new, sent["operation_id"], again)["operation_state"]
            == "APPLIED"
        )
        assert db.read("k.λ")["value"] == 18


def test_missing_scope_or_wrong_contract_cannot_authorize_a_generic_write(store):
    c, db = store
    for original in (db.read("k.λ"), db.snapshot("k.λ") | {"contract": "other.v1"}):
        with pytest.raises(ValueError):
            authorize_replace(c, original, 18, "edit-1")
    assert not c.run_ids()


@pytest.mark.parametrize("fail_after_commit", [False, True])
def test_plain_exception_message_never_certifies_non_delivery(store, fail_after_commit):
    c, db = store
    run = authorize_replace(c, db.snapshot("k.λ"), None, "original")

    def uncertain(envelope):
        if fail_after_commit:
            db.send(envelope)
        raise ValueError("SERVICE_MISMATCH")

    with pytest.raises(ValueError):
        c.dispatch(c.claim_write(run, ttl_ns=10**9), uncertain)
    (op,) = c.snapshot(run)["pending_writes"]
    assert op["state"] == "POSSIBLE"
    verdict = c.reconcile(run, op["operation_id"], db)
    assert verdict["operation_state"] == ("APPLIED" if fail_after_commit else "UNKNOWN")


def test_local_store_cannot_be_reopened_as_a_different_contract(store, tmp_path):
    class OtherService(LocalService):
        _contract = replace(REPLACE, completion_validator="other.v1")

    with pytest.raises(ValueError, match="contract"), OtherService(tmp_path / "data"):
        pytest.fail("a resource store cannot change contracts")


def test_a_later_route_error_cannot_erase_a_possible_delivery(store, tmp_path):
    c, db = store
    run = authorize_replace(c, db.snapshot("k.λ"), 18, "first")
    with LocalService(tmp_path / "other") as other:

        def composite(envelope):
            db.send(envelope)
            other.send(envelope)

        with pytest.raises(ValueError, match="service"):
            c.dispatch(c.claim_write(run, ttl_ns=10**9), composite)
        assert not other.deliveries() and len(db.commits()) == 1
        with pytest.raises(ValueError, match="RECONCILE_REQUIRED"):
            authorize_replace(c, db.snapshot("k.λ"), 19, "second")
        (op,) = c.snapshot(run)["pending_writes"]
        assert c.reconcile(run, op["operation_id"], db)["operation_state"] == "APPLIED"


@pytest.mark.parametrize("applied", [True, False])
@pytest.mark.parametrize("proof", ["wrong", "missing"])
def test_crossed_observation_does_not_prove_application_or_absence(
    store, tmp_path, proof, applied
):
    c, db = store
    with LocalService(tmp_path / "other") as other:
        other.seed("k.λ", db.read("k.λ")["value"])
        run = authorize_replace(c, db.snapshot("k.λ"), 18, "edit-1")
        event = c.dispatch(c.claim_write(run, ttl_ns=10**9), db.handoff)
        if applied:
            db.apply(event["attempt_id"])
            other.edit("k.λ", 18)
        else:
            db.reject(event["attempt_id"])
        db.edit("k.λ", "intervening edit")

        class Crossed:
            lookup = db.lookup
            read = other.snapshot if proof == "wrong" else other.read

        verdict = c.reconcile(run, event["operation_id"], Crossed())
        assert verdict["operation_state"] == "UNKNOWN"
        assert not verdict["retry_eligible"] and c.snapshot(run)["pending_writes"]
        assert verdict["after_hash"] is None
        assert c.snapshot(run)["conflicts"][0]["current"] is None
        correct = c.reconcile(run, event["operation_id"], db, signal_id="receipt")
        assert correct["operation_state"] == "CONFLICT"


def test_misrouted_evidence_is_not_copied_into_the_journal(store, tmp_path):
    c, db = store
    with LocalService(tmp_path / "other") as other:
        other.seed("k.λ", "unrelated-private-value")
        run = authorize_replace(c, db.snapshot("k.λ"), 18, "edit-1")
        event = c.dispatch(c.claim_write(run, ttl_ns=10**9), db.send)

        class Misdirected:
            def lookup(self, key):
                return db.lookup(key) | {
                    "service_id": other.service_id,
                    "hidden": "unrelated-receipt",
                }

            read = other.snapshot

        verdict = c.reconcile(run, event["operation_id"], Misdirected())
        assert verdict["operation_state"] == "UNKNOWN"
        assert verdict["server_commit_id"] is None
        saved = json.dumps([c.events(run), c.snapshot(run)])
        assert "unrelated-" not in saved and other.service_id not in saved


def test_a_receipt_for_a_different_operation_is_not_archived(store):
    c, db = store
    db.seed("other", 7)
    first = authorize_replace(c, db.snapshot("other"), 8, "one")
    sent = c.dispatch(c.claim_write(first, ttl_ns=10**9), db.send)
    previous = sent["operation_id"]
    assert c.reconcile(first, previous, db)["operation_state"] == "APPLIED"
    run = authorize_replace(c, db.snapshot("k.λ"), 18, "two")
    event = c.dispatch(c.claim_write(run, ttl_ns=10**9), db.send)

    class WrongReceipt:
        def lookup(self, key):
            return db.lookup(previous)

        read = db.snapshot

    verdict = c.reconcile(run, event["operation_id"], WrongReceipt())
    assert verdict["operation_state"] == "UNKNOWN"
    assert verdict["server_commit_id"] is None
    assert previous not in json.dumps([c.events(run), c.snapshot(run)])


def test_registration_uses_the_journal_without_loading_unrelated_history(
    store, monkeypatch
):
    c, db = store
    original = db.snapshot("k.λ")
    run = authorize_replace(c, original, "first", "one")
    first = c.dispatch(c.claim_write(run, ttl_ns=10**9), db.send)

    def no_history(key):
        raise AssertionError("registration read an unrelated run")

    monkeypatch.setattr(c, "snapshot", no_history)
    with pytest.raises(ValueError, match="RECONCILE_REQUIRED"):
        authorize_replace(c, db.snapshot("k.λ"), "next", "two")
    c.reconcile(run, first["operation_id"], db)
    assert authorize_replace(c, db.snapshot("k.λ"), "next", "two") != run
