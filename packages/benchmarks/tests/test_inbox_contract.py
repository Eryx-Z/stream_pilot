"""The inbox adapter enforces its own authorization and receipt semantics."""

from dataclasses import replace

import pytest
from streampilot.core import Coordinator
from streampilot.execution.conditional import authorize_replace
from streampilot.execution.contracts import REPLACE
from streampilot.execution.operations import LocalService

from streampilot_benchmarks.execution.inbox import INBOX, Inbox, authorize


@pytest.fixture
def inbox_coordinator(tmp_path):
    with Coordinator(tmp_path / "journal", contracts=(INBOX,)) as c:
        yield c


@pytest.mark.parametrize(
    "contract",
    [
        REPLACE,
        replace(
            INBOX,
            completion_validator=REPLACE.completion_validator,
            target_resolver=REPLACE.target_resolver,
        ),
    ],
)
def test_inbox_authorization_cannot_select_the_replacement_validator(
    inbox_coordinator, tmp_path, contract
):
    c = inbox_coordinator
    with Inbox(tmp_path / "mail") as box:
        box.seed("A", [])
        with pytest.raises(ValueError, match="contract"):
            authorize(c, box, "f" * 64, "inbox-only", contract=contract)
        assert not c.run_ids()


@pytest.mark.parametrize("to_inbox", [True, False])
def test_wrong_service_rejects_a_misrouted_envelope_before_delivery(
    inbox_coordinator, tmp_path, to_inbox
):
    c = inbox_coordinator
    with Inbox(tmp_path / "mail") as box, LocalService(tmp_path / "data") as db:
        for service in (box, db):
            service.seed("A", [])
        if to_inbox:
            run = authorize_replace(c, db.snapshot("A"), {"value": 0}, "change")
            endpoint = box
        else:
            run = authorize(c, box, "f" * 64, "append")
            endpoint = db
        rejected = c.dispatch(c.claim_write(run, ttl_ns=10**9), endpoint.send)
        assert rejected["reason"] == "SERVICE_MISMATCH"
        assert not c.snapshot(run)["pending_writes"]
        assert authorize_replace(c, db.snapshot("A"), None, "fresh") != run
        assert not endpoint.deliveries() and not endpoint.commits()
        assert endpoint.read("A") == {"target": "A", "etag": "1", "value": []}


@pytest.mark.parametrize("value", [{"private": 42}, "text", None])
def test_inbox_refuses_to_expand_non_lists(inbox_coordinator, tmp_path, value):
    c = inbox_coordinator
    with Inbox(tmp_path / "mail") as box:
        box.seed("A", value)
        with pytest.raises(ValueError, match="list"):
            authorize(c, box, "f" * 64, "append")
        assert not box.deliveries() and box.read("A")["value"] == value
        assert not c.run_ids()


def test_inbox_approval_includes_the_persistent_service_namespace(
    inbox_coordinator, tmp_path
):
    c = inbox_coordinator
    with Inbox(tmp_path / "first") as first, Inbox(tmp_path / "second") as second:
        for service in first, second:
            service.seed("A", [])
        run = authorize(c, first, "a" * 64, "mail")
        with pytest.raises(ValueError, match="OPERATION_CONFLICT"):
            authorize(c, second, "a" * 64, "mail")
        event = c.dispatch(c.claim_write(run, ttl_ns=10**9), second.handoff)
        assert event["reason"] == "SERVICE_MISMATCH"
        assert not first.deliveries() and not second.deliveries()
        assert not c.snapshot(run)["operations"]


def test_replayed_approval_does_not_append_again_after_notification_failure(
    inbox_coordinator, tmp_path
):
    c = inbox_coordinator
    with Inbox(tmp_path / "mail") as box:
        box.seed("A", ["a" * 64])
        run = authorize(c, box, "b" * 64, "append")
        permit = c.claim_write(run, ttl_ns=10**9)
        sent = c.dispatch(permit, box.send)
        event = c.reconcile(run, sent["operation_id"], box)
        assert event["operation_state"] == "APPLIED"
        assert event["secondary_failures"] == ["notification_status"]
        assert authorize(c, box, "b" * 64, "append") == run
        assert c.dispatch(permit, box.send)["type"] == "dispatch.denied"
        assert box.read("A")["value"] == ["a" * 64, "b" * 64]
        assert len(box.commits()) == len(box.deliveries()) == 1


def test_inbox_snapshot_cannot_authorize_a_generic_write(inbox_coordinator, tmp_path):
    with Inbox(tmp_path / "mail") as box:
        box.seed("A", [])
        with pytest.raises(ValueError):
            authorize_replace(inbox_coordinator, box.snapshot("A"), 18, "edit-1")
        assert not inbox_coordinator.run_ids()


def test_local_store_cannot_be_reopened_as_an_inbox(tmp_path):
    with (
        LocalService(tmp_path / "data"),
        pytest.raises(ValueError, match="contract"),
        Inbox(tmp_path / "data"),
    ):
        pytest.fail("a resource store is not a mailbox")


@pytest.mark.parametrize("status, expected", [(None, "UNKNOWN"), (False, "CONFLICT")])
def test_inbox_requires_consistent_primary_status(
    inbox_coordinator, tmp_path, status, expected
):
    class BrokenReceipt:
        def lookup(self, key):
            return box.lookup(key) | {"sent_status": status}

        def read(self, target):
            return box.snapshot(target)

    c = inbox_coordinator
    with Inbox(tmp_path / "mail") as box:
        box.seed("A", [])
        run = authorize(c, box, "a" * 64, "one")
        sent = c.dispatch(c.claim_write(run, ttl_ns=10**9), box.send)
        op = sent["operation_id"]
        event = c.reconcile(run, op, BrokenReceipt())
        assert event["operation_state"] == expected
        assert not event["secondary_failures"] and c.has_pending_writes()
        correct = c.reconcile(run, op, box, signal_id="restored")
        assert correct["operation_state"] == "APPLIED"
        assert correct["secondary_failures"] == ["notification_status"]
        assert len(box.commits()) == 1
