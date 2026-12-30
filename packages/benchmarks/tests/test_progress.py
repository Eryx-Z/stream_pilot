"""Offline public evidence only. No model, service or coordinator."""

from dataclasses import replace

from streampilot_benchmarks.execution.decisions import Limits, decide
from streampilot_benchmarks.planning.progress import (
    Receipt,
    Snapshot,
    Ticket,
    assess_all,
    assess_progress,
)
from streampilot_benchmarks.planning.requirements import (
    Goal,
    StepSpec,
    derive_requirements,
)

CATALOG = {
    "file": StepSpec("A", "read_file", ("file_verified",)),
    "lookup": StepSpec(
        "B1", "lookup_contact", ("unique_id",), required_values=("contact_id",)
    ),
    "draft": StepSpec("B2", "draft_local", ("draft_verified",), deps=("lookup",)),
    "directory": StepSpec("C", "list_directory", ("list_verified",)),
}
GOAL = Goal(1, ("file", "draft", "directory"))
A = Ticket("A", 1, "a1")
B = Ticket("B1", 1, "b1")
C = Ticket("C", 1, "c1")
FILE = Receipt(A, (("file_verified", True),))
LIST = Receipt(C, (("list_verified", True),))


def snapshot(*tickets, goal=GOAL, catalog=CATALOG, seq=1):
    return Snapshot(derive_requirements(goal, catalog, frozenset()), seq, tickets)


def assess(state, *receipts):
    return tuple(assess_progress(step, state, receipts) for step in state.plan.steps)


def choose(state, *receipts, limits=None):
    return decide(state, assess_all(state, receipts), limits or Limits())


def test_t06_independent_read_then_wait_then_draft():
    state = snapshot(A, B)
    first = choose(state, FILE)
    assert (first.kind, first.node_ids) == ("DISPATCH", ("C",))
    state = snapshot(A, B, C, seq=2)
    waiting = choose(state, FILE, LIST)
    assert waiting.kind == "IDLE" and waiting.wait_for == (B,)
    assert choose(state, FILE, LIST, LIST) == waiting
    contact = Receipt(B, (("unique_id", True),), values=(("contact_id", "person-2"),))
    state = replace(state, seq=3)
    draft = choose(state, FILE, LIST, contact)
    assert (draft.kind, draft.node_ids) == ("DISPATCH", ("B2",))
    assert draft.inputs == (contact,)
    done = Ticket("B2", 1, "draft1", inputs=(contact.ref,))
    result = Receipt(done, (("draft_verified", True),))
    assert (
        choose(snapshot(A, B, C, done, seq=4), FILE, LIST, contact, result).kind
        == "RETURN"
    )


def test_t07_failed_receipt_does_not_release_draft_or_keep_waiting():
    state = snapshot(A, B, C)
    failed = Receipt(B, (("unique_id", False),))
    receipts = (FILE, LIST, failed)
    _, lookup, draft, _ = assess(state, *receipts)
    assert (lookup.verdict, lookup.state) == ("NOT_MET", "NEEDS_PLAN")
    assert lookup.evidence_refs == (failed.ref,)
    assert draft.state == "NEEDS_PLAN"
    assert choose(state, *receipts).kind == "BLOCK"
    assert choose(state, *receipts, limits=Limits(may_plan=True)).kind == "PLAN"
    assert (
        choose(state, *receipts, limits=Limits(may_plan=True, steps_left=0)).kind
        == "BLOCK"
    )


def test_changed_recipient_stale_ticket_and_conflicting_delivery():
    new = dict(CATALOG, lookup=replace(CATALOG["lookup"], generation=2))
    state = snapshot(A, C, goal=replace(GOAL, revision=2), catalog=new)
    old = Receipt(B, (("unique_id", True),), values=(("contact_id", "old"),))
    assert choose(state, FILE, LIST, old).node_ids == ("B1",)
    new_ticket = Ticket("B1", 2, "b2")
    state = replace(state, tickets=(A, C, new_ticket))
    assert choose(state, FILE, LIST, old).wait_for == (new_ticket,)
    one = replace(old, ticket=new_ticket)
    two = replace(one, values=(("contact_id", "different"),))
    assert choose(state, FILE, LIST, one, two).kind == "BLOCK"
    assert choose(state, FILE, LIST, two, one).kind == "BLOCK"
    issued = Ticket("B2", 1, "draft1", inputs=(old.ref,))
    state = replace(state, tickets=(*state.tickets, issued))
    assert (
        choose(
            state, FILE, LIST, one, Receipt(issued, (("draft_verified", True),))
        ).kind
        == "BLOCK"
    )


def test_t19_no_claim_or_ambiguous_target_can_authorize_or_close_send():
    send = StepSpec(
        "send",
        "send_once",
        ("confirmed_effect",),
        deps=("target",),
        source="tool_contract",
        capability="send",
    )
    catalog = {
        "send": send,
        "target": StepSpec("who", "choose", ("unique_id",), source="unresolved"),
    }
    goal = Goal(1, ("send",))
    target = Ticket("who", 1, "candidate")
    found = Receipt(target, (("unique_id", True),))

    def build(catalog, permissions, *tickets):
        return Snapshot(
            derive_requirements(goal, catalog, permissions), 1, (target, *tickets)
        )

    allowed = frozenset({"send"})
    for source in ("model_claim", "unresolved"):
        ambiguous = dict(catalog, target=replace(catalog["target"], source=source))
        state = build(ambiguous, allowed)
        assert assess(state, found)[0].verdict == "UNKNOWN"
        assert choose(state, found).kind == "BLOCK"
    catalog["target"] = replace(catalog["target"], source="validated_candidate")
    assert choose(build(catalog, frozenset()), found).kind == "BLOCK"
    assert choose(build(catalog, allowed), found).node_ids == ("send",)
    issued = Ticket("send", 1, "sent1", inputs=(found.ref,))
    state = build(catalog, allowed, issued)
    assert choose(state, found).kind == "IDLE"
    assert choose(state, found, Receipt(issued, ())).kind == "RECONCILE"
    assert (
        choose(state, found, Receipt(issued, (("confirmed_effect", True),))).kind
        == "RETURN"
    )


def test_t20_missing_directory_cannot_be_hidden_by_pending_contact():
    catalog = {k: v for k, v in CATALOG.items() if k != "directory"}
    state = snapshot(A, B, catalog=catalog)
    assert state.plan.uncovered == ("directory",)
    assert choose(state, FILE).kind == "BLOCK"
    assert choose(state, FILE, limits=Limits(may_plan=True)).kind == "PLAN"
    current = snapshot(A, B, C)
    assert choose(current, FILE).wait_for == (B, C)
    assert choose(current, FILE, limits=Limits(steps_left=0)).kind == "BLOCK"
    evidence = assess(current, FILE, LIST)
    assert decide(current, evidence[:-1], Limits()).kind == "BLOCK"
    assert decide(replace(current, seq=5), evidence, Limits()).kind == "BLOCK"
    assert (
        choose(current, FILE).evidence_digest
        != choose(current, FILE, LIST).evidence_digest
    )
    assert (
        choose(
            replace(current, tickets=(A, B, replace(C, attempt_id="c2"))), FILE
        ).evidence_digest
        != choose(current, FILE).evidence_digest
    )


def test_t24_empty_unmapped_or_unverifiable_requirement_never_closes():
    for goal in (Goal(1, ()), Goal(1, ("absent",)), Goal(1, ("file", "absent"))):
        assert choose(snapshot(A, goal=goal), FILE).kind == "BLOCK"
    empty = dict(CATALOG, file=replace(CATALOG["file"], required_facts=()))
    assert (
        choose(snapshot(A, catalog=empty, goal=Goal(2, ("file",))), FILE).kind
        == "BLOCK"
    )
    unknown = Receipt(A, ())
    result = assess(snapshot(A), unknown)[0]
    assert result.missing_facts == ("file_verified",) and result.verdict == "UNKNOWN"


def test_receipt_identity_cannot_be_recreated_by_name():
    same_name = replace(B)
    state = snapshot(A, B, C)
    forged = Receipt(same_name, (("unique_id", True),), values=(("contact_id", "x"),))
    assert choose(state, FILE, LIST, forged).wait_for == (B,)
    assert choose(state, FILE, LIST, Receipt(B, (("unique_id", True),))).kind == "BLOCK"


def test_ambiguous_active_attempt_or_receipt_is_never_selected_by_order():
    import pytest

    with pytest.raises(ValueError):
        snapshot(A, B, replace(B, attempt_id="b2"))
    with pytest.raises(ValueError):
        snapshot(A, replace(B, attempt_id="a1"))
    with pytest.raises(ValueError):
        Receipt(B, (("unique_id", 1),))
    with pytest.raises(ValueError):
        Receipt(B, (), values=(("contact_id", "x"), ("contact_id", "y")))


def test_current_authorization_is_required_before_wait_proof():
    catalog = dict(CATALOG, draft=replace(CATALOG["draft"], capability="draft"))
    assert choose(snapshot(A, B, C, catalog=catalog), FILE, LIST).kind == "BLOCK"


def test_t20_r8_pending_booking_requires_complete_independent_coverage():
    """Simulated dependency contract on the sanitized R8 prefix, no future feedback."""
    import json
    from pathlib import Path

    samples = json.loads(
        (
            Path(__file__).resolve().parents[3] / "eval/fixtures/v3-delay1.json"
        ).read_bytes()
    )
    prefix = next(c for c in samples if c["id"] == "SM_4#travel_16")["turns"][:8]
    booking = prefix[-1]["proposal"]
    assert booking["func_name"] == "book_flight" and prefix[-1]["dispatch"] == "submit"
    catalog = {
        "booking": StepSpec(
            "book",
            booking["func_name"],
            ("confirmed_effect",),
            source="tool_contract",
            capability="book",
        ),
        "invoice": StepSpec(
            "invoice", "retrieve_invoice", ("invoice_verified",), deps=("booking",)
        ),
        "text": StepSpec("text", "split_string_by_delimiter", ("text_verified",)),
    }
    goal = Goal(1, ("text", "invoice"))
    pending = Ticket("book", 1, "r8")
    text = Ticket("text", 1, "r3")
    state = Snapshot(derive_requirements(goal, catalog, {"book"}), 8, (pending, text))
    # A sanitized success response alone is not a trusted completion proof.
    assert choose(state, Receipt(text, ())).kind == "BLOCK"
    verified = Receipt(text, (("text_verified", True),))
    assert choose(state, verified).wait_for == (pending,)
    confirmation = Receipt(pending, (("confirmed_effect", True),))
    assert choose(replace(state, seq=9), verified, confirmation).node_ids == (
        "invoice",
    )


def test_unconfirmed_primary_effect_has_priority_over_auxiliary_failure():
    catalog = {
        "send": StepSpec(
            "send",
            "send",
            ("confirmed_effect", "notified"),
            source="tool_contract",
            capability="send",
        )
    }
    ticket = Ticket("send", 1, "first")
    state = Snapshot(
        derive_requirements(Goal(1, ("send",)), catalog, {"send"}), 1, (ticket,)
    )
    failed_notification = Receipt(ticket, (("notified", False),))
    assert (
        choose(state, failed_notification, limits=Limits(may_plan=True)).kind
        == "RECONCILE"
    )
    confirmed = Receipt(ticket, (("confirmed_effect", True), ("notified", False)))
    assert choose(state, confirmed).kind == "BLOCK"


def test_progress_01_offline_trace(monkeypatch):
    from pathlib import Path

    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[3] / "eval"))
    from progress_01 import replay

    trace = replay()
    assert [step["decision"] for step in trace["common"]] == [
        "DISPATCH",
        "IDLE",
        "IDLE",
    ]
    assert trace["common"][0]["nodes"] == ("C",)
    assert (
        trace["common"][1]["evidence_digest"] == trace["common"][2]["evidence_digest"]
    )
    assert trace["success"][0]["nodes"] == ("B2",)
    assert trace["success"][1]["decision"] == "RETURN"
    assert trace["local_draft"]["recipient_id"] == "demo-contact"
    assert trace["failure"]["decision"] == "BLOCK"
    assert trace["revised"]["nodes"] == ("B1",)
