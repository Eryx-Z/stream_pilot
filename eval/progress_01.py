"""Run the P0.2 example on synthetic, visible evidence. No dispatch or model."""

import json
from dataclasses import replace

from streampilot_benchmarks.execution.decisions import Limits, decide
from streampilot_benchmarks.planning.progress import (
    Receipt,
    Snapshot,
    Ticket,
    assess_all,
)
from streampilot_benchmarks.planning.requirements import (
    Goal,
    StepSpec,
    derive_requirements,
)


def replay():
    catalog = {
        "file": StepSpec("A", "read_file", ("file_verified",)),
        "lookup": StepSpec(
            "B1", "lookup_contact", ("unique_id",), required_values=("contact_id",)
        ),
        "draft": StepSpec("B2", "draft_local", ("draft_verified",), deps=("lookup",)),
        "directory": StepSpec("C", "list_directory", ("list_verified",)),
    }
    goal = Goal(1, ("file", "draft", "directory"))
    plan = derive_requirements(goal, catalog, set())
    file = Ticket("A", 1, "read")
    lookup = Ticket("B1", 1, "query")
    directory = Ticket("C", 1, "list")
    tickets = (file, lookup)
    receipts = (Receipt(file, (("file_verified", True),)),)

    def observe(event, seq, active, visible, requirements=plan):
        state = Snapshot(requirements, seq, active)
        evidence = assess_all(state, visible)
        choice = decide(state, evidence, Limits())
        return choice, {
            "event": event,
            "states": {p.step.spec.node_id: p.state for p in evidence},
            "decision": choice.kind,
            "nodes": choice.node_ids,
            "wait_for": [t.node_id for t in choice.wait_for],
            "reason": choice.reason,
            "evidence_digest": choice.evidence_digest,
        }

    first, initial = observe("A verified, B1 pending", 1, tickets, receipts)
    if first.node_ids != ("C",):
        raise ValueError("expected an independent directory read")
    tickets += (directory,)
    listing = Receipt(directory, (("list_verified", True),))
    receipts += (listing,)
    _, listed = observe("C returned", 2, tickets, receipts)
    _, duplicate = observe("C returned again", 3, tickets, receipts + (listing,))

    contact = Receipt(
        lookup, (("unique_id", True),), values=(("contact_id", "demo-contact"),)
    )
    choice, ready = observe(
        "B1 returned a unique ID", 4, tickets, receipts + (contact,)
    )
    if choice.node_ids != ("B2",):
        raise ValueError("expected a local draft")
    (source,) = choice.inputs
    draft = {"recipient_id": dict(source.values)["contact_id"], "text": "模拟消息"}
    local = Ticket("B2", 1, "draft", inputs=(source.ref,))
    saved = Receipt(
        local, (("draft_verified", draft["recipient_id"] == "demo-contact"),)
    )
    _, done = observe(
        "local draft verified", 5, tickets + (local,), receipts + (contact, saved)
    )

    failure = Receipt(lookup, (("unique_id", False),))
    _, blocked = observe("B1 failed", 4, tickets, receipts + (failure,))
    revised = derive_requirements(
        replace(goal, revision=2),
        {
            **catalog,
            "lookup": replace(catalog["lookup"], generation=2),
            "draft": replace(catalog["draft"], generation=2),
        },
        set(),
    )
    _, changed = observe(
        "recipient changed before old B1 returned",
        4,
        (file, directory),
        receipts + (contact,),
        revised,
    )
    return {
        "case": "progress-01",
        "common": [initial, listed, duplicate],
        "success": [ready, done],
        "local_draft": draft,
        "failure": blocked,
        "revised": changed,
    }


if __name__ == "__main__":
    print(json.dumps(replay(), ensure_ascii=False, indent=2))
