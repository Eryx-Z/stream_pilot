"""P0.3 offline control experiment. The optional R8 probe uses a real delay-1 clock."""

import argparse
import asyncio
import json
from pathlib import Path

from streampilot.asynctool.agent import Calls
from streampilot.asynctool.extended import ExtendedRun
from streampilot.asynctool.wait import WAIT
from streampilot.execution.progress_session import ProgressSession
from streampilot.planning.progress import Receipt
from streampilot.planning.requirements import Goal, StepSpec, derive_requirements


def compile_plan(revision, recipient):
    catalog = {
        "file": StepSpec("A", "read_file", ("file_verified",)),
        "lookup": StepSpec(
            "B1",
            "lookup_contact",
            ("unique_id",),
            required_values=("contact_id",),
            params=(("recipient", recipient),),
            selectors=("/recipient",),
        ),
        "draft": StepSpec("B2", "draft_local", ("draft_verified",), deps=("lookup",)),
        "directory": StepSpec("C", "list_directory", ("list_verified",)),
    }
    return derive_requirements(
        Goal(revision, ("file", "draft", "directory")), catalog, set()
    )


async def scenario(branch):
    session = ProgressSession(compile_plan(1, "first"), slots=2)
    mailbox = asyncio.Queue()
    sent = []
    drafts = []

    def handoff(job):
        sent.append([job.spec.node_id, job.ticket.generation])
        mailbox.put_nowait(job)

    async def expect(node):
        job = await mailbox.get()
        if job.spec.node_id != node:
            raise ValueError("unexpected dispatch")
        return job

    async with asyncio.timeout(3):
        runner = asyncio.create_task(session.run(handoff, timeout=2))
        file, lookup = await expect("A"), await expect("B1")
        session.accept(Receipt(file.ticket, (("file_verified", True),)))
        directory = await expect("C")
        listing = Receipt(directory.ticket, (("list_verified", True),))
        session.accept(listing)
        await asyncio.sleep(0)
        if session.choice().wait_for != (lookup.ticket,):
            raise ValueError("missing wait proof")
        duplicate = session.accept(listing)
        old = None
        if branch == "revised":
            session.revise(2, ("/recipient",))
            if not session.install(compile_plan(2, "second")):
                raise ValueError("revision rejected")
            old = session.accept(
                Receipt(
                    lookup.ticket, (("unique_id", True),), (("contact_id", "obsolete"),)
                )
            )
            lookup = await expect("B1")
        ok = branch != "failure"
        values = (
            (("contact_id", "contact-" + dict(lookup.spec.params)["recipient"]),)
            if ok
            else ()
        )
        session.accept(Receipt(lookup.ticket, (("unique_id", ok),), values))
        if ok:
            draft = await expect("B2")
            (source,) = draft.inputs
            drafts.append(
                {"recipient": dict(source.values)["contact_id"], "text": "模拟消息"}
            )
            session.accept(
                Receipt(
                    draft.ticket, (("draft_verified", source.ticket is lookup.ticket),)
                )
            )
        result = await runner
        return {
            "sent": sent,
            "duplicate_C": duplicate,
            "old_B1": old,
            "drafts": drafts,
            "outcome": result.kind,
            "reason": result.reason,
        }


def r8_probe(arm, fixture, clock_factory, manager, *, verified):
    """Replay only the eight visible proposals. The ninth decision is a controlled probe."""
    prefix = fixture["turns"][:8]
    actions = [turn["proposal"] for turn in prefix]
    text, booking = actions[2], actions[-1]
    # Synthetic rules scoped to the redacted input. A separate text verifier
    # is enabled only in the positive control. '{}' alone supplies no proof.
    catalog = {
        text["id"]: StepSpec("text", text["func_name"], ("text_verified",)),
        "booking": StepSpec(
            "book",
            booking["func_name"],
            ("confirmed_effect",),
            source="tool_contract",
            capability="book",
        ),
        booking["id"]: StepSpec(
            "invoice", "retrieve_invoice", ("valid",), deps=("booking",)
        ),
    }
    plan = derive_requirements(Goal(1, (text["id"], booking["id"])), catalog, {"book"})
    executed = []
    requests = []

    class SimulatedPool:
        def execute_func(self, task, functions):
            executed.append((task, functions))
            index = len(executed)
            if index < len(prefix):
                return [prefix[index]["feedback"]["response"]]
            return ['{"simulated_booking":"confirmed"}']

    def verify(ticket, response):
        if ticket.node_id == "text":
            return Receipt(ticket, (("text_verified", True),) if verified else ())
        return Receipt(
            ticket,
            (
                (
                    "confirmed_effect",
                    json.loads(response).get("simulated_booking") == "confirmed",
                ),
            ),
        )

    def infer(index, messages):
        requests.append(index)
        return {
            "response": WAIT,
            "input_tokens": 1,
            "output_tokens": 1,
        }

    clock = clock_factory(SimulatedPool(), tagged=True)
    run = ExtendedRun(
        arm,
        fixture["prompt"],
        Calls(manager, [actions]),
        clock,
        plan,
        {"text": text, "book": booking},
        verify,
        read_only=("split_string_by_delimiter", "retrieve_invoice"),
    )
    # The first eight proposals are historical facts, including an unverified
    # booking. Feed only the recorded clock; never submit them as new decisions.
    for number, action in enumerate(actions, 1):
        run.observe_once()
        proposal = json.dumps(action)
        (sent,) = run.calls.input_extract(proposal).functions
        run._policy.turns.append({})
        progress, _ = run._assessment()
        run._bind(action, progress, number)
        event = {"kind": "historical"}
        run.trace.append(event)
        run._tick(sent, proposal, event)
    before = len(requests), len(executed), len(clock.sent)
    event = run.step(infer)
    if not run.observe_once() or run.observe_once():
        raise ValueError("unexpected observation count")
    return {
        "arm": arm,
        "text_verified": verified,
        "decision": event["decision"],
        "kind": event["kind"],
        "model_requests": len(requests) - before[0],
        "stub_tokens": event["input_tokens"] + event["output_tokens"],
        "releases": len(executed) - before[1],
        "new_submissions": len(clock.sent) - before[2],
        "observed": run.archive()["observed"][-1],
    }


def compare():
    from asynctool_wait import Clock, upstream

    upstream()
    from extractManager import ExtractManager

    fixtures = json.loads(
        Path(__file__).with_name("fixtures").joinpath("v3-delay1.json").read_bytes()
    )
    fixture = next(item for item in fixtures if item["id"] == "SM_4#travel_16")
    rows = [
        r8_probe(arm, fixture, Clock, ExtractManager(), verified=verified)
        for arm, verified in (
            ("E2-A", True),
            ("E2-B", True),
            ("E2-C", True),
            ("E2-C", False),
        )
    ]
    for row in rows:
        auto = row["arm"] == "E2-C" and row["text_verified"]
        expected = {
            "kind": "auto_wait" if auto else "model_wait",
            "model_requests": 0 if auto else 1,
            "stub_tokens": 0 if auto else 2,
            "releases": 1,
            "new_submissions": 0,
            "observed": 8,
        }
        if any(row[key] != value for key, value in expected.items()):
            raise ValueError(f"R8 control diverged: {row}")
    return rows


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--asynctool",
        action="store_true",
        help="Run the R8 probe in the pinned upstream environment",
    )
    args = parser.parse_args()
    report = {
        branch: asyncio.run(scenario(branch))
        for branch in ("success", "failure", "revised")
    }
    if args.asynctool:
        report["R8"] = compare()
    print(json.dumps(report, ensure_ascii=False, indent=2))
