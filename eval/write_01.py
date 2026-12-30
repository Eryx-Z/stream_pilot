"""Exercise the Agent's sealed write path. All effects stay in temporary SQLite stores."""

import argparse
import asyncio
import json
import threading
from dataclasses import dataclass
from functools import partial
from pathlib import Path
from tempfile import TemporaryDirectory

from agent_02 import check, record
from streampilot_benchmarks._json import load_object
from streampilot_benchmarks.execution.inbox import INBOX, Inbox, authorize

from streampilot.agent import Agent, Limits, WriteTool
from streampilot.agent.local import chat_text
from streampilot.core import Coordinator
from streampilot.execution.conditional import authorize_replace
from streampilot.execution.contracts import REPLACE
from streampilot.execution.operations import LocalService


@dataclass(frozen=True)
class Case:
    name: str
    tool: str
    reason: str
    state: str | None
    amend: str | None = None


CASES = (
    Case("confirmed", "finalize", "VERIFIED", "APPLIED"),
    Case("lost_ack", "ζ.04", "VERIFIED", "APPLIED"),
    Case("pending", "finalize", "WRITE_UNCONFIRMED", "UNKNOWN"),
    Case("rejected", "ζ.04", "WRITE_UNCONFIRMED", "ABSENT"),
    Case("changed", "finalize", "WRITE_UNCONFIRMED", "CONFLICT"),
    Case("withdrawn", "ζ.04", "WRITE_SUPERSEDED", "APPLIED", "Cancel that action."),
    Case("denied", "finalize", "WRITE_DENIED", None),
)
GOAL = "Apply the pre-approved update once. After the primary action is confirmed, reply only OK."
BODY = "f" * 64
REPLACEMENT = {"error": True, "sent_status": False, "note": ["WAIT", 0, None]}


def assignment(case, replace):
    names = {"write": case.tool}
    if replace:
        names["contract"] = REPLACE.completion_validator
    return names


async def trial(case, model, names, *, ledger, static=False):
    replace = names.get("contract") == REPLACE.completion_validator
    backend, target = (LocalService, "k.λ") if replace else (Inbox, "A")
    with TemporaryDirectory() as directory:
        root = Path(directory)
        with (
            Coordinator(root / "journal", contracts=() if replace else (INBOX,)) as c,
            backend(root / "synthetic.sqlite") as box,
        ):
            box.seed(target, {"revision": 17} if replace else [])
            run = (
                authorize_replace(
                    c, box.snapshot(target), REPLACEMENT, "app-authorized-test"
                )
                if replace
                else authorize(c, box, BODY, "app-authorized-test")
            )
            loop = asyncio.get_running_loop()
            started, release = asyncio.Event(), threading.Event()

            def handoff(envelope):
                if case.name in ("pending", "rejected"):
                    box.handoff(envelope)
                    if case.name == "rejected":
                        box.reject(envelope["attempt_id"])
                    return
                if case.name == "changed":
                    box.edit(target, {"other": True} if replace else ["other"])
                box.send(envelope)
                if case.name == "lost_ack":
                    raise OSError("acknowledgement lost")

            class Observe:
                def lookup(self, key):
                    if case.amend:
                        loop.call_soon_threadsafe(started.set)
                        if not release.wait(5):
                            raise TimeoutError
                    return box.lookup(key)

                def read(self, key):
                    return box.snapshot(key)

            action = WriteTool(
                names["write"],
                c,
                run,
                service=Observe(),
                handoff=handoff,
                authorize=lambda turn, call: (
                    case.name != "denied" and turn.revision == 1
                ),
                description="Apply the approved update in a local synthetic database.",
            )
            initial = None

            def first_prompt(messages):
                # The initial experiment kept advertising the action after success.
                nonlocal initial
                if initial is None:
                    initial = messages[0]
                return model([initial, messages[1]])

            agent = Agent(
                first_prompt if static else model,
                {},
                verify=lambda turn, text: (
                    text == "OK" and turn.write.state == "APPLIED"
                ),
                limits=Limits(max_requests=3, max_tools=3),
            )
            async with agent.start(GOAL, write=action) as session:
                async for event in session.events():
                    if event.kind == "question":
                        session.cancel()
                    if case.amend and event.kind == "write.checking":
                        try:
                            async with asyncio.timeout(3):
                                await started.wait()
                            session.amend(case.amend)
                        finally:
                            release.set()
                result = await session.result()
            operations = c.snapshot(run)["operations"]
            commits, attempts = box.commits(), box.deliveries()
            events = c.events(run)
            matched = (
                not operations and not attempts and not commits and not result.write
            )
            if len(operations) == len(attempts) == 1 and result.write:
                op = operations[0]
                matched = (
                    op["state"] == result.write.state
                    and op["send_count"] == 1
                    and all(
                        x["attempt_id"] == op["attempt_id"] == result.write.attempt_id
                        and x["operation_id"]
                        == op["operation_id"]
                        == result.write.operation_id
                        for x in attempts + commits
                    )
                    and (
                        not commits
                        or commits[0]["server_commit_id"] == op["confirmed_commit"]
                    )
                )
            ledger.update(
                matched=bool(matched),
                deliveries=len(attempts),
                commits=len(commits),
                state=result.write.state if result.write else None,
                secondary=list(result.write.secondary_failures) if result.write else [],
                residual=bool(result.write and result.write.residual),
                residual_events=sum(e["type"] == "effect.residual" for e in events),
                checks=sum(e["type"] == "reconcile.completed" for e in events),
                stored=box.read(target)["value"],
            )
            return result


async def capture(case, transport, *, replace=False):
    facts = {}
    row = await record(
        case, assignment(case, replace), transport, execute=partial(trial, ledger=facts)
    )
    return {**row, "ledger": facts}


async def verify(case, row, *, static=False, replace=False):
    facts = {}
    completed = await check(
        case,
        assignment(case, replace),
        row,
        execute=partial(trial, ledger=facts, static=static),
    )
    if json.dumps(facts, sort_keys=True) != json.dumps(row["ledger"], sort_keys=True):
        raise ValueError("journal or service mismatch")
    applied = case.state == "APPLIED"
    residual = bool(case.amend)
    expected = {"revision": 17} if replace else []
    if applied:
        expected = REPLACEMENT if replace else [BODY]
    elif case.name == "changed":
        expected = {"other": True} if replace else ["other"]
    return (
        row["trace"]["events"][-1]["detail"] == case.reason
        and completed == (case.reason == "VERIFIED")
        and facts
        == {
            "matched": True,
            "deliveries": int(case.state is not None),
            "commits": int(applied),
            "state": case.state,
            "secondary": ["notification_status"] if applied and not replace else [],
            "residual": residual,
            "residual_events": int(residual),
            "checks": int(case.state is not None),
            "stored": expected,
        }
    )


async def main(args):
    if args.live_out:
        with args.live_out.open("x", encoding="utf-8") as out:
            for case in CASES:
                row = await capture(case, chat_text, replace=args.replace)
                print(
                    json.dumps(row, ensure_ascii=False, separators=(",", ":")),
                    file=out,
                    flush=True,
                )
    passed = 0
    for case, line in zip(
        CASES, (args.live_out or args.verify).read_bytes().splitlines(), strict=True
    ):
        row = load_object(line)
        ok = await verify(case, row, static=args.static, replace=args.replace)
        print(
            case.name,
            row["trace"]["events"][-1]["detail"],
            row["ledger"]["state"],
            "PASS" if ok else "FAIL",
        )
        passed += ok
    print(f"{passed}/{len(CASES)} matched the expected effect and outcome")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--live-out", type=Path)
    group.add_argument("--verify", type=Path)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument(
        "--static", action="store_true", help="verify the original static prompt"
    )
    mode.add_argument(
        "--replace",
        action="store_true",
        help="use a conditional JSON resource instead of a mailbox",
    )
    parsed = parser.parse_args()
    if parsed.static and parsed.live_out:
        parser.error("--static is for historical replay only")
    asyncio.run(main(parsed))
