"""Isolated, fixed-plan E2 experiment with one tagged, delay-one receipt clock.

The adapter supplies exact public action templates and verifies visible responses.
No scorer, reference trajectory or future responses enter the decision.
"""

import json
import re
from copy import deepcopy

from streampilot_benchmarks._json import digest
from streampilot_benchmarks.execution.decisions import Limits, decide
from streampilot_benchmarks.planning.progress import Snapshot, Ticket, assess_all
from streampilot_benchmarks.planning.requirements import Plan

from .agent import _unique
from .guard import _EVENTS, _SETTING
from .policy import StreamPilot, _invocation
from .wait import WaitPolicy


def _matches(rows, call, number, task_key):
    if call is None:
        return not rows
    if len(rows) != 1:
        return False
    row = rows[0]
    return (
        type(row.get("call_id")) is int
        and row["call_id"] == number
        and row.get(task_key) == call.id
        and row.get("function name") == call.func
    )


class _RuntimeOnly(StreamPilot):
    """Use the regular action parser. No model reply advances time on its own."""

    def _instructions(self, ready, pending):
        lines = ["Use each task's own results. Work on independent steps first."]
        if pending:
            lines.append("Never repeat a write to poll.")
        return lines


class ExtendedRun:
    arms = ("E2-A", "E2-B", "E2-C", "E2-D")
    progress_arms = frozenset(("E2-B", "E2-C", "E2-D"))
    auto_wait_arms = frozenset(("E2-C", "E2-D"))

    def _make_policy(self):
        if self.arm == "E2-D":
            return _RuntimeOnly(None, max_turns=self.max_steps)
        return WaitPolicy(max_turns=self.max_steps)

    def __init__(
        self,
        arm,
        messages,
        calls,
        clock,
        plan: Plan,
        templates,
        verify,
        *,
        read_only=(),
        max_steps=26,
    ):
        if arm not in self.arms or not 1 <= max_steps <= 26:
            raise ValueError("invalid arm or step budget")
        if clock.pending is not None or clock.sent:
            raise ValueError("expected a fresh clock")
        if arm == "E2-D" and (
            any(tool.casefold() == "wait" for tool in calls.tools)
            or any(
                m["role"] == "system" and re.search(r"\bWAIT\b", m["content"])
                for m in messages
            )
        ):
            raise ValueError("remove the model WAIT action from the D contract")
        self.arm, self.max_steps = arm, max_steps
        self.messages = deepcopy(messages)
        self.calls, self.clock = calls, clock
        self._plan, self._verify = plan, verify
        self._templates = deepcopy(templates)
        # The adapter must explicitly declare reads. A model-visible catalog alone
        # never grants permission to dispatch an unfamiliar operation.
        self._read_only = frozenset(read_only).difference(_EVENTS, _SETTING)
        self._policy = self._make_policy()
        ids = re.findall(r"\{id:'(\w+)',question:'", messages[-1]["content"])
        if (
            not ids
            or len(set(ids)) != len(ids)
            or not set(ids) <= set(plan.goal.constraints)
        ):
            raise ValueError("missing or ambiguous public task mapping")
        self._policy.tasks = {key: [] for key in ids}
        self._policy.tools = set(calls.tools)
        self._policy._install()
        self._tickets = {}
        self._receipts = []
        self._feedback = None
        self._observed = []
        self._returned = []
        self.trace = []
        self.stop = None

    def _assessment(self):
        state = Snapshot(self._plan, len(self.trace), tuple(self._tickets.values()))
        progress = assess_all(state, tuple(self._receipts))
        return progress, decide(
            state, progress, Limits(steps_left=self.max_steps - len(self.trace))
        )

    def observe_once(self):
        """Consume the last public batch before choosing, including receipt-only ticks."""
        if self._feedback is None or self.stop:
            return False
        # A rejected batch must not be replayed against a partially updated policy.
        self.stop = "invalid_receipt"
        proposal, feedback, returned = self._feedback
        if proposal is None:
            self._policy._receive(feedback)
        else:
            self._policy._observe(proposal, feedback)
        if returned:
            number = returned["call_id"]
            ticket = self._tickets.get(number)
            if ticket:
                receipt = self._verify(ticket, returned["response"])
                if receipt.ticket is not ticket:
                    raise ValueError("wrong receipt identity")
                self._receipts.append(receipt)
            self._observed.append(number)
        self._feedback = None
        self.stop = None
        return True

    def render_request(self):
        """Render only. A model turn is registered by step(), never by a preview."""
        if self._feedback is not None:
            raise ValueError("observe public feedback before rendering")
        turns = self._policy.turns
        guard = turns[-1].get("guard") if turns else None
        blocked = json.loads(guard["proposal"]) if guard else None
        guidance = self._policy._schedule(blocked)["guidance"]
        if blocked:
            guidance += (
                f"\nBlocked: {blocked['id']} {blocked['func_name']} was not sent."
            )
            if self.arm != "E2-D":
                guidance += " No time advanced."
        if self.arm in self.progress_arms:
            progress, _ = self._assessment()
            states = {p.step.requirement_id: p.state for p in progress}
            states.update(dict.fromkeys(self._plan.uncovered, "UNKNOWN"))
            guidance += "\n[Progress] " + json.dumps(states, ensure_ascii=False)
        request = deepcopy(self.messages)
        request[-1]["content"] += "\n\n" + guidance
        return request

    def _bind(self, action, progress, number):
        write = action["func_name"] not in self._read_only or any(
            p.step.spec.source == "tool_contract"
            and p.step.spec.action == action["func_name"]
            for p in progress
        )
        candidates = [
            p
            for p in progress
            if p.state == "READY"
            and p.step.spec.action == action["func_name"]
            and digest(self._templates.get(p.step.spec.node_id)) == digest(action)
            and (not write or p.step.spec.source == "tool_contract")
        ]
        if write and (
            self._plan.uncovered or any(p.state == "NEEDS_PLAN" for p in progress)
        ):
            return False
        if len(candidates) == 1:
            (p,) = candidates
            spec = p.step.spec
            self._tickets[number] = Ticket(
                spec.node_id,
                spec.generation,
                f"call:{number}",
                tuple(r.ref for r in p.inputs),
            )
            return True
        return not write

    def _tick(self, sent, proposal, event):
        old = self.clock.pending
        number = len(self.clock.sent)
        self.stop = "invalid_receipt"
        feedback = self.clock.tick(sent)
        rows = json.loads("[" + feedback + "]", object_pairs_hook=_unique)
        pending = [row for row in rows if row.get("status") == "pending"]
        replies = [row for row in rows if "id" in row]
        if (
            len(rows) != len(pending) + len(replies)
            or self.clock.pending is not sent
            or len(self.clock.sent) != number + int(sent is not None)
            or not _matches(pending, sent, number + 1, "task")
            or not _matches(replies, old, number, "id")
            or (replies and not isinstance(replies[0].get("response"), str))
        ):
            raise ValueError("unexpected tagged receipt")
        self.stop = None
        if replies:
            self._returned.append(number)
        if proposal is not None:
            self.messages.append({"role": "assistant", "content": proposal})
        self.messages.append({"role": "user", "content": feedback})
        self._feedback = (proposal, feedback, replies[0] if replies else None)
        event["feedback"] = feedback

    def step(self, infer):
        if self.stop or len(self.trace) >= self.max_steps:
            return None
        self.observe_once()
        progress, choice = self._assessment()
        if choice.kind == "RECONCILE":
            self.stop = "unconfirmed_effect"
            return None
        number = len(self.clock.sent)
        pending = self.clock.pending
        auto = (
            self.arm in self.auto_wait_arms
            and choice.kind == "IDLE"
            and pending is not None
            and pending is self.clock.sent[-1]
            and choice.wait_for == (self._tickets.get(number),)
            and self._policy.plan.pending == {f"call:{number}"}
        )
        if self.arm == "E2-D" and (
            choice.kind == "BLOCK" or (choice.kind == "IDLE" and not auto)
        ):
            # Fixed plans have no replanner. Never ask the model to poll.
            self.stop = "no_progress"
            return None
        event = {
            "kind": "auto_wait" if auto else "model_decision",
            "input_tokens": 0,
            "output_tokens": 0,
            "decision": choice.kind,
            "evidence": choice.evidence_digest,
        }
        index = len(self.trace)
        request = None if auto else self.render_request()
        self.trace.append(event)
        if auto:
            self._tick(None, None, event)
        else:
            event["request"] = digest(request)
            self._policy.turns.append({"messages_sha256": event["request"]})
            result = infer(index, request)
            event.update(
                {
                    key: result[key]
                    for key in ("response", "input_tokens", "output_tokens")
                }
            )
            proposal = self._policy.submit(result["response"])
            turn = self._policy.turns[-1]
            if "guard" in turn:
                event["guard"] = turn["guard"]
            if "wait" in turn:
                event["kind"] = "model_wait"
                self._tick(None, proposal, event)
            elif proposal is not None:
                parsed = self.calls.input_extract(proposal)
                if not parsed:
                    self.stop = self.calls.stop
                else:
                    (sent,) = parsed.functions
                    action = json.loads(proposal, object_pairs_hook=_unique)
                    if (sent.id, sent.func) != (action["id"], _invocation(action)):
                        raise ValueError("unexpected submitted action")
                    if self._bind(action, progress, number + 1):
                        event["kind"] = "submit"
                        self._tick(sent, proposal, event)
                    else:
                        event["kind"] = "denied"
                        self.stop = "unapproved_write"
        if len(self.trace) >= self.max_steps and not self.stop:
            self.stop = "turn_limit"
        return event

    def archive(self):
        # In this clock the executor runs synchronously on releasing the old call.
        return {
            "arm": self.arm,
            "stop": self.stop,
            "steps": len(self.trace),
            "model_requests": len(self._policy.turns),
            "auto_waits": sum(row["kind"] == "auto_wait" for row in self.trace),
            "submitted": list(range(1, len(self.clock.sent) + 1)),
            "executed": self._returned.copy(),
            "returned": self._returned.copy(),
            "observed": self._observed.copy(),
            "scored": None,
        }
