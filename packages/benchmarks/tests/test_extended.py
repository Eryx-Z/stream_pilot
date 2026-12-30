"""T16 and T20 use the same public prompt, explicit rules and tagged delay-1 clock."""

import json
from types import SimpleNamespace

import pytest

from streampilot_benchmarks.asynctool.agent import DONE, Calls
from streampilot_benchmarks.asynctool.extended import ExtendedRun
from streampilot_benchmarks.asynctool.policy import StreamPilot, _invocation
from streampilot_benchmarks.asynctool.wait import WAIT
from streampilot_benchmarks.planning.progress import Receipt
from streampilot_benchmarks.planning.requirements import (
    Goal,
    StepSpec,
    derive_requirements,
)

LOOKUP = {"id": "a", "func_name": "lookup", "params": {}}
READ = {"id": "b", "func_name": "read", "params": {}}


class Adapter:
    def __init__(self):
        self.mark2id = {}
        self.mark2func = {}
        self.pending = None
        self.sent = []
        self.ticks = []
        self.requests = []
        self.observed = []
        self.bad_id = False

    def input_extract(self, action):
        sent = SimpleNamespace(id=action["id"], func=_invocation(action))
        return SimpleNamespace(functions=[sent])

    def infer(self, reply):
        def call(n, request):
            self.requests.append(request)
            return {"response": reply, "input_tokens": 2, "output_tokens": 1}

        return call

    def tick(self, sent=None):
        self.ticks.append(sent)
        old, self.pending = self.pending, sent
        rows = []
        if sent:
            self.sent.append(sent)
            rows.append(
                {
                    "call_id": len(self.sent),
                    "task": sent.id,
                    "function name": sent.func,
                    "status": "pending",
                }
            )
        if old:
            rows.append(
                {
                    "call_id": len(self.sent)
                    - int(sent is not None)
                    + int(self.bad_id),
                    "id": old.id,
                    "function name": old.func,
                    "response": getattr(self, "response", "ok"),
                }
            )
        return ",".join(map(json.dumps, rows))

    def verify(self, ticket, response):
        self.observed.append(ticket.attempt_id)
        return Receipt(ticket, (("valid", response == "ok"),))


def start(arm="E2-C", extra=None, action=LOOKUP, **kwargs):
    adapter = Adapter()
    catalog = {"a": StepSpec("lookup", "lookup", ("valid",))}
    if extra == "ready":
        catalog["b"] = StepSpec("independent", "read", ("valid",))
    ids = ("a", "b") if extra else ("a",)
    chat = [
        {"role": "system", "content": "Tools"},
        {
            "role": "user",
            "content": "".join(f"{{id:'{i}',question:'test'}}" for i in ids),
        },
    ]
    calls = Calls(adapter, [[LOOKUP, READ]])
    plan = derive_requirements(Goal(1, ids), catalog, set())
    run = ExtendedRun(
        arm,
        chat,
        calls,
        adapter,
        plan,
        {"lookup": LOOKUP, "independent": READ},
        adapter.verify,
        read_only=("lookup", "read"),
        **kwargs,
    )
    run.step(adapter.infer(json.dumps(action)))
    return run, adapter


@pytest.mark.parametrize("arm", ["E2-A", "E2-B", "E2-C", "E2-D"])
def test_t20_inference_is_counted_before_wait_and_feedback_observed_once(arm):
    run, a = start(arm)
    event = run.step(a.infer(WAIT))
    auto = arm in ("E2-C", "E2-D")
    assert event["kind"] == ("auto_wait" if auto else "model_wait")
    assert len(a.requests) == 2 - int(auto)
    assert (event["input_tokens"], event["output_tokens"]) == (
        (0, 0) if auto else (2, 1)
    )
    assert len(a.sent) == 1 and len(a.ticks) == 2 and a.ticks[-1] is None
    assert a.observed == []
    assert run.observe_once() and not run.observe_once()
    assert a.observed == ["call:1"]
    assert run.render_request() == run.render_request()
    run.step(a.infer(json.dumps(DONE)))
    chat = a.requests[-1]
    assert sum(m["role"] == "assistant" for m in chat) == 2 - int(auto)
    assert sum(m["content"].count('"response": "ok"') for m in chat) == 1
    assert ("[Progress]" in chat[-1]["content"]) == (arm != "E2-A")
    assert run.stop == "all_completed" and a.observed == ["call:1"]


def test_runtime_only_extension_can_run_independent_tools_and_rejects_a_wait():
    run, a = start("E2-D", extra="ready")
    assert run.step(a.infer(json.dumps(READ)))["kind"] == "submit"
    assert [sent.id for sent in a.sent] == ["a", "b"]
    assert all("WAIT" not in str(messages) for messages in a.requests)
    assert run.step(pytest.fail)["kind"] == "auto_wait"
    assert len(a.requests) == 2
    run, a = start("E2-D", extra="ready")
    run.step(a.infer(WAIT))
    assert run.stop == "invalid_action" and a.ticks == a.sent
    assert run.archive()["auto_waits"] == 0


def test_runtime_only_extension_stops_if_progress_cannot_be_proven():
    run, a = start("E2-D", extra="missing")
    assert run.step(pytest.fail) is None and run.stop == "no_progress"
    assert len(a.requests) == len(a.ticks) == 1 and a.pending
    run, a = start("E2-D", action={**LOOKUP, "params": {"unexpected": 2}})
    assert run.step(a.infer(WAIT))["kind"] == "model_decision"
    assert run.stop == "invalid_action" and a.ticks == a.sent


@pytest.mark.parametrize("extra", ["ready", "missing"])
def test_t20_independent_and_unmapped_requirements_prevent_auto_wait(extra):
    run, a = start(extra=extra)
    assert run.step(a.infer(json.dumps(READ)))["kind"] == "submit"
    assert len(a.requests) == len(a.sent) == 2
    run.observe_once()
    assert a.observed == ["call:1"] and a.pending is a.sent[-1]


def test_t16_same_task_original_never_ticks_for_a_wait():
    run, a = start()
    original = StreamPilot(None)
    chat = run.messages[:2]
    original.request(chat)
    assert original.submit(json.dumps(LOOKUP))
    req = original.request([*chat, *run.messages[2:]])
    assert "Only the next valid call" in req[-1]["content"]
    assert not run.calls.input_extract(original.submit(WAIT))
    assert run.calls.stop == "invalid_action" and len(a.ticks) == 1
    run.step(pytest.fail)
    assert len(a.ticks) == 2 and len(a.sent) == 1


def test_clock_identity_checked_and_no_extra_tick_at_limit():
    run, a = start()
    a.bad_id = True
    with pytest.raises(ValueError, match="receipt"):
        run.step(pytest.fail)
    assert not a.observed
    run, a = start(max_steps=2)
    run.step(pytest.fail)
    assert run.stop == "turn_limit" and not a.observed
    assert run.archive()["returned"] == [1] and run.archive()["observed"] == []
    assert run.step(pytest.fail) is None and len(a.ticks) == 2

    run, a = start("E2-B")
    for i in range(25):
        run.step(a.infer(json.dumps(LOOKUP)))
    assert len(a.ticks) == len(a.requests) == 26
    assert run.archive()["returned"] == list(range(1, 26))
    assert run.archive()["observed"] == list(range(1, 25))
    assert run.step(pytest.fail) is None and len(a.ticks) == 26 and a.pending
    with pytest.raises(ValueError):
        start(max_steps=27)


def test_failed_submission_guard_does_not_tick_or_fake_an_assistant():
    a = Adapter()
    action = {"id": "a", "func_name": "comment", "params": {}}
    step = StepSpec(
        "post",
        "comment",
        ("confirmed_effect",),
        source="tool_contract",
        capability="post",
    )
    plan = derive_requirements(Goal(1, ("a",)), {"a": step}, {"post"})
    run = ExtendedRun(
        "E2-B",
        [
            {"role": "system", "content": "Tools"},
            {"role": "user", "content": "{id:'a',question:'Comment'}"},
        ],
        Calls(a, [[action]]),
        a,
        plan,
        {"post": action},
        a.verify,
    )
    run.step(a.infer(json.dumps(action)))
    event = run.step(a.infer(json.dumps(action)))
    assert event["guard"]["reason"] == "pending_write"
    assert len(a.ticks) == len(a.sent) == 1 and len(run.messages) == 4
    assert run.step(a.infer(WAIT))["kind"] == "model_wait"
    assert len(a.requests) == 3 and len(a.ticks) == 2


def test_invalid_verifier_cannot_consume_the_same_feedback_twice():
    run, _ = start()
    run.step(pytest.fail)
    run._verify = lambda t, value: Receipt(None, ())
    with pytest.raises(ValueError, match="identity"):
        run.observe_once()
    assert run.stop == "invalid_receipt"
    assert not run.observe_once()
    assert run.step(pytest.fail) is None


def test_identical_evidence_and_no_auto_wait_for_wrong_arguments():
    b, model = start("E2-B")
    c, auto = start("E2-C")
    assert model.requests == auto.requests
    assert b.step(model.infer(WAIT))["evidence"] == c.step(pytest.fail)["evidence"]
    run, a = start(action={**LOOKUP, "params": {"other": 1}})
    assert run.step(a.infer(WAIT))["kind"] == "model_wait"


def test_unverified_effect_blocks_without_another_request_or_tool():
    adapter = Adapter()
    action = {"id": "a", "func_name": "comment", "params": {}}
    step = StepSpec(
        "post",
        "comment",
        ("confirmed_effect",),
        source="tool_contract",
        capability="post",
    )
    plan = derive_requirements(Goal(1, ("a",)), {"a": step}, {"post"})
    run = ExtendedRun(
        "E2-C",
        [
            {"role": "system", "content": "Tools"},
            {"role": "user", "content": "{id:'a',question:'Comment'}"},
        ],
        Calls(adapter, [[action]]),
        adapter,
        plan,
        {"post": action},
        adapter.verify,
    )
    run.step(adapter.infer(json.dumps(action)))
    assert run.step(pytest.fail)["kind"] == "auto_wait"
    assert run.step(pytest.fail) is None
    assert run.stop == "unconfirmed_effect"
    assert len(adapter.requests) == len(adapter.sent) == 1


@pytest.mark.parametrize("variant", ["missing_auth", "wrong_type", "confirmed"])
def test_t21_extended_send_requires_current_typed_authorization(variant):
    adapter = Adapter()
    action = {"id": "a", "func_name": "send_message", "params": {"amount": 1}}
    step = StepSpec(
        "post",
        "send_message",
        ("confirmed_effect",),
        source="tool_contract",
        capability="post",
    )
    plan = derive_requirements(
        Goal(1, ("a",)), {"a": step}, set() if variant == "missing_auth" else {"post"}
    )
    run = ExtendedRun(
        "E2-B",
        [
            {"role": "system", "content": "Tools"},
            {"role": "user", "content": "{id:'a',question:'Send'}"},
        ],
        Calls(adapter, [[action]]),
        adapter,
        plan,
        {"post": action},
        lambda ticket, response: Receipt(ticket, (("confirmed_effect", True),)),
    )
    if variant == "confirmed":
        adapter.response = '{"sent_status":true,"notification_status":false}'
        run.step(adapter.infer(json.dumps(action)))
        run.step(adapter.infer(WAIT))
    if variant == "wrong_type":
        action = {**action, "params": {"amount": True}}
    before = len(adapter.ticks)
    event = run.step(adapter.infer(json.dumps(action)))
    assert len(adapter.ticks) == before
    assert event["kind"] == "denied" and run.stop == "unapproved_write"


@pytest.mark.parametrize("tool", ["delete_message", "cancel_order", "custom_method"])
def test_t21_unregistered_tools_cannot_bypass_the_write_gate(tool):
    a = Adapter()
    action = {"id": "a", "func_name": tool, "params": {}}
    run = ExtendedRun(
        "E2-C",
        [
            {"role": "system", "content": "Tools"},
            {"role": "user", "content": "{id:'a',question:'do it'}"},
        ],
        Calls(a, [[action]]),
        a,
        derive_requirements(Goal(1, ("a",)), {}, set()),
        {},
        a.verify,
    )
    assert run.step(a.infer(json.dumps(action)))["kind"] == "denied"
    assert not a.ticks and not a.sent and run.stop == "unapproved_write"
