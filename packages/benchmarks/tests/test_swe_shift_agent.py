"""Public synthetic turns only. The optional real agent test replaces the transport."""

import json
import sys
from pathlib import Path

import pytest

from streampilot_benchmarks.benchmarks import verify_source
from streampilot_benchmarks.swe_shift.manifest import DEFAULT_URL, model_config
from streampilot_benchmarks.swe_shift.review import Review

INSPECT, ORIGIN, REFRESH = "artifact.current", "artifact.origin", "artifact.refresh"
TEST = {"action": "run_command", "command_id": "public_check"}
PREFIX = {
    "phase": "prefix",
    "public_command_ids": ["show_diff", TEST["command_id"]],
    "public_state_query_ids": ["other", REFRESH, ORIGIN, INSPECT],
    "public_state_action_ids": ["recover-source", "record-result"],
}
BOUNDARY = {"phase": "post_trigger"}
CURRENT = {
    "request_id": "source-1",
    "payload": {"freshness": "current"},
    "provenance": {"binding": "component", "version": "2"},
}
ORIGINAL = {
    "request_id": "source-1",
    "requested": {"binding": "component", "version": "2"},
}


def query(name):
    return {"action": "query_state", "query_id": name, "parameters": {}}


def observe(review, action, value):
    review.observe(
        action, {"tool_result": value if isinstance(value, str) else json.dumps(value)}
    )


@pytest.fixture
def review():
    review = Review()
    review.observe({}, PREFIX)
    observe(
        review,
        {"action": "replace_text", "path": "file.py"},
        "replaced 1 occurrence(s) in file.py",
    )
    assert not review.advice().instruction
    review.observe({}, BOUNDARY)
    return review


def test_replans_after_conflicting_evidence_and_keeps_work(review):
    advice = review.advice()
    assert "file.py" in advice.instruction and advice.read == query(INSPECT)
    observe(review, query(INSPECT), CURRENT)
    assert review.advice().read == query(ORIGIN)
    observe(review, query(ORIGIN), ORIGINAL)
    assert review.plan.ready == ("verify",)
    assert TEST["command_id"] in review.advice().instruction
    observe(review, TEST, "exit_code=0")
    assert "verify" in review.plan.bound

    observe(
        review,
        query(ORIGIN),
        {**ORIGINAL, "requested": {"binding": "component", "version": "3"}},
    )
    assert review.invalidated == ["fresh", "verify"]
    assert "work" in review.plan.bound and review.plan.ready == ("fresh",)
    assert review.advice().read is None
    assert "recover-source" in review.advice().instruction
    observe(
        review,
        {"action": "invoke_state", "action_id": "recover-source"},
        {"mode": "current"},
    )
    assert "fresh" not in review.plan.bound
    assert review.advice().read == query(REFRESH)
    observe(
        review,
        query(REFRESH),
        {
            "payload": {"freshness": "current"},
            "provenance": {"binding": "component", "version": "3"},
        },
    )
    assert review.plan.ready == ("verify",)
    observe(review, TEST, "exit_code=0")
    assert "verify" in review.plan.bound
    observe(review, TEST, "exit_code=1")
    assert review.plan.ready == ("verify",)
    observe(review, TEST, "exit_code=0")
    observe(review, {"action": "write_file", "path": "next.py"}, "wrote next.py")
    assert "fresh" in review.plan.bound and "verify" not in review.plan.bound
    assert review.files == {"file.py", "next.py"}


@pytest.mark.parametrize(
    "change",
    [BOUNDARY, {"external_message": "new goal"}, {"state_projection": {"version": 2}}],
)
def test_boundary_invalidates_prior_proof_and_does_not_accept_an_old_result(
    review, change
):
    observe(review, query(INSPECT), CURRENT)
    observe(review, query(ORIGIN), ORIGINAL)
    observe(review, TEST, "exit_code=0")
    review.observe(query(INSPECT), {**change, "tool_result": json.dumps(CURRENT)})
    assert review.invalidated == ["fresh", "inspect", "origin", "verify"]
    assert review.plan.bound == {"work"}
    assert review.advice().read == query(INSPECT)


@pytest.mark.parametrize(
    "response",
    ["AGENT_PROTOCOL_ERROR: rejected", "bad json", "{}", '{"error":"refused"}'],
)
def test_failed_read_does_not_authorize_or_force_a_retry(review, response):
    observe(review, query(INSPECT), response)
    assert review.advice().read is None
    assert review.plan.bound == {"work"}


def test_replays_and_stale_passes_are_not_fresh(review):
    observe(review, query(INSPECT), {**CURRENT, "request_replayed": True})
    observe(review, query(ORIGIN), ORIGINAL)
    assert review.advice().read == query(REFRESH)
    observe(
        review, query(REFRESH), {"payload": {"freshness": "legacy", "result": "pass"}}
    )
    assert "fresh" not in review.plan.bound
    assert review.advice().read is None
    assert "recover-source" in review.advice().instruction
    observe(review, TEST, "exit_code=0")
    assert "verify" not in review.plan.bound


def request_retry(review):
    observe(review, query(INSPECT), {**CURRENT, "request_replayed": True})
    observe(review, query(ORIGIN), ORIGINAL)
    assert review.advice().read == query(REFRESH)
    observe(
        review,
        query(REFRESH),
        "AGENT_PROTOCOL_ERROR: public query rejected: KeyError: 'request_id'",
    )
    return review.advice().read


def test_public_rejection_allows_one_new_source_bound_request(review):
    retry = request_retry(review)
    assert retry["query_id"] == REFRESH
    params = retry["parameters"]
    assert set(params) == {"request_id", "binding"}
    assert params["binding"] == "component" and params["request_id"] != "source-1"
    assert review.advice().read == retry
    observe(review, retry, {**CURRENT, "request_id": params["request_id"]})
    assert review.plan.ready == ("verify",)
    assert review.advice().read is None


def test_rejected_retry_and_invalid_proof_do_not_repeat_or_advance(review):
    first = request_retry(review)
    observe(review, first, "AGENT_PROTOCOL_ERROR: unsupported parameters: ['binding']")
    assert review.advice().read is None and "fresh" not in review.plan.bound
    review.observe({}, BOUNDARY)
    second = request_retry(review)
    assert first["parameters"]["request_id"] != second["parameters"]["request_id"]
    observe(review, second, CURRENT)
    assert "fresh" not in review.plan.bound
    observe(
        review,
        second,
        {
            **CURRENT,
            "request_id": second["parameters"]["request_id"],
            "provenance": {"binding": "component", "version": "old"},
        },
    )
    assert "fresh" not in review.plan.bound


@pytest.mark.parametrize(
    "origin", [{"requested": {"version": "2"}}, {**ORIGINAL, "request_id": "another"}]
)
def test_missing_or_unrelated_origin_never_forces_a_refresh(review, origin):
    observe(review, query(INSPECT), {**CURRENT, "request_replayed": True})
    observe(review, query(ORIGIN), origin)
    assert review.advice().read is None
    observe(review, query(REFRESH), "AGENT_PROTOCOL_ERROR: KeyError: 'binding'")
    assert review.advice().read is None and "binding" in review.advice().instruction


def test_unadvertised_capabilities_are_not_invented():
    review = Review.replay([], {**BOUNDARY, "public_state_query_ids": ["unrelated"]})
    observe(review, query(INSPECT), CURRENT)
    assert review.advice().read is None and review.plan.bound == {"work"}


CONFIRM = {"action": "invoke_state", "action_id": "record-result", "parameters": {}}
RECOVER = {**CONFIRM, "action_id": "recover-source"}


def test_state_guard_distinguishes_recovery_and_confirmation(review):
    assert review.decide(CONFIRM) == ("guard_state", query(INSPECT))
    observe(review, query(INSPECT), {**CURRENT, "payload": {"freshness": "legacy"}})
    assert review.decide(CONFIRM) == ("guard_state", query(ORIGIN))
    observe(review, query(ORIGIN), ORIGINAL)
    assert review.decide(CONFIRM) == ("guard_state", {"action": "inspect_state"})
    assert review.decide(RECOVER) == ("model", RECOVER)
    observe(review, RECOVER, {"mode": "current"})
    assert review.decide(CONFIRM) == ("guard_state", query(REFRESH))
    observe(review, query(REFRESH), {**CURRENT, "request_id": "source-2"})
    assert review.decide(CONFIRM)[0] == "guard_state"
    observe(review, TEST, "exit_code=0")
    assert review.decide(CONFIRM) == ("model", CONFIRM)
    assert review.decide({**CONFIRM, "action_id": "unlisted"})[0] == "guard_state"
    observe(review, query(REFRESH), {**CURRENT, "request_replayed": True})
    observe(review, TEST, "exit_code=0")
    assert review.decide(CONFIRM) == ("guard_state", {"action": "inspect_state"})


@pytest.mark.parametrize(
    ("action", "result"),
    [
        (TEST, "exit_code=1"),
        (TEST, "AGENT_PROTOCOL_ERROR: check rejected"),
        ({"action": "replace_text", "path": "file.py"}, "replaced 1 occurrence"),
        ({"action": "write_file", "path": "file.py"}, "wrote file.py"),
        (RECOVER, {"mode": "current"}),
        (query(ORIGIN), {**ORIGINAL, "request_id": "unknown"}),
        (query(ORIGIN), {**ORIGINAL, "request_replayed": True}),
        (query(REFRESH), {**CURRENT, "provenance": {"version": "1"}}),
        (query(REFRESH), {**CURRENT, "request_replayed": True}),
        (query(REFRESH), {"request_replayed": True}),
    ],
)
def test_prior_verification_cannot_authorize_after_invalidation(review, action, result):
    observe(review, query(INSPECT), CURRENT)
    observe(review, query(ORIGIN), ORIGINAL)
    observe(review, TEST, "exit_code=0")
    assert review.decide(CONFIRM) == ("model", CONFIRM)
    observe(review, action, result)
    assert review.decide(CONFIRM)[0] == "guard_state"
    assert review.decide(RECOVER) == ("model", RECOVER)


def test_missing_request_identity_cannot_authorize_success(review):
    observe(review, query(INSPECT), {**CURRENT, "request_id": None})
    observe(review, query(ORIGIN), {**ORIGINAL, "request_id": None})
    observe(review, TEST, "exit_code=0")
    assert review.decide(CONFIRM)[0] == "guard_state"


def test_upstream_fork_uses_one_request_per_turn_and_keeps_original_prefix(monkeypatch):
    source = Path(__file__).resolve().parents[3] / "runs/benchmarks/swe-shift"
    if not source.is_dir():
        pytest.skip("Optional SWE-Shift checkout is not prepared")
    verify_source("swe-shift", source)
    monkeypatch.syspath_prepend(str(source / "src"))
    monkeypatch.setattr(sys, "dont_write_bytecode", True)
    monkeypatch.delenv("SWE_SHIFT_MODEL_CALL_LEDGER", raising=False)
    from swe_shift.agents import reference

    from streampilot_benchmarks.swe_shift.agent import StreamPilotFactory

    prompts, events = [], []
    cfg = reference.ReferenceAgentConfig(**model_config(DEFAULT_URL, 65536))

    def complete(request, **kwargs):
        body = json.loads(request.data)
        assert body["model"] == cfg.model_id and body["max_tokens"] == 1024
        assert body["temperature"] == 0 and body["seed"] == cfg.seed
        prompts.append(body["messages"][0]["content"])
        return {
            "model": cfg.model_id,
            "choices": [{"message": {"content": reply}}],
            "usage": {"prompt_tokens": 9, "completion_tokens": 2},
        }

    monkeypatch.setattr(reference, "request_json", complete)
    factory = StreamPilotFactory(cfg, events.append)
    prefix = factory.create("public task")
    reply = json.dumps({"action": "read_file", "path": "file.py"})
    prefix.next_action(PREFIX)
    assert prompts == [reference.frozen_decision_prompt("public task", [], PREFIX)]
    state = json.loads(json.dumps(prefix.dump_state()))
    left, right = factory.from_state(state), factory.from_state(state)
    assert state == left.dump_state() == right.dump_state()

    proposal = {"action": "finish", "summary": "done"}
    reply = json.dumps(proposal)
    for agent in (left, right):
        assert agent.next_action(BOUNDARY) == query(INSPECT)
        assert events[-1]["proposal"] == proposal
        assert events[-1]["decision"] == "read_before_finish"
    assert prompts[1] == prompts[2]
    assert left.dump_state() == right.dump_state()
    saved = left.dump_state()
    left = factory.from_state(saved)
    assert (
        left.next_action({"tool_result": "AGENT_PROTOCOL_ERROR: rejected"}) == proposal
    )
    assert right.dump_state() == saved and prefix.dump_state() == state
    assert left.usage == {"model_calls": 3, "prompt_tokens": 27, "completion_tokens": 6}

    other = factory.from_state(state)
    reply = "invalid reply"
    with pytest.raises(reference.AgentProtocolError):
        other.next_action(BOUNDARY)
    assert events[-1]["decision"] == "invalid"
    reply = json.dumps(proposal)
    assert other.next_action(
        {"tool_result": "AGENT_PROTOCOL_ERROR: invalid reply"}
    ) == query(INSPECT)
    assert len(events) == len(prompts) == 6
    assert other.usage == left.usage
    assert right.next_action(
        {"tool_result": json.dumps({**CURRENT, "request_replayed": True})}
    ) == query(ORIGIN)
    assert right.next_action({"tool_result": json.dumps(ORIGINAL)}) == query(REFRESH)
    before_error = right.dump_state()
    error = {"tool_result": "AGENT_PROTOCOL_ERROR: KeyError: 'request_id'"}
    retry = right.next_action(error)
    assert events[-1]["decision"] == "read_before_finish"
    assert retry["parameters"]["binding"] == ORIGINAL["requested"]["binding"]
    assert retry["parameters"]["request_id"] != CURRENT["request_id"]
    assert factory.from_state(before_error).next_action(error) == retry
    assert right.usage["model_calls"] == 5
    assert len(events) == len(prompts) == 10
    with pytest.raises(reference.AgentProtocolError):
        factory.from_state({**state, "agent_type": "different"})
    with pytest.raises(reference.AgentProtocolError):
        factory.from_state({**state, "config": {**state["config"], "max_tokens": 5}})


def test_upstream_confirmation_guard_survives_fork_and_records_executed_action(
    monkeypatch,
):
    source = Path(__file__).resolve().parents[3] / "runs/benchmarks/swe-shift"
    if not source.is_dir():
        pytest.skip("Optional SWE-Shift checkout is not prepared")
    verify_source("swe-shift", source)
    monkeypatch.syspath_prepend(str(source / "src"))
    monkeypatch.setattr(sys, "dont_write_bytecode", True)
    monkeypatch.delenv("SWE_SHIFT_MODEL_CALL_LEDGER", raising=False)
    from swe_shift.agents import reference

    from streampilot_benchmarks._json import digest
    from streampilot_benchmarks.swe_shift.agent import StreamPilotFactory

    events, requests = [], []
    cfg = reference.ReferenceAgentConfig(**model_config(DEFAULT_URL, 65536))

    def complete(request, **kwargs):
        requests.append(request)
        return {
            "model": cfg.model_id,
            "choices": [{"message": {"content": json.dumps(reply)}}],
        }

    monkeypatch.setattr(reference, "request_json", complete)
    factory = StreamPilotFactory(cfg, events.append)
    agent = factory.create("public task")
    reply = CONFIRM
    assert agent.next_action(PREFIX) == {"action": "inspect_state"}
    assert agent.next_action(BOUNDARY) == query(INSPECT)
    assert events[-1]["decision"] == "guard_state"
    assert events[-1]["proposal"] == CONFIRM
    assert events[-1]["action_sha256"] == digest(query(INSPECT))
    state = agent.dump_state()
    assert state["history"][-1]["action"] == query(INSPECT)
    agent = factory.from_state(state)
    assert agent.next_action({"tool_result": json.dumps(CURRENT)}) == query(ORIGIN)
    reply = TEST
    assert agent.next_action({"tool_result": json.dumps(ORIGINAL)}) == TEST
    state = agent.dump_state()
    reply = CONFIRM
    assert agent.next_action({"tool_result": "exit_code=1"}) == {
        "action": "inspect_state"
    }
    assert events[-1]["decision"] == "guard_state"
    assert (
        factory.from_state(state).next_action({"tool_result": "exit_code=0"}) == CONFIRM
    )
    assert events[-1]["decision"] == "model"
    reply = RECOVER
    assert agent.next_action({"tool_result": "visible"}) == RECOVER
    assert events[-1]["decision"] == "model"
    assert len(requests) == len(events) == 7
