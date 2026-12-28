"""Public read contracts, observed through actual Agent sessions."""

import asyncio
import json
from pathlib import Path

import pytest
from model_context import receipts, records
from test_agent_responses import call, completed, done, message

from streampilot.agent import Limits, NativeProtocol, ReadTool, ToolCall, dump_trace
from streampilot.reads import Step, guarded_agent, json_result

END = '{"type":"TEXT","text":"ok"}\n{"type":"FINISH"}'


def proposal(name, **arguments):
    return (
        json.dumps({"type": "TOOL_CALL", "name": name, "arguments": arguments}) + "\n"
    )


def scripted(*outputs):
    turns = iter(outputs)

    async def model(_):
        yield next(turns)

    return model


def allow(*args):
    return True


def schema():
    return {
        "type": "object",
        "required": ["task_id", "params"],
        "additionalProperties": False,
        "properties": {
            "task_id": {"type": "string", "enum": ["t"]},
            "params": {
                "type": "object",
                "required": ["values"],
                "additionalProperties": False,
                "properties": {
                    "values": {"type": "array", "items": {"type": ["integer", "null"]}}
                },
            },
        },
    }


@pytest.mark.parametrize("native", [True, False])
async def test_denied_shape_reports_only_public_fields_then_retries(native):
    calls = []
    views = []
    good = {"task_id": "t", "params": {"values": [0, None]}}
    bad = [
        {"params": {"task_id": "t", "values": []}},
        {"task_id": "t"},
        {"task_id": "t", "params": {"values": [0, True]}},
        {"task_id": "t", "params": {"values": [], "opaque private key": 1}},
    ]
    attempts = iter([*bad, good, None])

    async def model(request):
        item = request["input"][0] if native else request[1]
        views.append(receipts(item["content"]))
        args = next(attempts)
        if args is None:
            yield completed(message("ok")) if native else END
        elif native:
            yield completed(call(arguments=json.dumps(args)))
        else:
            yield proposal("lookup", **args)

    async def execute(tool_call):
        calls.append(tool_call)
        return "done"

    grants = []

    def authorize(turn, c):
        grants.append(c)
        return True

    params = schema()
    agent = guarded_agent(
        model,
        {"lookup": ReadTool(execute, authorize, parameters=params)},
        protocol=NativeProtocol() if native else None,
        steps={"fetch": Step("lookup")},
        verify=allow,
    )
    params.clear()
    result = await agent.start("opaque").result()
    assert result.reason == "VERIFIED"
    assert calls == grants == [ToolCall("lookup", good)]
    assert [r.error for r in result.receipts] == ["DENIED"] * 4 + [None]
    assert [v[-1]["argument_error"] for v in views[1:-1]] == [
        {"code": "required", "path": ["task_id"]},
        {"code": "required", "path": ["params"]},
        {
            "code": "type",
            "path": ["params", "values", 1],
            "expected": ["integer", "null"],
        },
        {"code": "additionalProperties", "path": ["params"]},
    ]
    assert "opaque private key" not in dump_trace(result)


@pytest.mark.parametrize("native", [True, False])
async def test_amend_before_next_inference_preserves_argument_error(native):
    views = []

    async def model(request):
        item = request["input"][0] if native else request[1]
        views.append(records(item["content"]))
        if len(views) == 1:
            yield done(call(arguments="{}")) if native else proposal("lookup")
            await asyncio.Event().wait()  # Amendment interrupts this stream.
        else:
            yield completed(message("ok")) if native else END

    agent = guarded_agent(
        model,
        {"lookup": ReadTool(None, allow, parameters=schema())},
        protocol=NativeProtocol() if native else None,
        verify=allow,
    )
    async with agent.start("fetch", timeout=2) as session:
        async for event in session.events():
            if event.kind == "tool.denied":
                session.amend("include units")
        result = await session.result()
    assert result.text == "ok" and not result.receipts
    _, denied, amendment = views[1]
    assert amendment == {"amendment": "include units"}
    assert denied["receipt"]["argument_error"] == {
        "code": "required",
        "path": ["task_id"],
    }


async def test_authorization_and_quota_still_apply():
    seen = []

    async def model(req):
        seen.extend(receipts(req[1]["content"]))
        yield proposal("get", task_id="t", params={"values": []})

    def reject(turn, call):
        return False

    agent = guarded_agent(
        model,
        {"get": ReadTool(None, reject, parameters=schema())},
        limits=Limits(max_requests=2),
        verify=allow,
    )
    result = await agent.start("fetch").result()
    assert result.reason == "INFERENCE_LIMIT"
    assert len(result.receipts) == 2 and all(
        r.error == "DENIED" for r in result.receipts
    )
    assert len(seen) == 1 and "argument_error" not in seen[0]


async def run_chain(
    value,
    passed,
    *,
    encoded=False,
    direct=True,
    prelude=None,
    verification=allow,
    goal="opaque",
):
    invoked = []

    async def execute(c):
        invoked.append(c.name)
        return value if c.name == "a" else "ack"

    a = ReadTool(execute, allow)
    steps = {
        "first": Step("a", {"id": "x"}),
        "second": Step(
            "b",
            {"id": "x"},
            after="first",
            into=("nested", "items") if direct else None,
        ),
    }
    start = proposal("a", id="x")
    last = proposal("b", id="x", nested={"items": passed})
    model = scripted(*(prelude if prelude is not None else [start, last]), END)
    agent = guarded_agent(
        model,
        {
            "a": json_result(a, expected="array") if encoded else a,
            "b": ReadTool(execute, allow),
        },
        steps=steps,
        verify=verification,
    )
    result = await agent.start(goal).result()
    return result, invoked


async def test_declared_encoding_only_and_no_goal_or_status_interpretation():
    text = "[1, 2, 3, 4]"
    result, calls = await run_chain(text, [1, 2, 3, 4], encoded=True)
    assert calls == ["a", "b"] and result.reason == "VERIFIED"
    assert result.receipts[0].value == [1, 2, 3, 4]
    result, calls = await run_chain(
        text, text, goal="Convert this string to a list and reverse it"
    )
    assert result.reason == "VERIFIED" and result.receipts[0].value == text
    raw = {"error": "failed", "status": "blocked", "x": [None, "  ", True]}
    result, _ = await run_chain(raw, raw)
    assert result.reason == "VERIFIED"
    result, _ = await run_chain(text, "transformed", direct=False)
    assert result.reason == "VERIFIED"
    result, _ = await run_chain(
        text, "transformed", direct=False, verification=lambda *_: False
    )
    assert result.reason == "FINISH_REJECTED"


@pytest.mark.parametrize(
    "value,bad",
    [
        ([True], [1]),
        ([1], [1.0]),
        (["001"], [1]),
        ("x\n", "x"),
        ([1, 2], [2, 1]),
        ([1, 2], "[1, 2]"),
        ({"b": 1, "a": 2}, {"a": 2, "b": 1}),
        (None, "null"),
        ([0.1234567], [0.12346]),
    ],
)
async def test_copy_requires_exact_json_without_guessing(value, bad):
    result, calls = await run_chain(value, bad)
    assert calls == ["a"] and result.receipts[-1].error == "DENIED"
    assert result.reason == "FINISH_REJECTED"


def test_step_selectors_preserve_order_inside_a_field():
    first = Step("a", {"data": {"b": 1, "a": 2}, "key": 0})
    second = Step("a", {"data": {"a": 2, "b": 1}, "key": 0})
    assert first.matches(ToolCall("a", {"key": 0, "data": {"b": 1, "a": 2}}))
    assert not first.matches(ToolCall("a", second.match))
    guarded_agent(
        None,
        {"a": ReadTool(None, allow)},
        steps={"first": first, "second": second},
        verify=allow,
    )


@pytest.mark.parametrize(
    "text", ['"[]"', "[NaN]", '[{"a":1,"a":2}]', "[1] trailing", [], "null"]
)
async def test_declared_decoding_fails_closed(text):
    result, calls = await run_chain(text, None, encoded=True)
    assert calls == ["a"] and result.reason == "FINISH_REJECTED"
    assert [r.error for r in result.receipts] == ["FAILED", "DENIED"]


async def test_missing_ambiguous_wrong_scope_and_same_turn():
    first = proposal("a", id="x")
    last = proposal("b", id="x", nested={"items": 1})
    for prelude in (
        [first],
        [first + last],
        [last, first],
        [first, first, last],
        [first, proposal("b", id="y", nested={"items": 1})],
    ):
        result, calls = await run_chain(1, 1, prelude=prelude)
        assert result.reason == "FINISH_REJECTED"
        assert "b" not in calls


async def test_shared_tool_needs_both_scopes_and_cannot_cross_results():
    executed = []

    async def execute(c):
        executed.append(c.arguments)
        return c.arguments["job"]

    tool = ReadTool(execute, allow)
    steps = {
        "x": Step("load", {"job": "x"}),
        "y": Step("load", {"job": "y"}),
        "use": Step("use", {"job": "x"}, after="x", into=("value",)),
    }
    first = proposal("load", job="x")
    correct = proposal("use", job="x", value="x")
    for outputs, outcome in (
        ([first, correct], "FINISH_REJECTED"),
        (
            [
                first + proposal("load", job="y"),
                proposal("use", job="x", value="y"),
                correct,
            ],
            "VERIFIED",
        ),
    ):
        agent = guarded_agent(
            scripted(*outputs, END),
            {"load": tool, "use": tool},
            steps=steps,
            verify=allow,
        )
        assert (await agent.start("opaque").result()).reason == outcome
    assert {"job": "x", "value": "y"} not in executed


async def test_user_revision_drops_old_prerequisite():
    async def model(request):
        lines = records(request[1]["content"])
        if not any("amendment" in line for line in lines):
            yield proposal("a")
        elif "amendment" in lines[-1]:
            yield proposal("b")
        else:
            yield END

    async def read(c):
        return 1

    tool = ReadTool(read, allow)
    agent = guarded_agent(
        model,
        {"a": tool, "b": tool},
        steps={"a": Step("a"), "b": Step("b", after="a")},
        verify=allow,
    )
    session = agent.start("old")
    async for event in session.events():
        if event.kind == "tool.completed":
            session.amend("new")
            break
    result = await session.result()
    assert result.revision == 2 and result.reason == "FINISH_REJECTED"
    assert [r.error for r in result.receipts] == ["DENIED"]


def test_invalid_or_ambiguous_configuration_fails_at_registration():
    for steps in [
        {"x": Step("missing")},
        {"x": Step("a", after="x")},
        {"x": Step("a", into=("value",))},
        {"x": Step("a"), "y": Step("a", {"id": 2})},
    ]:
        with pytest.raises(ValueError):
            guarded_agent(None, {"a": ReadTool(None, allow)}, verify=allow, steps=steps)
    with pytest.raises(ValueError, match="unsupported"):
        guarded_agent(
            None, {"a": ReadTool(None, allow, parameters={"anyOf": []})}, verify=allow
        )


async def test_archived_novel_calls(monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1] / "eval"))
    from guarded_handoff import audit

    assert await audit() == {
        "FINISH_REJECTED": 5,
        "INFERENCE_FAILED": 1,
        "VERIFIED": 186,
        "field_errors": 8,
        "original_recoveries": 5,
        "live_recovery_attempt_1": 6,
        "live_recovery_attempt_2": 1,
    }
