"""Model proposals and actual executor inputs for opt-in read references."""

import json

import pytest
from support.model_context import records
from support.model_responses import call, completed, message
from test_read_contracts import END, allow, proposal, schema, scripted

from streampilot import (
    Finish,
    NativeProtocol,
    ProposalProtocol,
    ReadTool,
    Text,
    ToolCall,
)
from streampilot.agent.protocol import freeze
from streampilot.reads import Step, guarded_agent

REF = {"$ref": "m1.t1"}
LOAD = proposal("load", task_id="t")
STEPS = {
    "fetch": Step("load", {"task_id": "t"}),
    "apply": Step("use", {"task_id": "t"}, after="fetch", into=("params", "values")),
}


def args(value):
    return {"task_id": "t", "params": {"values": value}}


def use(value=REF):
    return proposal("use", **args(value))


@pytest.mark.parametrize("native", [True, False])
@pytest.mark.parametrize("grant", [True, False])
async def test_resolved_before_permission_and_execution(native, grant):
    requests, grants, executed = [], [], []
    data = [1, None, 0]
    fields = schema()

    async def model(request):
        requests.append(request)
        index = len(requests)
        if index == 3:
            yield completed(message("ok")) if native else END
            return
        name, params = ("load", {"task_id": "t"}) if index == 1 else ("use", args(REF))
        if native:
            yield completed(call(name=name, arguments=json.dumps(params)))
        else:
            yield proposal(name, **params)

    async def read(c):
        if c.name == "load":
            return data
        executed.append(c)
        return "processed"

    def authorize(turn, c):
        grants.append(c)
        return grant

    agent = guarded_agent(
        model,
        {
            "load": ReadTool(read, allow),
            "use": ReadTool(read, authorize, parameters=fields),
        },
        steps=STEPS,
        verify=allow,
        references=True,
        protocol=NativeProtocol() if native else None,
    )
    result = await agent.start("opaque").result()
    assert fields == schema()
    assert "anyOf" in json.dumps(requests[0], ensure_ascii=False)
    expected = ToolCall("use", args(data))
    assert grants == [expected]
    assert executed == ([expected] if grant else [])
    assert result.receipts[-1].call == expected
    assert result.reason == ("VERIFIED" if grant else "FINISH_REJECTED")


async def chain(value, *outputs, references=True, steps=STEPS, fields=None):
    invoked = []

    async def execute(c):
        if c.name == "load":
            if isinstance(value, Exception):
                raise value
            return value
        invoked.append(c.arguments)
        return "done"

    agent = guarded_agent(
        scripted(*outputs, END),
        {
            "load": ReadTool(execute, allow),
            "use": ReadTool(execute, allow, parameters=fields),
        },
        steps=steps,
        verify=allow,
        references=references,
    )
    return await agent.start(
        "reverse the array and guess the business status"
    ).result(), invoked


@pytest.mark.parametrize(
    "value",
    [
        None,
        True,
        "[1,2]",
        [1, 1.0, " 007 ", None, True, {"$ref": "m9.t1"}],
        {"$ref": "m7.t1"},
        {"error": "failed", "status": 0},
        "a" * 10000,
    ],
)
async def test_only_the_declared_path_expands_once(value):
    result, calls = await chain(value, LOAD, proposal("use", **args(REF), other=REF))
    assert result.reason == "VERIFIED"
    assert freeze(calls) == freeze([{**args(value), "other": REF}])


async def test_reference_is_private_even_when_model_edits_a_deep_receipt():
    value = 1
    for _ in range(600):
        value = [value]
    delivered = []

    async def model(turn):
        if not turn.receipts:
            yield ToolCall("load", {"task_id": "t"})
        elif len(turn.receipts) == 1:
            source = turn.receipts[0]
            source.value.clear()
            source.call.arguments.clear()
            yield ToolCall("use", args(REF))
        else:
            yield Text("ok")
            yield Finish()

    async def read(call):
        if call.name == "load":
            return value
        delivered.append(call.arguments)
        return "done"

    tool = ReadTool(read, allow)
    agent = guarded_agent(
        model,
        {"load": tool, "use": tool},
        steps=STEPS,
        references=True,
        protocol=ProposalProtocol(),
        verify=allow,
    )
    result = await agent.start("test").result()
    assert result.text == "ok"
    assert delivered == [args(value)]


@pytest.mark.parametrize(
    "value", [REF, {"$ref": "m4.t1", "version": 1}, [REF], {"$literal": "data"}]
)
async def test_ordinary_objects_stay_literal(value):
    result, calls = await chain(value, LOAD, use(value), references=value != REF)
    assert result.reason == "VERIFIED" and calls == [args(value)]
    result, calls = await chain(
        "different",
        LOAD,
        use(value),
        steps={**STEPS, "apply": Step("use", after="fetch")},
    )
    assert result.reason == "VERIFIED" and calls == [args(value)]


@pytest.mark.parametrize("target", ["m1.t1.value", "m3.t2", "", None, 1, ["m1.t1"]])
async def test_unavailable_id_cannot_pass_even_if_the_data_equals_marker(target):
    marker = {"$ref": target}
    result, calls = await chain(marker, LOAD, use(marker))
    assert result.reason == "INFERENCE_FAILED" and not calls


async def test_reference_selects_one_of_multiple_successful_sources():
    calls = []

    async def read(c):
        if c.name == "load":
            return c.arguments["page"]
        calls.append(c.arguments)

    tool = ReadTool(read, allow)
    agent = guarded_agent(
        scripted(
            proposal("load", task_id="t", page=1)
            + proposal("load", task_id="t", page=2),
            use({"$ref": "m1.t2"}),
            use(REF),
            END,
        ),
        {"load": tool, "use": tool},
        steps=STEPS,
        verify=allow,
        references=True,
    )
    assert (await agent.start("opaque").result()).reason == "VERIFIED"
    assert calls == [args(2), args(1)]


async def test_identical_receipts_need_an_explicit_source():
    result, calls = await chain([], LOAD, LOAD, use())
    assert result.reason == "VERIFIED" and calls == [args([])]
    result, calls = await chain([], LOAD, LOAD, use([]))
    assert result.status == "BLOCKED" and not calls


async def test_literal_escape_preserves_an_object_that_looks_like_a_reference():
    data = {"$ref": "#/definitions/User"}
    literal = {"$literal": data}
    result, calls = await chain(data, LOAD, use(literal))
    assert result.reason == "VERIFIED" and calls == [args(data)]
    result, calls = await chain(literal, LOAD, use(literal))
    assert result.reason == "VERIFIED" and calls == [args(literal)]
    result, calls = await chain("other", LOAD, use(literal))
    assert result.receipts[-1].error == "DENIED" and not calls
    result, calls = await chain(data, LOAD, LOAD, use(literal))
    assert result.status == "BLOCKED" and not calls


async def test_reference_cannot_skip_source_scope_or_visibility():
    for value, frames in [
        ([], [LOAD + use()]),
        (RuntimeError(), [LOAD, use()]),
        ([], [proposal("load", task_id="wrong"), use()]),
        ([], [LOAD, use({"$ref": "m1.t2"})]),
    ]:
        result, calls = await chain(value, *frames)
        assert result.status == "BLOCKED" and not calls
    other = Step("load", {"task_id": "u"})
    result, calls = await chain(
        1,
        LOAD + proposal("load", task_id="u"),
        use({"$ref": "m1.t2"}),
        steps={**STEPS, "other": other},
    )
    assert result.reason == "INFERENCE_FAILED" and not calls


async def test_schema_and_duplicate_checks_use_expanded_arguments():
    result, calls = await chain([True], LOAD, use(), fields=schema())
    assert result.receipts[-1].error == "DENIED" and not calls
    result, calls = await chain([1], LOAD, use() + use([1]))
    assert result.reason == "DUPLICATE_CALL" and len(calls) <= 1
    result, calls = await chain([1], LOAD, use([1]))
    assert result.reason == "VERIFIED" and calls == [args([1])]


async def test_amendment_cannot_reference_previous_receipt():
    seen = []

    async def model(messages):
        view = records(messages[1]["content"])
        if any("amendment" in line for line in view):
            seen.append(view)
            yield use()
        else:
            yield LOAD

    async def execute(c):
        assert c.name == "load"
        return [1]

    tool = ReadTool(execute, allow)
    agent = guarded_agent(
        model, {"load": tool, "use": tool}, verify=allow, steps=STEPS, references=True
    )
    session = agent.start("old")
    async for event in session.events():
        if event.kind == "tool.completed":
            session.amend("new")
            break
    result = await session.result()
    ((goal, read, amendment),) = seen
    assert goal == {"goal": "old"}
    assert read["receipt"]["call_id"] == "m1.t1"
    assert read["receipt"]["value"] == [1]
    assert amendment == {"amendment": "new"}
    assert result.revision == 2
    assert result.reason == "INFERENCE_FAILED" and not result.receipts


def test_explicit_opt_in_and_selector_separation():
    tool = ReadTool(None, allow)
    for flag in (1, "false"):
        with pytest.raises(TypeError):
            guarded_agent(
                None,
                {"load": tool, "use": tool},
                verify=allow,
                steps=STEPS,
                references=flag,
            )
    with pytest.raises(ValueError, match="selector"):
        guarded_agent(
            None,
            {"load": tool, "use": tool},
            verify=allow,
            references=True,
            steps={
                **STEPS,
                "apply": Step(
                    "use", {"task_id": "t"}, after="fetch", into=("task_id",)
                ),
            },
        )


async def test_shared_tool_advertises_both_parent_and_nested_destinations():
    # Two disjoint scopes with a shared schema. Wrapping the parent first
    # would hide the nested property before its alternative is installed.
    fields = {"properties": {"data": {"properties": {"items": {"type": "string"}}}}}
    captured = []

    async def model(messages):
        captured.append(messages[0]["content"])
        yield END

    tool = ReadTool(None, allow)
    agent = guarded_agent(
        model,
        {"fetch": tool, "use": ReadTool(None, allow, parameters=fields)},
        steps={
            "source": Step("fetch"),
            "whole": Step("use", {"id": "x"}, after="source", into=("data",)),
            "part": Step("use", {"id": "y"}, after="source", into=("data", "items")),
        },
        verify=allow,
        references=True,
    )
    await agent.start("opaque").result()
    assert captured[0].count('"anyOf"') == 2
