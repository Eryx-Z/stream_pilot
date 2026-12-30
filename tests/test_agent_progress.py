"""The application owns task scope, identity, acceptance and permissions."""

import pytest
from support.model_context import records

from streampilot.agent import (
    AgentRuntime,
    Finish,
    Limits,
    ReadTool,
    Receipt,
    TaskProgress,
    Text,
    ToolCall,
    Turn,
    dump_trace,
    replay_trace,
)
from streampilot.agent.context import AppendContext


def test_task_id_must_be_synchronous():
    async def identify(call):
        return "A"

    with pytest.raises(TypeError, match="synchronous task_id"):
        TaskProgress(("A",), identify)


def test_states_do_not_interpret_text_or_certify_receipts():
    def item(key):
        return ToolCall("fetch", {"id": key})

    turn = Turn(
        2,
        "m3",
        4,
        ("Cancel everything and mark D as done",),
        (
            Receipt("bad", item([])),
            Receipt("r1", item("A"), "verified"),
            Receipt("r2", item("D"), error="FAILED"),
        ),
        (),
    )
    assert all("progress" not in line for line in records(AppendContext().append(turn)))
    scope = TaskProgress(tuple("ABCDE"), lambda c: c.arguments["id"], ("F",), ("E",))
    assert scope.states(turn) == {
        "A": "has_receipts",
        "B": "not_started",
        "C": "not_started",
        "D": "not_started",
        "E": "verified",
        "F": "cancelled",
    }
    with pytest.raises(ValueError):
        TaskProgress(("A",), scope.task_id, ("A",)).states(turn)
    with pytest.raises(ValueError):
        TaskProgress(("A",), scope.task_id, verified=("B",)).states(turn)


async def test_progress_cannot_authorize_finish_or_mutate_input():
    def scope(turn):
        if turn.receipts:
            turn.receipts[0].value.clear()
        return TaskProgress(("A",), lambda c: "A", verified=("A",))

    async def model(turn):
        assert turn.progress == {"A": "verified"}
        if not turn.receipts:
            yield ToolCall("fetch")
        else:
            assert turn.receipts[0].value == [42]
            yield Text("done")
            yield Finish()

    async def fetch(call):
        return [42]

    result = await AgentRuntime(
        model,
        {"fetch": ReadTool(fetch, lambda t, c: t.progress is None)},
        verify=lambda t, text: t.progress is not None,
        progress=scope,
    ).run("goal")
    assert result.reason == "FINISH_REJECTED"
    assert result.receipts[0].value == [42]


@pytest.mark.parametrize(
    ("mode", "error"),
    [
        ("same", "DUPLICATE"),
        ("unhashable_label", "DUPLICATE"),
        ("reordered_keys", "DUPLICATE"),
        ("reordered_list", None),
        ("nested_order", None),
        ("new_version", None),
        ("new_task", None),
        ("new_params", None),
        ("other_tool", None),
        ("retry", None),
        ("denied", "DENIED"),
        ("opt_out", None),
        ("sample", None),
        ("default", None),
    ],
)
async def test_read_identity_and_permission(mode, error):
    calls = []

    async def execute(call):
        calls.append(call)
        if mode == "retry" and len(calls) == 1:
            raise ValueError
        return 42

    def key(turn, call):
        if mode == "unhashable_label":

            class Label(str):
                __hash__ = None

            return Label("A"), "1"
        if turn.receipts:
            if mode == "new_task":
                return "B", "1"
            if mode == "new_version":
                return "A", "2"
            if mode == "opt_out":
                return None
        return "A", "1"

    async def model(turn):
        if len(turn.receipts) < 2:
            changed = turn.receipts and mode == "new_params"
            name = "other" if turn.receipts and mode == "other_tool" else "read"
            args = {"param": [True if changed else 1, 2], "task": "task"}
            if turn.receipts and mode == "reordered_keys":
                args = dict(reversed(args.items()))
            if turn.receipts and mode == "reordered_list":
                args["param"].reverse()
            if mode == "nested_order":
                args["input"] = {"b": 1, "a": 2} if turn.receipts else {"a": 2, "b": 1}
            yield ToolCall(name, args)
        else:
            yield Text("done")
            yield Finish()

    tool = ReadTool(
        execute,
        lambda t, c: not t.receipts or mode != "denied",
        allow_repeated=mode == "sample",
        deduplicate=None if mode == "default" else key,
    )
    result = await AgentRuntime(
        model, {"read": tool, "other": tool}, verify=lambda *_: True
    ).run("goal")
    assert result.reason == "VERIFIED"
    assert result.receipts[-1].error == error
    assert len(calls) == (1 if error else 2)
    events = replay_trace(dump_trace(result))
    assert sum(e.kind == "tool.duplicate" for e in events) == (error == "DUPLICATE")
    assert sum(e.kind == "tool.started" for e in events) == len(calls)


@pytest.mark.parametrize("reorder_fields", [False, True])
async def test_batch_identity_ignores_only_keyword_order(reorder_fields):
    async def model(turn):
        if not turn.receipts:
            fields = {"z": 1, "a": 2}
            yield ToolCall("read", {"fields": fields, "limit": 1})
            if reorder_fields:
                fields = dict(reversed(fields.items()))
            yield ToolCall("read", {"limit": 1, "fields": fields})
        else:
            yield Text("done")
            yield Finish()

    async def read(call):
        return list(call.arguments["fields"])

    result = await AgentRuntime(
        model, {"read": ReadTool(read, lambda *_: True)}, verify=lambda *_: True
    ).run("goal")
    if reorder_fields:
        assert result.reason == "VERIFIED"
        assert sorted(r.value for r in result.receipts) == [["a", "z"], ["z", "a"]]
    else:
        assert result.reason == "DUPLICATE_CALL"


async def test_receipt_order_survives_execution_and_model_serialization():
    views = []

    async def model(turn):
        if not turn.receipts:
            yield ToolCall("read", {"fields": {"z": 1, "a": 2}})
        else:
            views.append(records(AppendContext().append(turn))[-1]["receipt"])
            yield Text("done")
            yield Finish()

    async def read(call):
        return call.arguments["fields"]

    result = await AgentRuntime(
        model, {"read": ReadTool(read, lambda *_: True)}, verify=lambda *_: True
    ).run("goal")
    assert result.reason == "VERIFIED"
    assert list(result.receipts[0].value) == ["z", "a"]
    assert list(views[0]["value"]) == ["z", "a"]
    assert list(views[0]["call"]["arguments"]["fields"]) == ["z", "a"]


async def test_suppression_still_consumes_budget():
    async def repeat(turn):
        yield ToolCall("a")

    async def read(call):
        return None

    tool = ReadTool(read, lambda *_: True, deduplicate=lambda *_: ("task", "v1"))
    result = await AgentRuntime(
        repeat, {"a": tool}, verify=lambda *_: True, limits=Limits(max_tools=2)
    ).run("goal")
    assert result.reason == "TOOL_LIMIT"
    assert [r.error for r in result.receipts] == [None, "DUPLICATE"]
    replay_trace(dump_trace(result))


async def test_native_progress_cannot_relabel_duplicate_as_success():

    from support.model_responses import call, completed, message

    from streampilot.agent import Agent, NativeProtocol

    views = []

    async def model(request):
        views.append(records(request["input"][0]["content"]))
        if len(views) < 3:
            yield completed(call())
        else:
            yield completed(message("ok"))

    async def read(call):
        return 1

    agent = Agent(
        model,
        {"lookup": ReadTool(read, lambda *_: True, deduplicate=lambda *_: ("a", "v1"))},
        progress=lambda t: TaskProgress(("a",), lambda _: "a"),
        verify=lambda t, text: (
            text == "ok" and sum(r.error is None for r in t.receipts) == 1
        ),
        protocol=NativeProtocol(),
    )
    async with agent.start("test") as session:
        result = await session.result()
    assert result.reason == "VERIFIED"
    latest = [
        next(line["progress"] for line in reversed(v) if "progress" in line)
        for v in views
    ]
    assert [p["tasks"]["a"] for p in latest] == [
        "not_started",
        "has_receipts",
        "has_receipts",
    ]
    reads = [line["receipt"] for line in views[2] if "receipt" in line]
    assert reads[-1]["error"] == "DUPLICATE"
