"""Public turn data and the default streaming chat protocol."""

from dataclasses import replace

import pytest
from support.model_context import records

from streampilot.agent.context import AppendContext, catalog
from streampilot.agent.jsonl import JsonlProtocol
from streampilot.agent.protocol import (
    Clarification,
    Finish,
    ReadTool,
    Receipt,
    Text,
    ToolCall,
    Turn,
    WriteOutcome,
    decode,
)

INITIAL = Turn(1, "m1", 1, ("Ω",), (), ())


def test_context_includes_only_public_inputs_and_detaches_read_data():
    read = Receipt("a", ToolCall("get", {"key": 1}), {"items": [2]})
    turn = replace(
        INITIAL,
        revision=2,
        messages=("Ω", "edit", "reply"),
        amendments=("edit",),
        clarifications=(Clarification(9, "unit?", "reply", after_amendments=1),),
        receipts=(Receipt("c", ToolCall("probe"), error="DENIED"), read),
    )
    data = records(AppendContext().append(turn))
    assert data == [
        {"goal": "Ω"},
        {"amendment": "edit"},
        {
            "clarification": {
                "question": "unit?",
                "reply": "reply",
                "after_amendments": 1,
            }
        },
        {
            "receipt": {
                "call_id": "c",
                "call": {"name": "probe", "arguments": {}},
                "value": None,
                "error": "DENIED",
            }
        },
        {
            "receipt": {
                "call_id": "a",
                "call": {"name": "get", "arguments": {"key": 1}},
                "value": {"items": [2]},
                "error": None,
            }
        },
    ]
    data[-1]["receipt"]["value"]["items"].clear()
    assert read.value == {"items": [2]}


def test_catalog_validates_and_detaches_nested_schema():
    async def read(call):
        return None

    schema = {"properties": {"x": {"type": "string"}}}
    tool = ReadTool(read, lambda *_: True, parameters=schema)
    declarations = catalog({"get": tool})
    schema["properties"].clear()
    assert declarations == [
        {
            "name": "get",
            "description": "",
            "parameters": {"properties": {"x": {"type": "string"}}},
            "allow_repeated": False,
        }
    ]
    for invalid in ([], {"bad": float("nan")}, {"too_large": "x" * 65536}):
        with pytest.raises(ValueError):
            catalog({"get": replace(tool, parameters=invalid)})


async def test_jsonl_rebuilds_prompt_for_available_confirmed_and_withdrawn_action():
    seen = []

    async def chat(messages):
        seen.append(messages)
        yield '{"type":"TE'
        yield 'XT","text":"ok"}\n{"type":"FINISH"}'

    generate = JsonlProtocol().bind(
        chat,
        [],
        instructions="Keep it short.",
        write={"name": "send", "description": "Approved delivery"},
    )
    outcome = WriteOutcome(1, "a", "send", "private", "attempt", "APPLIED", ("alert",))
    for turn in (
        INITIAL,
        replace(INITIAL, write=outcome),
        replace(INITIAL, revision=2),
    ):
        assert [part async for part in generate(turn)] == [Text("ok"), Finish()]
    first, confirmed, revised = seen
    assert [m["role"] for m in first] == ["system", "user"]
    assert first[1]["content"] == '{"goal": "Ω"}'
    assert revised[1] == first[1]
    base = revised[0]["content"]
    assert base.endswith("\nTools\n[]\nApplication instructions\nKeep it short.")
    assert first[0]["content"].startswith(base)
    assert first[0]["content"].endswith(
        '\nAction\n{"description": "Approved delivery", "name": "send"}'
    )
    assert "Approved delivery" not in base + confirmed[0]["content"]
    assert "no longer callable" in confirmed[0]["content"]
    assert records(confirmed[1]["content"])[-1]["write"] == {
        "name": "send",
        "call_id": "a",
        "state": "APPLIED",
        "secondary_failures": ["alert"],
    }


async def test_jsonl_closes_chat_when_consumer_stops_early():
    closed = False

    async def chat(messages):
        nonlocal closed
        try:
            yield '{"type":"TOOL_CALL","name":"get","arguments":{}}\n'
            pytest.fail("read past the first call")
        finally:
            closed = True

    generate = JsonlProtocol().bind(chat, [], instructions="", write=None)
    stream = generate(INITIAL)
    assert await anext(stream) == ToolCall("get")
    await stream.aclose()
    assert closed


@pytest.mark.parametrize("close_fails", [False, True])
async def test_unterminated_call_waits_for_clean_source_close(close_fails):
    class Chat:
        sent = False
        closed = False

        def __aiter__(self):
            return self

        async def __anext__(self):
            if self.sent:
                raise StopAsyncIteration
            self.sent = True
            return (
                '{"type":"TOOL_CALL","name":"first","arguments":{}}\n'
                '{"type":"TOOL_CALL","name":"last","arguments":{}}'
            )

        async def aclose(self):
            self.closed = True
            if close_fails:
                raise RuntimeError("source failed to close")

    source = Chat()
    stream = decode(source)
    assert await anext(stream) == ToolCall("first")
    assert not source.closed
    if close_fails:
        with pytest.raises(RuntimeError, match="source failed to close"):
            await anext(stream)
    else:
        assert await anext(stream) == ToolCall("last")
    assert source.closed
    assert [frame async for frame in stream] == []
