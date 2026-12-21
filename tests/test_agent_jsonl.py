"""Public turn data and the default streaming chat protocol."""

import json
from dataclasses import replace

import pytest

from streampilot.agent.jsonl import JsonlProtocol
from streampilot.agent.protocol import (
    Clarification,
    Evidence,
    Finish,
    Pending,
    ReadTool,
    Receipt,
    Text,
    ToolCall,
    Turn,
    WriteOutcome,
)
from streampilot.agent.snapshot import catalog, snapshot

INITIAL = Turn(1, "m1", 1, ("Ω",), (), (), ())


def test_snapshot_includes_only_public_inputs_and_detaches_read_data():
    read = Receipt("a", ToolCall("get", {"key": 1}), {"items": [2]})
    turn = replace(
        INITIAL,
        revision=2,
        messages=("Ω", "edit", "reply"),
        amendments=("edit",),
        clarifications=(Clarification(9, "unit?", "reply"),),
        pending=(Pending("b", ToolCall("wait")),),
        receipts=(Receipt("c", ToolCall("probe"), error="DENIED"),),
        retained=(Evidence(1, read),),
    )
    data = snapshot(turn)
    assert data == {
        "goal": "Ω",
        "amendments": ["edit"],
        "clarifications": [{"question": "unit?", "reply": "reply"}],
        "pending": [{"call_id": "b", "call": {"name": "wait", "arguments": {}}}],
        "receipts": [
            {
                "call_id": "c",
                "call": {"name": "probe", "arguments": {}},
                "value": None,
                "error": "DENIED",
            }
        ],
        "retained": [
            {
                "origin_revision": 1,
                "receipt": {
                    "call_id": "a",
                    "call": {"name": "get", "arguments": {"key": 1}},
                    "value": {"items": [2]},
                    "error": None,
                },
            }
        ],
    }
    data["retained"][0]["receipt"]["value"]["items"].clear()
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
        reuse=True,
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
    assert first[1]["content"] == (
        '{"amendments": [], "clarifications": [], "goal": "Ω", '
        '"pending": [], "receipts": []}'
    )
    base = revised[0]["content"]
    assert "\nTools\n[]\nThe optional retained list" in base
    assert base.endswith("\nApplication instructions\nKeep it short.")
    assert first[0]["content"].startswith(base)
    assert first[0]["content"].endswith(
        '\nAction\n{"description": "Approved delivery", "name": "send"}'
    )
    assert "Approved delivery" not in base + confirmed[0]["content"]
    assert "no longer callable" in confirmed[0]["content"]
    assert json.loads(confirmed[1]["content"])["write"] == {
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

    generate = JsonlProtocol().bind(chat, [], instructions="", reuse=False, write=None)
    stream = generate(INITIAL)
    assert await anext(stream) == ToolCall("get")
    await stream.aclose()
    assert closed
