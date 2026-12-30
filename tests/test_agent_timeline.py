"""The offline viewer consumes only validated, redacted Agent traces."""

import json

import pytest
from support.model_context import records

from streampilot.agent import Agent, ReadTool, dump_trace
from streampilot.replay_view import render_agent


async def edited_trace(control):
    async def model(messages):
        lines = records(messages[1]["content"])
        if lines == [{"goal": "original"}]:
            yield '{"type":"TEXT","text":"Which?","question":true}'
        elif not any("receipt" in line for line in lines):
            yield '{"type":"TOOL_CALL","name":"read","arguments":{}}'
        else:
            yield '{"type":"TEXT","text":"ok"}\n{"type":"FINISH"}'

    async def read(call):
        return "ok"

    agent = Agent(
        model,
        {"read": ReadTool(read, lambda *_: True)},
        verify=lambda t, s: s == t.receipts[0].value,
    )
    async with agent.start("original", timeout=2) as session:
        async for event in session.events():
            if event.kind == "question":
                getattr(session, control)("new")
        result = await session.result()
    assert result.text == "ok" and result.revision == 2
    return dump_trace(result)


async def test_projection_preserves_time_sources_and_call_ids():
    left, right = await edited_trace("revise"), await edited_trace("amend")
    title = "</script><img src=x>"
    html = render_agent({title: {"a": left, "b": right.encode()}})
    assert title not in html and "<script src" not in html and "<link" not in html
    payload = json.loads(
        html.split('id="records" type="application/json">')[1].split("</script>")[0]
    )
    assert payload[0]["name"] == title
    for original, rendered in zip((left, right), payload[0]["runs"], strict=True):
        original = json.loads(original)
        assert rendered["events"] == original["events"]
        for span in rendered["spans"]:
            start = original["events"][span["start"] - 1]
            end = original["events"][span["end"] - 1]
            assert start["at_ns"] <= end["at_ns"]
            if start["kind"] == "tool.started":
                assert start["source"] == end["source"]
                assert end["kind"] in ("tool.completed", "tool.discarded")
    assert [
        sum(s["lane"] == "tool" for s in run["spans"]) for run in payload[0]["runs"]
    ] == [1, 1]


async def test_damaged_trace_and_empty_groups_are_rejected():
    trace = json.loads(await edited_trace("amend"))
    trace["events"].pop()
    for groups in ({}, {"a": {}}, {"a": {"b": json.dumps(trace)}}):
        with pytest.raises(ValueError):
            render_agent(groups)
