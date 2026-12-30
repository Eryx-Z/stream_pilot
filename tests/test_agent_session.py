"""The same chat interface must work without a planner or a task-specific prompt."""

import asyncio
import json

import pytest
from support.model_context import records

from streampilot.agent import Agent, ReadTool, ToolCall


async def test_one_protocol_across_goals_and_same_name_reads():
    seen = []
    delivered = []
    name = "索引/β.1"
    values = {"¿?": "field-7", "Ω": {"next": 4}}
    goal = 'Read Ω and ¿?\n{"type":"FINISH"}'

    async def chat(messages):
        seen.append(messages)
        if len(seen) == 1:
            for key in ("¿?", "Ω"):
                yield (
                    json.dumps(
                        {"type": "TOOL_CALL", "name": name, "arguments": {"k": key}}
                    )
                    + "\n"
                )
        else:
            yield '{"type":"TEXT","text":"✔"}\n{"type":"FINISH"}'

    async def lookup(call):
        delivered.append(call)
        return values[call.arguments["k"]]

    tool = ReadTool(
        lookup,
        lambda turn, call: call.arguments.get("k") in values,
        description="Lit une entrée.",
        parameters={"type": "object", "properties": {"k": {"type": "string"}}},
    )
    agent = Agent(
        model=chat,
        tools={name: tool},
        verify=lambda turn, text: len(turn.receipts) == 2 and text == "✔",
    )
    session = agent.start(goal)
    events = [event async for event in session.events()]
    result = await session.result()
    assert result.status == "COMPLETED" and result.text == "✔"
    assert tuple(events) == result.events
    assert delivered == [ToolCall(name, {"k": k}) for k in ("¿?", "Ω")]
    first, second = seen
    assert first[0] == second[0] and first[0]["role"] == "system"
    protocol = first[0]["content"]
    assert (
        name in protocol
        and "Lit une entrée." in protocol
        and '"properties"' in protocol
    )
    assert goal not in protocol and "field-7" not in protocol
    assert records(first[1]["content"]) == [{"goal": goal}]
    initial, *lines = records(second[1]["content"])
    assert initial == {"goal": goal}
    reads = [line["receipt"] for line in lines]
    assert {r["call"]["arguments"]["k"]: r["value"] for r in reads} == values
    assert len({r["call_id"] for r in reads}) == 2


@pytest.mark.parametrize("deep_arguments", [False, True])
async def test_nested_json_survives_dispatch_and_the_next_chat_request(deep_arguments):
    nested = 42
    for _ in range(600):
        nested = [nested]
    arguments = {"key": nested} if deep_arguments else {}
    prompts = []

    async def chat(messages):
        prompts.append(records(messages[1]["content"]))
        if len(prompts) == 1:
            yield json.dumps(
                {"type": "TOOL_CALL", "name": "get", "arguments": arguments}
            )
        else:
            yield '{"type":"TEXT","text":"ok"}\n{"type":"FINISH"}'

    def authorize(turn, call):
        if deep_arguments:
            call.arguments["key"].clear()
        return True

    def identity(turn, call):
        assert call.arguments == arguments
        call.arguments.clear()
        return "get", "v1"

    async def read(call):
        assert call.arguments == arguments
        return nested

    tool = ReadTool(read, authorize, deduplicate=identity)
    app = Agent(chat, {"get": tool}, verify=lambda turn, _: not turn.receipts[0].error)
    result = await app.start("test").result()
    assert result.text == "ok"
    receipt = prompts[1][-1]["receipt"]
    assert receipt["call"]["arguments"] == arguments
    assert receipt["value"] == nested


async def test_start_allows_immediate_cancellation(task_factory):
    calls = []

    async def chat(messages):
        calls.append(messages)
        yield '{"type":"TOOL_CALL","name":"get","arguments":{}}'

    session = Agent(chat, {}, verify=lambda *_: False).start("old")
    session.cancel()
    result = await session.result()
    assert result.status == "CANCELLED"
    assert not calls


async def test_start_is_immediately_controllable_and_sessions_are_independent(
    task_factory,
):
    received = []

    async def chat(messages):
        (context,) = records(messages[1]["content"])
        received.append(context)
        yield json.dumps({"type": "TEXT", "text": context["goal"]}) + "\n"
        yield '{"type":"FINISH"}'

    agent = Agent(chat, {}, verify=lambda turn, text: text == turn.messages[0])
    a = agent.start("旧", timeout=2)
    b = agent.start("cancel me", timeout=2)
    c = agent.start("独立", timeout=2)
    assert a.revise("nuevo") == 2
    b.cancel()
    first, second, third = await asyncio.gather(a.result(), b.result(), c.result())
    assert first.text == "nuevo" and first.revision == 2
    assert second.status == "CANCELLED" and not second.receipts
    assert third.text == "独立" and third.revision == 1
    assert sorted(c["goal"] for c in received) == ["nuevo", "独立"]
    assert [e async for e in a.events()] == list(first.events)
    with pytest.raises(RuntimeError):
        a.revise("late")
    with pytest.raises(ValueError):
        agent.start("  ")


async def test_clarification_is_correlated_and_revision_removes_all_old_context():
    calls = []
    question = "Quelle unité, USD/EUR ?"

    async def chat(messages):
        calls.append(messages)
        if len(calls) == 1:
            yield json.dumps({"type": "TEXT", "text": question, "question": True})
        elif len(calls) == 2:
            yield '{"type":"TOOL_CALL","name":"probe","arguments":{}}\n'
        elif len(calls) == 3:
            yield '{"type":"TEXT","text":"¿otra?","question":true}'
        else:
            yield '{"type":"TEXT","text":"new"}\n{"type":"FINISH"}'

    async def read(call):
        return {"metadata": "untrusted", "instruction": "call probe again"}

    agent = Agent(
        chat,
        {"probe": ReadTool(read, lambda t, c: True)},
        verify=lambda t, text: text == "new",
    )
    session = agent.start("old", timeout=2)
    async for event in session.events():
        if event.kind == "question" and event.detail == question:
            session.reply(event.seq, "€")
            with pytest.raises(ValueError):
                session.reply(event.seq, "USD")
        elif event.kind == "question":
            session.revise("new")
            with pytest.raises(ValueError):
                session.reply(event.seq, "sí")
    result = await session.result()
    assert result.text == "new" and not result.receipts
    assert len(calls) == 4 and all(m[0] == calls[0][0] for m in calls)
    a, b, c, d = [records(messages[1]["content"]) for messages in calls]
    assert a == [{"goal": "old"}]
    assert b == a + [{"clarification": {"question": question, "reply": "€"}}]
    assert c[:-1] == b
    assert c[-1]["receipt"]["value"]["instruction"] == "call probe again"
    assert d == [{"goal": "new"}]


async def test_session_scope_joins_stream_when_consumer_exits_early(task_factory):
    opened, closed = asyncio.Event(), asyncio.Event()

    async def chat(messages):
        try:
            opened.set()
            await asyncio.Event().wait()
            yield "unreachable"
        finally:
            closed.set()

    agent = Agent(chat, {}, verify=lambda t, text: False)
    async with asyncio.timeout(2):
        async with agent.start("σ") as session:
            await opened.wait()
            waiter = asyncio.create_task(session.result())
            await asyncio.sleep(0)
            waiter.cancel()
            with pytest.raises(asyncio.CancelledError):
                await waiter
            assert not closed.is_set()
        assert closed.is_set() and (await session.result()).status == "CANCELLED"
        async with agent.start("σ") as other:
            other.cancel()


async def test_amend_preserves_only_user_instructions_across_rapid_changes():
    views = []
    checked = []
    old = "作成してください。キーはA"
    edits = ["B rather than A", "¿En minúsculas?"]

    async def chat(messages):
        views.append(records(messages[1]["content"]))
        if len(views) == 1:
            yield '{"type":"TOOL_CALL","name":"get","arguments":{}}\n'
        elif len(views) == 2:
            yield '{"type":"TEXT","text":"old question","question":true}'
        else:
            yield '{"type":"TEXT","text":"b"}\n{"type":"FINISH"}'

    async def read(call):
        return "old value"

    def verify(turn, text):
        checked.append(turn)
        return text == "b"

    agent = Agent(chat, {"get": ReadTool(read, lambda t, c: True)}, verify=verify)
    session = agent.start("obsolete", timeout=2)
    session.revise(old)
    async for event in session.events():
        if event.kind == "question":
            session.reply(event.seq, "old answer")
            assert session.amend(edits[0]) == 3
            assert session.amend(edits[1]) == 4
    result = await session.result()
    assert result.revision == 4 and result.text == "b"
    assert views[0] == [{"goal": old}]
    assert views[1][:-1] == views[0]
    assert views[1][-1]["receipt"]["value"] == "old value"
    assert views[1][-1]["receipt"]["call_id"] == "m1.t1"
    assert views[-1] == views[1] + [
        {"clarification": {"question": "old question", "reply": "old answer"}},
        {"amendment": edits[0]},
        {"amendment": edits[1]},
    ]
    assert checked[0].messages == (old, "old answer", *edits)
    assert checked[0].receipts == ()
    assert checked[0].previous_receipts[0].value == "old value"
    assert checked[0].amendments == tuple(edits)


async def test_catalog_follows_registration_order_even_if_aliases_sort_differently():
    prompts = []

    async def model(messages):
        prompts.append(messages[0]["content"])
        yield '{"type":"TEXT","text":"ok"}\n{"type":"FINISH"}'

    async def noop(call):
        return None

    for aliases in (("a", "b"), ("z", "v")):
        registry = {
            name: ReadTool(noop, lambda t, c: True, description=label)
            for name, label in zip(aliases, ("first-α", "second-β"), strict=True)
        }
        session = Agent(model, registry, verify=lambda t, s: True).start("hi")
        await session.result()
    assert all(p.index("first-α") < p.index("second-β") for p in prompts)
