"""Different providers drive the same session and runtime boundaries."""

import asyncio
import json

import pytest
from test_agent_responses import call, completed, done, message

from streampilot.agent import (
    Agent,
    Finish,
    JsonlProtocol,
    Limits,
    ModelAdapter,
    NativeProtocol,
    ReadTool,
    Text,
    ToolCall,
    dump_trace,
    replay_trace,
)


async def test_adapter_receives_only_declarations_and_binds_once_per_session():
    configs = []

    class CustomProtocol:
        def bind(self, model, tools, *, instructions, write) -> ModelAdapter:
            configs.append((tools, instructions, write))
            # Local state belongs to one goal and cannot leak into another session.
            count = 0

            async def generate(turn):
                nonlocal count
                count += 1
                if count == 1:
                    yield ToolCall(tools[0]["name"], {"query": turn.messages[0]})
                else:
                    yield Text(model(turn.receipts[0].value))
                    yield Finish()

            return generate

    async def run(call):
        return call.arguments["query"]

    schema = {"type": "object", "properties": {"query": {"type": "string"}}}
    agent = Agent(
        str.upper,
        {"search": ReadTool(run, lambda *_: True, parameters=schema)},
        protocol=CustomProtocol(),
        instructions="Capitalize",
        verify=lambda t, text: text == t.messages[0].upper(),
    )
    schema["properties"].clear()
    first, second = agent.start("one"), agent.start("two")
    results = await asyncio.gather(first.result(), second.result())
    assert [r.text for r in results] == ["ONE", "TWO"]
    assert len(configs) == 2
    for tools, instructions, write in configs:
        assert set(tools[0]) == {"name", "description", "parameters", "allow_repeated"}
        assert tools[0]["parameters"]["properties"] == {"query": {"type": "string"}}
        assert (instructions, write) == ("Capitalize", None)
    assert configs[0][0] is not configs[1][0]


@pytest.mark.parametrize("protocol", [JsonlProtocol(), NativeProtocol()])
async def test_execution_preserves_key_order_inside_tool_arguments(protocol):
    arguments = {"items": [{"z": 1, "a": 2}]}

    async def model(request):
        native = isinstance(protocol, NativeProtocol)
        state = json.loads(
            request["input"][0]["content"] if native else request[1]["content"]
        )
        if state["receipts"]:
            yield (
                completed(message("ok"))
                if native
                else '{"type":"TEXT","text":"ok"}\n{"type":"FINISH"}'
            )
        elif native:
            yield completed(call(arguments=json.dumps(arguments)))
        else:
            yield json.dumps(
                {"type": "TOOL_CALL", "name": "lookup", "arguments": arguments}
            )

    async def read(proposal):
        return list(proposal.arguments["items"][0])

    agent = Agent(
        model,
        {"lookup": ReadTool(read, lambda *_: True)},
        protocol=protocol,
        verify=lambda turn, text: turn.receipts[0].value == ["z", "a"],
    )
    result = await agent.start("List the fields in the given order").result()
    assert result.receipts[0].value == ["z", "a"]
    assert result.reason == "VERIFIED"


async def test_same_snapshots_dispatch_and_partial_wakeup_on_both_protocols():
    async def exercise(protocol):
        snapshots = []
        fast = asyncio.Event()
        release = asyncio.Event()

        async def read(request):
            key = request.arguments["key"]
            if key == "slow":
                await release.wait()
            elif key == "fast":
                fast.set()
                return "next"
            else:
                assert key == "next"
                release.set()
            return key

        async def model(request):
            native = isinstance(protocol, NativeProtocol)
            content = (
                request["input"][0]["content"] if native else request[1]["content"]
            )
            snapshots.append(content)
            state = json.loads(content)
            if not state["receipts"]:
                keys = ["slow", "fast"]
            elif state["pending"]:
                keys = [state["receipts"][0]["value"]]
            else:
                yield (
                    completed(message("ok"))
                    if native
                    else ('{"type":"TEXT","text":"ok"}\n{"type":"FINISH"}')
                )
                return
            items = []
            for index, key in enumerate(keys):
                arguments = {"key": key}
                if native:
                    item = call("external_" + key, arguments=json.dumps(arguments))
                    items.append(item)
                    yield done(item, index)
                else:
                    yield (
                        json.dumps(
                            {
                                "type": "TOOL_CALL",
                                "name": "lookup",
                                "arguments": arguments,
                            }
                        )
                        + "\n"
                    )
            # End each stream only once its dependent work has actually started.
            await (fast if len(snapshots) == 1 else release).wait()
            if native:
                yield completed(*items)

        agent = Agent(
            model,
            {"lookup": ReadTool(read, lambda *_: True)},
            verify=lambda t, text: text == "ok" and len(t.receipts) == 3,
            protocol=protocol,
            concurrency=2,
            wake_on_partial=True,
            limits=Limits(max_requests=3),
        )
        result = await agent.start("goal", timeout=2).result()
        assert result.text == "ok" and len(snapshots) == 3
        partial = json.loads(snapshots[1])
        assert [p["call_id"] for p in partial["pending"]] == ["m1.t1"]
        assert [r["call_id"] for r in partial["receipts"]] == ["m1.t2"]
        trace = [(e.kind, e.source, e.detail) for e in replay_trace(dump_trace(result))]
        return snapshots, result.receipts, trace

    assert await exercise(JsonlProtocol()) == await exercise(NativeProtocol())


@pytest.mark.parametrize("phase", [None, "commentary"])
async def test_native_read_preface_is_private_and_does_not_delay_dispatch(phase):
    started = asyncio.Event()
    snapshots = []

    async def read(request):
        started.set()
        return request.arguments["key"]

    async def model(request):
        snapshots.append(request["input"][0]["content"])
        if len(snapshots) == 1:
            note = message("private preface", phase=phase)
            yield done(note)
            yield done(call(), 1)
            await started.wait()
            yield completed(note, call())
        else:
            yield completed(message("answer"))

    worker = Agent(
        model,
        {"lookup": ReadTool(read, lambda *_: True)},
        protocol=NativeProtocol(),
        verify=lambda turn, text: text == "answer" and turn.receipts[0].value == "Ω",
    )
    result = await worker.start("goal", timeout=2).result()
    assert result.text == "answer" and len(snapshots) == 2
    assert "private preface" not in str(snapshots) + dump_trace(result)
    assert [r.call_id for r in result.receipts] == ["m1.t1"]


@pytest.mark.parametrize("preface", [False, True])
async def test_native_request_is_detached_and_runtime_still_checks_permissions(preface):
    seen = []
    executed = []

    async def read(request):
        executed.append(request)

    async def model(request):
        seen.append(request)
        if len(seen) == 1:
            request["tools"][0]["parameters"].clear()
            yield (
                completed(message("checking"), call()) if preface else completed(call())
            )
        else:
            yield completed(message("unavailable"))

    schema = {"type": "object", "properties": {"key": {"enum": ["Ω", "ß"]}}}
    tool = ReadTool(
        read,
        lambda *_: False,
        description="Look up keys",
        parameters=schema,
        allow_repeated=True,
    )
    agent = Agent(
        model,
        {"lookup": tool},
        instructions="Be concise.",
        protocol=NativeProtocol(question_tool=None),
        verify=lambda t, text: (
            text == "unavailable" and t.receipts[0].error == "DENIED"
        ),
    )
    result = await agent.start("look up").result()
    assert result.status == "COMPLETED" and not executed
    request = seen[1]
    assert set(request) == {"input", "instructions", "tools", "parallel_tool_calls"}
    assert request["parallel_tool_calls"] is True
    assert (
        "Be concise." in request["instructions"] and "lookup" in request["instructions"]
    )
    assert "TOOL_CALL" not in request["instructions"]
    assert "Ω" in str(schema) and request["tools"] == [
        {
            "type": "function",
            "name": "lookup",
            "description": "Look up keys",
            "strict": False,
            "parameters": schema,
        }
    ]
    (item,) = request["input"]
    assert item["role"] == "user"
    (receipt,) = json.loads(item["content"])["receipts"]
    assert receipt["error"] == "DENIED" and receipt["call_id"] == "m1.t1"
    assert "fc_a" not in str(request)


async def test_native_question_is_a_control_and_reply_is_in_the_next_snapshot():
    seen = []

    async def model(request):
        seen.append(request)
        if len(seen) == 1:
            yield completed(call(name="ask_user", arguments='{"text":"Which one?"}'))
        else:
            yield completed(message("B"))

    agent = Agent(
        model, {}, protocol=NativeProtocol(), verify=lambda _, text: text == "B"
    )
    async with agent.start("pick", timeout=2) as session:
        async for event in session.events():
            if event.kind == "question":
                session.reply(event.seq, "B")
        result = await session.result()
    assert result.text == "B" and not result.receipts
    assert seen[0]["tools"][0]["name"] == "ask_user"
    state = json.loads(seen[1]["input"][0]["content"])
    assert state["clarifications"] == [{"question": "Which one?", "reply": "B"}]
    assert not any(e.kind.startswith("tool.") for e in result.events)


async def test_empty_native_output_without_a_wakeup_source_stops_once():
    async def model(request):
        yield completed()

    agent = Agent(model, {}, protocol=NativeProtocol(), verify=lambda *_: True)
    result = await agent.start("no work", timeout=1).result()
    assert result.status == "BLOCKED" and result.reason == "NO_PROGRESS"
    assert sum(e.kind == "inference.started" for e in result.events) == 1


@pytest.mark.parametrize("approved", [True, False])
async def test_native_explicit_finish_is_verified_only_after_clean_end(approved):
    seen = []
    closed = False

    async def model(request):
        nonlocal closed
        assert [t["name"] for t in request["tools"]] == ["ask_user", "submit"]
        assert request["tools"][-1]["parameters"]["required"] == ["text"]
        item = call(name="submit", arguments='{"text":"arbitrary answer"}')
        yield done(item)
        yield completed(item)
        closed = True

    def verify(turn, text):
        seen.append((closed, text))
        return approved

    agent = Agent(
        model, {}, protocol=NativeProtocol(finish_tool="submit"), verify=verify
    )
    result = await agent.start("goal", timeout=2).result()
    assert seen == [(True, "arbitrary answer")]
    assert result.reason == ("VERIFIED" if approved else "FINISH_REJECTED")
    assert result.text == ("arbitrary answer" if approved else None)
    assert not any(e.kind.startswith("tool.") for e in replay_trace(dump_trace(result)))


@pytest.mark.parametrize("other", ["question", "read"])
def test_finish_name_cannot_shadow_other_tools(other):
    protocol = NativeProtocol(
        finish_tool="submit", question_tool="submit" if other == "question" else None
    )
    tools = {"submit": ReadTool(None, lambda *_: False)} if other == "read" else {}
    with pytest.raises(ValueError, match="submit"):
        Agent(None, tools, protocol=protocol, verify=lambda *_: True).adapter()


async def test_explicit_finish_cannot_publish_while_a_read_is_pending():
    release = asyncio.Event()
    verified = []

    async def read(request):
        if request.arguments["key"] == "slow":
            await release.wait()
        return request.arguments["key"]

    async def model(request):
        state = json.loads(request["input"][0]["content"])
        if not state["receipts"]:
            yield completed(call(), call("b", arguments='{"key":"slow"}'))
        elif state["pending"]:
            yield completed(call(name="submit", arguments='{"text":"early"}'))
            release.set()
        else:
            yield completed(call(name="submit", arguments='{"text":"ready"}'))

    def verify(turn, text):
        verified.append((text, len(turn.receipts)))
        return True

    worker = Agent(
        model,
        {"lookup": ReadTool(read, lambda *_: True)},
        protocol=NativeProtocol(finish_tool="submit"),
        verify=verify,
        wake_on_partial=True,
    )
    result = await worker.start("goal", timeout=2).result()
    assert result.text == "ready" and verified == [("ready", 2)]
    assert any(e.kind == "finish.stale" for e in replay_trace(dump_trace(result)))


def test_question_name_cannot_shadow_a_read():
    agent = Agent(
        None,
        {"ask_user": ReadTool(None, lambda *_: False)},
        protocol=NativeProtocol(),
        verify=lambda *_: True,
    )
    with pytest.raises(ValueError, match="ask_user"):
        agent.adapter()


async def test_revise_closes_the_old_native_stream_and_drops_all_old_items():
    started = asyncio.Event()
    closed = asyncio.Event()
    goals = []

    async def model(request):
        state = json.loads(request["input"][0]["content"])
        goals.append(state["goal"])
        if state["goal"] == "old":
            try:
                yield done(message("old answer"))
                started.set()
                await asyncio.Event().wait()
            finally:
                closed.set()
        else:
            assert not state["pending"] and not state["receipts"]
            yield completed(message("new answer"))

    agent = Agent(model, {}, protocol=NativeProtocol(), verify=lambda *_: True)
    async with agent.start("old", timeout=2) as session:
        await asyncio.wait_for(started.wait(), 1)
        session.revise("new")
        result = await session.result()
    assert goals == ["old", "new"] and closed.is_set()
    assert result.revision == 2 and result.text == "new answer"
    assert "old answer" not in dump_trace(result)


async def test_native_amendment_keeps_answered_questions_and_previous_receipts():
    views = []

    async def model(request):
        views.append(json.loads(request["input"][0]["content"]))
        if len(views) == 1:
            yield completed(call())
        elif len(views) == 2:
            yield completed(call(name="ask_user", arguments='{"text":"Which day?"}'))
        else:
            yield completed(message("ok"))

    async def read(proposal):
        return proposal.arguments["key"]

    worker = Agent(
        model,
        {"lookup": ReadTool(read, lambda *_: True)},
        protocol=NativeProtocol(),
        verify=lambda turn, _: (
            turn.messages == ("goal", "week", "Monday", "only morning")
            and not turn.receipts
            and turn.previous_receipts[0].value == "Ω"
        ),
    )
    async with worker.start("goal", timeout=2) as session:
        session.amend("week")
        async for event in session.events():
            if event.kind == "question":
                session.reply(event.seq, "Monday")
                session.amend("only morning")
        result = await session.result()
    assert result.text == "ok" and len(views) == 3
    assert views[-1]["receipts"] == views[1]["receipts"]
    assert views[-1]["previous_call_ids"] == ["m1.t1"]
    assert views[-1]["clarifications"] == [
        {"question": "Which day?", "reply": "Monday", "after_amendments": 1}
    ]
    replay_trace(dump_trace(result))
