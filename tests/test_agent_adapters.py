"""Different providers drive the same session and runtime boundaries."""

import asyncio
import json
from unittest.mock import Mock

import pytest
from support.model_context import receipts, records
from support.model_responses import call, completed, done, message

from streampilot import ProposalProtocol
from streampilot.agent import (
    Agent,
    Finish,
    JsonlProtocol,
    Limits,
    ModelAdapter,
    NativeProtocol,
    ReadTool,
    SessionModel,
    Text,
    ToolCall,
    Turn,
    dump_trace,
    replay_trace,
)
from streampilot.reads import guarded_agent


async def test_session_model_binds_once_per_adapter_and_keeps_state_between_turns():
    bindings = []

    class StatefulModel(SessionModel):
        def __init__(self):
            self.goals = []

        def for_session(self):
            model = StatefulModel()
            bindings.append(model.goals)
            return model

        async def __call__(self, turn):
            self.goals.append(turn.messages[0])
            if not turn.receipts:
                yield ToolCall("read")
            else:
                yield Text(self.goals[0])
                yield Finish()

    async def read(call):
        return 42

    template = StatefulModel()
    agent = guarded_agent(
        template,
        {"read": ReadTool(read, lambda *_: True)},
        protocol=ProposalProtocol(),
        verify=lambda turn, text: text == turn.messages[0],
    )
    assert not bindings
    agent.adapter()  # A standalone binding for offline use.
    first, second = agent.start("one"), agent.start("two")
    results = await asyncio.gather(first.result(), second.result())
    assert [r.text for r in results] == ["one", "two"]
    assert bindings == [[], ["one", "one"], ["two", "two"]]
    assert template.goals == []


def test_plain_model_with_a_for_session_attribute_is_shared():
    model = Mock()
    agent = Agent(model, {}, protocol=ProposalProtocol(), verify=lambda *_: True)
    assert agent.adapter() is agent.adapter() is model
    model.for_session.assert_not_called()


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
def test_read_prompts_distinguish_same_turn_repeats_from_refreshes(protocol):
    model = Mock()
    instructions = "Read status again on the next turn if it is pending."
    agent = Agent(
        model,
        {
            "status": ReadTool(None, lambda *_: False),
            "measure": ReadTool(None, lambda *_: False, allow_repeated=True),
        },
        protocol=protocol,
        instructions=instructions,
        verify=lambda *_: True,
    )
    agent.adapter()(Turn(1, "m1", 1, ("goal",), (), ()))
    (request,) = model.call_args.args
    native = isinstance(protocol, NativeProtocol)
    prompt = request["instructions"] if native else request[0]["content"]
    assert "samples" not in prompt
    assert "same turn" in prompt and "allow_repeated" in prompt
    assert "later turns" in prompt and instructions in prompt
    if native:
        assert '["measure"]' in prompt
    else:
        tools = json.loads(prompt.split("\nTools\n")[1].splitlines()[0])
        assert {t["name"]: t["allow_repeated"] for t in tools} == {
            "status": False,
            "measure": True,
        }


@pytest.mark.parametrize("protocol", [JsonlProtocol(), NativeProtocol()])
async def test_execution_preserves_key_order_inside_tool_arguments(protocol):
    arguments = {"items": [{"z": 1, "a": 2}]}

    async def model(request):
        native = isinstance(protocol, NativeProtocol)
        item = request["input"][0] if native else request[1]
        if receipts(item["content"]):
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


async def test_both_protocols_stream_concurrent_reads_then_send_the_same_context():
    async def exercise(protocol):
        prompts = []
        fast = asyncio.Event()
        slow = asyncio.Event()

        async def read(request):
            key = request.arguments["key"]
            if key == "slow":
                slow.set()
                await fast.wait()
            else:
                await slow.wait()
                fast.set()
            return key

        async def model(request):
            native = isinstance(protocol, NativeProtocol)
            content = (
                request["input"][0]["content"] if native else request[1]["content"]
            )
            prompts.append(content)
            if receipts(content):
                yield (
                    completed(message("ok"))
                    if native
                    else ('{"type":"TEXT","text":"ok"}\n{"type":"FINISH"}')
                )
                return
            items = []
            for index, key in enumerate(("slow", "fast")):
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
            await fast.wait()
            if native:
                yield completed(*items)

        agent = Agent(
            model,
            {"lookup": ReadTool(read, lambda *_: True)},
            verify=lambda t, text: text == "ok" and len(t.receipts) == 2,
            protocol=protocol,
            concurrency=2,
            limits=Limits(max_requests=2),
        )
        result = await agent.start("goal", timeout=2).result()
        assert result.text == "ok" and len(prompts) == 2
        goal, fast_read, slow_read = records(prompts[1])
        assert goal == {"goal": "goal"}
        assert [line["receipt"]["call_id"] for line in (fast_read, slow_read)] == [
            "m1.t2",
            "m1.t1",
        ]
        trace = [(e.kind, e.source, e.detail) for e in replay_trace(dump_trace(result))]
        return prompts, result.receipts, trace

    assert await exercise(JsonlProtocol()) == await exercise(NativeProtocol())


@pytest.mark.parametrize("phase", [None, "commentary"])
async def test_native_read_preface_is_private_and_does_not_delay_dispatch(phase):
    started = asyncio.Event()
    prompts = []

    async def read(request):
        started.set()
        return request.arguments["key"]

    async def model(request):
        prompts.append(request["input"][0]["content"])
        if len(prompts) == 1:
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
    assert result.text == "answer" and len(prompts) == 2
    assert "private preface" not in str(prompts) + dump_trace(result)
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
    (receipt,) = receipts(item["content"])
    assert receipt["error"] == "DENIED" and receipt["call_id"] == "m1.t1"
    assert "fc_a" not in str(request)


async def test_native_question_is_a_control_and_reply_is_in_the_next_prompt():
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
    assert records(seen[1]["input"][0]["content"]) == [
        {"goal": "pick"},
        {"clarification": {"question": "Which one?", "reply": "B"}},
    ]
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
        (goal,) = records(request["input"][0]["content"])
        goals.append(goal["goal"])
        if goal["goal"] == "old":
            try:
                yield done(message("old answer"))
                started.set()
                await asyncio.Event().wait()
            finally:
                closed.set()
        else:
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
        views.append(records(request["input"][0]["content"]))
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
    assert views[0] == [{"goal": "goal"}, {"amendment": "week"}]
    assert views[1][:-1] == views[0]
    assert views[1][-1]["receipt"]["call_id"] == "m1.t1"
    assert views[-1] == views[1] + [
        {
            "clarification": {
                "question": "Which day?",
                "reply": "Monday",
                "after_amendments": 1,
            }
        },
        {"amendment": "only morning"},
    ]
    replay_trace(dump_trace(result))
