"""Offline protocol streams with overlapping generations of read calls."""

import asyncio
import json
from dataclasses import asdict, replace
from itertools import pairwise

import pytest
from support.model_context import receipts, records
from support.model_responses import call, completed, done, message

from streampilot.agent import (
    Agent,
    JsonlProtocol,
    NativeProtocol,
    PendingRead,
    ReadTool,
    ToolCall,
    Turn,
    Wait,
)
from streampilot.agent.context import AppendContext

SLOW = PendingRead("m1.t2", ToolCall("slow"))
PARTIAL = Turn(1, "m2", 2, ("goal",), (), (), pending=(SLOW,))


@pytest.mark.parametrize("protocol", [JsonlProtocol(), NativeProtocol()])
@pytest.mark.parametrize("coalesce_ms", [0, 5])
async def test_partial_receipts_drive_a_chain_before_slow_read_returns(
    protocol,
    coalesce_ms,
):
    native = isinstance(protocol, NativeProtocol)
    started = asyncio.Event()
    release = asyncio.Event()
    prompts = []

    async def read(request):
        if request.name == "slow":
            started.set()
            await release.wait()
            return "last"
        if request.name == "fast":
            await started.wait()
            return {"key": "Ω"}
        if request.name == "dependent":
            return {"key": request.arguments["key"].lower()}
        return request.arguments["key"]

    async def model(request):
        content = request["input"][0]["content"] if native else request[1]["content"]
        prompts.append(content)
        seen = receipts(content)
        if len(seen) == 4:
            yield (
                completed(message("ok"))
                if native
                else '{"type":"TEXT","text":"ok"}\n{"type":"FINISH"}'
            )
            return
        if not seen:
            calls = [("fast", {}), ("slow", {})]
        elif len(seen) == 1:
            calls = [("dependent", seen[0]["value"])]
        elif len(seen) == 2:
            calls = [("followup", seen[1]["value"])]
        else:
            calls = [("wait_for_results", {})]

        items = []
        for index, (name, arguments) in enumerate(calls):
            if native:
                item = call(
                    "external_" + name, name=name, arguments=json.dumps(arguments)
                )
                items.append(item)
                yield done(item, index)
            elif name == "wait_for_results":
                yield '{"type":"WA'
                yield 'IT"}\n'
            else:
                yield (
                    json.dumps(
                        {"type": "TOOL_CALL", "name": name, "arguments": arguments}
                    )
                    + "\n"
                )
        if native:
            yield completed(*items)
        if len(seen) == 3:
            release.set()

    agent = Agent(
        model,
        {
            name: ReadTool(read, lambda *_: True)
            for name in ("fast", "slow", "dependent", "followup")
        },
        protocol=protocol,
        partial_reads=True,
        coalesce_ms=coalesce_ms,
        concurrency=2,
        verify=lambda turn, text: not turn.pending and text == "ok",
    )
    result = await agent.start("goal", timeout=2).result()
    assert result.reason == "VERIFIED"
    assert [(r.call_id, r.value) for r in result.receipts] == [
        ("m1.t1", {"key": "Ω"}),
        ("m2.t1", {"key": "ω"}),
        ("m3.t1", "ω"),
        ("m1.t2", "last"),
    ]
    assert records(prompts[0]) == [{"goal": "goal"}]
    # Each new receipt must be followed by the current snapshot, even if unchanged.
    for (before, after), receipt in zip(
        pairwise(prompts), result.receipts, strict=True
    ):
        assert after.startswith(before + "\n")
        pending = [] if receipt.call_id == SLOW.call_id else [asdict(SLOW)]
        assert records(after)[len(records(before)) :] == [
            {"receipt": asdict(receipt)},
            {"pending": pending},
        ]
    assert "external_" not in prompts[-1]


@pytest.mark.parametrize("protocol", [JsonlProtocol(), NativeProtocol()])
async def test_adaptive_turn_delivers_old_and_new_receipts_together(protocol):
    native = isinstance(protocol, NativeProtocol)
    b, received, c, started = (asyncio.Event() for _ in range(4))
    snapshots = []

    async def read(request):
        if request.name == "B":
            await b.wait()
        if request.name == "C":
            started.set()
            await c.wait()
        return request.name

    async def model(request):
        content = request["input"][0]["content"] if native else request[1]["content"]
        snapshots.append(records(content))
        if len(receipts(content)) == 3:
            yield (
                completed(message("ok"))
                if native
                else '{"type":"TEXT","text":"ok"}\n{"type":"FINISH"}'
            )
            return
        names = "C" if receipts(content) else "AB"
        if names == "C":
            b.set()
            await received.wait()
        items = []
        for i, name in enumerate(names):
            if native:
                item = call(name, name=name, arguments="{}")
                items.append(item)
                yield done(item, i)
            else:
                yield (
                    json.dumps({"type": "TOOL_CALL", "name": name, "arguments": {}})
                    + "\n"
                )
        if names == "C":
            await started.wait()
        if native:
            yield completed(*items)

    agent = Agent(
        model,
        dict.fromkeys("ABC", ReadTool(read, lambda *_: True)),
        protocol=protocol,
        partial_reads=True,
        coalesce_ms=1000,
        adaptive_coalesce=True,
        verify=lambda turn, text: not turn.pending and text == "ok",
    )
    async with agent.start("goal", timeout=2) as session:
        async for event in session.events():
            if event.kind == "tool.completed" and event.source == "m1.t2":
                received.set()
            if event.kind == "idle.start" and "coalesce" in event.detail.split(","):
                assert len(snapshots) == 2
                c.set()
        result = await session.result()
    assert result.reason == "VERIFIED"
    initial, partial, final = snapshots
    assert partial[: len(initial)] == initial and final[: len(partial)] == partial
    assert partial[-1]["pending"][0]["call_id"] == "m1.t2"
    assert final[-1] == {"pending": []}
    assert [r.value for r in result.receipts] == ["A", "B", "C"]


def test_amendment_clears_the_snapshot_and_replacement_drops_pending_history():
    history = AppendContext()
    first = history.append(PARTIAL)
    second = history.append(
        replace(
            PARTIAL, inference_id="m3", input_seq=3, progress={"lookup": "verified"}
        )
    )
    assert records(second) == [
        *records(first),
        {"progress": {"revision": 1, "tasks": {"lookup": "verified"}}},
        records(first)[-1],
    ]
    amended = replace(
        PARTIAL, revision=2, inference_id="m4", amendments=("edit",), pending=()
    )
    cleared = history.append(amended)
    assert records(cleared) == [
        *records(second),
        {"amendment": "edit"},
        {"pending": []},
    ]
    assert history.append(replace(amended, inference_id="m5")) == cleared
    history.append(replace(amended, pending=(PendingRead("m5.t1", ToolCall("x")),)))
    fresh = replace(PARTIAL, revision=3, messages=("new",), pending=())
    assert records(history.append(fresh)) == [{"goal": "new"}]


@pytest.mark.parametrize(
    "protocol", [JsonlProtocol(), NativeProtocol(finish_tool="submit")]
)
async def test_only_partial_turns_offer_wait_and_hide_the_approved_action(protocol):
    prompts = []
    native = isinstance(protocol, NativeProtocol)

    async def model(request):
        prompts.append(request)
        if len(prompts) == 2:
            if native:
                yield completed(call(name="wait_for_results", arguments="{}"))
            else:
                yield '{"type":"WAIT"}'
        elif native:
            yield completed()

    generate = protocol.bind(
        model,
        [],
        instructions="Be concise.",
        write={"name": "send", "description": "Deliver"},
    )
    empty = replace(PARTIAL, pending=())
    for turn, frames in ((empty, []), (PARTIAL, [Wait()]), (empty, [])):
        assert [p async for p in generate(turn)] == frames
    initial, pending, restored = prompts
    system = "instructions" if native else 0
    assert initial[system] == restored[system]
    assert "Deliver" in str(initial) and "Deliver" not in str(pending)
    rules = pending["instructions"] if native else pending[0]["content"]
    rules = " ".join(rules.split())
    assert "call_id" in rules and "Be concise." in rules
    assert "check each unfinished part of the goal" in rules
    assert "issue it now even if other reads are pending" in rules
    assert (
        "every remaining required read depends on a pending result or is already pending"
        in rules
    )
    assert "check each unfinished part" not in str(initial[system])
    if native:
        assert initial["tools"] == restored["tools"]
        assert [t["name"] for t in initial["tools"]] == ["ask_user", "submit", "send"]
        (wait,) = pending["tools"]
        assert wait["name"] == "wait_for_results"
        assert wait["parameters"] == {
            "type": "object",
            "properties": {},
            "additionalProperties": False,
        }
    else:
        assert "WAIT" not in initial[0]["content"]
        assert '{"type":"WAIT"}' in pending[0]["content"]


@pytest.mark.parametrize(
    "turn, frame",
    [
        (replace(PARTIAL, pending=()), '{"type":"WAIT"}'),
        (PARTIAL, '{"type":"WAIT","call_id":"m1.t2"}\n'),
    ],
)
async def test_jsonl_wait_is_valid_only_without_arguments_while_pending(turn, frame):
    async def model(messages):
        yield frame

    generate = JsonlProtocol().bind(model, [], instructions="", write=None)
    with pytest.raises(ValueError):
        await anext(generate(turn))


@pytest.mark.parametrize(
    "target, expected",
    [
        ("wait_for_results", ToolCall("wait_for_results")),
        ("wait_for_results_4", Wait()),
    ],
)
async def test_native_wait_does_not_shadow_read_write_or_control_names(
    target, expected
):
    async def model(request):
        name, wait = [t["name"] for t in request["tools"]]
        assert name == "wait_for_results" and wait == "wait_for_results_4"
        assert f'Before choosing "{wait}"' in request["instructions"]
        assert f'Call "{wait}" alone' in request["instructions"]
        yield completed(call(name=target, arguments="{}"))

    generate = NativeProtocol(question_tool="wait_for_results_2").bind(
        model,
        [
            {
                "name": "wait_for_results",
                "description": "",
                "parameters": None,
                "allow_repeated": False,
            }
        ],
        instructions="",
        write={"name": "wait_for_results_3", "description": ""},
    )
    assert [p async for p in generate(PARTIAL)] == [expected]


@pytest.mark.parametrize("case", ["arguments", "changed", "truncated", "mixed"])
async def test_native_wait_requires_an_empty_confirmed_standalone_call(case):
    async def model(request):
        item = call(name="wait_for_results", arguments="{}")
        if case == "arguments":
            yield completed(item | {"arguments": '{"extra":true}'})
            return
        yield done(item)
        if case == "changed":
            yield completed(item | {"call_id": "different"})
        elif case == "mixed":
            yield completed(item, call("b"))

    generate = NativeProtocol().bind(model, [], instructions="", write=None)
    with pytest.raises(ValueError):
        await anext(generate(PARTIAL))
