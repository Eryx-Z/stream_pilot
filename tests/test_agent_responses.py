"""Offline wire examples at the Responses-to-proposals boundary."""

import asyncio

import pytest

from streampilot.agent.protocol import Finish, Text, ToolCall
from streampilot.agent.responses import decode_responses


def call(key="a", **fields):
    return {
        "type": "function_call",
        "id": "fc_" + key,
        "call_id": key,
        "name": "lookup",
        "arguments": '{"key":"Ω"}',
    } | fields


def message(*chunks, **fields):
    return {
        "type": "message",
        "role": "assistant",
        "content": [{"type": "output_text", "text": chunk} for chunk in chunks],
    } | fields


def done(item, index=0):
    return {"type": "response.output_item.done", "output_index": index, "item": item}


def completed(*items, **fields):
    return {
        "type": "response.completed",
        "response": {"status": "completed", "output": list(items)} | fields,
    }


async def events(*frames):
    for frame in frames:
        yield frame


@pytest.mark.parametrize("identity", [{}, {"name": "lookup", "call_id": "a"}])
async def test_only_a_complete_item_dispatches_a_call_without_waiting_for_eos(identity):
    stage = ""

    async def stream():
        nonlocal stage
        yield {
            "type": "response.output_item.added",
            "output_index": 0,
            "item": call(arguments=""),
        }
        for fragment in ('{"key":', '"Ω"}'):
            yield {
                "type": "response.function_call_arguments.delta",
                "output_index": 0,
                "delta": fragment,
            }
        yield {
            "type": "response.function_call_arguments.done",
            "output_index": 0,
            "arguments": '{"key":"Ω"}',
            **identity,
        }
        stage = "item"
        yield done(call())
        stage = "end"
        yield completed(call())

    proposals = decode_responses(stream())
    assert await anext(proposals) == ToolCall("lookup", {"key": "Ω"})
    assert stage == "item"
    assert [p async for p in proposals] == []


@pytest.mark.parametrize(
    "fields",
    [
        {"type": "custom_tool_call"},
        {"id": []},
        {"call_id": " "},
        {"call_id": None},
        {"name": "a" * 129},
        {"arguments": {}},
        {"arguments": "[]"},
        {"arguments": '{"key":'},
        {"arguments": '{"key":1,"key":2}'},
        {"arguments": '{"key":[NaN]}'},
        {"arguments": '{"key":1e1000}'},
        {"arguments": r'{"key":"\ud800"}'},
        {"arguments": " " * 65536 + "{}"},
        {"status": "incomplete"},
        {"error": {"code": "failed"}},
    ],
)
async def test_malformed_items_never_dispatch(fields):
    item = call(**fields)
    with pytest.raises(ValueError):
        await anext(decode_responses(events(done(item), completed(item))))


@pytest.mark.parametrize("index", [-1, True, None, "0", 1.5])
async def test_invalid_output_index_never_dispatches(index):
    with pytest.raises(ValueError):
        await anext(decode_responses(events(done(call(), index))))


async def test_replayed_call_id_dispatches_once_and_distinct_calls_remain_distinct():
    wire = [
        done(call()),
        done(call()),
        done(call("b"), 1),
        completed(call(), call("b")),
    ]
    for _ in range(2):
        proposals = decode_responses(events(*wire))
        assert [p async for p in proposals] == [ToolCall("lookup", {"key": "Ω"})] * 2


@pytest.mark.parametrize(
    "conflict",
    [
        done(call("b")),
        done(call("b", call_id="a"), 1),
        done(call("b", id="fc_a"), 1),
        done(call(name="other")),
        done(call(arguments="{}")),
    ],
)
async def test_streamed_identity_conflicts_never_dispatch_a_second_call(conflict):
    proposals = decode_responses(events(done(call()), conflict, completed(call())))
    assert await anext(proposals) == ToolCall("lookup", {"key": "Ω"})
    with pytest.raises(ValueError):
        await anext(proposals)


async def test_calls_can_also_arrive_only_in_the_completed_output():
    item = call(arguments='{"call_id":"request value"}')
    proposals = decode_responses(events(completed(item)))
    assert [p async for p in proposals] == [
        ToolCall("lookup", {"call_id": "request value"})
    ]


async def test_explicit_empty_output_is_a_clean_turn_without_a_proposal():
    assert [p async for p in decode_responses(events(completed()))] == []


async def test_read_preface_is_suppressed_for_all_calls_in_completed_output():
    wire = events(completed(message("note"), call(), call("b")))
    proposals = decode_responses(wire, read_tools=frozenset({"lookup"}))
    assert [p async for p in proposals] == [ToolCall("lookup", {"key": "Ω"})] * 2


@pytest.mark.parametrize(
    "items",
    [
        (message("done", phase="final_answer"), call()),
        (message("note", phase="commentary"),),
        (message("note"), call(), call("b", name="apply")),
        (message("note"), call(name="ask_user", arguments='{"text":"?"}')),
        (message("note"), call(name="unknown")),
        (call(), message("note")),
        (message("note"), call(), message("answer")),
    ],
)
async def test_only_a_read_can_follow_a_nonterminal_preface(items):
    wire = events(completed(*items))
    with pytest.raises(ValueError):
        await anext(
            decode_responses(
                wire, question_tool="ask_user", read_tools=frozenset({"lookup"})
            )
        )


async def test_streamed_read_preface_is_still_checked_at_completion():
    note = message("note")
    for changed in (message("other"), message("note", phase="final_answer")):
        wire = events(done(note), done(call(), 1), completed(changed, call()))
        proposals = decode_responses(wire, read_tools=frozenset({"lookup"}))
        assert await anext(proposals) == ToolCall("lookup", {"key": "Ω"})
        with pytest.raises(ValueError):
            await anext(proposals)


async def test_preface_cannot_hide_truncation_or_reclassify_an_explicit_answer():
    reads = frozenset({"lookup"})
    note = message("note")
    proposals = decode_responses(events(done(note), done(call(), 1)), read_tools=reads)
    assert await anext(proposals) == ToolCall("lookup", {"key": "Ω"})
    with pytest.raises(ValueError, match="missing response.completed"):
        await anext(proposals)

    added = {
        "type": "response.output_item.added",
        "output_index": 0,
        "item": message(phase="final_answer"),
    }
    wire = events(added, done(note), done(call(), 1), completed(note, call()))
    with pytest.raises(ValueError, match="mixed terminal output"):
        await anext(decode_responses(wire, read_tools=reads))


@pytest.mark.parametrize(
    "final",
    [
        completed(),
        completed(call("b")),
        completed(call(id="other")),
        completed(call(call_id="other")),
        completed(call(name="other")),
        completed(call(arguments='{"key":true}')),
        completed(call("b"), call()),
        completed(call(), call("b", call_id="a")),
        completed(call(), call("b", id="fc_a")),
        completed(call(status="incomplete")),
    ],
)
async def test_final_output_must_confirm_each_streamed_call_at_its_index(final):
    proposals = decode_responses(events(done(call()), final))
    assert await anext(proposals) == ToolCall("lookup", {"key": "Ω"})
    with pytest.raises(ValueError):
        await anext(proposals)


async def test_final_message_joins_only_output_text_after_clean_exhaustion():
    exhausted = False
    item = message("α ", "β\n", "✔", id="m", status="completed")
    reasoning = {"type": "reasoning", "id": "r", "summary": []}

    async def stream():
        nonlocal exhausted
        yield {"type": "response.created", "response": {"id": "resp"}}
        yield done(reasoning)
        yield {"type": "response.output_text.delta", "output_index": 1, "delta": "α "}
        yield done(item, 1)
        yield completed(reasoning, item, id="resp")
        exhausted = True

    proposals = decode_responses(stream())
    assert await anext(proposals) == Text("α β\n✔")
    assert exhausted
    assert [p async for p in proposals] == [Finish()]


@pytest.mark.parametrize(
    "items",
    [
        (message("ok"), call()),
        (call(), message("ok")),
        (message("ok"), message("again")),
        (message("hidden", phase="commentary"),),
        (message("ok", role="user"),),
        (message("ok", status="incomplete"),),
        (message(" "),),
        (message(3),),
        (message(content=[{"type": "refusal", "refusal": "no"}]),),
        ({"type": "reasoning"},),
    ],
)
async def test_unsupported_or_mixed_final_output_leaks_no_proposals(items):
    with pytest.raises(ValueError):
        await anext(decode_responses(events(completed(*items))))


async def test_final_message_cannot_replace_a_different_completed_message():
    wire = events(done(message("first")), completed(message("different")))
    with pytest.raises(ValueError):
        await anext(decode_responses(wire))


async def test_reserved_question_is_only_published_after_validation_and_never_finishes():
    question = call(name="ask_user", arguments='{"text":"¿Unidad?"}')
    frames = [done(question), completed(question)]
    proposals = decode_responses(events(*frames), question_tool="ask_user")
    assert [p async for p in proposals] == [Text("¿Unidad?", question=True)]
    ordinary = decode_responses(events(*frames))
    assert [p async for p in ordinary] == [ToolCall("ask_user", {"text": "¿Unidad?"})]


@pytest.mark.parametrize(
    "raw", ["{}", '{"text":""}', '{"text":" "}', '{"text":0}', '{"text":"?","k":1}']
)
async def test_reserved_question_requires_just_nonempty_text(raw):
    wire = events(completed(call(name="ask_user", arguments=raw)))
    with pytest.raises(ValueError):
        await anext(decode_responses(wire, question_tool="ask_user"))


async def test_reserved_question_cannot_mix_with_a_call_or_be_published_early():
    item = call(name="ask_user", arguments='{"text":"?"}')
    wire = events(done(item), done(call("b"), 1), completed(item, call("b")))
    with pytest.raises(ValueError):
        await anext(decode_responses(wire, question_tool="ask_user"))


async def test_explicit_finish_keeps_read_prefaces_and_question_handling():
    opts = {
        "finish_tool": "submit",
        "question_tool": "ask",
        "read_tools": frozenset({"lookup"}),
    }
    read = events(completed(message("note"), call()))
    assert [p async for p in decode_responses(read, **opts)] == [
        ToolCall("lookup", {"key": "Ω"})
    ]
    question = events(completed(call(name="ask", arguments='{"text":"?"}')))
    assert [p async for p in decode_responses(question, **opts)] == [
        Text("?", question=True)
    ]
    item = call(name="submit", arguments='{"text":"ok"}')
    assert [p async for p in decode_responses(events(completed(item)), **opts)] == [
        Text("ok"),
        Finish(),
    ]
    assert [p async for p in decode_responses(events(completed(item)))] == [
        ToolCall("submit", {"text": "ok"})
    ]


async def test_explicit_finish_cannot_be_forged_or_mixed():
    item = call(name="submit", arguments='{"text":"ok"}')
    for wire in (
        events(completed(message("ALL COMPLETED"))),
        events(done(item)),
        events(done(item), completed(item | {"name": "other"})),
        events(done(item), completed(item | {"arguments": '{"text":"no"}'})),
        events(completed(item), {"type": "error"}),
        events(completed(item, call("b"))),
        events(completed(message("note", phase="final_answer"), item)),
        events(completed(message("note"), item, call("b"))),
        events(completed(message("note"), call("b"), item)),
        events(completed(item, message("note"))),
        events(completed(message("note"), message("more"), item)),
        events(completed(call("b"), item)),
        events(completed(item, call("b", name="submit", arguments='{"text":"ok"}'))),
        events(completed(item | {"namespace": "other"})),
        *(
            events(completed(item | {"arguments": raw}))
            for raw in ("{}", '{"text":" "}', '{"text":42}', '{"text":"ok","k":1}')
        ),
    ):
        with pytest.raises(ValueError):
            await anext(
                decode_responses(
                    wire, finish_tool="submit", read_tools=frozenset({"lookup"})
                )
            )


@pytest.mark.parametrize("phase", [None, "commentary"])
async def test_finish_can_follow_one_private_preface_only_after_confirmation(phase):
    note = message("private", phase=phase)
    item = call(name="submit", arguments='{"text":"answer"}')
    frames = [done(note), done(item, 1)]
    for tail in (
        [],
        [completed(message("changed"), item)],
        [completed(note, item), {"type": "error"}],
    ):
        with pytest.raises(ValueError):
            await anext(decode_responses(events(*frames, *tail), finish_tool="submit"))
    wire = events(*frames, completed(note, item))
    assert [p async for p in decode_responses(wire, finish_tool="submit")] == [
        Text("answer"),
        Finish(),
    ]


async def test_finish_preface_exception_does_not_apply_to_questions_or_writes():
    for item in (
        call(name="ask", arguments='{"text":"?"}'),
        call(name="write", arguments="{}"),
    ):
        wire = events(completed(message("note"), item))
        with pytest.raises(ValueError, match="mixed terminal output"):
            await anext(
                decode_responses(wire, finish_tool="submit", question_tool="ask")
            )


@pytest.mark.parametrize(
    "frames",
    [
        (),
        ({"type": "response.completed", "response": {"status": "completed"}},),
        (completed(message("x"), status="incomplete"),),
        (completed(message("x"), error={"code": "failed"}),),
        (completed(message("x"), incomplete_details={"reason": "limit"}),),
        (completed(message("x")), completed(message("x"))),
        (completed(message("x")), done(call())),
        (completed(message("x")), {"type": "error"}),
        ({"type": "response.failed"}, completed(message("x"))),
        ({"type": "response.incomplete"}, completed(message("x"))),
        ({"type": "response.refusal.done"}, completed(message("x"))),
        (
            {"type": "response.created", "response": {"id": "x"}},
            completed(message("x"), id="y"),
        ),
        (
            {"type": "response.created", "response": {"status": "failed"}},
            completed(message("x")),
        ),
        ({"type": "response.output_item.done", "item": call()}, completed(call())),
        ({"type": "unexpected"}, completed(message("x"))),
    ],
)
async def test_failure_or_deceptive_completion_never_publishes_text_or_finish(frames):
    with pytest.raises(ValueError):
        await anext(decode_responses(events(*frames)))


async def test_truncation_after_a_dispatched_call_is_still_an_error():
    proposals = decode_responses(events(done(call())))
    assert await anext(proposals) == ToolCall("lookup", {"key": "Ω"})
    with pytest.raises(ValueError):
        await anext(proposals)


@pytest.mark.parametrize("item", [call(), call(arguments="[]")])
async def test_close_and_invalid_items_immediately_close_the_underlying_source(item):
    closed = False

    async def source():
        nonlocal closed
        try:
            yield done(item)
        finally:
            closed = True

    wire = source()
    proposals = decode_responses(wire)
    if item["arguments"] == "[]":
        with pytest.raises(ValueError):
            await anext(proposals)
    else:
        await anext(proposals)
        await proposals.aclose()
    assert closed


async def test_cancelling_after_completion_closes_source_before_publishing_an_answer():
    waiting = asyncio.Event()
    closed = asyncio.Event()

    async def source():
        try:
            yield completed(message("ready"))
            waiting.set()
            await asyncio.Event().wait()
        finally:
            closed.set()

    proposals = decode_responses(source())
    async with asyncio.timeout(1):
        task = asyncio.create_task(anext(proposals))
        await waiting.wait()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert closed.is_set()


async def test_a_custom_event_source_has_the_same_total_size_bound_as_the_wire():
    delta = {
        "type": "response.output_text.delta",
        "output_index": 0,
        "delta": "x" * 65536,
    }
    wire = events(*([delta] * 65), completed(message("ok")))
    with pytest.raises(ValueError):
        await anext(decode_responses(wire))


@pytest.mark.parametrize(
    "progress",
    [
        {"type": "response.output_item.added", "item": call(name="another")},
        {"type": "response.output_item.added", "item": call(id="another")},
        {"type": "response.output_item.added", "item": call(call_id="another")},
        {"type": "response.output_item.added", "item": call(status="incomplete")},
        {
            "type": "response.output_item.added",
            "item": call(id="another"),
            "item_id": "fc_a",
        },
        {"type": "response.function_call_arguments.done", "arguments": "{}"},
        {
            "type": "response.function_call_arguments.done",
            "name": "another",
            "arguments": call()["arguments"],
        },
        {
            "type": "response.function_call_arguments.done",
            "call_id": "another",
            "arguments": call()["arguments"],
        },
        {
            "type": "response.function_call_arguments.delta",
            "item_id": "another",
            "delta": "{",
        },
        {"type": "response.content_part.done", "part": {"type": "refusal"}},
    ],
)
async def test_conflicting_progress_cannot_be_overridden_by_a_complete_call(progress):
    wire = events(progress | {"output_index": 0}, done(call()), completed(call()))
    with pytest.raises(ValueError):
        await anext(decode_responses(wire))


async def test_final_output_cannot_silently_drop_an_unfinished_call():
    started = {"type": "response.output_item.added", "item": call(), "output_index": 1}
    wire = events(started, completed(message("ok")))
    with pytest.raises(ValueError):
        await anext(decode_responses(wire))


@pytest.mark.parametrize(
    "fields",
    [
        {"namespace": "remote"},
        {"caller": {"type": "program", "caller_id": "p"}},
        {"caller": {"type": "direct", "caller_id": "p"}},
        {"caller": "direct"},
    ],
)
async def test_only_direct_flat_functions_can_become_proposals(fields):
    item = call(**fields)
    added = {"type": "response.output_item.added", "output_index": 0, "item": item}
    question = call(name="ask_user", arguments='{"text":"?"}', **fields)
    for wire in (
        events(added, done(call()), completed(call())),
        events(done(item), completed(item)),
        events(completed(question)),
    ):
        with pytest.raises(ValueError):
            await anext(decode_responses(wire, question_tool="ask_user"))

    proposals = decode_responses(events(done(call()), completed(item)))
    assert await anext(proposals) == ToolCall("lookup", {"key": "Ω"})
    with pytest.raises(ValueError):
        await anext(proposals)


async def test_explicit_direct_caller_and_empty_namespace_are_flat():
    item = call(caller={"type": "direct"}, namespace="")
    proposals = decode_responses(events(done(item), completed(call(caller=None))))
    assert [p async for p in proposals] == [ToolCall("lookup", {"key": "Ω"})]


@pytest.mark.parametrize(
    "progress",
    [
        {"type": "response.output_item.added", "item": message(phase="commentary")},
        {"type": "response.output_item.added", "item": message(role="user")},
        {"type": "response.output_text.done", "content_index": 0, "text": "NO"},
        {"type": "response.output_text.done", "content_index": 1, "text": "YES"},
        {"type": "response.output_text.done", "content_index": False, "text": "YES"},
        {
            "type": "response.content_part.done",
            "content_index": 0,
            "part": {"type": "output_text", "text": "NO"},
        },
    ],
)
async def test_final_message_cannot_override_role_phase_or_completed_text(progress):
    wire = events(progress | {"output_index": 0}, completed(message("YES")))
    with pytest.raises(ValueError):
        await anext(decode_responses(wire))


async def test_completed_text_parts_are_correlated_by_index_and_never_repeated():
    item = message("left", "right")
    wire = events(
        {
            "type": "response.output_item.added",
            "output_index": 0,
            "item": {"type": "message"},
        },
        {
            "type": "response.output_text.done",
            "output_index": 0,
            "content_index": 1,
            "text": "right",
        },
        {
            "type": "response.content_part.done",
            "output_index": 0,
            "content_index": 1,
            "part": item["content"][1],
        },
        done(item),
        completed(item),
    )
    assert [p async for p in decode_responses(wire)] == [Text("leftright"), Finish()]
