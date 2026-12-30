"""No model server, private task records or upstream packages required."""

import json
from types import SimpleNamespace

import pytest

from streampilot_benchmarks._json import digest
from streampilot_benchmarks.asynctool import __main__ as cli
from streampilot_benchmarks.asynctool.agent import DONE, OutputLimit
from streampilot_benchmarks.asynctool.policy import (
    StreamPilot,
    policy_of,
    verify_policy,
)

WAIT = {"role": "tool", "content": '{"wait":"The current function is being executed."}'}


def chat():
    return [
        {"role": "system", "content": "Choose one function."},
        {
            "role": "user",
            "content": "{id:'a',question:'Read and process a.'}"
            "{id:'b',question:'Read b.'}{id:'c',question:'Read c.'}",
        },
    ]


def action(key, name="read", **params):
    return json.dumps({"id": key, "func_name": name, "params": params})


def returned(key, response="OK", call="read()"):
    return {"role": "tool", "id": key, "function name": call, "response": response}


def append(events, reply, *feedback):
    events.append({"role": "assistant", "content": reply})
    if feedback:
        events.append({"role": "user", "content": ",".join(map(json.dumps, feedback))})


def test_v2_reproduces_automatic_stop_instead_of_polling_a_pending_write():
    write = action("a", "comment", text="nice", tweet_id=4)
    proposed = action("a", "comment", tweet_id=4, text="nice")
    replies = iter([write, proposed])
    pilot = StreamPilot(
        SimpleNamespace(inference=lambda messages: {"response": next(replies)}),
        version=2,
    )
    events = chat()
    events[1]["content"] = "{id:'a',question:'Comment on this tweet.'}"
    assert pilot.inference(events)["response"] == write
    append(events, write, WAIT)
    assert json.loads(pilot.inference(events)["response"]) == DONE
    assert pilot.turns[-1]["guard"]["proposal"] == proposed
    assert pilot.turns[-1]["pending"] == ["call:1"]


@pytest.mark.parametrize(
    "name", ["comment", "send_message", "place_order", "create_ticket", "book_flight"]
)
def test_write_once_per_task_and_request_with_retries_only_after_failure(name):
    pilot = StreamPilot(None)
    events = chat()
    call = action("a", name, target="X")
    pilot.request(events)
    assert pilot.submit(call) == call
    append(
        events,
        call,
        returned("a", '{"status":"failed","error":"try again"}', f'{name}(target="X")'),
    )
    pilot.request(events)
    assert pilot.submit(call) == call
    append(events, call, returned("a", '{"success":true}', f'{name}(target="X")'))
    pilot.request(events)
    assert pilot.submit(action("b", name, target="X")) == action("b", name, target="X")
    assert pilot.submit(action("a", name, target="Y")) == action("a", name, target="Y")
    assert pilot.submit(call) != call
    assert pilot.turns[-1]["guard"]["reason"] == "repeated_write"


def test_online_decisions_follow_visible_evidence_and_use_one_model_turn():
    replies = [
        action("a"),
        action("b"),
        action("c"),
        action("a", "process", value=42),
        json.dumps(DONE),
    ]
    requests = []

    def inference(messages):
        requests.append(messages)
        return {"response": replies[len(requests) - 1]}

    pilot = StreamPilot(SimpleNamespace(inference=inference))
    events = chat()
    for index, tools in enumerate(
        [
            (WAIT,),
            (WAIT, returned("a", "42")),
            (WAIT, returned("b")),
            (WAIT, returned("c")),
            (),
        ]
    ):
        before = digest(events)
        result = pilot.inference(events)
        assert result["response"] == replies[index]
        assert len(requests) == index + 1
        assert pilot.turns[index]["messages_sha256"] == digest(requests[-1])
        assert before == digest(events)
        assert requests[-1][:-1] == events[:-1]
        assert requests[-1][-1]["content"] == (
            events[-1]["content"] + "\n\n" + pilot.turns[index]["guidance"]
        )
        append(events, result["response"], *tools)

    assert [turn["ready"] for turn in pilot.turns] == [
        ["a", "b", "c"],
        ["b", "c"],
        ["c", "a"],
        ["a", "b"],
        ["b", "c"],
    ]
    assert pilot.turns[1]["bound"] == []
    assert pilot.turns[2]["bound"] == ["call:1"]
    assert pilot.steps["call:4"].deps == ("call:1",)
    assert pilot.turns[-1]["pending"] == ["call:4"]
    assert "may stay pending" in pilot.turns[-1]["guidance"]
    log = {"inference_data": events, "streampilot": pilot.turns}
    simple = {"id": "public", "result": replies, "interaction_log": log}
    verify_policy(simple, "streampilot")
    with pytest.raises(ValueError, match="基线"):
        verify_policy(simple, "baseline")
    pilot.turns[1]["pending"].clear()
    with pytest.raises(ValueError, match="逐轮"):
        verify_policy(simple, "streampilot")


def test_duplicate_submissions_have_distinct_tickets_and_only_one_reply_returns():
    pilot = StreamPilot(None)
    events = chat()
    pilot.request(events)
    call = action("a", "read", value='a"\nb', count=2)
    append(events, call, WAIT)
    pilot.request(events)
    callback = returned("a", '{"error":"missing"}', r'read(value="a\"\nb", count=2)')
    append(events, call, WAIT, callback)
    pilot.request(events)
    turn = pilot.turns[-1]
    assert turn["ready"] == ["b", "c"]
    assert turn["pending"] == ["call:2"]
    assert turn["bound"] == ["call:1"]
    assert pilot.steps["call:2"].deps == ()
    assert "a: read (error), read (pending, repeated)" in turn["guidance"]
    append(events, action("b"), WAIT, callback)
    pilot.request(events)
    assert pilot.turns[-1]["ready"] == ["c", "a"]
    assert pilot.turns[-1]["pending"] == ["call:3"]
    assert pilot.turns[-1]["bound"] == ["call:1", "call:2"]


def test_immediate_result_is_bound_without_wait_or_polling():
    pilot = StreamPilot(None)
    events = chat()
    pilot.request(events)
    append(events, action("a"), returned("a", "Error during execution: invalid input"))
    pilot.request(events)
    turn = pilot.turns[-1]
    assert turn["ready"] == ["b", "c", "a"]
    assert turn["pending"] == []
    assert turn["bound"] == ["call:1"]
    assert "read (error)" in turn["guidance"]
    assert "pending" not in turn["guidance"]


@pytest.mark.parametrize("callback", [returned("b"), returned("a", call="read(x=1)")])
def test_reject_wrong_task_or_wrong_call_before_next_request(callback):
    pilot = StreamPilot(None)
    events = chat()
    pilot.request(events)
    append(events, action("a"), WAIT)
    pilot.request(events)
    append(events, action("b"), WAIT, callback)
    with pytest.raises(ValueError, match="回执"):
        pilot.request(events)
    assert not pilot.plan.bound


@pytest.mark.parametrize(
    "reply", [json.dumps(DONE), "invalid", OutputLimit(action("a"))]
)
def test_early_stop_invalid_and_output_limit_are_forwarded_without_repair(reply):
    result = {"response": reply, "input_tokens": 4, "output_tokens": 1024, "latency": 1}
    pilot = StreamPilot(SimpleNamespace(inference=lambda messages: result))
    assert pilot.inference(chat()) is result
    assert not pilot.plan.pending
    assert len(pilot.turns) == 1


@pytest.mark.parametrize("mode", ["reference", "negative"])
def test_policy_cannot_be_enabled_for_offline_controls(tmp_path, mode):
    out = tmp_path / "never-created"
    with pytest.raises(SystemExit):
        cli.main(["--mode", mode, "--policy", "streampilot", "--out", str(out)])
    assert not out.exists()
    with pytest.raises(ValueError):
        policy_of({"mode": mode, "policy": "streampilot"})


@pytest.mark.parametrize(
    "question",
    [
        "Send one message. Never send twice.",
        "Send A once and send B twice.",
        "Send this message twice.",
    ],
)
def test_free_text_does_not_authorize_a_second_identical_write(question):
    events = chat()
    events[1]["content"] = "{id:'a',question:'" + question + "'}"
    write = action("a", "send_message", receiver_id="A", message="Hello")
    pilot = StreamPilot(None)
    pilot.request(events)
    assert pilot.submit(write) == write
    append(events, write, WAIT)
    pilot.request(events)
    assert pilot.submit(write) is None
    assert pilot.turns[-1]["guard"]["reason"] == "pending_write"


def test_v2_replays_the_original_multiplicity_and_failed_attempts():
    events = chat()
    events[1]["content"] = "{id:'a',question:'Send this message twice.'}"
    pilot = StreamPilot(None, version=2)
    write = action("a", "send_message")
    for response in (
        '{"sent_status":false}',
        '{"sent_status":true}',
        '{"sent_status":true}',
    ):
        pilot.request(events)
        assert pilot.submit(write) == write
        append(events, write, returned("a", response, "send_message()"))
    pilot.request(events)
    assert pilot.submit(write) != write


def test_state_changes_allow_a_new_transition_and_reads_are_never_writes():
    events = chat()
    pilot = StreamPilot(None)
    on = action("a", "setHeadlights", mode="on")
    off = action("a", "setHeadlights", mode="off")
    pilot.request(events)
    append(
        events,
        on,
        returned("a", '{"headlightStatus":"on"}', 'setHeadlights(mode="on")'),
    )
    pilot.request(events)
    assert pilot.submit(on) is None
    pilot.request(events)
    assert pilot.submit(off) == off
    append(
        events,
        off,
        returned("a", '{"headlightStatus":"off"}', 'setHeadlights(mode="off")'),
    )
    pilot.request(events)
    assert pilot.submit(on) == on
    append(events, action("a"), WAIT)
    pilot.request(events)
    assert pilot.submit(action("a")) == action("a")


def test_a_name_in_the_prompt_cannot_turn_an_unconfirmed_write_into_done():
    events = chat()
    events[1]["content"] = "{id:'a',question:'Send a message to Alice saying \"Hi\".'}"
    pilot = StreamPilot(None)
    pilot.request(events)
    write = action("a", "send_message", receiver_id="Alice", message="Hi")
    append(events, write, WAIT)
    pilot.request(events)
    lookup = action("a", "get_user_id", username="Alice")
    assert pilot.submit(lookup) == lookup
    assert pilot.turns[-1]["pending"] == ["call:1"]


def test_reversed_steps_cannot_close_a_task_or_block_a_later_correction():
    events = chat()
    events[1]["content"] = (
        "{id:'a',question:'Press the brake pedal, then release the brake pedal.'}"
    )
    pilot = StreamPilot(None)
    pilot.request(events)
    for name, state in [
        ("releaseBrakePedal", "released"),
        ("pressBrakePedal", "pressed"),
    ]:
        reply = action("a", name)
        assert pilot.submit(reply) == reply
        receipt = json.dumps({"brakePedalStatus": state})
        append(events, reply, returned("a", receipt, name + "()"))
        pilot.request(events)
    release = action("a", "releaseBrakePedal")
    assert pilot.submit(release) == release
    assert pilot.turns[-1]["ready"] == ["a"]


def test_v2_completion_is_scoped_and_blocks_a_different_tool_only_after_all_goals():
    events = chat()
    events[1]["content"] = (
        "{id:'a',question:'Turn on the headlights and set the heater to 23 degrees.'}"
        "{id:'b',question:'Read and process b.'}"
    )
    pilot = StreamPilot(None, version=2)
    pilot.request(events)
    append(events, action("b"), returned("b", "42"))
    pilot.request(events)
    lights = action("a", "setHeadlights", mode="on")
    heat = action("a", "adjustClimateControl", temperature=23, mode="heat")
    append(
        events,
        lights,
        returned("a", '{"headlightStatus":"on"}', 'setHeadlights(mode="on")'),
    )
    pilot.request(events)
    assert "a" in pilot.turns[-1]["ready"]
    assert pilot.submit(heat) == heat
    append(
        events,
        heat,
        returned(
            "a",
            '{"currentACTemperature":23,"climateMode":"heat"}',
            'adjustClimateControl(temperature=23, mode="heat")',
        ),
    )
    pilot.request(events)
    assert pilot.turns[-1]["closed"] == ["a"]
    assert pilot.turns[-1]["ready"] == ["b"]
    assert pilot.submit(action("b", "process", value=42)) == action(
        "b", "process", value=42
    )
    brake = action("a", "pressBrakePedal", pedalPosition=1)
    assert pilot.submit(brake) is None
    assert pilot.turns[-1]["guard"]["reason"] == "completed_task"
    pilot.request(events)
    assert pilot.turns[-1]["closed"] == ["a"]
    assert pilot.submit(action("b", "process", value=42)) == action(
        "b", "process", value=42
    )


def test_v2_pending_final_action_is_not_confirmed_and_explicit_failure_reopens_it():
    pilot = StreamPilot(None, version=2)
    events = chat()
    events[1]["content"] = (
        "{id:'a',question:'Turn on the headlights.'}{id:'b',question:'Read b.'}"
    )
    pilot.request(events)
    lights = action("a", "setHeadlights", mode="on")
    append(events, lights, WAIT)
    pilot.request(events)
    assert pilot.turns[-1]["closed"] == []
    assert pilot.turns[-1]["finishing"] == ["a"]
    assert pilot.submit(action("a", "pressBrakePedal")) is None
    pilot.request(events)
    append(
        events,
        action("b"),
        WAIT,
        returned("a", '{"error":"unavailable"}', 'setHeadlights(mode="on")'),
    )
    pilot.request(events)
    assert pilot.turns[-1]["finishing"] == []
    assert "a" in pilot.turns[-1]["ready"]
    assert pilot.submit(lights) == lights


@pytest.mark.parametrize(
    "question,mode,receipt",
    [
        (
            "Turn on the headlights and then check my fuel status.",
            "on",
            '{"headlightStatus":"on"}',
        ),
        ("Turn on the headlights.", "off", '{"headlightStatus":"off"}'),
        ("Turn on the headlights.", "on", '{"headlightStatus":"off"}'),
        ("Turn on the headlights.", "on", "unknown"),
        (
            "Turn on the headlights, then turn them off.",
            "on",
            '{"headlightStatus":"on"}',
        ),
    ],
)
def test_v2_ambiguous_or_incomplete_work_is_not_closed(question, mode, receipt):
    pilot = StreamPilot(None, version=2)
    events = chat()
    events[1]["content"] = "{id:'a',question:'" + question + "'}"
    pilot.request(events)
    append(
        events,
        action("a", "setHeadlights", mode=mode),
        returned("a", receipt, f'setHeadlights(mode="{mode}")'),
    )
    pilot.request(events)
    assert pilot.turns[-1]["ready"] == ["a"]
    assert pilot.turns[-1]["closed"] == []


def test_v2_guard_replay_uses_original_proposal_and_checks_effective_action():
    from streampilot_benchmarks.asynctool.merge import _Replay

    events = chat()
    events[1]["content"] = "{id:'a',question:'Turn on the headlights.'}"
    call = action("a", "setHeadlights", mode="on")
    rejected = action("a", "pressBrakePedal")
    pilot = StreamPilot(None, version=2)
    pilot.request(events)
    append(
        events,
        call,
        returned("a", '{"headlightStatus":"on"}', 'setHeadlights(mode="on")'),
    )
    pilot.request(events)
    reply = pilot.submit(rejected)
    append(events, reply)
    log = {"inference_data": events, "streampilot": pilot.turns}
    simple = {
        "id": "visible",
        "result": [call, reply],
        "interaction_log": log,
        "input_token_count": [2, 3],
        "output_token_count": [1, 1],
        "latency": [0, 0],
    }
    verify_policy(simple, "streampilot", version=2)
    replay = _Replay([simple])
    assert replay.inference(events[:2])["response"] == call
    assert replay.inference(events[:4])["response"] == rejected
    pilot.turns[-1]["guard"]["proposal"] = json.dumps(DONE)
    with pytest.raises(ValueError):
        verify_policy(simple, "streampilot", version=2)


def test_legacy_prompt_only_policy_replays_without_dispatch_control():
    events = chat()
    pilot = StreamPilot(None, version=1)
    call = action("a", "create_ticket")
    pilot.request(events)
    append(events, call, WAIT)
    pilot.request(events)
    assert pilot.submit(call) == call
    append(events, call, WAIT, returned("a", "OK", "create_ticket()"))
    log = {"inference_data": events, "streampilot": pilot.turns}
    simple = {"id": "visible", "result": [call, call], "interaction_log": log}
    verify_policy(simple, "streampilot", version=1)
    with pytest.raises(ValueError):
        verify_policy(simple, "streampilot", version=3)
    for policy in ["baseline", "streampilot"]:
        with pytest.raises(ValueError):
            policy_of({"mode": "model", "policy": policy, "policy_version": 4})
    with pytest.raises(ValueError):
        policy_of({"mode": "model", "policy": "baseline", "policy_version": 2})


def test_declined_write_uses_a_model_turn_but_no_clock_tick_or_fabricated_read():
    from streampilot_benchmarks.asynctool.merge import _Replay
    from streampilot_benchmarks.asynctool.runner import trace

    events = chat()
    call = action("a", "create_ticket", title="One")
    other = action("b")
    replies = [call, call, other, json.dumps(DONE)]
    requests = []

    def answer(messages):
        requests.append(messages)
        return {
            "response": replies[len(requests) - 1],
            "input_tokens": 10,
            "output_tokens": 5,
            "latency": 0.25,
        }

    pilot = StreamPilot(SimpleNamespace(inference=answer), max_turns=4)
    assert pilot.inference(events)["response"] == call
    append(events, call, WAIT)
    assert pilot.inference(events)["response"] == other
    assert len(requests) == 3
    assert pilot.turns[1]["guard"]["decision"] == "skip"
    assert pilot.turns[1]["pending"] == pilot.turns[2]["pending"] == ["call:1"]
    assert requests[1][:-1] == requests[2][:-1]
    assert "not sent" in requests[2][-1]["content"]
    append(events, other, WAIT, returned("a", '{"id":1}', 'create_ticket(title="One")'))
    done = pilot.inference(events)["response"]
    append(events, done)
    log = {
        "inference_data": events,
        "current_interaction_log": events,
        "streampilot": pilot.turns,
    }
    simple = {
        "id": "public",
        "result": [call, other, done],
        "interaction_log": log,
        "input_token_count": [10] * 3,
        "output_token_count": [5] * 3,
        "latency": [0.25] * 3,
    }
    valid = {
        "valid": {
            "valid_data": {
                "current_model_response_extract": [{"a": ["one"]}, {"b": ["two"]}]
            }
        }
    }
    usage = trace(
        {"history_simple": simple, "history_valid": valid, "stop": "all_completed"},
        1,
        4,
    )
    assert (usage["turns"], usage["calls"], usage["returned"]) == (4, 2, 1)
    assert (
        usage["input_tokens"],
        usage["output_tokens"],
        usage["inference_seconds"],
    ) == (40, 20, 1)
    verify_policy(simple, "streampilot", max_turns=4)
    replay = _Replay([simple])
    assert [replay.inference([])["response"] for _ in replies] == replies
    with pytest.raises(ValueError):
        verify_policy(simple, "streampilot", max_turns=3)
    pilot.turns[1]["guard"]["usage"]["output_tokens"] = -1
    with pytest.raises(ValueError):
        verify_policy(simple, "streampilot", max_turns=4)


def test_veto_at_budget_limit_does_not_claim_success_or_execute_another_call():
    from streampilot_benchmarks.asynctool.agent import GuardLimit

    events = chat()
    write = action("a", "send_message")
    results = iter([write, write, write])
    pilot = StreamPilot(
        SimpleNamespace(
            inference=lambda messages: {
                "response": next(results),
                "input_tokens": 1,
                "output_tokens": 1,
                "latency": 0,
            }
        ),
        max_turns=3,
    )
    append(events, pilot.inference(events)["response"], WAIT)
    assert isinstance(pilot.inference(events)["response"], GuardLimit)
    assert len(pilot.turns) == 3
    assert len(pilot.steps) == 1
    assert pilot.turns[-1]["guard"]["decision"] == "limit"


@pytest.mark.parametrize(
    ("question", "name", "params", "response"),
    [
        (
            "Please send a message to USR010 saying 'Done, thanks!'.",
            "send_message",
            {"receiver_id": "USR010", "message": "Done, thanks!"},
            '{"sent_status":true}',
        ),
        (
            "Add the comment 'Thank you' to tweet 101.",
            "comment",
            {"tweet_id": 101, "comment_content": "Thank you"},
            '{"comment_status":"Comment added successfully"}',
        ),
        (
            "Create a ticket titled 'Server down'.",
            "create_ticket",
            {"title": "Server down"},
            '{"id":11,"status":"Open","title":"Server down"}',
        ),
        (
            "Unfollow @alice.",
            "unfollow_user",
            {"username_to_unfollow": "alice"},
            '{"unfollow_status":true}',
        ),
        (
            "Buy 4 shares of ABC at $25.",
            "place_order",
            {"order_type": "Buy", "symbol": "ABC", "amount": 4, "price": 25},
            '{"order_id":42,"status":"Pending","price":25,"amount":4}',
        ),
    ],
)
def test_v2_explicit_goals_are_checked_against_the_request_and_positive_receipt(
    question, name, params, response
):
    from streampilot_benchmarks.asynctool.policy import _invocation

    for wrong in (True, False):
        events = chat()
        events[1]["content"] = "{id:'a',question:'" + question + "'}"
        pilot = StreamPilot(None, version=2)
        pilot.request(events)
        values = params.copy()
        if wrong:
            values[next(iter(values))] = "wrong"
        call = action("a", name, **values)
        append(events, call, returned("a", response, _invocation(json.loads(call))))
        pilot.request(events)
        if wrong:
            assert pilot.turns[-1]["ready"] == ["a"]
        else:
            assert pilot.turns[-1]["closed"] == ["a"]
            assert json.loads(pilot.submit(action("a", "delete_message"))) == DONE


def test_do_not_close_for_wrong_climate_mode_or_unfulfilled_later_instruction():
    from streampilot_benchmarks.asynctool._v2 import completion, targets

    params = {"mode": "cool", "temperature": 23}
    goal = targets("Set the heater to 23 degrees.")
    call = json.loads(action("a", "adjustClimateControl", **params))
    assert completion(goal, [(call, None)]) is None
    assert (
        completion(goal, [(call, '{"currentACTemperature":23,"climateMode":"cool"}')])
        is None
    )
    assert not targets(
        "Add the comment 'ok' to tweet 10, then check that the post is visible."
    )
    assert not targets("Send a message to USR010 saying 'Hi' twice.")


def test_v2_repeated_vetoes_retain_pending_work_and_report_shrinking_budget():
    events = chat()
    pilot = StreamPilot(None, version=2, max_turns=5)
    write = action("a", "send_message", message="once")
    pilot.request(events)
    append(events, write, WAIT)
    pilot.request(events)
    for remaining in (3, 2, 1):
        assert pilot.submit(write) is None
        pilot.request(events)
        assert pilot.turns[-1]["pending"] == ["call:1"]
        assert f"Remaining decisions: {remaining}" in pilot.turns[-1]["guidance"]
    assert len({t["messages_sha256"] for t in pilot.turns}) == 5


def test_veto_reorders_ready_work_and_progress_resets_the_streak():
    events = chat()
    pilot = StreamPilot(None)
    a = action("a", "create_ticket")
    b = action("b", "create_ticket")
    pilot.request(events)
    for key, write in [("a", a), ("b", b)]:
        append(events, write, returned(key, '{"success":true}', "create_ticket()"))
        pilot.request(events)
    assert pilot.turns[-1]["ready"] == ["c", "a", "b"]
    for _ in range(2):
        assert pilot.submit(a) is None
        pilot.request(events)
        assert pilot.turns[-1]["ready"] == ["c", "b", "a"]
        assert "c, b, a" in pilot.turns[-1]["guidance"]
    other = action("c", "read")
    assert pilot.submit(other) == other
    append(events, other, returned("c"))
    pilot.request(events)
    assert pilot.submit(b) is None
    assert pilot.turns[-1]["guard"]["streak"] == 1


def test_alternating_vetoes_do_not_buy_more_decisions_without_new_evidence():
    from streampilot_benchmarks.asynctool.agent import GuardStalled

    events = chat()
    pilot = StreamPilot(None)
    a = action("a", "comment")
    b = action("b", "create_ticket")
    pilot.request(events)
    append(events, a, WAIT)
    pilot.request(events)
    append(events, b, WAIT, returned("a", '{"success":true}', "comment()"))
    pilot.request(events)
    for reply in (b, a):
        assert pilot.submit(reply) is None
        pilot.request(events)
    assert isinstance(pilot.submit(b), GuardStalled)
    assert pilot.turns[-1]["pending"] == ["call:2"]
    assert [turn["guard"]["streak"] for turn in pilot.turns[-3:]] == [1, 2, 3]
    append(events, b, WAIT)
    with pytest.raises(ValueError, match="停止"):
        pilot.request(events)


def test_third_identical_veto_stops_without_success_and_charges_all_proposals():
    from streampilot_benchmarks.asynctool.agent import Calls
    from streampilot_benchmarks.asynctool.merge import _Replay
    from streampilot_benchmarks.asynctool.runner import trace

    events = chat()
    call = action("a", "comment", tweet_id=4, text="nice")
    reordered = action("a", "comment", text="nice", tweet_id=4)
    replies = [call, call, reordered, call]
    answers = iter(replies)
    model = SimpleNamespace(
        inference=lambda messages: {
            "response": next(answers),
            "input_tokens": 10,
            "output_tokens": 5,
            "latency": 0.25,
        }
    )
    pilot = StreamPilot(model)
    append(events, pilot.inference(events)["response"], WAIT)
    terminal = pilot.inference(events)["response"]
    calls = Calls(SimpleNamespace(mark2func={}, mark2id={}), [[json.loads(call)]])
    assert calls.input_extract(terminal) is None
    assert calls.stop == "guard_stalled"
    assert pilot.turns[-1]["pending"] == ["call:1"]
    assert [t["guard"]["decision"] for t in pilot.turns[1:]] == [
        "skip",
        "skip",
        "stalled",
    ]
    append(events, str(terminal))
    simple = {
        "id": "t",
        "result": [call, str(terminal)],
        "input_token_count": [10, 10],
        "output_token_count": [5, 5],
        "latency": [0.25, 0.25],
        "interaction_log": {
            "inference_data": events,
            "current_interaction_log": events,
            "streampilot": pilot.turns,
        },
    }
    result = {
        "history_simple": simple,
        "history_valid": {
            "valid": {
                "valid_data": {"current_model_response_extract": [{"a": ["comment()"]}]}
            }
        },
        "stop": calls.stop,
    }
    assert trace(result, 1, 26) == {
        "stop": "guard_stalled",
        "turns": 4,
        "calls": 1,
        "returned": 0,
        "input_tokens": 40,
        "output_tokens": 20,
        "inference_seconds": 1,
    }
    verify_policy(simple, "streampilot")
    replay = _Replay([simple])
    assert [replay.inference([])["response"] for _ in replies] == replies
    with pytest.raises(RuntimeError):
        trace({**result, "stop": "invalid_action"}, 1, 26)
    pilot.turns[-1]["guard"]["decision"] = "limit"
    with pytest.raises(ValueError):
        verify_policy(simple, "streampilot")


def test_v2_public_tool_catalog_preserves_invalid_replies_in_a_closed_task():
    pilot = StreamPilot(None, version=2)
    events = chat()
    events[0]["content"] = (
        'Here is a list of functions in JSON format that you can invoke.\n[{"name":"setHeadlights"}]'
    )
    events[1]["content"] = "{id:'a',question:'Turn on the headlights.'}"
    pilot.request(events)
    append(
        events,
        action("a", "setHeadlights", mode="on"),
        returned("a", '{"headlightStatus":"on"}', 'setHeadlights(mode="on")'),
    )
    pilot.request(events)
    reply = action("a", "invented")
    assert pilot.submit(reply) == reply
    assert "guard" not in pilot.turns[-1]
