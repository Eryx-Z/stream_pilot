"""No model server, private task records or upstream packages required."""

import json
from types import SimpleNamespace

import pytest

from streampilot.asynctool import __main__ as cli
from streampilot.asynctool.agent import DONE, OutputLimit
from streampilot.asynctool.policy import StreamPilot, policy_of, verify_policy
from streampilot.core.journal import digest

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
