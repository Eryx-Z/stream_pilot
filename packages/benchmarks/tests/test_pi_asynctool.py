"""Exercise the Python end of the Pi bridge with in-memory records only."""

import json
from io import BytesIO
from pathlib import Path
from types import SimpleNamespace

import pytest

from streampilot_benchmarks._json import digest
from streampilot_benchmarks.asynctool.agent import DONE, OutputLimit
from streampilot_benchmarks.asynctool.policy import StreamPilot


@pytest.fixture
def pi(monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[3] / "eval"))
    import pi_asynctool

    return pi_asynctool


def chat():
    doc = {
        "name": "send_message",
        "description": "Send a message.",
        "parameters": {"body": {"type": "string"}},
        "response": {"type": "boolean"},
    }
    prompt = "Use tools. If you decide to invoke a function ... can invoke.\n"
    return [
        {"role": "system", "content": prompt + json.dumps([doc])},
        {"role": "user", "content": "{id:'a',question:'Send 42.'}"},
    ]


def record(name="send_message"):
    args = DONE if name == "finish" else {"task_id": "a", "body": "42"}
    return {
        "name": name,
        "args": args,
        "raw": [{"name": name, "arguments": args}],
        "stop": "toolUse",
        "input": 32,
        "output": 8,
        "cached": 0,
        "requestHash": "1" * 64,
        "historyHash": "2" * 64,
    }


def test_veto_consumes_a_decision_without_repeating_the_wait_event(pi, monkeypatch):
    replies = iter([record(), record(), record("finish")])
    monkeypatch.setattr(pi, "receive", lambda _: next(replies))
    pipe = BytesIO()
    model = pi.Pi(SimpleNamespace(stdin=pipe), None, "streampilot")
    policy = StreamPilot(model)
    messages = chat()
    first = policy.inference(messages)
    wait = '{"role":"tool","content":"waiting"}'
    messages.extend(
        [
            {"role": "assistant", "content": first["response"]},
            {"role": "user", "content": wait},
        ]
    )
    last = policy.inference(messages)
    assert json.loads(last["response"]) == DONE
    assert policy.skipped == model.dispatched == 1
    assert policy.turns[1]["guard"]["usage"]["input_tokens"] == 32

    start, event, retry = map(json.loads, pipe.getvalue().splitlines())
    base = pi.Pi(None, None, "baseline").request(chat())
    assert start | {"guidance": ""} == base
    assert [t["name"] for t in base["tools"]] == ["send_message", "finish"]
    assert "Invoke one function" in start["guidance"]
    assert event["event"] == wait and retry["event"] is None
    assert "Blocked:" in retry["guidance"] and "reply {" not in retry["guidance"]

    replay = StreamPilot(pi.Pi(None, {"turns": model.turns}, "streampilot"))
    assert replay.inference(messages[:2]) == first
    assert replay.inference(messages) == last
    assert replay.turns == policy.turns


def test_decode_dispatches_pi_validated_args_and_preserves_the_original(pi):
    call = record()
    call["raw"][0]["arguments"] = {"task_id": "a", "body": 42}
    assert json.loads(pi.decode(call)) == {
        "id": "a",
        "func_name": "send_message",
        "params": {"body": "42"},
    }
    assert call["args"]["task_id"] == "a"
    assert call["raw"][0]["arguments"]["body"] == 42
    for raw in (call["raw"] * 2, [{"name": "finish"}]):
        with pytest.raises(ValueError, match="ambiguous"):
            pi.decode(call | {"raw": raw})


def test_invalid_or_truncated_finish_cannot_claim_completion(pi):
    finish = record("finish")
    assert pi.decode(finish | {"name": None, "args": None}) == "{}"
    assert pi.decode(finish | {"args": {**DONE, "task_id": "a"}}) == "{}"
    assert isinstance(pi.decode(finish | {"stop": "length"}), OutputLimit)


def test_replay_rejects_modified_input_and_out_of_order_events(pi):
    with pytest.raises(ValueError, match="missing policy instruction"):
        pi.Pi(None, None, "streampilot").request(chat())
    body = pi.Pi(None, None, "baseline").request(chat())
    turn = record() | {
        "messageHash": digest(body),
        "historyHash": "1" * 64,
        "seconds": 0.125,
    }
    model = pi.Pi(None, {"turns": [turn]}, "baseline")
    changed = chat()
    changed[-1]["content"] += " Twice."
    with pytest.raises(ValueError, match="replay diverged") as exc:
        model.inference(changed)
    assert model.error is exc.value and not model.turns

    model = pi.Pi(None, {"turns": [turn]}, "baseline")
    assert model.inference(chat())["latency"] == 0.125
    with pytest.raises(ValueError, match="clock advanced"):
        model.request(chat())


@pytest.mark.parametrize(
    "change",
    [
        {"cached": 1},
        {"output": 1025},
        {"input": 0},
        {"stop": "error"},
        {"historyHash": "1" * 64},
    ],
)
def test_invalid_usage_or_missing_guidance_is_not_scored(pi, monkeypatch, change):
    monkeypatch.setattr(pi, "receive", lambda _: record() | change)
    model = pi.Pi(SimpleNamespace(stdin=BytesIO()), None, "streampilot")
    with pytest.raises(ValueError, match="request or usage") as exc:
        StreamPilot(model).inference(chat())
    assert model.error is exc.value and not model.turns


def test_full_plan_is_balanced_and_reverses_pair_order(pi, monkeypatch):
    import pi_asynctool_full as full

    ids = [f"task_{i}" for i in range(712)]
    part = {"involved_classes": ["collection"]}
    tasks = [{"id": name, "raw_data": [part, part]} for name in ids]
    monkeypatch.setattr(pi.run, "TASKS", tasks)
    monkeypatch.setattr(
        pi, "initialize", lambda smoke: {"task_ids": ids, "sources": {}}
    )
    plan = full.initialize()
    assert plan == full.initialize()
    assert plan["strata"][0]["selected"] == 712
    delayed, instant = plan["assignments"][:712], plan["assignments"][712:]
    assert sorted(i for i, _, _ in delayed) == list(range(712))
    assert sum(arm == "baseline" for _, arm, _ in delayed) == 356
    for (i, first, d1), (j, other, d0) in zip(delayed, instant, strict=True):
        assert i == j and (d1, d0) == (1, 0)
        assert {first, other} == {"baseline", "streampilot"}
    tasks[-1] = tasks[0]
    with pytest.raises(ValueError, match="exactly once"):
        full.initialize()


def test_tape_rebuilds_veto_positions_from_policy_decisions(pi, monkeypatch):
    import pi_asynctool_tape as tape

    row = {"index": 32, "arm": "streampilot", "delay": 1, "blocked": 1}
    turns = [record(), record(), record("finish")]
    events = [{}, {"guard": {"proposal": "duplicate"}}, {}]
    replayed = {
        "turns": turns,
        "row": row,
        "simple": {"interaction_log": {"streampilot": events}},
    }
    monkeypatch.setattr(pi, "evaluate", lambda *_: replayed)
    assert tape.replay((row, turns)) == [[32, "streampilot", 1], [1]]
    events[1] = {}
    with pytest.raises(ValueError, match="guard count"):
        tape.replay((row, turns))
