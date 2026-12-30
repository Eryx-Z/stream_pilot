"""Regression checks for the AsyncTool evaluation transport, without a server."""

import json
from copy import deepcopy
from pathlib import Path

import pytest
from streampilot.providers.endpoints import QWEN4

from streampilot_benchmarks.asynctool.agent import DONE, OutputLimit
from streampilot_benchmarks.asynctool.policy import StreamPilot


@pytest.fixture
def native(monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[3] / "eval"))
    import asynctool_native

    return asynctool_native


def reply(name, args):
    return {
        "model": QWEN4,
        "choices": [
            {
                "finish_reason": "tool_calls",
                "message": {
                    "role": "assistant",
                    "content": None,
                    "tool_calls": [
                        {
                            "type": "function",
                            "id": "fc1",
                            "function": {"name": name, "arguments": args},
                        }
                    ],
                },
            }
        ],
        "usage": {"prompt_tokens": 8, "completion_tokens": 5, "total_tokens": 13},
    }


def doc():
    return {
        "name": "send_message",
        "description": "Send a message.",
        "parameters": {
            "type": "dict",
            "properties": {"body": {"type": "string"}},
            "required": ["body"],
        },
        "response": {"type": "boolean"},
    }


def public():
    return [
        {
            "role": "system",
            "content": "Use tools. If you decide to invoke a function ... can invoke.\n"
            + json.dumps([doc(), doc()]),
        },
        {
            "role": "user",
            "content": "{id:'a',question:'First'}{id:'b',question:'Second'}",
        },
    ]


def test_native_schema_does_not_rewrite_arguments(native):
    d = doc()
    original = deepcopy(d)
    tools = native.functions([d, d], ["a", "b"])
    assert d == original
    assert [t["function"]["name"] for t in tools] == ["send_message", "finish"]
    schema = tools[0]["function"]["parameters"]
    assert schema["properties"]["task_id"]["enum"] == ["a", "b"]
    assert schema["required"] == ["task_id", "body"]
    assert native.field({"type": "array", "items": {"type": "float"}}) == {
        "type": "array",
        "items": {"type": "number"},
    }
    assert json.loads(
        native.extract(reply("send_message", '{"task_id":"a","body":1}'))
    ) == {"func_name": "send_message", "id": "a", "params": {"body": 1}}
    with pytest.raises(ValueError):
        native.functions([d, dict(d, description="conflicts")], ["a"])


def test_only_one_native_call_can_finish(native):
    ok = reply("finish", json.dumps(DONE))
    assert json.loads(native.extract(ok)) == DONE
    assert native.extract(reply("finish", '{"task_id":"a"}')) == "{}"
    assert (
        native.extract(reply("finish", '{"content":"x","content":"ALL COMPLETED"}'))
        == "{}"
    )
    msg = ok["choices"][0]["message"]
    msg["tool_calls"] *= 2
    assert native.extract(ok) == "{}"
    msg.pop("tool_calls")
    msg["content"] = json.dumps(DONE)
    assert native.extract(ok) == "{}"
    ok["choices"][0]["finish_reason"] = "length"
    ok["usage"].update(completion_tokens=1024, total_tokens=1032)
    assert isinstance(native.extract(ok), OutputLimit)


def test_both_arms_use_the_same_native_tools_and_budget(native):
    msgs = public()
    original = deepcopy(msgs)
    base = native.wire(msgs, [])
    treatment = native.wire(StreamPilot(None).request(msgs), [])
    assert msgs == original
    assert base.pop("messages")[0] == treatment["messages"][0]
    prompt = treatment.pop("messages")[1]["content"]
    assert "[StreamPilot]" in prompt and "one JSON call" not in prompt
    assert base == treatment
    assert not base["parallel_tool_calls"]
    assert base["tool_choice"] == "required"
    assert base["max_tokens"] == 1024


def test_veto_spends_a_turn_without_minting_feedback(native, monkeypatch):
    msgs = public()
    action = reply("send_message", '{"task_id":"a","body":"hi"}')
    answers = iter([action, action, reply("finish", json.dumps(DONE))])
    seen = []

    def issue(body):
        seen.append(json.loads(body))
        return next(answers)

    monkeypatch.setattr(native, "request", issue)
    model = native.Native()
    policy = StreamPilot(model)
    first = policy.inference(msgs)["response"]
    wait = json.dumps({"role": "tool", "content": "waiting"})
    msgs.extend(
        [{"role": "assistant", "content": first}, {"role": "user", "content": wait}]
    )
    assert json.loads(policy.inference(msgs)["response"]) == DONE
    assert policy.skipped == 1
    assert len(seen) == len(model.turns) == 3
    assert seen[1]["messages"][:-1] == seen[2]["messages"][:-1]
    assert seen[2]["messages"][-2] == {
        "role": "tool",
        "tool_call_id": "fc1",
        "content": wait,
    }
    assert "Blocked:" in seen[2]["messages"][-1]["content"]
    replay = StreamPilot(native.Native(model.turns))
    replay.inference(msgs[:2])
    replay.inference(msgs)
    assert replay.turns == policy.turns
    with pytest.raises(ValueError, match="request changed"):
        native.Native(model.turns).inference(public())


@pytest.fixture
def report(monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[3] / "eval"))
    import asynctool_native_report

    return asynctool_native_report


def test_binary_comparison_uses_only_discordant_pairs(report):
    a = [{"x": i} for i in (0, 1, 1, 0, 0)]
    b = [{"x": i} for i in (1, 1, 1, 0, 1)]
    assert report.effect(a, b, "x") == {
        "only_pilot": 2,
        "only_baseline": 0,
        "delta_pp": 40,
        "p": 0.5,
    }
    assert report.mcnemar(58, 40) == pytest.approx(0.085, abs=0.001)
    assert report.mcnemar(0, 0) == 1


def test_bootstrap_keeps_pairs_together(report):
    a = [dict.fromkeys(report.USAGE, i) for i in (1, 3, 512, 2)]
    b = [dict.fromkeys(report.USAGE, i) for i in (2, 4, 513, 3)]
    result = report.interval(a, b)
    assert result["calls"] == {"delta_mean": 1, "lower": 1, "upper": 1}


def test_incomplete_native_population_fails_closed(report, tmp_path):
    path = tmp_path / "outcomes.csv"
    path.write_text("id,delay,arm\n")
    with pytest.raises(ValueError, match="incomplete study"):
        report.parse(path)


def test_worker_replay_keeps_pair_order_and_process_boundaries(monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[3] / "eval"))
    import asynctool_native_audit as audit

    monkeypatch.setattr(audit.run, "CLIENTS", 2)
    assignments = [(0, "baseline", 1), (1, "streampilot", 1), (2, "baseline", 0)]
    rows = []
    for (i, first, delay), start in zip(assignments, [1, 1, 4], strict=True):
        for arm in audit.run.ARMS:
            rows.append(
                {
                    "index": i,
                    "arm": arm,
                    "delay": delay,
                    "started": start + (arm != first),
                    "elapsed": 1,
                }
            )
    groups = audit.worker_groups(assignments, [1, 0, 2], rows)
    assert groups == [
        [(0, "baseline", 1), (0, "streampilot", 1)],
        [
            (1, "streampilot", 1),
            (1, "baseline", 1),
            (2, "baseline", 0),
            (2, "streampilot", 0),
        ],
    ]
    with pytest.raises(ValueError, match="before assignment"):
        audit.worker_groups(assignments, [2, 1, 0], rows)
    with pytest.raises(ValueError, match="completion order"):
        audit.worker_groups(assignments, [1, 1, 2], rows)
    rows[-2]["started"] = 2
    with pytest.raises(ValueError, match="overlap"):
        audit.worker_groups(assignments, [1, 0, 2], rows)
