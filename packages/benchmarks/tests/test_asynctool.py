"""Only stubs and local fixtures. The upstream environment is opt-in."""

import ast
import json
from types import SimpleNamespace

import pytest
from streampilot.providers.endpoints import QWEN4, default_endpoint

from streampilot_benchmarks.asynctool import __main__ as cli
from streampilot_benchmarks.asynctool import agent
from streampilot_benchmarks.asynctool.runner import summarize, trace

URL = default_endpoint(QWEN4)
TASK = {"id": "a", "ground_truth": ["echo(content='a')", "pwd()"]}


def fake_extractor():
    return SimpleNamespace(
        mark2id=None,
        mark2func=None,
        input_extract=lambda data: SimpleNamespace(functions=[data]),
    )


def test_reference_round_robins_and_negative_stops():
    other = {"id": "b", "ground_truth": ["pwd()"]}
    control = agent.Offline([agent.reference_steps(t) for t in (TASK, other)])
    steps = [control.inference([])["response"] for _ in range(4)]
    assert [s["id"] for s in steps[:-1]] == ["a", "b", "a"]
    assert steps[-1] == agent.DONE == agent.Offline([]).inference([])["response"]


def test_calls_escape_strings_and_reject_host_writes():
    steps = agent.reference_steps(TASK)
    calls = agent.Calls(fake_extractor(), [steps])
    content = 'line 1\n"line 2", file_path="report.txt'
    action = {**steps[0], "params": {"content": content}}
    result = calls.input_extract(json.dumps(action)).functions[0]
    assert ast.literal_eval(f'"{result["params"]["content"]}"') == content

    write = {
        "id": "a",
        "func_name": "integer_list_to_string",
        "params": {"file_path": "out"},
    }
    for bad in (
        json.dumps({**steps[0], "id": "unknown"}),
        json.dumps({**steps[0], "func_name": "not_listed"}),
        json.dumps({**steps[0], "params": {"bad key": "x"}}),
        '{"id":"a","func_name":"pwd","params":{},"id":"a"}',
        "pwd()",
        json.dumps(write),
    ):
        guarded = agent.Calls(fake_extractor(), [steps + [write]])
        assert guarded.input_extract(bad) is None
        assert guarded.stop == "invalid_action"
    for raw in (
        "integer_list_to_string(integer_list=[1], file_path='out')",
        "echo(content=pwd())",
    ):
        with pytest.raises(ValueError):
            agent.reference_steps({**TASK, "ground_truth": [raw]})


@pytest.mark.parametrize(
    "url", ["https://example.org/v1", "http://localhost:8000/v1", URL + "?key=token"]
)
def test_reject_non_literal_or_remote_urls(url):
    with pytest.raises(ValueError):
        agent.Local(QWEN4, url, 60)


def test_local_chat_payload_and_no_fallback(monkeypatch):
    reply = {
        "model": QWEN4,
        "choices": [
            {"message": {"content": json.dumps(agent.DONE)}, "finish_reason": "stop"}
        ],
        "usage": {"prompt_tokens": 3, "completion_tokens": 1},
    }
    requests = []
    response = SimpleNamespace(status=200, read=lambda size: json.dumps(reply).encode())

    class FakeConnection:
        def __init__(self, host, port, timeout):
            assert (host, port, timeout) == ("127.0.0.1", 18084, 60)

        def request(self, method, path, payload, headers):
            assert (method, path) == ("POST", "/v1/chat/completions")
            assert headers == {"Content-Type": "application/json"}
            requests.append(json.loads(payload))

        def getresponse(self):
            return response

        def close(self):
            pass

    monkeypatch.setattr(agent, "HTTPConnection", FakeConnection)
    model = agent.Local(QWEN4, URL, 60)
    messages = [{"role": "user", "content": "question"}]
    assert model.inference(messages)["input_tokens"] == 3
    assert requests == [{"messages": messages, "model": QWEN4, **agent.OPTIONS}]
    assert requests[0]["chat_template_kwargs"] == {"enable_thinking": False}
    reply["model"] = "other"
    with pytest.raises(ValueError):
        model.inference(messages)
    reply["model"] = QWEN4
    reply["choices"][0]["finish_reason"] = "length"
    with pytest.raises(ValueError):
        model.inference(messages)
    reply["usage"]["completion_tokens"] = agent.OPTIONS["max_tokens"]
    limited = model.inference(messages)
    text = limited["response"]
    assert isinstance(text, agent.OutputLimit)
    assert json.loads(text) == agent.DONE
    calls = agent.Calls(fake_extractor(), [agent.reference_steps(TASK)])
    assert calls.input_extract(text) is None
    assert calls.stop == "output_limit"
    reply["model"] = "other"
    with pytest.raises(ValueError):
        model.inference(messages)
    response.status = 301
    with pytest.raises(RuntimeError):
        model.inference(messages)
    assert len(requests) == 6


def test_trace_requires_complete_interactions():
    log = {
        "current_interaction_log": [],
        "inference_data": [
            {},
            {},
            {"role": "assistant"},
            {"role": "user", "content": '{"role":"tool","content":"wait"}'},
        ],
    }
    result = {
        "stop": "all_completed",
        "history_simple": {
            "result": ["{}", "{}"],
            "input_token_count": [2, 3],
            "output_token_count": [1, 1],
            "latency": [0.1, 0.1],
            "interaction_log": log,
        },
        "history_valid": {
            "valid": {
                "valid_data": {"current_model_response_extract": [{"a": ["pwd()"]}]}
            }
        },
    }
    assert trace(result, 1, 26)["returned"] == 0
    result["stop"] = "output_limit"
    with pytest.raises(RuntimeError):
        trace(result, 1, 26)
    log["finish_reason"] = "length"
    with pytest.raises(RuntimeError):
        trace(result, 1, 26)
    result["history_simple"]["output_token_count"][-1] = 1024
    assert trace(result, 1, 26)["calls"] == 1
    assert trace(result, 1, 26)["stop"] == "output_limit"
    with pytest.raises(RuntimeError):
        trace(result, 0, 26)
    log["current_interaction_log"].append({"error": "inference failed"})
    with pytest.raises(RuntimeError):
        trace(result, 1, 26)


def group(key, passed):
    subtask = {
        "id": "a",
        "check_func_call": {"valid": bool(passed)},
        "check_execute_result": {"valid": bool(passed), "total_count": 2},
        "check_class_instance": {"valid": True},
    }
    return {
        "acc": {
            "acc_task": [passed],
            "acc_config": [1],
            "acc_final": [passed],
            "acc_task_all": [[passed]],
            "acc_config_all": [[1]],
            "acc_final_all": [[passed]],
            "func_f1score": [passed],
            "param_f1score": [passed],
        },
        "process_list": [{"id": key, "sub_task": [subtask]}],
    }


def test_join_scores_by_id_and_refuse_partial_assessments():
    tasks = [{"id": key, "raw_data": [TASK]} for key in ("x", "y")]
    x, y = group("x", 1), group("y", 0)
    traces = {"x": {}, "y": {}}
    summary = summarize(tasks, [y, x], traces)
    assert summary["passed"] == 1
    assert summary["acc_final"] == 0.5
    assert [r["id"] for r in summary["tasks"]] == ["x", "y"]
    for bad in ([], [x], [x, x], [x, group("wrong", 0)]):
        with pytest.raises(ValueError):
            summarize(tasks, bad, traces)
    y["process_list"][0]["sub_task"][0]["f1_error"] = "failed"
    with pytest.raises(ValueError):
        summarize(tasks, [x, y], traces)
    y["process_list"][0]["sub_task"].clear()
    with pytest.raises(ValueError):
        summarize(tasks, [x, y], traces)


def test_matching_calls_with_wrong_state_do_not_pass():
    tasks = [{"id": "x", "raw_data": [TASK]}]
    scores = group("x", 1)
    sub = scores["process_list"][0]["sub_task"][0]
    sub["check_class_instance"]["valid"] = False
    for field in ("acc_config", "acc_final"):
        scores["acc"][field] = [0]
        scores["acc"][field + "_all"] = [[0]]
    report = summarize(tasks, [scores], {"x": {}})
    assert report["acc_task"] == 1
    assert report["passed"] == report["subtasks_passed"] == 0
    scores["acc"]["acc_final_all"] = [[1]]
    with pytest.raises(ValueError):
        summarize(tasks, [scores], {"x": {}})


def test_cli_input_binding_and_no_score_on_failure(tmp_path, monkeypatch):
    path = tmp_path / "AsyncTool/data/bench/712/bench.json"
    path.parent.mkdir(parents=True)
    path.write_text(json.dumps([TASK]))
    assert cli.load_tasks(tmp_path, path.read_bytes(), None) == [TASK]
    for rows in ([], [{}], [TASK, TASK], [{**TASK, "ground_truth": ["pwd()"]}]):
        with pytest.raises(ValueError):
            cli.load_tasks(tmp_path, json.dumps(rows).encode(), None)

    monkeypatch.setattr(cli, "verify_source", lambda suite, source: "sha")

    def failed(source, out, tasks, mode, local):
        assert tasks == [TASK] and mode == "reference" and local is None
        raise RuntimeError("failed")

    monkeypatch.setattr(cli, "execute", failed)
    out = tmp_path / "out"
    args = [
        "--mode",
        "reference",
        "--source",
        str(tmp_path),
        "--input",
        str(path),
        "--out",
        str(out),
    ]
    with pytest.raises(RuntimeError):
        cli.main(args)
    assert json.loads((out / "config.json").read_text())["offline"]
    assert (out / "failed.json").is_file()
    assert not (out / "summary.json").exists()
    with pytest.raises(FileExistsError):
        cli.main(args)
