"""Exercise the merge CLI without requiring upstream packages or a model server."""

import json
from hashlib import sha256
from types import SimpleNamespace

import pytest
from streampilot.providers.endpoints import QWEN4

from streampilot_benchmarks import contrast
from streampilot_benchmarks.asynctool import __main__ as cli
from streampilot_benchmarks.asynctool import agent, merge
from streampilot_benchmarks.asynctool.compare import compare
from streampilot_benchmarks.asynctool.policy import StreamPilot
from streampilot_benchmarks.asynctool.runner import METRICS, summarize, trace
from streampilot_benchmarks.benchmarks import SOURCES


def read(path):
    return json.loads(path.read_bytes())


def simulate(source, out, tasks, mode, local):
    """Stand in for the optional runner, with one completed call and one truncation."""
    config = read(out / "config.json")
    assert mode == "model"
    delay = config["delay"]
    folder = out / QWEN4.replace("/", "_")
    folder.mkdir()
    histories = {"simple": [], "detail": [], "valid": []}
    groups, traces = [], {}
    for task in tasks:
        key = task["id"]
        action = json.dumps({"id": key, "func_name": "pwd", "params": {}})
        scripted = {
            "a": [action, json.dumps(agent.DONE)],
            "b": [json.dumps(agent.DONE)],
            "截断": [agent.OutputLimit("")],
        }[key]
        model = local
        if isinstance(local, agent.Local):
            answers = iter(scripted)
            model = SimpleNamespace(
                inference=lambda messages, answers=answers: {"response": next(answers)}
            )
        if config.get("policy") == "streampilot":
            model = StreamPilot(model, version=config.get("policy_version", 1))
        query = f"{{id:'{key}',question:'Check this directory.'}}"
        events = [{"role": "system"}, {"role": "user", "content": query}]
        replies = [model.inference(events)["response"]]
        called = replies[0] == action
        if called:
            tool = (
                {"role": "tool", "content": "wait"}
                if delay
                else {
                    "role": "tool",
                    "id": key,
                    "function name": "pwd()",
                    "response": "home",
                }
            )
            events.extend(
                [
                    {"role": "assistant", "content": action},
                    {"role": "user", "content": json.dumps(tool)},
                ]
            )
            # The stock executor can change nested initial_config during a run.
            if not delay:
                task["raw_data"][0]["initial_config"]["seen"] = True
            replies.append(model.inference(events)["response"])
        limited = isinstance(replies[-1], agent.OutputLimit)
        events.append({"role": "assistant", "content": replies[-1]})
        log = {"current_interaction_log": events, "inference_data": events}
        if isinstance(model, StreamPilot):
            log["streampilot"] = model.turns
        if limited:
            log["finish_reason"] = "length"
        simple = {
            "id": key,
            "result": replies,
            "latency": [0.5] * len(replies),
            "input_token_count": [30] * len(replies),
            "output_token_count": [1024] if limited else [10] * len(replies),
            "interaction_log": log,
        }
        valid = {
            "id": key,
            "valid": {
                "raw_data": task["raw_data"],
                "valid_data": {
                    "current_model_response_extract": [{key: ["pwd()"]}]
                    if called
                    else []
                },
            },
        }
        histories["simple"].append(simple)
        histories["valid"].append(valid)
        histories["detail"].append({"id": key})
        result = {
            "stop": "output_limit" if limited else "all_completed",
            "history_simple": simple,
            "history_valid": valid,
        }
        traces[key] = trace(result, delay, config["max_turns"])
        sub = {
            "id": key,
            "check_func_call": {"valid": called},
            "check_execute_result": {"valid": called, "total_count": 1},
            "check_class_instance": {"valid": called, "gt_class_instance": str(out)},
        }
        acc = {name: [int(called)] for name in METRICS}
        for name in ("acc_task_all", "acc_config_all", "acc_final_all"):
            acc[name] = [[int(called)]]
        groups.insert(0, {"process_list": [{"id": key, "sub_task": [sub]}], "acc": acc})
    for kind, items in histories.items():
        cli.write(
            folder / f"result_{kind}.json",
            {"items": items, "type": kind, "count": len(tasks)},
        )
    cli.write(out / "process_list.json", [g["process_list"] for g in groups])
    return summarize(tasks, groups, traces)


@pytest.fixture
def suite(tmp_path, monkeypatch):
    url, revision, data, _ = SOURCES["asynctool"]
    original = tmp_path / data
    original.parent.mkdir(parents=True)
    tasks = [
        {
            "id": key,
            "raw_data": [{"id": key, "initial_config": {}, "ground_truth": ["pwd()"]}],
        }
        for key in ("a", "b", "截断")
    ]
    original.write_text(json.dumps(tasks))
    monkeypatch.setitem(
        SOURCES,
        "asynctool",
        (url, revision, data, sha256(original.read_bytes()).hexdigest()),
    )
    for module in (cli, merge):
        monkeypatch.setattr(module, "verify_source", lambda suite, path: revision)
        monkeypatch.setattr(module, "execute", simulate)
    shards = [[], []]
    for delay in (0, 1):
        for index, subset in enumerate((tasks[:1], tasks[1:])):
            path = tmp_path / f"input-{index}.json"
            path.write_text(json.dumps(subset, indent=2, ensure_ascii=False) + "\n")
            folder = tmp_path / f"shard-{delay}-{index}"
            cli.main(
                [
                    "--mode",
                    "model",
                    "--source",
                    str(tmp_path),
                    "--delay",
                    str(delay),
                    "--input",
                    str(path),
                    "--out",
                    str(folder),
                ]
            )
            shards[delay].append(folder)
    return original, shards


@pytest.fixture
def scheduled(tmp_path, suite):
    _, baseline = suite
    shards = [[], []]
    for delay in (0, 1):
        for index, part in enumerate(baseline[delay]):
            folder = tmp_path / f"pilot-{delay}-{index}"
            cli.main(
                [
                    "--mode",
                    "model",
                    "--policy",
                    "streampilot",
                    "--source",
                    str(tmp_path),
                    "--delay",
                    str(delay),
                    "--input",
                    read(part / "config.json")["runner"]["input_path"],
                    "--out",
                    str(folder),
                ]
            )
            shards[delay].append(folder)
    return shards


def test_merged_replay_scores_all_tasks_in_order_and_compares(
    tmp_path, suite, monkeypatch
):
    original, shards = suite
    outputs = [tmp_path / "immediate", tmp_path / "delayed"]
    replays = []

    def score(source, out, tasks, mode, local):
        assert not isinstance(local, agent.Local)
        replays.append([t["id"] for t in tasks])
        return simulate(source, out, tasks, mode, local)

    monkeypatch.setattr(merge, "execute", score)
    for out, parts in zip(outputs, shards, strict=True):
        merge.main(
            [
                "--source",
                str(tmp_path),
                "--input",
                str(original),
                "--out",
                str(out),
                "--shards",
                *map(str, parts),
            ]
        )
        summary = read(out / "summary.json")
        assert summary["input_sha256"] == sha256(original.read_bytes()).hexdigest()
        assert summary["acc_final"] == 1 / 3
        assert summary["tasks"][-1]["stop"] == "output_limit"
        assert [s["offset"] for s in read(out / "shards.json")["shards"]] == [0, 1]
        with pytest.raises(FileExistsError):
            merge.merge(tmp_path, original, out, parts)
    assert replays == [["a", "b", "截断"]] * 2
    paired = compare(*outputs)
    assert paired["paired_task_ids"]["both"] == ["a"]
    assert paired["immediate"]["returned"] == 1
    assert paired["delayed"]["returned"] == 0


def test_reject_incomplete_or_mixed_runs_before_scoring(tmp_path, suite, monkeypatch):
    original, (left, right) = suite
    monkeypatch.setattr(
        merge, "execute", lambda *args: pytest.fail("unexpected replay")
    )
    out = tmp_path / "out"
    for shards in (
        [],
        left[:1],
        left[::-1],
        [left[0], left[0]],
        left + left,
        [left[0], right[1]],
    ):
        with pytest.raises(ValueError):
            merge.merge(tmp_path, original, out, shards)
    with pytest.raises(ValueError):
        merge.merge(tmp_path, tmp_path / "input-0.json", out, left)
    (left[0] / "failed.json").touch()
    with pytest.raises(ValueError, match="失败"):
        merge.merge(tmp_path, original, out, left)
    (left[1] / "summary.json").unlink()
    with pytest.raises(FileNotFoundError):
        merge.merge(tmp_path, original, out, [right[0], left[1]])
    assert not out.exists()


@pytest.mark.parametrize(
    "name,keys,value",
    [
        ("config", ("source",), "different"),
        ("config", ("generation", "seed"), 0),
        ("config", ("runner", "timeout_seconds"), 333),
        ("config", ("runner", "filter_func"), False),
        ("config", ("runner", "task_nums"), 1),
        ("config", ("input_sha256",), "wrong"),
        ("summary", ("mode",), "negative"),
        ("summary", ("passed",), 42),
        ("summary", ("tasks", 1, "calls"), 42),
        ("result_detail", ("items", 0, "id"), "截断"),
        ("result_simple", ("items", 1, "interaction_log", "finish_reason"), "unknown"),
        ("result_simple", ("items", 1, "output_token_count", 0), 1023),
        (
            "result_valid",
            ("items", 1, "valid", "raw_data", 0, "initial_config"),
            {"seen": True},
        ),
        ("process_list", (0, 0, "sub_task", 0, "check_class_instance", "valid"), True),
    ],
)
def test_reject_changed_shards_without_publishing(tmp_path, suite, name, keys, value):
    original, (shards, _) = suite
    (path,) = shards[1].rglob(name + ".json")
    record = data = read(path)
    for key in keys[:-1]:
        record = record[key]
    record[keys[-1]] = value
    cli.write(path, data)
    with pytest.raises((ValueError, RuntimeError)):
        merge.merge(tmp_path, original, tmp_path / "out", shards)
    assert not (tmp_path / "out").exists()


def test_reject_changed_slice_bytes(tmp_path, suite):
    original, (shards, _) = suite
    path = tmp_path / "input-1.json"
    path.write_text(json.dumps(read(path)))
    with pytest.raises(ValueError, match="输入"):
        merge.merge(tmp_path, original, tmp_path / "out", shards)


def test_keep_original_tool_response_but_require_matching_callback(tmp_path, suite):
    original, (shards, _) = suite
    (path,) = shards[0].glob("*/result_simple.json")
    data = read(path)
    log = data["items"][0]["interaction_log"]
    for field in ("current_interaction_log", "inference_data"):
        event = log[field][3]
        event["content"] = event["content"].replace("home", "previous draw")
    cli.write(path, data)
    out = tmp_path / "out"
    merge.merge(tmp_path, original, out, shards)
    assert read(out / "shards.json")["different_tool_responses"] == ["a"]
    assert read(next(out.glob("*/result_simple.json")))["items"][0] == data["items"][0]
    for field in ("current_interaction_log", "inference_data"):
        event = log[field][3]
        event["content"] = event["content"].replace("pwd()", "other()")
    cli.write(path, data)
    with pytest.raises(ValueError, match="轨迹"):
        merge.merge(tmp_path, original, tmp_path / "wrong", shards)


def test_interrupted_merge_can_retry_same_destination(tmp_path, suite, monkeypatch):
    original, (shards, _) = suite
    out = tmp_path / "out"

    def interrupt(*args):
        raise KeyboardInterrupt

    with monkeypatch.context() as interrupted:
        interrupted.setattr(merge, "execute", interrupt)
        with pytest.raises(KeyboardInterrupt):
            merge.merge(tmp_path, original, out, shards)
    assert not out.exists()
    assert merge.merge(tmp_path, original, out, shards)["task_count"] == 3


@pytest.mark.parametrize(
    ("key", "value"),
    [
        ("input_tokens", -1),
        ("turns", 1000),
        ("stop", "invalid_action"),
        ("stop", "bogus"),
    ],
)
def test_contrast_checks_upstream_usage_and_stops(suite, scheduled, key, value):
    _, baseline = suite
    path = baseline[0][0] / "summary.json"
    data = read(path)
    data["tasks"][0][key] = value
    cli.write(path, data)
    with pytest.raises(ValueError, match="用量|停止原因"):
        contrast.asynctool(baseline[0][0], scheduled[0][0], 0)


def test_contrast_requires_both_traces(suite, scheduled):
    _, baseline = suite
    base = baseline[0][0]
    path = next(base.glob("*/result_simple.json"))
    data = read(path)
    path.unlink()
    with pytest.raises(FileNotFoundError):
        contrast.asynctool(base, scheduled[0][0], 0)
    data["items"][0]["output_token_count"][0] = 1025
    cli.write(path, data)
    with pytest.raises(ValueError, match="用量"):
        contrast.asynctool(base, scheduled[0][0], 0)


def test_rebuild_policy_per_task_and_keep_legacy_comparison(tmp_path, suite, scheduled):
    original, baseline = suite
    runs = []
    for delay in (0, 1):
        # Original Qwen4 shards have no policy field in either manifest.
        for shard in baseline[delay]:
            for name in ("config.json", "summary.json"):
                record = read(shard / name)
                assert record.pop("policy") == "baseline"
                cli.write(shard / name, record)
        old = tmp_path / f"old-{delay}"
        pilot = tmp_path / f"pilot-{delay}"
        legacy = merge.merge(tmp_path, original, old, baseline[delay])
        report = merge.merge(tmp_path, original, pilot, scheduled[delay])
        assert "policy" not in legacy
        assert report["policy"] == "streampilot"
        assert report["policy_version"] == 3
        assert "policy_version" not in legacy
        assert legacy["tasks"] == report["tasks"]
        assert legacy["generation"] == report["generation"] == agent.OPTIONS
        assert legacy["max_turns"] == report["max_turns"] == 26
        simple = read(next(pilot.glob("*/result_simple.json")))["items"]
        schedules = [item["interaction_log"]["streampilot"] for item in simple]
        assert [len(schedule) for schedule in schedules] == [2, 1, 1]
        assert len(schedules[0][-1]["pending"]) == delay
        assert all(not schedule[0]["pending"] for schedule in schedules)
        paired = contrast.asynctool(old, pilot, delay)
        assert paired["agents"]["streampilot"]["policy_version"] == 3
        assert paired["acc_final"]["both"] == 1
        assert paired["acc_final"]["neither"] == 2
        runs.append((old, pilot))
    (old0, pilot0), (old1, pilot1) = runs
    assert "policy" not in compare(old0, old1)["settings"]
    assert compare(pilot0, pilot1)["settings"]["policy"] == "streampilot"
    with pytest.raises(ValueError, match="同一策略"):
        compare(old0, pilot1)


def test_merge_refuses_policy_mix_or_false_labels(tmp_path, suite, scheduled):
    original, (baseline, _) = suite
    pilot = scheduled[0]
    out = tmp_path / "mixed"
    for shards in ([baseline[0], pilot[1]], [pilot[0], baseline[1]]):
        with pytest.raises(ValueError, match="运行设置"):
            merge.merge(tmp_path, original, out, shards)
    for policy in ("unknown", "baseline"):
        for part in pilot:
            for name in ("config.json", "summary.json"):
                cli.write(part / name, {**read(part / name), "policy": policy})
        with pytest.raises(ValueError, match="策略|基线"):
            merge.merge(tmp_path, original, out, pilot)
        with pytest.raises(ValueError, match="策略|基线"):
            compare(pilot[0], scheduled[1][0])
    assert not out.exists()


def test_pilot_replay_verifies_original_prompt_even_for_random_results(
    tmp_path, suite, scheduled
):
    original, _ = suite
    parts = scheduled[0]
    path = next(parts[0].glob("*/result_simple.json"))
    data = read(path)
    item = data["items"][0]
    log = item["interaction_log"]
    for field in ("current_interaction_log", "inference_data"):
        event = log[field][3]
        event["content"] = event["content"].replace("home", "previous draw")
    # Changing recorded callbacks alone leaves an inconsistent request hash.
    out = tmp_path / "full"
    cli.write(path, data)
    with pytest.raises(ValueError, match="逐轮"):
        merge.merge(tmp_path, original, out, parts)
    # A real prior draw also has its own verifiable prompt and request hash.
    original_pilot = StreamPilot(None)
    original_pilot.request(log["inference_data"][:2])
    original_pilot.request(log["inference_data"][:4])
    log["streampilot"] = original_pilot.turns
    cli.write(path, data)
    merge.merge(tmp_path, original, out, parts)
    assert read(out / "shards.json")["different_tool_responses"] == ["a"]
    assert read(next(out.glob("*/result_simple.json")))["items"][0] == item
    log["streampilot"][-1]["guidance"] = "changed prompt"
    cli.write(path, data)
    with pytest.raises(ValueError, match="逐轮"):
        merge.merge(tmp_path, original, tmp_path / "stale", parts)
    with pytest.raises(ValueError, match="逐轮"):
        compare(parts[0], scheduled[1][0])


def test_cannot_relabel_guarded_model_shards_as_the_old_policy(
    tmp_path, suite, scheduled
):
    original, _ = suite
    shards = scheduled[0]
    for name in ("config.json", "summary.json"):
        path = shards[1] / name
        data = read(path)
        data.pop("policy_version")
        cli.write(path, data)
    with pytest.raises(ValueError, match="运行设置"):
        merge.merge(tmp_path, original, tmp_path / "mixed-version", shards)
    with pytest.raises(ValueError, match="逐轮"):
        compare(shards[1], scheduled[1][1])
