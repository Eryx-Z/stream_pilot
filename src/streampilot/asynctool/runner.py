"""Run stock AsyncTool, checking coverage before publishing any scores."""

import json
import os
import sys
from contextlib import redirect_stderr
from pathlib import Path
from statistics import fmean

from .agent import OPTIONS, Calls, Local, Offline, reference_steps
from .policy import StreamPilot, is_skip, policy_of, skipped_usage

METRICS = ("acc_task", "acc_config", "acc_final", "func_f1score", "param_f1score")


def summarize(tasks: list[dict], groups: list[dict], traces: dict) -> dict:
    """EvalResult groups by class, so join on task ID, never CSV row order."""
    expected = {q["id"]: q["raw_data"] for q in tasks}
    rows = {}
    for group in groups:
        acc = group["acc"]
        processes = group["process_list"]
        if not processes or any(len(v) != len(processes) for v in acc.values()):
            raise ValueError("评测结果行数不一致")
        for i, process in enumerate(processes):
            key = process["id"]
            if key in rows or key not in expected:
                raise ValueError("评测任务重复或未知")
            subtasks = process["sub_task"]
            if [s["id"] for s in subtasks] != [s["id"] for s in expected[key]]:
                raise ValueError("评测子任务不匹配")
            for sub, reference in zip(subtasks, expected[key], strict=True):
                for name in (
                    "check_func_call",
                    "check_execute_result",
                    "check_class_instance",
                ):
                    if (
                        "f1_error" in sub
                        or "error" in sub[name]
                        or type(sub[name]["valid"]) is not bool
                    ):
                        raise ValueError("子任务评测异常")
                if sub["check_execute_result"].get("total_count") != len(
                    reference["ground_truth"]
                ):
                    raise ValueError("参考调用未完整评测")
            by_task = [int(s["check_execute_result"]["valid"]) for s in subtasks]
            by_config = [int(s["check_class_instance"]["valid"]) for s in subtasks]
            final = [a and b for a, b in zip(by_task, by_config, strict=True)]
            metrics = {k: acc[k][i] for k in METRICS}
            if not all(0 <= x <= 1 for x in metrics.values()):
                raise ValueError("评测指标无效")
            for name, values in (
                ("acc_task", by_task),
                ("acc_config", by_config),
                ("acc_final", final),
            ):
                if acc[name + "_all"][i] != values or metrics[name] != int(all(values)):
                    raise ValueError("任务与子任务评测结果不一致")
            rows[key] = {
                "id": key,
                **traces[key],
                **metrics,
                "subtask_count": len(final),
                "subtasks_passed": sum(final),
            }
    if not rows or rows.keys() != expected.keys() or len(rows) != len(tasks):
        raise ValueError("未覆盖全部任务")
    return {
        "task_count": len(rows),
        "passed": sum(r["acc_final"] for r in rows.values()),
        **{k: fmean(r[k] for r in rows.values()) for k in METRICS},
        "subtask_count": sum(r["subtask_count"] for r in rows.values()),
        "subtasks_passed": sum(r["subtasks_passed"] for r in rows.values()),
        "tasks": [rows[key] for key in expected],
    }


def trace(result: dict, delay: int, max_turns: int) -> dict:
    simple = result["history_simple"]
    log = simple["interaction_log"]
    if any("error" in event for event in log["current_interaction_log"]):
        raise RuntimeError("模型调用或执行异常，请检查 result_simple.json")
    entries = log.get("streampilot", [])
    skipped = [skipped_usage(t) for t in entries if is_skip(t)]
    submitted = len(simple["result"])
    turns = submitted + len(skipped)
    decision = entries[-1].get("guard", {}).get("decision") if entries else None
    calls = result["history_valid"]["valid"]["valid_data"][
        "current_model_response_extract"
    ]
    count = sum(len(values) for item in calls for values in item.values())
    # Stock user messages contain comma-separated JSON tool results and waits.
    tools = [
        tool
        for event in log["inference_data"][2:]
        if event["role"] == "user"
        for tool in json.loads("[" + event["content"] + "]")
    ]
    returned = sum("id" in tool for tool in tools)
    if (
        submitted != count + int(result["stop"] != "turn_limit")
        or turns > max_turns
        or (decision == "limit") != (result["stop"] == "guard_limit")
        or (decision == "stalled") != (result["stop"] == "guard_stalled")
        or (decision == "stalled" and turns >= max_turns)
        or (result["stop"] == "output_limit") != (log.get("finish_reason") == "length")
        or (
            result["stop"] == "output_limit"
            and simple["output_token_count"][-1:] != [OPTIONS["max_tokens"]]
        )
        or (result["stop"] in ("turn_limit", "guard_limit") and turns != max_turns)
        or returned != max(count - delay, 0)
        or len(tools) != returned + count * delay
        or any(
            len(simple[k]) != submitted
            for k in ("input_token_count", "output_token_count", "latency")
        )
    ):
        raise RuntimeError("交互记录不完整")
    return {
        "stop": result["stop"],
        "turns": turns,
        "calls": count,
        "returned": returned,
        "input_tokens": sum(simple["input_token_count"])
        + sum(t["input_tokens"] for t in skipped),
        "output_tokens": sum(simple["output_token_count"])
        + sum(t["output_tokens"] for t in skipped),
        "inference_seconds": sum(simple["latency"])
        + sum(t["latency"] for t in skipped),
    }


def execute(
    source: Path, out: Path, tasks: list[dict], mode: str, local: Local | None
) -> dict:
    # The verified checkout supplies top-level Python modules, even for eval.
    os.environ["PYTHON_DOTENV_DISABLED"] = "1"
    sys.dont_write_bytecode = True
    sys.path.insert(0, str((source / "AsyncTool").resolve()))
    # Keep import diagnostics (including the pinned suite's SyntaxWarning)
    # with upstream.log, separate from progress on stderr.
    with redirect_stderr(sys.stdout):
        from evalResult import EvalResult
        from runner import HistoryManager, Runner

    class Benchmark(Runner):
        def _init_ModelHandler(self):
            return local

        def _init_historyManager(self):
            return HistoryManager(str(out), self.runner_model_name)

        def run_one_task(self, query, pool, model, extractor, process):
            steps = [reference_steps(task) for task in query["raw_data"]]
            calls = Calls(extractor, steps)
            # Upstream counts only submitted turns. Debit a declined model
            # decision from this task's remaining allowance before dispatch.
            max_epoch = self.runner_max_interact_epoch

            def debit():
                self.runner_max_interact_epoch -= 1

            if mode != "model":
                model = Offline(steps if mode == "reference" else [])
            elif policy_of(self.config) == "streampilot":
                model = StreamPilot(
                    model,
                    version=self.config.get("policy_version", 1),
                    max_turns=max_epoch + 1,
                    on_skip=debit,
                )
            try:
                result = super().run_one_task(query, pool, model, calls, process)
            finally:
                self.runner_max_interact_epoch = max_epoch
            result["stop"] = calls.stop
            log = result["history_simple"]["interaction_log"]
            if isinstance(model, StreamPilot):
                log["streampilot"] = model.turns
            if calls.stop == "output_limit":
                log["finish_reason"] = "length"
            return result

    runner = Benchmark(str(out / "config.json"))
    traces = {}
    try:
        for index, query in enumerate(tasks):
            item = runner.process_single_task(index, query)
            if not item["success"]:
                raise RuntimeError(f"任务 {index + 1} 运行失败")
            runner.save_task_result(item)
            detail = trace(
                item["result"], runner.min_time, runner.runner_max_interact_epoch + 1
            )
            if mode != "model" and detail["stop"] != "all_completed":
                raise RuntimeError("离线对照轨迹不完整")
            traces[query["id"]] = detail
            print(
                f"{index + 1}/{len(tasks)} {query['id']} {detail['stop']}",
                file=sys.stderr,
                flush=True,
            )
    finally:
        saved = runner.historyManager.save_history()
    for name in ("simple", "valid", "detail"):
        history = json.loads(Path(saved[name]).read_text())
        if history["count"] != len(tasks) or [
            r["id"] for r in history["items"]
        ] != list(traces):
            raise ValueError("上游历史记录缺失或错位")
    evaluator = EvalResult(str(out))
    groups = evaluator.eval_process(str(out))
    report = summarize(tasks, groups, traces)
    evaluator.save_result(groups, str(out))
    if mode != "model" and report["acc_final"] != int(mode == "reference"):
        raise ValueError("离线对照的任务成功率异常")
    return report
