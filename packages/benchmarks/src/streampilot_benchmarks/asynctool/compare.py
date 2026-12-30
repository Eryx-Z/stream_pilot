"""Compare two saved model runs on the same AsyncTool tasks without inference."""

import argparse
import json
from collections import Counter
from pathlib import Path

from streampilot_benchmarks._json import digest
from streampilot_benchmarks.benchmarks import SOURCES

from .agent import DONE, MODELS, OPTIONS, _unique
from .policy import policy_of, verify_policy
from .runner import trace


def _verify_usage(simple: dict, valid: dict, row: dict, delay: int, limit: int) -> None:
    from .merge import _turns

    turns = list(_turns(simple))
    stop = row["stop"]
    if not 0 < len(turns) <= limit or stop not in {
        "all_completed",
        "invalid_action",
        "turn_limit",
        "guard_limit",
        "guard_stalled",
        "output_limit",
    }:
        raise ValueError(f"模型轮数或停止原因错误 {row['id']}")
    if stop != "output_limit":
        try:
            last = json.loads(turns[-1]["response"], object_pairs_hook=_unique)
        except ValueError:
            last = None
        if (last == DONE) != (stop == "all_completed"):
            raise ValueError(f"停止原因与模型回复不符 {row['id']}")
    try:
        usage = trace(
            {"history_simple": simple, "history_valid": valid, "stop": stop},
            delay,
            limit,
        )
    except RuntimeError as exc:
        raise ValueError(f"模型轨迹不完整 {row['id']}") from exc
    if any(row[k] != v for k, v in usage.items()):
        raise ValueError(f"汇总用量与模型轨迹不符 {row['id']}")


def _check_records(
    folder: Path,
    rows: dict,
    policy: str,
    delay: int,
    limit: int,
    require_trace: bool,
    *,
    version: int,
) -> int:
    """Join upstream scores to saved actions. Repetition is literal within a subtask."""
    (history,) = folder.glob("*/result_valid.json")
    simple = history.with_name("result_simple.json")
    interactions = []
    if simple.exists() or policy == "streampilot" or require_trace:
        interactions = json.loads(simple.read_bytes())["items"]
        if [item["id"] for item in interactions] != list(rows):
            raise ValueError(f"推理记录与汇总任务不一致 {folder}")
        for item in interactions:
            verify_policy(item, policy, version=version, max_turns=limit)
    actions = json.loads(history.read_bytes())["items"]
    groups = json.loads((folder / "process_list.json").read_bytes())
    scored = [item for group in groups for item in group]
    processes = {s["id"]: s["sub_task"] for s in scored}
    if (
        [item["id"] for item in actions] != list(rows)
        or len(scored) != len(rows)
        or processes.keys() != rows.keys()
    ):
        raise ValueError(f"评分器与调用记录的任务不一致 {folder}")
    repeated = 0
    for i, item in enumerate(actions):
        key = item["id"]
        if interactions:
            _verify_usage(interactions[i], item, rows[key], delay, limit)
        subs = processes[key]
        valid = item["valid"]
        calls = [
            (subtask, invocation)
            for group in valid["valid_data"]["current_model_response_extract"]
            for subtask, values in group.items()
            for invocation in values
        ]
        passed = sum(
            s["check_execute_result"]["valid"] is True
            and s["check_class_instance"]["valid"] is True
            for s in subs
        )
        if (
            len(calls) != rows[key]["calls"]
            or len(subs) != rows[key]["subtask_count"]
            or passed != rows[key]["subtasks_passed"]
            or [s["id"] for s in subs] != [s["id"] for s in valid["raw_data"]]
        ):
            raise ValueError(f"任务得分或调用数与原记录不符 {key}")
        repeated += len(calls) - len(set(calls))
    return repeated


def _load(
    folder: Path, delay: int, *, require_trace: bool = False
) -> tuple[dict, dict, dict]:
    raw = json.loads((folder / "summary.json").read_bytes())
    config = json.loads((folder / "config.json").read_bytes())
    policy = policy_of(raw)
    if (
        policy != policy_of(config)
        or ("policy" in raw) != ("policy" in config)
        or raw.get("policy_version") != config.get("policy_version")
    ):
        raise ValueError(f"运行配置和汇总策略不一致 {folder}")
    settings = {
        key: raw[key]
        for key in (
            "source",
            "model",
            "generation",
            "max_turns",
            "input_sha256",
            "base_url",
        )
    }
    if "policy_version" in raw:
        settings["policy_version"] = raw["policy_version"]
    expected = {**settings, "mode": "model", "offline": False, "delay": delay}
    rows = {row["id"]: row for row in raw["tasks"]}
    if (
        not rows
        or raw["source"] != SOURCES["asynctool"][1]
        or raw["model"] not in MODELS
        or raw["generation"] != OPTIONS
        or any(raw[k] != v or config[k] != v for k, v in expected.items())
        or list(rows) != config["task_ids"]
        or len(rows) != len(raw["tasks"])
        or config["runner"]["filter_func"] is not True
    ):
        raise ValueError(f"不完整的模型运行或延迟设置有误 {folder}")
    for row in rows.values():
        if not (
            0 <= row["subtasks_passed"] <= row["subtask_count"]
            and row["subtask_count"] > 0
            and row["acc_final"] == int(row["subtasks_passed"] == row["subtask_count"])
            and row["returned"] == max(0, row["calls"] - delay)
        ):
            raise ValueError(f"任务汇总与子任务或回调不符 {row['id']}")
    counts = {
        "task_count": len(rows),
        "passed": sum(row["acc_final"] for row in rows.values()),
        "subtask_count": sum(row["subtask_count"] for row in rows.values()),
        "subtasks_passed": sum(row["subtasks_passed"] for row in rows.values()),
    }
    if any(raw[key] != value for key, value in counts.items()):
        raise ValueError(f"汇总与逐题结果不符 {folder}")
    return (
        {**settings, "policy": policy},
        rows,
        {
            **counts,
            "calls": sum(row["calls"] for row in rows.values()),
            "returned": sum(row["returned"] for row in rows.values()),
            "repeated_calls": _check_records(
                folder,
                rows,
                policy,
                delay,
                settings["max_turns"],
                require_trace,
                version=raw.get("policy_version", 1),
            ),
            "stops": dict(Counter(row["stop"] for row in rows.values())),
            "summary_canonical_sha256": digest(raw),
        },
    )


def compare(immediate: Path, delayed: Path) -> dict:
    left, first, totals0 = _load(immediate, 0)
    right, second, totals1 = _load(delayed, 1)
    if (
        left != right
        or list(first) != list(second)
        or any(
            first[key]["subtask_count"] != second[key]["subtask_count"] for key in first
        )
    ):
        raise ValueError("两次运行须使用同一策略、模型、参数和任务顺序")
    if left["policy"] == "baseline":
        # Keep the published baseline comparison byte-for-byte reproducible.
        del left["policy"]
    outcomes = {"both": [], "immediate_only": [], "delayed_only": [], "neither": []}
    labels = (("neither", "delayed_only"), ("immediate_only", "both"))
    for key, row in first.items():
        label = labels[int(row["acc_final"])][int(second[key]["acc_final"])]
        outcomes[label].append(key)
    return {
        "settings": left,
        "immediate": totals0,
        "delayed": totals1,
        "paired_task_ids": outcomes,
    }


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(
        prog="streampilot-benchmarks asynctool compare",
        description="逐题配对 AsyncTool 即时和延迟模型结果",
    )
    parser.add_argument("--immediate", type=Path, required=True)
    parser.add_argument("--delayed", type=Path, required=True)
    parser.add_argument("--out", type=Path)
    args = parser.parse_args(argv)
    try:
        result = compare(args.immediate, args.delayed)
        text = json.dumps(result, indent=2, ensure_ascii=False, allow_nan=False)
        if args.out:
            args.out.parent.mkdir(parents=True, exist_ok=True)
            with args.out.open("x") as stream:
                stream.write(text + "\n")
        print(text)
        return 0
    except (ValueError, KeyError, TypeError, OSError) as exc:
        parser.error(str(exc))
