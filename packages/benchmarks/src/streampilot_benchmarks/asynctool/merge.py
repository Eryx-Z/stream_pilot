"""Replay complete, ordered AsyncTool shards and score the whole pinned suite offline."""

import argparse
import json
import math
import os
import re
from contextlib import redirect_stderr, redirect_stdout
from hashlib import sha256
from pathlib import Path
from statistics import fmean
from tempfile import TemporaryDirectory

from streampilot_benchmarks._json import digest
from streampilot_benchmarks.benchmarks import ROOT, SOURCES, verify_source

from .__main__ import load_tasks, write
from .agent import OPTIONS, Local, OutputLimit, _unique
from .policy import is_skip, policy_of, skipped_usage, verify_policy
from .runner import METRICS, execute, trace


def _read(path: Path):
    return json.loads(path.read_bytes(), object_pairs_hook=_unique)


def _settings(config: dict, source: str) -> tuple[dict, dict]:
    """Reconstruct the invariant part of the CLI config, even for the first shard."""
    mode, delay, turns = config["mode"], config["delay"], config["max_turns"]
    timeout = config["runner"]["timeout_seconds"]
    if (
        mode not in ("model", "reference", "negative")
        or type(delay) is not int
        or delay not in (0, 1)
        or any(type(v) is not int or v < 1 for v in (turns, timeout))
    ):
        raise ValueError("分片运行参数无效")
    # Validate the name and loopback address. This object never receives requests.
    local = (
        Local(config["model"], config["base_url"], timeout) if mode == "model" else None
    )
    manifest = {
        "source": source,
        "mode": mode,
        "offline": local is None,
        "model": local.model if local else None,
        "base_url": local.base_url if local else None,
        "generation": OPTIONS if local else None,
        "delay": delay,
        "max_turns": turns,
    }
    if "policy" in config:
        manifest["policy"] = policy_of(config)
    if "policy_version" in config:
        manifest["policy_version"] = config["policy_version"]
    runner = {
        "model_name": local.model if local else "OFFLINE_" + mode.upper(),
        "is_local": True,
        "temperature": 0,
        "max_workers": 1,
        "filter_func": True,
        "timeout_seconds": timeout,
        "max_interact_epoch": turns - 1,
        "min_time": delay,
        "max_time": delay,
    }
    return manifest, runner


def _history(folder: Path, kind: str, ids: list[str]) -> list[dict]:
    history = _read(folder / f"result_{kind}.json")
    items = history["items"]
    if (
        history["type"] != kind
        or history["count"] != len(ids)
        or [item["id"] for item in items] != ids
    ):
        raise ValueError(f"分片 {kind} 轨迹未完整覆盖有序任务 {folder}")
    return items


def _checks(folder: Path, ids: list[str]) -> dict:
    # The scorer groups tasks by class. Object reprs contain process-specific addresses.
    checks = {}
    for group in _read(folder / "process_list.json"):
        for item in group:
            for sub in item["sub_task"]:
                state = sub["check_class_instance"]
                state.pop("gt_class_instance", None)
                state.pop("mr_class_instance", None)
            key = item["id"]
            if key in checks:
                raise ValueError(f"评分任务重复 {key}")
            checks[key] = digest(item)
    if checks.keys() != set(ids):
        raise ValueError(f"评分明细缺失或任务不符 {folder}")
    return checks


def _verify_summary(summary: dict, manifest: dict, ids: list[str]) -> None:
    rows = summary["tasks"]
    if [r["id"] for r in rows] != ids:
        raise ValueError("分片汇总任务顺序不符")
    expected = {
        **manifest,
        "task_count": len(rows),
        "passed": sum(r["acc_final"] for r in rows),
        **{k: fmean(r[k] for r in rows) for k in METRICS},
        "subtask_count": sum(r["subtask_count"] for r in rows),
        "subtasks_passed": sum(r["subtasks_passed"] for r in rows),
        "tasks": rows,
    }
    if digest(summary) != digest(expected):
        raise ValueError("分片汇总与运行设置或逐题结果不符")


def _submitted(simple: dict):
    log = simple["interaction_log"]
    limited = "finish_reason" in log
    if limited and log["finish_reason"] != "length":
        raise ValueError("未知的模型停止原因")
    turns = zip(
        simple["result"],
        simple["input_token_count"],
        simple["output_token_count"],
        simple["latency"],
        strict=True,
    )
    for index, (reply, inputs, outputs, latency) in enumerate(turns, 1):
        last = limited and index == len(simple["result"])
        if (
            not isinstance(reply, str)
            or (not last and not reply.strip())
            or any(type(v) is not int or v < 0 for v in (inputs, outputs))
            or outputs > OPTIONS["max_tokens"]
            or (last and outputs != OPTIONS["max_tokens"])
            or type(latency) not in (int, float)
            or not math.isfinite(latency)
            or latency < 0
        ):
            raise ValueError(f"无效的模型回复或用量 {simple['id']}")
        yield {
            "response": OutputLimit(reply) if last else reply,
            "input_tokens": inputs,
            "output_tokens": outputs,
            "latency": latency,
        }


def _turns(simple: dict, *, raw: bool = False):
    """Reinsert charged, non-dispatched proposals in chronological order."""
    submitted = _submitted(simple)
    entries = simple["interaction_log"].get("streampilot")
    if entries is None:
        yield from submitted
        return
    for entry in entries:
        if is_skip(entry):
            yield {**skipped_usage(entry), "response": entry["guard"]["proposal"]}
        else:
            turn = next(submitted, None)
            if turn is None:
                raise ValueError("调度记录多于实际回复")
            if raw and "guard" in entry:
                turn["response"] = entry["guard"]["proposal"]
            yield turn
    if next(submitted, None) is not None:
        raise ValueError("缺少调度记录")


class _Replay:
    """Reapply dispatch checks to the proposals, never to substituted replies."""

    def __init__(self, simple: list[dict]):
        self.turns = iter([turn for item in simple for turn in _turns(item, raw=True)])

    def inference(self, messages):
        return next(self.turns)


def _interaction(item: dict, policy: str, version: int, limit: int) -> str:
    """Check both logs. Random tool results can differ across process boundaries."""
    # Both original and replayed schedules must reproduce against *their own*
    # visible callbacks. Only then may tool response text differ across runs.
    verify_policy(item, policy, version=version, max_turns=limit)
    log = dict(item["interaction_log"])
    log.pop("streampilot", None)
    messages = log["inference_data"]
    events = log["current_interaction_log"]
    if [e for e in events if e["role"] != "handler_log"] != messages:
        raise ValueError(f"交互记录与推理输入不符 {item['id']}")
    normalized = events[:2]
    for event in events[2:]:
        if event["role"] == "user":
            tools = json.loads("[" + event["content"] + "]", object_pairs_hook=_unique)
            for tool in tools:
                if "id" in tool:
                    if not isinstance(tool["response"], str):
                        raise ValueError("工具返回内容无效")
                    del tool["response"]
            event = {**event, "content": tools}
        normalized.append(event)
    return digest(
        {
            **item,
            "interaction_log": {
                **log,
                "current_interaction_log": normalized,
                "inference_data": None,
            },
        }
    )


def merge(source: Path, input_path: Path, out: Path, shards: list[Path]) -> dict:
    revision = verify_source("asynctool", source)
    raw = input_path.read_bytes()
    full_sha = sha256(raw).hexdigest()
    if not shards or full_sha != SOURCES["asynctool"][3]:
        raise ValueError("需要固定版本的完整 bench.json 和有序分片")
    if out.exists() or out.is_symlink():
        raise FileExistsError(f"输出目录已存在 {out}")
    tasks = load_tasks(source, raw, None)
    ids = [task["id"] for task in tasks]
    manifest, runner = _settings(_read(shards[0] / "config.json"), revision)
    policy = policy_of(manifest)
    version = manifest.get("policy_version", 1)
    model = re.sub(r"[^A-Za-z0-9_.-]+", "_", runner["model_name"]).strip("_")
    histories = {"simple": [], "valid": [], "detail": []}
    checks, rows, provenance = {}, [], []
    for shard in shards:
        if (shard / "failed.json").exists():
            raise ValueError(f"不能合并失败的分片 {shard}")
        config = _read(shard / "config.json")
        summary = _read(shard / "summary.json")
        start, size = len(rows), len(config["task_ids"])
        subset = tasks[start : start + size]
        shard_ids = ids[start : start + size]
        if not size or config["task_ids"] != shard_ids:
            raise ValueError(f"第 {start + 1} 题起分片重复、缺失或乱序 {shard}")
        encoded = (json.dumps(subset, indent=2, ensure_ascii=False) + "\n").encode()
        shard_manifest = {**manifest, "input_sha256": sha256(encoded).hexdigest()}
        path = Path(config["runner"]["input_path"])
        dest = Path(config["runner"]["save_path_dir"])
        expected = {
            **shard_manifest,
            "task_ids": shard_ids,
            "runner": {
                **runner,
                "task_nums": size,
                "input_path": str(path),
                "save_path_dir": str(dest),
            },
        }
        if (
            digest(config) != digest(expected)
            or dest.resolve() != shard.resolve()
            or path.read_bytes() != encoded
        ):
            raise ValueError(f"分片输入、来源或运行设置不符 {shard}")
        _verify_summary(summary, shard_manifest, shard_ids)
        checks.update(_checks(shard, shard_ids))
        for kind, items in histories.items():
            items.extend(_history(shard / model, kind, shard_ids))
        for row, simple, valid in zip(
            summary["tasks"],
            histories["simple"][start:],
            histories["valid"][start:],
            strict=True,
        ):
            verify_policy(
                simple, policy, version=version, max_turns=manifest["max_turns"]
            )
            detail = trace(
                {"history_simple": simple, "history_valid": valid, "stop": row["stop"]},
                manifest["delay"],
                manifest["max_turns"],
            )
            if any(row[k] != v for k, v in detail.items()):
                raise ValueError(f"分片统计与交互记录不符 {row['id']}")
        rows.extend(summary["tasks"])
        provenance.append(
            {
                "path": str(shard),
                "offset": start,
                "task_count": size,
                "input_sha256": shard_manifest["input_sha256"],
                "summary_canonical_sha256": digest(summary),
            }
        )
    if len(rows) != len(tasks):
        raise ValueError(f"分片未覆盖全量任务 {len(rows)}/{len(tasks)}")

    # Some stock executors mutate initial_config in place. Replay the saved replies
    # on pristine inputs to reconstruct *and score* the full result_valid safely.
    manifest["input_sha256"] = full_sha
    runner.update(
        input_path=str(input_path), save_path_dir=str(out), task_nums=len(ids)
    )
    replay = _Replay(histories["simple"]) if manifest["mode"] == "model" else None
    out.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=out.parent, prefix=f".{out.name}-") as tmp:
        work = Path(tmp)
        write(work / "config.json", {**manifest, "task_ids": ids, "runner": runner})
        with (
            (work / "upstream.log").open("x") as log,
            redirect_stdout(log),
            redirect_stderr(log),
        ):
            report = execute(source, work, tasks, manifest["mode"], replay)
        if digest(rows) != digest(report["tasks"]) or checks != _checks(work, ids):
            raise ValueError("上游全量重评与分片逐题结果不符")
        differences = []
        for kind, items in histories.items():
            regenerated = _history(work / model, kind, ids)
            for old, new in zip(items, regenerated, strict=True):
                if digest(old) == digest(new):
                    continue
                if kind != "simple" or _interaction(
                    old, policy, version, manifest["max_turns"]
                ) != _interaction(new, policy, version, manifest["max_turns"]):
                    raise ValueError(f"分片 {kind} 轨迹与上游重放不符 {old['id']}")
                differences.append(old["id"])
        # Preserve the responses actually seen by the model, including random draws.
        write(
            work / model / "result_simple.json",
            {"type": "simple", "count": len(ids), "items": histories["simple"]},
        )
        write(
            work / "shards.json",
            {"shards": provenance, "different_tool_responses": differences},
        )
        summary = {**manifest, **report}
        write(work / "summary.json", summary)
        work.rename(out)
    return summary


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        prog="streampilot-benchmarks asynctool merge",
        description="离线重放有序分片，并用原版 AsyncTool 对全量轨迹重新评分",
    )
    parser.add_argument("--source", type=Path, default=ROOT / "asynctool")
    parser.add_argument(
        "--input", type=Path, required=True, help="固定版本的原始 bench.json"
    )
    parser.add_argument("--out", type=Path, required=True, help="新建的全量结果目录")
    parser.add_argument(
        "--shards",
        type=Path,
        nargs="+",
        required=True,
        help="按输入顺序列出成功分片目录",
    )
    args = parser.parse_args(argv)
    summary = merge(args.source, args.input, args.out, args.shards)
    print(json.dumps({k: v for k, v in summary.items() if k != "tasks"}))


if __name__ == "__main__":
    os.umask(0o077)
    try:
        main()
    except KeyboardInterrupt:
        raise SystemExit(130) from None
    except (ValueError, KeyError, TypeError, RuntimeError, OSError) as exc:
        raise SystemExit(f"AsyncTool 合并失败，{exc}") from None
