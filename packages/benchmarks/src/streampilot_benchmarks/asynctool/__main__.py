"""Opt-in AsyncTool runner. See docs/asynctool.md."""

import argparse
import json
import os
from contextlib import redirect_stdout
from hashlib import sha256
from pathlib import Path

from streampilot.providers import endpoints

from streampilot_benchmarks._json import digest
from streampilot_benchmarks.benchmarks import PILOT_SHA256, ROOT, verify_source

from .agent import MODELS, OPTIONS, Local
from .policy import POLICIES, POLICY_VERSION
from .runner import execute

PILOT = ROOT / "files-10.json"


def load_tasks(source: Path, raw: bytes, limit: int | None) -> list[dict]:
    # Only run unmodified tasks from the pinned suite. EvalResult re-executes
    # reference calls as well as predictions.
    path = source / "AsyncTool/data/bench/712/bench.json"
    official = {q["id"]: q for q in json.loads(path.read_bytes())}
    rows = json.loads(raw)
    if (
        not isinstance(rows, list)
        or not rows
        or any(
            not isinstance(q, dict) or not isinstance(q.get("id"), str) for q in rows
        )
        or (limit is not None and not 1 <= limit <= len(rows))
    ):
        raise ValueError("任务列表或数量无效")
    if len({q["id"] for q in rows}) != len(rows) or any(
        digest(official.get(q["id"])) != digest(q) for q in rows
    ):
        raise ValueError("任务重复或与上游数据不一致")
    return rows[:limit]


def write(path: Path, data: dict) -> None:
    content = json.dumps(data, indent=2, ensure_ascii=False, allow_nan=False)
    tmp = path.with_suffix(".tmp")
    tmp.write_text(content + "\n")
    tmp.replace(path)


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        prog="streampilot-benchmarks asynctool",
        description="用 AsyncTool 执行工具调用并评分",
        epilog="开发评测先用 streampilot-benchmarks asynctool sample --help 查看分层抽样用法。",
    )
    parser.add_argument("--source", type=Path, default=ROOT / "asynctool")
    parser.add_argument(
        "--input", type=Path, default=PILOT, help="默认使用固定的 10 个文件任务"
    )
    parser.add_argument("--out", type=Path, required=True, help="新建的运行目录")
    parser.add_argument(
        "--mode",
        choices=("reference", "negative", "model"),
        required=True,
        help="reference 回放参考调用，negative 直接结束，model 请求本地模型",
    )
    parser.add_argument(
        "--policy",
        choices=POLICIES,
        help="仅用于 model。默认 baseline 沿用上游提示，streampilot 逐轮调度子任务",
    )
    parser.add_argument(
        "--delay",
        choices=(0, 1),
        default=1,
        type=int,
        help="0 立即返回，1 在下一次调用时返回",
    )
    parser.add_argument("--model", choices=MODELS)
    parser.add_argument("--base-url", help="仅允许本机回环地址，路径为 /v1")
    parser.add_argument("--limit", type=int, help="仅运行输入中的前 N 项")
    parser.add_argument(
        "--max-turns", type=int, default=26, help="每项最多交互轮数，默认 26"
    )
    parser.add_argument(
        "--timeout", type=int, default=120, help="单次请求的超时秒数，默认 120"
    )
    args = parser.parse_args(argv)
    if args.max_turns < 1 or args.timeout < 1:
        parser.error("交互轮数和超时须为正整数")
    local = None
    if args.mode == "model":
        model = args.model or endpoints.QWEN4
        base = (
            endpoints.default_endpoint(model)
            if args.base_url is None
            else args.base_url
        )
        local = Local(model, base, args.timeout)
    elif args.model is not None or args.base_url is not None or args.policy is not None:
        parser.error("离线对照不接受模型、端点或策略参数")

    commit = verify_source("asynctool", args.source)
    raw = args.input.read_bytes()
    input_sha = sha256(raw).hexdigest()
    if args.input == PILOT and input_sha != PILOT_SHA256:
        raise ValueError("默认文件子集与预选数据不一致")
    tasks = load_tasks(args.source, raw, args.limit)
    manifest = {
        "source": commit,
        "input_sha256": input_sha,
        "mode": args.mode,
        **({"policy": args.policy or "baseline"} if local else {}),
        **({"policy_version": POLICY_VERSION} if args.policy == "streampilot" else {}),
        "offline": local is None,
        "model": local.model if local else None,
        "base_url": local.base_url if local else None,
        "generation": OPTIONS if local else None,
        "delay": args.delay,
        "max_turns": args.max_turns,
    }
    config = {
        **manifest,
        "task_ids": [q["id"] for q in tasks],
        "runner": {
            "model_name": local.model if local else "OFFLINE_" + args.mode.upper(),
            "input_path": str(args.input),
            "save_path_dir": str(args.out),
            "is_local": True,
            "temperature": 0,
            "task_nums": len(tasks),
            "max_workers": 1,
            "filter_func": True,
            "timeout_seconds": args.timeout,
            # Runner stops after count > max_interact_epoch.
            "max_interact_epoch": args.max_turns - 1,
            "min_time": args.delay,
            "max_time": args.delay,
        },
    }
    out = args.out
    out.mkdir(mode=0o700, parents=True, exist_ok=False)
    write(out / "config.json", config)
    try:
        with (out / "upstream.log").open("x") as log, redirect_stdout(log):
            report = execute(args.source, out, tasks, args.mode, local)
        summary = {**manifest, **report}
        write(out / "summary.json", summary)
    except (Exception, KeyboardInterrupt) as error:
        write(out / "failed.json", {"error": type(error).__name__})
        raise
    print(json.dumps({k: v for k, v in summary.items() if k != "tasks"}))


if __name__ == "__main__":
    os.umask(0o077)
    try:
        main()
    except KeyboardInterrupt:
        raise SystemExit(130) from None
    except (ValueError, RuntimeError, OSError) as exc:
        raise SystemExit(f"AsyncTool 运行失败，{exc}") from None
