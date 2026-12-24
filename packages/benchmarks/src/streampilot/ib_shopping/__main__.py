"""Opt-in shopping subset. See docs/ib-shopping.md."""

import argparse
import json
import os
import signal
from datetime import UTC, datetime
from functools import partial
from hashlib import sha256
from importlib.metadata import version
from pathlib import Path

from .agent import MODEL, OPTIONS, PROMPT, Local
from .browser import session
from .collect import collect, filename, save
from .protocol import BUDGET, Task
from .site import IMAGE, Lab
from .source import COMMIT, FIXTURE_SHA, HASHES, LITE, fixture, rows, scenarios


def identity() -> dict:
    return {
        "source": COMMIT,
        "sha256": HASHES,
        "image": IMAGE,
        "fixture_sha256": FIXTURE_SHA,
        "site": "shopping",
        "official": False,
        "budget": BUDGET,
        "extra_steps": 0,
    }


def validate_manifest(manifest: dict) -> None:
    if (
        manifest.get("mode") != "collect"
        or manifest.get("model") != MODEL
        or any(manifest.get(k) != v for k, v in identity().items())
    ):
        raise ValueError("仅可复评同版本采集记录")


def _score(source: Path, run: Path, tasks: list[Task]) -> dict:
    from .score import report, tokenizer

    validate_manifest(json.loads((run / "manifest.json").read_text()))
    records = {}
    for task in tasks:
        for stage in range(len(task.updates) + 1):
            path = run / filename(task, stage)
            if path.is_file():
                records[task.task_id, stage] = json.loads(path.read_text())
    refs = {tid: row["eval"] for tid, row in rows(source, LITE).items()}
    return report(tasks, records, refs, tokenizer())


def _smoke(view: dict, call: dict) -> dict:
    action = ("My Account", "My Orders", "STOP")[call["step"]]
    if action not in view["page"]["controls"]:
        raise ValueError("冷启动缺少账号或订单控件")
    if action == "STOP" and not view["page"].get("orders"):
        raise ValueError("未观察到订单")
    return {"action": action, "text": ""}


def _run(args: argparse.Namespace, tasks: list[Task], manifest: dict) -> None:
    if version("playwright") != "1.64.0":
        raise ValueError("请使用 playwright 1.64.0")
    account = fixture(args.fixture or args.source / "Eval/browser_env/env_config.py")
    model = Local(MODEL, args.port) if args.mode == "collect" else None
    if not model:
        tasks = [Task(0, 0, "smoke", "/", "Open orders", ("Observe orders",))]
    manifest.update(
        mode=args.mode,
        started=datetime.now(UTC).isoformat(),
        model=MODEL if model else None,
        port=model.port if model else None,
        generation=OPTIONS if model else None,
        playwright=version("playwright"),
        prompt_sha256=sha256(PROMPT.encode()).hexdigest() if model else None,
        tasks=[
            {
                "task_id": t.task_id,
                "old_task_id": t.old_task_id,
                "variant": t.variant,
                "rounds": len(t.updates),
            }
            for t in tasks
        ],
    )
    args.out.mkdir(mode=0o700, parents=True, exist_ok=False)
    save(args.out / "manifest.json", manifest)
    cancelled = False

    # Defer cancellation until a safe point so create/inspect/remove stay paired.
    def cancel(*_):
        nonlocal cancelled
        cancelled = True

    def checkpoint():
        if cancelled:
            raise KeyboardInterrupt

    def choose(view: dict, call: dict) -> dict:
        checkpoint()
        action = (model or _smoke)(view, call)
        checkpoint()
        return action

    handlers = {
        sig: signal.signal(sig, cancel)
        for sig in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP)
    }
    end = {}
    try:
        if model:
            model.verify()
        checkpoint()
        with Lab() as lab:
            collect(
                tasks,
                lab,
                partial(session, account=account),
                choose,
                args.out,
                checkpoint,
            )
        checkpoint()
        end["status"] = "finished"
    except (KeyboardInterrupt, Exception) as error:
        end.update(
            status="interrupted" if isinstance(error, KeyboardInterrupt) else "failed",
            error=type(error).__name__,
        )
        raise
    finally:
        end["ended"] = datetime.now(UTC).isoformat()
        save(args.out / "end.json", end)
        for sig, handler in handlers.items():
            signal.signal(sig, handler)
    if not model:
        for index in range(2):
            if (
                json.loads((args.out / filename(tasks[0], index)).read_text())["status"]
                != "complete"
            ):
                raise RuntimeError("站点试跑失败")


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser()
    modes = parser.add_subparsers(dest="mode", required=True)
    for name in ("check", "dry-run", "collect", "score"):
        command = modes.add_parser(name)
        command.add_argument("--source", type=Path, required=True)
        if name != "score":
            command.add_argument("--fixture", type=Path)
        if name in ("dry-run", "collect"):
            command.add_argument("--out", type=Path, required=True)
        if name == "collect":
            command.add_argument("--port", type=int, default=18084)
        if name == "score":
            command.add_argument("--run", type=Path, required=True)
    args = parser.parse_args(argv)
    tasks = scenarios(args.source)
    if args.mode == "score":
        print(json.dumps(_score(args.source, args.run, tasks), indent=2))
    elif args.mode == "check":
        if args.fixture:
            fixture(args.fixture)
        print(
            json.dumps(
                {
                    **identity(),
                    "ids": [task.task_id for task in tasks],
                    "planned_stages": sum(1 + len(t.updates) for t in tasks),
                },
                indent=2,
            )
        )
    else:
        _run(args, tasks, identity())


if __name__ == "__main__":
    os.umask(0o077)
    try:
        main()
    except KeyboardInterrupt:
        raise SystemExit(130) from None
    except Exception as exc:  # noqa: BLE001 - Never echo browser or model response bodies.
        raise SystemExit(
            f"运行失败，检查依赖、输入和阶段记录。错误类型 {type(exc).__name__}"
        ) from None
