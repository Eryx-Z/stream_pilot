"""Local StreamPilot playground, experiments and offline replay."""

from __future__ import annotations

import argparse
import asyncio
import os
import sys
import tomllib
from importlib.metadata import PackageNotFoundError
from pathlib import Path
from typing import TYPE_CHECKING, NoReturn
from uuid import uuid4

from .evaluation import cases
from .providers.slots import LOCAL_SLOTS, SlotDefault

if TYPE_CHECKING:
    from .providers.spec import Provider

_LOCAL_PROVIDERS = ("local", "qwen4-35b", "qwen-2b", "qwen-9b")


def _pricing(path: Path | None) -> dict:
    from .providers.live import Rates

    if path is None:
        return {}
    try:
        config = tomllib.loads(path.read_text(encoding="utf-8"))
        if config.keys() - {
            "max_paid_usd",
            "suite_max_paid_usd",
            "requests_per_minute",
            "rates",
        }:
            raise ValueError
        if "rates" in config:
            config["rates"] = Rates(**config["rates"])
        return config
    except (OSError, ValueError, TypeError):
        raise ValueError(
            "价格文件无效，只接受两级上限、每分钟请求上限和冻结单价，禁止放置密钥"
        ) from None


def provider(
    name: str,
    *,
    base_url: str | None = None,
    max_output_tokens: int = 1024,
    parallel: int | SlotDefault = SlotDefault.MODEL,
    ledger: Path | None = None,
    responses_config: Path | None = None,
    allow_paid: bool = False,
) -> Provider | None:
    """Resolve only public configuration. Factories run after all preflight checks."""
    if (
        name not in _LOCAL_PROVIDERS
        and parallel is not SlotDefault.MODEL
        and (type(parallel) is not int or parallel != 1)
    ):
        raise ValueError("仅本地 Qwen 模型支持并发运行")
    if (
        type(allow_paid) is not bool
        or allow_paid
        and (name != "responses" or base_url is not None)
    ):
        raise ValueError("只有登记的远程 Responses 服务可以明确开启付费")
    if name == "responses":
        from .providers.live import responses_provider

        def load_key() -> str:
            return os.environ.get("STREAMPILOT_OPENAI_API_KEY", "")

        return responses_provider(
            base_url=base_url,
            max_output_tokens=max_output_tokens,
            ledger=ledger,
            key_loader=load_key if allow_paid else None,
            **_pricing(responses_config),
        )
    if ledger is not None or responses_config is not None:
        raise ValueError("本机模型和固定回放不会使用付费配置")
    if name in _LOCAL_PROVIDERS:
        from .providers.live import local_provider

        return local_provider(
            small=name == "qwen-2b",
            qwen4=name == "qwen4-35b",
            legacy_9b=name == "qwen-9b",
            base_url=base_url,
            max_output_tokens=max_output_tokens,
            parallel=parallel,
        )
    if name != "fixture-replay":
        raise ValueError("未登记的提供器，固定回放请用 fixture-replay")
    return None


def _provider(args: argparse.Namespace) -> Provider | None:
    width = args.parallel
    return provider(
        args.provider,
        base_url=args.base_url,
        parallel=int(width) if isinstance(width, str) else width,
        max_output_tokens=args.max_output_tokens,
        ledger=args.ledger,
        responses_config=args.responses_config,
        allow_paid=args.allow_paid,
    )


class _Clarify:
    provider = "fixture-replay"
    model = "fixture-clarify"

    async def propose(
        self, snapshot: dict, revisions: list[dict], budget: dict
    ) -> dict:
        return {
            "schema_version": 1,
            "through_rev": snapshot["accepted_rev"],
            "base_plan_version": snapshot["plan_version"],
            "strategy": "clarify",
            "question": "请确认要纳入明细的公司和财年？",
        }


class _Parser(argparse.ArgumentParser):
    def error(self, message: str) -> NoReturn:
        self.print_usage(sys.stderr)
        if "--manifest" in message:
            hint = "批量运行须用 --manifest 指定冻结清单"
        else:
            hint = "参数缺失或无效，请用 --help 查看用法"
        self.exit(2, hint + "\n")


def _parser(selected: str | None = None) -> argparse.ArgumentParser:
    parser = _Parser(
        prog="streampilot"
        if Path(sys.argv[0]).stem == "streampilot"
        else "python -m streampilot",
        description="StreamPilot · 异步 Agent 交互演示、实验与离线回放",
    )
    commands = parser.add_subparsers(dest="command", required=True)
    playground = commands.add_parser(
        "playground",
        help="在浏览器体验并行读取、中途改口和结果复用",
        description="在本机运行交互演示。使用合成数据和离线模型桩，无需 API 密钥。",
    )
    playground.add_argument(
        "--port",
        type=int,
        default=8765,
        help="仅监听 127.0.0.1，默认 8765，传 0 自动选择空闲端口",
    )
    commands.add_parser("benchmarks", help="准备或运行 AsyncTool 与 SWE-Shift")
    integration = commands.add_parser(
        "integration", help="离线演示、P0 验收及 E0 / E2 配对实验"
    )
    if selected == "integration":
        from .integration import register

        register(integration)
    demo = commands.add_parser("demo", help="演示改口、晚到结果处置和实际工作簿")
    demo.add_argument("--case", default="report-switch-01.B")
    demo.add_argument("--policy", choices=cases.POLICIES, default="patch_async")
    demo.add_argument(
        "--reverse", action="store_true", help="交换贯穿 B 的两份晚到回调"
    )
    demo.add_argument("--clarify", action="store_true", help="演示需要澄清时暂停求助")
    demo.add_argument("--out", type=Path)
    make = commands.add_parser("manifest", help="冻结数据、比较顺序和运行配置")
    make.add_argument("--suite", choices=["local"], default="local")
    make.add_argument("--split", choices=["dev", "holdout"], default="dev")
    make.add_argument(
        "--policies", choices=cases.POLICIES, nargs="+", default=cases.POLICIES[:2]
    )
    make.add_argument(
        "--mode", choices=["end_to_end", "same_state"], default="end_to_end"
    )
    make.add_argument("--seed", type=int, default=20261218)
    make.add_argument("--repeats", type=int, default=1)
    make.add_argument("--cases", nargs="+", help="只做指定场景的诊断，不计入完整分组")
    make.add_argument("--out", type=Path, required=True)
    run = commands.add_parser("evaluate", help="按清单运行或续跑，保留失败样本")
    run.add_argument("--manifest", type=Path, required=True)
    run.add_argument("--out", type=Path, required=True)
    run.add_argument(
        "--preserve-interrupted",
        action="store_true",
        help="保留已启动但未封存的回合，只运行尚未启动的回合",
    )
    serve = commands.add_parser("serve", help="启动仅监听 127.0.0.1 的控制 API")
    serve.add_argument(
        "--root", type=Path, default=Path("runs/api"), help="运行目录，默认 runs/api"
    )
    serve.add_argument("--port", type=int, default=18081, help="本机端口，默认 18081")
    serve.add_argument(
        "--provider",
        choices=("fixture-replay", *_LOCAL_PROVIDERS),
        default="fixture-replay",
        help="默认固定回放，local 和 qwen4-35b 使用本机 Qwen4-35B-A3B",
    )
    serve.set_defaults(ledger=None, responses_config=None, allow_paid=False)
    for command in (demo, make, run, serve):
        command.add_argument(
            "--parallel",
            choices=tuple(map(str, LOCAL_SLOTS)),
            default=SlotDefault.MODEL,
            help=(
                "本机模型槽数，须与模型服务一致。local 和 qwen4-35b 默认 6 槽，不支持 5 槽，"
                "其他提供器默认 1。批量运行限制并发会话数，演示和控制 API 不额外发起请求"
            ),
        )
        command.add_argument("--base-url", help="诊断用本机回环地址，须以 /v1 结尾")
        command.add_argument(
            "--max-output-tokens",
            type=int,
            default=1024,
            help="模型单次输出上限，默认 1024",
        )
    for command in (demo, make, run):
        command.add_argument(
            "--provider",
            default="fixture-replay",
            help="默认 fixture-replay，可选 "
            + "、".join(_LOCAL_PROVIDERS)
            + " 或 responses。local 使用 Qwen4-35B-A3B",
        )
        command.add_argument(
            "--responses-config",
            type=Path,
            help="Responses 单价和两级上限 TOML，默认零费用",
        )
        command.add_argument(
            "--ledger", type=Path, help="Responses 套件共享费用账本路径"
        )
        command.add_argument(
            "--allow-paid",
            action="store_true",
            help="显式允许已配置预算的远程请求，默认禁用",
        )
    for command in (demo, make, serve):
        command.add_argument("--timeout-s", type=float, default=180)
        command.add_argument("--model-timeout-s", type=float, default=30)
        command.add_argument("--read-timeout-s", type=float, default=15)
        command.add_argument("--max-requests", type=int, default=12)
        command.add_argument("--max-tools", type=int, default=40)
    replay = commands.add_parser("replay", help="离线重建并比较原运行")
    replay.add_argument("--run-dir", required=True, type=Path)
    replay.add_argument("--case", required=True)
    replay.add_argument("--policy", required=True, choices=cases.POLICIES)
    replay.add_argument("--repeat", type=int, default=1)
    view = commands.add_parser("view", help="从封存运行生成单文件离线回放")
    view.add_argument("--run-dir", type=Path, nargs="+", required=True)
    view.add_argument("--case")
    view.add_argument("--policy", choices=cases.POLICIES)
    view.add_argument("--repeat", type=int)
    view.add_argument("--out", type=Path, required=True)
    audit = commands.add_parser("report", help="离线复评每项证据并生成配对报告")
    audit.add_argument("--run-dir", required=True, type=Path)
    audit.add_argument("--out", required=True, type=Path)
    return parser


def _show(run: dict) -> None:
    from .core.journal import encode
    from .evaluation import playback

    messages = {
        s["accepted_seq"]: s["text"] for s in run["schedule"] if s["type"] == "accepted"
    }
    for event in run["observations"]:
        kind = event["type"]
        label = f"#{event['seq']} "
        if kind == "control.accepted":
            print(
                label
                + f"U{event['accepted_rev']} 已登记并冻结旧动作　{messages[event['event_seq']]}"
            )
        elif kind == "plan.installed":
            print(
                label
                + f"计划版本 {event['plan_version']} 生效　目标 {encode(event['goal'])}"
            )
        elif kind == "tool.sent":
            print(label + f"读取已发送　{event['resource']} 版本 {event['version']}")
        elif kind == "model.completed" and "wire_sends" in event:
            count = event.get("token_usage", {}).get("total_tokens", "未知")
            cost = event.get("cost_usd", "未知")
            phase = (
                "全量回退"
                if event["fallback"]
                else "修复"
                if event["retry_index"]
                else "规划"
            )
            print(
                label
                + f"{phase}　{event['model']}　发送 {event['wire_sends']}　令牌 {count}　美元 {cost}"
            )
        elif kind == "model.failed":
            reason = {
                "BUDGET_EXHAUSTED": "费用上限或令牌上限不足",
                "PRICE_UNKNOWN": "缺少冻结单价",
                "REQUEST_DENIED": "请求未授权，请检查端点和授权配置",
                "MODEL_UNAVAILABLE": "模型服务不可用，请检查监听端口",
                "MODEL_MISMATCH": "服务返回了不同的模型",
                "MODEL_REFUSAL": "模型拒绝应答",
                "RATE_LIMIT": "请求过于频繁",
                "USAGE_MISSING": "用量回执缺失或不一致",
                "INCOMPLETE_RESPONSE": "响应未完成",
                "OUTPUT_LIMIT": "模型达到输出令牌上限",
                "MODEL_TIMEOUT": "模型请求超时",
            }.get(event["error_code"], "模型传输失败")
            print(label + f"{reason}　{event['error_code']}")
        elif kind in ("result.quarantined", "result.adopted", "node.adopted"):
            status = "隔离" if kind == "result.quarantined" else "采用"
            print(
                label + f"计划版本 {event['plan_version']}　{status} "
                f"{event.get('resource', event['node_id'])}　{event['reason']}"
            )
        elif kind == "artifact.reused":
            print(label + f"重验复用　{event['node_id']}")
        elif kind in (
            "plan.rejected",
            "publication.denied",
            "dispatch.denied",
            "run.failed",
        ):
            print(label + f"{kind}　{event['reason']}")
        elif kind == "conflict.opened":
            print(label + f"暂停并等待用户　{event['reason']}　{event['proposed']}")
    print(
        f"终态 {run['state']['status']}　严格验收 {'通过' if run['score']['strict_success'] else '失败'}"
    )
    for event in run["observations"]:
        if event["type"] != "publication":
            continue
        path = run["artifacts"] / event["path"]
        print(f"可见版本 {event['head_id']}　来源 {encode(event['provenance'])}")
        for name, rows in playback.workbook(path).items():
            print(name)
            for row in rows:
                print(
                    "  ".join(
                        str(cell[0]) if cell[0] is not None else "—" for cell in row
                    )
                )
        print("工作簿位置")
        print(path)
    if not run["state"].get("head_id"):
        print("尚未发布工作簿")
    if issue := run["score"]["first_issue"]:
        print(f"首个偏差 {issue['code']}　{issue['category']}")


def _config(args: argparse.Namespace, p: Provider | None) -> dict:
    return {
        "profile": p.profile if p else None,
        **{
            k: getattr(args, k)
            for k in (
                "timeout_s",
                "max_requests",
                "max_tools",
                "model_timeout_s",
                "read_timeout_s",
            )
        },
    }


async def _demo(args: argparse.Namespace) -> None:
    from .evaluation import archive, experiments, manifest
    from .providers.spec import Provider

    p = _provider(args)
    if args.clarify:
        if p:
            raise ValueError("澄清演示仅适用于固定回放")
        p = Provider({**manifest.fixture_profile(), "model": _Clarify.model}, _Clarify)
    row = cases.describe(args.case)
    m = manifest.build(
        case_ids=[args.case],
        split=row["split"],
        policies=[args.policy],
        reverse=args.reverse,
        **_config(args, p),
    )
    root = args.out or Path("runs") / f"demo-{uuid4().hex[:12]}"
    if root.exists() and any(root.iterdir()):
        raise ValueError("演示目录非空，请指定新的 --out")
    print(f"演示归档 {root.resolve()}")
    await experiments.evaluate(root, m, provider=p)
    _show(archive.read_run(root, m, m["runs"][0]))


async def _playground(port: int) -> None:
    if not 0 <= port <= 65535:
        raise ValueError("本机端口须在 0 至 65535 之间")

    import errno

    from ._loopback import serve_local
    from .demo import create_app

    def announce(url: str) -> None:
        print(f"在浏览器打开 {url}/  ·  按 Ctrl+C 退出", flush=True)

    try:
        await serve_local(create_app, port, announce)
    except OSError as error:
        if error.errno == errno.EADDRINUSE:
            raise ValueError(
                f"端口 {port} 已被占用，请用 --port 0 自动选择空闲端口"
            ) from None
        raise


async def _serve(args: argparse.Namespace) -> None:
    from .api import serve
    from .runtime import Runtime

    if not 0 <= args.port <= 65535:
        raise ValueError("本机端口须在 0 至 65535 之间")
    if args.provider == "fixture-replay" and args.base_url is not None:
        raise ValueError("固定回放不接受模型端点")
    profile = _provider(args)
    if profile is None:
        from .evaluation.driver import report_switch
        from .providers.replay import ReplayPlanner

        planner = ReplayPlanner(report_switch()["steps"])
    else:
        planner = profile.factory()

    def runtime() -> Runtime:
        return Runtime(
            args.root,
            cases.fixture("report-switch-01.B"),
            planner=planner,
            max_wall_s=args.timeout_s,
            model_timeout_s=float(args.model_timeout_s),
            read_timeout_s=float(args.read_timeout_s),
            max_requests=args.max_requests,
            max_tools=args.max_tools,
        )

    await serve(runtime, args.port)


async def _run(args: argparse.Namespace) -> None:
    match args.command:
        case "playground":
            await _playground(args.port)
        case "serve":
            await _serve(args)
        case "demo":
            await _demo(args)
        case "manifest":
            from .evaluation import _files, manifest

            m = manifest.build(
                suite=args.suite,
                split=args.split,
                policies=args.policies,
                mode=args.mode,
                seed=args.seed,
                repeats=args.repeats,
                case_ids=args.cases,
                **_config(args, _provider(args)),
            )
            _files.put(args.out, m)
            print(f"冻结 {len(m['cases'])} 个场景，计划 {len(m['runs'])} 次运行")
            print(f"清单 {m['manifest_id']}　{args.out}")
        case "evaluate":
            from .evaluation import experiments, manifest

            m = manifest.load(args.manifest)

            def status(entry: dict, score: dict) -> None:
                result = "通过" if score["strict_success"] else "失败"
                print(
                    f"{entry['case_id']} {entry['policy']} 第 {entry['repeat']} 次　严格验收{result}",
                    flush=True,
                )
                if issue := score["first_issue"]:
                    print(
                        f"首个偏差 {issue['code']}　{issue['category']}　"
                        f"事件 {issue['event_seq']}　预期 {issue['expected']}　实际 {issue['actual']}"
                    )
                    print(f"在实验根目录执行 {score['replay_command']}", flush=True)

            total = await experiments.evaluate(
                args.out,
                m,
                provider=_provider(args),
                progress=status,
                preserve_interrupted=args.preserve_interrupted,
            )
            if args.preserve_interrupted:
                print(f"保留中断回合 {total['interrupted']}，未重试，未计入已完成")
            print(
                f"已完成 {total['completed']}/{total['planned']}　跳过 {total['skipped']}　"
                f"触发 {total['triggered']}　终态成功 {total['final_success']}　严格成功 {total['strict_success']}"
            )
        case "view":
            from .replay_view import load_runs, write

            runs = load_runs(
                args.run_dir, case=args.case, policy=args.policy, repeat=args.repeat
            )
            write(args.out, runs)
            print(f"已生成 {len(runs)} 条离线回放　{args.out.resolve()}")
        case "report":
            from .evaluation import report

            data = report.generate(args.run_dir, args.out)
            verified = sum(g["verified"] for g in data["summary"].values())
            print(
                f"离线复评　计划 {len(data['runs'])}　封存核验 {verified}　报告 {args.out / 'report.md'}"
            )
        case "replay":
            from .core.journal import encode
            from .evaluation import experiments

            entry = {"case_id": args.case, "policy": args.policy, "repeat": args.repeat}
            result = await experiments.replay(args.run_dir, entry)
            if result["identity_changes"]:
                print(
                    "离线复验使用相同代码，安装来源或环境有差异　"
                    + ", ".join(result["identity_changes"])
                )
            print(
                f"离线重放一致　原运行严格验收{'通过' if result['strict_success'] else '失败'}"
            )
            print(f"事件摘要 {result['digests']['events']}")
            print(f"工作簿摘要 {encode(result['digests']['workbooks'])}")
            if issue := result["first_issue"]:
                print(f"首个偏差 {issue['code']}　{issue['category']}")


def main(argv: list[str] | None = None) -> int:
    argv = sys.argv[1:] if argv is None else argv
    if argv[:1] == ["benchmarks"]:
        from . import benchmarks

        return benchmarks.main(argv[1:])
    args = _parser(argv[0] if argv else None).parse_args(argv)
    try:
        if args.command == "integration":
            from .integration import execute

            return asyncio.run(execute(args))
        asyncio.run(_run(args))
    except (ModuleNotFoundError, PackageNotFoundError) as error:
        if error.name not in {"openpyxl", "fastapi", "uvicorn"}:
            raise
        extra = {"playground": "web", "serve": "web,reports"}.get(
            args.command, "reports"
        )
        print(f"缺少可选依赖，请安装 streampilot[{extra}]", file=sys.stderr)
        return 2
    except KeyboardInterrupt:
        if args.command in ("serve", "playground"):
            return 130
        raise
    except (ValueError, OSError) as error:
        print(f"无法完成操作　{error}", file=sys.stderr)
        return 2
    return 0
