"""Route CLI requests to the installed StreamPilot distributions."""

import argparse
import asyncio
import sys
from importlib.util import find_spec
from pathlib import Path
from typing import NoReturn

_HAS_BENCHMARKS = find_spec("streampilot.benchmarks") is not None
_HAS_REPORTS = find_spec("streampilot.runtime") is not None
if _HAS_REPORTS:
    from .evaluation import cli as reports

    provider = reports.provider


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
    if _HAS_BENCHMARKS:
        commands.add_parser("benchmarks", help="准备或运行 AsyncTool 与 SWE-Shift")
    else:
        _missing(commands, "benchmarks", "benchmarks")
    integration = commands.add_parser(
        "integration", help="离线演示、P0 验收及 E0 / E2 配对实验"
    )
    if selected == "integration":
        actions = integration.add_subparsers(dest="action", required=True)
        if _HAS_BENCHMARKS:
            from .asynctool import paired

            paired.register(actions)
        else:
            _missing(actions, "benchmarks", "manifest", "evaluate", "compare")
        if _HAS_REPORTS:
            from .integration import register

            register(actions)
        else:
            _missing(actions, "reports", "demo", "verify")
    if _HAS_REPORTS:
        reports.register(commands)
    else:
        _missing(
            commands,
            "reports",
            "demo",
            "manifest",
            "evaluate",
            "replay",
            "view",
            "report",
        )
        _missing(commands, "web,reports", "serve")
    return parser


def _missing(commands, extra: str, *names: str) -> None:
    hint = f"请安装 streampilot[{extra}]"
    for name in names:
        commands.add_parser(name, help=hint, description=hint).set_defaults(
            missing=extra
        )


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


def main(argv: list[str] | None = None) -> int:
    argv = sys.argv[1:] if argv is None else argv
    if argv[:1] == ["benchmarks"] and _HAS_BENCHMARKS:
        from . import benchmarks

        return benchmarks.main(argv[1:])
    parser = _parser(argv[0] if argv else None)
    args, unknown = parser.parse_known_args(argv)
    if extra := getattr(args, "missing", None):
        print(f"请安装 streampilot[{extra}]", file=sys.stderr)
        return 2
    if unknown:
        parser.error(" ".join(unknown))
    try:
        if args.command == "playground":
            asyncio.run(_playground(args.port))
        elif args.command == "integration":
            if args.action in ("demo", "verify"):
                from .integration import execute

                return asyncio.run(execute(args))
            from .asynctool import paired

            return paired.execute(args)
        else:
            asyncio.run(reports.run(args))
    except ModuleNotFoundError as error:
        if error.name not in {"fastapi", "uvicorn"}:
            raise
        print("请安装 streampilot[web]", file=sys.stderr)
        return 2
    except KeyboardInterrupt:
        if args.command in ("serve", "playground"):
            return 130
        raise
    except (ValueError, OSError) as error:
        print(f"无法完成操作　{error}", file=sys.stderr)
        return 2
    return 0
