"""Run the StreamPilot playground."""

import argparse
import asyncio
import sys
from pathlib import Path
from typing import NoReturn


class _Parser(argparse.ArgumentParser):
    def error(self, message: str) -> NoReturn:
        self.print_usage(sys.stderr)
        self.exit(2, "参数缺失或无效，请用 --help 查看用法\n")


def _parser() -> argparse.ArgumentParser:
    parser = _Parser(
        prog="streampilot"
        if Path(sys.argv[0]).stem == "streampilot"
        else "python -m streampilot",
        description="StreamPilot · 异步 Agent 交互演示",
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
    return parser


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
    args = _parser().parse_args(argv)
    try:
        asyncio.run(_playground(args.port))
    except ModuleNotFoundError as error:
        if error.name not in {"fastapi", "uvicorn"}:
            raise
        print("请安装 streampilot[web]", file=sys.stderr)
        return 2
    except KeyboardInterrupt:
        return 130
    except (ValueError, OSError) as error:
        print(f"无法完成操作　{error}", file=sys.stderr)
        return 2
    return 0
