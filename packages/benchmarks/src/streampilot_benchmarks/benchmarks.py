"""Prepare pinned external benchmarks without adding their dependencies to StreamPilot."""

import argparse
import hashlib
import json
import os
import subprocess
import sys
import tempfile
from pathlib import Path

import streampilot

ROOT = Path("runs/benchmarks")
SOURCES = {
    "asynctool": (
        "https://github.com/StoKou/repo-asynctool.git",
        "0177f26aa05a6a2c887d4e68382b235ca97ddce0",
        "AsyncTool/data/bench/712/bench.json",
        "8c481b72c82d383fbcb0d7bcee0d658e921f3497ff1c984e96bc4a80b0288e49",
    ),
    "swe-shift": (
        "https://github.com/JeixHuang/SWE-Shift.git",
        "2f3e555b8db8ed42bb1a4f4da6a83bc13ee6e1b7",
        "assets/evaluator.tar.gz",
        "66e8fdab3c9aac3c15982fdaa24309b49329daf05c4da013f3f9e1abe82d943f",
    ),
}

# Freeze the pilot chosen before model evaluation, including presentation order.
FILE_CASES = (
    "file_1#file_4",
    "file_20#file_30",
    "file_22#file_29",
    "file_26#file_34",
    "file_35#file_43",
    "file_12#file_13#file_41",
    "file_14#file_39#file_50",
    "file_16#file_25#file_31",
    "file_5#file_32#file_36",
    "file_8#file_11#file_38",
)
PILOT_SHA256 = "4eb15ca2c9be1fc3ba753fd67760a87de66688b90b476d0ee15aff4d9c741edf"


def verify_source(suite: str, source: Path) -> str:
    """Validate both the checkout and the release artifact before importing upstream."""
    if suite not in SOURCES:
        raise ValueError(f"未知基准 {suite}")
    _, revision, artifact, expected = SOURCES[suite]
    try:

        def git(*args: str) -> str:
            return subprocess.check_output(
                ["git", "-C", str(source), *args],
                text=True,
                stderr=subprocess.PIPE,
            ).strip()

        if (
            Path(git("rev-parse", "--show-toplevel")) != source.resolve()
            or git("rev-parse", "HEAD") != revision
            or git("status", "--porcelain", "--untracked-files=all")
        ):
            raise ValueError(f"{suite} 需要干净的固定版本 {revision}")
        with (source / artifact).open("rb") as stream:
            if hashlib.file_digest(stream, "sha256").hexdigest() != expected:
                raise ValueError(f"{suite} 上游文件校验失败 {artifact}")
    except (OSError, subprocess.CalledProcessError) as exc:
        raise ValueError(
            f"无法验证 {source}，请先运行 streampilot-benchmarks prepare"
        ) from exc
    return revision


def _pilot(data: Path, dest: Path) -> None:
    by_id = {row["id"]: row for row in json.loads(data.read_bytes())}
    if not by_id.keys() >= set(FILE_CASES):
        raise ValueError("AsyncTool 缺少已选任务")
    rows = [by_id[key] for key in FILE_CASES]
    encoded = (json.dumps(rows, ensure_ascii=False, indent=2) + "\n").encode()
    if hashlib.sha256(encoded).hexdigest() != PILOT_SHA256:
        raise ValueError("AsyncTool 文件子集与预选数据不符")
    if dest.exists() and not dest.is_symlink() and dest.read_bytes() == encoded:
        return
    with dest.open("xb") as stream:
        stream.write(encoded)


def _prepare(root: Path, suite: str, *, offline: bool) -> None:
    url, revision, artifact, _ = SOURCES[suite]
    source = root / suite
    env = {
        k: v
        for k, v in os.environ.items()
        if k
        not in {
            "VIRTUAL_ENV",
            "UV_PROJECT_ENVIRONMENT",
            "PYTHONPATH",
            "SWE_SHIFT_VENV",
        }
    }
    env.update(GIT_TERMINAL_PROMPT="0", PYTHONNOUSERSITE="1")
    if offline:
        env.update(UV_OFFLINE="1", PIP_NO_INDEX="1")

    def run(*cmd: str, cwd: Path = source) -> None:
        subprocess.run(cmd, cwd=cwd, check=True, env=env)

    if not source.exists() and not offline:
        root.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(dir=root) as tmp:
            work = Path(tmp) / "checkout"
            run("git", "init", "-q", str(work), cwd=root)
            run("git", "fetch", "--depth=1", url, revision, cwd=work)
            run("git", "checkout", "-q", "--detach", revision, cwd=work)
            verify_source(suite, work)
            work.rename(source)
    verify_source(suite, source)
    if suite == "asynctool":
        _pilot(source / artifact, root / "files-10.json")
        run("uv", "sync", "--frozen", "--python", "3.12")
    else:
        if not (source / ".venv/bin/python").is_file():
            run("uv", "venv", "--python", "3.12", "--seed", ".venv")
        run(
            "uv",
            "pip",
            "install",
            "--python",
            ".venv/bin/python",
            "--require-hashes",
            "-r",
            "requirements/dev.lock",
        )
        run("bash", "scripts/bootstrap.sh")
    print(f"{suite} 已准备　{revision}　{source}", flush=True)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="streampilot-benchmarks",
        description="外部基准使用独立的上游环境和评分器",
    )
    commands = parser.add_subparsers(dest="command", required=True)
    prepare = commands.add_parser(
        "prepare", help="获取固定版本、安装上游环境并生成文件子集"
    )
    prepare.add_argument("--root", type=Path, default=ROOT)
    prepare.add_argument("--suite", choices=tuple(SOURCES))
    prepare.add_argument(
        "--offline", action="store_true", help="只使用已有仓库和包缓存"
    )
    for suite in SOURCES:
        sub = commands.add_parser(
            suite, add_help=False, help=f"运行 {suite}，加 --help 查看参数"
        )
        sub.add_argument("args", nargs=argparse.REMAINDER)
    commands.add_parser("contrast", add_help=False, help="离线配对基线与 StreamPilot")
    commands.add_parser(
        "swe-verified", add_help=False, help="SWE-bench Verified 代码修复对照"
    )
    integration = commands.add_parser("integration", help="E0 / E2 配对实验")
    args = list(sys.argv[1:] if argv is None else argv)
    try:
        if args[:1] == ["swe-verified"]:
            from .swe_verified.__main__ import main as verified

            verified(args[1:])
            return 0
        if args[:1] == ["integration"]:
            from .asynctool import paired

            paired.register(integration.add_subparsers(dest="action", required=True))
            return paired.execute(parser.parse_args(args))
        if args[:1] == ["contrast"]:
            from .contrast import main as contrast

            return contrast(args[1:])
        if args and args[0] in SOURCES:
            return _launch(args[0], args[1:])
        options = parser.parse_args(args)
        for suite in [options.suite] if options.suite else SOURCES:
            _prepare(options.root.resolve(), suite, offline=options.offline)
        return 0
    except KeyboardInterrupt:
        return 130
    except (ValueError, OSError, subprocess.CalledProcessError) as exc:
        print(f"无法准备或运行基准　{exc}", file=sys.stderr)
        return 2


def worker_roots() -> list[str]:
    """Use the SDK and these suites, even when installed from separate sources."""
    paths = (streampilot.__file__, __file__)
    return list(dict.fromkeys(str(Path(path).resolve().parents[1]) for path in paths))


def _launch(suite: str, args: list[str]) -> int:
    if suite == "asynctool" and args[:1] == ["sample"]:
        from .asynctool.sample import main as sample

        return sample(args[1:])
    if suite == "asynctool" and args[:1] == ["compare"]:
        from .asynctool.compare import main as compare

        return compare(args[1:])
    # Only AsyncTool imports its optional dependencies in the CLI process.
    python = sys.executable
    if suite == "asynctool" and not {"-h", "--help"}.intersection(args):
        opts = argparse.ArgumentParser(add_help=False, allow_abbrev=False)
        opts.add_argument("--source", type=Path, default=ROOT / suite)
        source = opts.parse_known_args(args)[0].source
        verify_source(suite, source)
        python = str(source / ".venv/bin/python")
    env = dict(
        os.environ,
        PYTHONPATH=os.pathsep.join(worker_roots()),
        PYTHON_DOTENV_DISABLED="1",
        PYTHONNOUSERSITE="1",
    )
    module = "streampilot_benchmarks." + suite.replace("-", "_")
    if suite == "asynctool" and args[:1] == ["merge"]:
        module += ".merge"
        args = args[1:]
    return subprocess.run(
        [python, "-P", "-m", module, *args], env=env, check=False
    ).returncode


if __name__ == "__main__":
    raise SystemExit(main())
