"""Local SWE-Shift subset. See docs/swe-shift.md."""

import argparse
import json
import os
import subprocess
from pathlib import Path

from streampilot_benchmarks.benchmarks import ROOT, verify_source, worker_roots

from .manifest import (
    DEFAULT_URL,
    FAMILIES,
    MODEL_AGENTS,
    build,
    checked,
    read,
    selection,
)


def _save(path: Path, value: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("x", encoding="utf-8") as stream:
        json.dump(value, stream, indent=2, ensure_ascii=False, sort_keys=True)
        stream.write("\n")


def _output(path: Path, repo: Path) -> Path:
    if path.resolve().is_relative_to(repo):
        raise ValueError("输出须保存在 SWE-Shift 源码目录之外")
    return path.absolute()


def _worker(args: argparse.Namespace, repo: Path, manifest: dict) -> tuple[int, dict]:
    cells = args.cell
    if args.family:
        cells = [
            cell for cell in manifest["cells"] if cell.split("-")[1] == args.family
        ]
    selected = selection(manifest, args.agent, cells)
    selected["command"] = args.command
    run = args.command == "run"
    output = _output(args.run_dir if run else args.out, repo)
    python = args.python.absolute() if args.python else repo / ".venv/bin/python"
    if not python.is_file():
        raise ValueError(
            "未找到 SWE-Shift 虚拟环境，请先运行 streampilot-benchmarks prepare"
        )
    output.mkdir(parents=True, mode=0o700)
    _save(output / "selection.json", selected)
    _save(output / "manifest.json", manifest)
    request = {
        "command": args.command,
        "selection": selected,
        "manifest": manifest,
        "output": str(output),
        "static_only": not run and args.static_only,
        "check_adapters": not run and args.check_adapters,
    }
    env = {
        key: value
        for key, value in os.environ.items()
        if key in {"PATH", "HOME", "LANG", "DOCKER_HOST", "TMPDIR"}
        or key.startswith("SWE_SHIFT_DOCKER_")
        or key
        in {
            "SWE_SHIFT_SCRATCH_ROOT",
            "SWE_SHIFT_USE_RUNTIME_CLOSURES",
            "SWE_SHIFT_CONTENT_AUDIT",
            "SWE_SHIFT_TASK_IMAGE_RECEIPT",
        }
    }
    env["SWE_SHIFT_PROJECT_ROOT"] = str(repo)
    result = subprocess.run(
        [
            str(python),
            "-I",
            "-B",
            str(Path(__file__).with_name("worker.py")),
            *worker_roots(),
        ],
        cwd=repo,
        env=env,
        input=json.dumps(request),
        text=True,
        check=False,
    )
    preflight = read(output / "preflight.json")
    if not run or preflight["status"] != "PASS":
        return result.returncode, preflight
    from .report import report

    summary = report(output, manifest)
    _save(output / "report.json", summary)
    return result.returncode, {
        **summary["summary"],
        "report": str(output / "report.json"),
    }


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(
        prog="streampilot-benchmarks swe-shift",
        description="SWE-Shift F10/F11 自定义配对实验",
    )
    sub = parser.add_subparsers(dest="command", required=True)
    for name in ("manifest", "preflight", "run", "report", "collect"):
        cmd = sub.add_parser(name)
        cmd.add_argument("--repo", type=Path, default=ROOT / "swe-shift")
        if name == "manifest":
            cmd.add_argument("--base-url", default=DEFAULT_URL)
            cmd.add_argument("--context-window", type=int, default=8192)
        else:
            cmd.add_argument("--manifest", type=Path, required=True)
        if name in ("run", "preflight"):
            cmd.add_argument("--python", type=Path)
            subset = cmd.add_mutually_exclusive_group()
            subset.add_argument("--family", choices=FAMILIES)
            subset.add_argument(
                "--cell", action="append", help="可重复，默认选中全部 180 对"
            )
            cmd.add_argument(
                "--agent",
                choices=("scripted", *MODEL_AGENTS),
                default="scripted",
                required=name == "run",
            )
        if name == "preflight":
            checks = cmd.add_mutually_exclusive_group()
            checks.add_argument(
                "--static-only", action="store_true", help="仅准备输入和核验评测器"
            )
            checks.add_argument(
                "--check-adapters",
                action="store_true",
                help="另测干预操作，无需 Docker",
            )
        if name in ("run", "report"):
            cmd.add_argument("--run-dir", type=Path, required=True)
        if name == "collect":
            cmd.add_argument("--family", choices=FAMILIES, required=True)
            cmd.add_argument("--agent", choices=MODEL_AGENTS, default="local")
            cmd.add_argument("--run-dirs", type=Path, nargs="+", required=True)
        if name != "run":
            cmd.add_argument("--out", type=Path, required=name != "report")
    args = parser.parse_args(argv)
    repo = args.repo.resolve()
    code = 0
    try:
        commit = verify_source("swe-shift", repo)
        if args.command == "manifest":
            manifest = build(repo, commit, args.base_url, args.context_window)
            _save(_output(args.out, repo), manifest)
            value = {
                "official": False,
                "manifest": str(args.out),
                "cases": len(manifest["cases"]),
                "cells": len(manifest["cells"]),
                "arms": len(manifest["cells"]) * len(manifest["arms"]),
                "images": len(manifest["task_images"]),
            }
        else:
            manifest = checked(args.manifest, repo, commit)
            if args.command in ("report", "collect"):
                from .report import collect, report

                if args.command == "collect":
                    value = collect(
                        args.run_dirs, manifest, args.family, agent=args.agent
                    )
                    summary = value["summary"]
                    if summary["states"] != {"valid_pair": summary["selected_pairs"]}:
                        code = 2
                else:
                    value = report(args.run_dir, manifest)
                if args.out:
                    _save(_output(args.out, repo), value)
                    value = {**value["summary"], "report": str(args.out)}
            else:
                code, value = _worker(args, repo, manifest)
        print(json.dumps(value, indent=2, ensure_ascii=False))
        return code
    except (ValueError, TypeError, KeyError, OSError) as exc:
        parser.error(str(exc))


if __name__ == "__main__":
    raise SystemExit(main())
