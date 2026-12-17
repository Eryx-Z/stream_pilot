"""Freeze a reproducible assignment and reject drift before any provider is created."""

import math
import os
import platform
import random
import re
import sqlite3
import subprocess
import tomllib
from collections.abc import Sequence
from copy import deepcopy
from importlib.metadata import version
from pathlib import Path

from streampilot.core.journal import digest
from streampilot.execution.limits import Limits

from . import _files, cases

PACKAGE = Path(__file__).resolve().parents[1]
_SCORING = (
    "_answers",
    "_computed",
    "_evidence",
    "_intervention",
    "_requests",
    "_workbook",
    "cases",
    "diagnosis",
    "oracle",
    "trial",
)


def _git(project: Path, *args: str) -> str:
    return subprocess.run(
        ["git", "-C", project, *args],
        check=True,
        env={"PATH": os.environ.get("PATH", os.defpath), "GIT_OPTIONAL_LOCKS": "0"},
        text=True,
        capture_output=True,
        timeout=5,
    ).stdout.strip()


def code_identity() -> dict:
    """Fingerprint the installed module tree. A caller's working tree is irrelevant."""
    files = {
        path.relative_to(PACKAGE).as_posix(): _files.checksum(path)
        for path in PACKAGE.rglob("*")
        if path.is_file()
        and "__pycache__" not in path.parts
        and path.suffix not in (".pyc", ".pyo")
    }
    project = PACKAGE.parents[1]
    source = PACKAGE.parent.name == "src" and (project / "pyproject.toml").is_file()
    if source:
        installed = tomllib.loads((project / "pyproject.toml").read_text())["project"][
            "version"
        ]
    else:
        installed = version("streampilot")
    identity = {
        "version": installed,
        "origin": "installed",
        "commit": None,
        "dirty": None,
        "sha256": digest(files),
    }
    if not source:
        return identity
    config = [
        project / "pyproject.toml",
        project / "uv.lock",
        *(project / "configs").rglob("*"),
    ]
    identity.update(
        origin="source",
        config_sha256=digest(
            {
                p.relative_to(project).as_posix(): _files.checksum(p)
                for p in config
                if p.is_file()
            }
        ),
    )
    if (project / ".git").exists():
        try:
            commit = _git(project, "rev-parse", "--verify", "HEAD")
            changed = _git(
                project,
                "status",
                "--porcelain",
                "--untracked-files=all",
                "--",
                "src/streampilot",
                "pyproject.toml",
                "uv.lock",
                "configs",
            )
        except (subprocess.SubprocessError, OSError):
            pass
        else:
            identity.update(commit=commit, dirty=bool(changed))
    return identity


def scorer_identity() -> dict:
    files = {
        name: _files.checksum(PACKAGE / "evaluation" / f"{name}.py")
        for name in _SCORING
    }
    return {"version": 1, "sha256": digest(files), "openpyxl": version("openpyxl")}


def environment() -> dict:
    cpu = platform.processor()
    try:
        for line in Path("/proc/cpuinfo").read_text().splitlines():
            if line.startswith("model name"):
                cpu = line.partition(":")[2].strip()
                break
    except OSError:
        pass
    return {
        "python": platform.python_version(),
        "implementation": platform.python_implementation(),
        "system": platform.system(),
        "release": platform.release(),
        "machine": platform.machine(),
        "cpu": cpu or None,
        "logical_cpus": os.cpu_count(),
        "sqlite": sqlite3.sqlite_version,
        "openpyxl": version("openpyxl"),
    }


def fixture_profile() -> dict:
    return {
        "provider": "fixture-replay",
        "model": "fixture-replay",
        "revision": cases.hashes()["replies"],
        "prompt_hash": _files.checksum(PACKAGE / "execution" / "semantic.py"),
        "schema_hash": _files.checksum(PACKAGE / "planning" / "schema.py"),
        "sampling": None,
        "unsupported": ["temperature", "seed"],
        "price_version": "offline-zero",
        "max_paid_usd": 0,
    }


def _public(value: object) -> None:
    """Reject transport secrets or payloads accidentally passed as public metadata."""
    if isinstance(value, dict):
        for key, item in value.items():
            if not isinstance(key, str) or re.fullmatch(
                r"api[_-]?key|authorization|headers?|password|secret|credentials?|"
                r"(access_|refresh_)?token|raw(_response)?|reasoning|messages?",
                key,
                re.IGNORECASE,
            ):
                raise ValueError("公开配置不能包含凭据、请求正文、原始响应或私有推理")
            _public(item)
    elif isinstance(value, list):
        for item in value:
            _public(item)
    elif isinstance(value, str):
        if re.search(r"(?i)\b(?:sk-|bearer\s)|://[^/\s]+@", value):
            raise ValueError("公开配置不能包含密钥或连接凭据")
    elif value is not None and type(value) not in (int, float, bool):
        raise ValueError("公开配置只接受 JSON 值")


def _assignment(
    rows: list[dict], arms: list[str], seed: int, repeats: int
) -> list[dict]:
    rng = random.Random(seed)
    pairs = [(r, n) for n in range(1, repeats + 1) for r in rows]
    rng.shuffle(pairs)
    runs = []
    for row, n in pairs:
        eligible = [p for p in arms if p != "filter_only" or row["filter_only"]]
        rng.shuffle(eligible)
        for policy in eligible:
            runs.append({"case_id": row["case_id"], "policy": policy, "repeat": n})
    if {entry["policy"] for entry in runs} != set(arms):
        raise ValueError("所选策略在该组场景没有合格样本")
    return runs


def build(
    *,
    suite: str = "local",
    split: str = "dev",
    policies: Sequence[str] = cases.POLICIES[:2],
    mode: str = "end_to_end",
    seed: int = 20261218,
    repeats: int = 1,
    profile: dict | None = None,
    timeout_s: float = 180,
    max_requests: int = 12,
    max_tools: int = 40,
    model_timeout_s: float = 30,
    read_timeout_s: float = 15,
    case_ids: Sequence[str] | None = None,
    reverse: bool = False,
) -> dict:
    if (
        suite != "local"
        or split not in ("dev", "holdout")
        or mode not in ("end_to_end", "same_state")
    ):
        raise ValueError("本地清单须指定开发集或留出集及有效的比较模式")
    if type(seed) is not int or type(repeats) is not int or repeats < 1:
        raise ValueError("种子须为整数，重复次数须为正整数")
    if any(
        type(n) not in (float, int) or not math.isfinite(n) or n <= 0
        for n in (timeout_s, model_timeout_s, read_timeout_s)
    ):
        raise ValueError("总时限及各类超时须为有限正数")
    limits = {
        "max_requests": max_requests,
        "max_tools": max_tools,
        "model_timeout_s": model_timeout_s,
        "read_timeout_s": read_timeout_s,
    }
    Limits(**limits)
    arms = list(policies)
    if (
        not arms
        or any(p not in cases.POLICIES for p in arms)
        or len(set(arms)) != len(arms)
    ):
        raise ValueError("策略必须有效、非空且不重复")
    rows = cases.cases(split)
    if case_ids is not None:
        rows = [r for r in rows if r["case_id"] in case_ids]
        if not rows or len(case_ids) != len(rows):
            raise ValueError("指定场景为空、重复或不在所选分组中")
    if (
        type(reverse) is not bool
        or reverse
        and [r["case_id"] for r in rows] != ["report-switch-01.B"]
    ):
        raise ValueError("交换次序只适用于贯穿 B 的诊断复验")
    config = fixture_profile() if profile is None else deepcopy(profile)
    _public(config)
    if not isinstance(config, dict) or not all(
        isinstance(config.get(k), str) and config[k]
        for k in ("provider", "model", "revision", "prompt_hash")
    ):
        raise ValueError("提供器公开配置缺少模型、版本或提示摘要")
    m = {
        "schema_version": 1,
        "spec_version": "1.0",
        "suite": suite,
        "split": split,
        "mode": mode,
        "diagnostic": case_ids is not None,
        "reverse": reverse,
        "seed": seed,
        "repeats": repeats,
        "policies": arms,
        "cases": rows,
        "runs": _assignment(rows, arms, seed, repeats),
        "profile": config,
        "limits": limits,
        "timeout_s": timeout_s,
        "execution": {
            "max_reads": 3,
            "max_foreground_actions": 1,
            "max_repair_calls": 1,
            "max_full_fallbacks": 1,
            "workers": 1,
        },
        "data": cases.hashes(),
        "scorer": scorer_identity(),
        "code": code_identity(),
        "environment": environment(),
    }
    return {**m, "manifest_id": digest(m)}


def validate(m: dict, *, analysis: bool = False) -> None:
    """Rebuild the population. Analysis can use newer runner code but the same oracle."""
    try:
        if (
            digest({k: v for k, v in m.items() if k != "manifest_id"})
            != m["manifest_id"]
        ):
            raise ValueError("清单内容或摘要已改变")
        expected = build(
            **{
                k: m[k]
                for k in (
                    "suite",
                    "split",
                    "policies",
                    "mode",
                    "seed",
                    "repeats",
                    "profile",
                    "timeout_s",
                    "reverse",
                )
            },
            **m["limits"],
            case_ids=[r["case_id"] for r in m["cases"]] if m["diagnostic"] else None,
        )
        if set(m) != set(expected):
            raise ValueError("清单字段与当前协议不符")
        if analysis:
            if (
                set(m["environment"]) != set(expected["environment"])
                or not {"sha256", "origin", "version", "commit", "dirty"}
                <= m["code"].keys()
                or not m["code"]["sha256"]
            ):
                raise ValueError("清单缺少原运行环境或代码摘要")
            expected.update(code=m["code"], environment=m["environment"])
        differences = [
            k for k in m if k != "manifest_id" and digest(m[k]) != digest(expected[k])
        ]
        if differences:
            raise ValueError(f"清单不匹配 {', '.join(sorted(differences))}，请新建实验")
    except (KeyError, TypeError, AttributeError, OverflowError) as exc:
        raise ValueError("清单字段缺失或类型无效") from exc


def load(path: Path, *, analysis: bool = False) -> dict:
    m = _files.read(path)
    validate(m, analysis=analysis)
    return m
