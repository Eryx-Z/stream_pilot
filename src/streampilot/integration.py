"""Opt-in P0 commands. Existing evaluation manifests remain unchanged."""

import argparse
import importlib.util
import os
import subprocess
import sys
import tomllib
import xml.etree.ElementTree as ET
from dataclasses import asdict
from hashlib import sha256
from pathlib import Path

from .asynctool import paired
from .core.journal import digest, encode
from .evaluation import _report_storage, archive, cases, experiments, manifest
from .evaluation.delivery import CASES, run_case
from .execution.inbox import INBOX
from .replay_view import render_delivery

_SOURCE = "report-switch-01.B"
_PROFILE = {
    "run": {
        "profile": "integrated-v1",
        "track": "local",
        "provider": "fixture-replay",
        "policy": "patch_async",
    },
    "scheduler": {
        "mode": "dependency",
        "max_inflight_reads": 3,
        "allow_receipt_tick": False,
    },
    "effects": {
        "backend": "local-service",
        "require_reconciliation": True,
        "max_resends": 1,
    },
    "context": {"mode": "full", "cache_mode": "off", "require_sealed_blocks": True},
}


def register(commands):
    parser = commands.add_parser(
        "integration", help="离线演示、P0 验收及 E0 / E2 配对实验"
    )
    actions = parser.add_subparsers(dest="action", required=True)
    paired.register(actions)
    demo = actions.add_parser("demo", help="生成模拟收件箱时间线")
    demo.add_argument("--case", choices=("delivery-switch-01",), required=True)
    verify = actions.add_parser("verify", help="运行项目中的离线集成验收")
    verify.add_argument("--suite", choices=("p0",), required=True)
    for sub in (demo, verify):
        sub.add_argument("--out", type=Path, required=True)
        sub.add_argument("--config", type=Path, required=True)


def _config(path):
    config = tomllib.loads(path.read_text(encoding="utf-8"))
    run = config.get("run")
    seed = run.get("seed") if isinstance(run, dict) else None
    expected = {**_PROFILE, "run": {**_PROFILE["run"], "seed": seed}}
    if (
        type(seed) is not int
        or not 0 <= seed < 2**31
        or config != expected
        or encode(config) != encode(expected)
    ):
        raise ValueError("P0 只支持本地固定回放配置，请检查 configs/integration.toml")
    return config


async def _workbook(root, m):
    await experiments.evaluate(root, m)
    run = archive.read_run(root, m, m["runs"][0])
    _report_storage.validate(run, m)
    if not run["score"]["strict_success"] or run["state"]["status"] != "SUCCEEDED":
        raise ValueError("财报未通过独立验收")
    pubs = [e for e in run["observations"] if e["type"] == "publication"]
    pub = pubs[-1]
    content = (run["artifacts"] / pub["path"]).read_bytes()
    if (
        sha256(content).hexdigest() != pub["sha256"]
        or pub["head_id"] != run["state"]["head_id"]
    ):
        raise ValueError("财报版本不一致")
    (root.parent / "report.xlsx").write_bytes(content)
    return {k: pub[k] for k in ("head_id", "sha256")}


# The acceptance IDs refer to the draft, not the historical test name prefixes.
_CHECKS = {
    "T01": "test_experiments.py::test_t03_trial_and_independent_binding",
    "T02/T03": "test_interleavings.py::test_actual_boundary_before_handoff_or_after_validation",
    "T04": "test_interleavings.py::test_overlapping_revisions_preserve_both_prefixes_then_reject_older_answer",
    "T05": "test_interleavings.py::test_coalesced_drop_and_readd_cannot_rebind_the_first_occurrence",
    "T06/T07/T14": "test_progress_session.py",
    "T08/T09/T17/T22": "test_delivery_order.py",
    "T09/T10/T11/T12/T13/T21": "test_delivery.py",
    "T16/T23": "test_integration_baseline.py",
    "T17": "test_oracle.py::test_negative_histories",
    "T19": "test_progress.py",
    "T20": "test_extended.py",
    "T24": "test_progress_audit.py",
}


def _verify(root):
    project = Path(__file__).resolve().parents[2]
    if (
        importlib.util.find_spec("pytest") is None
        or not (project / "tests/test_delivery.py").is_file()
    ):
        return {"status": "missing_dependency", "reason": "需要项目源码和 pytest"}, 2
    xml = root / "checks.xml"
    args = [
        sys.executable,
        "-m",
        "pytest",
        "-q",
        *("tests/" + s for s in _CHECKS.values()),
    ]
    env = {k: v for k, v in os.environ.items() if not k.startswith("PYTEST_")}
    collection = subprocess.run(
        [*args, "--collect-only"],
        cwd=project,
        env=env,
        check=False,
        capture_output=True,
        text=True,
    )
    expected = {
        line
        for line in collection.stdout.splitlines()
        if line.startswith("tests/") and "::" in line
    }
    with (root / "checks.log").open("w") as log:
        log.write(collection.stdout + collection.stderr)
        log.flush()
        result = subprocess.run(
            [*args, "--junitxml", str(xml)],
            check=False,
            cwd=project,
            stdout=log,
            stderr=subprocess.STDOUT,
            env=env,
        )
    checks = []
    actual = set()
    if xml.exists():
        for row in ET.parse(xml).iter("testcase"):
            status = next(
                (
                    key
                    for key in ("error", "failure", "skipped")
                    if row.find(key) is not None
                ),
                "passed",
            )
            module = row.get("classname", "").split(".")[-1]
            node = f"tests/{module}.py::{row.get('name')}"
            checks.append({"test": row.get("name"), "node_id": node, "status": status})
            actual.add(node)
    incomplete = (
        collection.returncode != 0
        or not expected
        or expected != actual
        or len(actual) != len(checks)
        or any(r["status"] == "skipped" for r in checks)
    )
    code = (
        2
        if incomplete
        else int(result.returncode != 0 or any(r["status"] != "passed" for r in checks))
    )
    return {
        "status": ("passed", "failed", "incomplete")[code],
        "checks": checks,
        "missing": sorted(expected - actual),
        "unexpected": sorted(actual - expected),
        "scope": _CHECKS,
    }, code


async def execute(args: argparse.Namespace) -> int:
    if args.action not in ("demo", "verify"):
        return paired.execute(args)
    config = _config(args.config)
    root = args.out.resolve()
    if root.exists():
        raise ValueError("输出目录已存在，请使用新路径")
    m = manifest.build(
        case_ids=[_SOURCE],
        split=cases.describe(_SOURCE)["split"],
        policies=[config["run"]["policy"]],
        seed=config["run"]["seed"],
    )
    root.mkdir(parents=True)
    book = await _workbook(root / "source", m)
    meta = {
        "version": 1,
        "case": "delivery-switch-01",
        "timelines": CASES,
        "config": config,
        "config_hash": digest(config),
        "source_manifest_id": m["manifest_id"],
        "source": book,
        "code": m["code"],
        "clock": "serial barriers",
        "contract": asdict(INBOX),
        "check_limit": 2,
        "deadline_s": 180,
    }
    (root / "manifest.json").write_text(encode(meta) + "\n", encoding="utf-8")
    rows = [
        run_case(root / name, name, book["sha256"], meta["config_hash"])
        for name in CASES
    ]
    (root / "replay.html").write_text(render_delivery(rows), encoding="utf-8")
    verdict = {"cases": {row["case"]: row["verdict"] for row in rows}}
    code = int(not all(v["passed"] for v in verdict["cases"].values()))
    if args.action == "verify":
        verdict["suite"], status = _verify(root)
        code = max(status, code)
    verdict["passed"] = code == 0
    (root / "verdict.json").write_text(encode(verdict) + "\n", encoding="utf-8")
    print(("验收通过", "验收失败", "验收不完整")[code], root / "verdict.json")
    print("离线回放", root / "replay.html")
    return code
