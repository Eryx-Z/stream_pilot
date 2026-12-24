"""Frozen synthetic inbox blocks for the opt-in E0 and E2 experiments."""

import json
import os
import random
import re
import subprocess
from pathlib import Path

import streampilot
from streampilot._identity import code_identity
from streampilot.benchmarks import ROOT, SOURCES, verify_source
from streampilot.core.journal import digest, encode
from streampilot.providers.streaming import QWEN4

from .agent import OPTIONS, _unique
from .paired_tasks import development, holdout, system_prompt

TRACKS = {"E0": "local", "E2": "asynctool-extended"}
ARMS = {"E0": ["E0-00", "E0-01", "E0-10", "E0-11"], "E2": ["E2-A", "E2-B", "E2-C"]}

PROTOCOLS = {"v1": "synthetic-inbox-tagged-v1", "v2": "synthetic-inbox-tagged-v2"}
EXTENDED_ARMS = [*ARMS["E2"], "E2-D"]


def _orders(rng, arms, extended):
    if extended:
        # Balanced Latin square. Each arm runs once per position, each ordered
        # pair occurs once as adjacent arms. The v1 holdout omits D only.
        order = rng.sample(EXTENDED_ARMS, 4)
        return [
            [order[i] for i in indices if order[i] in arms]
            for indices in ((0, 1, 3, 2), (1, 2, 0, 3), (2, 3, 1, 0), (3, 0, 2, 1))
        ]
    order = rng.sample(arms, len(arms))
    return [order[i:] + order[:i] for i in range(3)]


def build(experiment, track, seed, *, split="dev", protocol="v1"):
    if experiment not in TRACKS or TRACKS[experiment] != track:
        raise ValueError("E0 使用 local，E2 使用 asynctool-extended")
    if type(seed) is not int or not 0 <= seed < 2**31:
        raise ValueError("无效的题序种子")
    if split not in ("dev", "holdout") or protocol not in PROTOCOLS:
        raise ValueError("无效的题集或提示协议")
    extended = protocol == "v2" or split == "holdout"
    if extended and experiment != "E2":
        raise ValueError("新协议和保留题仅用于 E2")
    tasks, strata = holdout() if split == "holdout" else (development(), {})
    rng = random.Random(seed)
    arms = EXTENDED_ARMS if protocol == "v2" else ARMS[experiment]
    blocks = []
    for name in tasks:
        for repeat, order in enumerate(_orders(rng, arms, extended), 1):
            blocks.append({"task": name, "repeat": repeat, "order": order})
    rng.shuffle(blocks)
    m = {
        "version": 1,
        "experiment": experiment,
        "track": track,
        "official": False,
        "split": split,
        "protocol": PROTOCOLS[protocol],
        "delay": 1,
        "tasks": tasks,
        "arms": arms,
        "blocks": blocks,
        "seed": seed,
        "initial_state": "empty inbox per assignment; reset Python RNG to seed per arm",
        "model": QWEN4,
        "base_url": "http://127.0.0.1:18085/v1",
        "options": OPTIONS,
        "server_profile": "llama-lab.sh serve-benchmark / Q4_K_M / 2 x 65536",
        "budget": 26,
        "timeout_s": 60,
        "parallel": 1,
        "hash_seed": 10,
        "primary": "strict_success" if experiment == "E0" else "provider_requests",
        "strict_success": "all_completed after observing every successful receipt, each effect exactly once, no invalid wait or outstanding call",
        "missing": "retain allocation, mark incomplete, exclude from paired deltas",
        "noninferiority_margin": None,
        "source": SOURCES["asynctool"][1],
        "code": code_identity(),
    }
    if extended:
        m.update(
            version=2,
            repeats=4,
            strata=strata,
            system_prompts={arm: system_prompt(protocol, arm) for arm in arms},
        )
    if protocol == "v2":
        m["runtime_only"] = {
            "contrast": "E2-D - E2-C",
            "primary": "strict_success",
            "checks": [
                "all assignments observed",
                "at least one joint success and automatic receipt tick",
                "all D assignments strictly pass, no omissions",
                "no paired losses or newly omitted actions",
                "no accepted or rejected model waits, incorrect automatic waits or duplicate effects",
                "no unverified evidence",
            ],
        }
    return {**m, "manifest_id": digest(m)}


def save(path: Path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("x", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=2, allow_nan=False)
        f.write("\n")


def load(path: Path, *, for_comparison=False):
    m = json.loads(path.read_bytes(), object_pairs_hook=_unique)
    if not isinstance(m, dict) or m.get("experiment") not in ("E0", "E2"):
        raise ValueError("无效的配对清单")
    protocol = next(
        (k for k, name in PROTOCOLS.items() if m.get("protocol") == name), None
    )
    expected = build(
        m["experiment"],
        m.get("track"),
        m.get("seed"),
        split=m.get("split"),
        protocol=protocol,
    )
    if for_comparison:
        # Offline inspection may run after a commit. Live jobs always pin this checkout.
        code = m.get("code")
        if not isinstance(code, dict) or not re.fullmatch(
            "[0-9a-f]{64}", str(code.get("sha256"))
        ):
            raise ValueError("缺少运行代码摘要")
        expected["code"] = code
        del expected["manifest_id"]
        expected["manifest_id"] = digest(expected)
    if encode(m) != encode(expected):
        raise ValueError("清单、代码或运行条件已变化")
    return m


def register(actions):
    manifest = actions.add_parser("manifest", help="冻结 E0 或 E2 配对实验")
    manifest.add_argument("--experiment", choices=TRACKS, required=True)
    manifest.add_argument("--track", choices=TRACKS.values(), required=True)
    manifest.add_argument("--split", choices=("dev", "holdout"), required=True)
    manifest.add_argument(
        "--protocol",
        choices=PROTOCOLS,
        default="v1",
        help="默认 v1。E2 的 v2 增加可执行时立即调用的指令和仅调度器可等待的 D 组",
    )
    manifest.add_argument("--seed", type=int, required=True)
    manifest.add_argument("--out", type=Path, required=True)

    evaluate = actions.add_parser("evaluate", help="通过本机回环端点实跑冻结的配对实验")
    evaluate.add_argument("--manifest", type=Path, required=True)
    evaluate.add_argument("--out", type=Path, required=True)

    compare = actions.add_parser(
        "compare", help="核对配对分配、轨迹和账本，生成离线报告"
    )
    compare.add_argument("--experiment", choices=TRACKS, required=True)
    compare.add_argument("--manifest", type=Path, required=True)
    compare.add_argument("--results", type=Path, required=True)
    compare.add_argument("--out", type=Path, required=True)


def assignments(m):
    return [
        {"task": b["task"], "repeat": b["repeat"], "arm": arm}
        for b in m["blocks"]
        for arm in b["order"]
    ]


def execute(args):
    if args.action == "manifest":
        m = build(
            args.experiment,
            args.track,
            args.seed,
            split=args.split,
            protocol=args.protocol,
        )
        save(args.out, m)
        print("已冻结", m["manifest_id"], args.out)
        return 0
    m = load(args.manifest, for_comparison=args.action == "compare")
    if args.out.exists():
        raise ValueError("请使用新的实验目录")
    if args.action == "compare":
        from .paired_report import compare

        if args.experiment != m["experiment"]:
            raise ValueError("实验与清单不一致")
        return compare(m, args.results, args.out)
    source = (ROOT / "asynctool").resolve()
    verify_source("asynctool", source)
    if args.out.resolve().is_relative_to(source):
        raise ValueError("实验目录须在上游仓库外")
    python = source / ".venv/bin/python"
    if not python.is_file():
        raise ValueError("缺少 AsyncTool 独立环境")
    env = dict(
        os.environ,
        PYTHONHASHSEED=str(m["hash_seed"]),
        # The pilot recomputes the manifest over every installed extension.
        PYTHONPATH=os.pathsep.join(
            str(Path(root).resolve().parent) for root in streampilot.__path__
        ),
        PYTHON_DOTENV_DISABLED="1",
        PYTHONNOUSERSITE="1",
    )
    return subprocess.run(
        [
            python,
            "-P",
            "-B",
            "-m",
            "streampilot.asynctool.pilot",
            args.manifest,
            args.out,
        ],
        env=env,
        check=False,
    ).returncode
