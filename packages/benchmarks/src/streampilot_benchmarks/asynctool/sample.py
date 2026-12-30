"""Freeze a stratified development input before evaluating either policy."""

import argparse
import json
import random
from collections import defaultdict
from hashlib import sha256
from pathlib import Path

from streampilot_benchmarks import benchmarks


def draw(tasks: list[dict], size: int, seed: int) -> tuple[list[dict], list[dict]]:
    total = len(tasks)
    if not 1 <= size <= total:
        raise ValueError(f"抽样题数须在 1 到 {total} 之间")
    groups = defaultdict(list)
    for task in tasks:
        parts = task["raw_data"]
        domains = {name for part in parts for name in part["involved_classes"]}
        groups[len(parts), len(domains) > 1].append(task)

    # Largest remainders keep the total exact. Break ties in stable stratum order.
    keys = sorted(groups)
    counts = {key: size * len(groups[key]) // total for key in keys}
    remaining = size - sum(counts.values())
    ranked = sorted(keys, key=lambda k: size * len(groups[k]) % total, reverse=True)
    for key in ranked[:remaining]:
        counts[key] += 1

    rng = random.Random(seed)
    selected, strata = [], []
    for key in keys:
        selected.extend(rng.sample(groups[key], counts[key]))
        strata.append(
            {
                "subtasks": key[0],
                "cross_domain": key[1],
                "population": len(groups[key]),
                "selected": counts[key],
            }
        )
    rng.shuffle(selected)
    return selected, strata


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(
        prog="streampilot-benchmarks asynctool sample",
        description="按子任务数和是否跨领域分层抽样，生成可复用的 --input 题单",
    )
    parser.add_argument("--source", type=Path, default=benchmarks.ROOT / "asynctool")
    parser.add_argument(
        "--seed", type=int, required=True, help="同一轮对照固定抽样种子"
    )
    parser.add_argument("--size", type=int, default=96, help="抽取完整任务数，默认 96")
    parser.add_argument("--out", type=Path, required=True, help="新建的题单目录")
    args = parser.parse_args(argv)

    commit = benchmarks.verify_source("asynctool", args.source)
    if args.out.resolve().is_relative_to(args.source.resolve()):
        raise ValueError("题单应保存在上游仓库外")
    _, _, artifact, source_sha = benchmarks.SOURCES["asynctool"]
    tasks = json.loads((args.source / artifact).read_bytes())
    selected, strata = draw(tasks, args.size, args.seed)
    raw = (json.dumps(selected, indent=2, ensure_ascii=False) + "\n").encode()
    manifest = {
        "source": commit,
        "source_sha256": source_sha,
        "seed": args.seed,
        "task_count": len(selected),
        "task_ids": [task["id"] for task in selected],
        "input_sha256": sha256(raw).hexdigest(),
        "strata": strata,
    }
    args.out.mkdir(mode=0o700, parents=True, exist_ok=False)
    path = args.out / "tasks.json"
    path.write_bytes(raw)
    (args.out / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
    print(
        f"已抽取 {len(selected)}/{len(tasks)} 题，种子 {args.seed}，使用 --input {path}"
    )
    return 0
