"""Pinned upstream inputs only. Do not import or execute upstream setup code."""

import ast
import json
import re
from hashlib import sha256
from pathlib import Path

from .protocol import Task

COMMIT = "17da111e4858b93c0cab1d88f85e1735fbd1d423"
SELECTION = {
    "1update": (4, 46, 66, 77),
    "2modification": (58, 72, 78, 82),
    "1retraction": (41, 55, 76, 95),
}
LITE = "Eval/config_files/wa/test_webarena_lite.raw.json"
HASHES = {
    LITE: "685c9cd6e0b4244268faf272a32f173c6fa4f94d4005b313c68ac121c6742402",
    "Eval/interrupt_config/raw/1update.json": "c501dabc2dfd3f5434a51582a55d0289e9177631a099d1baa3485237e660c17e",
    "Eval/interrupt_config/raw/2modification.json": "bc715fdb975ffd3fc6165e832eae55add02ed5154ec4e71f62c6cb0e3b9d24e5",
    "Eval/interrupt_config/raw/1retraction.json": "d838e20cc095255621dba46084944f0d11129073e265f5ac1dd032788cd8b52c",
}
FIXTURE_SHA = "c98490c36eb7d3bc14eb5766dcbb445b68e1262b39ad41025bc941df9ec4b444"


def verified(path: Path, digest: str) -> str:
    data = path.read_bytes()
    if sha256(data).hexdigest() != digest:
        raise ValueError(f"上游文件 SHA-256 不匹配 {path.name}")
    return data.decode()


def fixture(path: Path) -> dict:
    # Eval/browser_env/env_config.py contains multiple sites. Only this public test user.
    text = verified(path, FIXTURE_SHA)
    return ast.literal_eval(re.search(r'"shopping": (\{[^}]+\})', text)[1])


def rows(root: Path, name: str) -> dict[int, dict]:
    return {
        row["task_id"]: row for row in json.loads(verified(root / name, HASHES[name]))
    }


def scenarios(root: Path) -> list[Task]:
    base = rows(root, LITE)
    tasks = []
    for variant, ids in SELECTION.items():
        raw = rows(root, f"Eval/interrupt_config/raw/{variant}.json")
        for tid in ids:
            original, change = base[tid], raw[tid]
            if (
                original["sites"] != ["shopping"]
                or not original["require_login"]
                or original["intent"] != change["intent"]
                or len(change["updates"]) != int(variant[0])
            ):
                raise ValueError("任务清单不匹配")
            path = original["start_url"].removeprefix("__SHOPPING__") or "/"
            tasks.append(
                Task(
                    tid,
                    original["old_task_id"],
                    variant,
                    path,
                    change["transformed_initial_intent"].strip(),
                    tuple(item.strip() for item in change["updates"]),
                )
            )
    return tasks
