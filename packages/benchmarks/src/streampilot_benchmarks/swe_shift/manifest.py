"""Freeze the public F10/F11 grid without exposing evaluator inputs."""

import json
from collections import Counter
from pathlib import Path

from streampilot.providers import endpoints

from streampilot_benchmarks._json import digest

FAMILIES = ("F10", "F11")
MODEL_AGENTS = ("local", "streampilot")
LEGACY_PILOT_ID = "streampilot-swe-shift-v2"
PILOT_ID = "streampilot-swe-shift-v3"
ARMS = ("clean_noop", "relevant_shift")
POSITIONS = tuple(f"T{n}" for n in range(10, 100, 10))
DEFAULT_URL = endpoints.default_endpoint(endpoints.QWEN4)


def read(path: Path) -> dict:
    value = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(value, dict):
        raise TypeError(f"需要 JSON 对象 {path}")
    return value


def model_config(base_url: str, context: int) -> dict:
    if type(context) is not int or context <= 1024:
        raise ValueError("每槽上下文须大于单次输出上限 1024")
    return {
        "endpoint": endpoints.loopback(base_url).removesuffix("/v1"),
        "model_id": endpoints.QWEN4,
        "response_model_id": endpoints.QWEN4,
        "temperature": 0,
        "seed": 20261218,
        "max_tokens": 1024,
        "context_window": context,
        "thinking_mode": "disabled",
        "reasoning_effort": "none",
    }


def build(
    repo: Path, commit: str, base_url: str = DEFAULT_URL, context: int = 8192
) -> dict:
    model = model_config(base_url, context)
    profile = read(repo / "profiles/benchmark.json")
    if (
        profile["benchmark_id"] != "swe-shift"
        or tuple(profile["arms"]) != ARMS
        or tuple(profile["tau_labels"]) != POSITIONS
        or profile["repeats"] != 1
    ):
        raise ValueError("SWE-Shift 配对协议或干预位置不符")
    cells = [cell for cell in profile["cells"] if cell.split("-")[1] in FAMILIES]
    cases = {}
    images = {}
    for case_id in dict.fromkeys(cell.split("@")[0] for cell in cells):
        case = read(repo / "cases/public" / case_id / "case.json")
        grid = read(repo / "temporal/public" / case_id / "grid.json")
        indices = [row["action_index"] for row in grid["cells"]]
        base = case["base_task"]
        family = case_id.split("-")[1]
        if not (
            case_id == case["case_id"] == grid["base_case_id"]
            and family == case["family_id"] == grid["family_id"]
            and case["archetype_id"] == grid["archetype_id"]
            and base["root_digest"] == grid["root_digest"]
            and grid["private_treatment_truth_exposed"] is False
            and case["pair_protocol"] == "strict_same_prefix"
            and case["strict_fork_required"] is True
            and tuple(case["arms"]) == ARMS
            and tuple(row["tau_label"] for row in grid["cells"]) == POSITIONS
            and all(type(index) is int and index > 0 for index in indices)
            and sorted(set(indices)) == indices
            and [row["temporal_cell_id"] for row in grid["cells"]]
            == [f"{case_id}@{label}" for label in POSITIONS]
        ):
            raise ValueError(f"场景和公开时间网格不符 {case_id}")
        task = base["instance_id"]
        if images.setdefault(task, base["container_image"]) != base["container_image"]:
            raise ValueError(f"同一任务使用了不同镜像 {task}")
        cases[case_id] = {
            "family_id": family,
            "archetype_id": grid["archetype_id"],
            "instance_id": task,
            "base_commit": base["base_commit"],
            "root_digest": grid["root_digest"],
            "cluster_id": grid["cluster_id"],
            "action_indices": {
                row["tau_label"]: row["action_index"] for row in grid["cells"]
            },
        }
    if Counter(row["family_id"] for row in cases.values()) != {
        "F10": 10,
        "F11": 10,
    } or cells != [f"{case}@{pos}" for case in cases for pos in POSITIONS]:
        raise ValueError("每个家族须有 10 个场景，每个场景各含一次 T10 至 T90")
    return {
        "schema": "streampilot.swe-shift.v1",
        "official": False,
        "source_commit": commit,
        "profile_sha256": digest(profile),
        "families": list(FAMILIES),
        "arms": list(ARMS),
        "cases": cases,
        "cells": cells,
        "task_images": images,
        "reference_agent": model,
    }


def checked(path: Path, repo: Path, commit: str) -> dict:
    manifest = read(path)
    model = manifest["reference_agent"]
    expected = build(repo, commit, model["endpoint"] + "/v1", model["context_window"])
    if digest(manifest) != digest(expected):
        raise ValueError("清单与上游版本、配对分配或本机模型配置不一致")
    return expected


def selection(manifest: dict, agent: str, cells: list[str] | None) -> dict:
    selected = manifest["cells"] if cells is None else cells
    if (
        agent not in ("scripted", *MODEL_AGENTS)
        or not selected
        or len(set(selected)) != len(selected)
        or not set(selected).issubset(manifest["cells"])
    ):
        raise ValueError("须指定有效代理和清单内不重复的配对单元")
    return {
        "manifest_sha256": digest(manifest),
        "official": False,
        "agent": agent,
        "model_id": endpoints.QWEN4
        if agent in MODEL_AGENTS
        else "deterministic-script",
        **({"policy": PILOT_ID} if agent == "streampilot" else {}),
        "cells": selected,
    }
