"""Read only complete paired evidence. Counts are unweighted and subset-specific."""

import json
from collections import Counter
from hashlib import sha256
from pathlib import Path

from streampilot.core.journal import digest, encode

from .manifest import ARMS, read, selection


def _receipt(folder: Path, score: dict, name: str) -> dict:
    ref = f"receipts/{name}.json"
    receipt = read(folder / ref)
    payload = receipt["payload"]
    # Upstream canonical JSON for receipt digests includes the trailing LF.
    fingerprint = sha256((encode(payload) + "\n").encode()).hexdigest()
    if not (
        ref in score["receipt_refs"]
        and receipt["receipt_type"] == name.split("-")[1]
        and all(receipt[k] == score[k] for k in ("arm", "case_id", "episode_id"))
        and receipt["valid"] is True
        and receipt["failure_code"] is None
        and receipt["payload_sha256"] == fingerprint
    ):
        raise ValueError(f"分支证据不符 {folder.name} {name}")
    return payload


def _usage(folder: Path, score: dict, prefix_calls: int) -> int:
    cost = _receipt(folder, score, "06-cost")
    usage = cost["usage"]
    turns = cost["turns"]
    calls = usage["model_calls"]
    if not (
        all(
            type(n) is int and n >= 0
            for n in (turns, calls, usage["prompt_tokens"], usage["completion_tokens"])
        )
        and calls == (prefix_calls + turns if prefix_calls else 0)
        and score["cost"]
        == {
            "turns": turns,
            "tool_calls": turns,
            "input_tokens": usage["prompt_tokens"],
            "output_tokens": usage["completion_tokens"],
            "wall_seconds": cost["wall_seconds"],
        }
    ):
        raise ValueError(f"用量凭证与分支记录不符 {score['episode_id']}")
    return calls


def _outcome(
    folder: Path,
    cell: str,
    model: str,
    image: str,
    *,
    prefix_calls: int = 0,
    calls: int = 0,
) -> dict:
    if not folder.exists():
        return {"state": "unstarted"}
    if (folder / "fault.json").is_file():
        fault = read(folder / "fault.json")
        if fault["cell"] != cell or fault["state"] not in {
            "provider_blocked",
            "pending_transport",
            "benchmark_fault",
            "pending_adjudication",
        }:
            raise ValueError(f"故障记录不符 {cell}")
        return {"state": fault["state"], "error_class": fault["error_class"]}
    if not (folder / "pair.json").is_file():
        return {"state": "incomplete"}
    case, _ = cell.split("@")
    pair = read(folder / "pair.json")
    pair_id = f"{case}--{model}--{cell.replace('@', '-')}--r0"
    prefix = pair["prefix_snapshot_digest"]
    if not (
        pair["case_id"] == case
        and pair["pair_id"] == pair_id
        and pair["pair_protocol"] == "strict_same_prefix"
        and pair["container"]["image_id"] == image
        and [b["arm"] for b in pair["branches"]] == list(ARMS)
        and prefix
    ):
        raise ValueError(f"配对边界或镜像不符 {cell}")
    results = {"state": "valid_pair", "prefix_snapshot_digest": prefix}
    failures = {}
    vectors = {}
    shared = None
    branch_calls = 0
    for branch in pair["branches"]:
        arm = branch["arm"]
        directory = folder / arm
        score = read(directory / "score.json")
        fork = _receipt(directory, score, "00-fork")
        oracle = _receipt(directory, score, "04-oracle")
        branch_calls += _usage(directory, score, prefix_calls)
        if not (
            score["arm"] == arm
            and score["case_id"] == case
            and score["episode_id"] == f"{pair_id}--{arm}"
            and (shared is None or shared == fork)
            and fork["snapshot_digest"] == prefix
            and fork["agent_state_sha256"] == pair["prefix_agent_state_sha256"]
            and fork["adapter_digest"] == pair["prefix_adapter_digest"]
            and score["model_id"] == model
            and score["harness_valid"] is True
            and isinstance(score["strict_success"], bool)
            and score["strict_success"] is branch["strict_success"]
            and score["strict_success"] is oracle["strict_success"]
            and score["vector"] == oracle["vector"]
        ):
            raise ValueError(f"分支证据不符 {cell} {arm}")
        shared = fork
        results[arm] = score["strict_success"]
        failures[arm] = score["failure_codes"]
        vectors[arm] = score["vector"]
    # Both branches inherit the reference agent's counters at the fork.
    if branch_calls - prefix_calls != calls:
        raise ValueError(f"模型调用记录与分支用量不符 {cell}")
    return {**results, "failure_codes": failures, "vectors": vectors}


def check_canaries(root: Path, manifest: dict, plan: dict, preflight: dict) -> None:
    tasks = {}
    for cell in plan["cells"]:
        case = manifest["cases"][cell.split("@")[0]]
        tasks.setdefault(case["instance_id"], cell)
    if preflight["canaries"] != list(tasks.values()):
        raise ValueError("脚本预检未覆盖每个任务")
    for task, cell in tasks.items():
        result = _outcome(
            root / "canaries" / cell,
            cell,
            "deterministic-script",
            preflight["images"][task],
        )
        if not all(result.get(arm) is True for arm in ARMS):
            raise ValueError(f"脚本预检失败 {cell}")


def _model_calls(log: Path, plan: dict) -> tuple[Counter, set[str]]:
    if not log.exists():
        return Counter(), set()
    if plan["agent"] != "local":
        raise ValueError("脚本运行不得调用模型")
    requests = {}
    attempted = set()
    responses = {}
    model = plan["model_id"]
    with log.open(encoding="utf-8") as events:
        for line in events:
            event = json.loads(line)
            cell = event["temporal_cell_id"]
            key = event["request_id"]
            if event["event"] == "request_started":
                if (
                    cell not in plan["cells"]
                    or key in requests
                    or event["expected_model"] != model
                ):
                    raise ValueError("模型调用与任务分配不符")
                requests[key] = cell
            elif requests.get(key) != cell or key in responses:
                raise ValueError("模型调用记录顺序或归属错误")
            elif event["event"] == "transport_attempt":
                attempted.add(key)
            elif event["event"] == "response_received":
                responses[key] = (
                    key in attempted
                    and event["identity_match"] is True
                    and event["expected_model"]
                    == event["expected_response_model"]
                    == event["observed_model"]
                    == model
                )
    # The request is registered before the provider lock is acquired. A lock
    # conflict can leave a request with no transport attempt. Deduplicate retries.
    calls = Counter(requests[key] for key in attempted)
    unverified = {cell for key, cell in requests.items() if not responses.get(key)}
    return calls, unverified


def _counts(rows: list[dict]) -> dict:
    valid = [row for row in rows if row["state"] == "valid_pair"]
    return {
        "selected": len(rows),
        "valid_pairs": len(valid),
        "clean": sum(row["clean_noop"] for row in valid),
        "shifted": sum(row["relevant_shift"] for row in valid),
        "both": sum(row["clean_noop"] and row["relevant_shift"] for row in valid),
    }


def report(root: Path, manifest: dict) -> dict:
    plan = read(root / "selection.json")
    expected = selection(manifest, plan["agent"], plan["cells"])
    if plan != {**expected, "command": "run"} or digest(
        read(root / "manifest.json")
    ) != digest(manifest):
        raise ValueError("仅可复核同一清单下的运行记录")
    preflight = read(root / "preflight.json")
    if preflight["status"] != "PASS" or preflight["materialized"] != len(plan["cells"]):
        raise ValueError("预检未通过，无法统计配对")
    if plan["agent"] == "local":
        if preflight["served_model"] != plan["model_id"]:
            raise ValueError("预检模型与清单不符")
        check_canaries(root, manifest, plan, preflight)
    calls, unverified = _model_calls(root / "model-calls.jsonl", plan)
    rows = []
    for cell in plan["cells"]:
        case_id, position = cell.split("@")
        case = manifest["cases"][case_id]
        image = preflight["images"][case["instance_id"]]
        outcome = _outcome(
            root / "cells" / cell,
            cell,
            plan["model_id"],
            image,
            prefix_calls=case["action_indices"][position]
            if plan["agent"] == "local"
            else 0,
            calls=calls[cell],
        )
        if (
            plan["agent"] == "local"
            and outcome["state"] == "valid_pair"
            and (not calls[cell] or cell in unverified)
        ):
            raise ValueError(f"本机模型调用缺失或响应身份不符 {cell}")
        rows.append(
            {
                "cell": cell,
                "family": case["family_id"],
                "position": position,
                "model_calls": calls[cell],
                **outcome,
            }
        )
    return _summarize(manifest, plan, rows)


def _summarize(manifest: dict, plan: dict, rows: list[dict]) -> dict:
    summary = {
        "official": False,
        "agent": plan["agent"],
        "model_id": plan["model_id"],
        "selected_pairs": len(rows),
        "subset_pairs": len(manifest["cells"]),
        "states": dict(Counter(row["state"] for row in rows)),
        "model_calls": sum(row["model_calls"] for row in rows),
    }
    if plan["agent"] == "scripted":
        summary["passed_canaries"] = _counts(rows)["both"]
    else:
        summary["strict_success_counts"] = _counts(rows)
        for field in ("family", "position"):
            summary[f"by_{field}"] = {
                key: _counts([r for r in rows if r[field] == key])
                for key in sorted({r[field] for r in rows})
            }
    return {"summary": summary, "selection": plan, "pairs": rows}


def collect(roots: list[Path], manifest: dict, family: str) -> dict:
    """Audit disjoint model partitions against one complete family assignment."""
    cells = [c for c in manifest["cells"] if c.split("-")[1] == family]
    plan = {**selection(manifest, "local", cells), "command": "collect"}
    assigned = set(cells)
    rows = {}
    images = {}
    parts = []
    for root in roots:
        part = report(root, manifest)
        selected = part["selection"]
        if selected["agent"] != "local" or not assigned.issuperset(selected["cells"]):
            raise ValueError("分片须来自指定家族的本机模型运行")
        for task, image in read(root / "preflight.json")["images"].items():
            if images.setdefault(task, image) != image:
                raise ValueError(f"分片之间的镜像不一致 {task}")
        # An interrupted partition may have selected a tail it never started.
        # Only such untouched assignments can be picked up by a later run.
        parts.append(digest(part))
        for row in part["pairs"]:
            cell = row["cell"]
            if row["state"] == "unstarted" and not row["model_calls"]:
                continue
            if cell in rows:
                raise ValueError(f"配对单元重复执行 {cell}")
            rows[cell] = row
    if set(rows) != assigned:
        raise ValueError(f"家族还有 {len(assigned - set(rows))} 个未执行的配对单元")
    combined = _summarize(manifest, plan, [rows[cell] for cell in cells])
    combined["partitions_sha256"] = parts
    combined["images"] = images
    return combined
