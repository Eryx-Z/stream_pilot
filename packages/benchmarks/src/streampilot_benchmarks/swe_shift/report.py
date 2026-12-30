"""Read only complete paired evidence. Counts are unweighted and subset-specific."""

import json
from collections import Counter
from hashlib import sha256
from pathlib import Path

from streampilot_benchmarks._json import digest, encode

from .manifest import ARMS, LEGACY_PILOT_ID, MODEL_AGENTS, PILOT_ID, read, selection


def _fingerprint(payload: dict) -> str:
    # Upstream canonical JSON for receipt digests includes the trailing LF.
    return sha256((encode(payload) + "\n").encode()).hexdigest()


def _receipt(folder: Path, score: dict, name: str) -> dict:
    ref = f"receipts/{name}.json"
    receipt = read(folder / ref)
    payload = receipt["payload"]
    if not (
        ref in score["receipt_refs"]
        and receipt["receipt_type"] == name.split("-")[1]
        and all(receipt[k] == score[k] for k in ("arm", "case_id", "episode_id"))
        and receipt["valid"] is True
        and receipt["failure_code"] is None
        and receipt["payload_sha256"] == _fingerprint(payload)
    ):
        raise ValueError(f"分支证据不符 {folder.name} {name}")
    return payload


def model_context(folder: Path, row: dict, reference: dict, agent_type: str) -> dict:
    """Additional cross-policy checks for an already collected model pair."""
    branch = folder / ARMS[0]
    fork = _receipt(branch, read(branch / "score.json"), "00-fork")
    binding = fork["strict_prefix_binding"]
    captured = binding["captured_states"]
    budget = captured["remaining_budget"]
    state = captured["rng_config"]["serialized_agent_state"]
    config = state["config"]
    prefix = state["counters"]
    keys = ("model_calls", "prompt_tokens", "completion_tokens")
    if not (
        _fingerprint(budget) == binding["budget_state_sha256"]
        and _fingerprint(state)
        == binding["serialized_agent_state_sha256"]
        == fork["agent_state_sha256"]
        and state["agent_type"] == agent_type
        and all(config[k] == v for k, v in reference.items())
        and all(type(prefix[k]) is int and prefix[k] >= 0 for k in keys)
        and prefix["model_calls"] == budget["prefix_actions_used"]
    ):
        raise ValueError(f"模型、前缀预算或配置与分叉凭证不符 {row['cell']}")
    # Each cost receipt includes the copied prefix. Count that prefix once.
    totals = {k: -prefix[k] for k in keys}
    for arm in ARMS:
        branch = folder / arm
        cost = _receipt(branch, read(branch / "score.json"), "06-cost")
        usage = cost["usage"]
        if (
            any(usage[k] < prefix[k] for k in keys)
            or cost["turns"] > budget["branch_steps_remaining"]
        ):
            raise ValueError(f"用量与分叉预算不符 {row['cell']}")
        for k in keys:
            totals[k] += usage[k]
    if totals["model_calls"] != row["model_calls"]:
        raise ValueError(f"前缀调用数与分支不符 {row['cell']}")
    return {
        "config_sha256": digest(config),
        "budget_sha256": binding["budget_state_sha256"],
        "history_sha256": digest([state["task_prompt"], state["history"]]),
        "usage": totals,
    }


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
    if plan["agent"] not in MODEL_AGENTS:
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


def _policy_audit(folder: Path, prefix: int, calls: int, policy: str) -> dict:
    """Match the single online log to both ATIF snapshots, including copied turns."""
    from .review import Review

    with (folder / "streampilot.jsonl").open(encoding="utf-8") as stream:
        entries = [json.loads(line) for line in stream]
    if len(entries) != calls:
        raise ValueError(f"策略记录与调用数不符 {folder.name}")
    offset = prefix
    guards = dict.fromkeys(ARMS, 0)
    for arm in ARMS:
        branch = folder / arm
        trace = read(branch / "trajectory.atif.json")
        visible = read(branch / "agent-visible-projection.json")
        interface = visible["public_interface"]
        queries = interface["query_ids"]
        review = Review()
        observation = {
            "phase": "prefix",
            "public_state_query_ids": queries,
            "public_state_action_ids": interface["action_ids"],
            "public_command_ids": interface["command_ids"],
        }
        previous = {}
        steps = [s for s in trace["steps"] if s["source"] == "agent"]
        if trace["agent"]["name"] != policy or len(steps) < prefix:
            raise ValueError(f"代理或前缀不符 {folder.name} {arm}")
        end = offset + len(steps) - prefix
        records = entries[:prefix] + entries[offset:end]
        offset = end
        for turn, (entry, step) in enumerate(zip(records, steps, strict=True), 1):
            if turn == prefix + 1:
                observation = visible["initial_post_trigger_observation"]
            review.observe(previous, observation)
            (tool,) = step["tool_calls"]
            action = {"action": tool["function_name"], **tool["arguments"]}
            previous = action
            (result,) = step["observation"]["results"]
            observation = {"tool_result": result["content"]}
            decision = entry["decision"]
            if not (
                step["llm_call_count"] == 1
                and bool(step.get("is_copied_context")) == (turn <= prefix)
                and entry["policy"] == policy
                and entry["turn"] == turn
                and bool(entry["instruction"]) == (turn > prefix)
                and (
                    decision in {"model", "invalid", "read_before_finish"}
                    or (policy == PILOT_ID and decision == "guard_state")
                )
                and (
                    action == {"action": "invalid_model_output"}
                    if decision == "invalid"
                    else entry["action_sha256"] == digest(action)
                )
            ):
                raise ValueError(f"策略记录与动作不符 {folder.name} {arm} {turn}")
            if policy == PILOT_ID:
                # Check model decisions too. An unguarded mutation must fail
                # even if the decision log and the trace agree on its digest.
                proposal = entry.get("proposal", action)
                if not (
                    entry.get("bound") == sorted(review.plan.bound)
                    and entry.get("ready") == list(review.plan.ready)
                    and entry.get("invalidated") == review.invalidated
                    and entry["instruction"] == review.advice().instruction
                    and ("proposal" in entry)
                    == (decision in {"read_before_finish", "guard_state"})
                    and isinstance(proposal, dict)
                    and (
                        decision == "invalid"
                        or review.decide(proposal) == (decision, action)
                    )
                ):
                    raise ValueError(
                        f"复查动作或原始提议不符 {folder.name} {arm} {turn}"
                    )
            if decision == "read_before_finish":
                if not (
                    turn > prefix
                    and entry["proposal"]["action"] == "finish"
                    and action["action"] == "query_state"
                    and action["query_id"] in queries
                    and action == review.advice().read
                ):
                    raise ValueError(
                        f"复查动作或原始提议不符 {folder.name} {arm} {turn}"
                    )
                guards[arm] += 1
    if offset != calls:
        raise ValueError(f"策略动作总数与用量不符 {folder.name}")
    return {
        "sha256": digest(entries),
        "decisions": dict(Counter(entry["decision"] for entry in entries)),
        "read_before_finish": guards,
    }


def report(root: Path, manifest: dict) -> dict:
    plan = read(root / "selection.json")
    expected = selection(manifest, plan["agent"], plan["cells"])
    if plan["agent"] == "streampilot" and plan.get("policy") == LEGACY_PILOT_ID:
        expected["policy"] = LEGACY_PILOT_ID
    if plan != {**expected, "command": "run"} or digest(
        read(root / "manifest.json")
    ) != digest(manifest):
        raise ValueError("仅可复核同一清单下的运行记录")
    preflight = read(root / "preflight.json")
    if preflight["status"] != "PASS" or preflight["materialized"] != len(plan["cells"]):
        raise ValueError("预检未通过，无法统计配对")
    local = plan["agent"] in MODEL_AGENTS
    if local:
        if preflight["served_model"] != plan["model_id"]:
            raise ValueError("预检模型与清单不符")
        check_canaries(root, manifest, plan, preflight)
    calls, unverified = _model_calls(root / "model-calls.jsonl", plan)
    rows = []
    for cell in plan["cells"]:
        case_id, position = cell.split("@")
        case = manifest["cases"][case_id]
        image = preflight["images"][case["instance_id"]]
        folder = root / "cells" / cell
        prefix = case["action_indices"][position] if local else 0
        outcome = _outcome(
            folder,
            cell,
            plan["model_id"],
            image,
            prefix_calls=prefix,
            calls=calls[cell],
        )
        if (
            local
            and outcome["state"] == "valid_pair"
            and (not calls[cell] or cell in unverified)
        ):
            raise ValueError(f"本机模型调用缺失或响应身份不符 {cell}")
        if plan["agent"] == "streampilot":
            if outcome["state"] == "valid_pair":
                outcome["policy_audit"] = _policy_audit(
                    folder, prefix, calls[cell], plan["policy"]
                )
        elif (folder / "streampilot.jsonl").exists():
            raise ValueError(f"策略记录与所选代理不符 {cell}")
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


def collect(
    roots: list[Path], manifest: dict, family: str, *, agent: str = "local"
) -> dict:
    """Audit disjoint model partitions against one complete family assignment."""
    cells = [c for c in manifest["cells"] if c.split("-")[1] == family]
    if agent not in MODEL_AGENTS:
        raise ValueError("须指定本机模型代理")
    plan = {**selection(manifest, agent, cells), "command": "collect"}
    assigned = set(cells)
    rows = {}
    images = {}
    parts = []
    for root in roots:
        part = report(root, manifest)
        selected = part["selection"]
        if selected["agent"] != agent or not assigned.issuperset(selected["cells"]):
            raise ValueError("分片须来自指定家族及同一代理的本机模型运行")
        if agent == "streampilot":
            if parts and plan["policy"] != selected["policy"]:
                raise ValueError("分片之间的策略版本不一致")
            plan["policy"] = selected["policy"]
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
