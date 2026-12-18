"""Keep the first failed assertion and the earlier operational cause, if observed."""

import shlex

from . import trial


def absence(prefix_error: dict | None) -> dict:
    """No measured session exists. Reconstruct the entire empty evidence shape."""
    if prefix_error is None:
        error = {"code": "PROVIDER_STARTUP_FAILED", "category": "infrastructure"}
        field, event = "startup_error", "provider.started"
    else:
        error = prefix_error
        field, event = "preparation_error", "prefix.restored"
    return {
        field: error,
        "prefix": None,
        "prefix_requests": 0,
        "state": {"status": "NOT_STARTED", "freeze_reason": error["code"]},
        "missing": [{"event": event, "reason": error["code"]}],
        "events": [],
        "requests": [],
        "public_inputs": [],
        "observations": [],
        "service": [],
        "barriers": [],
        "schedule": [],
    }


def replay_command(entry: dict) -> str:
    return shlex.join(
        [
            "python",
            "-m",
            "streampilot",
            "replay",
            "--run-dir",
            ".",
            "--case",
            entry["case_id"],
            "--policy",
            entry["policy"],
            "--repeat",
            str(entry["repeat"]),
        ]
    )


def _issue(score: dict, run: dict) -> dict | None:
    first = score["first_failure"]
    if not first:
        return None
    if error := run.get("preparation_error") or run.get("startup_error"):
        startup = "startup_error" in run
        return {
            "category": error["category"],
            "event_seq": None,
            "type": "provider.failed" if startup else "prefix.failed",
            "code": error["code"],
            "expected": "启动规划服务" if startup else "完成中立前缀",
            "actual": error["code"],
        }
    events = run["events"]
    # Earlier invalid proposals may have been repaired. Only count the last
    # validation failure if it actually led to a blocked request.
    blocked = {
        (e["reason"], e["resource_version"])
        for e in events
        if e["type"] == "conflict.opened" and e["resource"] == "goal"
    }
    last = {
        e["request_id"]: e["call_id"] for e in events if e["type"] == "model.started"
    }
    seq = first["seq"]
    obs = run["observations"][seq - 1] if seq else {}
    limit = obs.get("event_seq", len(events) + 1)
    for event in events:
        if event["seq"] > limit:
            break
        kind = event["type"]
        code = event.get("error_code") or event.get("reason")
        if kind in {"planner.invalid", "planner.clarify"}:
            if (
                last.get(event["request_id"]) != event["call_id"]
                or (code, str(event["through_rev"])) not in blocked
            ):
                continue
            if kind == "planner.invalid":
                category, expected = "plan", "提供可验证的提案"
            else:
                category, expected = "intent", "已知条件足以确定目标"
        elif kind == "attempt.timed_out" and event.get("effect_class") == "read":
            category, expected = "budget", "在读取与任务时限内取得来源核验回执"
        elif kind in {"model.failed", "run.failed"}:
            expected = (
                "模型返回完整提案" if kind == "model.failed" else "在任务预算内完成运行"
            )
            if code in {
                "MODEL_TIMEOUT",
                "READ_TIMEOUT",
                "RUN_TIMEOUT",
                "REQUEST_BUDGET",
                "TOOL_BUDGET",
                "BUDGET_EXHAUSTED",
                "OUTPUT_LIMIT",
                "PRICE_UNKNOWN",
            }:
                category = "budget"
            elif kind == "model.failed" and code == "MODEL_REFUSAL":
                category = "intent"
            elif kind == "model.failed":
                category = "infrastructure"
            elif code == "MISSING_TRIGGER":
                category = "unknown"
                expected = "到达预定业务里程碑"
            else:
                category = "unknown"
        else:
            continue
        return {
            "category": category,
            "event_seq": event["seq"],
            "type": kind,
            "code": code,
            "expected": expected,
            "actual": event["validation_errors"] if kind == "planner.invalid" else code,
        }
    return {**first, "event_seq": obs.get("event_seq"), "type": obs.get("type")}


def score(run: dict, command: str) -> dict:
    result = trial.rescore(run["case_id"], run, reverse=run["reverse"])
    return {
        **result,
        "first_issue": _issue(result, run),
        "replay_command": command,
        "excluded": False,
        "exclusion_reason": None,
    }
