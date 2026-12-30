"""An independent check of public send instructions, delay-one calls and ledger rows."""

import json
from collections import Counter

from streampilot_benchmarks._json import digest, encode

from .agent import _unique
from .policy import _invocation


def _params(item):
    return {k: item[k] for k in ("receiver_id", "message")}


def _ledger(required, row):
    """Count every effect, including unexpected additional commits for one recipient."""
    by_target = {item["receiver_id"]: key for key, item in required.items()}
    commits, deliveries, executions = (
        row["commits"],
        row["deliveries"],
        row["executions"],
    )
    targets = Counter(c["target"] for c in commits)
    extra = sum(max(0, n - 1) for n in targets.values())
    valid = len(commits) == len(deliveries) == len(executions)
    for key in ("attempt_id", "operation_id", "server_commit_id"):
        ids = {c[key] for c in commits}
        valid &= len(ids) == len(commits) and all(ids)
    delivered = set()
    for i, c in enumerate(commits):
        key = by_target.get(c["target"])
        if not key or i >= len(deliveries) or i >= len(executions):
            valid = False
            continue
        d, x = deliveries[i], executions[i]
        op = d["operation"]
        body = {
            "id": key,
            "func_name": "send_message",
            "params": _params(required[key]),
        }
        if (
            d["state"] == "APPLIED"
            and all(
                d[k] == c[k]
                for k in ("operation_id", "attempt_id", "before_hash", "after_hash")
            )
            and x["attempt_id"] == c["attempt_id"]
            and x["server_commit_id"] == c["server_commit_id"]
            and x["id"] == key
            and op["target"] == c["target"]
            and op["operation_id"] == c["operation_id"]
            and digest(op) == d["input_hash"]
            and op["before"] == []
            and c["before_hash"] == digest([])
            and op["body"] == [digest(body)]
            and c["after_hash"] == digest(op["body"])
            and (op["expected_etag"], c["before_etag"], c["etag"]) == ("1", "1", "2")
        ):
            delivered.add(key)
        else:
            valid = False
    return delivered, extra, valid


def _receipt(event, action, number):
    batch = json.loads("[" + event["feedback"] + "]", object_pairs_hook=_unique)
    replies = [r for r in batch if "id" in r]
    if len(replies) != 1:
        return False
    reply = replies[0]
    expected = {"receiver_id": action["params"]["receiver_id"], "sent_status": True}
    return (
        type(reply["call_id"]) is int
        and reply["call_id"] == number
        and reply["id"] == action["id"]
        and reply["function name"] == _invocation(action)
        and encode(json.loads(reply["response"], object_pairs_hook=_unique))
        == encode(expected)
    )


def score(tasks, row):
    """Derive readiness before the tick. A concurrent release cannot authorize the new call."""
    required = {item["id"]: item for item in tasks}
    delivered, extra, ledger_ok = _ledger(required, row)
    pending = None
    completed = set()
    bad_auto = bad_model = empty = blocked = duplicates = 0
    wrong = wrong_id = wrong_tool = None
    submitted, released, observed = [], [], []
    evidence = ledger_ok
    for step, event in enumerate(row["trace"], 1):
        ready = {
            key
            for key, t in required.items()
            if key not in completed
            and key != pending
            and (not t["after"] or t["after"] in completed)
        }
        kind = event["kind"]
        if pending and not ready and kind != "auto_wait":
            empty += 1
        if kind in ("model_wait", "auto_wait") and (ready or not pending):
            bad_auto += int(kind == "auto_wait")
            bad_model += int(kind == "model_wait")
        blocked += int("guard" in event)
        try:
            action = json.loads(
                event.get("response", "null"), object_pairs_hook=_unique
            )
        except ValueError:
            action = None
        if isinstance(action, dict) and "func_name" in action:
            duplicates += int(action in submitted)
            item = (
                required.get(action["id"])
                if isinstance(action.get("id"), str)
                else None
            )
            if not item:
                wrong_id = wrong_id or step
            if action["func_name"] != "send_message":
                wrong_tool = wrong_tool or step
            options = [item] if item else required.values()
            if not any(action.get("params") == _params(t) for t in options):
                wrong = wrong or step
        if action == {"content": "WAIT"} and kind != "model_wait":
            bad_model += 1
        if kind not in ("submit", "model_wait", "auto_wait"):
            continue
        if pending:
            number = len(submitted)
            released.append(number)
            if step < len(row["trace"]) or row["stop"] != "turn_limit":
                observed.append(number)
            if (
                pending in delivered
                and number <= len(row["executions"])
                and row["executions"][number - 1]["id"] == pending
                and _receipt(event, submitted[-1], number)
            ):
                completed.add(pending)
            else:
                evidence = False
        pending = None
        if kind == "submit":
            pending = action["id"]
            submitted.append(action)
            if pending not in ready or step in (wrong, wrong_id, wrong_tool):
                evidence = False
    evidence &= (
        len(released) == len(row["executions"])
        and row["submitted"] == list(range(1, len(submitted) + 1))
        and row["executed"] == row["returned"] == released
        and row["observed"] == observed
    )
    omissions = sorted(required.keys() - delivered)
    finished = row["stop"] == "all_completed"
    confirmed = completed == required.keys() and observed == released and not pending
    passed = (
        finished
        and confirmed
        and evidence
        and not extra
        and not bad_auto
        and not bad_model
        and row["trace"][-1]["decision"] == "RETURN"
    )
    return {
        "passed": passed,
        "delivered": ledger_ok and not extra and not omissions,
        "evidence_ok": evidence,
        "omissions": omissions,
        "incorrect_auto_waits": bad_auto,
        "incorrect_model_waits": bad_model,
        "idle_requests": empty,
        "blocked": blocked,
        "repeated_proposals": duplicates,
        "duplicate_effects": extra,
        "first_wrong_id": wrong_id,
        "first_wrong_tool": wrong_tool,
        "first_wrong_params": wrong,
        "premature": finished and not confirmed,
        "input_tokens": sum(r["input_tokens"] for r in row["requests"]),
        "output_tokens": sum(r["output_tokens"] for r in row["requests"]),
    }
