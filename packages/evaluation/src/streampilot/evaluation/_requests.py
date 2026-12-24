"""Reconstruct the planner's public input window before each observed invocation."""

from collections.abc import Callable

from ._evidence import digest, same

# Public vocabulary of the frozen synthetic corpus.
_NAMES = {
    "NVDA": ("nvda", "nvidia", "英伟达"),
    "AMD": ("amd", "超微半导体"),
    "INTC": ("intc", "intel", "英特尔"),
}


def check_requests(
    run: dict,
    fixture: dict,
    revisions: list[dict],
    steps: list[dict],
    check: Callable,
) -> None:
    events, records = run["observations"], run["requests"]
    limits = run["limits"]
    calls = iter(records)
    public = iter(run["public_inputs"])
    accepted = applied = version = epoch = 0
    sent = retry = 0
    goal = request_id = None
    starts = []
    for event in events:
        match event["type"]:
            case "control.accepted":
                accepted, epoch = event["accepted_rev"], event["epoch"]
                request_id = None
            case "plan.installed":
                applied, version, goal = (
                    event["through_rev"],
                    event["plan_version"],
                    event["goal"],
                )
            case "plan.requested":
                request_id = event["request_id"]
                retry = 0
            case "tool.sent" | "write.sent":
                sent += 1
            case "model.started":
                budget = {
                    "max_requests": limits["max_requests"],
                    "max_tools": limits["max_tools"],
                    "remaining_requests": limits["max_requests"] - len(starts),
                    "remaining_tools": limits["max_tools"] - sent,
                    "timeout_s": limits["model_timeout_s"],
                    "retry_index": retry,
                }
                retry += 1
                starts.append(event["call_id"])
                record = next(calls, {})
                snapshot = record.get("snapshot", {})
                required = {
                    "accepted_rev": accepted,
                    "applied_rev": applied,
                    "plan_version": version,
                    "goal": goal,
                    "strategy": event["strategy"],
                    "schema_version": 1,
                    "unit": fixture["unit"],
                    "as_of": fixture["as_of"],
                    "validation_errors": event["validation_errors"],
                }
                source = revisions[accepted - 1].get("reports", fixture["reports"])
                # Compare the complete list. Indexing untrusted rows by ID could
                # erase an extra version or silently alias a different company.
                required["catalog"] = [
                    {k: r[k] for k in ("id", "company", "fy", "version")}
                    for r in source
                ]
                required["aliases"] = {
                    alias: company
                    for company in {r["company"] for r in source}
                    for alias in _NAMES[company]
                }
                wanted = [
                    {"revision": j + 1, "text": steps[j]["text"]}
                    for j in range(applied, accepted)
                ]
                call = {
                    "through_rev": accepted,
                    "request_epoch": epoch,
                    "base_version": version,
                    "request_id": request_id,
                    "call_id": event["call_id"],
                    "strategy": event["strategy"],
                    "retry_index": budget["retry_index"],
                    "validation_errors": event["validation_errors"],
                    "fallback": event["fallback"],
                }
                changed = sorted(
                    key
                    for key in required.keys() | snapshot.keys()
                    if not same(snapshot, required, (key,))
                )
                if digest(record.get("budget")) != digest(budget):
                    changed.append("budget")
                supplied = {
                    k: record.get(k) for k in ("snapshot", "budget", "revisions")
                }
                public_input = next(public, {})
                valid = (
                    request_id is not None
                    and applied < accepted
                    and event["epoch"] == epoch
                    and event["plan_version"] == version
                    and all(same(row, call, tuple(call)) for row in (event, record))
                    and budget["remaining_requests"] > 0
                    and budget["remaining_tools"] >= 0
                    and not changed
                    and digest(snapshot) == digest(required)
                    and digest(record.get("revisions")) == digest(wanted)
                    and digest(supplied) == digest(public_input) == event["prompt_hash"]
                )
                check(
                    event,
                    "request_prefix",
                    valid,
                    "按实际控制、安装及派发次序核对基准、目录、指令与可用预算",
                    [version, applied, accepted, wanted],
                    [
                        snapshot.get("plan_version"),
                        snapshot.get("applied_rev"),
                        snapshot.get("accepted_rev"),
                        record.get("revisions"),
                        changed,
                    ],
                    "intent",
                )
    recorded = [r["call_id"] for r in records]
    check(
        {},
        "request_log",
        bool(starts)
        and len(starts) == len(set(starts)) == len(run["public_inputs"])
        and starts == recorded,
        "实际模型调用须逐一提供请求记录",
        starts,
        recorded,
        "infrastructure",
    )
