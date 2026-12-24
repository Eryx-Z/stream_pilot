"""Business identity mapping for independent reconstructions of a neutral prefix."""

from dataclasses import asdict

from streampilot.core.journal import digest
from streampilot.runtime import Runtime

_IDS = {
    "run_id": "run",
    "trace_id": "run",
    "attempt_id": "attempt",
    "producer_attempt": "attempt",
    "adopted_from_attempt": "attempt",
    "action_id": "action",
    "artifact_id": "artifact",
    "request_id": "request",
    "call_id": "call",
    "completion_id": "completion",
    "head_id": "head",
    "previous_head": "head",
    "conflict_id": "conflict",
}


class _Names:
    def __init__(self):
        self.names: dict[str, dict[str, str]] = {}

    def normalize(self, value, key: str = ""):
        if isinstance(value, dict):
            return {k: self.normalize(v, k) for k, v in sorted(value.items())}
        if isinstance(value, list):
            return [self.normalize(v) for v in value]
        if key in _IDS and isinstance(value, str):
            group = _IDS[key]
            names = self.names.setdefault(group, {})
            return names.setdefault(value, f"{group}-{len(names) + 1}")
        return value


class Inactive(ValueError):
    """The neutral run froze between the last watch and the snapshot."""


def _stable(event: dict) -> dict:
    # Keep durable serialization, identities, versions, hashes and causality.
    volatile = {
        "ts_utc",
        "clock_id",
        "mono_ns",
        "timer_started_ns",
        "t_in",
        "t_accept",
        "t_accept_upper",
        "queue_ms",
        "elapsed_ms",
        "first_token_ns",
        "started_ns",
        "invoked_ns",
        "returned_ns",
        "completed_ns",
        "delivered_ns",
        "structured_ns",
        "delivery_wait_ns",
        "deadline_ns",
    }
    return {
        k: (_stable(v) if k == "permit" else v)
        for k, v in event.items()
        if k not in volatile
    }


async def capture(
    runtime: Runtime,
    run: str,
    *,
    position: str,
    resource: str,
    detail: dict,
    held: list[dict],
    reverse: bool,
) -> dict:
    """Freeze a canonical record, never confer authority or copy live connections."""
    session = runtime.sessions[run]
    src = session.service
    snapshot = await runtime.snapshot(run)
    if snapshot["status"] != "RUNNING" or snapshot["dispatch_frozen"]:
        raise Inactive("前缀尚未进入可验证的活动状态")
    events = await runtime.events(run)
    names = _Names()
    timeline = names.normalize([_stable(e) for e in events])
    state = {
        "position": position,
        "resource": resource,
        "through_rev": snapshot["applied_rev"],
        "plan_policy": "full_async",
        **{
            k: snapshot[k]
            for k in (
                "epoch",
                "accepted_rev",
                "plan_version",
                "goal",
                "goal_hash",
                "nodes",
                "metadata",
                "bindings",
                "verified_bindings",
                "observation",
                "head_id",
                "operations",
                "conflicts",
            )
        },
        "ready": [_stable(p) for p in session.queue.values()],
        "inflight": [_stable(p) for p in snapshot["inflight"]],
        "waiting_results": [
            {"attempt_id": attempt, "result": value}
            for attempt, value in src.pending.items()
        ],
        "service": [_stable(e) for e in src.history()],
        "held": held,
        "reverse": reverse,
        "draft": _stable(detail) if position == "C" else None,
        "publications": runtime.core.publications(run),
        "limits": asdict(session.budget.limits),
        "remaining": session.budget.remaining(),
        "requests": [
            {k: r[k] for k in ("snapshot", "revisions", "budget", "proposal")}
            for r in runtime.requests(run)
        ],
    }
    # Refer to the original dispatch indices for both the ledger and the active cache.
    canonical = names.normalize(state)
    canonical["events"] = timeline
    return {"schema_version": 1, "state": canonical, "digest": digest(canonical)}


def check(reference: dict, actual: dict) -> None:
    if (
        not isinstance(reference, dict)
        or reference.get("schema_version") != 1
        or reference.get("digest") != digest(reference.get("state"))
        or reference["digest"] != actual["digest"]
    ):
        raise ValueError("中立前缀不一致，禁止启动待测策略")
