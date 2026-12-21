"""Bind a trusted application decision to an exact before image and replacement."""

from collections.abc import Callable
from dataclasses import asdict
from time import time_ns

from streampilot._json import load_object
from streampilot.core import Coordinator, CoordinatorError
from streampilot.core.journal import digest, encode

from .contracts import REPLACE


def authorize_replace(
    c: Coordinator, snapshot: dict, value: object, event_id: str
) -> str:
    """Seal one conditional JSON replacement. Never refresh a stale authorization."""
    if (
        not isinstance(snapshot, dict)
        or "value" not in snapshot
        or snapshot.get("contract") != REPLACE.completion_validator
        or not all(
            isinstance(snapshot.get(k), str) and snapshot[k].strip()
            for k in ("service_id", "target", "etag")
        )
    ):
        raise ValueError("expected a scoped resource snapshot")
    request = {
        "service_id": snapshot["service_id"],
        "target": snapshot["target"],
        "expected_etag": snapshot["etag"],
        "before": snapshot["value"],
        "body": value,
    }
    try:
        change = load_object(encode(request))
    except (ValueError, TypeError, RecursionError) as exc:
        raise ValueError("expected finite JSON") from exc
    if request != change:
        raise ValueError("lossy JSON conversion")
    goal = {"change": digest(change), "contract": asdict(REPLACE)}
    return register(
        c,
        event_id,
        goal,
        fixture_id=REPLACE.completion_validator,
        node_id="replace",
        namespace="resource",
        prepare=lambda: change,
    )


def register(
    c: Coordinator,
    event_id: str,
    goal: dict,
    *,
    fixture_id: str,
    node_id: str,
    namespace: str,
    prepare: Callable[[], dict],
) -> str:
    """Install a sealed operation once. A replay must not recalculate its payload."""
    request = {
        "client_event_id": event_id,
        "goal_text": encode(goal),
        "fixture_id": fixture_id,
        "policy": "patch_async",
    }
    try:
        prior = c.receipt(None, request)
        if prior and c.snapshot(prior["run_id"])["plan_version"]:
            return prior["run_id"]
        if c.has_pending_writes():
            raise ValueError("RECONCILE_REQUIRED")
        change = prepare()
        run = c.create(request)["run_id"]
    except CoordinatorError as error:
        if error.code == "IDEMPOTENCY_CONFLICT":
            raise ValueError("OPERATION_CONFLICT") from error
        raise
    intent = digest([node_id, run, event_id])
    op = {
        **change,
        "intent_id": intent,
        "operation_id": digest([namespace, intent]),
        "contract": goal["contract"],
        "idempotent": goal["contract"]["supports_idempotency"],
        "expires_ns": time_ns() + 180_000_000_000,
    }
    node = {
        "node_id": node_id,
        "generation": 1,
        "input_hash": digest(op),
        "effect_class": "write",
        "operation": op,
        "write_set": [op["target"]],
        "read_set": {op["target"]: op["expected_etag"]},
        "deps": [],
    }
    c.install_initial_write(run, goal, node)
    return run
