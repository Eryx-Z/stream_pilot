"""Explicit, versioned adjudication. Resolution never implicitly resumes work."""

import json

from .journal import TERMINAL, CoordinatorError, Journal, encode, uid


def pending(j: Journal, run: dict) -> list[dict]:
    rows = j.db.execute(
        """SELECT * FROM conflicts WHERE run_id=? AND resolution IS NULL
        ORDER BY rowid""",
        (run["run_id"],),
    )
    return [
        {
            **json.loads(r["detail"]),
            "conflict_id": r["conflict_id"],
            "resource_version": r["resource_version"],
            "resource": r["resource"],
            "reason": r["reason"],
        }
        for r in rows
    ]


def _settled(j: Journal, run: dict, operation_id: str, reason: str) -> bool:
    """A decision cannot waive a retry on the strength of another receipt."""
    if reason not in ("USER_EDIT", "RETRY_UNSAFE"):
        return False
    op = j.db.execute(
        """SELECT state,receipt,attempt_id FROM operations
        WHERE run_id=? AND operation_id=?""",
        (run["run_id"], operation_id),
    ).fetchone()
    receipt = json.loads(op["receipt"]) if op["receipt"] else {}
    return (
        op["state"] in ("CONFLICT", "ABSENT")
        and receipt.get("state") in ("APPLIED", "ABSENT")
        and receipt.get("operation_id") == operation_id
        and receipt.get("attempt_id") == op["attempt_id"]
    )


def invalidate(j: Journal, run: dict, versions: dict) -> None:
    """Keep the blocking difference visible until a fresh readback replaces it."""
    for item in pending(j, run):
        version = versions.get(item["resource"])
        if (
            item["operation_id"]
            and not item.get("stale")
            and version is not None
            and version != item["resource_version"]
        ):
            j.db.execute(
                """UPDATE conflicts SET detail=json_set(detail,'$.stale',json('true'),
                '$.choices',json('[]')) WHERE run_id=? AND conflict_id=?""",
                (run["run_id"], item["conflict_id"]),
            )
            j.emit(
                run,
                "conflict.invalidated",
                conflict_id=item["conflict_id"],
                operation_id=item["operation_id"],
                resource_version=version,
            )


def block(
    j: Journal,
    run: dict,
    reason: str,
    resource: str,
    resource_version: str,
    *,
    before: object,
    current: object,
    proposed: object,
    operation_id: str | None = None,
) -> dict:
    choices = ["replan"]
    if operation_id:
        choices = ["keep_current"] if _settled(j, run, operation_id, reason) else []
    detail = {
        "before": before,
        "current": current,
        "proposed": proposed,
        "operation_id": operation_id,
        "choices": choices,
    }
    for old in pending(j, run):
        if old["resource"] == resource and old["operation_id"] == operation_id:
            if (
                old["resource_version"] == resource_version
                and old["reason"] == reason
                and encode(old["current"]) == encode(current)
                and old["choices"] == choices
                and not old.get("stale")
            ):
                return old
            j.db.execute(
                "UPDATE conflicts SET resolution='SUPERSEDED' WHERE run_id=? AND conflict_id=?",
                (run["run_id"], old["conflict_id"]),
            )
    conflict_id = uid()
    j.db.execute(
        "INSERT INTO conflicts VALUES (?,?,?,?,?,?,NULL)",
        (
            run["run_id"],
            conflict_id,
            resource,
            resource_version,
            reason,
            encode(detail),
        ),
    )
    if run["status"] not in TERMINAL:
        j.update(
            run,
            epoch=run["epoch"] + 1,
            freeze_reason=reason,
            status="PAUSED" if run["status"] == "PAUSED" else "WAITING_USER",
        )
    return j.emit(
        run,
        "conflict.opened",
        conflict_id=conflict_id,
        resource=resource,
        resource_version=resource_version,
        reason=reason,
        **detail,
    )


def resolve(j: Journal, run: dict, command: dict, observed: dict | None) -> None:
    item = next(
        (c for c in pending(j, run) if c["conflict_id"] == command["conflict_id"]), None
    )
    if (
        not item
        or item.get("stale")
        or item["resource_version"] != command["resource_version"]
    ):
        raise CoordinatorError(409, "STALE_CONFLICT", "冲突或资源版本已过期", run)
    version = (observed or {}).get("resource_versions", {}).get(item["resource"])
    if version is not None and version != item["resource_version"]:
        raise CoordinatorError(409, "STALE_CONFLICT", "资源已变化，请重新核对", run)
    if item["operation_id"] and not _settled(
        j, run, item["operation_id"], item["reason"]
    ):
        raise CoordinatorError(
            409, "RECONCILE_REQUIRED", "写入结果尚未确认，不能放弃跟踪", run
        )
    if command["decision"] not in item["choices"]:
        raise CoordinatorError(422, "INVALID_DECISION", "不支持此裁决", run)
    j.db.execute(
        "UPDATE conflicts SET resolution=? WHERE run_id=? AND conflict_id=?",
        (command["decision"], run["run_id"], command["conflict_id"]),
    )
    if item["operation_id"]:
        j.db.execute(
            """UPDATE operations SET state='ABANDONED',token=NULL
            WHERE run_id=? AND operation_id=?""",
            (run["run_id"], item["operation_id"]),
        )
        j.db.execute(
            """UPDATE attempts SET status='ABANDONED'
            WHERE attempt_id=(SELECT attempt_id FROM operations WHERE run_id=? AND operation_id=?)""",
            (run["run_id"], item["operation_id"]),
        )
    j.emit(
        run,
        "conflict.resolved",
        conflict_id=item["conflict_id"],
        resource_version=item["resource_version"],
        operation_id=item["operation_id"],
        decision=command["decision"],
    )


def clear_uncertainty(j: Journal, run: dict, operation_id: str, state: str) -> None:
    """Definitive proof supersedes only uncertainty, never a real user edit."""
    for conflict in pending(j, run):
        if conflict["operation_id"] == operation_id and conflict["reason"] in (
            "UNKNOWN_EFFECT",
            "RECEIPT_CONFLICT",
        ):
            j.db.execute(
                "UPDATE conflicts SET resolution=? WHERE run_id=? AND conflict_id=?",
                (state, run["run_id"], conflict["conflict_id"]),
            )
            j.emit(
                run,
                "conflict.cleared",
                operation_id=operation_id,
                conflict_id=conflict["conflict_id"],
                receipt_state=state,
            )
