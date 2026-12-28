"""Explicit, versioned adjudication. Resolution never implicitly resumes work."""

import json

from .journal import TERMINAL, CoordinatorError, Journal, encode, uid


def pending(j: Journal, run: dict) -> list[dict]:
    rows = j.db.execute(
        """SELECT conflict_id,resource_version,resource,reason,detail
        FROM conflicts WHERE run_id=? AND resolution IS NULL ORDER BY rowid""",
        (run["run_id"],),
    )
    result = []
    for row in rows:
        header = dict(row)
        detail = json.loads(header.pop("detail"))
        result.append({**detail, **header})
    return result


def _close(j: Journal, run: dict, conflict: dict, resolution: str) -> None:
    j.db.execute(
        "UPDATE conflicts SET resolution=? WHERE run_id=? AND conflict_id=?",
        (resolution, run["run_id"], conflict["conflict_id"]),
    )
    if (
        resolution != "SUPERSEDED"
        and run["status"] == "WAITING_USER"
        and not pending(j, run)
    ):
        # Closing the last conflict must never restore an old permit.
        j.update(run, status="RECOVERED")


def _settled(j: Journal, run: dict, operation_id: str, reason: str) -> bool:
    """A decision cannot waive a retry on the strength of another receipt."""
    if reason not in ("OBSERVATION_MISMATCH", "USER_EDIT", "RETRY_UNSAFE"):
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
    operation_id: str,
) -> dict:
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
            _close(j, run, old, "SUPERSEDED")
    header = {
        "conflict_id": uid(),
        "resource": resource,
        "resource_version": resource_version,
        "reason": reason,
    }
    j.db.execute(
        """INSERT INTO conflicts VALUES (:run_id,:conflict_id,:resource,
        :resource_version,:reason,:detail,NULL)""",
        {**header, "run_id": run["run_id"], "detail": encode(detail)},
    )
    if run["status"] not in TERMINAL and run["status"] != "REVOKED":
        j.update(
            run,
            epoch=run["epoch"] + 1,
            status="WAITING_USER",
        )
    return j.emit(run, "conflict.opened", **header, **detail)


def resolve(j: Journal, run: dict, command: dict) -> None:
    item = next(
        (c for c in pending(j, run) if c["conflict_id"] == command["conflict_id"]), None
    )
    if (
        not item
        or item.get("stale")
        or item["resource_version"] != command["resource_version"]
    ):
        raise CoordinatorError(409, "STALE_CONFLICT", "冲突或资源版本已过期", run)
    if not item["operation_id"]:
        raise CoordinatorError(409, "STALE_CONFLICT", "并非写入冲突", run)
    if not _settled(j, run, item["operation_id"], item["reason"]):
        raise CoordinatorError(
            409, "RECONCILE_REQUIRED", "写入结果尚未确认，不能放弃跟踪", run
        )
    if command["decision"] not in item["choices"]:
        raise CoordinatorError(422, "INVALID_DECISION", "不支持此裁决", run)
    _close(j, run, item, command["decision"])
    j.db.execute(
        """UPDATE operations SET state='ABANDONED',token=NULL
        WHERE run_id=? AND operation_id=?""",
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
    """Clear only this operation's conflicts after matching proof and snapshot."""
    for conflict in pending(j, run):
        if conflict["operation_id"] == operation_id and conflict["reason"] in (
            "UNKNOWN_EFFECT",
            "RECEIPT_CONFLICT",
            "OBSERVATION_MISMATCH",
            "USER_EDIT",  # Older journals used this label for snapshot mismatches.
        ):
            _close(j, run, conflict, state)
            j.emit(
                run,
                "conflict.cleared",
                operation_id=operation_id,
                conflict_id=conflict["conflict_id"],
                receipt_state=state,
            )
