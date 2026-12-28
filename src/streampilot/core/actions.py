"""Single-use permits and the synchronous transport boundary."""

import inspect
import json
from collections.abc import Callable

from streampilot.execution.operations import misrouted

from . import effects
from .journal import CoordinatorError, Journal, digest, encode, uid


def active(j: Journal, run: dict) -> bool:
    return (
        run["epoch"] == 1
        and run["status"] == "RUNNING"
        and run["run_id"] not in j.faults
    )


def claim_write(j: Journal, run: dict, deadline: int) -> dict:
    row = j.db.execute(
        "SELECT operation FROM write_authorizations WHERE run_id=? AND permit IS NULL",
        (run["run_id"],),
    ).fetchone()
    if (
        not row
        or not active(j, run)
        or not effects.registered(j, op := json.loads(row[0]))
    ):
        raise CoordinatorError(
            409, "WRITE_UNAVAILABLE", "需要独立且未使用的已授权写入", run
        )
    permit = {
        "run_id": run["run_id"],
        "epoch": run["epoch"],
        "action_id": uid(),
        "deadline_ns": deadline,
        "operation": op,
        "input_hash": digest(op),
        "operation_id": op["operation_id"],
        "expected_etag": op["expected_etag"],
        "before_hash": digest(op["before"]),
        "after_hash": digest(op["body"]),
    }
    j.db.execute(
        "UPDATE write_authorizations SET permit=? WHERE run_id=?",
        (encode(permit), run["run_id"]),
    )
    j.emit(run, "action.ready", action_id=permit["action_id"], permit=permit)
    return permit


def _expired(j: Journal, permit: dict) -> bool:
    return j.clock() >= permit["deadline_ns"] or effects.expired(permit["operation"])


def _denial(j: Journal, run: dict, permit: dict, handoff: Callable) -> str | None:
    row = j.db.execute(
        """SELECT o.attempt_id FROM write_authorizations a LEFT JOIN operations o USING(run_id)
           WHERE a.run_id=? AND a.permit=?""",
        (run["run_id"], encode(permit)),
    ).fetchone()
    if not row:
        return "INVALID_PERMIT"
    if not active(j, run) or run["epoch"] != permit["epoch"]:
        return "STALE_EPOCH"
    if row["attempt_id"]:
        return "CONSUMED"
    if _expired(j, permit):
        return "EXPIRED"
    if effects.any_pending(j):
        return "PENDING_WRITE"
    if misrouted(handoff, permit["operation"]):
        return "SERVICE_MISMATCH"
    return None


def dispatch(j: Journal, permit: dict, handoff: Callable[[dict], object]) -> dict:
    """Commit POSSIBLE before handoff. Serialize stop with the entire boundary."""
    permit = json.loads(encode(permit))
    with j.gate():
        with j.transaction():
            run = j.run(permit["run_id"])
            if reason := _denial(j, run, permit, handoff):
                return j.emit(
                    run,
                    "dispatch.denied",
                    reason=reason,
                    action_id=permit.get("action_id"),
                )
            if inspect.iscoroutinefunction(handoff):
                raise CoordinatorError(422, "ASYNC_HANDOFF", "交付动作必须同步", run)
            attempt = uid()
            proof = {
                "attempt_id": attempt,
                "action_id": permit["action_id"],
                "operation_id": permit["operation_id"],
                "permit_epoch": run["epoch"],
            }
            j.db.execute(
                """INSERT INTO attempts(attempt_id,run_id,generation,epoch,status,effect_class)
                   VALUES(?,?,1,?,'POSSIBLE','write')""",
                (attempt, run["run_id"], run["epoch"]),
            )
            op = permit["operation"]
            j.db.execute(
                """INSERT INTO operations
                (run_id,operation_id,target,body_hash,expected_etag,state,spec,attempt_id,send_count)
                VALUES(?,?,?,?,?,'POSSIBLE',?,?,1)""",
                (
                    run["run_id"],
                    op["operation_id"],
                    op["target"],
                    permit["after_hash"],
                    op["expected_etag"],
                    encode(op),
                    attempt,
                ),
            )
            j.emit(run, "dispatch.prepared", **proof)
        delivery = {**permit, "attempt_id": attempt, "dispatch_seq": run["seq"] + 1}
        try:
            j.checkpoint("dispatch.before_handoff")
            if _expired(j, permit):
                with j.transaction():
                    j.db.execute(
                        "UPDATE attempts SET status='EXPIRED' WHERE attempt_id=?",
                        (attempt,),
                    )
                    j.db.execute(
                        "UPDATE operations SET state='ABANDONED',send_count=0 WHERE attempt_id=?",
                        (attempt,),
                    )
                    return j.emit(run, "dispatch.denied", reason="EXPIRED", **proof)
            returned = handoff(delivery)
            if inspect.isawaitable(returned):
                if inspect.iscoroutine(returned):
                    returned.close()
                raise TypeError("交付动作必须同步")
            j.checkpoint("dispatch.after_handoff")
        except Exception as exc:
            with j.transaction():
                j.emit(run, "dispatch.uncertain", reason=type(exc).__name__, **proof)
            raise
        with j.transaction():
            j.db.execute(
                "UPDATE attempts SET status='SENT' WHERE attempt_id=?", (attempt,)
            )
            return j.emit(run, "write.sent", dispatch_seq=run["seq"] + 1, **proof)
