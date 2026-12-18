"""External writes: durable possible send, evidence-based reconciliation and bounded retry."""

import json
import sqlite3

from streampilot.execution.operations import Readback

from . import conflicts
from .journal import TERMINAL, CoordinatorError, Journal, digest, encode, uid


def operations(j: Journal, run: dict) -> list[dict]:
    rows = j.db.execute(
        "SELECT * FROM operations WHERE run_id=? ORDER BY rowid", (run["run_id"],)
    )
    return [
        {
            k: r[k]
            for k in (
                "operation_id",
                "target",
                "state",
                "attempt_id",
                "send_count",
                "expected_etag",
                "body_hash",
                "confirmed_commit",
            )
        }
        | {"receipt": json.loads(r["receipt"]) if r["receipt"] else None}
        for r in rows
    ]


def pending(j: Journal, run: dict) -> list[dict]:
    return [
        op
        for op in operations(j, run)
        if op["state"] in ("POSSIBLE", "UNKNOWN", "CONFLICT", "RECHECK")
    ]


def _record(j: Journal, run: dict, operation_id: str) -> sqlite3.Row | None:
    return j.db.execute(
        "SELECT * FROM operations WHERE run_id=? AND operation_id=?",
        (run["run_id"], operation_id),
    ).fetchone()


def _planned(j: Journal, run: dict) -> list[dict]:
    rows = j.db.execute(
        """SELECT spec FROM nodes WHERE run_id=? AND plan_version=? AND effect_class='write'""",
        (run["run_id"], run["plan_version"]),
    )
    return [json.loads(row[0])["operation"] for row in rows]


def outstanding(j: Journal, run: dict) -> bool:
    if pending(j, run):
        return True
    for op in _planned(j, run):
        item = _record(j, run, op["operation_id"])
        if not item or item["state"] != "APPLIED" or item["spec"] != encode(op):
            return True
    return False


def valid(n: dict) -> bool:
    op = n.get("operation")
    if (
        not isinstance(op, dict)
        or not {
            "operation_id",
            "body",
            "target",
            "expected_etag",
            "before",
            "idempotent",
        }
        <= op.keys()
    ):
        return False
    return (
        all(
            isinstance(op[k], str) and op[k]
            for k in ("operation_id", "target", "expected_etag")
        )
        and type(op["idempotent"]) is bool
        and n["write_set"] == [op["target"]]
        and n["read_set"].get(op["target"]) == op["expected_etag"]
    )


def deny_reason(j: Journal, run: dict, op: dict) -> str | None:
    previous = _record(j, run, op["operation_id"])
    if previous:
        if previous["spec"] != encode(op):
            return "OPERATION_CONFLICT"
        if previous["state"] in ("APPLIED", "RECHECK"):
            return "ALREADY_APPLIED"
        if previous["state"] not in ("READY", "ABSENT"):
            return "RECONCILE_REQUIRED"
        if previous["send_count"] and (
            not op["idempotent"] or previous["send_count"] >= 2
        ):
            return "RETRY_UNSAFE"
    if pending(j, run):
        return "PENDING_WRITE"
    return None


def prepare(j: Journal, run: dict, envelope: dict) -> None:
    op = envelope["operation"]
    # A crash anywhere after this commit may have crossed the transport boundary.
    j.db.execute(
        """INSERT INTO operations
        (run_id,operation_id,target,body_hash,expected_etag,state,spec,attempt_id,send_count)
        VALUES(?,?,?,?,?,'POSSIBLE',?,?,1)
        ON CONFLICT(run_id,operation_id) DO UPDATE SET state='POSSIBLE',send_count=send_count+1,
        attempt_id=excluded.attempt_id,token=NULL""",
        (
            run["run_id"],
            op["operation_id"],
            op["target"],
            digest(op["body"]),
            op["expected_etag"],
            encode(op),
            envelope["attempt_id"],
        ),
    )


def expire(j: Journal, run: dict, envelope: dict) -> None:
    j.db.execute(
        """UPDATE operations SET state=CASE WHEN send_count=1 THEN 'READY' ELSE 'ABSENT' END,
        send_count=send_count-1 WHERE run_id=? AND operation_id=?""",
        (run["run_id"], envelope["operation_id"]),
    )


def _identifier(value: object) -> str | None:
    return value if isinstance(value, str) and value.strip() else None


def _classify(item, op: dict, receipt: dict, observed: dict) -> tuple[str, str | None]:
    if (
        "value" not in observed
        or observed.get("target") != op["target"]
        or not _identifier(observed.get("etag"))
        or receipt.get("operation_id") != op["operation_id"]
        or (
            receipt.get("state") == "APPLIED"
            and not all(
                _identifier(receipt.get(field))
                for field in (
                    "attempt_id",
                    "target",
                    "server_commit_id",
                    "before_hash",
                    "before_etag",
                    "after_hash",
                    "etag",
                )
            )
        )
    ):
        return "UNKNOWN", "UNKNOWN_EFFECT"
    actual = observed["value"]
    if item["confirmed_commit"] and (
        receipt.get("state") != "APPLIED"
        or receipt.get("server_commit_id") != item["confirmed_commit"]
    ):
        return "CONFLICT", "RECEIPT_CONFLICT"
    if receipt.get("state") == "APPLIED":
        if (
            receipt.get("attempt_id") != item["attempt_id"]
            or receipt.get("target") != op["target"]
            or receipt.get("before_hash") != digest(op["before"])
            or receipt.get("before_etag") != op["expected_etag"]
            or receipt.get("after_hash") != item["body_hash"]
        ):
            return "CONFLICT", "RECEIPT_CONFLICT"
        if (
            digest(actual) != item["body_hash"]
            or receipt.get("etag") != observed["etag"]
        ):
            return "CONFLICT", "USER_EDIT"
        return "APPLIED", None
    if receipt.get("state") == "ABSENT":
        # The server can reject one delivery and still be processing the next.
        if receipt.get("attempt_id") != item["attempt_id"]:
            return "UNKNOWN", "UNKNOWN_EFFECT"
        if (
            receipt.get("target", op["target"]) != op["target"]
            or receipt.get("server_commit_id") is not None
        ):
            return "CONFLICT", "RECEIPT_CONFLICT"
    if receipt.get("state") != "ABSENT" and digest(actual) == item["body_hash"]:
        # A commit can land between lookup and read. Equality alone proves
        # neither that this operation applied nor that a person edited it.
        return "UNKNOWN", "UNKNOWN_EFFECT"
    if observed["etag"] != op["expected_etag"] or digest(actual) != digest(
        op["before"]
    ):
        return "CONFLICT", "USER_EDIT"
    if receipt.get("state") != "ABSENT":
        return "UNKNOWN", "UNKNOWN_EFFECT"
    if not op["idempotent"] or item["send_count"] >= 2:
        return "ABSENT", "RETRY_UNSAFE"
    return "ABSENT", None


def reconcile(j: Journal, run_id: str, operation_id: str, service: Readback) -> dict:
    key = run_id, operation_id
    with j.gate(), j.transaction():
        run = j.run(run_id)
        observed_epoch = run["epoch"]
        item = _record(j, run, operation_id)
        if not item:
            raise CoordinatorError(404, "UNKNOWN_OPERATION", "没有此逻辑操作", run)
        if item["state"] in ("READY", "ABANDONED"):
            return j.emit(
                run,
                "reconcile.discarded",
                operation_id=operation_id,
                reason="NO_PENDING_WRITE",
            )
        op = json.loads(item["spec"])
        token = uid()
        j.db.execute(
            """UPDATE operations SET token=?,state='UNKNOWN'
            WHERE run_id=? AND operation_id=?""",
            (token, *key),
        )
        j.emit(
            run,
            "reconcile.started",
            operation_id=operation_id,
            attempt_id=item["attempt_id"],
        )
    # No coordinator gate or SQLite transaction spans the readback.
    try:
        receipt = service.lookup(operation_id)
    except (OSError, KeyError, sqlite3.Error):
        receipt = None
    if not isinstance(receipt, dict) or (
        not receipt.get("operation_id") and receipt.get("state") in (None, "UNKNOWN")
    ):
        receipt = {"operation_id": operation_id, "state": "UNKNOWN"}
    try:
        observed = service.read(op["target"])
    except (OSError, KeyError, sqlite3.Error):
        observed = {}
    if not isinstance(observed, dict):
        observed = {}
    with j.gate(), j.transaction():
        run = j.run(run_id)
        if _record(j, run, operation_id)["token"] != token:
            return j.emit(
                run,
                "reconcile.discarded",
                operation_id=operation_id,
                reason="STALE_READBACK",
            )
        state, reason = _classify(item, op, receipt, observed)
        # The service was read outside the gate. An intervening command makes
        # these facts historical, even when the incoming plan keeps this write.
        stale = observed_epoch != run["epoch"] and run["status"] not in TERMINAL
        current_state = "RECHECK" if stale else state
        # A user edit can block this operation while delivery is still pending.
        # Only a matching service receipt settles the transport attempt.
        confirmed = receipt.get("state") in ("APPLIED", "ABSENT") and reason in (
            None,
            "USER_EDIT",
            "RETRY_UNSAFE",
        )
        commit = item["confirmed_commit"]
        if confirmed and receipt["state"] == "APPLIED":
            commit = receipt["server_commit_id"]
        j.db.execute(
            """UPDATE operations SET state=?,receipt=?,token=NULL,confirmed_epoch=?,confirmed_commit=?
            WHERE run_id=? AND operation_id=?""",
            (current_state, encode(receipt), observed_epoch, commit, *key),
        )
        if confirmed:
            j.db.execute(
                "UPDATE attempts SET status=? WHERE attempt_id=?",
                (receipt["state"], item["attempt_id"]),
            )
        if reason and not stale:
            conflicts.block(
                j,
                run,
                reason,
                op["target"],
                _identifier(observed.get("etag")) or "unknown",
                before=op["before"],
                current=observed.get("value"),
                proposed=op["body"],
                operation_id=operation_id,
            )
        elif not stale and state in ("APPLIED", "ABSENT"):
            conflicts.clear_uncertainty(j, run, operation_id, state)
        residual = bool(commit) and _withdrawn(j, run, op)
        if residual:
            record_residuals(j, run)
        return j.emit(
            run,
            "reconcile.completed",
            operation_id=operation_id,
            attempt_id=item["attempt_id"],
            reason=reason,
            expected_etag=op["expected_etag"],
            before_hash=digest(op["before"]),
            after_hash=digest(observed["value"]) if "value" in observed else None,
            server_commit_id=_identifier(receipt.get("server_commit_id")),
            receipt_state=state,
            observed_epoch=observed_epoch,
            operation_state=current_state,
            resource_version=_identifier(observed.get("etag")),
            residual=residual,
        )


def _withdrawn(j: Journal, run: dict, op: dict) -> bool:
    return run["status"] in ("STOPPED", "FAILED") or (
        run["applied_rev"] == run["accepted_rev"]
        and encode(op) not in map(encode, _planned(j, run))
    )


def record_residuals(j: Journal, run: dict) -> None:
    """A readback can precede the first plan that makes a withdrawal explicit."""
    items = j.db.execute(
        """SELECT o.*,a.epoch AS issued FROM operations o
        JOIN attempts a USING(attempt_id) WHERE o.run_id=? AND o.confirmed_commit IS NOT NULL""",
        (run["run_id"],),
    ).fetchall()
    for item in items:
        commit = item["confirmed_commit"]
        if not commit or not _withdrawn(j, run, json.loads(item["spec"])):
            continue
        key = run["run_id"], item["operation_id"], commit
        if j.db.execute(
            """SELECT 1 FROM residuals
            WHERE run_id=? AND operation_id=? AND server_commit_id=?""",
            key,
        ).fetchone():
            continue
        event = j.emit(
            run,
            "effect.residual",
            operation_id=item["operation_id"],
            server_commit_id=commit,
            attempt_id=item["attempt_id"],
            permit_epoch=item["issued"],
            target=item["target"],
            residual=True,
        )
        j.db.execute("INSERT INTO residuals VALUES(?,?,?,?)", (*key, event["seq"]))


def recheck_required(j: Journal, run: dict) -> None:
    # A prior success prevents resends, but cannot certify the current target.
    for op in _planned(j, run):
        j.db.execute(
            """UPDATE operations SET state='RECHECK' WHERE run_id=? AND operation_id=?
            AND state='APPLIED' AND confirmed_epoch IS NOT ?""",
            (run["run_id"], op["operation_id"], run["epoch"]),
        )
