"""External writes: durable possible send, evidence-based reconciliation and bounded retry."""

import asyncio
import json
import sqlite3
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from time import time_ns

from streampilot._json import load_object
from streampilot.execution.contracts import validator_for
from streampilot.execution.operations import Readback, observe

from . import conflicts
from .journal import TERMINAL, CoordinatorError, Journal, digest, encode, uid

_PENDING = ("POSSIBLE", "UNKNOWN", "CONFLICT", "RECHECK")


def operations(j: Journal, run: dict) -> list[dict]:
    rows = j.db.execute(
        """SELECT operation_id,target,state,attempt_id,send_count,expected_etag,
                  body_hash,confirmed_commit,receipt
           FROM operations WHERE run_id=? ORDER BY rowid""",
        (run["run_id"],),
    )
    return [
        {**r, "receipt": json.loads(r["receipt"]) if r["receipt"] else None}
        for r in rows
    ]


def pending(operations: list[dict]) -> list[dict]:
    return [op for op in operations if op["state"] in _PENDING]


def any_pending(j: Journal, run: dict | None = None) -> bool:
    """Check the write fence without decoding historical receipts."""
    query = "SELECT 1 FROM operations WHERE state IN (?,?,?,?)"
    params = _PENDING
    if run is not None:
        query += " AND run_id=?"
        params = (*params, run["run_id"])
    return j.db.execute(query + " LIMIT 1", params).fetchone() is not None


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


def write_proofs(j: Journal, run: dict) -> Iterator[tuple[str, str | None, int | None]]:
    """Yield every planned write, including those with no matching proof."""
    rows = j.db.execute(
        """SELECT n.node_id,n.spec,o.spec,o.body_hash,o.confirmed_epoch
        FROM nodes n LEFT JOIN operations o ON n.run_id=o.run_id AND o.state='APPLIED'
        AND json_extract(n.spec,'$.operation.operation_id')=o.operation_id
        WHERE n.run_id=? AND n.plan_version=? AND n.effect_class='write'""",
        (run["run_id"], run["plan_version"]),
    )
    for node, spec, original, body_hash, epoch in rows:
        matches = original == encode(json.loads(spec)["operation"])
        yield node, body_hash if matches else None, epoch


def outstanding(j: Journal, run: dict) -> bool:
    return any_pending(j, run) or any(
        body is None for _, body, _ in write_proofs(j, run)
    )


def valid(n: dict) -> bool:
    op = n.get("operation")
    return (
        isinstance(op, dict)
        and {"body", "before"} <= op.keys()
        and all(
            isinstance(op.get(k), str) and op[k]
            for k in ("operation_id", "target", "expected_etag")
        )
        and type(op.get("idempotent")) is bool
        and n["write_set"] == [op["target"]]
        and n["read_set"].get(op["target"]) == op["expected_etag"]
    )


def expired(op: dict) -> bool:
    return "contract" in op and time_ns() >= op["expires_ns"]


def retry_after(j: Journal, run: dict, op: dict) -> str | None:
    previous = _record(j, run, op["operation_id"])
    if previous and previous["state"] == "ABSENT":
        return previous["attempt_id"]
    return None


def _retry_unsafe(op: dict, sends: int) -> bool:
    return not op["idempotent"] or sends >= 2


def deny_reason(j: Journal, run: dict, permit: dict) -> str | None:
    op = permit["operation"]
    if "contract" in op:
        contract = op["contract"] or {}
        if not isinstance(contract, dict) or not contract.get(
            "supports_conditional_write"
        ):
            return "CONDITIONAL_WRITE_REQUIRED"
        if not registered(op):
            return "UNSUPPORTED_CONTRACT"
        if expired(op):
            return "DEADLINE"
    previous = _record(j, run, op["operation_id"])
    if previous:
        if previous["spec"] != encode(op):
            return "OPERATION_CONFLICT"
        if previous["state"] in ("APPLIED", "RECHECK"):
            return "ALREADY_APPLIED"
        if previous["state"] not in ("READY", "ABSENT"):
            return "RECONCILE_REQUIRED"
        if (
            "contract" in op
            and previous["state"] == "ABSENT"
            and (permit.get("retry_after") != previous["attempt_id"])
        ):
            return "STALE_ATTEMPT"
        if previous["send_count"] and _retry_unsafe(op, previous["send_count"]):
            return "RETRY_UNSAFE"
    blocked = any_pending(j, None if "contract" in op else run)
    return "PENDING_WRITE" if blocked else None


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


_APPLIED_FIELDS = (
    "attempt_id",
    "target",
    "server_commit_id",
    "before_hash",
    "before_etag",
    "after_hash",
    "etag",
)


def _classify(item, op: dict, receipt: dict, observed: dict) -> tuple[str, str | None]:
    if (
        "value" not in observed
        or observed.get("target") != op["target"]
        or not _identifier(observed.get("etag"))
        or receipt.get("operation_id") != op["operation_id"]
    ):
        return "UNKNOWN", "UNKNOWN_EFFECT"
    state = receipt.get("state")
    commit = item["confirmed_commit"]
    actual = observed["value"]
    if state == "APPLIED":
        if not all(_identifier(receipt.get(field)) for field in _APPLIED_FIELDS):
            return "UNKNOWN", "UNKNOWN_EFFECT"
        if (
            (commit and receipt["server_commit_id"] != commit)
            or receipt["attempt_id"] != item["attempt_id"]
            or receipt["target"] != op["target"]
            or receipt["before_hash"] != digest(op["before"])
            or receipt["before_etag"] != op["expected_etag"]
            or receipt["after_hash"] != item["body_hash"]
        ):
            return "CONFLICT", "RECEIPT_CONFLICT"
        if digest(actual) != item["body_hash"] or receipt["etag"] != observed["etag"]:
            return "CONFLICT", "USER_EDIT"
        return "APPLIED", None
    if commit:
        return "CONFLICT", "RECEIPT_CONFLICT"
    if state == "ABSENT":
        # The server can reject one delivery and still be processing the next.
        if receipt.get("attempt_id") != item["attempt_id"]:
            return "UNKNOWN", "UNKNOWN_EFFECT"
        if (
            receipt.get("target", op["target"]) != op["target"]
            or receipt.get("server_commit_id") is not None
        ):
            return "CONFLICT", "RECEIPT_CONFLICT"
    elif digest(actual) == item["body_hash"]:
        # A commit can land between lookup and read. Equality alone proves
        # neither that this operation applied nor that a person edited it.
        return "UNKNOWN", "UNKNOWN_EFFECT"
    if observed["etag"] != op["expected_etag"] or digest(actual) != digest(
        op["before"]
    ):
        return "CONFLICT", "USER_EDIT"
    if state != "ABSENT":
        return "UNKNOWN", "UNKNOWN_EFFECT"
    if _retry_unsafe(op, item["send_count"]):
        return "ABSENT", "RETRY_UNSAFE"
    return "ABSENT", None


@dataclass(frozen=True)
class Effect:
    primary_effect: str
    reason: str | None
    secondary_failures: tuple[str, ...] = ()
    evidence_refs: tuple[str, ...] = ()
    retry_eligible: bool = False


def registered(op: dict, *, readback: bool = False) -> bool:
    contract = op.get("contract")
    return (
        isinstance(contract, dict)
        and type(op.get("expires_ns")) is int
        and bool(_identifier(op.get("intent_id")))
        # Already-sent operations from older journals may predate service IDs.
        and (
            bool(_identifier(op.get("service_id")))
            or (readback and "service_id" not in op)
        )
        and validator_for(contract) is not None
        and contract.get("supports_lookup") is True
        and contract.get("supports_conditional_write") is True
        and contract.get("supports_idempotency", False) is op.get("idempotent")
    )


def _same_service(op: dict, receipt: dict, observation: dict) -> bool:
    # A historical operation may have no service ID. Its two records must still
    # agree when the adapter supplies IDs. Never combine scoped and plain data.
    if not any("service_id" in record for record in (op, receipt, observation)):
        return True
    source = _identifier(receipt.get("service_id"))
    return source is not None and source == op.get(
        "service_id", source
    ) == observation.get("service_id")


def classify_effect(operation: dict, receipt: dict | str, observation: dict) -> Effect:
    """Interpret trusted service readback only. A status flag alone never proves delivery."""
    unknown = Effect("UNKNOWN", "UNKNOWN_EFFECT")
    if (
        not registered(operation, readback=True)
        or not isinstance(observation, dict)
        or not _identifier(operation.get("attempt_id"))
        or type(operation.get("send_count")) is not int
        or operation["send_count"] < 1
        or not {"before", "body", "expected_etag", "target", "operation_id"}
        <= operation.keys()
    ):
        return unknown
    if isinstance(receipt, str):
        try:
            receipt = load_object(receipt)
        except ValueError:
            return unknown
    validate = validator_for(operation["contract"])
    if (
        validate is None
        or not isinstance(receipt, dict)
        or not _same_service(operation, receipt, observation)
        or receipt.get("state") not in ("APPLIED", "ABSENT")
    ):
        return unknown
    check = validate(receipt)
    if check.error:
        return (
            unknown
            if check.error == "UNKNOWN_EFFECT"
            else Effect("CONFLICT", check.error)
        )
    item = {
        **operation,
        "confirmed_commit": operation.get("confirmed_commit"),
        "body_hash": digest(operation["body"]),
    }
    state, reason = _classify(item, operation, receipt, observation)
    return Effect(
        state,
        reason,
        check.secondary_failures,
        (digest(receipt), digest(observation)),
        state == "ABSENT" and reason is None and time_ns() < operation["expires_ns"],
    )


def _check_signal(
    j: Journal, item, op: dict, signal_id: str | None, epoch: int
) -> str | None:
    """Two checks for an uncertain attempt. Revalidate settled attempts once per new epoch."""
    if not registered(op, readback=True):
        return "UNSUPPORTED_CONTRACT"
    if expired(op):
        return "DEADLINE"
    rows = j.db.execute(
        """SELECT json_extract(payload,'$.signal_id'), epoch FROM events
        WHERE run_id=? AND type='reconcile.started' AND json_extract(payload,'$.attempt_id')=?""",
        (item["run_id"], item["attempt_id"]),
    ).fetchall()
    if rows and (not _identifier(signal_id) or any(r[0] == signal_id for r in rows)):
        return "CHECK_SIGNAL_REQUIRED"
    # The attempt keeps the authoritative outcome even when the process dies
    # during a later lookup and leaves the operation in UNKNOWN.
    refresh = (
        item["state"] in ("RECHECK", "UNKNOWN")
        and item["confirmed_epoch"] != epoch
        and all(r[1] != epoch for r in rows)
        and j.db.execute(
            """SELECT 1 FROM attempts WHERE attempt_id=? AND run_id=?
               AND status IN ('APPLIED','ABSENT')""",
            (item["attempt_id"], item["run_id"]),
        ).fetchone()
        is not None
    )
    if len(rows) >= 2 and not refresh:
        return "CHECK_LIMIT"
    if item["state"] in ("APPLIED", "ABSENT") or item["token"]:
        return "ALREADY_CHECKED"
    return None


@dataclass(frozen=True)
class _Check:
    item: sqlite3.Row
    op: dict
    observed_epoch: int
    token: str


def _readback(fetch: Callable[[], dict]) -> dict:
    """Freeze service data before using it as evidence or storing it in SQLite."""
    try:
        return load_object(encode(fetch()))
    except (Exception, asyncio.CancelledError):  # noqa: BLE001 - unavailable evidence
        return {}


def reconcile(
    j: Journal,
    run_id: str,
    operation_id: str,
    service: Readback,
    *,
    signal_id: str | None = None,
) -> dict:
    check = _begin_check(j, run_id, operation_id, signal_id)
    if not isinstance(check, _Check):
        return check
    receipt = _readback(lambda: service.lookup(operation_id))
    observed = _readback(lambda: observe(service, check.op))
    return _finish_check(j, check, receipt, observed)


async def reconcile_async(
    j: Journal,
    run_id: str,
    operation_id: str,
    service: Readback,
    *,
    signal_id: str | None = None,
) -> dict:
    """Only the service calls run off-loop. A late worker never owns the journal."""
    check = _begin_check(j, run_id, operation_id, signal_id)
    if not isinstance(check, _Check):
        return check
    try:
        receipt = await asyncio.to_thread(
            _readback, lambda: service.lookup(operation_id)
        )
        observed = await asyncio.to_thread(
            _readback, lambda: observe(service, check.op)
        )
    except asyncio.CancelledError:
        _finish_check(j, check, {}, {})
        raise
    except Exception:  # noqa: BLE001 - the executor itself may be unavailable
        return _finish_check(j, check, {}, {})
    return _finish_check(j, check, receipt, observed)


def _begin_check(
    j: Journal, run_id: str, operation_id: str, signal_id: str | None
) -> _Check | dict:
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
        extended = "contract" in op
        if extended and (
            denied := _check_signal(j, item, op, signal_id, observed_epoch)
        ):
            return j.emit(
                run,
                "reconcile.discarded",
                operation_id=operation_id,
                reason=denied,
                attempt_id=item["attempt_id"],
                signal_id=_identifier(signal_id),
            )
        token = uid()
        j.db.execute(
            """UPDATE operations SET token=?,state='UNKNOWN'
            WHERE run_id=? AND operation_id=?""",
            (token, *key),
        )
        j.emit(
            run,
            "reconcile.started",
            **({"signal_id": signal_id} if extended else {}),
            operation_id=operation_id,
            attempt_id=item["attempt_id"],
        )
    return _Check(item, op, observed_epoch, token)


def _finish_check(j: Journal, check: _Check, receipt: dict, observed: dict) -> dict:
    item, op = check.item, check.op
    observed_epoch, token = check.observed_epoch, check.token
    run_id, operation_id = key = item["run_id"], item["operation_id"]
    extended = "contract" in op
    # Never retain a mismatched service's response in a receipt or a conflict.
    if extended and not _same_service(op, receipt, observed):
        receipt, observed = {}, {}
    if receipt.get("operation_id") != operation_id:
        receipt = {"operation_id": operation_id, "state": "UNKNOWN"}
    if observed.get("target") != op["target"]:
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
        if extended:
            fields = ("attempt_id", "confirmed_commit", "send_count")
            operation = op | {key: item[key] for key in fields}
            effect = classify_effect(operation, receipt, observed)
            if expired(op):
                effect = Effect("UNKNOWN", "UNKNOWN_EFFECT")
        else:
            effect = Effect(*_classify(item, op, receipt, observed))
        state, reason = effect.primary_effect, effect.reason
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
        details = {}
        if extended:
            details = {
                "secondary_failures": list(effect.secondary_failures),
                "evidence_refs": list(effect.evidence_refs),
                "retry_eligible": effect.retry_eligible
                and not stale
                and run["status"] == "RUNNING"
                and not _withdrawn(j, run, op),
            }
        return j.emit(
            run,
            "reconcile.completed",
            **details,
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
        JOIN attempts a USING(attempt_id) WHERE o.run_id=? AND o.confirmed_commit IS NOT NULL
        AND NOT EXISTS (
            SELECT 1 FROM residuals r WHERE o.run_id=r.run_id
            AND o.operation_id=r.operation_id AND o.confirmed_commit=r.server_commit_id
        )""",
        (run["run_id"],),
    ).fetchall()
    for item in items:
        commit = item["confirmed_commit"]
        if not commit or not _withdrawn(j, run, json.loads(item["spec"])):
            continue
        key = run["run_id"], item["operation_id"], commit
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
