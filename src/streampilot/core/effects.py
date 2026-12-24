"""External writes: durable possible send, evidence-based reconciliation and bounded retry."""

import asyncio
import json
import sqlite3
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from time import time_ns

from streampilot._json import load_object
from streampilot.execution.contracts import ReceiptCheck, Validator, validator_for
from streampilot.execution.operations import Readback, observe

from . import conflicts
from .journal import TERMINAL, CoordinatorError, Journal, digest, encode, uid

_PENDING = ("POSSIBLE", "UNKNOWN", "CONFLICT", "RECHECK")
_SETTLED = ("APPLIED", "ABSENT")


def operations(j: Journal, run: dict) -> list[dict]:
    rows = j.db.execute(
        """SELECT operation_id,target,state,attempt_id,send_count,expected_etag,
                  body_hash,confirmed_commit,receipt
           FROM operations WHERE run_id=? ORDER BY rowid""",
        (run["run_id"],),
    )
    return [dict(r, receipt=json.loads(r["receipt"] or "null")) for r in rows]


def pending(operations: list[dict]) -> list[dict]:
    return [op for op in operations if op["state"] in _PENDING]


def any_pending(j: Journal, run: dict | None = None) -> bool:
    """Check the write fence without decoding historical receipts."""
    row = j.db.execute(
        """SELECT 1 FROM operations WHERE (?1 IS NULL OR run_id=?1)
        AND state IN (?,?,?,?) LIMIT 1""",
        ((run or {}).get("run_id"), *_PENDING),
    ).fetchone()
    return row is not None


def _record(j: Journal, run: dict, operation_id: str) -> sqlite3.Row | None:
    return j.db.execute(
        """SELECT o.*,a.status AS attempt_status FROM operations o
        LEFT JOIN attempts a USING(attempt_id,run_id) WHERE run_id=? AND operation_id=?""",
        (run["run_id"], operation_id),
    ).fetchone()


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
    item = _record(j, run, op["operation_id"])
    return item["attempt_id"] if item and item["state"] == "ABSENT" else None


def _retry_unsafe(op: dict, sends: int) -> bool:
    return not op["idempotent"] or sends >= 2


def deny_reason(j: Journal, run: dict, permit: dict) -> str | None:
    op = permit["operation"]
    scoped = "contract" in op
    if scoped and not registered(op):
        contract = op["contract"]
        if isinstance(contract, dict) and contract.get("supports_conditional_write"):
            return "UNSUPPORTED_CONTRACT"
        return "CONDITIONAL_WRITE_REQUIRED"
    if expired(op):
        return "DEADLINE"
    item = _record(j, run, op["operation_id"])
    if item:
        if item["spec"] != encode(op):
            return "OPERATION_CONFLICT"
        state = item["state"]
        if state in ("APPLIED", "RECHECK"):
            return "ALREADY_APPLIED"
        if state not in ("READY", "ABSENT"):
            return "RECONCILE_REQUIRED"
        if (
            scoped
            and state == "ABSENT"
            and permit.get("retry_after") != item["attempt_id"]
        ):
            return "STALE_ATTEMPT"
        if item["send_count"] and _retry_unsafe(op, item["send_count"]):
            return "RETRY_UNSAFE"
    return "PENDING_WRITE" if any_pending(j, None if scoped else run) else None


def prepare(j: Journal, run: dict, envelope: dict) -> None:
    op = envelope["operation"]
    # A crash anywhere after this commit may have crossed the transport boundary.
    j.db.execute(
        """INSERT INTO operations
        (run_id,operation_id,target,body_hash,expected_etag,state,spec,attempt_id,send_count)
        VALUES(:run_id,:operation_id,:target,:body_hash,:expected_etag,'POSSIBLE',:spec,:attempt_id,1)
        ON CONFLICT(run_id,operation_id) DO UPDATE SET state='POSSIBLE',send_count=send_count+1,
        attempt_id=excluded.attempt_id,token=NULL""",
        dict(
            op,
            run_id=run["run_id"],
            body_hash=digest(op["body"]),
            spec=encode(op),
            attempt_id=envelope["attempt_id"],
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


_UNKNOWN = "UNKNOWN", "UNKNOWN_EFFECT"
_CONFLICT = "CONFLICT", "RECEIPT_CONFLICT"


def _ledger(
    op: dict, receipt: dict, observed: dict, before: str, after: str | None
) -> tuple[str, str | None]:
    if (
        after is None
        or not _identifier(observed.get("etag"))
        or observed.get("target") != op["target"]
        or receipt.get("operation_id") != op["operation_id"]
    ):
        return _UNKNOWN
    state = receipt.get("state")
    commit = op.get("confirmed_commit")
    expected = op["expected_etag"], before
    if state == "APPLIED":
        proof = {
            "attempt_id": op["attempt_id"],
            "target": op["target"],
            "before_hash": before,
            "before_etag": op["expected_etag"],
            "after_hash": op["body_hash"],
            "server_commit_id": commit or receipt.get("server_commit_id"),
        }
        if not all(_identifier(receipt.get(k)) for k in (*proof, "etag")):
            return _UNKNOWN
        if any(receipt[k] != v for k, v in proof.items()):
            return _CONFLICT
        expected = receipt["etag"], op["body_hash"]
    elif commit:
        return _CONFLICT
    elif state == "ABSENT":
        # A rejection of the first attempt cannot settle a second delivery.
        if receipt.get("attempt_id") != op["attempt_id"]:
            return _UNKNOWN
        if (
            receipt.get("target", op["target"]) != op["target"]
            or receipt.get("server_commit_id") is not None
        ):
            return _CONFLICT
    elif after == op["body_hash"]:
        # A commit can land between lookup and read. Equality proves neither outcome.
        return _UNKNOWN
    if (observed["etag"], after) != expected:
        return "CONFLICT", "USER_EDIT"
    if state not in _SETTLED:
        return _UNKNOWN
    unsafe = state == "ABSENT" and _retry_unsafe(op, op["send_count"])
    return state, "RETRY_UNSAFE" if unsafe else None


@dataclass(frozen=True)
class Effect:
    primary_effect: str
    reason: str | None
    secondary_failures: tuple[str, ...] = ()
    evidence_refs: tuple[str, ...] = ()
    retry_eligible: bool = False


def _validator(op: dict, *, readback: bool = False) -> Validator | None:
    contract = op.get("contract")
    valid = (
        isinstance(contract, dict)
        and type(op.get("expires_ns")) is int
        and _identifier(op.get("intent_id"))
        # Already-sent operations from older journals may predate service IDs.
        and (_identifier(op.get("service_id")) or (readback and "service_id" not in op))
        and contract.get("supports_lookup") is True
        and contract.get("supports_conditional_write") is True
        and contract.get("supports_idempotency", False) is op.get("idempotent")
    )
    return validator_for(contract) if valid else None


def registered(op: dict, *, readback: bool = False) -> bool:
    return _validator(op, readback=readback) is not None


def _same_service(op: dict, receipt: dict, observation: dict) -> bool:
    # A historical operation may have no service ID. Its two records must still
    # agree when the adapter supplies IDs. Never combine scoped and plain data.
    source = _identifier(receipt.get("service_id"))
    return (
        source
        and op.get("service_id", source) == source == observation.get("service_id")
    ) or all("service_id" not in record for record in (op, receipt, observation))


def classify_effect(operation: dict, receipt: dict | str, observation: dict) -> Effect:
    """Interpret trusted service readback only. A status flag alone never proves delivery."""
    if isinstance(receipt, str):
        try:
            receipt = load_object(receipt)
        except ValueError:
            return Effect(*_UNKNOWN)
    validate = _validator(operation, readback=True)
    if (
        not validate
        or not isinstance(observation, dict)
        or not isinstance(receipt, dict)
        or not _same_service(operation, receipt, observation)
        or not {"before", "body", "expected_etag", "target", "operation_id"}
        <= operation.keys()
    ):
        return Effect(*_UNKNOWN)
    op = dict(operation, body_hash=digest(operation["body"]))
    return _classify(op, receipt, observation, validate)[0]


def _classify(
    op: dict, receipt: dict, observed: dict, validate: Validator | None
) -> tuple[Effect, str, str | None]:
    before = digest(op["before"])
    after = digest(observed["value"]) if "value" in observed else None
    if validate and (
        receipt.get("state") not in _SETTLED
        or ("service_id" in receipt and not observed)
        or not _identifier(op.get("attempt_id"))
        or type(op.get("send_count")) is not int
        or op["send_count"] < 1
    ):
        return Effect(*_UNKNOWN), before, after
    check = validate(receipt) if validate else ReceiptCheck()
    if check.error:
        error = _UNKNOWN if check.error == "UNKNOWN_EFFECT" else _CONFLICT
        return Effect(*error), before, after
    state, reason = _ledger(op, receipt, observed, before, after)
    effect = Effect(
        state,
        reason,
        check.secondary_failures,
        (digest(receipt), digest(observed)) if validate else (),
        bool(validate) and state == "ABSENT" and reason is None and not expired(op),
    )
    return effect, before, after


def _check_signal(j: Journal, item, signal_id: str | None, epoch: int) -> str | None:
    """Two checks for an uncertain attempt. Revalidate settled attempts once per new epoch."""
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
        and item["attempt_status"] in _SETTLED
    )
    if len(rows) >= 2 and not refresh:
        return "CHECK_LIMIT"
    if item["state"] in _SETTLED or item["token"]:
        return "ALREADY_CHECKED"
    return None


@dataclass(frozen=True)
class _Check:
    op: dict
    validate: Validator | None
    observed_epoch: int
    token: str

    def reads(self, service: Readback) -> Iterator[Callable[[], dict]]:
        # Keep access to adapter properties inside the protected read.
        yield lambda: service.lookup(self.op["operation_id"])
        yield lambda: observe(service, self.op)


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
    return _finish_check(j, check, *map(_readback, check.reads(service)))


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
        evidence = [
            await asyncio.to_thread(_readback, fetch) for fetch in check.reads(service)
        ]
    except asyncio.CancelledError:
        _finish_check(j, check, {}, {})
        raise
    except Exception:  # noqa: BLE001 - the executor itself may be unavailable
        return _finish_check(j, check, {}, {})
    return _finish_check(j, check, *evidence)


def _begin_check(
    j: Journal, run_id: str, operation_id: str, signal_id: str | None
) -> _Check | dict:
    with j.gate(), j.transaction():
        run = j.run(run_id)
        item = _record(j, run, operation_id)
        if not item:
            raise CoordinatorError(404, "UNKNOWN_OPERATION", "没有此逻辑操作", run)
        fields = {"operation_id": operation_id}
        op = json.loads(item["spec"])
        validate = _validator(op, readback=True)
        denied = None
        if item["state"] in ("READY", "ABANDONED"):
            denied = "NO_PENDING_WRITE"
        elif "contract" in op:
            fields["attempt_id"] = item["attempt_id"]
            if not validate:
                denied = "UNSUPPORTED_CONTRACT"
            elif expired(op):
                denied = "DEADLINE"
            else:
                denied = _check_signal(j, item, signal_id, run["epoch"])
            fields["signal_id"] = _identifier(signal_id) if denied else signal_id
        if denied:
            return j.emit(run, "reconcile.discarded", reason=denied, **fields)
        token = uid()
        j.db.execute(
            """UPDATE operations SET token=?,state='UNKNOWN'
            WHERE run_id=? AND operation_id=?""",
            (token, run_id, operation_id),
        )
        fields["attempt_id"] = item["attempt_id"]
        j.emit(run, "reconcile.started", **fields)
    # Attempt metadata always comes from the journal, even for older specs.
    return _Check(op | dict(item), validate, run["epoch"], token)


def _finish_check(j: Journal, check: _Check, receipt: dict, observed: dict) -> dict:
    op = check.op
    observed_epoch = check.observed_epoch
    run_id, operation_id = key = op["run_id"], op["operation_id"]
    # Never retain a mismatched service's response in a receipt or a conflict.
    if check.validate and not _same_service(op, receipt, observed):
        receipt, observed = {}, {}
    if receipt.get("operation_id") != operation_id:
        receipt = {"operation_id": operation_id, "state": "UNKNOWN"}
    if observed.get("target") != op["target"]:
        observed = {}
    effect, before, after = _classify(op, receipt, observed, check.validate)
    version = _identifier(observed.get("etag"))
    with j.gate(), j.transaction():
        run = j.run(run_id)
        if expired(op):
            effect = Effect(*_UNKNOWN)
        state, reason = effect.primary_effect, effect.reason
        # The service was read outside the gate. An intervening command makes
        # these facts historical, even when the incoming plan keeps this write.
        stale = observed_epoch != run["epoch"] and run["status"] not in TERMINAL
        current_state = "RECHECK" if stale else state
        # A user edit can block this operation while delivery is still pending.
        # Only a matching service receipt settles the transport attempt.
        delivery = receipt.get("state")
        commit = op["confirmed_commit"]
        settled = state in _SETTLED or (reason == "USER_EDIT" and delivery in _SETTLED)
        if settled and delivery == "APPLIED":
            commit = receipt["server_commit_id"]
        updated = j.db.execute(
            """UPDATE operations SET state=?,receipt=?,token=NULL,confirmed_epoch=?,confirmed_commit=?
            WHERE run_id=? AND operation_id=? AND token=?""",
            (current_state, encode(receipt), observed_epoch, commit, *key, check.token),
        )
        if not updated.rowcount:
            return j.emit(
                run,
                "reconcile.discarded",
                operation_id=operation_id,
                reason="STALE_READBACK",
            )
        if settled:
            j.db.execute(
                "UPDATE attempts SET status=? WHERE attempt_id=?",
                (delivery, op["attempt_id"]),
            )
        if reason and not stale:
            conflicts.block(
                j,
                run,
                reason,
                op["target"],
                version or "unknown",
                before=op["before"],
                current=observed.get("value"),
                proposed=op["body"],
                operation_id=operation_id,
            )
        elif not stale:
            conflicts.clear_uncertainty(j, run, operation_id, state)
        withdrawn = (bool(commit) or effect.retry_eligible) and record_residuals(
            j, run, checked=op["spec"]
        )
        details = {}
        if check.validate:
            retry = not stale and run["status"] == "RUNNING" and not withdrawn
            details = {
                "secondary_failures": list(effect.secondary_failures),
                "evidence_refs": list(effect.evidence_refs),
                "retry_eligible": effect.retry_eligible and retry,
            }
        return j.emit(
            run,
            "reconcile.completed",
            **details,
            operation_id=operation_id,
            attempt_id=op["attempt_id"],
            reason=reason,
            expected_etag=op["expected_etag"],
            before_hash=before,
            after_hash=after,
            server_commit_id=_identifier(receipt.get("server_commit_id")),
            receipt_state=state,
            observed_epoch=observed_epoch,
            operation_state=current_state,
            resource_version=version,
            residual=bool(commit) and withdrawn,
        )


def record_residuals(j: Journal, run: dict, *, checked: str | None = None) -> bool:
    """Record withdrawn commits and report whether the checked write was withdrawn."""
    retained = set()
    if run["status"] not in ("STOPPED", "FAILED"):
        if run["applied_rev"] != run["accepted_rev"]:
            return False
        rows = j.db.execute(
            """SELECT spec FROM nodes WHERE run_id=? AND plan_version=? AND effect_class='write'""",
            (run["run_id"], run["plan_version"]),
        )
        retained = {encode(json.loads(row[0])["operation"]) for row in rows}
    if checked in retained:
        return False
    items = j.db.execute(
        """SELECT o.operation_id,o.attempt_id,o.target,o.confirmed_commit AS server_commit_id,
            a.epoch AS permit_epoch,o.spec FROM operations o
        JOIN attempts a USING(attempt_id) WHERE o.run_id=? AND o.confirmed_commit <> ''
        AND NOT EXISTS (
            SELECT 1 FROM residuals r WHERE o.run_id=r.run_id
            AND o.operation_id=r.operation_id AND o.confirmed_commit=r.server_commit_id
        )""",
        (run["run_id"],),
    ).fetchall()
    for row in items:
        fields = dict(row)
        if fields.pop("spec") in retained:
            continue
        event = j.emit(run, "effect.residual", residual=True, **fields)
        j.db.execute(
            "INSERT INTO residuals VALUES(:run_id,:operation_id,:server_commit_id,:seq)",
            event,
        )
    return checked is not None


def recheck_required(j: Journal, run: dict) -> None:
    # A prior success prevents resends, but cannot certify the current target.
    j.db.execute(
        """UPDATE operations SET state='RECHECK' WHERE run_id=:run_id
        AND state='APPLIED' AND confirmed_epoch IS NOT :epoch
        AND operation_id IN (SELECT json_extract(spec,'$.operation.operation_id')
          FROM nodes WHERE run_id=:run_id AND plan_version=:plan_version AND effect_class='write')""",
        run,
    )
