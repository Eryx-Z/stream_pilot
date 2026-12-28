"""Verify ledger receipts and resource snapshots for a possible delivery."""

import asyncio
import json
import sqlite3
from collections.abc import Callable, Iterator
from copy import deepcopy
from dataclasses import dataclass
from time import time_ns

from streampilot._json import load_object
from streampilot.execution.contracts import ReceiptCheck, Validator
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


def any_pending(j: Journal) -> bool:
    return (
        j.db.execute(
            "SELECT 1 FROM operations WHERE state IN (?,?,?,?) LIMIT 1",
            _PENDING,
        ).fetchone()
        is not None
    )


def _record(j: Journal, run: dict, operation_id: str) -> sqlite3.Row | None:
    return j.db.execute(
        """SELECT o.*,a.status AS attempt_status FROM operations o
        LEFT JOIN attempts a USING(attempt_id,run_id) WHERE run_id=? AND operation_id=?""",
        (run["run_id"], operation_id),
    ).fetchone()


def expired(op: dict) -> bool:
    return "contract" in op and time_ns() >= op["expires_ns"]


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
    # A stale snapshot can leave the operation pending even after the service
    # gave a definitive answer for this attempt. A later receipt cannot flip it.
    prior = op.get("attempt_status")
    if prior in _SETTLED and state in _SETTLED and prior != state:
        return _CONFLICT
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
        # A newer edit can write the same value. The original delivery version
        # belongs to the commit, not to whichever snapshot is current now.
        if commit and op.get("receipt"):
            previous = json.loads(op["receipt"])
            if (
                isinstance(previous, dict)
                and previous.get("server_commit_id") == commit
                and previous.get("attempt_id") == op["attempt_id"]
                and _identifier(previous.get("etag"))
            ):
                proof["etag"] = previous["etag"]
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
        # A stale replica and a concurrent update can look identical.
        return "CONFLICT", "OBSERVATION_MISMATCH"
    if state not in _SETTLED:
        return _UNKNOWN
    return state, None


@dataclass(frozen=True)
class Effect:
    primary_effect: str
    reason: str | None
    secondary_failures: tuple[str, ...] = ()
    evidence_refs: tuple[str, ...] = ()


def _validator(j: Journal, op: dict, *, readback: bool = False) -> Validator | None:
    contract = op.get("contract")
    if not isinstance(contract, dict):
        return None
    name = _identifier(contract.get("completion_validator"))
    trusted = j.contracts.get(name) if name else None
    if trusted is None or not trusted.matches(contract):
        return None
    valid = (
        type(op.get("expires_ns")) is int
        and _identifier(op.get("intent_id"))
        # Already-sent operations from older journals may predate service IDs.
        and (_identifier(op.get("service_id")) or (readback and "service_id" not in op))
        and contract.get("supports_lookup") is True
        and contract.get("supports_conditional_write") is True
        and contract.get("supports_idempotency", False) is op.get("idempotent")
        and op.get("idempotent") is trusted.supports_idempotency
    )
    return trusted.validate if valid else None


def registered(j: Journal, op: dict) -> bool:
    return (
        {"before", "body"} <= op.keys()
        and all(
            _identifier(op.get(k)) for k in ("target", "operation_id", "expected_etag")
        )
        and type(op.get("idempotent")) is bool
        and _validator(j, op) is not None
    )


def _same_service(op: dict, receipt: dict, observation: dict) -> bool:
    # A historical operation may have no service ID. Its two records must still
    # agree when the adapter supplies IDs. Never combine scoped and plain data.
    source = _identifier(receipt.get("service_id"))
    return (
        source
        and op.get("service_id", source) == source == observation.get("service_id")
    ) or all("service_id" not in record for record in (op, receipt, observation))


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
    try:
        # A validator can narrow acceptance but cannot rewrite the ledger proof.
        check = validate(deepcopy(receipt)) if validate else ReceiptCheck()
    except Exception:  # noqa: BLE001 - a failed validator is not evidence
        return Effect(*_UNKNOWN), before, after
    if not isinstance(check, ReceiptCheck):
        return Effect(*_UNKNOWN), before, after
    if check.error:
        error = _UNKNOWN if check.error == "UNKNOWN_EFFECT" else _CONFLICT
        return Effect(*error), before, after
    state, reason = _ledger(op, receipt, observed, before, after)
    effect = Effect(
        state,
        reason,
        check.secondary_failures,
        (digest(receipt), digest(observed)) if validate else (),
    )
    return effect, before, after


def _check_signal(
    j: Journal,
    item: sqlite3.Row,
    signal_id: str | None,
    epoch: int,
    *,
    recovery_attempt_id: str | None,
    timed_out: bool,
) -> str | None:
    """Keep the original budget. Recovery requires a fresh signal even on expiry."""
    recovery = recovery_attempt_id is not None
    if recovery and (
        not _identifier(recovery_attempt_id)
        or recovery_attempt_id != item["attempt_id"]
    ):
        return "ATTEMPT_MISMATCH"
    if timed_out and not recovery:
        return "DEADLINE"
    rows = j.db.execute(
        """SELECT json_extract(payload,'$.signal_id'), epoch FROM events
        WHERE run_id=? AND type='reconcile.started' AND json_extract(payload,'$.attempt_id')=?""",
        (item["run_id"], item["attempt_id"]),
    ).fetchall()
    if (rows or recovery) and (
        not _identifier(signal_id) or any(r[0] == signal_id for r in rows)
    ):
        return "CHECK_SIGNAL_REQUIRED"
    # The attempt keeps the authoritative outcome even when the process dies
    # during a later lookup and leaves the operation in UNKNOWN.
    refresh = (
        item["state"] in ("RECHECK", "UNKNOWN")
        and item["confirmed_epoch"] != epoch
        and all(r[1] != epoch for r in rows)
        and item["attempt_status"] in _SETTLED
    )
    if not recovery and len(rows) >= 2 and not refresh:
        return "CHECK_LIMIT"
    if item["state"] in _SETTLED or item["token"]:
        return "ALREADY_CHECKED"
    if recovery and item["state"] not in _PENDING:
        return "NO_PENDING_WRITE"
    if recovery and len(rows) < 2 and not timed_out:
        return "CHECK_AVAILABLE"
    return None


@dataclass(frozen=True)
class _Check:
    op: dict
    validate: Validator | None
    observed_epoch: int
    token: str
    recovery_signal: str | None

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
    recovery_attempt_id: str | None = None,
) -> dict:
    check = _begin_check(j, run_id, operation_id, signal_id, recovery_attempt_id)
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
    recovery_attempt_id: str | None = None,
) -> dict:
    """Only the service calls run off-loop. A late worker never owns the journal."""
    check = _begin_check(j, run_id, operation_id, signal_id, recovery_attempt_id)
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
    j: Journal,
    run_id: str,
    operation_id: str,
    signal_id: str | None,
    recovery_attempt_id: str | None,
) -> _Check | dict:
    with j.edit(run_id) as (_, run):
        item = _record(j, run, operation_id)
        if not item:
            raise CoordinatorError(404, "UNKNOWN_OPERATION", "没有此逻辑操作", run)
        fields = {"operation_id": operation_id}
        op = json.loads(item["spec"])
        validate = _validator(j, op, readback=True)
        denied = None
        recovery = recovery_attempt_id is not None
        if recovery:
            fields["recovery"] = True
        if item["state"] in ("READY", "ABANDONED"):
            denied = "NO_PENDING_WRITE"
        elif "contract" in op or recovery:
            fields["attempt_id"] = item["attempt_id"]
            if not validate:
                denied = "UNSUPPORTED_CONTRACT"
            else:
                denied = _check_signal(
                    j,
                    item,
                    signal_id,
                    run["epoch"],
                    recovery_attempt_id=recovery_attempt_id,
                    timed_out=expired(op),
                )
            fields["signal_id"] = _identifier(signal_id) if denied else signal_id
        elif item["state"] in _SETTLED or item["token"]:
            denied = "ALREADY_CHECKED"
        if denied:
            return j.emit(run, "reconcile.discarded", reason=denied, **fields)
        if recovery and run["status"] == "RUNNING":
            # A late result can settle the ledger, never authorize the old session.
            j.update(run, epoch=run["epoch"] + 1, status="RECOVERED")
        token = uid()
        j.db.execute(
            """UPDATE operations SET token=?,state='UNKNOWN'
            WHERE run_id=? AND operation_id=?""",
            (token, run_id, operation_id),
        )
        fields["attempt_id"] = item["attempt_id"]
        j.emit(run, "reconcile.started", **fields)
    # Attempt metadata always comes from the journal, even for older specs.
    return _Check(
        op | dict(item), validate, run["epoch"], token, signal_id if recovery else None
    )


def _finish_check(j: Journal, check: _Check, receipt: dict, observed: dict) -> dict:
    op = check.op
    observed_epoch = check.observed_epoch
    run_id, operation_id = key = op["run_id"], op["operation_id"]
    audit = {}
    if check.recovery_signal is not None:
        audit = {"recovery": True, "signal_id": check.recovery_signal}
    # Never retain a mismatched service's response in a receipt or a conflict.
    if not _same_service(op, receipt, observed):
        receipt, observed = {}, {}
    if receipt.get("operation_id") != operation_id:
        receipt = {"operation_id": operation_id, "state": "UNKNOWN"}
    if observed.get("target") != op["target"]:
        observed = {}
    effect, before, after = _classify(op, receipt, observed, check.validate)
    version = _identifier(observed.get("etag"))
    with j.edit(run_id) as (_, run):
        if check.recovery_signal is None and expired(op):
            effect = Effect(*_UNKNOWN)
        state, reason = effect.primary_effect, effect.reason
        # The service was read outside the gate. An intervening command makes
        # these facts historical. A stop still records any confirmed commit.
        stale = observed_epoch != run["epoch"] and run["status"] not in TERMINAL
        current_state = "RECHECK" if stale else state
        # A snapshot mismatch can block an otherwise proven delivery.
        # Only a matching service receipt settles the transport attempt.
        delivery = receipt.get("state")
        commit = op["confirmed_commit"]
        settled = state in _SETTLED or (
            reason == "OBSERVATION_MISMATCH" and delivery in _SETTLED
        )
        if settled and delivery == "APPLIED":
            commit = receipt["server_commit_id"]
        # Keep a verified transport receipt through outages or conflicting
        # rechecks. The event below records the outcome of this particular read.
        saved_receipt = (
            op["receipt"]
            if op["attempt_status"] in _SETTLED and not settled
            else encode(receipt)
        )
        updated = j.db.execute(
            """UPDATE operations SET state=?,receipt=?,token=NULL,confirmed_epoch=?,confirmed_commit=?
            WHERE run_id=? AND operation_id=? AND token=?""",
            (current_state, saved_receipt, observed_epoch, commit, *key, check.token),
        )
        if not updated.rowcount:
            return j.emit(
                run,
                "reconcile.discarded",
                operation_id=operation_id,
                attempt_id=op["attempt_id"],
                reason="STALE_READBACK",
                **audit,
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
        withdrawn = bool(commit) and run["status"] in ("STOPPED", "FAILED", "REVOKED")
        if withdrawn:
            record_residuals(j, run)
        return j.emit(
            run,
            "reconcile.completed",
            secondary_failures=list(effect.secondary_failures),
            evidence_refs=list(effect.evidence_refs),
            retry_eligible=False,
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
            residual=withdrawn,
            **audit,
        )


def record_residuals(j: Journal, run: dict) -> None:
    """Record each withdrawn service commit once, including late confirmations."""
    items = j.db.execute(
        """SELECT o.operation_id,o.attempt_id,o.target,o.confirmed_commit AS server_commit_id,
            a.epoch AS permit_epoch FROM operations o
        JOIN attempts a USING(attempt_id) WHERE o.run_id=? AND o.confirmed_commit <> ''
        AND NOT EXISTS (
            SELECT 1 FROM residuals r WHERE o.run_id=r.run_id
            AND o.operation_id=r.operation_id AND o.confirmed_commit=r.server_commit_id
        )""",
        (run["run_id"],),
    ).fetchall()
    for row in items:
        event = j.emit(run, "effect.residual", residual=True, **row)
        j.db.execute(
            "INSERT INTO residuals VALUES(:run_id,:operation_id,:server_commit_id,:seq)",
            event,
        )
