"""Atomic authorization, revocation and recovery for single-use writes."""

import json
import sqlite3
from collections.abc import Callable

from . import conflicts, effects
from .journal import TERMINAL, CoordinatorError, Journal, digest, encode, uid


def _prior(j: Journal, command: dict, run_id: str | None = None) -> dict | None:
    key = command.get("client_event_id")
    if not isinstance(key, str) or not key.strip():
        raise CoordinatorError(422, "INVALID_INPUT", "缺少控制事件 ID")
    row = j.db.execute(
        """SELECT payload_hash,receipt FROM commands WHERE client_event_id=:key
           AND (run_id=:run_id OR (:run_id IS NULL AND kind='create'))""",
        {"run_id": run_id, "key": key},
    ).fetchone()
    if not row:
        return None
    if row["payload_hash"] != digest(command):
        if run_id is None:
            raise ValueError("OPERATION_CONFLICT")
        raise CoordinatorError(409, "IDEMPOTENCY_CONFLICT", "命令 ID 已用于不同内容")
    return json.loads(row["receipt"])


def _record(j: Journal, run: dict, command: dict) -> dict:
    key, kind = command["client_event_id"], command.get("kind", "create")
    event = j.emit(
        run, "control.accepted", kind=kind, client_event_id=key, status=run["status"]
    )
    receipt = {k: event[k] for k in ("run_id", "status", "epoch", "client_event_id")}
    receipt["accepted_seq"] = event["seq"]
    j.db.execute(
        "INSERT INTO commands VALUES(?,?,?,?,?,NULL,?,?)",
        (
            run["run_id"],
            key,
            kind,
            digest(command),
            event["seq"],
            encode(command),
            encode(receipt),
        ),
    )
    j.checkpoint("control.before_commit")
    return receipt


def register(j: Journal, request: dict, prepare: Callable[[str], dict]) -> str:
    request = dict(request)
    if request.keys() != {"goal_text", "client_event_id", "policy", "fixture_id"}:
        raise CoordinatorError(422, "INVALID_INPUT", "授权事件字段有误")
    with j.gate():
        if prior := _prior(j, request):
            return prior["run_id"]
        if effects.any_pending(j):
            raise ValueError("RECONCILE_REQUIRED")
    # Resource reads may block. Recheck the event and the global fence at commit.
    run_id = uid()
    operation = encode(prepare(run_id))
    with j.gate(), j.transaction():
        if prior := _prior(j, request):
            return prior["run_id"]
        if effects.any_pending(j):
            raise ValueError("RECONCILE_REQUIRED")
        j.db.execute(
            """INSERT INTO runs(run_id,status,epoch,accepted_rev,observation,policy,fixture_id)
               VALUES(?,'RUNNING',1,1,'{}',?,?)""",
            (run_id, request["policy"], request["fixture_id"]),
        )
        j.db.execute(
            "INSERT INTO write_authorizations(run_id,operation) VALUES(?,?)",
            (run_id, operation),
        )
        _record(j, j.run(run_id), request)
        return run_id


def submit(j: Journal, run_id: str, command: dict) -> dict:
    command = dict(command)
    kind = command.get("kind")
    fields = {
        "stop": set(),
        "revise": {"text"},
        "resolve": {"decision", "resource_version", "conflict_id"},
    }.get(kind)
    if (
        fields is None
        or set(command) != {"kind", "client_event_id"} | fields
        or any(
            not isinstance(value, str) or not value.strip()
            for value in command.values()
        )
    ):
        raise CoordinatorError(422, "INVALID_INPUT", "控制事件字段有误")
    with j.gate(control=True):
        try:
            with j.transaction():
                if prior := _prior(j, command, run_id):
                    return prior
                run = j.run(run_id)
                if kind == "resolve":
                    conflicts.resolve(j, run, command)
                else:
                    if run["status"] in TERMINAL:
                        raise CoordinatorError(409, "TERMINAL", "任务已终结", run)
                    j.update(
                        run,
                        epoch=run["epoch"] + 1,
                        status="STOPPED" if kind == "stop" else "REVOKED",
                    )
                    effects.record_residuals(j, run)
                return _record(j, run, command)
        except (sqlite3.Error, OSError) as exc:
            # Freeze before releasing the gate. A restart invalidates all permits.
            j.faults.add(run_id)
            raise CoordinatorError(
                503, "CONTROL_FAILED", "控制记录失败，请重试原事件"
            ) from exc


def recover(j: Journal) -> None:
    """Never issue a new permit from an old plan, even for a single write node."""
    with j.transaction():
        j.db.execute("UPDATE operations SET token=NULL WHERE token IS NOT NULL")
        j.db.execute("UPDATE operations SET state='UNKNOWN' WHERE state='POSSIBLE'")
        # Older coordinators left a mismatch open even after a matching recheck.
        # Only use proof from the waiting epoch and the same operation.
        settled = j.db.execute(
            """SELECT o.run_id,o.operation_id,o.state FROM conflicts c
            JOIN runs r USING(run_id) JOIN operations o USING(run_id)
            WHERE c.reason='USER_EDIT' AND c.resolution IS NULL
              AND r.status='WAITING_USER' AND r.epoch=o.confirmed_epoch
              AND o.state IN ('APPLIED','ABSENT')
              AND o.operation_id=json_extract(c.detail,'$.operation_id')"""
        ).fetchall()
        for run_id, operation_id, state in settled:
            conflicts.clear_uncertainty(j, j.run(run_id), operation_id, state)
        # Only touch runs that own a write. Keep old report history intact.
        rows = j.db.execute(
            """SELECT run_id FROM runs WHERE status='RUNNING' AND run_id IN (
                SELECT run_id FROM write_authorizations UNION SELECT run_id FROM operations
            )"""
        ).fetchall()
        for (run_id,) in rows:
            run = j.run(run_id)
            j.update(run, epoch=run["epoch"] + 1, status="RECOVERED")
            j.emit(run, "run.recovered", status=run["status"])
