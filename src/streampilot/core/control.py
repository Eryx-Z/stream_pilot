"""Control ingress, command receipts and crash recovery."""

import json
import os
import re
import sqlite3
from collections.abc import Iterator
from contextlib import contextmanager, suppress
from dataclasses import dataclass
from typing import NamedTuple

from . import actions, conflicts, effects, publication
from .journal import TERMINAL, CoordinatorError, Journal, digest, encode, uid

_FIELDS = {
    "revise": {"text"},
    "pause": set(),
    "takeover": set(),
    "stop": set(),
    "resume": set(),
    "resolve": {"conflict_id", "resource_version", "decision"},
}


class Attachment(NamedTuple):
    profile: str
    replay_digest: str | None


class Acceptance(NamedTuple):
    receipt: dict
    upper_ns: int | None  # Only a newly registered command has a commit sample.
    released: bool


class ControlReleaseError(CoordinatorError):
    """The commit survived, but its interlock must still block new dispatch."""

    def __init__(self, run: dict, kind: str, committed: Acceptance | None):
        retry = "请重新观察或停止" if kind == "observe" else "请重试原事件或停止"
        super().__init__(503, "CONTROL_FAILED", f"故障冻结未解除，{retry}", run)
        self.committed = committed


def _validate(command: dict, run_id: str | None) -> str:
    if not isinstance(command, dict):
        raise CoordinatorError(422, "INVALID_INPUT", "控制事件必须是对象")
    if run_id is None:
        kind = "create"
        fields = {"client_event_id", "goal_text", "policy", "fixture_id"}
        if "head_id" in command or "source_run_id" in command:
            fields.update(("source_run_id", "head_id"))
    else:
        kind = command.get("kind")
        if not isinstance(kind, str) or kind not in _FIELDS:
            raise CoordinatorError(422, "INVALID_INPUT", "未知命令", {"run_id": run_id})
        fields = {"client_event_id", "kind"} | _FIELDS[kind]
    seq = command.get("observed_seq", 0)
    if (
        set(command) - ({"observed_seq"} if run_id is not None else set()) != fields
        or type(seq) is not int
        or seq < 0
        or any(
            not isinstance(command[k], str) or not command[k].strip() for k in fields
        )
    ):
        raise CoordinatorError(
            422, "INVALID_INPUT", "控制事件字段有误", {"run_id": run_id}
        )
    return kind


def observation(value: dict | None) -> dict:
    if value is None:
        return {
            "notes_etag": "0",
            "user_notes": {},
            "resource_versions": {},
            "focus": None,
        }
    if not isinstance(value, dict) or not isinstance(
        value.get("resource_versions", {}), dict
    ):
        raise CoordinatorError(422, "INVALID_OBSERVATION", "资源快照无效")
    result = {**observation(None), **value}
    if (
        not isinstance(result["notes_etag"], str)
        or not result["notes_etag"]
        or not isinstance(result["user_notes"], dict)
        or any(
            not isinstance(v, str) or not v
            for v in result["resource_versions"].values()
        )
    ):
        raise CoordinatorError(422, "INVALID_OBSERVATION", "资源版本或备注无效")
    return result


def _transition(
    j: Journal, run: dict, kind: str, command: dict, observed: dict | None
) -> str:
    status = run["status"]
    if status in TERMINAL:
        action = "从已发布版本新建任务" if run["head_id"] else "用完整目标新建任务"
        raise CoordinatorError(409, "TERMINAL", f"任务已终结，请{action}", run)
    if kind == "stop":
        return "STOPPED"
    if kind in ("pause", "takeover"):
        return "PAUSED"
    if kind == "resume":
        if status not in ("PAUSED", "WAITING_USER"):
            raise CoordinatorError(
                409, "STATE_CHANGED", "只能恢复暂停或等待中的任务", run
            )
        if conflicts.pending(j, run) or effects.pending(j, run):
            raise CoordinatorError(409, "UNRESOLVED", "尚有冲突未裁决", run)
        if (
            not isinstance(observed, dict)
            or not {"notes_etag", "user_notes", "focus", "resource_versions"}
            <= observed.keys()
        ):
            raise CoordinatorError(
                409,
                "OBSERVATION_REQUIRED",
                "恢复前必须重新观察焦点、备注及资源版本",
                run,
            )
        j.update(run, observation=observation(observed))
        return "REPLANNING"
    if kind == "resolve":
        conflicts.resolve(j, run, command, observed)
        return status
    if observed is not None:
        j.update(run, observation=observation(observed))
        conflicts.invalidate(j, run, run["observation"]["resource_versions"])
    return status if status in ("PAUSED", "WAITING_USER") else "REPLANNING"


def _prior(j: Journal, run_id: str | None, key: str, payload_hash: str) -> dict | None:
    if run_id is None:
        prior = j.db.execute(
            "SELECT * FROM commands WHERE kind='create' AND client_event_id=?", (key,)
        ).fetchone()
    else:
        prior = j.db.execute(
            "SELECT * FROM commands WHERE run_id=? AND client_event_id=?", (run_id, key)
        ).fetchone()
    if prior:
        if prior["payload_hash"] != payload_hash:
            raise CoordinatorError(
                409,
                "IDEMPOTENCY_CONFLICT",
                "命令 ID 已用于不同内容",
                j.run(prior["run_id"]),
            )
        return json.loads(prior["receipt"])
    return None


def receipt(j: Journal, run_id: str | None, command: dict) -> dict | None:
    """Read committed receipts even when no service is available to observe."""
    _validate(command, run_id)
    with j.gate(control=True):
        return _prior(j, run_id, command["client_event_id"], digest(command))


class Creation:
    """Check source files off the event loop before synchronous registration."""

    def __init__(self, j: Journal, command: dict):
        _validate(command, None)
        self._j, self._command = j, dict(command)
        self.source_goal_hash = None
        if "head_id" in command and receipt(j, None, command) is None:
            _, self.source_goal_hash = publication.verified(
                j, command["source_run_id"], command["head_id"]
            )

    def register(
        self, *, observation: dict | None, attachment: Attachment | None
    ) -> dict:
        return accept(
            self._j, None, self._command, observation, attachment=attachment
        ).receipt


def _accept(
    j: Journal,
    run_id: str | None,
    command: dict,
    kind: str,
    payload_hash: str,
    observed: dict | None,
    t_in: int,
    attachment: Attachment | None,
) -> dict:
    key = command["client_event_id"]
    creation_fields = {}
    if run_id is None:
        if "head_id" in command:
            creation_fields["source"], notes = publication.restart(j, command)
            observed = {**observation(observed), **notes}
        run_id = uid()
        j.db.execute(
            """INSERT INTO runs
            (run_id,status,epoch,accepted_rev,observation,policy,fixture_id)
            VALUES(?,'REPLANNING',0,0,?,?,?)""",
            (
                run_id,
                encode(observation(observed)),
                command["policy"],
                command["fixture_id"],
            ),
        )
        if attachment is not None:
            marker = j.db.execute(
                "INSERT INTO pending_attachments VALUES(?,?,?)",
                (run_id, *attachment),
            )
            if marker.rowcount != 1:
                raise sqlite3.IntegrityError("missing initial attachment")
    run = j.run(run_id)
    if run_id in j.faults and j.faults[run_id] != payload_hash and kind != "stop":
        raise CoordinatorError(
            503, "CONTROL_FAILED", "控制记录失败，请重试原事件或停止", run
        )
    status = _transition(j, run, kind, command, observed)
    revision = run["accepted_rev"] + 1 if kind in ("create", "revise") else None
    j.update(
        run,
        epoch=run["epoch"] + 1,
        accepted_rev=revision or run["accepted_rev"],
        freeze_reason=kind,
        status=status,
    )
    accepted = j.clock()
    event = j.emit(
        run,
        "control.accepted",
        client_event_id=key,
        kind=kind,
        accepted_rev=run["accepted_rev"],
        applied_rev=run["applied_rev"],
        status=status,
        freeze_reason=kind,
        t_in=t_in,
        t_accept=accepted,
        queue_ms=(accepted - t_in) / 1e6,
        **creation_fields,
    )
    receipt = {
        k: run[k]
        for k in (
            "run_id",
            "status",
            "epoch",
            "accepted_rev",
            "applied_rev",
            "plan_version",
        )
    }
    receipt.update(dispatch_frozen=True, client_event_id=key, accepted_seq=event["seq"])
    j.db.execute(
        "INSERT INTO commands VALUES(?,?,?,?,?,?,?,?)",
        (
            run_id,
            key,
            kind,
            payload_hash,
            event["seq"],
            revision,
            encode(command),
            encode(receipt),
        ),
    )
    if revision:
        j.db.execute(
            "INSERT INTO revisions VALUES(?,?,?,?)",
            (
                run_id,
                revision,
                key,
                command["goal_text" if kind == "create" else "text"],
            ),
        )
    if status == "STOPPED":
        effects.record_residuals(j, run)
    j.checkpoint("control.before_commit")
    # Timestamp as close to COMMIT as possible. A second clock sample on
    # return from submit bounds fsync latency without changing the receipt.
    final_sample = j.clock()
    if run["seq"] > event["seq"]:
        j.db.execute(
            "UPDATE events SET mono_ns=? WHERE run_id=? AND seq>?",
            (final_sample, run_id, event["seq"]),
        )
    event.update(t_accept=final_sample, queue_ms=(final_sample - t_in) / 1e6)
    j.db.execute(
        """UPDATE events SET mono_ns=?,
        payload=json_set(payload,'$.t_accept',?,'$.queue_ms',?) WHERE run_id=? AND seq=?""",
        (final_sample, final_sample, event["queue_ms"], run_id, event["seq"]),
    )
    return receipt


def _fault_marker(
    j: Journal, run_id: str, fingerprint: str, *, clear: bool = False
) -> None:
    # A failed transaction cannot reliably persist its own interlock in SQLite.
    path = j.root / f".frozen-{run_id}-{fingerprint}"
    if clear:
        path.unlink(missing_ok=True)
    else:
        path.touch()
    fd = os.open(j.root, os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


@dataclass
class _ControlWrite:
    # Set only after the authority check has conclusively rejected an observation.
    denied_at_seq: int | None = None
    registered: dict | None = None
    upper_ns: int | None = None
    released: bool = False


@contextmanager
def _control_transaction(
    j: Journal, run_id: str | None, kind: str, fingerprint: str
) -> Iterator[_ControlWrite]:
    """Latch a failed control before releasing the gate. Clear only after commit."""
    write = _ControlWrite()
    with j.gate(control=True):
        try:
            with j.transaction():
                yield write
        except (sqlite3.Error, OSError) as exc:
            if write.denied_at_seq is not None:
                # Only an audit record was rolled back. Never replay rejected input.
                raise CoordinatorError(
                    503,
                    "AUDIT_FAILED",
                    "已拒绝过期观察，但拒绝日志写入失败",
                    {"run_id": run_id, "seq": write.denied_at_seq},
                ) from exc
            context = {"run_id": run_id}
            if run_id and re.fullmatch(r"[0-9a-f]{32}", run_id):
                j.faults.setdefault(run_id, fingerprint)
                with suppress(OSError):
                    _fault_marker(j, run_id, j.faults[run_id])
                with suppress(sqlite3.Error, CoordinatorError):
                    context = j.run(run_id)
            message = (
                "资源观察记录失败，请重新读取运行和资源快照"
                if kind == "observe"
                else "控制记录失败，请重试原事件"
            )
            raise CoordinatorError(503, "CONTROL_FAILED", message, context) from exc
        if write.registered is not None:
            write.upper_ns = j.clock()
        if run_id in j.faults and (
            j.faults[run_id] == fingerprint
            or kind == "stop"
            or (kind == "observe" and j.faults[run_id].startswith("observe."))
        ):
            try:
                _fault_marker(j, run_id, j.faults[run_id], clear=True)
            except OSError as exc:
                # unlink may have succeeded before the directory fsync failed.
                with suppress(OSError):
                    _fault_marker(j, run_id, j.faults[run_id])
                context = {"run_id": run_id}
                with suppress(sqlite3.Error, CoordinatorError):
                    context = j.run(run_id)
                committed = (
                    Acceptance(write.registered, write.upper_ns, False)
                    if write.registered is not None
                    else None
                )
                raise ControlReleaseError(context, kind, committed) from exc
            del j.faults[run_id]
            write.released = True


def accept(
    j: Journal,
    run_id: str | None,
    command: dict,
    observed: dict | None,
    *,
    attachment: Attachment | None = None,
) -> Acceptance:
    t_in = j.clock()
    kind = _validate(command, run_id)
    command = dict(command)
    payload_hash = digest(command)
    with _control_transaction(j, run_id, kind, payload_hash) as write:
        prior = _prior(j, run_id, command["client_event_id"], payload_hash)
        result = prior or _accept(
            j, run_id, command, kind, payload_hash, observed, t_in, attachment
        )
        if prior is None:
            write.registered = result
    return Acceptance(result, write.upper_ns, write.released)


def recover(j: Journal) -> None:
    j.faults = {
        p.name.split("-")[1]: p.name.split("-")[2] for p in j.root.glob(".frozen-*-*")
    }
    # A previous process cannot finish an in-flight lookup. Its committed
    # reconcile.started event still consumes one check from the inbox budget.
    with j.transaction():
        j.db.execute("UPDATE operations SET token=NULL WHERE token IS NOT NULL")
    rows = j.db.execute("SELECT run_id,status FROM runs").fetchall()
    for row in rows:
        if row["status"] == "STOPPED":
            # The old local workers are gone, even if shutdown never recorded
            # their cancellation. External writes still require reconciliation.
            with j.transaction():
                run = j.run(row["run_id"])
                for attempt in actions.inflight(j, run):
                    if attempt["effect_class"] != "write":
                        actions.cancel(j, run, attempt["attempt_id"], "CANCELLED")
            continue
        if row["status"] in TERMINAL:
            continue
        with j.transaction():
            run = j.run(row["run_id"])
            mode = "REPLANNING" if run["status"] == "RUNNING" else run["status"]
            j.update(run, epoch=run["epoch"] + 1, status=mode, freeze_reason="RECOVERY")
            j.db.execute(
                """UPDATE operations SET state='UNKNOWN' WHERE run_id=? AND state='POSSIBLE'""",
                (run["run_id"],),
            )
            j.db.execute(
                """UPDATE attempts SET status='LOST' WHERE run_id=?
                AND effect_class!='write' AND status IN ('POSSIBLE','SENT','CANCELLING')""",
                (run["run_id"],),
            )
            j.emit(run, "run.recovered", status=mode, previous_status=row["status"])


def _current(j: Journal, run: dict, base: dict) -> bool:
    if (
        base.get("epoch") != run["epoch"]
        or base.get("plan_version") != run["plan_version"]
    ):
        return False
    if "action_id" in base:
        issued = j.db.execute(
            """SELECT p.envelope,p.consumed,a.status FROM permits p
               LEFT JOIN attempts a USING(action_id) WHERE p.action_id=?""",
            (base["action_id"],),
        ).fetchone()
        if (
            not issued
            or issued["envelope"] != encode(base)
            or base["previous_head"] != run["head_id"]
            or (base["deadline_ns"] is not None and j.clock() >= base["deadline_ns"])
        ):
            return False
        if issued["consumed"]:
            return issued["status"] == "SENT"
        return not actions.superseded(j, run, base, actions.inflight(j, run))
    return all(
        base.get(k) == run[k]
        for k in ("status", "accepted_rev", "applied_rev", "head_id")
    )


def fail(j: Journal, base: dict, reason: str) -> dict:
    run = j.run(base["run_id"])
    if (
        run["status"] not in ("REPLANNING", "RUNNING")
        or not _current(j, run, base)
        or run["run_id"] in j.faults
    ):
        return j.emit(run, "failure.denied", reason="STALE_CONTEXT", failure=reason)
    if not isinstance(reason, str) or not reason.strip():
        raise CoordinatorError(422, "INVALID_INPUT", "失败原因不能为空", run)
    j.update(run, status="FAILED", epoch=run["epoch"] + 1, freeze_reason=reason)
    event = j.emit(
        run,
        "run.failed",
        reason=reason,
        pending_writes=effects.pending(j, run),
        conflicts=conflicts.pending(j, run),
        action_id=base.get("action_id"),
        request_id=base.get("request_id"),
    )
    effects.record_residuals(j, run)
    return event


def observe(j: Journal, base: dict, value: dict) -> dict:
    updated = observation(value)
    fingerprint = "observe." + digest(updated)
    run_id = base["run_id"]
    with _control_transaction(j, run_id, "observe", fingerprint) as write:
        run = j.run(run_id)
        failure = j.faults.get(run_id)
        current = run["status"] not in TERMINAL and _current(j, run, base)
        if failure:
            if not failure.startswith("observe."):
                raise CoordinatorError(
                    503, "CONTROL_FAILED", "请先重试原命令或停止", run
                )
            if (
                not current
                or base.get("freeze_reason") != "CONTROL_FAILED"
                or not isinstance(value, dict)
                or not observation(None).keys() <= value.keys()
                or (failure != fingerprint and updated == run["observation"])
            ):
                raise CoordinatorError(
                    503, "CONTROL_FAILED", "请重新读取运行和完整资源快照或停止", run
                )
        elif not current:
            write.denied_at_seq = run["seq"]
            return j.emit(run, "observation.denied", reason="STALE_OBSERVATION")
        return _observe(j, run, updated, reconfirm=bool(failure))


def _observe(j: Journal, run: dict, updated: dict, *, reconfirm: bool) -> dict:
    changed = updated != run["observation"]
    if changed or reconfirm:
        mode = "REPLANNING" if run["status"] == "RUNNING" else run["status"]
        j.update(
            run,
            epoch=run["epoch"] + 1,
            status=mode,
            freeze_reason="RESOURCE_CHANGED",
            observation=updated,
        )
    conflicts.invalidate(j, run, updated["resource_versions"])
    return j.emit(
        run,
        "resource.observed",
        changed=changed,
        reconfirmed=reconfirm,
        focus=updated["focus"],
        resource_versions=updated["resource_versions"],
        notes_etag=updated["notes_etag"],
    )
