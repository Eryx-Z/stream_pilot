"""Permit issue, final authority check and synchronous transport boundary."""

import inspect
import json
from collections.abc import Callable
from dataclasses import asdict, dataclass

from streampilot.execution.operations import misrouted

from . import effects
from .journal import CoordinatorError, Journal, digest, encode, uid


def active(j: Journal, run: dict) -> bool:
    return (
        run["status"] == "RUNNING"
        and run["run_id"] not in j.faults
        and run["applied_rev"] == run["accepted_rev"]
    )


def inflight(j: Journal, run: dict) -> list[dict]:
    rows = j.db.execute(
        """SELECT a.*,p.envelope FROM attempts a JOIN permits p USING(action_id)
        WHERE a.run_id=? AND a.status IN ('POSSIBLE','SENT','CANCELLING') ORDER BY a.rowid""",
        (run["run_id"],),
    )
    return [
        {
            **json.loads(row["envelope"]),
            "attempt_id": row["attempt_id"],
            "status": row["status"],
            "verified_digest": row["verified_digest"],
        }
        for row in rows
    ]


def node(j: Journal, run: dict, node_id: str) -> dict | None:
    row = j.db.execute(
        "SELECT spec FROM nodes WHERE run_id=? AND plan_version=? AND node_id=?",
        (run["run_id"], run["plan_version"], node_id),
    ).fetchone()
    return json.loads(row[0]) if row else None


def bound(j: Journal, run: dict) -> dict:
    rows = j.db.execute(
        """SELECT b.node_id,a.*,t.generation FROM bindings b JOIN artifacts a USING(artifact_id)
        JOIN attempts t ON t.attempt_id=a.producer
        WHERE b.run_id=? AND b.plan_version=? AND t.status='COMPLETED' """,
        (run["run_id"], run["plan_version"]),
    )
    return {
        r["node_id"]: {
            "artifact_id": r["artifact_id"],
            "digest": r["digest"],
            "attempt_id": r["producer"],
            "generation": r["generation"],
            "value": json.loads(r["value"]),
            "source_ids": json.loads(r["source_ids"]),
        }
        for r in rows
    }


def inputs(j: Journal, run: dict) -> dict:
    """Use small digest rows for readiness. A write needs proof from this epoch."""
    key = run["run_id"], run["plan_version"]
    rows = j.db.execute(
        """SELECT b.node_id,a.digest FROM bindings b JOIN artifacts a USING(artifact_id)
        WHERE b.run_id=? AND b.plan_version=?""",
        key,
    )
    available = {row["node_id"]: {"digest": row["digest"]} for row in rows}
    writes = j.db.execute(
        """SELECT n.node_id,n.spec,o.spec AS original,o.body_hash
        FROM nodes n JOIN operations o ON n.run_id=o.run_id
        AND json_extract(n.spec,'$.operation.operation_id')=o.operation_id
        WHERE n.run_id=? AND n.plan_version=? AND n.effect_class='write'
        AND o.state='APPLIED' AND o.confirmed_epoch=?""",
        (*key, run["epoch"]),
    )
    for row in writes:
        if encode(json.loads(row["spec"])["operation"]) == row["original"]:
            available[row["node_id"]] = {"digest": row["body_hash"]}
    return available


def issue(
    j: Journal,
    run: dict,
    node_id: str,
    deadline_ns: int | None,
    *,
    dedicated: bool = False,
) -> dict:
    if deadline_ns is not None and (
        type(deadline_ns) is not int or not 0 <= deadline_ns < 2**63
    ):
        raise CoordinatorError(422, "INVALID_INPUT", "截止时间应为非负纳秒整数", run)
    n = node(j, run, node_id)
    if not active(j, run) or not n:
        raise CoordinatorError(409, "FROZEN", "当前计划未授权该动作", run)
    bindings = inputs(j, run)
    if not set(n["deps"]) <= bindings.keys():
        raise CoordinatorError(409, "NOT_READY", "上游结果尚未验证", run)
    permit = {
        "run_id": run["run_id"],
        "epoch": run["epoch"],
        "plan_version": run["plan_version"],
        "through_rev": run["applied_rev"],
        "previous_head": run["head_id"],
        "action_id": uid(),
        "node_id": node_id,
        "generation": n["generation"],
        "input_hash": n["input_hash"],
        "resource_versions": n["read_set"],
        "effect_class": n["effect_class"],
        "inputs": {dep: bindings[dep]["digest"] for dep in n["deps"]},
        "focus": run["observation"]["focus"],
        "notes_etag": run["observation"]["notes_etag"],
        "deadline_ns": deadline_ns,
    }
    if n["effect_class"] == "read":
        permit.update(resource=n["resource"], version=n["read_set"][n["resource"]])
        if n.get("background"):
            permit["background"] = True
    if n["effect_class"] == "write":
        if j.db.execute(
            """SELECT 1 FROM permits WHERE run_id=?
               AND json_extract(envelope,'$.dedicated')=1 LIMIT 1""",
            (run["run_id"],),
        ).fetchone():
            raise CoordinatorError(409, "WRITE_UNAVAILABLE", "此写入已绑定会话", run)
        if dedicated:
            permit["dedicated"] = True
        op = n["operation"]
        if "contract" in op:
            permit["retry_after"] = effects.retry_after(j, run, op)
        permit.update(
            operation=op,
            operation_id=op["operation_id"],
            expected_etag=op["expected_etag"],
            before_hash=digest(op["before"]),
            after_hash=digest(op["body"]),
        )
    j.db.execute(
        "INSERT INTO permits VALUES(?,?,?,?,?,0)",
        (
            permit["action_id"],
            run["run_id"],
            run["plan_version"],
            node_id,
            encode(permit),
        ),
    )
    j.emit(
        run,
        "action.ready",
        permit=permit,
        node_id=node_id,
        action_id=permit["action_id"],
    )
    return permit


def deny_reason(j: Journal, run: dict, permit: dict) -> str | None:
    row = j.db.execute(
        "SELECT envelope,consumed FROM permits WHERE action_id=?",
        (permit.get("action_id"),),
    ).fetchone()
    if row is None or row["envelope"] != encode(permit):
        return "INVALID_PERMIT"
    if permit["epoch"] != run["epoch"]:
        return "STALE_EPOCH"
    if (
        permit["plan_version"] != run["plan_version"]
        or permit["through_rev"] != run["applied_rev"]
    ):
        return "STALE_PLAN"
    if permit["previous_head"] != run["head_id"]:
        return "HEAD_CONFLICT"
    if not active(j, run):
        return "STATE_CHANGED"
    if row["consumed"]:
        return "CONSUMED"
    if permit["deadline_ns"] is not None and j.clock() >= permit["deadline_ns"]:
        return "EXPIRED"
    if (
        permit["focus"] != run["observation"]["focus"]
        or permit["notes_etag"] != run["observation"]["notes_etag"]
    ):
        return "RESOURCE_CHANGED"
    bindings = inputs(j, run)
    if any(
        bindings.get(dep, {}).get("digest") != v for dep, v in permit["inputs"].items()
    ):
        return "INPUT_CHANGED"
    return None


def consume(j: Journal, permit: dict) -> None:
    j.db.execute(
        "UPDATE permits SET consumed=1 WHERE action_id=?", (permit["action_id"],)
    )


def evidence(envelope: dict) -> dict:
    fields = (
        "node_id",
        "generation",
        "attempt_id",
        "action_id",
        "input_hash",
        "resource_versions",
        "effect_class",
        "resource",
        "version",
        "background",
        "operation_id",
        "before_hash",
        "after_hash",
        "expected_etag",
    )
    return dict(
        permit_epoch=envelope["epoch"],
        permit_plan_version=envelope["plan_version"],
        **{k: envelope[k] for k in fields if k in envelope},
    )


def superseded(j: Journal, run: dict, permit: dict, current: list[dict]) -> str | None:
    """Another attempt owns this exact input, or the result is already bound."""
    if permit["node_id"] in inputs(j, run):
        return "ALREADY_BOUND"
    if any(
        all(
            a[k] == permit[k]
            for k in (
                "node_id",
                "generation",
                "input_hash",
                "resource_versions",
                "inputs",
            )
        )
        for a in current
    ):
        return "IN_FLIGHT"
    return None


def _reserve(j: Journal, run: dict, permit: dict) -> str | None:
    if reason := deny_reason(j, run, permit):
        return reason
    if permit["effect_class"] == "write":
        return effects.deny_reason(j, run, permit)
    if permit["effect_class"] not in ("read", "compute"):
        return "WRONG_EFFECT"
    if (
        permit.get("background")
        and j.db.execute(
            "SELECT 1 FROM attempts WHERE run_id=? AND node_id=? AND generation=?",
            (run["run_id"], permit["node_id"], permit["generation"]),
        ).fetchone()
    ):
        return "ALREADY_SENT"
    current = inflight(j, run)
    if reason := superseded(j, run, permit, current):
        return reason
    if (
        permit["effect_class"] == "read"
        and sum(a["effect_class"] == "read" for a in current) >= 3
    ):
        return "READ_LIMIT"
    return None


class ReadExpired(Exception):
    """The local source refused a read before accepting any transmission."""


def dispatch(
    j: Journal,
    permit: dict,
    handoff: Callable[[dict], object],
    *,
    reservation_expired: bool = False,
) -> dict:
    """Keep the serial gate, but release SQLite before crossing the external boundary."""
    permit = json.loads(encode(permit))
    with j.gate():
        with j.transaction():
            run = j.run(permit["run_id"])
            reason = _reserve(j, run, permit)
            if (
                not reason
                and permit["effect_class"] == "write"
                and misrouted(handoff, permit["operation"])
            ):
                reason = "SERVICE_MISMATCH"
            if not reason and reservation_expired and permit["effect_class"] == "read":
                reason = "EXPIRED"
            if reason:
                refusal = {}
                if reason == "EXPIRED" and permit.get("effect_class") == "read":
                    refusal["effect_class"] = "read"
                return j.emit(
                    run,
                    "dispatch.denied",
                    reason=reason,
                    action_id=permit.get("action_id"),
                    node_id=permit.get("node_id"),
                    permit_epoch=permit.get("epoch"),
                    **refusal,
                )
            if inspect.iscoroutinefunction(handoff):
                raise CoordinatorError(422, "ASYNC_HANDOFF", "交付动作必须同步", run)
            attempt = uid()
            consume(j, permit)
            j.db.execute(
                """INSERT INTO attempts
                (attempt_id,action_id,run_id,plan_version,node_id,generation,epoch,status,deadline,effect_class)
                VALUES(?,?,?,?,?,?,?,'POSSIBLE',?,?)""",
                (
                    attempt,
                    permit["action_id"],
                    run["run_id"],
                    run["plan_version"],
                    permit["node_id"],
                    permit["generation"],
                    permit["epoch"],
                    permit["deadline_ns"],
                    permit["effect_class"],
                ),
            )
            envelope = {**permit, "attempt_id": attempt, "dispatch_seq": run["seq"] + 2}
            if permit["effect_class"] == "write":
                effects.prepare(j, run, envelope)
            j.emit(run, "dispatch.prepared", **evidence(envelope))
        try:
            delivery = json.loads(encode(envelope))
            j.checkpoint("dispatch.before_handoff")
            expired = (
                permit["deadline_ns"] is not None and j.clock() >= permit["deadline_ns"]
            ) or (
                permit["effect_class"] == "write"
                and effects.expired(permit["operation"])
            )
            if not expired:
                try:
                    returned = handoff(delivery)
                except ReadExpired:
                    if permit["effect_class"] != "read":
                        raise
                    expired = True
            if expired:
                with j.transaction():
                    j.db.execute(
                        "UPDATE attempts SET status='EXPIRED' WHERE attempt_id=?",
                        (attempt,),
                    )
                    if permit["effect_class"] == "write":
                        effects.expire(j, run, envelope)
                    return j.emit(
                        run, "dispatch.denied", reason="EXPIRED", **evidence(envelope)
                    )
            if inspect.isawaitable(returned):
                if inspect.iscoroutine(returned):
                    returned.close()
                raise TypeError("交付动作必须同步")
            j.checkpoint("dispatch.after_handoff")
        except Exception as exc:
            with j.transaction():
                j.emit(
                    run,
                    "dispatch.uncertain",
                    reason=type(exc).__name__,
                    **evidence(envelope),
                )
            raise
        with j.transaction():
            j.db.execute(
                "UPDATE attempts SET status='SENT' WHERE attempt_id=?", (attempt,)
            )
            event = {
                "read": "tool.sent",
                "compute": "node.started",
                "write": "write.sent",
            }[permit["effect_class"]]
            return j.emit(
                run, event, dispatch_seq=envelope["dispatch_seq"], **evidence(envelope)
            )


def lookup(j: Journal, run: dict, attempt_id: str) -> tuple[dict, dict]:
    row = j.db.execute(
        """SELECT a.*,p.envelope FROM attempts a JOIN permits p USING(action_id)
        WHERE a.run_id=? AND a.attempt_id=?""",
        (run["run_id"], attempt_id),
    ).fetchone()
    if not row:
        raise CoordinatorError(404, "UNKNOWN_ATTEMPT", "尝试不存在", run)
    return dict(row), {**json.loads(row["envelope"]), "attempt_id": attempt_id}


@dataclass(frozen=True)
class ReadTimeout:
    reason: str
    transport_phase: str
    started_ns: int
    returned_ns: int | None
    completed_ns: int
    returned_after_cancel: bool
    timer_started_ns: int | None = None
    timer_deadline_ns: int | None = None
    timer_observed_ns: int | None = None


def cancel(
    j: Journal,
    run: dict,
    attempt_id: str,
    status: str,
    timeout: ReadTimeout | None = None,
) -> dict:
    attempt, envelope = lookup(j, run, attempt_id)
    if attempt["effect_class"] == "write" or attempt["status"] not in (
        "POSSIBLE",
        "SENT",
        "CANCELLING",
    ):
        raise CoordinatorError(409, "STATE_CHANGED", "只能取消在途读取或计算", run)
    if timeout is not None and (
        attempt["effect_class"] != "read"
        or type(timeout) is not ReadTimeout
        or status
        != ("CANCELLED" if timeout.transport_phase == "delivery" else "TIMED_OUT")
        or timeout.reason not in {"READ_TIMEOUT", "RUN_TIMEOUT"}
        or timeout.transport_phase
        not in {"dispatch", "worker", "tool.sent", "pending", "returned", "delivery"}
        or (timeout.transport_phase == "delivery" and timeout.reason != "RUN_TIMEOUT")
        or (timeout.returned_after_cancel and timeout.transport_phase != "returned")
        or (timeout.returned_ns is not None)
        != (timeout.transport_phase in {"returned", "delivery"})
        or (timeout.returned_ns is not None) != bool(attempt["verified_digest"])
    ):
        raise CoordinatorError(422, "INVALID_INPUT", "读取超时证明与实际尝试不符", run)
    j.db.execute(
        "UPDATE attempts SET status=? WHERE attempt_id=?", (status, attempt_id)
    )
    name = {
        "CANCELLING": "cancel.requested",
        "CANCELLED": "cancel.completed",
        "TIMED_OUT": "attempt.timed_out",
    }
    fields = (
        {
            k: v
            for k, v in asdict(timeout).items()
            if not k.startswith("timer_") or v is not None
        }
        if timeout is not None
        else {}
    )
    return j.emit(run, name[status], **evidence(envelope), **fields)
