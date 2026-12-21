"""Immutable results and generation-aware bindings to the current plan."""

import json

from . import actions, conflicts
from .journal import CoordinatorError, Journal, digest, encode, uid


def _conflict(j: Journal, run: dict, attempt: dict, fingerprint: str) -> None:
    previous = attempt["result_digest"] or attempt["verified_digest"]
    j.db.execute(
        "UPDATE attempts SET status='CONFLICT' WHERE attempt_id=?",
        (attempt["attempt_id"],),
    )
    conflicts.block(
        j,
        run,
        "RESULT_CONFLICT",
        attempt["attempt_id"],
        fingerprint,
        before=previous,
        current=fingerprint,
        proposed=None,
    )


def verified(j: Journal, run: dict, attempt_id: str, result: object) -> dict:
    attempt, envelope = actions.lookup(j, run, attempt_id)
    if attempt["effect_class"] != "read":
        raise CoordinatorError(409, "WRONG_EFFECT", "只能校验实际发出的读取", run)
    fingerprint = digest(result)
    if attempt["verified_digest"] == fingerprint:
        return json.loads(attempt["verification"])
    if attempt["verified_digest"] or (
        attempt["result_digest"] and attempt["result_digest"] != fingerprint
    ):
        _conflict(j, run, attempt, fingerprint)
        return j.emit(
            run,
            "verification.rejected",
            reason="RESULT_CONFLICT",
            **actions.evidence(envelope),
        )
    event = j.emit(
        run, "tool.verified", artifact_digest=fingerprint, **actions.evidence(envelope)
    )
    j.db.execute(
        "UPDATE attempts SET verified_digest=?,verification=? WHERE attempt_id=?",
        (fingerprint, encode(event), attempt_id),
    )
    return event


def matches(n: dict | None, envelope: dict, current: dict) -> bool:
    """Check generation, resource versions and the evidence for each dependency."""
    if not n or n["effect_class"] not in ("read", "compute"):
        return False
    if any(
        n[k] != envelope[k]
        for k in ("node_id", "generation", "input_hash", "effect_class")
    ):
        return False
    if n["effect_class"] == "read" and n["resource"] != envelope["resource"]:
        return False
    return (
        n["read_set"] == envelope["resource_versions"]
        and set(n["deps"]) == envelope["inputs"].keys()
        and all(
            current.get(dep, {}).get("digest") == v
            for dep, v in envelope["inputs"].items()
        )
    )


def _bind(j: Journal, run: dict, node_id: str, artifact_id: str) -> None:
    j.db.execute(
        "INSERT INTO bindings VALUES(?,?,?,?)",
        (run["run_id"], run["plan_version"], node_id, artifact_id),
    )


def sources(j: Journal, run: dict) -> dict:
    rows = j.db.execute(
        """SELECT a.source_ids FROM bindings b JOIN artifacts a USING(artifact_id)
        WHERE b.run_id=? AND b.plan_version=?""",
        (run["run_id"], run["plan_version"]),
    )
    return {k: v for r in rows for k, v in json.loads(r[0]).items()}


def _decision(j: Journal, run: dict, fields: dict, reason: str | None) -> dict:
    decision = "quarantined" if reason else "adopted"
    prefix = "result" if fields["effect_class"] == "read" else "node"
    return j.emit(
        run,
        f"{prefix}.{decision}",
        decision=decision,
        reason=reason or "MATCH",
        adopted_into=None if reason else run["plan_version"],
        adopted_from_attempt=None if reason else fields["attempt_id"],
        **fields,
    )


def complete(
    j: Journal,
    run: dict,
    attempt_id: str,
    result: object,
    delivery_expired: bool = False,
) -> dict:
    attempt, envelope = actions.lookup(j, run, attempt_id)
    if attempt["effect_class"] == "write":
        raise CoordinatorError(409, "WRONG_EFFECT", "外部写入须回查回执", run)
    fingerprint = digest(result)
    prior = j.db.execute(
        "SELECT decision FROM completions WHERE attempt_id=? AND result_digest=?",
        (attempt_id, fingerprint),
    ).fetchone()
    if prior:
        return json.loads(prior[0])
    completion = uid()
    fields = dict(
        **actions.evidence(envelope),
        completion_id=completion,
        producer_attempt=attempt_id,
        received_seq=run["seq"] + 1,
        artifact_digest=fingerprint,
    )
    received = j.emit(run, "result.received", **fields)
    reason = None
    if attempt["result_digest"] or (
        attempt["verified_digest"] and attempt["verified_digest"] != fingerprint
    ):
        _conflict(j, run, attempt, fingerprint)
        reason = "RESULT_CONFLICT"
    else:
        n = actions.node(j, run, attempt["node_id"])
        current = actions.inputs(j, run)
        if attempt["status"] not in ("SENT", "CANCELLING"):
            reason = "INACTIVE_ATTEMPT"
        elif attempt["effect_class"] == "read" and not attempt["verified_digest"]:
            reason = "UNVERIFIED"
        elif envelope["deadline_ns"] is not None and (
            delivery_expired or received["mono_ns"] >= envelope["deadline_ns"]
        ):
            # Record the result without making an expired read or computation reusable.
            reason = "RUN_TIMEOUT"
        elif envelope.get("background") or (n and n.get("background")):
            reason = "EXPORT_FILTERED"
        elif not actions.active(j, run):
            reason = "STATE_CHANGED"
        elif not matches(n, envelope, current):
            reason = "STALE_INPUT"
        elif attempt["node_id"] in current:
            reason = "ALREADY_BOUND"
        # Only verified callbacks delivered while frozen may be reconsidered.
        status = "COMPLETED" if reason in (None, "STATE_CHANGED") else "REJECTED"
        j.db.execute(
            """UPDATE attempts SET status=?,completion_id=?,result_digest=?
            WHERE attempt_id=?""",
            (status, completion, fingerprint, attempt_id),
        )
        artifact_id = uid()
        source_ids = (
            {envelope["resource"]: envelope["version"]}
            if "resource" in envelope
            else {}
        )
        j.db.execute(
            "INSERT INTO artifacts VALUES(?,?,?,?,?,?,?,?,?)",
            (
                artifact_id,
                run["run_id"],
                fingerprint,
                encode(source_ids),
                attempt_id,
                encode(envelope["inputs"]),
                1,
                "QUARANTINED" if reason else "BOUND",
                encode(result),
            ),
        )
        if not reason:
            _bind(j, run, attempt["node_id"], artifact_id)
    outcome = _decision(j, run, fields, reason)
    if not reason and attempt["effect_class"] == "read":
        j.emit(run, "sources.active", sources=sources(j, run))
    j.db.execute(
        "INSERT INTO completions VALUES(?,?,?)",
        (attempt_id, fingerprint, encode(outcome)),
    )
    return outcome


def rebind(
    j: Journal, run: dict, nodes: list[dict], *, reads_only: bool = False
) -> None:
    """Recheck persisted proofs in DAG order. Never relabel a cache hit as a callback."""
    current = {}
    for n in nodes:
        if n["effect_class"] not in ("read", "compute"):
            continue
        if reads_only and n["effect_class"] == "compute":
            continue
        candidates = j.db.execute(
            """SELECT a.*,p.envelope,t.attempt_id,c.decision,
            EXISTS(SELECT 1 FROM bindings b WHERE b.artifact_id=a.artifact_id) AS reused
            FROM attempts t JOIN permits p USING(action_id)
            JOIN artifacts a ON a.producer=t.attempt_id
            JOIN completions c ON c.attempt_id=t.attempt_id AND c.result_digest=a.digest
            WHERE t.run_id=? AND t.node_id=? AND t.status='COMPLETED'
            AND (t.effect_class='compute' OR t.verified_digest=a.digest)
            ORDER BY t.rowid DESC""",
            (run["run_id"], n["node_id"]),
        )
        for item in candidates:
            envelope = json.loads(item["envelope"])
            if not matches(n, envelope, current):
                continue
            if digest(json.loads(item["value"])) != item["digest"]:
                continue
            _bind(j, run, n["node_id"], item["artifact_id"])
            current[n["node_id"]] = {"digest": item["digest"]}
            if item["reused"]:
                j.emit(
                    run,
                    "artifact.reused",
                    node_id=n["node_id"],
                    generation=n["generation"],
                    artifact_id=item["artifact_id"],
                    artifact_digest=item["digest"],
                )
            else:
                first = json.loads(item["decision"])
                _decision(
                    j,
                    run,
                    dict(
                        **actions.evidence(
                            {**envelope, "attempt_id": item["attempt_id"]}
                        ),
                        producer_attempt=item["attempt_id"],
                        completion_id=first["completion_id"],
                        received_seq=first["received_seq"],
                        artifact_digest=item["digest"],
                    ),
                    None,
                )
            break
    j.emit(run, "sources.active", sources=sources(j, run))


def reads_changed(reads: tuple[str, ...], changes: tuple[str, ...]) -> bool:
    """Compare canonical JSON pointers by segments, including the root pointer."""

    def segments(path):
        if not path:
            return ()
        if not path.startswith("/"):
            raise ValueError("expected an absolute selector")
        return tuple(path[1:].split("/"))

    paths = [segments(path) for path in reads]
    for change in changes:
        edited = segments(change)
        for read in paths:
            length = min(len(edited), len(read))
            if read[:length] == edited[:length]:
                return True
    return False
