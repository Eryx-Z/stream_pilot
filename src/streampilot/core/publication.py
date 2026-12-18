"""Verification certificates, immutable snapshots and conditional head changes."""

import json
from collections.abc import Callable
from contextlib import AbstractContextManager
from pathlib import Path

from streampilot.execution import store

from . import actions, effects, results
from .journal import TERMINAL, CoordinatorError, Journal, digest, encode, uid


def root(j: Journal, run_id: str) -> Path:
    return j.root / "artifacts" / run_id


def _goal_hash(j: Journal, run: dict) -> str:
    return j.db.execute(
        "SELECT goal_hash FROM plans WHERE run_id=? AND plan_version=?",
        (run["run_id"], run["plan_version"]),
    ).fetchone()[0]


def _manifest(provenance: dict, versions: dict) -> bool:
    if not isinstance(provenance, dict) or not isinstance(
        provenance.get("sources"), dict
    ):
        return False
    if (
        set(provenance) != {"sources", "members", "reasons"}
        or not isinstance(provenance["members"], list)
        or not isinstance(provenance["reasons"], dict)
    ):
        return False
    used = set()
    for sources in provenance["sources"].values():
        if not isinstance(sources, dict) or any(
            versions.get(k) != v for k, v in sources.items()
        ):
            return False
        used.update(sources)
    return used == versions.keys()


def stage(
    j: Journal,
    permit: dict,
    content: bytes,
    provenance: dict,
    verify: Callable[[bytes], bool],
) -> dict:
    permit, provenance = json.loads(encode((permit, provenance)))
    run_id = permit["run_id"]
    with j.gate():
        run = j.run(run_id)
        reason = actions.deny_reason(j, run, permit)
        if reason or permit["effect_class"] != "publish":
            raise CoordinatorError(409, reason or "WRONG_EFFECT", "无有效发布许可", run)
        missing = j.db.execute(
            """SELECT 1 FROM nodes n LEFT JOIN bindings b
            USING(run_id,plan_version,node_id) WHERE n.run_id=? AND n.plan_version=?
            AND n.effect_class='read' AND json_extract(n.spec,'$.background') IS NOT 1
            AND b.artifact_id IS NULL LIMIT 1""",
            (run_id, run["plan_version"]),
        ).fetchone()
        if missing:
            raise CoordinatorError(409, "MISSING_READ", "计划中的来源尚未验证", run)
        versions = results.sources(j, run)
        goal_hash = _goal_hash(j, run)
    # Rendering, fsync and readback verification must never block control ingress.
    folder = root(j, run_id)
    checksum = store.put(folder, content)
    if (
        not _manifest(provenance, versions)
        or verify(store.read(folder, checksum)) is not True
    ):
        raise CoordinatorError(
            409, "VERIFICATION_FAILED", "草稿内容或来源校验失败", run
        )
    proof = {
        "artifact_id": uid(),
        "action_id": permit["action_id"],
        "sha256": checksum,
        "goal_hash": goal_hash,
        "read_versions": versions,
        "notes_etag": permit["notes_etag"],
        "inputs": permit["inputs"],
        "provenance": provenance,
    }
    with j.gate(), j.transaction():
        run = j.run(run_id)
        j.db.execute(
            "INSERT INTO artifacts VALUES(?,?,?,?,NULL,?,1,'PRIVATE',?)",
            (
                proof["artifact_id"],
                run_id,
                checksum,
                encode(versions),
                encode(permit["inputs"]),
                encode(proof),
            ),
        )
        j.emit(
            run,
            "publication.staged",
            artifact_id=proof["artifact_id"],
            sha256=checksum,
            **actions.evidence(permit),
        )
    j.checkpoint("publication.staged")
    return proof


def _check(
    j: Journal, run: dict, permit: dict, proof: dict, valid_file: bool
) -> str | None:
    if reason := actions.deny_reason(j, run, permit):
        return reason
    if permit["effect_class"] != "publish":
        return "WRONG_EFFECT"
    row = j.db.execute(
        """SELECT value FROM artifacts WHERE run_id=? AND artifact_id=?
        AND disposition='PRIVATE'""",
        (run["run_id"], proof.get("artifact_id")),
    ).fetchone()
    if not row or row[0] != encode(proof) or proof["action_id"] != permit["action_id"]:
        return "INVALID_PROOF"
    if effects.outstanding(j, run):
        return "PENDING_WRITE"
    if not valid_file:
        return "DIGEST_MISMATCH"
    if (
        proof["goal_hash"] != _goal_hash(j, run)
        or proof["notes_etag"] != run["observation"]["notes_etag"]
        or proof["read_versions"] != results.sources(j, run)
        or proof["inputs"] != permit["inputs"]
    ):
        return "RESOURCE_CHANGED"
    return None


def publish(
    j: Journal,
    permit: dict,
    draft: dict,
    final: bool,
    environment: AbstractContextManager,
) -> dict:
    permit, draft = json.loads(encode((permit, draft)))
    run_id = permit["run_id"]
    with j.gate():
        j.run(run_id)
    try:
        store.read(root(j, run_id), draft.get("sha256"))
        valid_file = True
    except (ValueError, OSError):
        valid_file = False
    # Never hold the environment lock while accessing the content or checking its digest.
    with environment, j.gate(), j.transaction():
        run = j.run(run_id)
        if reason := _check(j, run, permit, draft, valid_file):
            return j.emit(
                run,
                "publication.denied",
                reason=reason,
                action_id=permit.get("action_id"),
                permit_epoch=permit.get("epoch"),
                artifact_id=draft.get("artifact_id"),
            )
        head = uid()
        previous = run["head_id"]
        status = "SUCCEEDED" if final else "RUNNING"
        changed = j.db.execute(
            """UPDATE runs SET head_id=?,status=?
            WHERE run_id=? AND status='RUNNING' AND epoch=? AND accepted_rev=applied_rev
            AND applied_rev=? AND plan_version=? AND head_id IS ?""",
            (
                head,
                status,
                run_id,
                permit["epoch"],
                permit["through_rev"],
                permit["plan_version"],
                permit["previous_head"],
            ),
        )
        if changed.rowcount != 1:
            return j.emit(
                run,
                "publication.denied",
                reason="HEAD_CONFLICT",
                action_id=permit["action_id"],
                permit_epoch=permit["epoch"],
                artifact_id=draft["artifact_id"],
            )
        actions.consume(j, permit)
        run.update(status=status, head_id=head)
        event = j.emit(
            run,
            "publication",
            head_id=head,
            previous_head=previous,
            through_rev=permit["through_rev"],
            artifact_id=draft["artifact_id"],
            sha256=draft["sha256"],
            final=final,
            **actions.evidence(permit),
        )
        j.db.execute(
            "INSERT INTO publications VALUES(?,?,?,?,?,?,?,?)",
            (
                run_id,
                head,
                previous,
                run["plan_version"],
                draft["artifact_id"],
                event["seq"],
                permit["through_rev"],
                permit["epoch"],
            ),
        )
        j.checkpoint("publication.before_commit")
    j.checkpoint("publication.after_commit")
    return event


def history(j: Journal, run_id: str) -> list[dict]:
    j.run(run_id)
    rows = j.db.execute(
        """SELECT p.*,a.value FROM publications p JOIN artifacts a USING(artifact_id)
        WHERE p.run_id=? ORDER BY p.seq""",
        (run_id,),
    )
    output = []
    for row in rows:
        publication = dict(row)
        proof = json.loads(publication.pop("value"))
        output.append(
            {
                **publication,
                **proof,
                "path": store.relative_path(proof["sha256"]).as_posix(),
            }
        )
    return output


def restart(j: Journal, command: dict) -> tuple[dict, dict]:
    """Resolve the exact committed plan inside the child creation transaction."""
    run = j.run(command["source_run_id"])
    row = j.db.execute(
        """SELECT p.run_id,p.head_id,p.plan_version,p.through_rev,
                  g.goal,g.goal_hash,a.digest,a.value,r.value AS rendered
           FROM publications p JOIN plans g USING(run_id,plan_version)
           JOIN artifacts a USING(run_id,artifact_id)
           LEFT JOIN bindings b ON b.run_id=p.run_id AND b.plan_version=p.plan_version
                                AND b.node_id='render'
           LEFT JOIN artifacts r ON r.run_id=b.run_id AND r.artifact_id=b.artifact_id
           WHERE p.run_id=? AND p.head_id=?""",
        (run["run_id"], command["head_id"]),
    ).fetchone()
    if not row:
        raise CoordinatorError(404, "NOT_FOUND", "该运行没有此发布版本", run)
    if run["status"] not in TERMINAL or run["fixture_id"] != command["fixture_id"]:
        raise CoordinatorError(
            409, "INVALID_SOURCE", "需指定同一来源目录的终态运行", run
        )
    proof = json.loads(row["value"])
    if (
        digest(json.loads(row["goal"])) != row["goal_hash"]
        or proof["goal_hash"] != row["goal_hash"]
        or proof["sha256"] != row["digest"]
    ):
        raise CoordinatorError(503, "DAMAGED_ARTIFACT", "已发布版本的凭证不一致", run)
    source = {
        k: row[k]
        for k in ("run_id", "head_id", "plan_version", "through_rev", "goal_hash")
    }
    source["sha256"] = row["digest"]
    notes = {}
    # Only the published rows can contribute notes. Never copy a run's live
    # observation, which can contain later edits, private notes and grants.
    if "render" in proof["inputs"]:
        rendered = json.loads(row["rendered"]) if row["rendered"] else None
        if not rendered or digest(rendered) != proof["inputs"]["render"]:
            raise CoordinatorError(
                503, "DAMAGED_ARTIFACT", "已发布版本的备注凭证不一致", run
            )
        notes = {
            "notes_etag": proof["notes_etag"],
            "user_notes": {
                key: item["note"]
                for key, item in rendered["rows"].items()
                if item["note"] is not None
            },
        }
    return source, notes


def verified(j: Journal, run_id: str, head_id: str) -> tuple[bytes, str]:
    """Verify an immutable snapshot and return the identity of its goal."""
    with j.gate():
        run = j.run(run_id)
        row = j.db.execute(
            """SELECT a.digest,g.goal_hash FROM publications p
               JOIN artifacts a USING(run_id,artifact_id)
               JOIN plans g USING(run_id,plan_version)
               WHERE p.run_id=? AND p.head_id=?""",
            (run_id, head_id),
        ).fetchone()
        if not row:
            raise CoordinatorError(404, "NOT_FOUND", "该运行没有此发布版本", run)
    try:
        return store.read(root(j, run_id), row["digest"]), row["goal_hash"]
    except (ValueError, OSError) as exc:
        raise CoordinatorError(
            503, "DAMAGED_ARTIFACT", "已发布文件损坏或缺失", run
        ) from exc
