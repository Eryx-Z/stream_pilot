"""Reconcile visible heads with the original SQLite rows and immutable objects."""

import json
import re
import sqlite3
from pathlib import Path

from ._evidence import digest, same
from ._files import checksum
from ._publication import _NODE, _PROOF, _journal, _one


def _expect(db: sqlite3.Connection, table: str, key: dict, **fields) -> None:
    """Identifiers come only from local call sites. Every stored value must agree."""
    where = " AND ".join(f"{k}=?" for k in key)
    rows = db.execute(
        f"SELECT * FROM {table} WHERE {where}", tuple(key.values())
    ).fetchall()
    if len(rows) != 1:
        raise ValueError(f"发布证据缺少唯一记录 {table} {key}")
    row = dict(rows[0])
    expected = {**key, **fields}
    for k, v in expected.items():
        if isinstance(v, (dict, list)):
            row[k] = json.loads(row[k])
    if digest(row) != digest(expected):
        raise ValueError(f"发布证据与数据库记录不符 {table} {key}")


def _permit(db: sqlite3.Connection, data: dict, event: dict) -> dict:
    ready = _one(data["events"], "action.ready", action_id=event["action_id"])
    permit = ready["permit"]
    if not (
        same(permit, event, (*_NODE, "action_id", "run_id", "resource_versions"))
        and permit["epoch"] == event["permit_epoch"]
        and permit["plan_version"] == event["permit_plan_version"]
        and ready["seq"] < event["event_seq"]
    ):
        raise ValueError("发布或渲染使用的许可与动作不符")
    _expect(
        db,
        "permits",
        {"action_id": event["action_id"]},
        envelope=permit,
        consumed=1,
        **{k: permit[k] for k in ("run_id", "plan_version", "node_id")},
    )
    return permit


def _render(db: sqlite3.Connection, data: dict, plan: dict, pub: dict) -> None:
    key = {k: pub[k] for k in ("run_id", "plan_version")}
    log = data["observations"]
    binding = plan["bindings"].get("render")
    if pub["final"]:
        binding = data["state"]["verified_bindings"]["render"]
    if binding:
        adopted = _one(log, "node.adopted", attempt_id=binding["attempt_id"])
    else:
        adopted = _one(log, "node.adopted", node_id="render", **key)
    permit = _permit(db, data, adopted)
    attempt = adopted["attempt_id"]
    content = digest(adopted["value"])
    if (
        adopted["node_id"] != "render"
        or content != adopted["artifact_digest"]
        or pub["inputs"] != {"render": content}
        or pub["provenance"] != adopted["value"]["provenance"]
    ):
        raise ValueError("发布的渲染绑定或来源不符")
    _expect(
        db,
        "attempts",
        {"attempt_id": attempt},
        **{
            k: permit[k]
            for k in (
                "action_id",
                "run_id",
                "plan_version",
                "node_id",
                "generation",
                "epoch",
                "effect_class",
            )
        },
        status="COMPLETED",
        deadline=permit["deadline_ns"],
        verified_digest=None,
        verification=None,
        completion_id=adopted["completion_id"],
        result_digest=content,
    )
    # A fresh render ID is first observed in the binding table. Reused or
    # current results additionally have a snapshot against which to check it.
    row = db.execute(
        "SELECT artifact_id FROM bindings WHERE run_id=? AND plan_version=? AND node_id='render'",
        (pub["run_id"], pub["plan_version"]),
    ).fetchone()
    if not row or binding and row[0] != binding["artifact_id"]:
        raise ValueError("发布计划缺少对应的渲染绑定")
    _expect(
        db,
        "artifacts",
        {"artifact_id": row[0]},
        run_id=pub["run_id"],
        digest=content,
        source_ids={},
        producer=attempt,
        inputs=permit["inputs"],
        schema_version=1,
        disposition="BOUND",
        value=adopted["value"],
    )


def verify(db: sqlite3.Connection, data: dict, root: Path) -> None:
    """Use the caller's read-only connection. A denied private draft is never a head."""
    visible = [e for e in data["observations"] if e["type"] == "publication"]
    columns = (
        "run_id",
        "head_id",
        "previous_head",
        "plan_version",
        "artifact_id",
        "through_rev",
        "permit_epoch",
    )
    expected = [{**{k: p[k] for k in columns}, "seq": p["event_seq"]} for p in visible]
    stored = [dict(e) for e in db.execute("SELECT * FROM publications ORDER BY seq")]
    consumed = [
        r[0]
        for r in db.execute(
            "SELECT action_id FROM permits WHERE node_id='publish' AND consumed=1"
        )
    ]
    if (
        digest(stored) != digest(expected)
        or sorted(consumed) != sorted(p["action_id"] for p in visible)
        or len(stored) != sum(e["type"] == "publication" for e in data["events"])
        or visible
        and _journal(data)
    ):
        raise ValueError("数据库发布历史、已用许可、日志和观察不符")
    previous = None
    for pub in visible:
        key = {k: pub[k] for k in ("run_id", "plan_version")}
        plan = _one(data["observations"], "plan.installed", **key)
        permit = _permit(db, data, pub)
        if (
            permit["previous_head"] != previous
            or pub["previous_head"] != previous
            or pub["goal_hash"] != digest(plan["goal"])
            or plan["graph_hash"] != digest(plan["nodes"])
            or plan["through_rev"] != pub["through_rev"]
            or not same(
                pub,
                permit,
                ("inputs", "notes_etag", "through_rev", "epoch", "plan_version"),
            )
            or pub["read_versions"] != permit["resource_versions"]
        ):
            raise ValueError("发布凭证与上版指针、许可或计划不符")
        _expect(
            db,
            "plans",
            key,
            parent_version=plan["base_version"],
            goal_hash=pub["goal_hash"],
            **{
                k: plan[k]
                for k in ("through_rev", "goal", "graph_hash", "metadata", "request_id")
            },
        )
        for node in plan["nodes"]:
            if node["node_id"] in ("publish", "render"):
                _expect(
                    db,
                    "nodes",
                    {**key, "node_id": node["node_id"]},
                    spec=node,
                    **{
                        k: node[k]
                        for k in (
                            "generation",
                            "input_hash",
                            "read_set",
                            "write_set",
                            "deps",
                            "effect_class",
                        )
                    },
                )
        _render(db, data, plan, pub)
        sha = pub["sha256"]
        _expect(
            db,
            "artifacts",
            {"artifact_id": pub["artifact_id"]},
            run_id=pub["run_id"],
            digest=sha,
            source_ids=pub["read_versions"],
            producer=None,
            inputs=pub["inputs"],
            schema_version=1,
            disposition="PRIVATE",
            value={k: pub[k] for k in _PROOF},
        )
        file = root / pub["path"]
        if (
            not re.fullmatch("[a-f0-9]{64}", sha)
            or pub["path"] != f"objects/{sha}/report.xlsx"
            or file.absolute() != file.resolve()
            or checksum(file) != sha
        ):
            raise ValueError("已发布对象的路径或文件摘要不符")
        previous = pub["head_id"]
    if previous != data["state"]["head_id"]:
        raise ValueError("发布历史与最终指针不符")
