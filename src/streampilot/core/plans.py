"""Planner snapshots and compare-and-install of a validated, topologically ordered DAG."""

import json

from . import effects, results
from .journal import CoordinatorError, Journal, digest, encode, uid


def current(j: Journal, run: dict) -> dict:
    key = run["run_id"], run["plan_version"]
    if not key[1]:
        return {"goal": None, "nodes": [], "metadata": {}, "goal_hash": None}
    plan = j.db.execute(
        "SELECT * FROM plans WHERE run_id=? AND plan_version=?", key
    ).fetchone()
    nodes = j.db.execute(
        "SELECT spec FROM nodes WHERE run_id=? AND plan_version=? ORDER BY rowid", key
    )
    return {
        "goal": json.loads(plan["goal"]),
        "goal_hash": plan["goal_hash"],
        "metadata": json.loads(plan["metadata"]),
        "nodes": [json.loads(r[0]) for r in nodes],
    }


def request(j: Journal, run: dict) -> dict:
    if run["run_id"] in j.faults:
        raise CoordinatorError(503, "CONTROL_FAILED", "控制记录失败，请重试原事件", run)
    if effects.pending(j, run):
        raise CoordinatorError(409, "RECONCILE_REQUIRED", "未决写入应先对账", run)
    if run["status"] != "REPLANNING":
        raise CoordinatorError(409, "STATE_CHANGED", "运行未处于规划阶段", run)
    revisions = j.db.execute(
        """SELECT revision,client_event_id,text FROM revisions
        WHERE run_id=? AND revision>? ORDER BY revision""",
        (run["run_id"], run["applied_rev"]),
    )
    snapshot = {
        **run,
        **current(j, run),
        "request_id": uid(),
        "revisions": [dict(row) for row in revisions],
    }
    j.db.execute(
        "INSERT INTO requests VALUES(?,?,?)",
        (run["run_id"], snapshot["request_id"], digest(snapshot)),
    )
    j.emit(
        run,
        "plan.requested",
        request_id=snapshot["request_id"],
        base_version=run["plan_version"],
        through_rev=run["accepted_rev"],
    )
    return snapshot


def matches(j: Journal, run: dict, snapshot: dict) -> bool:
    recorded = j.db.execute(
        "SELECT snapshot_hash FROM requests WHERE run_id=? AND request_id=?",
        (run["run_id"], snapshot["request_id"]),
    ).fetchone()
    return (
        not effects.pending(j, run)
        and run["run_id"] not in j.faults
        and run["status"] == "REPLANNING"
        and recorded is not None
        and recorded[0] == digest(snapshot)
        and all(
            snapshot[k] == run[k]
            for k in (
                "epoch",
                "plan_version",
                "applied_rev",
                "accepted_rev",
                "observation",
            )
        )
    )


def _check(nodes: list[dict], observation: dict) -> str | None:
    if not isinstance(nodes, list) or len(nodes) > 128:
        return "INVALID_GRAPH"
    seen = set()
    for n in nodes:
        if (
            not isinstance(n, dict)
            or not isinstance(n.get("node_id"), str)
            or not n["node_id"]
            or n["node_id"] in seen
            or type(n.get("generation")) is not int
            or n["generation"] < 1
            or not isinstance(n.get("input_hash"), str)
            or not n["input_hash"]
            or n.get("effect_class") not in ("read", "compute", "write", "publish")
            or not isinstance(n.get("read_set"), dict)
            or not isinstance(n.get("write_set"), list)
            or not isinstance(n.get("deps"), list)
            or not all(isinstance(dep, str) and dep in seen for dep in n["deps"])
        ):
            return "INVALID_GRAPH"
        versions = observation.get("resource_versions", {})
        if any(
            not isinstance(v, str) or not v or versions.get(r, v) != v
            for r, v in n["read_set"].items()
        ):
            return "RESOURCE_CHANGED"
        if n["effect_class"] == "read" and (
            not isinstance(n.get("resource"), str) or n["resource"] not in n["read_set"]
        ):
            return "INVALID_GRAPH"
        if n["effect_class"] == "write" and not effects.valid(n):
            return "INVALID_OPERATION"
        seen.add(n["node_id"])
    return None


def install(
    j: Journal, snapshot: dict, goal: dict, nodes: list[dict], metadata: dict
) -> dict:
    run = j.run(snapshot["run_id"])
    audit = {
        "request_id": snapshot["request_id"],
        "base_version": snapshot["plan_version"],
        "through_rev": snapshot["accepted_rev"],
        "request_epoch": snapshot["epoch"],
    }
    if not matches(j, run, snapshot):
        return j.emit(run, "plan.rejected", reason="STALE_PLAN", **audit)
    if reason := _check(nodes, run["observation"]):
        return j.emit(run, "plan.rejected", reason=reason, **audit)
    prior = j.db.execute(
        """SELECT node_id,MAX(generation),MAX(plan_version)
        FROM nodes WHERE run_id=? GROUP BY node_id""",
        (run["run_id"],),
    )
    minimum = {
        identity: gen + (last < run["plan_version"]) for identity, gen, last in prior
    }
    if any(n["generation"] < minimum.get(n["node_id"], 1) for n in nodes):
        return j.emit(run, "plan.rejected", reason="STALE_GENERATION", **audit)
    key = run["run_id"], run["plan_version"] + 1
    graph_hash = digest(nodes)
    j.db.execute(
        "INSERT INTO plans VALUES(?,?,?,?,?,?,?,?,?)",
        (
            *key,
            run["plan_version"],
            run["accepted_rev"],
            encode(goal),
            digest(goal),
            graph_hash,
            encode(metadata),
            snapshot["request_id"],
        ),
    )
    j.db.executemany(
        "INSERT INTO nodes VALUES(?,?,?,?,?,?,?,?,?,?)",
        [
            (
                *key,
                n["node_id"],
                n["generation"],
                n["input_hash"],
                encode(n["read_set"]),
                encode(n["write_set"]),
                encode(n["deps"]),
                n["effect_class"],
                encode(n),
            )
            for n in nodes
        ],
    )
    j.update(
        run,
        plan_version=key[1],
        applied_rev=run["accepted_rev"],
        status="RUNNING",
        freeze_reason=None,
    )
    event = j.emit(run, "plan.installed", graph_hash=graph_hash, **audit)
    effects.recheck_required(j, run)
    effects.record_residuals(j, run)
    results.rebind(j, run, nodes)
    return event
