"""Planner snapshots and compare-and-install of a validated, topologically ordered DAG."""

import json

from . import effects, results
from .journal import CoordinatorError, Journal, digest, encode, uid


def current(j: Journal, run: dict) -> dict:
    key = run["run_id"], run["plan_version"]
    plan = j.db.execute(
        """SELECT p.goal,p.goal_hash,p.metadata,json_extract(e.payload,'$.source') AS source
           FROM events e LEFT JOIN plans p ON p.run_id=e.run_id AND p.plan_version=?
           WHERE e.run_id=? AND e.seq=1""",
        (run["plan_version"], run["run_id"]),
    ).fetchone()
    result = {}
    if plan["source"]:
        result["source"] = json.loads(plan["source"])
    if not run["plan_version"]:
        result.update(
            goal=None, goal_hash=None, nodes=[], retained_reads=[], metadata={}
        )
        if base := result.get("source"):
            parent = j.db.execute(
                "SELECT goal,metadata FROM plans WHERE run_id=? AND plan_version=?",
                (base["run_id"], base["plan_version"]),
            ).fetchone()
            result.update(goal=json.loads(parent["goal"]), goal_hash=base["goal_hash"])
            # Recheck immutable source identities against the fresh catalogue.
            # Node generations and all execution authority start over.
            metadata = json.loads(parent["metadata"])
            if "source_history" in metadata:
                result["metadata"]["source_history"] = metadata["source_history"]
        return result
    nodes = j.db.execute(
        "SELECT spec FROM nodes WHERE run_id=? AND plan_version=? ORDER BY rowid", key
    )
    specs = [json.loads(r[0]) for r in nodes]
    return {
        **result,
        "goal": json.loads(plan["goal"]),
        "goal_hash": plan["goal_hash"],
        "metadata": json.loads(plan["metadata"]),
        "nodes": [n for n in specs if not n.get("background")],
        "retained_reads": [n for n in specs if n.get("background")],
    }


def request(j: Journal, run: dict) -> dict:
    if run["run_id"] in j.faults:
        raise CoordinatorError(503, "CONTROL_FAILED", "控制记录失败，请重试原事件", run)
    if effects.any_pending(j, run):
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


def check_request(
    j: Journal, run: dict, snapshot: dict, *, clarification: bool = False
) -> tuple[bool, dict]:
    """Authenticate once. A forged clarification cannot supply revision evidence."""
    request_id = snapshot.get("request_id")
    recorded = j.db.execute(
        "SELECT snapshot_hash FROM requests WHERE run_id=? AND request_id=?",
        (run["run_id"], request_id if isinstance(request_id, str) else None),
    ).fetchone()
    known = recorded is not None and recorded[0] == digest(snapshot)
    current = (
        known
        and not effects.any_pending(j, run)
        and run["run_id"] not in j.faults
        and run["status"] == "REPLANNING"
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
    disclose = known or not clarification
    return current, {
        "request_id": snapshot["request_id"] if disclose else None,
        "base_version": snapshot["plan_version"] if disclose else None,
        "through_rev": snapshot["accepted_rev"] if disclose else None,
        "request_epoch": snapshot["epoch"] if disclose else None,
    }


def _check(nodes: list[dict], observation: dict) -> str | None:
    if not isinstance(nodes, list) or len(nodes) > 128:
        return "INVALID_GRAPH"
    seen = set()
    versions = observation.get("resource_versions", {})
    for n in nodes:
        if (
            not isinstance(n, dict)
            or "background" in n
            or not all(
                isinstance(n.get(k), str) and n[k] for k in ("node_id", "input_hash")
            )
            or n["node_id"] in seen
            or type(n.get("generation")) is not int
            or n["generation"] < 1
            or n.get("effect_class") not in ("read", "compute", "write", "publish")
            or not isinstance(n.get("read_set"), dict)
            or not isinstance(n.get("write_set"), list)
            or not isinstance(n.get("deps"), list)
            or not all(isinstance(dep, str) and dep in seen for dep in n["deps"])
        ):
            return "INVALID_GRAPH"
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


def _retained(j: Journal, run: dict, nodes: list[dict]) -> list[dict]:
    """Only previously authorized, never sent reads can receive a fresh background permit."""
    current_ids = {n["node_id"] for n in nodes}
    resources = {r for n in nodes for r in n["read_set"]}
    observation = run["observation"]
    rows = j.db.execute(
        """SELECT n.spec FROM nodes n WHERE n.run_id=? AND n.plan_version=?
           AND n.effect_class='read' AND NOT EXISTS (
               SELECT 1 FROM attempts a WHERE a.run_id=n.run_id AND a.node_id=n.node_id
               AND a.generation=n.generation
           ) ORDER BY n.rowid""",
        (run["run_id"], run["plan_version"]),
    )
    retained = []
    for row in rows:
        old = json.loads(row[0])
        resource = old["resource"]
        params = old.get("params", {})
        if (
            old["node_id"] not in current_ids
            and resource not in resources
            and old.get("tool") == "fetch"
            and not old["deps"]
            and not old["write_set"]
            and old["read_set"]
            == {resource: observation["resource_versions"].get(resource)}
            and params.get("grant")
            and params["grant"] == observation.get("grants", {}).get(resource)
            and params.get("source_digest")
            and params["source_digest"]
            == observation.get("source_digests", {}).get(resource)
        ):
            retained.append({**old, "background": True})
    return retained


def install(
    j: Journal,
    run: dict,
    snapshot: dict,
    goal: dict,
    nodes: list[dict],
    metadata: dict,
    retain_reads: bool = False,
) -> dict:
    valid, evidence = check_request(j, run, snapshot)
    if not valid:
        return j.emit(run, "plan.rejected", reason="STALE_PLAN", **evidence)
    if reason := _check(nodes, run["observation"]):
        return j.emit(run, "plan.rejected", reason=reason, **evidence)
    if retain_reads and run["policy"] != "filter_only":
        return j.emit(run, "plan.rejected", reason="BACKGROUND_DENIED", **evidence)
    retained = _retained(j, run, nodes) if retain_reads else []
    if len(retained) + len(nodes) > 128:
        return j.emit(run, "plan.rejected", reason="INVALID_GRAPH", **evidence)
    # A retained request does not extend the lifetime of a deleted business node.
    prior = j.db.execute(
        """SELECT node_id,MAX(generation),MAX(plan_version)
        FROM nodes WHERE run_id=? AND json_extract(spec,'$.background') IS NOT 1
        GROUP BY node_id""",
        (run["run_id"],),
    )
    minimum = {
        identity: gen + (last < run["plan_version"]) for identity, gen, last in prior
    }
    if any(n["generation"] < minimum.get(n["node_id"], 1) for n in nodes):
        return j.emit(run, "plan.rejected", reason="STALE_GENERATION", **evidence)
    version = run["plan_version"] + 1
    graph_hash = digest(nodes)
    j.db.execute(
        """INSERT INTO plans VALUES(:run_id,:version,:base_version,:through_rev,
        :goal,:goal_hash,:graph_hash,:metadata,:request_id)""",
        dict(
            evidence,
            run_id=run["run_id"],
            version=version,
            goal=encode(goal),
            goal_hash=digest(goal),
            graph_hash=graph_hash,
            metadata=encode(metadata),
        ),
    )
    j.db.executemany(
        """INSERT INTO nodes VALUES(:run_id,:version,:node_id,:generation,
        :input_hash,:read_set,:write_set,:deps,:effect_class,:spec)""",
        (
            dict(
                n,
                run_id=run["run_id"],
                version=version,
                read_set=encode(n["read_set"]),
                write_set=encode(n["write_set"]),
                deps=encode(n["deps"]),
                spec=encode(n),
            )
            for n in [*nodes, *retained]
        ),
    )
    j.update(
        run,
        plan_version=version,
        applied_rev=run["accepted_rev"],
        status="RUNNING",
        freeze_reason=None,
    )
    event = j.emit(run, "plan.installed", graph_hash=graph_hash, **evidence)
    effects.recheck_required(j, run)
    effects.record_residuals(j, run)
    results.rebind(j, run, nodes, reads_only=retain_reads)
    return event
