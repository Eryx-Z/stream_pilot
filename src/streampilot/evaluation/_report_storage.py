"""Read-only cross-checks beyond the publication and service archive checks."""

import json
import sqlite3
from contextlib import closing
from pathlib import Path

from streampilot.providers import profiles

from . import _prefix, cases
from ._evidence import digest, same
from ._publication import _ENRICHMENT
from ._published_storage import _expect


def _journal(run: dict) -> None:
    # The driver augments some events and inserts extra service callbacks.
    # Each journal row must still be represented once, in its original order.
    events = iter(run["events"])
    for index, row in enumerate(run["observations"], 1):
        kind = row["type"]
        if row["seq"] != index:
            raise ValueError("观察序号不连续")
        if kind in {"effect.applied", "observation.end", "callback.delivered"}:
            continue
        source = next(events, {})
        omitted = {"seq", "event_seq"} | _ENRICHMENT.get(kind, set())
        if kind in {"tool.sent", "tool.verified"}:
            # Already compared to physical receipts by archive.verify_execution.
            omitted.update(("mono_ns", "timer_started_ns"))
            if kind == "tool.verified":
                omitted.add("dispatch_seq")
        if row.get("event_seq") != source.get("seq") or digest(
            {k: v for k, v in row.items() if k not in omitted}
        ) != digest({k: v for k, v in source.items() if k not in omitted}):
            raise ValueError(f"观察记录与原始事件不符，观察 {index}")
    if next(events, None) is not None:
        raise ValueError("观察窗口缺少原始事件")


def _participation(run: dict, m: dict) -> None:
    prefix = run["prefix"]
    expected = 0
    if prefix is not None:
        pair = {
            k: run[k] for k in ("case_id", "seed", "repeat", "reverse", "timeout_s")
        }
        if digest(pair) != digest(prefix["pair"]):
            raise ValueError("中立前缀的配对身份不符")
        state = prefix["state"]
        expected = len(state["requests"])
        markers = [s for s in run["schedule"] if s["type"] == "prefix.restored"]
        actual_events = run["events"][: len(state["events"])]
        actual_calls = [
            {k: r[k] for k in ("snapshot", "revisions", "budget", "proposal")}
            for r in run["requests"][:expected]
        ]
        if (
            len(markers) != 1
            or markers[0]["digest"] != prefix["digest"]
            or markers[0]["seq"] != len(actual_events)
            or digest(
                _prefix._Names().normalize([_prefix._stable(e) for e in actual_events])
            )
            != digest(state["events"])
            or digest(actual_calls) != digest(state["requests"])
        ):
            raise ValueError("中立前缀的事件或调用与实际重建不符")
    elif m["mode"] == "same_state":
        expected = len(run["requests"])
    if type(run["prefix_requests"]) is not int or run["prefix_requests"] != expected:
        raise ValueError("中立前缀请求次数与预算不符")
    starts = [e for e in run["events"] if e["type"] == "model.started"]
    if len(starts) != len(run["requests"]):
        raise ValueError("逻辑请求与尝试次数不符")
    for i, (start, request) in enumerate(zip(starts, run["requests"])):
        profile = (
            m["profile"]
            if i >= expected
            else {"provider": "fixture-replay", "model": "fixture-replay"}
        )
        if profile["provider"] == profiles.ROUTED:
            profile = profile[request["route"]]
        if not same(start, profile, ("provider", "model")) or not same(
            start,
            request,
            (
                "call_id",
                "request_id",
                "through_rev",
                "strategy",
                "retry_index",
                "fallback",
            ),
        ):
            raise ValueError(f"模型尝试与清单或实际登记不符，事件 {start['seq']}")


def _plans(db: sqlite3.Connection, run: dict) -> None:
    state = run["state"]
    installed = [e for e in run["observations"] if e["type"] == "plan.installed"]
    if (
        len(installed) != state["plan_version"]
        or len(installed) != db.execute("SELECT count(*) FROM plans").fetchone()[0]
    ):
        raise ValueError("计划版本与实际历史不符")
    count = 0
    for version, plan in enumerate(installed, 1):
        key = {"run_id": state["run_id"], "plan_version": version}
        if (
            plan["plan_version"] != version
            or plan["base_version"] != version - 1
            or plan["graph_hash"] != digest(plan["nodes"])
        ):
            raise ValueError(f"持久计划版本或图摘要不符，版本 {version}")
        _expect(
            db,
            "plans",
            key,
            parent_version=version - 1,
            goal_hash=digest(plan["goal"]),
            **{
                k: plan[k]
                for k in ("through_rev", "goal", "graph_hash", "metadata", "request_id")
            },
        )
        for node in [*plan["nodes"], *plan["retained_reads"]]:
            count += 1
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
    if db.execute("SELECT count(*) FROM nodes").fetchone()[0] != count:
        raise ValueError("持久节点数量不符")
    if installed:
        last = installed[-1]
        if (
            not same(last, state, ("goal", "nodes", "retained_reads", "metadata"))
            or state["goal_hash"] != digest(last["goal"])
            or last["through_rev"] != state["applied_rev"]
        ):
            raise ValueError("最终状态与实际安装的计划不符")


def _bindings(db: sqlite3.Connection, run: dict) -> None:
    # Each version keeps its own bindings even when its final effect was denied.
    state = run["state"]
    expected = {}
    permits = {}
    for e in run["observations"]:
        if e["type"] == "action.ready":
            permits[e["action_id"]] = e["permit"]
        elif e["type"] == "plan.installed":
            for name, binding in e["bindings"].items():
                expected[e["plan_version"], name] = binding
        elif e["type"] in {"result.adopted", "node.adopted"}:
            expected.setdefault(
                (e["plan_version"], e["node_id"]),
                {
                    "attempt_id": e["attempt_id"],
                    "generation": e["generation"],
                    "digest": e["artifact_digest"],
                    "source_ids": e["resource_versions"]
                    if e["type"] == "result.adopted"
                    else {},
                },
            )
    if len(expected) != db.execute("SELECT count(*) FROM bindings").fetchone()[0]:
        raise ValueError("实际绑定总数与采用记录不符")
    current = {}
    for r in db.execute(
        """
        SELECT b.plan_version,b.node_id,b.artifact_id,a.digest,a.producer,
               a.value,a.source_ids,a.inputs,t.generation,t.status,t.action_id,t.result_digest,
               t.node_id AS producer_node
        FROM bindings b JOIN artifacts a USING(artifact_id) JOIN attempts t ON t.attempt_id=a.producer
        WHERE b.run_id=? AND a.run_id=b.run_id AND t.run_id=b.run_id
    """,
        (state["run_id"],),
    ):
        version, name = r["plan_version"], r["node_id"]
        actual = {
            "digest": r["digest"],
            "attempt_id": r["producer"],
            "artifact_id": r["artifact_id"],
            "generation": r["generation"],
            "value": json.loads(r["value"]),
            "source_ids": json.loads(r["source_ids"]),
        }
        reference = expected.pop((version, name))
        if (
            not same(actual, reference, tuple(reference))
            or digest(actual["value"]) != actual["digest"]
            or r["producer_node"] != name
            or r["status"] != "COMPLETED"
            or r["result_digest"] != actual["digest"]
            or json.loads(r["inputs"]) != permits[r["action_id"]]["inputs"]
        ):
            raise ValueError(f"绑定的生产者、内容或输入不符，版本 {version}")
        if version == state["plan_version"]:
            current[name] = actual
    if expected or digest(current) != digest(state["verified_bindings"]):
        raise ValueError("缺少已生效绑定的持久凭据")


def validate(run: dict, m: dict) -> None:
    if run["state"]["status"] == "NOT_STARTED":
        return
    _journal(run)
    _participation(run, m)
    if run["state"]["fixture_id"] != cases.fixture(run["case_id"])["fixture"]:
        raise ValueError("运行使用的来源目录与场景不符")
    database: Path = run["artifacts"].parents[1] / "state.sqlite3"
    with closing(
        sqlite3.connect(database.as_uri() + "?mode=ro&immutable=1", uri=True)
    ) as db:
        db.row_factory = sqlite3.Row
        revisions = [
            tuple(row)
            for row in db.execute(
                "SELECT revision,client_event_id,text FROM revisions ORDER BY revision"
            )
        ]
        if revisions != [
            (s["accepted_rev"], s["client_event_id"], s["text"])
            for s in run["schedule"]
            if s["type"] == "accepted"
        ]:
            raise ValueError("受理消息与持久化修订不符")
        _plans(db, run)
        _bindings(db, run)
