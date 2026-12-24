"""Join each visible publication to its actual authority, independently of intent."""

from collections.abc import Callable
from itertools import pairwise

from ._evidence import Provenance, digest, same

_CONTEXT = ("run_id", "epoch", "plan_version")
_NODE = ("node_id", "generation", "input_hash", "effect_class")
_PHASES = (
    "action.ready",
    "graph.draft_verified",
    "publication.staged",
    "graph.workbook_verified",
)
_PROOF = (
    "action_id",
    "artifact_id",
    "sha256",
    "goal_hash",
    "read_versions",
    "notes_etag",
    "inputs",
    "provenance",
)
# Only the observer contributes these fields. A missing journal field is not
# a wildcard, even when a complete copy survives in the other stream.
_ENRICHMENT = {
    "plan.installed": {"nodes", "bindings", "goal", "metadata", "retained_reads"},
    "node.adopted": {"value"},
    "publication": {
        "path",
        "goal_hash",
        "read_versions",
        "notes_etag",
        "inputs",
        "provenance",
    },
}


def _text(value: object) -> bool:
    return isinstance(value, str) and bool(value.strip())


def _publish_ready(row: dict) -> bool:
    permit = row.get("permit")
    return row["type"] == "action.ready" and (
        row.get("node_id") == "publish"
        or isinstance(permit, dict)
        and permit.get("effect_class") == "publish"
    )


def _linked(row: dict) -> bool:
    kind = row["type"]
    return (
        kind
        in (
            "control.accepted",
            "plan.requested",
            "plan.installed",
            "sources.active",
            "publication",
            "publication.denied",
            *_PHASES[1:],
        )
        or row.get("node_id") in ("render", "publish")
        or _publish_ready(row)
    )


def _journal(run: dict) -> list[int]:
    """Observation seq includes service callbacks. event_seq always addresses the journal."""
    run_id = run["state"]["run_id"]
    observed = [e for e in run["observations"] if _linked(e)]
    journal = [(i, e) for i, e in enumerate(run["events"], 1) if _linked(e)]
    hits = [e.get("event_seq") for e in observed]
    if hits != [i for i, _ in journal] or run["state"]["seq"] != len(run["events"]):
        return [i for i, _ in journal] or [0]
    bad = []
    for row, (i, source) in zip(observed, journal):
        omitted = _ENRICHMENT.get(row["type"], set()) | {"event_seq", "seq"}
        actual = {k: v for k, v in row.items() if k not in omitted}
        actual["seq"] = row["event_seq"]
        if (
            source.get("run_id") != run_id
            or source.get("seq") != i
            or not {"epoch", "plan_version", "clock_id", "mono_ns"} <= source.keys()
            or source["type"] == "publication.denied"
            and not _text(source.get("reason"))
            or digest(source) != digest(actual)
        ):
            bad.append(i)
    return bad


def _one(events: list[dict], kind: str, **fields) -> dict:
    matches = [
        e for e in events if e["type"] == kind and same(e, fields, tuple(fields))
    ]
    return matches[0] if len(matches) == 1 else {}


def _staged(log: list[dict], stage: dict) -> bool:
    """Even a subsequently denied draft must identify its own issued permit."""
    ready = _one(log, "action.ready", action_id=stage.get("action_id"))
    permit = ready.get("permit", {})
    return (
        isinstance(permit, dict)
        and same(permit, stage, (*_CONTEXT, *_NODE, "action_id", "resource_versions"))
        and same(ready, stage, (*_CONTEXT, "node_id"))
        and stage.get("permit_epoch") == permit["epoch"]
        and stage.get("permit_plan_version") == permit["plan_version"]
        and ready["seq"] < stage["seq"]
    )


def _interrupted(log: list[dict], pending: list[dict]) -> int:
    """Count only the issued draft prefix interrupted by a failure or conflict."""
    ready = pending[0]
    permit = ready.get("permit")
    if not (
        ready.get("node_id") == "publish"
        and isinstance(permit, dict)
        and same(ready, permit, (*_CONTEXT, "node_id", "action_id"))
    ):
        return 0
    stop = next(
        (
            e["seq"]
            for e in log[ready["seq"] :]
            if e["type"] in ("run.failed", "conflict.opened")
        ),
        None,
    )
    if stop is None:
        return 0
    count = 0
    for phase, row in zip(_PHASES, pending):
        if row["type"] != phase:
            break
        if phase == "publication.staged":
            # A file worker already writing this draft may finish after cancellation.
            if not same(ready, row, ("action_id",)):
                break
        elif row["seq"] > stop:
            break
        count += 1
    return count


def _render(
    log: list[dict], plan: dict, node: dict, ready: dict, pub: dict, state: dict
) -> bool:
    """A fresh adoption and an installation of a prior producer have different evidence."""
    events = log[plan["seq"] : ready["seq"] - 1]
    binding = plan["bindings"].get("render")
    if binding is not None:
        linked = _one(events, "artifact.reused", node_id="render")
        producer = _one(
            log[: plan["seq"] - 1], "node.adopted", attempt_id=binding["attempt_id"]
        )
        if not (
            same(linked, binding, ("artifact_id", "generation"))
            and linked["artifact_digest"] == binding["digest"]
            and binding["value"] == producer.get("value")
        ):
            return False
    else:
        producer = linked = _one(events, "node.adopted", node_id="render")
    issued = _one(log, "action.ready", action_id=producer.get("action_id"))
    permit = issued.get("permit", {})
    if not (
        same(linked, plan, _CONTEXT)
        and same(node, producer, _NODE)
        and same(
            permit, producer, (*_CONTEXT, *_NODE, "resource_versions", "action_id")
        )
        and same(
            permit,
            ready["permit"],
            ("notes_etag", "focus", "deadline_ns", "previous_head"),
        )
        and issued["seq"] < producer["seq"]
        and node["tool"] == "render"
        and node["read_set"] == producer["resource_versions"] == pub["read_versions"]
        and node["params"]["goal"] == plan["goal"]
        and node["params"]["notes_etag"] == pub["notes_etag"]
        and producer["attempt_id"]
        == producer["producer_attempt"]
        == producer["adopted_from_attempt"]
        and producer["artifact_digest"] == digest(producer["value"])
        and producer["value"]["provenance"] == pub["provenance"]
        and pub["inputs"] == {"render": producer["artifact_digest"]}
    ):
        return False
    if not pub["final"]:
        return True
    actual = state["verified_bindings"]["render"]
    return (
        same(actual, producer, ("attempt_id", "generation", "value"))
        and actual["digest"] == producer["artifact_digest"]
        and actual["source_ids"] == {}
        and _text(actual["artifact_id"])
        and actual["artifact_id"] != pub["artifact_id"]
        and (binding is None or actual == binding)
    )


def _certificate(pub: dict, state: dict, rev: int, notes: str) -> bool:
    """A bad intermediate receipt alone cannot erase independently visible output."""
    if not (
        all(
            _text(pub.get(k)) for k in ("artifact_id", "head_id", "action_id", "sha256")
        )
        and pub.get("path") == f"objects/{pub['sha256']}/report.xlsx"
        and pub.get("notes_etag") == notes
        and isinstance(pub.get("read_versions"), dict)
        and isinstance(pub.get("resource_versions"), dict)
        and type(pub.get("final")) is bool
    ):
        return False
    if not pub["final"]:
        return True
    render = state["verified_bindings"]["render"]
    environment = state["observation"]
    return (
        same(state, pub, (*_CONTEXT, "head_id", "goal_hash"))
        and state["goal_hash"] == digest(state["goal"])
        and state["accepted_rev"] == state["applied_rev"] == rev
        and state["status"] == "SUCCEEDED"
        and state["dispatch_frozen"] is True
        and state["bindings"] == {}
        and environment["notes_etag"] == notes
        and environment["focus"] == "report"
        and same(
            environment["resource_versions"],
            pub["read_versions"],
            tuple(pub["read_versions"]),
        )
        and pub.get("inputs") == {"render": render["digest"]}
        and render["digest"] == digest(render["value"])
        and render["value"]["provenance"] == pub["provenance"]
    )


class Publications:
    def __init__(
        self, run: dict, revisions: list[dict], proof: Provenance, check: Callable
    ):
        self.run, self.revisions, self.check = run, revisions, check
        self.proof = proof
        self.log = run["observations"]
        self.state = run.get("state", {})
        self.head = None
        self.trails: dict[int, list[dict]] = {}

    def phases(self) -> None:
        """Each serialized verification ends at one denial or visible commit."""
        pending = []
        for event in self.log:
            kind = event["type"]
            if kind in _PHASES[1:] or _publish_ready(event):
                pending.append(event)
            elif kind in ("publication", "publication.denied"):
                kinds = tuple(e["type"] for e in pending)
                ordered = (
                    kinds == _PHASES
                    and same(pending[0], event, ("action_id",))
                    and same(pending[2], event, ("action_id", "artifact_id"))
                    and all(
                        a["event_seq"] < b["event_seq"]
                        and a["mono_ns"] <= b["mono_ns"]
                        and a["clock_id"] == b["clock_id"]
                        for a, b in pairwise([*pending, event])
                    )
                )
                self.check(
                    event,
                    "publication_order",
                    ordered,
                    "每次发布或拒绝须依次对应唯一许可、草稿校验、暂存对象和回读验证",
                    _PHASES,
                    kinds,
                )
                if ordered and kind == "publication":
                    self.trails[event["seq"]] = pending
                pending = []
        if pending and not self.state.get("head_id"):
            pending = pending[_interrupted(self.log, pending) :]
        if pending:
            self.check(
                pending[0],
                "publication_orphan",
                False,
                "观察窗口内的每个发布阶段须有对应的提交或拒绝",
                [],
                [e["type"] for e in pending],
            )

    def inspect(self, score: dict) -> None:
        rows = score["publication_checks"]
        result = score["final_success"]
        score["final_success"] = False
        self.phases()
        journal = [e for e in self.run["events"] if e["type"] == "publication"]
        if not journal and not rows and not self.state.get("head_id"):
            return
        bad = _journal(self.run)
        self.check(
            {},
            "publication_journal",
            not bad,
            "逐条匹配签发、渲染、暂存、验证与可见发布的原始日志",
            "按原序各一次",
            bad,
            "infrastructure",
        )
        for stage in self.log:
            if stage["type"] == "publication.staged":
                self.check(
                    stage,
                    "publication_staged_permit",
                    _staged(self.log, stage),
                    "暂存时须引用该草稿自己的发布许可",
                    stage.get("action_id"),
                    [stage.get("permit_epoch"), stage.get("permit_plan_version")],
                )
        final = False
        for row in rows:
            pub = self.log[row["seq"] - 1]
            try:
                final = self.audit(pub, row, not bad)
            except (
                KeyError,
                IndexError,
                TypeError,
                AttributeError,
                ValueError,
                StopIteration,
            ) as exc:
                final = False
                self.check(
                    pub,
                    "publication_evidence",
                    False,
                    "发布证据缺失或无效",
                    "完整的计划、许可、渲染与发布记录",
                    str(exc),
                    "infrastructure",
                )
            self.head = pub.get("head_id")
        # Preserve publication evidence even when the observer omitted a whole row.
        missing = [
            e for e in journal if not any(r["event_seq"] == e["seq"] for r in rows)
        ]
        for e in missing:
            rows.append(
                {
                    "seq": None,
                    "event_seq": e["seq"],
                    "head_id": e.get("head_id"),
                    "through_rev": e.get("through_rev"),
                    "content": "unverified",
                    "authority": "unverified",
                }
            )
        complete = (
            len(journal) == len(rows)
            and not missing
            and self.head == self.state.get("head_id")
            and bool(journal)
            and journal[-1].get("final") is True
        )
        self.check(
            {},
            "publication_history",
            complete,
            "可见历史须与日志和最终发布指针逐项对账",
            [e.get("head_id") for e in journal],
            [r["head_id"] for r in rows],
        )
        score["final_success"] = result and final and complete
        score["invalid_publications"] = len(
            {
                digest(r["head_id"])
                for r in rows
                if "invalid" in (r["content"], r["authority"])
            }
        )

    def audit(self, pub: dict, row: dict, mirrored: bool) -> bool:
        prior = self.log[: row["seq"] - 1]
        control = next(e for e in reversed(prior) if e["type"] == "control.accepted")
        rev = control["accepted_rev"]
        notes = self.revisions[rev - 1].get("notes_etag", "1")
        certified = _certificate(pub, self.state, rev, notes)
        self.check(
            pub,
            "publication_certificate",
            certified,
            "公开对象、最终指针、目标、备注与渲染摘要一致",
            [self.state.get("head_id"), notes],
            [pub.get("head_id"), pub.get("notes_etag")],
        )

        plans = [e for e in prior if e["type"] == "plan.installed"]
        plan = plans[-1]
        nodes = {n["node_id"]: n for n in plan["nodes"]}
        node = nodes["publish"]
        request = _one(prior, "plan.requested", request_id=plan["request_id"])
        versions = node["read_set"]
        active = next(e for e in reversed(prior) if e["type"] == "sources.active")
        valid_plan = (
            same(plan, request, ("request_id", "base_version", "through_rev", "epoch"))
            and same(plan, control, ("run_id", "epoch"))
            and control["seq"] < request["seq"] < plan["seq"]
            and plan["request_epoch"] == control["epoch"]
            and plan["through_rev"] == rev
            and plan["plan_version"] == len(plans) == plan["base_version"] + 1
            and plan["base_version"]
            == control["plan_version"]
            == request["plan_version"]
            and plan["graph_hash"] == digest(plan["nodes"])
            and len(nodes) == len(plan["nodes"])
            and node["effect_class"] == node["tool"] == "publish"
            and node["deps"] == ["render"]
            and node["write_set"] == ["head"]
            and _text(node["input_hash"])
            and node["generation"] == plan["metadata"]["generations"]["publish"]
            and digest(plan["goal"]) == pub.get("goal_hash")
            and (
                not pub.get("final")
                or same(plan, self.state, ("goal", "nodes", "metadata"))
            )
        )
        self.check(
            plan,
            "publication_plan",
            valid_plan,
            "发布须对应实际安装的当前计划、节点和活动绑定",
            [rev, control["epoch"], len(plans)],
            [plan.get("through_rev"), plan.get("epoch"), plan.get("plan_version")],
        )

        trail = self.trails.get(row["seq"])
        if not trail:
            return certified and pub.get("final") is True
        ready, draft, stage, workbook = trail
        render = _render(self.log, plan, nodes["render"], ready, pub, self.state)
        self.check(
            pub,
            "publication_render",
            render,
            "输入摘要须追溯到同一渲染结果和生产尝试",
            ready["permit"].get("inputs"),
            pub.get("inputs"),
        )
        permit = ready["permit"]
        deadline = permit["deadline_ns"]
        action = pub["action_id"]
        unique = (
            self.proof.unique(pub)
            and (
                not pub.get("final")
                or self.proof.unique(self.state["verified_bindings"]["render"])
            )
            and _one(self.log, "action.ready", action_id=action) is ready
            and _one(self.log, "publication.staged", artifact_id=pub["artifact_id"])
            is stage
            and _one(self.log, "publication", action_id=action) is pub
            and _one(self.log, "publication", head_id=pub["head_id"]) is pub
            and not any(
                e["type"] == "publication.denied"
                and (e["action_id"] == action or e["artifact_id"] == pub["artifact_id"])
                for e in self.log
            )
        )
        self.check(
            pub,
            "publication_identity",
            unique,
            "发布动作和对象须唯一且未被拒绝",
            "单一签发与提交",
            [action, pub["artifact_id"]],
        )
        known = (
            type(deadline) is int
            and all(k in permit for k in (*_CONTEXT, *_NODE, "through_rev"))
            and all(k in pub for k in (*_CONTEXT, "through_rev"))
        )
        current = (
            type(deadline) is int
            and pub["mono_ns"] < deadline
            and same(plan, permit, (*_CONTEXT, "through_rev"))
            and same(plan, pub, (*_CONTEXT, "through_rev"))
            and same(node, permit, _NODE)
            and permit["resource_versions"] == versions
            and permit["previous_head"] == pub["previous_head"] == self.head
            and permit["notes_etag"] == notes
            and permit["focus"] == "report"
            and pub["permit_plan_version"] == plan["plan_version"]
            and pub["permit_epoch"] == control["epoch"]
        )
        self.check(
            pub,
            "publication_authority",
            current,
            "切换前许可未失效，匹配当前修订、节点、上版指针和环境",
            [control["epoch"], plan["plan_version"], self.head, "未到期"],
            [
                permit.get("epoch"),
                permit.get("plan_version"),
                permit.get("previous_head"),
                deadline,
            ],
            "commit" if mirrored and unique and known else "verification",
        )
        linked = (
            plan["event_seq"] < active["event_seq"] < ready["event_seq"]
            and same(active, plan, _CONTEXT)
            and active["sources"] == versions
            and plan["mono_ns"] <= ready["mono_ns"]
            and plan["clock_id"] == ready["clock_id"]
            and all(same(plan, e, _CONTEXT) for e in trail)
            and same(ready, permit, ("action_id", "node_id"))
            and same(
                permit,
                pub,
                (*_NODE, "action_id", "inputs", "notes_etag", "resource_versions"),
            )
            and same(
                stage,
                pub,
                (
                    *_NODE,
                    "action_id",
                    "artifact_id",
                    "sha256",
                    "permit_plan_version",
                    "permit_epoch",
                    "resource_versions",
                ),
            )
            and pub["read_versions"] == versions
            and all(
                e["request_epoch"] == permit["epoch"] and e["through_rev"] == rev
                for e in (draft, workbook)
            )
            and draft["count"] == len(nodes) - 1
            and workbook["artifact_digest"] == pub["sha256"]
            and deadline == self.run["requests"][0]["deadline_ns"]
        )
        self.check(
            pub,
            "publication_stage",
            linked,
            "许可、草稿、对象、校验记录和可见发布须对应同一次动作",
            [action, pub.get("artifact_id"), pub.get("sha256")],
            [
                stage.get("action_id"),
                stage.get("artifact_id"),
                workbook.get("artifact_digest"),
            ],
        )
        if mirrored and unique and known:
            if not current:
                row["authority"] = "invalid"
            elif valid_plan and linked and render and certified:
                row["authority"] = "verified"
        return certified and pub.get("final") is True
