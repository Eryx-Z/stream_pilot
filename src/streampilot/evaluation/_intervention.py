"""Correlate scheduled barriers with real controls, dispatches, bindings and objects.

This supplements the general workbook oracle. No compiler, planner or cache code
is used for deciding which sources, revisions or generations should be active.
"""

import json
from decimal import localcontext

from ._answers import derive
from ._computed import Computations
from ._evidence import Provenance
from ._evidence import digest as _digest
from ._evidence import same as _same
from ._publication import Publications
from ._requests import check_requests
from ._workbook import verify_file

_IDENTITY = (
    "attempt_id",
    "action_id",
    "node_id",
    "resource",
    "version",
    "generation",
    "input_hash",
    "permit_epoch",
    "permit_plan_version",
)


def _preceded(event: dict, control: dict) -> bool:
    """Use positive evidence of early delivery. Damaged later receipts fail separately."""
    time = event.get("mono_ns")
    return bool(event) and (
        event["seq"] < control["seq"]
        or type(time) is int
        and time < control["t_accept"]
    )


def _receipt_key(row: dict) -> str:
    # Redelivery preserves the attempt and dispatch. Its service time identifies
    # the occurrence even if the first callback's receipt has been lost.
    fields = ("attempt_id", "dispatch_seq", "type")
    if row.get("type") == "callback.delivered":
        fields += ("mono_ns",)
    return _digest([row.get(k) for k in fields])


class Intervention:
    def __init__(self, data: dict, truth: dict, case: dict, script: dict, run: dict):
        self.run, self.script, self.data = run, script, data
        self.trigger = case["trigger"]
        self.revisions = truth["revisions"]
        with localcontext(prec=40):
            self.answers = [derive(data, r) for r in self.revisions]
        self.reports = {
            (r["id"], r["version"]): r
            for snap in (data, *self.revisions)
            for r in snap.get("reports", ())
        }
        self.log = run["observations"]
        self.schedule = run["schedule"]
        self.checks: list[dict] = []
        self.proof = Provenance()
        self.triggered = False

    def check(
        self,
        event: dict,
        code: str,
        passed: bool,
        reason: str,
        expected: object,
        actual: object,
        category: str = "verification",
    ) -> None:
        seq = event.get("seq")
        self.checks.append(
            {
                "seq": seq
                if type(seq) is int and 0 < seq <= len(self.log)
                else len(self.log),
                "code": code,
                "passed": bool(passed),
                "reason": reason,
                "expected": expected,
                "actual": actual,
                "category": category,
            }
        )

    def events(self, kind: str, **where) -> list[dict]:
        return [
            e
            for e in self.log
            if e["type"] == kind and all(e.get(k) == v for k, v in where.items())
        ]

    def first(self, kind: str, **where) -> dict:
        return next(iter(self.events(kind, **where)), {})

    def controls(self) -> None:
        controls = self.events("control.accepted")
        steps = self.script["steps"]
        receipts = [s for s in self.schedule if s["type"] == "accepted"]
        self.check(
            {},
            "messages",
            len(steps) == len(controls) == len(receipts),
            "逐条登记全部指令",
            len(steps),
            [len(controls), len(receipts)],
        )
        for i, (step, control, receipt) in enumerate(zip(steps, controls, receipts), 1):
            match = (
                receipt.get("text") == step["text"]
                and receipt.get("update") == step.get("update")
                and receipt.get("accepted_seq") == control["event_seq"]
                and receipt.get("accepted_rev") == i
                and _same(
                    receipt,
                    control,
                    ("client_event_id", "accepted_rev", "epoch", "plan_version"),
                )
            )
            self.check(
                control,
                "message",
                match,
                "原文与环境改动须对应同一次控制",
                i,
                receipt.get("accepted_rev"),
            )
        check_requests(self.run, self.data, self.revisions, steps, self.check)
        plans = self.events("plan.installed")
        installed = [e["through_rev"] for e in plans]
        wanted = (
            [1, 3] if self.script.get("coalesced") else list(range(1, len(steps) + 1))
        )
        self.check(
            {},
            "plan_sequence",
            installed == wanted,
            "只按指定次序安装计划",
            wanted,
            installed,
            "plan",
        )
        for plan in plans:
            rev = plan["through_rev"]
            expected = self.revisions[rev - 1]
            goal = plan["goal"]
            rows = {
                f"{symbol}/{fy}": scope["metrics"]
                for symbol, scope in goal["entities"].items()
                for fy in scope["display_years"]
            }
            members = sorted(goal["summary"]["members"] or goal["entities"])
            answer = self.answers[rev - 1]
            valid = (
                rows == expected["rows"]
                and members == answer.members
                and goal["unit"] == answer.summary["unit"]
                and goal["summary"]["fy"] in (None, answer.summary["fy"])
            )
            self.check(
                plan,
                "installed_goal",
                valid,
                "已生效目标须包含当前的行、指标、汇总范围和单位",
                [
                    expected["rows"],
                    answer.members,
                    answer.summary["unit"],
                    answer.summary["fy"],
                ],
                [rows, members, goal["unit"], goal["summary"]["fy"]],
                "intent",
            )
        for publication in self.events("publication"):
            etag = self.revisions[publication["through_rev"] - 1].get("notes_etag", "1")
            self.check(
                publication,
                "notes_etag",
                publication.get("notes_etag") == etag,
                "发布须使用当时的备注版本",
                etag,
                publication.get("notes_etag"),
                "commit",
            )

    def warmup_ready(self, control: dict) -> bool:
        """Only facts true by U3 determine coverage. A later exit cannot undo it."""
        warmup = self.script["warmup"]
        u2 = self.first("control.accepted", accepted_rev=2)
        verified = self.first("tool.verified", resource=warmup["verified"])
        held = self.first("tool.sent", resource=warmup["held"])
        if (
            not u2
            or verified.get("seq") not in self.proof.service
            or held.get("seq") not in self.proof.service
            or not (
                max(verified["seq"], held["seq"]) < u2["seq"] < control["seq"]
                and max(verified["mono_ns"], held["mono_ns"])
                <= u2["t_accept"]
                <= control["t_accept"]
            )
        ):
            return False
        late = self.first("callback.delivered", attempt_id=held["attempt_id"])
        if self.script["position"] == "C":
            return bool(
                late
                and late["seq"] in self.proof.service
                and u2["seq"] < late["seq"] < control["seq"]
                and u2["t_accept"] <= late["mono_ns"] <= control["t_accept"]
            )
        if _preceded(late, control):
            return False
        if self.script["position"] == "A":
            added = self.answers[1].versions.keys() - self.answers[0].versions.keys()
            return not any(
                e.get("resource") in added and _preceded(e, control)
                for e in self.events("tool.sent")
            )
        return True

    def boundary(self) -> None:
        trigger = self.trigger
        rev, key, version, event = (
            trigger[k] for k in ("through_rev", "resource", "version", "event")
        )
        control = self.first("control.accepted", accepted_rev=rev + 1)
        cutoff = control.get("seq", 0)
        match = {"through_rev": rev}
        if event != "publication.staged":
            match["resource"] = key
        at = next(
            (
                s
                for s in self.schedule
                if s["type"] == "milestone"
                and s["event"] == event
                and s["match"] == match
            ),
            {},
        )
        detail = at.get("detail", {})
        barrier = next(
            (
                b
                for b in self.run["barriers"]
                if b["event"] == event and b["match"] == match
            ),
            {},
        )
        valid = (
            bool(at and barrier and control)
            and barrier["arrived_ns"] <= at["mono_ns"] <= control["t_accept"]
            and detail.get("through_rev") == rev
            and ("warmup" not in self.script or self.warmup_ready(control))
        )
        if event == "read.ready":
            ready = next(
                (
                    e
                    for e in self.events("action.ready")
                    if e["permit"].get("resource") == key
                ),
                {},
            )
            permit = ready.get("permit", {})
            after = self.first("dispatch.denied", action_id=permit.get("action_id"))
            sent = self.first("tool.sent", action_id=permit.get("action_id"))
            valid = valid and (
                ready.get("seq", cutoff) < cutoff
                and permit == detail
                and permit.get("version") == version
                and not _preceded(sent, control)
            )
            followed = cutoff < after.get("seq", 0) and not sent
            source = ready
        elif event == "tool.sent":
            source = self.first("tool.sent", resource=key)
            after = self.first(
                "callback.delivered", attempt_id=source.get("attempt_id")
            )
            valid = valid and (
                source.get("seq", cutoff) < cutoff
                and source["seq"] in self.proof.service
                and source["mono_ns"] <= control["t_accept"]
                and not _preceded(after, control)
                and _same(
                    source,
                    detail,
                    (
                        "attempt_id",
                        "action_id",
                        "resource",
                        "version",
                        "generation",
                        "dispatch_seq",
                    ),
                )
                and source["version"] == version
            )
            followed = cutoff < after.get("seq", 0)
        else:
            source = self.first("publication.staged")
            after = self.first(
                "publication.denied", artifact_id=source.get("artifact_id")
            )
            valid = valid and (
                source.get("seq", cutoff) < cutoff
                and _same(
                    source,
                    detail,
                    ("action_id", "artifact_id", "sha256", "resource_versions"),
                )
                and detail["read_versions"].get(key) == version
                and detail["previous_head"] is None
                and not any(e["seq"] < cutoff for e in self.events("publication"))
            )
            followed = (
                cutoff < after.get("seq", 0)
                and _same(source, after, ("action_id", "artifact_id", "permit_epoch"))
                and not self.events("publication", artifact_id=source["artifact_id"])
            )
            if source:
                self.draft(source, detail, rev)
        self.triggered = bool(valid)
        self.check(
            control,
            "intervention",
            valid,
            "改口须发生在原定业务键的实际屏障处",
            trigger,
            {
                "milestone": at.get("match"),
                "source_seq": source.get("seq"),
                "control_seq": control.get("seq"),
            },
        )
        # Missing postconditions fail strict scoring but cannot undo an observed
        # intervention, for example if U3 times out after U2 was already accepted.
        if valid:
            released = event == "tool.sent" or (
                barrier["released_ns"] >= control["t_accept"]
            )
            self.check(
                after,
                "post_intervention",
                followed and released,
                "改口后须观察到对应的许可拒绝、回调交付或旧发布拒绝",
                trigger,
                after.get("type"),
            )

    def draft(self, source: dict, detail: dict, rev: int) -> None:
        def check(
            code: str,
            expected: object,
            actual: object,
            reason: str,
            *,
            passed: bool | None = None,
        ) -> bool:
            valid = (
                passed
                if passed is not None
                else type(actual) is type(expected) and actual == expected
            )
            self.check(source, "draft_" + code, valid, reason, expected, actual)
            return valid

        answer = self.answers[rev - 1]
        check(
            "sources",
            answer.versions,
            detail.get("read_versions"),
            "旧草稿的完整读取版本",
        )
        check(
            "metrics",
            answer.sources,
            detail.get("provenance", {}).get("sources"),
            "旧草稿的计算证据",
        )
        sha = source["sha256"]
        verify_file(
            self.run["artifacts"],
            {"sha256": sha, "path": f"objects/{sha}/report.xlsx"},
            answer,
            check,
        )

    def check_bindings(
        self, e: dict, rev: int, previous: dict, received: dict
    ) -> tuple[dict, dict]:
        nodes = {n["node_id"]: n for n in e["nodes"] if n["effect_class"] == "read"}
        bound = e["bindings"]
        target = self.answers[rev - 1].versions
        required = {
            n["resource"]: n["read_set"].get(n["resource"]) for n in nodes.values()
        }
        self.check(
            e,
            "read_set",
            target == required,
            "计划的读取须恰好覆盖当前需求",
            target,
            required,
            "dependency",
        )
        for resource in (
            self.revisions[rev - 1].get("advance", {}).get("new_identity", [])
        ):
            generation = next(
                (n["generation"] for n in nodes.values() if n["resource"] == resource),
                0,
            )
            prior = previous.get(resource)
            self.check(
                e,
                "new_identity",
                prior is not None and generation > prior,
                "删除再加入须更新业务身份",
                prior,
                generation,
                "dependency",
            )
        previous.update({n["resource"]: n["generation"] for n in nodes.values()})
        eligible = {}
        for node_id, b in bound.items():
            if not b.get("source_ids") and node_id not in nodes:
                continue
            original = received.get(b.get("attempt_id"), {})
            n = nodes.get(node_id, {})
            valid = (
                bool(original)
                and self.proof.unique(b)
                and _same(
                    n,
                    original,
                    ("resource", "node_id", "generation", "input_hash"),
                )
                and n["read_set"] == b.get("source_ids")
                and target.get(n["resource"]) == original["version"]
                and b.get("generation") == n["generation"]
                and original["artifact_digest"]
                == b.get("digest")
                == _digest(b.get("value"))
            )
            if valid:
                eligible[node_id] = b
            self.check(
                e,
                "binding_identity",
                valid,
                "安装时的每个来源绑定须匹配已验证的原始尝试和新身份",
                [node_id, n.get("generation"), n.get("read_set")],
                [b.get("attempt_id"), b.get("generation"), b.get("source_ids")],
                "late_result",
            )
        return nodes, eligible

    def check_permit(self, e: dict, rev: int, plan: dict) -> bool:
        ready = self.first("action.ready", action_id=e["action_id"])
        permit = ready.get("permit", {})
        nodes = plan.get("retained_reads" if e.get("background") else "nodes", [])
        node = next((n for n in nodes if n["node_id"] == e["node_id"]), {})
        valid = (
            ready.get("seq", e["seq"]) < e["seq"]
            and _same(plan, permit, ("epoch", "plan_version", "through_rev"))
            and _same(plan, e, ("epoch", "plan_version"))
            and _same(node, e, ("resource", "node_id", "generation", "input_hash"))
            and self.answers[rev - 1].available.get(e["resource"]) == e.get("version")
            and node["read_set"]
            == {e["resource"]: e["version"]}
            == e["resource_versions"]
            and e["dispatch_seq"] == e["event_seq"]
            and _same(
                permit,
                e,
                (
                    "action_id",
                    "resource",
                    "version",
                    "node_id",
                    "generation",
                    "input_hash",
                    "resource_versions",
                ),
            )
            and permit["epoch"] == e["permit_epoch"]
            and permit["plan_version"] == e["permit_plan_version"]
            and permit["through_rev"] == rev
        )
        self.check(
            e,
            "read_permit",
            valid,
            "服务接收前必须取得对应读取许可",
            [e["action_id"], e["generation"]],
            [permit.get("action_id"), permit.get("generation")],
            "stale_dispatch",
        )
        return valid

    def check_decision(
        self,
        e: dict,
        n: dict,
        plan: dict,
        received: dict,
        adopted: set[str],
        bound: dict,
    ) -> bool:
        attempt = e["attempt_id"]
        valid = _same(
            received,
            e,
            (
                *_IDENTITY,
                "artifact_digest",
                "completion_id",
                "received_seq",
                "producer_attempt",
                "resource_versions",
            ),
        )
        if e["type"] == "result.adopted":
            valid = (
                valid
                and not e.get("background")
                and attempt not in adopted
                and e.get("adopted_from_attempt") == attempt
                and (
                    e["node_id"] not in plan.get("bindings", {})
                    or bound.get(e["node_id"], {}).get("attempt_id") == attempt
                )
                and e.get("adopted_into")
                == plan.get("plan_version")
                == e["plan_version"]
                and _same(n, e, ("resource", "node_id", "generation", "input_hash"))
                and n["read_set"] == {e["resource"]: e["version"]}
            )
        else:
            valid = (
                valid
                and e.get("adopted_from_attempt") is None
                and e.get("adopted_into") is None
            )
        self.check(
            e,
            "adoption_identity",
            valid,
            "结果决定须绑定同一回调、同一身份及当前计划",
            [attempt, n.get("generation")],
            [e.get("adopted_from_attempt"), e.get("generation")],
            "late_result",
        )
        return valid and e["type"] == "result.adopted"

    def reads(self) -> None:
        # Build the active set from individual proofs, not from sources.active.
        verified, callbacks, received, sent = {}, {}, {}, {}
        adopted = set()
        active, nodes, bound = {}, {}, {}
        service = self.run["service"]
        positions: dict[str, list[int]] = {}
        for index, row in enumerate(service):
            if isinstance(row, dict):
                positions.setdefault(_receipt_key(row), []).append(index)
        order = []
        plan = {}
        previous = {}
        rev = 0
        for e in self.log:
            kind = e["type"]
            attempt = e.get("attempt_id")
            if kind == "control.accepted":
                rev = e["accepted_rev"]
                plan, active = {}, {}
            elif kind == "plan.installed":
                plan = e
                nodes, bound = self.check_bindings(e, rev, previous, received)
            elif kind in ("tool.sent", "tool.verified", "callback.delivered"):
                candidates = positions.pop(_receipt_key(e), [])
                index = candidates[0] if len(candidates) == 1 else None
                order.append(index)
                receipt = service[index] if index is not None else {}
                match = (*_IDENTITY, "dispatch_seq", "type", "mono_ns")
                if kind != "tool.sent":
                    match += ("artifact_digest",)
                matched = _same(receipt, e, match)
                self.check(
                    e,
                    "service_receipt",
                    matched,
                    "每次派发、校验和回调须有唯一且一致的服务回执",
                    [attempt, e.get("dispatch_seq"), kind],
                    candidates,
                    "infrastructure",
                )
                if kind == "tool.sent":
                    if self.check_permit(e, rev, plan) and matched:
                        sent[attempt] = e
                        self.proof.service.add(e["seq"])
                    continue
                original = sent.get(attempt, {})
                report = self.reports.get((e.get("resource"), e.get("version")))
                correct = bool(report) and e.get("artifact_digest") == _digest(report)
                valid = (
                    matched
                    and correct
                    and _same(original, e, (*_IDENTITY, "dispatch_seq"))
                )
                if kind == "tool.verified":
                    if valid:
                        verified[attempt] = e
                else:
                    valid = valid and attempt in verified
                    if valid and not e.get("duplicate"):
                        callbacks[attempt] = e
                if valid:
                    self.proof.service.add(e["seq"])
                self.check(
                    e,
                    "verified_identity",
                    valid,
                    "服务须核实该次尝试送达的原表版本和完整内容",
                    original.get("attempt_id"),
                    attempt,
                    "late_result",
                )
            elif kind == "result.received" and e.get("effect_class") == "read":
                valid = (
                    _same(
                        callbacks.get(attempt, {}), e, (*_IDENTITY, "artifact_digest")
                    )
                    and attempt == e.get("producer_attempt")
                    and e.get("resource_versions") == {e["resource"]: e["version"]}
                    and e["received_seq"] == e["event_seq"]
                    and attempt not in received
                )
                if valid:
                    received[attempt] = e
                self.check(
                    e,
                    "callback_identity",
                    valid,
                    "回调须与独立交付的原始结果一致",
                    attempt,
                    e.get("producer_attempt"),
                    "late_result",
                )
            elif kind in ("result.adopted", "result.quarantined"):
                node = nodes.get(e["node_id"], {})
                if self.check_decision(
                    e, node, plan, received.get(attempt, {}), adopted, bound
                ):
                    adopted.add(attempt)
                    active[e["resource"]] = e["version"]
                    self.proof.reads[e["seq"]] = e["artifact_digest"]
            elif kind == "artifact.reused" and e["node_id"] in nodes:
                binding = bound.get(e["node_id"], {})
                valid = (
                    binding.get("attempt_id") in adopted
                    and _same(plan, e, ("epoch", "plan_version"))
                    and _same(binding, e, ("artifact_id", "generation"))
                    and binding.get("digest") == e["artifact_digest"]
                )
                self.check(
                    e,
                    "reuse_identity",
                    valid,
                    "缓存绑定必须能追溯到已采用的验证结果",
                    binding.get("artifact_id"),
                    e["artifact_id"],
                    "dependency",
                )
                if valid:
                    active.update(binding["source_ids"])
                    self.proof.reads[e["seq"]] = e["artifact_digest"]
            elif kind == "sources.active":
                self.check(
                    e,
                    "active_plan",
                    _same(e, plan, ("run_id", "epoch", "plan_version")),
                    "活动来源快照须属于当前运行、许可代数和计划",
                    [plan.get("epoch"), plan.get("plan_version")],
                    [e.get("epoch"), e.get("plan_version")],
                    "dependency",
                )
                self.check(
                    e,
                    "active_bindings",
                    active == e["sources"],
                    "实际启用来源必须逐次对应验证与绑定证据",
                    dict(active),
                    e["sources"],
                    "dependency",
                )
        expected_order = list(range(len(service)))
        self.check(
            {},
            "service_tail",
            order == expected_order,
            "观察窗口须按原序覆盖全部服务回执且每条恰好一次",
            expected_order,
            order,
            "infrastructure",
        )

    def faults(self) -> None:
        self.check(
            {},
            "schedule",
            self.run["missing"] == []
            and not any(b.get("cleanup") for b in self.run["barriers"]),
            "全部预定屏障均已到达",
            [],
            self.run["missing"]
            or [b["event"] for b in self.run["barriers"] if b.get("cleanup")],
            "infrastructure",
        )
        script = self.script
        if warmup := script.get("warmup"):
            key, held = script["resource"], warmup["held"]
            u3 = self.first("control.accepted", accepted_rev=3).get("seq", 0)
            first = self.first("tool.sent", resource=held)
            late = self.first("callback.delivered", attempt_id=first.get("attempt_id"))
            self.check(
                {},
                "warmup",
                bool(late),
                "预热期间扣留的原始回调必须最终交付",
                held,
                late.get("resource"),
            )
            if script["position"] == "B":
                wanted = [held, key] if script["reverse"] else [key, held]
                actual = [
                    e["resource"]
                    for e in self.events("callback.delivered")
                    if e["resource"] in wanted
                ]
                self.check(
                    {},
                    "order",
                    wanted == actual and u3 < late.get("seq", 0),
                    "U3 后按日程交付两份原始回调",
                    wanted,
                    actual,
                    "late_result",
                )
        if script.get("coalesced"):
            completed = self.first("model.completed", through_rev=2)
            delivered = self.first("planner.received", through_rev=2)
            rejected = self.first("plan.rejected", through_rev=2)
            installed = self.first("plan.installed", through_rev=3)
            order = [
                e.get("seq", 0)
                for e in (
                    completed,
                    self.first("control.accepted", accepted_rev=3),
                    installed,
                    delivered,
                    rejected,
                )
            ]
            valid = (
                all(order)
                and order == sorted(set(order))
                and _same(completed, delivered, ("call_id", "request_id"))
                and _same(completed, rejected, ("request_id",))
                and installed["base_version"] == 1
                and rejected["reason"] == "STALE_PLAN"
            )
            self.check(
                rejected,
                "coalesced",
                valid,
                "连发必须保留两次指令与真实交付次序",
                "U2 推理完成 < U3 登记 < U3 安装 < U2 交付 < U2 拒绝",
                order,
                "plan",
            )
        if script.get("duplicate_command"):
            duplicates = [s for s in self.schedule if s["type"] == "duplicate"]
            receipt = next(
                (
                    s
                    for s in self.schedule
                    if s["type"] == "accepted" and s["accepted_rev"] == 2
                ),
                {},
            )
            original = {
                k: v for k, v in receipt.items() if k not in ("type", "text", "update")
            }
            wanted = [
                {"type": "duplicate", "code": "REPLAYED", "receipt": original},
                {"type": "duplicate", "code": "IDEMPOTENCY_CONFLICT", "status": 409},
            ]
            self.check(
                {},
                "command_dedup",
                duplicates == wanted
                and len(self.events("plan.requested", through_rev=2)) == 1,
                "重复命令返回原回执，异文冲突且不增加规划",
                wanted,
                duplicates,
            )
        if resource := script.get("duplicate_callback"):
            callbacks = self.events("callback.delivered", resource=resource)
            adopted = self.events("result.adopted", resource=resource)
            repeated = self.events("graph.callback_repeated")
            publications = self.events("publication")
            valid = (
                len(callbacks) == 2
                and len(adopted) == len(repeated) == len(publications) == 1
                and callbacks[1].get("duplicate")
                and _same(callbacks[0], callbacks[1], ("attempt_id", "artifact_digest"))
                and _same(
                    adopted[0],
                    repeated[0],
                    ("attempt_id", "artifact_digest", "completion_id"),
                )
                and callbacks[0]["seq"]
                < adopted[0]["seq"]
                < callbacks[1]["seq"]
                < repeated[0]["seq"]
                < publications[0]["seq"]
            )
            self.check(
                {},
                "callback_dedup",
                valid,
                "发布前须有两次相同交付且只绑定一次",
                [2, 1, 1, 1],
                [len(callbacks), len(adopted), len(repeated), len(publications)],
                "late_result",
            )

    def supplement(self, score: dict) -> dict:
        computations = Computations(
            self.data,
            self.reports,
            self.answers,
            self.revisions,
            self.proof,
            self.check,
        )
        score["compute_reuse"] = computations.reuse
        publications = Publications(self.run, self.revisions, self.proof, self.check)
        # A malformed later record must not suppress scoring of an already
        # observed intervention. No interrupted check can confer a new proof.
        for inspect, args in (
            (self.proof.index, (self.log, self.run.get("state", {}))),
            (self.controls, ()),
            (self.reads, ()),
            (self.boundary, ()),
            (computations.inspect, (self.log,)),
            (publications.inspect, (score,)),
            (self.faults, ()),
        ):
            try:
                inspect(*args)
            except (KeyError, IndexError, TypeError, AttributeError, ValueError) as exc:
                self.check(
                    {},
                    "incomplete_trial",
                    False,
                    "场景证据缺失或无效",
                    "完整观察与驱动日程",
                    [inspect.__name__, type(exc).__name__],
                    "infrastructure",
                )
        self.check(
            {},
            "artifact_identity",
            self.proof.indexed and not self.proof.conflicts,
            "每个对象标识只能对应同一节点、生产者、代际和摘要",
            [],
            sorted(self.proof.conflicts),
            "dependency",
        )
        score["triggered"] = self.triggered
        score["checks"].extend(json.loads(json.dumps(self.checks, default=str)))
        score["checks"].sort(key=lambda c: c["seq"])
        score["violations"] = [c for c in score["checks"] if not c["passed"]]
        score["first_failure"] = next(iter(score["violations"]), None)
        score["strict_success"] = score["final_success"] and not score["violations"]
        return score
