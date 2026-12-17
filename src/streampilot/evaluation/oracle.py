"""Offline report scoring from raw tables, observations and immutable objects."""

import json
from collections import Counter
from pathlib import Path

from ._answers import Answer, derive
from ._workbook import verify_file


def _text(value: object) -> bool:
    return isinstance(value, str) and bool(value)


class _Audit:
    def __init__(self, expected: dict, artifacts: Path, answers: list[Answer]):
        self.artifacts = artifacts
        self.answers = answers
        self.preserve = set(expected.get("preserve_inputs", []))
        self.required = expected.get("required_events", [])
        self.matches: list[list[int]] = [[] for _ in self.required]
        self.effects = set(expected.get("effects", []))
        self.checks: list[dict] = []
        self.failures: list[dict] = []
        self.seq = self.rev = self.plan = 0
        self.epoch = -1
        self.sent: Counter[tuple[str, str]] = Counter()
        self.verified: set[tuple[str, str]] = set()
        self.active: dict[str, str] | None = None
        self.commits: dict[str, str] = {}
        self.publications = self.invalid_publications = self.duplicate_effects = 0
        self.wrong_reuse: set[tuple[int, str]] = set()
        self.last_valid = self.ended = False

    def check(
        self,
        code: str,
        expected,
        actual,
        reason: str,
        *,
        category: str = "verification",
        passed: bool | None = None,
    ) -> bool:
        if passed is None:
            passed = type(actual) is type(expected) and actual == expected
        record = {
            "seq": self.seq,
            "code": code,
            "passed": passed,
            "reason": reason,
            "expected": expected,
            "actual": actual,
            "category": category,
        }
        self.checks.append(record)
        if not passed:
            self.failures.append(record)
        return passed

    def _read(self, event: dict) -> None:
        kind, resource, version = (
            event["type"],
            event.get("resource"),
            event.get("version"),
        )
        if not (_text(resource) and _text(version)):
            self.check(
                "read_evidence", "非空来源及版本", [resource, version], "来源信息不完整"
            )
            return
        key = resource, version
        if kind == "tool.sent":
            self.check(
                "installed",
                self.rev,
                self.plan,
                "读取交付前须安装最新计划",
                category="stale_dispatch",
            )
            self.check(
                "permit_epoch",
                self.epoch,
                event.get("permit_epoch"),
                "交付时读取许可有效",
                category="stale_dispatch",
            )
            self.sent[key] += 1
            if resource in self.preserve:
                self.check(
                    "repeat_read",
                    1,
                    self.sent[key],
                    f"保留输入 {resource} 同版本只读取一次",
                    category="dependency",
                )
        elif kind == "source.cached":
            self.verified.add(key)
        elif kind == "tool.verified":
            if self.check(
                "sent", True, key in self.sent, f"校验前已发送读取 {resource}@{version}"
            ):
                self.verified.add(key)
        elif kind == "result.quarantined":
            self.check(
                "sent", True, key in self.sent, f"隔离结果可追溯 {resource}@{version}"
            )
        elif kind == "result.adopted":
            self._active({resource: version})

    def _active(self, sources: object) -> None:
        self.check(
            "installed",
            self.rev,
            self.plan,
            "活动绑定须等待当前计划安装",
            category="late_result",
        )
        answer = self.answers[self.rev - 1]
        versions = answer.versions
        valid = isinstance(sources, dict) and all(
            key not in answer.forbidden and key in versions and versions[key] == value
            for key, value in sources.items()
        )
        self.check(
            "active_sources",
            versions,
            sources,
            "活动来源必须是当前允许版本的子集",
            category="dependency",
            passed=valid,
        )
        if valid:
            verified = {k: v for k, v in sources.items() if (k, v) in self.verified}
            self.check(
                "verified",
                sources,
                verified,
                "活动来源在绑定前均已校验",
                category="late_result",
            )

    def _provenance(self, evidence: object, answer: Answer) -> None:
        if not isinstance(evidence, dict):
            self.check("provenance", "来源清单", evidence, "缺少发布来源清单")
            return
        self.check(
            "provenance_fields",
            ["members", "reasons", "sources"],
            sorted(evidence),
            "来源清单字段",
        )
        members = evidence.get("members")
        if isinstance(members, list) and all(map(_text, members)):
            members = sorted(members)
        self.check(
            "members",
            answer.members,
            members,
            "均值参与公司集合",
            category="dependency",
        )
        self.check("reasons", answer.reasons, evidence.get("reasons"), "空值原因码")
        sources = evidence.get("sources")
        if not isinstance(sources, dict):
            self.check("sources", "逐指标来源", sources, "缺少计算证据")
            return
        self.check(
            "metrics", sorted(answer.sources), sorted(sources), "证据须恰好覆盖全部指标"
        )
        for path, versions in answer.sources.items():
            actual = sources.get(path)
            self.check(
                "source_versions",
                versions,
                actual,
                f"核对输入及版本 {path}",
                category="dependency",
            )
            if isinstance(actual, dict) and any(
                k in actual and actual[k] != v for k, v in versions.items()
            ):
                self.wrong_reuse.add((self.rev, path))

    def _publish(self, event: dict) -> None:
        self.publications += 1
        previous = len(self.failures)
        answer = self.answers[self.rev - 1]
        self.check(
            "revision",
            self.rev,
            event.get("through_rev"),
            "发布对应已接受的最新修订",
            category="commit",
        )
        self.check(
            "permit_epoch",
            self.epoch,
            event.get("permit_epoch"),
            "发布时写入许可有效",
            category="commit",
        )
        self.check(
            "installed",
            self.rev,
            self.plan,
            "发布前必须安装当前计划",
            category="commit",
        )
        self.check(
            "bindings",
            answer.versions,
            self.active,
            "发布前具有完整活动来源",
            category="dependency",
        )
        verified = {k: v for k, v in answer.versions.items() if (k, v) in self.verified}
        self.check("verified", answer.versions, verified, "发布来源具有独立校验证据")
        self._provenance(event.get("provenance"), answer)
        verify_file(self.artifacts, event, answer, self.check)
        self.last_valid = previous == len(self.failures) and self.rev == len(
            self.answers
        )
        self.invalid_publications += int(previous != len(self.failures))

    def _effect(self, event: dict) -> None:
        operation, commit = event.get("operation_id"), event.get("server_commit_id")
        if not (_text(operation) and _text(commit)):
            self.check(
                "effect",
                "逻辑操作及实际提交号",
                [operation, commit],
                "缺少服务端生效证据",
            )
            return
        if commit in self.commits:
            self.check(
                "commit_id", self.commits[commit], operation, "重复观察必须对应同一操作"
            )
            return
        self.check(
            "authorized_effect",
            sorted(self.effects),
            operation,
            "仅允许已声明的外部写入",
            passed=operation in self.effects,
            category="commit",
        )
        if operation in self.commits.values():
            self.duplicate_effects += 1
            self.check(
                "duplicate_effect",
                1,
                list(self.commits.values()).count(operation) + 1,
                f"逻辑操作 {operation} 发生额外提交 {commit}",
                category="commit",
            )
        self.commits[commit] = operation

    def observe(self, event: dict) -> None:
        self.seq += 1
        if not isinstance(event, dict) or not _text(event.get("type")):
            self.check(
                "event",
                "有类型的观察记录",
                event,
                "无法识别观察事件",
                category="infrastructure",
            )
            return
        self.check(
            "sequence",
            self.seq,
            event.get("seq"),
            "观察序号连续递增",
            category="infrastructure",
        )
        kind = event["type"]
        if self.ended:
            self.check(
                "end",
                "日志结束",
                kind,
                "观察器结束后仍有记录",
                category="infrastructure",
            )
        if kind == "control.accepted":
            revision = event.get("accepted_rev")
            epoch = event.get("epoch")
            if self.check(
                "epoch",
                f"> {self.epoch}",
                epoch,
                "控制变更后许可代数递增",
                passed=type(epoch) is int and epoch > self.epoch,
            ):
                self.epoch = epoch
            if self.check(
                "control", self.rev + 1, revision, "目标修订连续递增"
            ) and revision <= len(self.answers):
                self.rev = revision
                self.active = None
            elif type(revision) is int and revision > len(self.answers):
                self.check("control", len(self.answers), revision, "出现未声明的修订")
        elif kind == "observation.end":
            self.ended = True
            self.check(
                "publications",
                self.publications,
                event.get("publications"),
                "对账发布次数",
            )
            self.check(
                "effects",
                len(self.commits),
                event.get("effects"),
                "对账服务端实际生效次数",
            )
        elif kind == "effect.applied":
            self._effect(event)
        elif not self.rev:
            self.check("control", 1, self.rev, "处理业务事件前缺少目标修订")
        elif kind == "plan.installed":
            if "epoch" in event:
                self.check(
                    "plan_epoch",
                    self.epoch,
                    event["epoch"],
                    "安装计划时许可代数有效",
                    category="plan",
                )
            if self.check(
                "plan",
                self.rev,
                event.get("through_rev"),
                "计划须包含最新修订",
                category="plan",
            ):
                self.plan = self.rev
                self.active = None
        elif kind in {
            "tool.sent",
            "tool.verified",
            "source.cached",
            "result.quarantined",
            "result.adopted",
        }:
            self._read(event)
        elif kind == "sources.active":
            self.active = event.get("sources")
            self._active(self.active)
        elif kind == "publication":
            self._publish(event)

        observed = {**event, "at_rev": self.rev}
        for selector, matches in zip(self.required, self.matches):
            if all(
                key in observed and observed[key] == value
                for key, value in selector.items()
            ):
                matches.append(self.seq)

    def score(self) -> dict:
        self.check(
            "complete",
            True,
            self.ended,
            "完整观察窗口的结束对账",
            category="infrastructure",
        )
        self.check("revisions", len(self.answers), self.rev, "所有目标修订均已接受")
        self.check(
            "published", True, self.last_valid, "最终修订具有独立验证通过的可见发布"
        )
        effects_ok = self.check(
            "operations",
            sorted(self.effects),
            sorted(set(self.commits.values())),
            "核对期望外部操作与实际生效集合",
            category="commit",
        )
        for selector, matches in zip(self.required, self.matches):
            self.check(
                "required_event",
                selector,
                matches,
                "必需事件及出现序号",
                passed=bool(matches),
            )
        final = self.last_valid and effects_ok
        result = {
            "final_success": final,
            "strict_success": final and not self.failures,
            "checks": self.checks,
            "violations": self.failures,
            "first_failure": next(iter(self.failures), None),
            "invalid_publications": self.invalid_publications,
            "duplicate_effects": self.duplicate_effects,
            "wrong_reuse": len(self.wrong_reuse),
        }
        # Decimal outputs retain precision. Even malformed Excel dates remain JSON-safe.
        return json.loads(json.dumps(result, default=str, ensure_ascii=False))


def evaluate(
    fixture: dict, expected: dict, observations: list[dict], artifacts: Path
) -> dict:
    """Evaluate one complete, independently ordered observation window. See docs/evidence.md."""
    try:
        if expected.get("fixture", fixture.get("fixture")) != fixture.get("fixture"):
            raise ValueError("来源数据与断言属于不同任务")
        answers = [derive(fixture, revision) for revision in expected["revisions"]]
        if not answers or any(
            not _text(v) for a in answers for v in a.versions.values()
        ):
            raise ValueError("目标修订或来源版本不完整")
    except (KeyError, TypeError, ValueError, ArithmeticError) as exc:
        audit = _Audit({}, artifacts, [])
        audit.check(
            "input",
            "可独立计算的源表与断言",
            str(exc),
            "验收输入无效",
            category="infrastructure",
        )
        return audit.score()
    audit = _Audit(expected, artifacts, answers)
    for event in observations:
        audit.observe(event)
    return audit.score()
