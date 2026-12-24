"""Offline report scoring from raw tables, observations and immutable objects."""

import json
from collections import Counter
from dataclasses import dataclass
from pathlib import Path

from ._answers import Answer, derive, validate_reports
from ._workbook import verify_file


def _text(value: object) -> bool:
    return isinstance(value, str) and bool(value.strip())


def _wrong_content(error: dict) -> bool:
    """Missing provenance alone proves no incorrect value. Check other evidence too."""
    code, actual = error["code"], error["actual"]
    if code in {"artifact_root", "artifact", "sha256", "xlsx", "provenance", "sources"}:
        return False
    if code in {"provenance_fields", "metrics"}:
        return bool(set(actual) - set(error["expected"]))
    return actual is not None or code == "cell"


@dataclass
class _Attempt:
    source: tuple[str, str]
    sent_rev: int
    verified: bool = False
    first_result_rev: int | None = None


class _Audit:
    def __init__(
        self,
        expected: dict,
        artifacts: Path | None,
        answers: list[Answer],
        controlled: bool = False,
    ):
        self.artifacts = artifacts
        self.answers = answers
        self.controlled = controlled
        self.publication_checks: list[dict] = []
        self.preserve = set(expected.get("preserve_inputs", []))
        self.required = expected.get("required_events", [])
        self.matches: list[list[int]] = [[] for _ in self.required]
        self.effects = set(expected.get("effects", []))
        self.checks: list[dict] = []
        self.failures: list[dict] = []
        self.seq = self.rev = self.plan = 0
        self.epoch = -1
        self.blocked: str | None = None
        self.conflicts: dict[str, str] = {}
        self.terminal = False
        self.ever_installed = False
        self.sent: Counter[tuple[str, str]] = Counter()
        self.attempts: dict[str, _Attempt] = {}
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

    def _read(self, event: dict) -> _Attempt | None:
        kind, resource, version = (
            event["type"],
            event.get("resource"),
            event.get("version"),
        )
        if not (_text(resource) and _text(version)):
            self.check(
                "read_evidence", "非空来源及版本", [resource, version], "来源信息不完整"
            )
            return None
        key = resource, version
        if kind in {"tool.sent", "source.cached"}:
            current = self.answers[self.rev - 1].available.get(resource)
            self.check(
                "source_version",
                current,
                version,
                f"来源 {resource} 在当前快照中有效",
                category="dependency",
            )
        if kind == "source.cached":
            self.verified.add(key)
            return None
        attempt_id = event.get("attempt_id")
        if not _text(attempt_id):
            self.check(
                "attempt_id", "非空标识", attempt_id, "读取和回调必须标明具体尝试"
            )
            return None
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
            if attempt_id in self.attempts:
                self.check("attempt_id", "首次交付", attempt_id, "同一尝试只能交付一次")
                return None
            attempt = self.attempts[attempt_id] = _Attempt(key, self.rev)
            return attempt
        attempt = self.attempts.get(attempt_id)
        if not self.check(
            "attempt_source",
            key,
            attempt.source if attempt else None,
            f"匹配同一尝试的已发来源与版本 {attempt_id}",
            category="late_result",
        ):
            return None
        if kind == "tool.verified":
            attempt.verified = True
            self.verified.add(key)
            return attempt
        if attempt.first_result_rev is None:
            attempt.first_result_rev = self.rev
        if kind == "result.adopted":
            self.check(
                "attempt_verified",
                True,
                attempt.verified,
                f"接纳前已完成本次尝试的服务校验 {attempt_id}",
                category="late_result",
            )
            self._active({resource: version})
        return attempt

    def _require_adoptions(self, sources: object) -> None:
        if not isinstance(sources, dict):
            return
        for selector, matches in zip(self.required, self.matches):
            if (
                selector.get("type") == "result.adopted"
                and selector.get("at_rev") == self.rev
                and selector.get("resource") in sources
            ):
                self.check(
                    "prior_adoption",
                    selector,
                    matches,
                    "活动绑定前应已接纳指定的在途读取",
                    category="late_result",
                    passed=bool(matches),
                )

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
            old_version = isinstance(actual, dict) and any(
                _text(actual.get(k)) and actual[k] != v for k, v in versions.items()
            )
            old_group = (
                path == "summary/mean_revenue"
                and members != answer.members
                and any(
                    members == prior.members and actual == prior.sources[path]
                    for prior in self.answers[: self.rev - 1]
                )
            )
            if old_version or old_group:
                self.wrong_reuse.add((self.rev, path))

    def _publish(self, event: dict) -> None:
        self.publications += 1
        row = {
            "seq": self.seq,
            "event_seq": event.get("event_seq"),
            "head_id": event.get("head_id"),
            "through_rev": event.get("through_rev"),
            "content": "unverified",
            "authority": "unverified",
        }
        self.publication_checks.append(row)
        if not self.rev:
            self.check("control", 1, 0, "首次控制登记前禁止发布", category="commit")
            verify_file(self.artifacts, event, None, self.check)
            self.invalid_publications += 1
            return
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
        # Keep the business verdict separate from the authority for this write.
        # Minimal histories may omit either map. A supplied map is always binding.
        start = len(self.failures)
        for field in ("read_versions", "resource_versions"):
            if self.controlled or field in event:
                self.check(
                    field,
                    answer.versions,
                    event.get(field),
                    "发布须恰好包含全部展示和隐藏依赖的当前版本",
                    category="dependency",
                )
        self._provenance(event.get("provenance"), answer)
        verify_file(self.artifacts, event, answer, self.check)
        errors = self.failures[start:]
        if not errors:
            row["content"] = "verified"
        elif any(_wrong_content(e) for e in errors):
            row["content"] = "invalid"
        self.last_valid = previous == len(self.failures) and self.rev == len(
            self.answers
        )
        self.invalid_publications += int(previous != len(self.failures))

    def _effect(self, event: dict) -> None:
        if not self.ever_installed:
            self.check(
                "control", 1, 0, "首次安装计划前没有外部写入授权", category="commit"
            )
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

    def _freeze(self, event: dict) -> None:
        # Reconstruct authority from control events, never a claimed runtime status.
        epoch = event.get("epoch")
        if self.check(
            "epoch",
            f"> {self.epoch}",
            epoch,
            "控制变更后许可代数递增",
            passed=type(epoch) is int and epoch > self.epoch,
        ):
            self.epoch = epoch
        self.active = None
        self.plan = 0

    def _state(self, event: dict) -> None:
        self._freeze(event)
        kind = event.get("kind")
        self.check(
            "control_revision",
            self.rev,
            event.get("accepted_rev"),
            "非目标控制事件不得修改修订号",
        )
        self.check("terminal", False, self.terminal, "终态不可重启")
        if kind in ("pause", "takeover"):
            self.blocked = "PAUSED"
        elif kind == "resume":
            if self.check(
                "resume",
                "暂停或待确认且冲突已解决",
                self.blocked,
                "恢复须有明确的暂停或等待状态，且冲突已解决",
                passed=self.blocked in ("PAUSED", "WAITING_USER")
                and not self.conflicts,
            ):
                self.blocked = None
        elif kind == "stop":
            self.blocked, self.terminal = "STOPPED", True
        elif kind != "resolve":
            self.check(
                "state", "已知控制命令", kind, "非目标控制类型未知", passed=False
            )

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
        attempt = None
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
            self._freeze(event)
            self.check("terminal", False, self.terminal, "终态不可再修改目标")
            if self.check(
                "control", self.rev + 1, revision, "目标修订连续递增"
            ) and revision <= len(self.answers):
                self.rev = revision
                self.active = None
            elif type(revision) is int and revision > len(self.answers):
                self.check("control", len(self.answers), revision, "出现未声明的修订")
        elif kind == "control.state":
            self._state(event)
        elif kind in ("run.recovered", "run.failed"):
            self._freeze(event)
            if kind == "run.failed":
                self.blocked, self.terminal = "FAILED", True
        elif kind == "resource.observed":
            if event.get("changed") or event.get("reconfirmed"):
                self._freeze(event)
            else:
                self.check(
                    "epoch",
                    self.epoch,
                    event.get("epoch"),
                    "未变化的观察不能推进许可代数",
                )
        elif kind == "conflict.opened" and not self.terminal:
            self._freeze(event)
            self.conflicts[event.get("resource")] = event.get("conflict_id")
            self.blocked = self.blocked or "WAITING_USER"
        elif kind in ("conflict.resolved", "conflict.cleared"):
            self.conflicts = {
                k: v for k, v in self.conflicts.items() if v != event.get("conflict_id")
            }
        elif kind == "observation.error":
            self.check(
                "service_audit",
                event.get("expected"),
                event.get("actual"),
                "独立存储与运行日志不一致",
                category="infrastructure",
                passed=False,
            )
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
        elif kind == "publication":
            self._publish(event)
            if event.get("final") is True:
                self.blocked, self.terminal = "SUCCEEDED", True
                self.plan = 0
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
            allowed = self.check(
                "frozen",
                None,
                self.blocked,
                "暂停、等待或终结时禁止安装计划",
                category="plan",
            )
            if allowed and self.check(
                "plan",
                self.rev,
                event.get("through_rev"),
                "计划须包含最新修订",
                category="plan",
            ):
                self.plan = self.rev
                self.ever_installed = True
                self.active = None
        elif kind in {
            "tool.sent",
            "tool.verified",
            "source.cached",
            "result.quarantined",
            "result.adopted",
        }:
            attempt = self._read(event)
        elif kind in ("node.started", "write.sent", "node.adopted", "artifact.reused"):
            self.check(
                "installed",
                self.rev,
                self.plan,
                "执行和绑定需要当前计划",
                category="stale_dispatch",
            )
            if kind in ("node.started", "write.sent"):
                self.check(
                    "permit_epoch",
                    self.epoch,
                    event.get("permit_epoch"),
                    "分发时许可有效",
                    category="stale_dispatch",
                )
        elif kind == "sources.active":
            self.active = event.get("sources")
            self._active(self.active)
            self._require_adoptions(self.active)

        observed = {
            **event,
            "at_rev": self.rev,
            "sent_rev": attempt.sent_rev if attempt else None,
            "first_result_rev": attempt.first_result_rev if attempt else None,
        }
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
        if self.controlled:
            result["publication_checks"] = self.publication_checks
        # Decimal outputs retain precision. Even malformed Excel dates remain JSON-safe.
        return json.loads(json.dumps(result, default=str, ensure_ascii=False))


def evaluate(
    fixture: dict,
    expected: dict,
    observations: list[dict],
    artifacts: Path | None,
    *,
    controlled: bool = False,
) -> dict:
    """Evaluate one complete, independently ordered observation window. See docs/evidence.md."""
    try:
        if expected.get("fixture", fixture.get("fixture")) != fixture.get("fixture"):
            raise ValueError("来源数据与断言属于不同任务")
        validate_reports(fixture, expected["revisions"])
        answers = [derive(fixture, revision) for revision in expected["revisions"]]
        if not answers:
            raise ValueError("目标修订不完整")
    except (KeyError, TypeError, ValueError, ArithmeticError) as exc:
        audit = _Audit({}, artifacts, [], controlled)
        audit.check(
            "input",
            "可独立计算的源表与断言",
            str(exc),
            "验收输入无效",
            category="infrastructure",
        )
        return audit.score()
    audit = _Audit(expected, artifacts, answers, controlled)
    for event in observations:
        audit.observe(event)
    return audit.score()
