"""Closed business operations. A model has no capability to name files or tools."""

import re
from copy import deepcopy
from unicodedata import normalize

from . import goals
from .catalog import Catalog
from .validation import ProposalError, array, fields

PAYLOADS = {"patch": "changes", "replace": "goal", "clarify": "question"}
OPS = {
    "add_entity": ("entity", "years", "metrics"),
    "remove_entity": ("entity",),
    "replace_entity": ("from", "to", "inherit"),
    "set_years": ("entity", "years"),
    "add_metric": ("entity", "metric"),
    "remove_metric": ("entity", "metric"),
    "set_summary": ("summary",),
    "set_unit": ("unit",),
}


class Clarification(Exception):
    def __init__(self, question: str):
        super().__init__(question)
        self.question = question


def _question(value: object, path: str) -> str:
    """Permit one plain-language question or polite request, never a command."""
    text = normalize("NFKC", value.strip()) if isinstance(value, str) else ""
    # A natural choice can be "from the listed companies". A projection
    # followed by a bare relation name is outside this question grammar.
    command = re.search(
        r"\b(?:(?:truncate|drop|alter|create)\s+(?:table|view|database|index)|"
        r"insert\s+into|delete\s+from|update\s+\w+\s+set|"
        r"select +[\w.,]+(?: +[\w.,]+)* +from +"
        r"(?!(?:the|these|those|this|that|a|an|my|your|our) +\w)\w+|"
        r"exec|eval|import)\b",
        text,
        re.IGNORECASE | re.ASCII,
    )
    question = re.search(
        r"请|哪|吗|呢|什么|是否|还是|如何|多少|几[年家]|[\u3400-\u9fff].*\?$", text
    )
    english = re.match(
        r"(?:please|which|what|when|how|is|are|do|can|could|should|would|may)\b",
        text,
        re.IGNORECASE,
    )
    if (
        not re.fullmatch(r"[\w 。、：《》‘’“”\-.,!:%()]+\??", text)
        or re.search(r"[a-zA-Z_]\w*\(", text, re.ASCII)
        or not re.fullmatch(r"(?:[^()]|\([^()]+\))*", text)
        or command
        or not (question or english)
    ):
        raise ProposalError("INVALID_QUESTION", path, "需要单个纯文本问题")
    return value.strip()


def validate(
    raw: dict, version: int, through: int, path: str, strategy: str | None
) -> str:
    fields(
        raw,
        path,
        {"schema_version", "base_plan_version", "through_rev", "strategy"},
        tuple(PAYLOADS.values()),
    )
    for name, expected in (
        ("schema_version", 1),
        ("base_plan_version", version),
        ("through_rev", through),
    ):
        if type(raw[name]) is not int or raw[name] != expected:
            raise ProposalError("VERSION_MISMATCH", f"{path}.{name}", "提案版本不匹配")
    kind = raw["strategy"]
    if (
        not isinstance(kind, str)
        or kind not in PAYLOADS
        or (strategy and kind not in (strategy, "clarify"))
    ):
        raise ProposalError("INVALID_STRATEGY", path + ".strategy", "策略与请求不一致")
    if {k for k in PAYLOADS.values() if raw.get(k) is not None} != {PAYLOADS[kind]}:
        raise ProposalError("INVALID_PAYLOAD", path, "提案应恰好携带一种匹配的非空载荷")
    if kind == "clarify":
        raise Clarification(_question(raw["question"], path + ".question"))
    return kind


def _operation(change: dict, path: str) -> str:
    op = change.get("op") if isinstance(change, dict) else None
    if not isinstance(op, str) or op not in OPS:
        raise ProposalError("UNKNOWN_OPERATION", path + ".op", "未知目标变更操作")
    fields(change, path, {"op", *OPS[op]})
    return op


def patch(
    base: dict | None, changes: list, catalog: Catalog, path: str
) -> tuple[dict, set[str]]:
    target = (
        deepcopy(base)
        if base
        else {"entities": {}, "summary": goals.summary({}, catalog, path)}
    )
    entities = target["entities"]
    removed = set()
    if len(array(changes, path, empty=True)) > 32:
        raise ProposalError("CHANGE_LIMIT", path, "最多允许 32 个变更")
    for i, c in enumerate(changes):
        key = f"{path}[{i}]"
        op = _operation(c, key)
        if op == "set_summary":
            fields(c["summary"], key + ".summary", set(), ("metric", "members", "fy"))
            target["summary"] = goals.summary(
                {**target["summary"], **c["summary"]}, catalog, key + ".summary"
            )
            continue
        if op == "set_unit":
            target["unit"] = goals.unit(c["unit"], key + ".unit")
            continue
        name = "from" if op == "replace_entity" else "entity"
        symbol = catalog.symbol(c[name], f"{key}.{name}")
        if (symbol in entities) == (op == "add_entity"):
            raise ProposalError(
                "ENTITY_CONFLICT", f"{key}.{name}", "新增公司已存在或目标公司不存在"
            )
        if op == "add_entity":
            entities[symbol] = goals.scope(
                {"display_years": c["years"], "metrics": c["metrics"]}, key
            )
        elif op in ("replace_entity", "remove_entity"):
            members = target["summary"]["members"]
            if op == "replace_entity":
                other = catalog.symbol(c["to"], key + ".to")
                inherit = array(c["inherit"], key + ".inherit")
                if (
                    len(inherit) != 2
                    or "metrics" not in inherit
                    or "display_years" not in inherit
                ):
                    raise ProposalError(
                        "INVALID_INHERIT",
                        key + ".inherit",
                        "只能继承展示年份与指标各一次",
                    )
                if other in entities:
                    raise ProposalError(
                        "ENTITY_CONFLICT", key + ".to", "替换目标已存在"
                    )
                entities[other] = entities[symbol]
                if members is not None and symbol in members:
                    members[members.index(symbol)] = other
            elif members is not None and symbol in members:
                members.remove(symbol)
            removed.add(symbol)
            del entities[symbol]
        elif op == "set_years":
            entities[symbol]["display_years"] = goals.years(c["years"], key + ".years")
        else:
            m = goals.metric(c["metric"], key + ".metric")
            metrics = entities[symbol]["metrics"]
            if op == "add_metric":
                if m not in metrics:
                    metrics.append(m)
            elif m in metrics:
                metrics.remove(m)
            else:
                raise ProposalError(
                    "METRIC_CONFLICT", key + ".metric", "待删除的指标不存在"
                )
    if not entities and target["summary"]["members"] == []:
        # Withdrawing the last explicit member clears its membership, too.
        target["summary"]["members"] = None
    return target, removed
