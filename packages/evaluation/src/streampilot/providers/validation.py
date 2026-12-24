"""Apply the exact closed wire schema before the more permissive domain compiler."""

from streampilot.planning import (
    Clarification,
    ProposalError,
    parse_proposal,
    proposal_schema,
)
from streampilot.planning.proposals import validate
from streampilot.planning.validation import fields


def _check(value: object, schema: dict, path: str) -> None:
    # The only unions in proposal_schema are tagged by strategy or op. Match
    # that tag before descending so an error path never includes unknown keys.
    if "anyOf" in schema:
        variants = schema["anyOf"]
        strategy = "strategy" in variants[0]["properties"]
        key = "strategy" if strategy else "op"
        if isinstance(value, dict):
            for variant in variants:
                if value.get(key) in variant["properties"][key]["enum"]:
                    _check(value, variant, path)
                    return
        code = "INVALID_STRATEGY" if strategy else "UNKNOWN_OPERATION"
        raise ProposalError(code, f"{path}.{key}", "未登记的提案类型")
    kind = schema["type"]
    if isinstance(kind, list):
        if value is None and "null" in kind:
            return
        kind = kind[0]
    if kind == "object":
        fields(value, path, set(schema["required"]))
        for key, child in schema["properties"].items():
            _check(value[key], child, f"{path}.{key}")
    elif kind == "array" and isinstance(value, list):
        for i, item in enumerate(value):
            _check(item, schema["items"], f"{path}[{i}]")
    elif (
        kind == "string"
        and isinstance(value, str)
        or kind == "integer"
        and type(value) is int
    ):
        if "enum" in schema and value not in schema["enum"]:
            raise ProposalError("INVALID_VALUE", path, "字段值不在允许范围内")
    else:
        raise ProposalError("TYPE", path, "提案字段类型无效")


def proposal(text: str, snapshot: dict) -> dict:
    value = parse_proposal(text)
    strategy = snapshot["strategy"]
    _check(value, proposal_schema(strategy), "$")
    for item in value["proposals"]:
        if item["strategy"] == "clarify":
            # A legal question can still include arbitrary private model data.
            # Validate the original first. Store only a public request for input.
            rev = snapshot["accepted_rev"]
            try:
                validate(
                    item, snapshot["plan_version"], rev, "$.proposals[0]", strategy
                )
            except Clarification:
                item["question"] = (
                    f"请确认第 {rev} 条修订中的公司、展示年份、指标、汇总范围和金额单位。"
                )
    return value
