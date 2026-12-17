"""Pure synthetic workers. The coordinator alone issues actions and binds results."""

from decimal import Decimal, InvalidOperation, localcontext

from streampilot.core.journal import digest
from streampilot.planning.catalog import UNITS, Catalog
from streampilot.planning.goals import METRICS
from streampilot.planning.graph import TOOLS, templates, validate_graph
from streampilot.planning.validation import ProposalError

from .report import ReportDraft, render


def _require(valid: bool, code: str = "INVALID_RESULT") -> None:
    if not valid:
        raise ProposalError(code, "$.bindings", "节点输入、来源或许可与声明不一致")


def _decimal(value: object) -> Decimal:
    try:
        result = Decimal(str(value))
    except InvalidOperation as exc:
        raise ProposalError(
            "INVALID_NUMBER", "$.reports", "金额必须是有限十进制数"
        ) from exc
    if not result.is_finite() or abs(result.adjusted()) > 308:
        raise ProposalError("INVALID_NUMBER", "$.reports", "金额超出数值范围")
    return result


def _text(value: Decimal) -> str:
    number = format(value, "f")
    return number.rstrip("0").rstrip(".") if "." in number else number


def _fetch(node: dict, fixture: dict) -> dict:
    source = node["resource"]
    reports = fixture["reports"]
    raw = (
        reports.get(source)
        if isinstance(reports, dict)
        else next((r for r in reports if r["id"] == source), None)
    )
    _require(isinstance(raw, dict), "SOURCE_MISMATCH")
    report = {"version": "1", **raw}
    params = node["params"]
    _require(
        report["id"] == source
        and node["read_set"] == {source: report["version"]}
        and (report["company"], report["fy"]) == (params["company"], params["fy"])
        and digest({"unit": fixture["unit"], **report}) == params["source_digest"],
        "SOURCE_MISMATCH",
    )
    return report


def _parse(raw: dict, unit: str) -> dict:
    return {
        **raw,
        "unit": unit,
        "revenue": _text(_decimal(raw["revenue"])),
        "gross_profit": _text(_decimal(raw["gross_profit"])),
    }


def _metric(tool: str, params: dict, data: dict) -> dict:
    symbol, fy = params["company"], params["fy"]
    now = data[f"parse/{symbol}/{fy}"]
    revenue = Decimal(now["revenue"])
    amount = None
    if tool == "revenue":
        amount = revenue * UNITS[now["unit"]] / UNITS[params["unit"]]
    elif tool == "margin" and revenue:
        amount = Decimal(now["gross_profit"]) / revenue
    elif tool == "yoy":
        previous = Decimal(data[f"parse/{symbol}/{fy - 1}"]["revenue"])
        if previous:
            amount = revenue / previous - 1
    return {
        "source_id": now["id"],
        "value": None if amount is None else _text(amount),
        "reason": "ZERO_DENOMINATOR" if amount is None else None,
    }


def _mean(params: dict, data: dict) -> dict:
    total = Decimal(0)
    for symbol in params["members"]:
        report = data[f"parse/{symbol}/{params['fy']}"]
        total += Decimal(report["revenue"]) * UNITS[report["unit"]]
    value = total / UNITS[params["unit"]] / len(params["members"])
    return {**params, "value": _text(value)}


def _layout(params: dict, data: dict) -> dict:
    mean = data["mean_latest"]
    sources = {"summary/mean_revenue": mean["sources"]}
    reasons = {}
    rows = {}
    goal = params["goal"]
    for company, selection in goal["entities"].items():
        for fy in selection["display_years"]:
            key = f"{company}/{fy}"
            row = {
                "company": company,
                "fy": fy,
                "unit": goal["unit"],
                **dict.fromkeys(METRICS),
                "note": params["user_notes"].get(key),
            }
            for metric in selection["metrics"]:
                result = data[f"{TOOLS[metric]}/{key}"]
                row["source_id"] = result["source_id"]
                row[metric] = result["value"]
                path = f"{key}/{metric}"
                sources[path] = result["sources"]
                if result["reason"]:
                    reasons[path] = result["reason"]
            rows[key] = row
    return {
        "rows": rows,
        "summary": {
            "fy": mean["fy"],
            "company_count": len(mean["members"]),
            "mean_revenue": mean["value"],
            "unit": mean["unit"],
        },
        "provenance": {
            "sources": sources,
            "members": mean["members"],
            "reasons": reasons,
        },
        "as_of": goal["as_of"],
    }


def _inputs(node: dict, bindings: dict, permit: dict | None) -> dict:
    data = {}
    hashes = {}
    reads = {}
    for dep in node["deps"]:
        item = bindings.get(dep)
        _require(
            item is not None and item.get("digest") == digest(item.get("value")),
            "INPUT_CHANGED",
        )
        data[dep] = value = item["value"]
        hashes[dep] = item["digest"]
        _require(isinstance(value, dict), "INVALID_RESULT")
        sources = (
            {value["id"]: value.get("version")}
            if "id" in value
            else value.get("sources")
        )
        _require(
            isinstance(sources, dict)
            and all(node["read_set"].get(k) == v for k, v in sources.items()),
            "UNDECLARED_READ",
        )
        reads.update(sources)
    if node["effect_class"] != "read":
        _require(reads == node["read_set"], "UNDECLARED_READ")
    if permit is not None:
        _require(
            all(
                permit.get(k) == node[k]
                for k in ("node_id", "generation", "effect_class", "input_hash")
            )
            and permit.get("resource_versions") == node["read_set"]
            and permit.get("inputs") == hashes,
            "INPUT_CHANGED",
        )
    return data


def execute_node(
    node: dict, bindings: dict, fixture: dict, *, permit: dict | None = None
) -> dict:
    """Compute one private JSON value after dispatch. Only fetch can access the fixture."""
    tool = node["tool"]
    if tool not in ("fetch", "parse", "render", "mean_latest", *TOOLS.values()):
        raise ProposalError(
            "UNKNOWN_TOOL", "$.node.tool", "计算执行器不支持该工具或发布"
        )
    _require(
        node["effect_class"] == ("read" if tool == "fetch" else "compute")
        and not node["write_set"],
        "WRITE_DENIED",
    )
    if tool == "fetch":
        _require(not node["deps"] and node["params"].get("grant"), "READ_DENIED")
        if permit is not None:
            _require(
                permit.get("resource") == node["resource"]
                and permit.get("version") == node["read_set"].get(node["resource"]),
                "SOURCE_MISMATCH",
            )
    data = _inputs(node, bindings, permit)
    if tool == "fetch":
        return _fetch(node, fixture)
    return _compute(node, data)


def _compute(node: dict, data: dict) -> dict:
    tool = node["tool"]
    params = node["params"]
    if tool == "parse":
        return _parse(next(iter(data.values())), params["unit"])
    if tool == "render":
        return _layout(params, data)
    with localcontext() as context:
        context.prec = 40
        if tool == "mean_latest":
            result = _mean(params, data)
        else:
            result = _metric(tool, params, data)
    return {**result, "sources": dict(node["read_set"])}


def prepare_draft(
    state: dict, fixture: dict, *, permit: dict | None = None
) -> ReportDraft:
    """Verify the installed templates and bound inputs before rendering private bytes."""
    validate_graph(state["nodes"])
    obs = state["observation"]
    catalog = Catalog(fixture, seals=obs.get("source_digests"))
    expected, _ = templates(state["goal"], catalog, obs)
    actual = [
        {k: v for k, v in n.items() if k not in ("generation", "input_hash")}
        for n in state["nodes"]
    ]
    _require(
        expected == actual
        and state["bindings"].keys() == {n["node_id"] for n in expected[:-1]},
        "INVALID_GRAPH",
    )
    bindings = state["bindings"]
    if permit is not None:
        publication = state["nodes"][-1]
        _require(
            all(permit.get(k) == state[k] for k in ("run_id", "epoch", "plan_version"))
            and permit.get("through_rev") == state["applied_rev"]
            and permit.get("previous_head") == state["head_id"]
            and permit.get("notes_etag") == obs["notes_etag"]
            and all(
                permit.get(k) == publication[k]
                for k in ("node_id", "effect_class", "generation", "input_hash")
            )
            and permit.get("resource_versions") == publication["read_set"]
            and permit.get("inputs") == {"render": bindings["render"]["digest"]},
            "INPUT_CHANGED",
        )
    for node in state["nodes"][:-1]:
        item = bindings[node["node_id"]]
        value = item["value"]
        _require(
            digest(value) == item["digest"]
            and item["generation"] == node["generation"],
            "INPUT_CHANGED",
        )
        if node["tool"] == "fetch":
            _require(
                digest({"unit": catalog.unit, **value})
                == node["params"]["source_digest"]
                and item["source_ids"] == node["read_set"],
                "SOURCE_MISMATCH",
            )
        else:
            _require(
                digest(_compute(node, _inputs(node, bindings, None))) == item["digest"]
            )
    return render(bindings["render"]["value"])
