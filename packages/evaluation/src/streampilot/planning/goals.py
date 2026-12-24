"""Domain sets and defaults. Shown periods and required sources are distinct."""

from .catalog import UNITS, Catalog, fiscal_year
from .validation import ProposalError, array, fields, unique

METRICS = ("revenue", "gross_margin", "revenue_yoy")


def years(raw: object, path: str) -> list[int]:
    return unique([fiscal_year(y, path) for y in array(raw, path)], path)


def metric(name: object, path: str) -> str:
    if name not in METRICS:
        raise ProposalError("UNKNOWN_METRIC", path, "指标未注册")
    return name


def scope(raw: dict, path: str) -> dict:
    fields(raw, path, {"display_years", "metrics"})
    names = [
        metric(v, path + ".metrics") for v in array(raw["metrics"], path + ".metrics")
    ]
    unique(names, path + ".metrics")
    return {
        "display_years": years(raw["display_years"], path + ".display_years"),
        "metrics": [m for m in METRICS if m in names],
    }


def summary(raw: dict, catalog: Catalog, path: str) -> dict:
    fields(raw, path, set(), ("metric", "members", "fy"))
    if raw.get("metric", "mean_revenue") != "mean_revenue":
        raise ProposalError("UNKNOWN_METRIC", path + ".metric", "只支持营收算术平均值")
    members = raw.get("members")
    if members is not None:
        key = path + ".members"
        members = unique([catalog.symbol(v, key) for v in array(members, key)], key)
    fy = raw.get("fy")
    if fy is not None:
        fiscal_year(fy, path + ".fy")
    return {"metric": "mean_revenue", "members": members, "fy": fy}


def unit(value: object, path: str) -> str:
    if not isinstance(value, str) or value not in UNITS:
        raise ProposalError("UNKNOWN_UNIT", path, "单位无法换算，请确认登记的单位")
    return value


def goal(raw: dict, catalog: Catalog, path: str, *, intermediate: bool = False) -> dict:
    fields(raw, path, {"entities"}, ("summary", "as_of", "unit", "user_owned_fields"))
    if raw.get("as_of", catalog.as_of) != catalog.as_of:
        raise ProposalError("INVALID_DATE", path + ".as_of", "日期与固定数据快照不一致")
    if raw.get("user_owned_fields", ["note"]) != ["note"]:
        raise ProposalError("OWNERSHIP", path + ".user_owned_fields", "备注由用户保留")
    key = path + ".entities"
    entries = raw["entities"]
    if isinstance(entries, dict):
        pairs = entries.items()
    else:
        pairs = []
        for item in array(entries, key, empty=intermediate):
            fields(item, key, {"entity", "display_years", "metrics"})
            pairs.append(
                (item["entity"], {k: v for k, v in item.items() if k != "entity"})
            )
    entities = {}
    for name, details in pairs:
        symbol = catalog.symbol(name, key)
        if symbol in entities:
            raise ProposalError("DUPLICATE", key, "同一公司登记多次")
        entities[symbol] = scope(details, key + "." + symbol)
    if not entities and not intermediate:
        raise ProposalError("EMPTY_GOAL", key, "至少需要一家公司")
    mean = summary(raw.get("summary", {}), catalog, path + ".summary")
    if mean["members"] is not None and set(mean["members"]) - entities.keys():
        raise ProposalError(
            "UNKNOWN_MEMBER", path + ".summary.members", "汇总成员必须在报告公司中"
        )
    return {
        "entities": dict(sorted(entities.items())),
        "summary": mean,
        "as_of": catalog.as_of,
        "unit": unit(raw.get("unit", catalog.unit), path + ".unit"),
        "user_owned_fields": ["note"],
    }


def normalize_goal(raw: dict, fixture: dict) -> dict:
    return goal(raw, Catalog(fixture, grants={}), "$.goal")
