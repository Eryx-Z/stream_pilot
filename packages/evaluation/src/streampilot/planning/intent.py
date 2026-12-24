"""Check narrow, explicit constraints against each normalized financial proposal."""

import re

from .catalog import Catalog
from .proposals import patch
from .validation import ProposalError

# A recorded rejection contains only the code and path. Use the same public
# question on replay without storing or reconstructing the rejected proposal.
MESSAGES = {
    "AMBIGUOUS_SCOPE": "请确认报告的公司、年度、指标和参与营收均值的公司。",
    "ENTITY_SCOPE": "请核对删除和替换的公司，新公司应继承展示年份与指标，其他要求不变。",
    "REFRESH_SCOPE": "重新核对来源时请保留原目标。",
    "SUMMARY_MEMBERS": "请按指令单独核对均值成员。",
    "SUMMARY_YEAR": "请保留汇总年度规则，最新共同财年应为动态选择。",
    "SUMMARY_SCOPE": "仅调整均值时请保留原明细和单位。",
    "UNIT_MISMATCH": "请按要求核对金额单位，千 U 对应 kU。",
    "UNIT_SCOPE": "仅换算金额时请保留原明细、比率和汇总范围。",
}


def rejection(code: str, path: str) -> ProposalError:
    return ProposalError(code, path, MESSAGES[code])


# Full requests only. A report year in a source check is not a display year.
_REFRESH = re.compile(
    r"(?:请|麻烦)?(?:按|按照|用|使用|根据|依据)"
    r"(?:刚刚?|最新|已|新)?(?:重述|修订|更正|修正)(?:后|过)?的?"
    r"(?:[一二两三四五六七八九十多0-9]+份)?(?:[0-9]{4}财?年)?"
    r"(?:报告|财报|年报|数据|报表),?(?:重新|再)?"
    r"(?:核对|复核|核实|校验|重算|重新出表)(?:原有|当前|现有)?的?"
    r"(?:营收同比|营业收入同比|同比|毛利率|营收|营业收入|均值|平均营收|报表|结果)?"
)
_RATIOS = {"同比": "revenue_yoy", "毛利率": "gross_margin"}
_ADD_RATIO = re.compile(
    r"(?:请)?(?:给|为)?(?P<names>.+?)(?:新增|添加|加上|补上|增加)(?P<label>同比|毛利率)"
)
_UNIT = re.compile(
    r"(?:请)?(?:把|将)?(?:全部|所有|报表|全表|明细(?:和|与|及|、)(?:均值|汇总|平均值))?的?"
    r"(?:金额(?:单位)?|单位)(?:都|均|统一|全部)?"
    r"(?:改为|改成|改回|换成|换为|换算成|换算为|设为|用|以)(?P<unit>千U|kU|U)"
    r"(?:表示|显示|展示)?(?:,(?:比率|比例|百分比|毛利率和同比)(?:保持)?不变)?"
)

# Match a complete company edit, never a company mentioned in a summary edit.
_NAME = r"[\w.:-]{1,64}?"
_DISPLAY = r"(?:展示要求|展示范围|(?:展示)?(?:年份|年度|财年|年)(?:和|与|及|、)指标)"
_PREVIOUS = r"(?:原有|原来|原|之前|此前|先前)?的?"
_REPLACE = re.compile(
    rf"请?(?:先?(?:删除|移除|去掉|删掉)(?P<drop>{_NAME})"
    r"(?:[,;；。](?:并|再|然后|同时)?|并|再|然后|同时))?"
    rf"(?:(?:把|将)?(?P<old>{_NAME})(?:替换|换)(?:为|成)(?P<new>{_NAME})"
    rf"|用(?P<target>{_NAME})替换(?P<source>{_NAME}))"
    rf"(?:(?:[,;；。]并?(?P<recipient>{_NAME})??|并?)"
    rf"(?:(?:继承|沿用|保留)(?P<owner>{_NAME})??{_PREVIOUS}{_DISPLAY}"
    rf"|(?:{_DISPLAY}|其他|其余)(?:保持)?不变))?"
)

_PERIOD = r"(?:最新(?:共同|可用)?(?:财年|年度|年)|[0-9]{4}财?年)"
_MEAN = (
    r"(?:平均(?:营收|营业收入|值)?|(?:(?:营收|营业收入)的?)?(?:算术)?(?:平均值|均值))"
)
# An independent summary clause can follow display instructions in the same message.
_LIST = re.compile(
    rf"(?:请)?(?:另外|另|单独|再)?(?:列出|列|给出|计算|显示|统计)"
    rf"(?P<names>.+?)的?(?P<period>{_PERIOD})?的?{_MEAN}"
)
_ONLY = re.compile(
    rf"(?:请)?{_MEAN}(?:只|仅)(?:算|包含|统计|包括)(?P<names>[^,]+?)"
    rf"(?:,(?:依然|仍)?(?:用|按)(?P<period>{_PERIOD})算?)?"
)
_JOIN = re.compile(
    rf"(?:请)?(?:把|将|让)?(?P<names>[^,]+?)(?:也|一并|一起)?"
    rf"(?:加入|参与|计入|算进|算入|纳入|加进)(?P<period>{_PERIOD})?{_MEAN}"
)
_ALL = re.compile(r"(?:(?:各家?|每家|全部|所有)(?:展示的?|所选的?)?|所选的?)公司")


def _members(names: str, catalog: Catalog) -> set[str] | None:
    """Resolve a complete list using only aliases in the authorized public catalog."""
    parts = re.split(r"或者|或|、|,|和|与|以及|及", names)
    symbols = {catalog.names.get(part.strip().casefold()) for part in parts}
    visible = catalog.authorized_years.keys()
    if names in {"它", "这家", "那家", "其中一家"} or (
        "或" in names and symbols <= visible
    ):
        # Empty means an unresolved choice. None means unrecognized syntax.
        return set()
    return symbols if symbols <= visible else None


def _normalize_latest(target: dict, catalog: Catalog) -> None:
    """A correct literal for a dynamic request must not pin later edits to this year."""
    summary = target["summary"]
    members = summary["members"] or list(target["entities"])
    if summary["fy"] is None or not members:
        return
    if summary["fy"] == catalog.summary_year(members, None):
        summary["fy"] = None


def _replacement(
    message: str, before: dict, catalog: Catalog, path: str
) -> tuple[dict, set[str]] | None:
    """Use the same inheritance contract for full proposals and equivalent patches."""
    if not (edit := _REPLACE.fullmatch(message)):
        return None
    names = [edit["old"] or edit["source"], edit["new"] or edit["target"]]
    if edit["drop"]:
        names.append(edit["drop"])
    symbols = [catalog.names.get(name.casefold()) for name in names]
    distinct = set(symbols)
    if len(distinct) != len(names) or not distinct <= catalog.authorized_years.keys():
        return None
    old, new, *drop = symbols
    for name, symbol in ((edit["owner"], old), (edit["recipient"], new)):
        if name and catalog.names.get(name.casefold()) != symbol:
            return None
    displayed = before["entities"]
    if old not in displayed or new in displayed or (drop and drop[0] not in displayed):
        return None
    changes = [{"op": "remove_entity", "entity": name} for name in drop]
    changes.append(
        {
            "op": "replace_entity",
            "from": old,
            "to": new,
            "inherit": ["display_years", "metrics"],
        }
    )
    expected, removed = patch(before, changes, catalog, path)
    if expected["summary"]["members"]:
        expected["summary"]["members"].sort()
    return expected, removed


def _field_path(request: dict, path: str, field: str) -> str:
    name = "unit" if field == "unit" else f"summary.{field}"
    if request["strategy"] == "replace":
        return f"{path}.{name}"
    for i, change in reversed(list(enumerate(request["changes"]))):
        if (
            field == "unit"
            and change["op"] == "set_unit"
            or (change["op"] == "set_summary" and field in change["summary"])
        ):
            return f"{path}[{i}].{name}"
    return path


def check_intent(
    text: object,
    before: dict | None,
    after: dict,
    removed: set[str],
    catalog: Catalog,
    request: dict,
    path: str,
    unresolved: dict[str, str],
) -> None:
    """Check the private candidate and carry unresolved choices across prefixes."""
    if not isinstance(text, str):
        return
    # Remove spacing around Chinese text without merging distinct ticker tokens.
    message = text.strip().rstrip("。.!！").replace("，", ",")
    message = re.sub(r"\s+", " ", message)
    message = re.sub(r" ?([\u3400-\u9fff。；;,、]) ?", r"\1", message)
    if command := _UNIT.fullmatch(message):
        if not before:
            raise rejection("AMBIGUOUS_SCOPE", path)
        wanted = "kU" if command["unit"] == "千U" else command["unit"]
        if after["unit"] != wanted:
            raise rejection("UNIT_MISMATCH", _field_path(request, path, "unit"))
        if removed or after != {**before, "unit": wanted}:
            raise rejection("UNIT_SCOPE", path)
        return
    if before and (replacement := _replacement(message, before, catalog, path)):
        expected, retired = replacement
        if expected["summary"]["fy"] is None:
            _normalize_latest(after, catalog)
        if after != expected or removed - retired:
            raise rejection("ENTITY_SCOPE", path)
        return
    if _REFRESH.fullmatch(message):
        if before is None:
            raise rejection("AMBIGUOUS_SCOPE", path)
        for label, metric in _RATIOS.items():
            if message.endswith(label) and not any(
                metric in row["metrics"] for row in before["entities"].values()
            ):
                if before != after or removed:
                    raise rejection("AMBIGUOUS_SCOPE", path)
                unresolved[metric] = path
        if before["summary"]["fy"] is None:
            _normalize_latest(after, catalog)
        if before != after or removed:
            raise rejection("REFRESH_SCOPE", path)
        return

    # A later delivered instruction may explicitly add an absent ratio.
    if unresolved and (added := _ADD_RATIO.fullmatch(message)):
        metric = _RATIOS[added["label"]]
        displayed = {
            k for k, row in after["entities"].items() if metric in row["metrics"]
        }
        if (
            metric in unresolved
            and displayed
            and displayed == _members(added["names"], catalog)
        ):
            del unresolved[metric]

    # Match the whole member edit, or the final independent mean clause.
    # Never collect company mentions from the surrounding display instructions.
    clause = re.split(rf"[。;；]|,(?=另|单独|{_MEAN}(?:只|仅))", message)[-1]
    join = _JOIN.fullmatch(clause)
    match = join or _ONLY.fullmatch(clause) or _LIST.fullmatch(clause)
    if not match:
        return
    only_summary = before is not None and message == clause
    scope_changed = only_summary and (
        removed
        or before["entities"] != after["entities"]
        or before["unit"] != after["unit"]
    )
    names = match["names"]
    if _ALL.fullmatch(names.strip()):
        members = None
        # Only dynamic all-company instructions allow this equivalence. A
        # named list remains fixed even if it happens to cover today's display.
        if after["summary"]["members"] == sorted(after["entities"]):
            after["summary"]["members"] = None
    else:
        members = _members(names, catalog)
        if members is None:
            return
        if not members or (join and not before):
            if (
                scope_changed
                or only_summary
                and before["summary"]["fy"] != after["summary"]["fy"]
            ):
                raise rejection("AMBIGUOUS_SCOPE", path)
            unresolved["members"] = _field_path(request, path, "members")
            return
    previous = before["summary"] if before else {}
    summary = after["summary"]
    actual = summary["members"]
    if join:
        if members and before:
            members.update(previous["members"] or before["entities"])
        if actual is None and members == after["entities"].keys():
            members = None
    if actual != (sorted(members) if members else None):
        raise rejection("SUMMARY_MEMBERS", _field_path(request, path, "members"))
    period = match["period"]
    year = previous.get("fy")
    if period:
        year = None if period.startswith("最新") else int(period[:4])
    if period or only_summary:
        if year is None:
            _normalize_latest(after, catalog)
        if summary["fy"] != year:
            raise rejection("SUMMARY_YEAR", _field_path(request, path, "fy"))
    if scope_changed:
        raise rejection("SUMMARY_SCOPE", path)
    # An addition still depends on earlier members. Only a complete selection
    # supersedes the unresolved choice, after checking its own proposal.
    if not join:
        unresolved.pop("members", None)
