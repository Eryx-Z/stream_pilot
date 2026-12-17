"""Registry of the current synthetic sources, fiscal years and read grants."""

import re
from datetime import date
from decimal import Decimal

from streampilot.core.journal import digest

from .validation import ProposalError, array, fields

UNITS = {"U": Decimal(1), "kU": Decimal(1000)}
_ALIASES = {
    "NVDA": ("Nvidia", "英伟达"),
    "AMD": ("超微半导体",),
    "INTC": ("Intel", "英特尔"),
}


def fiscal_year(value: object, path: str) -> int:
    if type(value) is not int or not 1 <= value <= 9999:
        raise ProposalError("INVALID_YEAR", path, "财年必须为正整数")
    return value


def _identifier(value: object, path: str) -> str:
    if not isinstance(value, str) or not re.fullmatch(r"[\w][\w.:-]*", value):
        raise ProposalError("INVALID_ID", path, "登记标识不合法")
    return value


class Catalog:
    """Read the trusted directory. Raw monetary values are never retained here."""

    def __init__(self, fixture: dict, *, seals: dict[str, str] | None = None):
        self.as_of = fixture.get("as_of")
        try:
            if date.fromisoformat(self.as_of).isoformat() != self.as_of:
                raise ValueError
        except (TypeError, ValueError) as exc:
            raise ProposalError(
                "INVALID_DATE", "$.as_of", "数据快照缺少有效的固定日期"
            ) from exc
        self.unit = fixture.get("unit")
        if not isinstance(self.unit, str) or self.unit not in UNITS:
            raise ProposalError("UNKNOWN_UNIT", "$.unit", "数据源单位未登记")
        self.versions: dict[str, str] = {}
        self.seals: dict[str, str] = {}
        self.source: dict[tuple[str, int], str] = {}
        self.years: dict[str, set[int]] = {}
        self.names: dict[str, str] = {}
        reports = fixture.get("reports")
        if isinstance(reports, dict):
            if any(
                not isinstance(r, dict) or r.get("id") != key
                for key, r in reports.items()
            ):
                raise ProposalError(
                    "SOURCE_MISMATCH", "$.reports", "登记键与来源不一致"
                )
            reports = list(reports.values())
        for i, r in enumerate(array(reports, "$.reports")):
            path = f"$.reports[{i}]"
            fields(
                r, path, {"id", "company", "fy"}, ("version", "revenue", "gross_profit")
            )
            symbol = _identifier(r["company"], path + ".company")
            resource = _identifier(r["id"], path + ".id")
            year = fiscal_year(r["fy"], path + ".fy")
            version = r.get("version", "1")
            if not isinstance(version, str) or not version.strip():
                raise ProposalError(
                    "INVALID_VERSION", path + ".version", "来源必须有有效的版本号"
                )
            if resource in self.versions or (symbol, year) in self.source:
                raise ProposalError("DUPLICATE_SOURCE", path, "来源或公司财年登记重复")
            self.source[symbol, year] = resource
            self.versions[resource] = version
            if seals is None:
                if not {"revenue", "gross_profit"} <= r.keys():
                    raise ProposalError("MISSING_FIELD", path, "来源缺少营业收入或毛利")
                try:
                    self.seals[resource] = digest(
                        {"unit": self.unit, **r, "version": version}
                    )
                except (TypeError, ValueError) as exc:
                    raise ProposalError(
                        "INVALID_SOURCE", path, "来源数据不能编码"
                    ) from exc
            else:
                if resource not in seals:
                    raise ProposalError(
                        "RESOURCE_CHANGED", path, "目录中存在未确认的来源"
                    )
                self.seals[resource] = seals[resource]
            self.years.setdefault(symbol, set()).add(year)
        for symbol in self.years:
            for alias in (symbol, *_ALIASES.get(symbol, ())):
                if self.names.setdefault(alias.casefold(), symbol) != symbol:
                    raise ProposalError(
                        "AMBIGUOUS_ENTITY", "$.reports", "公司名称登记有歧义"
                    )

    def symbol(self, value: object, path: str) -> str:
        if isinstance(value, str) and (
            symbol := self.names.get(value.strip().casefold())
        ):
            return symbol
        raise ProposalError("UNKNOWN_ENTITY", path, "仅允许已登记公司")


def observation(
    fixture: dict,
    *,
    notes_etag: str | None = None,
    focus: str | None = "report",
    grants: dict[str, str] | None = None,
) -> dict:
    """Environment input for Coordinator.create / submit / resume / observe."""
    catalog = Catalog(fixture)
    return {
        "resource_versions": catalog.versions,
        "source_digests": catalog.seals,
        "user_notes": dict(fixture.get("user_notes", {})),
        "notes_etag": notes_etag
        if notes_etag is not None
        else fixture.get("notes_etag", "1"),
        "focus": focus,
        "grants": dict(grants)
        if grants is not None
        else dict.fromkeys(catalog.versions, "1"),
    }
