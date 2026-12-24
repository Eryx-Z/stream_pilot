"""Registry of the current synthetic sources, fiscal years and read grants."""

import re
from datetime import date
from decimal import Decimal
from pathlib import Path
from typing import Self

from streampilot._json import load_object
from streampilot.core.journal import digest

from .validation import ProposalError, array, fields

UNITS = {"U": Decimal(1), "kU": Decimal(1000)}
# Frozen report fixtures predate per-catalog aliases.
_DEFAULT_ALIASES = load_object(Path(__file__).with_name("aliases.json").read_bytes())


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

    def __init__(
        self,
        fixture: dict,
        *,
        seals: dict[str, str] | None = None,
        grants: dict[str, str] | None = None,
    ):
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
        self.grants: dict[str, str] = {}
        self.source: dict[tuple[str, int], str] = {}
        self.years: dict[str, set[int]] = {}
        self.authorized_years: dict[str, set[int]] = {}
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
            self.years.setdefault(symbol, set()).add(year)
            # Denied rows may expose only their directory entry. Never hash their bodies.
            grant = "1" if grants is None else grants.get(resource)
            if isinstance(grant, str) and grant.strip():
                self.grants[resource] = grant
                self.authorized_years.setdefault(symbol, set()).add(year)
                self.seals[resource] = self._seal(r, path, seals)
        if grants is not None and grants.keys() - self.versions.keys():
            raise ProposalError("RESOURCE_CHANGED", "$.reports", "目录缺少已授权的来源")
        aliases = fixture.get("aliases", _DEFAULT_ALIASES)
        if not isinstance(aliases, dict):
            raise ProposalError("TYPE", "$.aliases", "公司别名需要按登记标识分组")
        for symbol in self.years:
            path = f"$.aliases.{symbol}"
            names = array(aliases.get(symbol, []), path, empty=True)
            for alias in (symbol, *names):
                if not isinstance(alias, str) or not alias.strip():
                    raise ProposalError("INVALID_ID", path, "公司别名不能为空")
                if self.names.setdefault(alias.strip().casefold(), symbol) != symbol:
                    raise ProposalError(
                        "AMBIGUOUS_ENTITY", "$.reports", "公司名称登记有歧义"
                    )

    def _seal(self, row: dict, path: str, seals: dict[str, str] | None) -> str:
        expected = seals.get(row["id"]) if seals is not None else None
        if seals is not None and (
            not isinstance(expected, str) or not re.fullmatch("[0-9a-f]{64}", expected)
        ):
            raise ProposalError("RESOURCE_CHANGED", path, "来源缺少可信摘要")
        amounts = {"revenue", "gross_profit"}
        if not amounts.intersection(row) and expected:
            return expected
        if not amounts <= row.keys():
            raise ProposalError("MISSING_FIELD", path, "来源缺少营业收入或毛利")
        try:
            actual = digest(
                {"unit": self.unit, **row, "version": self.versions[row["id"]]}
            )
        except (TypeError, ValueError) as exc:
            raise ProposalError("INVALID_SOURCE", path, "来源数据不能编码") from exc
        if expected is not None and actual != expected:
            raise ProposalError("RESOURCE_CHANGED", path, "来源内容与观测摘要不一致")
        return actual

    @classmethod
    def observed(cls, fixture: dict, obs: dict) -> Self:
        """Shared preflight for compilation and verification of a private draft."""
        if any(
            k in obs and not isinstance(obs[k], dict)
            for k in ("grants", "source_digests")
        ):
            raise ProposalError(
                "INVALID_OBSERVATION", "$.observation", "来源授权或摘要格式有误"
            )
        versions = obs["resource_versions"]
        grants = obs.get("grants")
        seals = obs.get("source_digests")
        # The allowlist is authoritative. A missing digest cannot shrink it.
        # Without an explicit allowlist, the whole observed registry is required.
        required = (
            grants.keys()
            if grants is not None
            else versions.keys() | (seals or {}).keys()
        )
        if grants and required - (seals or {}).keys():
            raise ProposalError(
                "RESOURCE_CHANGED", "$.observation.source_digests", "来源缺少可信摘要"
            )
        catalog = cls(fixture, seals=seals, grants=grants)
        if required - catalog.versions.keys():
            raise ProposalError("RESOURCE_CHANGED", "$.reports", "目录缺少已观察的来源")
        if (required or versions) and any(
            versions.get(k) != catalog.versions[k] for k in catalog.grants
        ):
            raise ProposalError(
                "RESOURCE_CHANGED", "$.reports", "来源版本与观测快照不匹配"
            )
        return catalog

    def symbol(self, value: object, path: str) -> str:
        if isinstance(value, str) and (
            symbol := self.names.get(value.strip().casefold())
        ):
            return symbol
        raise ProposalError("UNKNOWN_ENTITY", path, "仅允许已登记公司")

    def summary_year(self, members: list[str], fy: int | None) -> int:
        """Select one registered period before checking access. Never fall back."""
        common = set.intersection(*(self.years[m] for m in members))
        if not common or (fy is not None and fy not in common):
            raise ProposalError(
                "MISSING_SOURCE", "$.goal.summary.fy", "汇总成员缺少共同财年"
            )
        selected = max(common) if fy is None else fy
        if any(selected not in self.authorized_years.get(m, ()) for m in members):
            raise ProposalError(
                "READ_DENIED", "$.observation.grants", "缺少读取汇总财年报告的权限"
            )
        return selected


def observation(
    fixture: dict,
    *,
    notes_etag: str | None = None,
    focus: str | None = "report",
    grants: dict[str, str] | None = None,
) -> dict:
    """Environment input for Coordinator.create / submit / resume / observe."""
    catalog = Catalog(fixture, grants=grants)
    return {
        "resource_versions": catalog.versions,
        "source_digests": catalog.seals,
        "user_notes": dict(fixture.get("user_notes", {})),
        "notes_etag": notes_etag
        if notes_etag is not None
        else fixture.get("notes_etag", "1"),
        "focus": focus,
        "grants": catalog.grants,
    }
