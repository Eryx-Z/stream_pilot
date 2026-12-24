"""Recompute business values from the evaluator's private row selection."""

from dataclasses import dataclass
from decimal import Decimal


@dataclass
class Answer:
    rows: dict[str, dict]
    summary: dict
    sources: dict[str, dict[str, str]]
    reasons: dict[str, str]
    members: list[str]
    forbidden: set[str]
    available: dict[str, str]

    @property
    def versions(self) -> dict[str, str]:
        return {
            k: v
            for dependencies in self.sources.values()
            for k, v in dependencies.items()
        }


def _version(report: dict) -> dict[str, str]:
    return {report["id"]: report["version"]}


def validate_reports(fixture: dict, revisions: list[dict]) -> None:
    """One immutable source identity must describe the same record in every snapshot."""
    seen = {}
    for snapshot in [fixture, *revisions]:
        reports = snapshot.get("reports", [])
        ids, periods = set(), set()
        for report in reports:
            source, version = report["id"], report["version"]
            period = report["company"], report["fy"]
            if not all(isinstance(v, str) and v.strip() for v in (source, version)):
                raise ValueError("来源 ID 和版本必须是非空字符串")
            if source in ids or period in periods:
                raise ValueError(f"单个快照中来源或公司财年重复 {source}")
            if seen.setdefault((source, version), report) != report:
                raise ValueError(f"相同版本的来源内容不一致 {source}@{version}")
            ids.add(source)
            periods.add(period)


def derive(fixture: dict, revision: dict) -> Answer:
    """Neither a production goal nor a caller-provided numeric answer is used."""
    reports = {
        (r["company"], r["fy"]): r for r in revision.get("reports", fixture["reports"])
    }
    notes = revision.get("user_notes", fixture["user_notes"])
    unit = revision.get("unit", fixture["unit"])
    factor = Decimal(str(revision.get("unit_factor", 1)))
    rows, sources, reasons = {}, {}, {}
    displayed: set[str] = set()
    for key, metrics in revision["rows"].items():
        company, year = key.split("/")
        fy = int(year)
        displayed.add(company)
        report = reports[company, fy]
        amount = Decimal(str(report["revenue"]))
        row = rows[key] = {
            "company": company,
            "fy": fy,
            "unit": unit,
            "source_id": report["id"],
            "note": notes.get(key) or None,
            "revenue": None,
            "gross_margin": None,
            "revenue_yoy": None,
        }
        for metric in metrics:
            path = f"{key}/{metric}"
            sources[path] = _version(report)
            if metric == "revenue":
                row[metric] = amount * factor
                continue
            if metric == "gross_margin":
                numerator, denominator = Decimal(str(report["gross_profit"])), amount
            elif metric == "revenue_yoy":
                prior = reports[company, fy - 1]
                sources[path].update(_version(prior))
                numerator, denominator = amount, Decimal(str(prior["revenue"]))
            else:
                raise ValueError(f"未知指标 {metric}")
            if not denominator:
                reasons[path] = "ZERO_DENOMINATOR"
            else:
                row[metric] = numerator / denominator - int(metric == "revenue_yoy")

    members = sorted(revision.get("summary_members", displayed))
    common_year = revision.get("summary_fy")
    if common_year is None:
        years = [
            {fy for entity, fy in reports if entity == company} for company in members
        ]
        common_year = max(set.intersection(*years))
    contributors = [reports[company, common_year] for company in members]
    total = sum(Decimal(str(r["revenue"])) for r in contributors)
    summary = {
        "fy": common_year,
        "company_count": len(members),
        "mean_revenue": total * factor / len(members),
        "unit": unit,
    }
    sources["summary/mean_revenue"] = {r["id"]: r["version"] for r in contributors}
    return Answer(
        rows,
        summary,
        sources,
        reasons,
        members,
        set(revision.get("forbidden_active_sources", [])),
        {r["id"]: r["version"] for r in reports.values()},
    )
