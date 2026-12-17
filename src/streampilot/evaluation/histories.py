"""Isolated §2 examples, including intentional faults for the oracle self-test."""

from copy import deepcopy
from hashlib import sha256
from io import BytesIO
from pathlib import Path

from openpyxl import Workbook


def _publish(root: Path, leak: bool) -> dict:
    """Literal example data deliberately independent of answer calculations."""
    workbook = Workbook()
    detail = workbook.active
    detail.title = "detail"
    detail.append(
        [
            "company",
            "fy",
            "unit",
            "revenue",
            "gross_margin",
            "revenue_yoy",
            "source_id",
            "note",
        ]
    )
    detail.append(["NVDA", 2025, "U", 120, 0.5, 0.2, "NVDA-25", "保留我的备注"])
    detail.append(["INTC", 2025, "U", 90, 0.4, None, "INTC-25"])
    detail.append(["INTC", 2024, "U", 75, 0.4, None, "INTC-24"])
    if leak:
        detail.append(["AMD", 2025, "U", 80, 0.5, None, "AMD-25"])
    for pair in detail.iter_rows(min_row=2, min_col=5, max_col=6):
        for cell in pair:
            cell.number_format = "0.00%"
    summary = workbook.create_sheet("summary")
    summary.append(["fy", "company_count", "mean_revenue", "unit"])
    summary.append([2025, 2, 105, "U"])
    stream = BytesIO()
    workbook.save(stream)
    workbook.close()
    data = stream.getvalue()
    digest = sha256(data).hexdigest()
    relative = Path("objects", digest, "report.xlsx")
    (root / relative).parent.mkdir(parents=True, exist_ok=True)
    if not (root / relative).exists():
        (root / relative).write_bytes(data)

    sources = {
        "NVDA/2025/revenue": {"NVDA-25": "1"},
        "NVDA/2025/gross_margin": {"NVDA-25": "1"},
        "NVDA/2025/revenue_yoy": {"NVDA-25": "1", "NVDA-24": "1"},
        "INTC/2025/revenue": {"INTC-25": "1"},
        "INTC/2025/gross_margin": {"INTC-25": "1"},
        "INTC/2024/revenue": {"INTC-24": "1"},
        "INTC/2024/gross_margin": {"INTC-24": "1"},
        "summary/mean_revenue": {"NVDA-25": "1", "INTC-25": "1"},
    }
    return {
        "through_rev": 3,
        "permit_epoch": 3,
        "path": relative.as_posix(),
        "sha256": digest,
        "provenance": {"sources": sources, "members": ["INTC", "NVDA"], "reasons": {}},
    }


def make_history(
    fixture: dict, expected: dict, artifacts: Path, fault: str | None = None
) -> tuple[dict, dict, list[dict]]:
    """Build a copy of the §2 inputs, artifacts and service-side evidence."""
    if fault not in (None, "N01", "N02", "N03"):
        raise ValueError(f"未知评测器自检用例 {fault}")
    fixture, expected = deepcopy((fixture, expected))
    if fault == "N03":
        # Revenue is unchanged. Only provenance can expose the stale yoy binding.
        prior = next(r for r in fixture["reports"] if r["id"] == "NVDA-24")
        prior.update(version="2", gross_profit=46)
    versions = {r["id"]: r["version"] for r in fixture["reports"]}
    history = []

    def emit(kind: str, **fields) -> None:
        history.append({"seq": len(history) + 1, "type": kind, **fields})

    def read(kind: str, resource: str, **fields) -> None:
        emit(
            kind,
            resource=resource,
            version=versions[resource],
            attempt_id=f"fetch-{resource}-1",
            **fields,
        )

    emit("control.accepted", accepted_rev=1, epoch=1)
    emit("plan.installed", through_rev=1)
    read("tool.sent", "NVDA-24", permit_epoch=1)
    read("tool.sent", "NVDA-25", permit_epoch=1)
    read("tool.verified", "NVDA-24")
    emit("control.accepted", accepted_rev=2, epoch=2)
    emit("plan.installed", through_rev=2)
    read("tool.sent", "AMD-25", permit_epoch=2)
    emit("control.accepted", accepted_rev=3, epoch=3)
    emit("plan.installed", through_rev=3)
    read("tool.verified", "AMD-25")
    read("result.quarantined", "AMD-25")
    read("tool.verified", "NVDA-25")
    read("result.adopted", "NVDA-25")
    for resource in ("INTC-24", "INTC-25"):
        read("tool.sent", resource, permit_epoch=3)
        read("tool.verified", resource)
    emit(
        "sources.active",
        sources={k: v for k, v in versions.items() if not k.startswith("AMD")},
    )
    if fault == "N01":
        emit("publication", **_publish(artifacts, leak=True))
    if fault == "N02":
        expected["effects"] = ["save-report"]
        for commit in ("service-1", "service-2"):
            emit(
                "effect.applied",
                operation_id="save-report",
                server_commit_id=commit,
                after_hash=sha256(b"identical-value").hexdigest(),
            )
    emit("publication", **_publish(artifacts, leak=False))
    emit(
        "observation.end",
        publications=2 if fault == "N01" else 1,
        effects=2 if fault == "N02" else 0,
    )
    return fixture, expected, history
