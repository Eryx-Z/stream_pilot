"""Direct XLSX inspection. The published file, never a renderer summary, is scored."""

from collections.abc import Callable
from decimal import Decimal
from hashlib import sha256
from io import BytesIO
from math import isfinite
from pathlib import Path

from openpyxl import load_workbook

from ._answers import Answer

DETAIL = (
    "company",
    "fy",
    "unit",
    "revenue",
    "gross_margin",
    "revenue_yoy",
    "source_id",
    "note",
)
SUMMARY = ("fy", "company_count", "mean_revenue", "unit")
TOLERANCE = Decimal("0.00005")


def _cells(
    path: str, cells: tuple, fields: tuple, target: dict, check: Callable
) -> None:
    for name, cell in zip(fields, cells):
        expected, actual = target[name], cell.value
        location = f"{path}/{name}"
        if isinstance(expected, Decimal):
            valid = (
                type(actual) in (int, float)
                and isfinite(actual)
                and cell.data_type == "n"
                and abs(Decimal(str(actual)) - expected) <= TOLERANCE
            )
        else:
            valid = type(actual) is type(expected) and expected == actual
        check(
            "cell",
            expected,
            actual,
            f"核对单元格 {location}",
            passed=valid and cell.data_type != "f",
        )
        if name in ("gross_margin", "revenue_yoy") and expected is not None:
            check(
                "percentage",
                "0.00%",
                cell.number_format,
                f"百分比显示两位小数 {location}",
            )


def _inspect(workbook, answer: Answer | None, check: Callable) -> None:
    if not check(
        "sheets", ["detail", "summary"], sorted(workbook.sheetnames), "工作表集合"
    ):
        return
    detail, summary = workbook["detail"], workbook["summary"]
    for sheet, names in ((detail, DETAIL), (summary, SUMMARY)):
        header = [cell.value for cell in sheet[1]]
        if not check("header", list(names), header, f"{sheet.title} 列名及顺序"):
            return
    if answer is None:
        # Before the first control, no user goal authorizes any business value.
        return
    rows = [
        r for r in detail.iter_rows(min_row=2) if any(c.value is not None for c in r)
    ]
    keys = [f"{r[0].value}/{r[1].value}" for r in rows]
    check("rows", sorted(answer.rows), sorted(keys), "明细主键唯一且与展示范围一致")
    for key, cells in zip(keys, rows):
        if key in answer.rows:
            _cells(key, cells, DETAIL, answer.rows[key], check)
    totals = [
        r for r in summary.iter_rows(min_row=2) if any(c.value is not None for c in r)
    ]
    if check("summary_count", 1, len(totals), "汇总只有一条业务记录"):
        _cells("summary", totals[0], SUMMARY, answer.summary, check)


def verify_file(
    root: Path | None, publication: dict, answer: Answer | None, check: Callable
) -> None:
    if root is None:
        check("artifact_root", "可定位的对象根目录", None, "缺少工作簿对象根目录")
        return
    name = publication.get("path")
    try:
        path = Path(name)
        resolved = (root / path).resolve()
        if path.is_absolute() or not resolved.is_relative_to(root.resolve()):
            raise ValueError("对象路径必须在 artifacts 内")
        data = resolved.read_bytes()
    except (OSError, ValueError, RuntimeError, TypeError) as exc:
        check("artifact", "可读的工作簿", f"{name!r} {exc}", "无法读取发布对象")
        return
    if not check(
        "sha256",
        sha256(data).hexdigest(),
        publication.get("sha256"),
        "发布对象内容摘要",
    ):
        return
    # The third-party decoder exposes no common error type for ZIP, XML and style corruption.
    try:
        workbook = load_workbook(BytesIO(data), data_only=False, keep_links=False)
    except Exception as exc:  # noqa: BLE001
        check("xlsx", "可解析的 XLSX", str(exc), "工作簿解析失败")
        return
    try:
        _inspect(workbook, answer, check)
    finally:
        workbook.close()
