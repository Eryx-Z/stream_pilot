"""Deterministic private XLSX generation and read-back. No filesystem authority."""

import json
import re
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from io import BytesIO
from unicodedata import east_asian_width
from zipfile import ZIP_DEFLATED, ZipFile, ZipInfo

from openpyxl import Workbook, load_workbook
from openpyxl.styles import Alignment, Font, PatternFill
from openpyxl.utils import get_column_letter

from streampilot.core.journal import encode
from streampilot.planning import ProposalError

_COLUMNS = {
    "detail": (
        "company",
        "fy",
        "unit",
        "revenue",
        "gross_margin",
        "revenue_yoy",
        "source_id",
        "note",
    ),
    "summary": ("fy", "company_count", "mean_revenue", "unit"),
}
_WIDTHS = {"detail": (17, 11, 10, 18, 22, 21, 20, 41), "summary": (15, 26, 28, 16)}
_AMOUNTS = {"revenue", "mean_revenue"}
_RATIOS = {"gross_margin", "revenue_yoy"}


def _rows(layout: dict, title: str) -> list[dict]:
    if title == "summary":
        return [layout["summary"]]
    return sorted(layout["rows"].values(), key=lambda r: (r["company"], -r["fy"]))


def _cell_value(column: str, value: object) -> object:
    if column in _AMOUNTS | _RATIOS and value is not None:
        return Decimal(value)
    if isinstance(value, str) and (
        len(value) > 32767
        or re.search(r"[\x00-\x08\x0b\x0c\x0e-\x1f\ufffe\uffff]", value)
    ):
        raise ProposalError(
            "INVALID_TEXT", "$.user_notes", "备注超过 XLSX 长度限制或包含非法控制字符"
        )
    return value


def _height(text: str) -> float:
    lines = 0
    for line in text.expandtabs().replace("\r\n", "\n").replace("\r", "\n").split("\n"):
        width = sum(2 if east_asian_width(c) in {"F", "W"} else 1 for c in line)
        lines += max(1, (width + 31) // 32)
    return min(405, 9 + 18 * lines)


def _sheet(ws, layout: dict) -> None:
    title = ws.title
    header = _COLUMNS[title]
    accent = "143C52" if title == "detail" else "135C57"
    ws.sheet_properties.tabColor = accent
    ws.sheet_view.showGridLines = False
    ws.freeze_panes = "A2"
    ws.row_dimensions[1].height = 32
    for j, (name, width) in enumerate(zip(header, _WIDTHS[title]), 1):
        ws.column_dimensions[get_column_letter(j)].width = width
        cell = ws.cell(1, j, name)
        cell.font = Font(name="Calibri", size=11, bold=True, color="FFFFFF")
        cell.fill = PatternFill("solid", fgColor=accent)
        cell.alignment = Alignment(horizontal="left", vertical="center", indent=1)
    for i, row in enumerate(_rows(layout, title), 2):
        ws.row_dimensions[i].height = _height(row.get("note") or "")
        for j, name in enumerate(header, 1):
            value = _cell_value(name, row[name])
            cell = ws.cell(i, j, value)
            if isinstance(value, str):
                # Prevent both formulas and Excel error constants, without a visible apostrophe.
                cell.data_type = "s"
            numeric = name in _RATIOS | _AMOUNTS
            centered = name in ("fy", "unit", "company_count")
            cell.alignment = Alignment(
                horizontal="center" if centered else "right" if numeric else "left",
                vertical="center",
                wrap_text=name == "note",
                indent=0 if centered else 1,
            )
            cell.font = Font(
                name="Noto Sans CJK SC" if name == "note" else "Calibri",
                size=10 if name == "note" else 11,
                bold=name in ("company", "mean_revenue"),
                color="125B56" if name == "mean_revenue" else "183548",
            )
            cell.fill = PatternFill(
                "solid",
                fgColor="E7F4F0"
                if title == "summary"
                else "F0F6F8"
                if i % 2 == 0
                else "FFFFFF",
            )
            if name in _RATIOS:
                cell.number_format = "0.00%"
            elif name in _AMOUNTS:
                cell.number_format = "#,##0.00####"
    ws.auto_filter.ref = ws.dimensions
    ws.print_area = ws.dimensions
    ws.print_title_rows = "1:1"
    ws.page_setup.orientation = "landscape"
    ws.page_setup.paperSize = ws.PAPERSIZE_A4
    ws.sheet_properties.pageSetUpPr.fitToPage = True
    ws.page_setup.fitToWidth = 1
    ws.page_setup.fitToHeight = 0
    ws.page_margins.left = ws.page_margins.right = 0.35
    ws.page_margins.top = ws.page_margins.bottom = 0.5


def _xlsx(layout: dict) -> bytes:
    workbook = Workbook()
    workbook.properties.creator = "StreamPilot"
    workbook.properties.created = datetime.fromisoformat(layout["as_of"])
    workbook.active.title = "detail"
    _sheet(workbook.active, layout)
    _sheet(workbook.create_sheet("summary"), layout)
    raw = BytesIO()
    workbook.save(raw)
    # openpyxl uses the wall clock in its ZIP headers and always resets modified.
    # These metadata would otherwise produce a different digest for the same draft.
    result = BytesIO()
    with ZipFile(raw) as source, ZipFile(result, "w") as target:
        for name in source.namelist():
            payload = source.read(name)
            if name == "docProps/core.xml":
                payload = re.sub(
                    b"<dcterms:modified[^>]*>.*?</dcterms:modified>", b"", payload
                )
            elif name.startswith("xl/worksheets/sheet"):
                # A literal CR would be normalized to LF by an XML reader.
                payload = payload.replace(b"\r", b"&#13;")
            target.writestr(ZipInfo(name), payload, compress_type=ZIP_DEFLATED)
    return result.getvalue()


def _matches(cell, name: str, value: object) -> bool:
    if cell.hyperlink or cell.data_type in ("f", "e"):
        return False
    if name in _RATIOS and cell.number_format != "0.00%":
        return False
    if value in (None, ""):
        return cell.value is None
    if name in _AMOUNTS | _RATIOS:
        return (
            cell.data_type == "n"
            and type(cell.value) in (int, float)
            and abs(Decimal(str(cell.value)) - Decimal(value)) <= Decimal("0.00005")
        )
    return type(cell.value) is type(value) and cell.value == value


@dataclass(frozen=True, slots=True, repr=False)
class ReportDraft:
    content: bytes
    _layout: str

    @property
    def provenance(self) -> dict:
        return json.loads(self._layout)["provenance"]

    def verify(self, readback: bytes) -> bool:
        if readback != self.content:
            return False
        layout = json.loads(self._layout)
        workbook = load_workbook(BytesIO(readback), data_only=False)
        if workbook.sheetnames != list(_COLUMNS):
            return False
        for ws in workbook:
            header = _COLUMNS[ws.title]
            rows = _rows(layout, ws.title)
            if (
                ws.max_row != 1 + len(rows)
                or ws.max_column != len(header)
                or tuple(cell.value for cell in ws[1]) != header
            ):
                return False
            for i, row in enumerate(rows, 2):
                if any(
                    not _matches(ws.cell(i, j), name, row[name])
                    for j, name in enumerate(header, 1)
                ):
                    return False
        return True


def render(layout: dict) -> ReportDraft:
    return ReportDraft(_xlsx(layout), encode(layout))
