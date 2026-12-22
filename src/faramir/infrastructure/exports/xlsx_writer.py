from __future__ import annotations

import io
import json
import math
import re
from datetime import datetime
from typing import Any

from openpyxl import Workbook
from openpyxl.styles import Font
from openpyxl.utils import get_column_letter

from faramir.domain.compile import CompiledDataset, CompileRecipe
from faramir.infrastructure.exports.file_exporter import (
    sanitize_csv_cell,
    strip_illegal_xml_chars,
)

_INVALID_SHEET_TITLE_RE = re.compile(r"[\\/?*\[\]:]+")
_MIN_COL_WIDTH = 12
_MAX_COL_WIDTH = 50


def _sanitize_sheet_title(raw_title: str) -> str:
    """Return a valid Excel worksheet title (<= 31 chars, no illegal chars)."""
    cleaned = _INVALID_SHEET_TITLE_RE.sub("", strip_illegal_xml_chars(raw_title))
    cleaned = cleaned.strip().strip("'")[:31].strip()
    return cleaned or "Faramir"


def _format_xlsx_cell_value(value: Any) -> Any:
    """Format a compiled cell value preserving native Excel types safely."""
    if value is None:
        return None
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        return value if math.isfinite(value) else None
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, (list, tuple)):
        joined = "|".join(str(item) for item in value)
        return sanitize_csv_cell(strip_illegal_xml_chars(joined))
    if isinstance(value, dict):
        dumped = json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
        return sanitize_csv_cell(strip_illegal_xml_chars(dumped))
    return sanitize_csv_cell(strip_illegal_xml_chars(str(value)))


def _cell_display_length(value: Any) -> int:
    if value is None:
        return 0
    text = str(value)
    first_line = text.splitlines()[0] if text else ""
    return len(first_line)


def render_compiled_xlsx_bytes(dataset: CompiledDataset, recipe: CompileRecipe) -> bytes:
    """Render a CompiledDataset into formula-safe, XML-clean .xlsx workbook bytes."""
    workbook = Workbook()
    ws = workbook.active
    assert ws is not None
    ws.title = _sanitize_sheet_title(recipe.name)

    headers = [col.header for col in dataset.columns]
    safe_headers = [sanitize_csv_cell(strip_illegal_xml_chars(h)) for h in headers]
    col_widths = [len(header) for header in safe_headers]

    bold_font = Font(bold=True)
    for col_idx, header in enumerate(safe_headers, start=1):
        cell = ws.cell(row=1, column=col_idx, value=header)
        cell.font = bold_font

    ws.freeze_panes = "A2"

    for row_idx, row in enumerate(dataset.rows, start=2):
        for col_idx, header in enumerate(headers, start=1):
            formatted = _format_xlsx_cell_value(row.get(header))
            ws.cell(row=row_idx, column=col_idx, value=formatted)
            width = _cell_display_length(formatted)
            if width > col_widths[col_idx - 1]:
                col_widths[col_idx - 1] = width

    if dataset.rows and headers:
        ws.auto_filter.ref = ws.dimensions

    for col_idx, max_len in enumerate(col_widths, start=1):
        bounded = max(_MIN_COL_WIDTH, min(max_len + 2, _MAX_COL_WIDTH))
        ws.column_dimensions[get_column_letter(col_idx)].width = bounded

    buf = io.BytesIO()
    workbook.save(buf)
    return buf.getvalue()
