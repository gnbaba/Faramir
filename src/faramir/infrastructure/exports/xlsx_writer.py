from __future__ import annotations

import contextlib
import io
import json
import math
import re
import tempfile
from collections.abc import Iterable, Sequence
from datetime import datetime
from pathlib import Path
from typing import Any

from openpyxl import Workbook
from openpyxl.cell import WriteOnlyCell
from openpyxl.styles import Font
from openpyxl.utils import get_column_letter

from faramir.domain.compile import CompiledDataset, CompileRecipe, ResolvedColumn
from faramir.infrastructure.exports.file_exporter import (
    sanitize_csv_cell,
    strip_illegal_xml_chars,
)
from faramir.infrastructure.file_lock import atomic_replace_with_retry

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
    val_type = type(value)
    if val_type is str:
        return sanitize_csv_cell(strip_illegal_xml_chars(value))
    if val_type is int or val_type is float:
        return value if math.isfinite(value) else None
    if val_type is bool:
        return value
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        return value if math.isfinite(value) else None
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


_STREAM_DEFAULT_WIDTHS: dict[str, int] = {
    "title": 38,
    "canonical_url": 44,
    "body": 50,
    "published_at": 24,
    "fetched_at": 24,
    "source_id": 22,
    "external_id": 22,
    "schema_preset": 16,
    "author_handle": 20,
    "tags": 24,
}


def write_compiled_xlsx_stream(
    columns: Sequence[ResolvedColumn],
    rows: Iterable[dict[str, Any]],
    recipe: CompileRecipe,
    destination: Path,
) -> int:
    """Stream rows directly into an atomic .xlsx file using openpyxl write_only mode."""
    destination.parent.mkdir(parents=True, exist_ok=True)
    workbook = Workbook(write_only=True)
    ws = workbook.create_sheet(title=_sanitize_sheet_title(recipe.name))

    headers = [col.header for col in columns]
    safe_headers = [sanitize_csv_cell(strip_illegal_xml_chars(h)) for h in headers]

    for col_idx, (col, safe_header) in enumerate(zip(columns, safe_headers, strict=True), start=1):
        preset_width = _STREAM_DEFAULT_WIDTHS.get(col.key) if not col.is_extra else None
        width = (
            preset_width
            if preset_width is not None
            else max(_MIN_COL_WIDTH, min(len(safe_header) + 8, _MAX_COL_WIDTH))
        )
        ws.column_dimensions[get_column_letter(col_idx)].width = width

    ws.freeze_panes = "A2"

    bold_font = Font(bold=True)
    header_cells: list[Any] = []
    for safe_header in safe_headers:
        cell = WriteOnlyCell(ws, value=safe_header)
        cell.font = bold_font
        header_cells.append(cell)
    ws.append(header_cells)

    row_count = 0
    ws_append = ws.append
    fmt_cell = _format_xlsx_cell_value
    for row in rows:
        ws_append([fmt_cell(row.get(header)) for header in headers])
        row_count += 1

    tmp_path: Path | None = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="wb",
            dir=destination.parent,
            prefix=f".{destination.name}.",
            suffix=".tmp",
            delete=False,
        ) as handle:
            tmp_path = Path(handle.name)
        workbook.save(tmp_path)
        atomic_replace_with_retry(tmp_path, destination)
        return row_count
    except Exception:
        if tmp_path is not None:
            with contextlib.suppress(OSError):
                if tmp_path.exists():
                    tmp_path.unlink()
        raise
