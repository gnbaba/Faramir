from __future__ import annotations

import contextlib
import csv
import io
import json
import os
import re
import tempfile
from collections.abc import Sequence
from datetime import datetime
from pathlib import Path
from typing import Any

from faramir.domain import Mention

CSV_HEADERS: tuple[str, ...] = (
    "source_id",
    "external_id",
    "canonical_url",
    "thread_id",
    "author_handle",
    "published_at",
    "fetched_at",
    "title",
    "body",
    "rating",
    "tags",
    "content_hash",
    "simhash",
    "near_dup_cluster_id",
    "selector_version",
)

_FIXED_HEADERS_LOWER: frozenset[str] = frozenset(h.lower() for h in CSV_HEADERS)
_FORMULA_PREFIXES: frozenset[str] = frozenset({"=", "+", "-", "@", "\t", "\r"})
_ILLEGAL_XML_CHARS_RE = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f]")


def strip_illegal_xml_chars(value: str) -> str:
    """Remove ASCII control characters illegal in XML 1.0 / OpenXML."""
    return _ILLEGAL_XML_CHARS_RE.sub("", value)


def atomic_write_bytes(destination: Path, content: bytes) -> Path:
    """Write binary bytes atomically to destination in a Windows-safe way."""
    destination.parent.mkdir(parents=True, exist_ok=True)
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
            handle.write(content)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp_path, destination)
        return destination
    except Exception:
        if tmp_path is not None:
            with contextlib.suppress(OSError):
                tmp_path.unlink()
        raise


def atomic_write_file(destination: Path, content: str, *, encoding: str = "utf-8") -> Path:
    """Write text atomically to destination in a Windows-safe way (no double CRLF)."""
    destination.parent.mkdir(parents=True, exist_ok=True)
    tmp_path: Path | None = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w",
            encoding=encoding,
            newline="",
            dir=destination.parent,
            prefix=f".{destination.name}.",
            suffix=".tmp",
            delete=False,
        ) as handle:
            tmp_path = Path(handle.name)
            handle.write(content)
            handle.flush()
        os.replace(tmp_path, destination)
        return destination
    except Exception:
        if tmp_path is not None:
            with contextlib.suppress(OSError):
                tmp_path.unlink()
        raise


def sanitize_csv_cell(value: str | None) -> str:
    """Neutralize spreadsheet formula injection on text cells."""
    if not value:
        return ""
    if value[0] in _FORMULA_PREFIXES or (
        (stripped := value.lstrip()) and stripped[0] in _FORMULA_PREFIXES
    ):
        return f"'{value}"
    return value


def format_csv_cell_value(value: Any) -> str:
    """Format any Mention core or extra_fields value into a formula-safe CSV cell."""
    if value is None:
        return ""
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (int, float)):
        return str(value)
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, (list, tuple)):
        return sanitize_csv_cell("|".join(str(item) for item in value))
    if isinstance(value, str):
        return sanitize_csv_cell(value)
    return sanitize_csv_cell(json.dumps(value, sort_keys=True, separators=(",", ":")))


_sanitize_csv_cell = sanitize_csv_cell
_format_extra_csv_value = format_csv_cell_value


def _resolve_extra_csv_columns(mentions: Sequence[Mention]) -> tuple[tuple[str, str], ...]:
    extra_keys = sorted({key for mention in mentions for key in mention.extra_fields})
    used_lower = set(_FIXED_HEADERS_LOWER)
    columns: list[tuple[str, str]] = []
    for key in extra_keys:
        header = f"extra_{key}" if key.lower() in _FIXED_HEADERS_LOWER else key
        while header.lower() in used_lower:
            header = f"extra_{header}"
        used_lower.add(header.lower())
        columns.append((key, header))
    return tuple(columns)


def _mention_to_csv_row(
    mention: Mention,
    extra_columns: Sequence[tuple[str, str]] = (),
) -> list[str]:
    joined_tags = "|".join(mention.tags)
    row = [
        sanitize_csv_cell(mention.source_id),
        sanitize_csv_cell(mention.external_id),
        sanitize_csv_cell(mention.canonical_url),
        sanitize_csv_cell(mention.thread_id),
        sanitize_csv_cell(mention.author_handle),
        mention.published_at.isoformat() if mention.published_at is not None else "",
        mention.fetched_at.isoformat(),
        sanitize_csv_cell(mention.title),
        sanitize_csv_cell(mention.body),
        "" if mention.rating is None else str(mention.rating),
        sanitize_csv_cell(joined_tags),
        sanitize_csv_cell(mention.content_hash),
        str(mention.simhash),
        sanitize_csv_cell(mention.near_dup_cluster_id),
        sanitize_csv_cell(mention.selector_version),
    ]
    for key, _header in extra_columns:
        row.append(format_csv_cell_value(mention.extra_fields.get(key)))
    return row


class JsonlExporter:
    """Exports normalized Mentions to a UTF-8 JSON Lines file."""

    def export(self, mentions: Sequence[Mention], destination: str) -> int:
        """Write mentions as one JSON object per line and return count written."""
        path = Path(destination)
        lines = [f"{mention.model_dump_json()}\n" for mention in mentions]
        atomic_write_file(path, "".join(lines))
        return len(lines)


class CsvExporter:
    """Exports normalized Mentions to a UTF-8 CSV file with formula neutralization."""

    def export(self, mentions: Sequence[Mention], destination: str) -> int:
        """Write mentions with canonical CSV headers and return count written."""
        path = Path(destination)
        extra_columns = _resolve_extra_csv_columns(mentions)
        headers = (*CSV_HEADERS, *(header for _key, header in extra_columns))
        buf = io.StringIO(newline="")
        writer = csv.writer(buf)
        writer.writerow(headers)
        for mention in mentions:
            writer.writerow(_mention_to_csv_row(mention, extra_columns))
        atomic_write_file(path, buf.getvalue())
        return len(mentions)
