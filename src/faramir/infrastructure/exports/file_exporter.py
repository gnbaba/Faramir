from __future__ import annotations

import csv
import json
from collections.abc import Sequence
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


def _sanitize_csv_cell(value: str | None) -> str:
    """Neutralize spreadsheet formula injection on text cells."""
    if not value:
        return ""
    if value[0] in _FORMULA_PREFIXES or (
        (stripped := value.lstrip()) and stripped[0] in _FORMULA_PREFIXES
    ):
        return f"'{value}"
    return value


def _format_extra_csv_value(value: Any) -> str:
    if value is None:
        return ""
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (int, float)):
        return str(value)
    if isinstance(value, list):
        return _sanitize_csv_cell("|".join(str(item) for item in value))
    if isinstance(value, str):
        return _sanitize_csv_cell(value)
    return _sanitize_csv_cell(json.dumps(value, sort_keys=True, separators=(",", ":")))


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
        _sanitize_csv_cell(mention.source_id),
        _sanitize_csv_cell(mention.external_id),
        _sanitize_csv_cell(mention.canonical_url),
        _sanitize_csv_cell(mention.thread_id),
        _sanitize_csv_cell(mention.author_handle),
        mention.published_at.isoformat() if mention.published_at is not None else "",
        mention.fetched_at.isoformat(),
        _sanitize_csv_cell(mention.title),
        _sanitize_csv_cell(mention.body),
        "" if mention.rating is None else str(mention.rating),
        _sanitize_csv_cell(joined_tags),
        _sanitize_csv_cell(mention.content_hash),
        str(mention.simhash),
        _sanitize_csv_cell(mention.near_dup_cluster_id),
        _sanitize_csv_cell(mention.selector_version),
    ]
    for key, _header in extra_columns:
        row.append(_format_extra_csv_value(mention.extra_fields.get(key)))
    return row


class JsonlExporter:
    """Exports normalized Mentions to a UTF-8 JSON Lines file."""

    def export(self, mentions: Sequence[Mention], destination: str) -> int:
        """Write mentions as one JSON object per line and return count written."""
        path = Path(destination)
        path.parent.mkdir(parents=True, exist_ok=True)
        count = 0
        with path.open("w", encoding="utf-8") as fh:
            for mention in mentions:
                fh.write(f"{mention.model_dump_json()}\n")
                count += 1
        return count


class CsvExporter:
    """Exports normalized Mentions to a UTF-8 CSV file with formula neutralization."""

    def export(self, mentions: Sequence[Mention], destination: str) -> int:
        """Write mentions with canonical CSV headers and return count written."""
        path = Path(destination)
        path.parent.mkdir(parents=True, exist_ok=True)
        count = 0
        extra_columns = _resolve_extra_csv_columns(mentions)
        headers = (*CSV_HEADERS, *(header for _key, header in extra_columns))
        with path.open("w", encoding="utf-8", newline="") as fh:
            writer = csv.writer(fh)
            writer.writerow(headers)
            for mention in mentions:
                writer.writerow(_mention_to_csv_row(mention, extra_columns))
                count += 1
        return count
