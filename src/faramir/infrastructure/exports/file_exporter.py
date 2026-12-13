from __future__ import annotations

import csv
from collections.abc import Sequence
from pathlib import Path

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


def _mention_to_csv_row(mention: Mention) -> list[str]:
    joined_tags = "|".join(mention.tags)
    return [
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
        with path.open("w", encoding="utf-8", newline="") as fh:
            writer = csv.writer(fh)
            writer.writerow(CSV_HEADERS)
            for mention in mentions:
                writer.writerow(_mention_to_csv_row(mention))
                count += 1
        return count
