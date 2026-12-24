from __future__ import annotations

import calendar
import io
import time
from collections.abc import Mapping, Sequence
from typing import Any

import feedparser

from faramir.connectors.transforms import (
    as_optional_datetime,
    as_optional_str,
    extract_field_from_mapping,
    extract_json_path,
)
from faramir.domain.models import RawDocument, RawMention, SourceConfig
from faramir.domain.schemas import ExtractionPreset
from faramir.domain.selectors import SelectorConfig

_GENERIC_TITLE_PREFIXES: frozenset[str] = frozenset(
    {"job", "jobs", "hiring", "remote", "urgent", "new", "open", "featured", "apply"}
)


def _struct_time_to_epoch(raw_struct: Any) -> int | None:
    if not isinstance(raw_struct, (time.struct_time, tuple)) or len(raw_struct) != 9:
        return None
    try:
        return int(calendar.timegm(raw_struct))
    except (TypeError, ValueError, OverflowError):
        return None


def _extract_entry_body(entry: Mapping[str, Any]) -> Any:
    content = entry.get("content")
    is_seq = isinstance(content, Sequence) and not isinstance(content, (str, bytes, bytearray))
    if is_seq and content and isinstance(content[0], Mapping):
        value = content[0].get("value")
        if value is not None:
            return value
    return entry.get("summary") or entry.get("description")


def _normalize_entry(entry: Mapping[str, Any]) -> dict[str, Any]:
    data = dict(entry)
    author = data.get("author")
    if not author:
        detail = data.get("author_detail")
        if isinstance(detail, Mapping):
            author = detail.get("name")
    return {
        "id": data.get("id"),
        "link": data.get("link"),
        "author": author,
        "published": data.get("published"),
        "updated": data.get("updated"),
        "published_epoch": _struct_time_to_epoch(data.get("published_parsed")),
        "updated_epoch": _struct_time_to_epoch(data.get("updated_parsed")),
        "title": data.get("title"),
        "body": _extract_entry_body(data),
    }


def _extract_job_company(
    *,
    author: str | None,
    title: str | None,
    feed_title: str | None,
) -> str | None:
    norm_feed_title = " ".join(feed_title.split()).lower() if feed_title else ""
    if author:
        cleaned_author = " ".join(author.split()).strip()
        if (
            2 <= len(cleaned_author) <= 60
            and "@" not in cleaned_author
            and cleaned_author.lower() != norm_feed_title
        ):
            return cleaned_author
    if title and ":" in title:
        head, tail = title.split(":", 1)
        company = " ".join(head.split()).strip()
        role = " ".join(tail.split()).strip()
        if (
            2 <= len(company) <= 60
            and len(role) >= 2
            and company.lower() not in _GENERIC_TITLE_PREFIXES
        ):
            return company
    return None


def _extract_field(
    item: Mapping[str, Any],
    selector_config: SelectorConfig,
    field_name: str,
    *,
    base_url: str,
) -> Any:
    field_selector = selector_config.fields.get(field_name)
    if field_selector is None:
        return None
    return extract_field_from_mapping(item, field_selector, base_url=base_url)


class RssAtomParser:
    """Declarative parser for RSS 2.0 and Atom XML feeds via in-memory feedparser."""

    def parse(
        self,
        doc: RawDocument,
        source: SourceConfig,
        selector_config: SelectorConfig,
    ) -> Sequence[RawMention]:
        """Parse RSS/Atom XML body into RawMention items without network I/O or raising."""
        if doc.not_modified or not doc.body.strip():
            return ()
        parsed: Any = feedparser.parse(io.BytesIO(doc.body.encode("utf-8")))
        raw_entries = parsed.get("entries") if isinstance(parsed, Mapping) else getattr(
            parsed, "entries", None
        )
        if not isinstance(raw_entries, Sequence) or not raw_entries:
            return ()

        normalized_payload = {
            "entries": [
                _normalize_entry(entry) for entry in raw_entries if isinstance(entry, Mapping)
            ]
        }
        selected = extract_json_path(normalized_payload, selector_config.item_selector)
        if not isinstance(selected, list):
            return ()

        feed_meta = parsed.get("feed") if isinstance(parsed, Mapping) else getattr(
            parsed, "feed", None
        )
        feed_title = (
            as_optional_str(feed_meta.get("title")) if isinstance(feed_meta, Mapping) else None
        )

        mentions: list[RawMention] = []
        for item in selected:
            if not isinstance(item, Mapping):
                continue
            author_handle = as_optional_str(
                _extract_field(item, selector_config, "author_handle", base_url=doc.url)
            )
            title = as_optional_str(
                _extract_field(item, selector_config, "title", base_url=doc.url)
            )
            extra_fields: dict[str, Any] = {}
            if source.preset == ExtractionPreset.JOB:
                company = _extract_job_company(
                    author=author_handle or as_optional_str(item.get("author")),
                    title=title,
                    feed_title=feed_title,
                )
                if company is not None:
                    extra_fields["company"] = company
            mentions.append(
                RawMention(
                    source_id=source.source_id,
                    selector_version=selector_config.version,
                    fetched_at=doc.fetched_at,
                    external_id=as_optional_str(
                        _extract_field(item, selector_config, "external_id", base_url=doc.url)
                    ),
                    canonical_url=as_optional_str(
                        _extract_field(item, selector_config, "canonical_url", base_url=doc.url)
                    ),
                    author_handle=author_handle,
                    published_at=as_optional_datetime(
                        _extract_field(item, selector_config, "published_at", base_url=doc.url)
                    ),
                    title=title,
                    body=as_optional_str(
                        _extract_field(item, selector_config, "body", base_url=doc.url)
                    ),
                    schema_preset=source.preset.value,
                    extra_fields=extra_fields,
                )
            )
        return tuple(mentions)
