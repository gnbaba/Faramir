from __future__ import annotations

import json
import xml.etree.ElementTree as ET
from collections.abc import Mapping
from datetime import UTC, datetime
from email.utils import format_datetime
from typing import Any
from urllib.parse import urlsplit

from faramir.domain.compile import CompiledDataset, CompileRecipe
from faramir.domain.models import Mention
from faramir.infrastructure.exports.file_exporter import strip_illegal_xml_chars

_DEFAULT_CHANNEL_LINK = "https://faramir.local/"


def _as_utc(value: datetime) -> datetime:
    if value.tzinfo is None or value.utcoffset() is None:
        return value.replace(tzinfo=UTC)
    return value.astimezone(UTC)


def _format_rfc2822(value: datetime) -> str:
    return format_datetime(_as_utc(value), usegmt=True)


def _is_safe_http_url(url: str | None) -> bool:
    if not url:
        return False
    stripped = url.strip()
    if not stripped or any(ch.isspace() or ord(ch) < 32 for ch in stripped):
        return False
    parsed = urlsplit(stripped)
    return parsed.scheme.lower() in {"http", "https"} and bool(parsed.netloc)


def _clean(text: str) -> str:
    return strip_illegal_xml_chars(text)


def _format_extra_value(value: Any) -> str:
    if value is None:
        return ""
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, (list, tuple)):
        return ", ".join(str(item) for item in value)
    if isinstance(value, dict):
        return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return str(value)


def _build_description(body: str | None, extra_fields: Mapping[str, Any]) -> str:
    parts: list[str] = []
    if body:
        cleaned_body = _clean(body).strip()
        if cleaned_body:
            parts.append(cleaned_body)
    extra_lines: list[str] = []
    for key in sorted(extra_fields):
        formatted = _clean(_format_extra_value(extra_fields[key])).strip()
        if formatted:
            extra_lines.append(f"{_clean(str(key))}: {formatted}")
    if extra_lines:
        parts.append("\n".join(extra_lines))
    return "\n\n".join(parts)


def _append_text(parent: ET.Element, tag: str, text: str) -> ET.Element:
    elem = ET.SubElement(parent, tag)
    elem.text = _clean(text)
    return elem


def _parse_optional_datetime(value: Any) -> datetime | None:
    if isinstance(value, datetime):
        return value
    if isinstance(value, str) and value.strip():
        try:
            return datetime.fromisoformat(value.strip())
        except ValueError:
            return None
    return None


def _emit_mention_item(channel: ET.Element, mention: Mention) -> None:
    item = ET.SubElement(channel, "item")
    title = (mention.title or "").strip() or mention.canonical_url or mention.external_id
    _append_text(item, "title", title or "Untitled")

    if _is_safe_http_url(mention.canonical_url):
        _append_text(item, "link", mention.canonical_url.strip())

    guid = _append_text(item, "guid", f"{mention.source_id}:{mention.external_id}")
    guid.set("isPermaLink", "false")

    pub_dt = mention.published_at or mention.fetched_at
    _append_text(item, "pubDate", _format_rfc2822(pub_dt))

    description = _build_description(mention.body, mention.extra_fields)
    if description:
        _append_text(item, "description", description)

    categories = list(dict.fromkeys([mention.source_id, *(t for t in mention.tags if t)]))
    for category in categories:
        _append_text(item, "category", category)


def _emit_row_item(
    channel: ET.Element,
    dataset: CompiledDataset,
    row: Mapping[str, Any],
    row_index: int,
) -> None:
    item = ET.SubElement(channel, "item")
    core_by_key = {col.key: col.header for col in dataset.columns if not col.is_extra}
    extra_cols = [col for col in dataset.columns if col.is_extra]

    def _core_val(key: str) -> Any:
        header = core_by_key.get(key)
        return row.get(header) if header is not None else row.get(key)

    raw_title = _core_val("title")
    raw_url = _core_val("canonical_url")
    raw_source = _core_val("source_id")
    raw_ext_id = _core_val("external_id")

    url_str = raw_url.strip() if isinstance(raw_url, str) and _is_safe_http_url(raw_url) else None
    title_str = (
        str(raw_title).strip()
        if raw_title is not None and str(raw_title).strip()
        else (url_str or (str(raw_ext_id).strip() if raw_ext_id else "Untitled"))
    )
    _append_text(item, "title", title_str)

    if url_str is not None:
        _append_text(item, "link", url_str)

    if raw_source and raw_ext_id:
        guid = _append_text(item, "guid", f"{raw_source}:{raw_ext_id}")
        guid.set("isPermaLink", "false")
    elif url_str is not None:
        guid = _append_text(item, "guid", url_str)
        guid.set("isPermaLink", "true")
    else:
        guid = _append_text(item, "guid", f"row:{row_index}")
        guid.set("isPermaLink", "false")

    pub_dt = _parse_optional_datetime(_core_val("published_at")) or _parse_optional_datetime(
        _core_val("fetched_at")
    )
    if pub_dt is not None:
        _append_text(item, "pubDate", _format_rfc2822(pub_dt))

    raw_body = _core_val("body")
    body_str = str(raw_body) if raw_body is not None else None
    extras = {col.key: row.get(col.header) for col in extra_cols}
    description = _build_description(body_str, extras)
    if description:
        _append_text(item, "description", description)

    raw_tags = _core_val("tags")
    tags: list[str] = []
    if isinstance(raw_tags, (list, tuple)):
        tags = [str(t).strip() for t in raw_tags if str(t).strip()]
    elif isinstance(raw_tags, str) and raw_tags.strip():
        tags = [part.strip() for part in raw_tags.split("|") if part.strip()]

    categories: list[str] = []
    if raw_source and str(raw_source).strip():
        categories.append(str(raw_source).strip())
    categories.extend(tags)
    for category in dict.fromkeys(categories):
        _append_text(item, "category", category)


def _resolve_channel_link(dataset: CompiledDataset) -> str:
    for mention in dataset.mentions:
        if _is_safe_http_url(mention.canonical_url):
            return mention.canonical_url.strip()
    url_header = next(
        (col.header for col in dataset.columns if not col.is_extra and col.key == "canonical_url"),
        "canonical_url",
    )
    for row in dataset.rows:
        candidate = row.get(url_header)
        if isinstance(candidate, str) and _is_safe_http_url(candidate):
            return candidate.strip()
    return _DEFAULT_CHANNEL_LINK


def render_compiled_rss_xml(
    dataset: CompiledDataset,
    recipe: CompileRecipe,
    *,
    compiled_at: datetime | None = None,
) -> str:
    """Render a CompiledDataset into a valid UTF-8 RSS 2.0 XML document."""
    timestamp = compiled_at or datetime.now(UTC)
    rss = ET.Element("rss", attrib={"version": "2.0"})
    channel = ET.SubElement(rss, "channel")

    channel_title = recipe.name.strip() or "Faramir Compiled Feed"
    _append_text(channel, "title", channel_title)
    _append_text(channel, "link", _resolve_channel_link(dataset))

    sources_text = ", ".join(dataset.sources_included) if dataset.sources_included else "none"
    channel_desc = (
        recipe.description.strip()
        or f"Compiled {len(dataset.rows)} item(s) from sources: {sources_text}"
    )
    _append_text(channel, "description", channel_desc)
    _append_text(channel, "lastBuildDate", _format_rfc2822(timestamp))
    _append_text(channel, "generator", "Faramir")

    if dataset.mentions:
        for mention in dataset.mentions:
            _emit_mention_item(channel, mention)
    else:
        for idx, row in enumerate(dataset.rows):
            _emit_row_item(channel, dataset, row, idx)

    ET.indent(rss, space="  ")
    xml_body = ET.tostring(rss, encoding="unicode")
    return f'<?xml version="1.0" encoding="UTF-8"?>\n{xml_body}\n'
