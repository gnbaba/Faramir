from __future__ import annotations

import hashlib
import json
import math
import re
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from typing import Any
from urllib.parse import urljoin, urlsplit, urlunsplit

from parsel import Selector

from faramir.connectors.static_html.embedded_state import extract_embedded_state_payload
from faramir.connectors.transforms import (
    apply_transform,
    as_optional_str,
    coerce_float,
    extract_field_from_mapping,
    extract_json_path,
    parse_datetime_utc,
    resolve_handle_or_slug_url,
    strip_html,
)
from faramir.domain.enums import PaginationMode
from faramir.domain.field_coercion import coerce_extracted_field
from faramir.domain.models import RawDocument, RawMention, SourceConfig, validate_http_url
from faramir.domain.schemas import (
    ExtractionFieldType,
    ExtractionPreset,
    resolve_core_field,
    resolve_extraction_schema,
)
from faramir.domain.selectors import FieldSelector, SelectorConfig

_HTML_PREFIXES = frozenset({"css", "xpath"})


def _build_selector(html: str) -> Selector | None:
    """Safely build a parsel Selector, returning None on blank or malformed HTML."""
    if not html.strip():
        return None
    try:
        return Selector(text=html)
    except Exception:
        return None


def _split_html_selector(expr: str) -> tuple[str, str] | None:
    prefix, sep, body = expr.partition(":")
    query = body.strip()
    if sep != ":" or not query or prefix not in _HTML_PREFIXES:
        return None
    return (prefix, query)


def select_nodes(root: Selector, expr: str) -> list[Selector]:
    """Evaluate a css: or xpath: selector into a list of matching nodes."""
    parsed = _split_html_selector(expr)
    if parsed is None:
        return []
    prefix, query = parsed
    try:
        matches = root.css(query) if prefix == "css" else root.xpath(query)
        return list(matches)
    except Exception:
        return []


def extract_values(node: Selector, expr: str) -> list[str]:
    """Extract raw string values via a css: or xpath: selector without raising."""
    parsed = _split_html_selector(expr)
    if parsed is None:
        return []
    prefix, query = parsed
    try:
        matches = node.css(query) if prefix == "css" else node.xpath(query)
        return [str(val) for val in matches.getall()]
    except Exception:
        return []


def _extract_price_value(
    raw_values: Sequence[str],
    field_selector: FieldSelector,
    *,
    expr: str,
    base_url: str | None = None,
    clean_html: bool = False,
) -> float | None:
    """Extract a numeric price from single or split text nodes (e.g. 'Starting at', '$499')."""
    parts: list[str] = []
    for raw in raw_values:
        if not raw.strip():
            continue
        cleaned = (
            _clean_html_candidate(expr, raw, field_selector.transform)
            if clean_html
            else raw.strip()
        )
        if cleaned and cleaned.strip():
            parts.append(cleaned.strip())
    if not parts:
        return None

    joined = " ".join(parts)
    out = apply_transform(
        joined,
        field_selector.transform,
        pattern=field_selector.pattern,
        base_url=base_url,
    )
    coerced = coerce_extracted_field(out, ExtractionFieldType.PRICE, base_url=base_url)
    if isinstance(coerced, (int, float)) and not isinstance(coerced, bool):
        return float(coerced)

    # Fall back to individual chunks (last-to-first prefers sale price over original price)
    for part in reversed(parts):
        part_out = apply_transform(
            part,
            field_selector.transform,
            pattern=field_selector.pattern,
            base_url=base_url,
        )
        part_coerced = coerce_extracted_field(
            part_out, ExtractionFieldType.PRICE, base_url=base_url
        )
        if isinstance(part_coerced, (int, float)) and not isinstance(part_coerced, bool):
            return float(part_coerced)
    return None


def extract_field_from_node(
    node: Selector,
    field_selector: FieldSelector,
    *,
    base_url: str | None = None,
) -> Any:
    """Extract and transform the first valid non-blank value across fallback expressions."""
    for expr in field_selector.expr:
        raw_values = extract_values(node, expr)
        if not raw_values:
            continue
        if field_selector.transform == "parse_price":
            price_val = _extract_price_value(
                raw_values,
                field_selector,
                expr=expr,
                base_url=base_url,
                clean_html=False,
            )
            if price_val is not None:
                return price_val
            continue
        if field_selector.transform == "join_whitespace":
            candidate: str | None = " ".join(v for v in raw_values if v.strip()) or None
        else:
            candidate = next((v for v in raw_values if v.strip()), None)
        if candidate is None:
            continue
        out = apply_transform(
            candidate,
            field_selector.transform,
            pattern=field_selector.pattern,
            base_url=base_url,
        )
        if out is not None and not (isinstance(out, str) and not out.strip()):
            return out
    return None


def _normalized_origin(url: str) -> tuple[str, str, int] | None:
    try:
        parsed = urlsplit(url)
        port = parsed.port
    except ValueError:
        return None
    scheme = parsed.scheme.lower()
    hostname = (parsed.hostname or "").lower()
    if scheme not in {"http", "https"} or not hostname:
        return None
    if parsed.username is not None or parsed.password is not None:
        return None
    effective_port = port if port is not None else (80 if scheme == "http" else 443)
    return (scheme, hostname, effective_port)


def extract_next_page_url(doc: RawDocument, selector_config: SelectorConfig) -> str | None:
    """Extract and validate a same-origin next-page URL from HTML markup."""
    pagination = selector_config.pagination
    if (
        pagination.mode != PaginationMode.NEXT_LINK
        or pagination.next_selector is None
        or not doc.body.strip()
    ):
        return None
    root = _build_selector(doc.body)
    if root is None:
        return None
    raw_href = next(
        (val.strip() for val in extract_values(root, pagination.next_selector) if val.strip()),
        None,
    )
    if raw_href is None:
        return None
    try:
        resolved = urljoin(doc.url, raw_href)
        validate_http_url(resolved)
        parsed = urlsplit(resolved)
    except ValueError:
        return None
    if parsed.username is not None or parsed.password is not None:
        return None
    doc_origin = _normalized_origin(doc.url)
    next_origin = _normalized_origin(resolved)
    if doc_origin is None or next_origin is None or doc_origin != next_origin:
        return None
    return urlunsplit((parsed.scheme, parsed.netloc, parsed.path, parsed.query, ""))


def _fallback_detail_url(url: str) -> str | None:
    try:
        validate_http_url(url)
        parsed = urlsplit(url)
        _ = parsed.port
    except ValueError:
        return None
    stripped = urlunsplit((parsed.scheme, parsed.netloc, parsed.path, parsed.query, ""))
    try:
        return validate_http_url(stripped)
    except ValueError:
        return None


def extract_detail_urls(doc: RawDocument, selector_config: SelectorConfig) -> tuple[str, ...]:
    """Extract, validate, filter, and deduplicate detail-page URLs from a listing document."""
    detail_page = selector_config.detail_page
    if detail_page is None or doc.not_modified or not doc.body.strip():
        return ()
    root = _build_selector(doc.body)
    if root is None:
        return ()

    compiled_pattern: re.Pattern[str] | None = None
    if detail_page.url_pattern is not None:
        try:
            compiled_pattern = re.compile(detail_page.url_pattern)
        except re.error:
            return ()

    doc_origin = _normalized_origin(doc.url) if detail_page.same_origin_only else None
    nodes = select_nodes(root, detail_page.link_selector)
    urls: list[str] = []

    for node in nodes:
        if getattr(node.root, "tag", None) is not None:
            raw_href: str | None = node.attrib.get("href")
        else:
            raw_href = node.get()
        if not isinstance(raw_href, str):
            continue
        cleaned = raw_href.strip()
        if not cleaned:
            continue
        try:
            resolved = urljoin(doc.url, cleaned)
            validate_http_url(resolved)
            parsed = urlsplit(resolved)
            _ = parsed.port
        except ValueError:
            continue
        if parsed.username is not None or parsed.password is not None:
            continue
        if detail_page.same_origin_only:
            target_origin = _normalized_origin(resolved)
            if doc_origin is None or target_origin is None or doc_origin != target_origin:
                continue
        normalized = urlunsplit((parsed.scheme, parsed.netloc, parsed.path, parsed.query, ""))
        if compiled_pattern is not None and compiled_pattern.search(normalized) is None:
            continue
        urls.append(normalized)

    return tuple(dict.fromkeys(urls))


def _needs_html_strip(expr: str, raw: str) -> bool:
    parsed = _split_html_selector(expr)
    if parsed is None or parsed[0] != "css":
        return False
    query = parsed[1]
    if "::text" in query or "::attr(" in query:
        return False
    return "<" in raw and ">" in raw


def _clean_html_candidate(expr: str, raw: str, transform: str | None) -> str | None:
    if transform != "strip_html" and _needs_html_strip(expr, raw):
        return strip_html(raw)
    return raw


def _coerce_undeclared_extra_value(
    raw_value: Any,
    *,
    base_url: str | None = None,
) -> str | int | float | bool | list[str] | None:
    """Preserve typed transform scalars on undeclared extra_fields; else coerce as STRING."""
    if isinstance(raw_value, bool):
        return raw_value
    if isinstance(raw_value, (int, float)):
        return raw_value if math.isfinite(raw_value) else None
    if isinstance(raw_value, datetime):
        dt_utc = (
            raw_value.replace(tzinfo=UTC)
            if raw_value.tzinfo is None or raw_value.utcoffset() is None
            else raw_value.astimezone(UTC)
        )
        return dt_utc.isoformat()
    return coerce_extracted_field(raw_value, ExtractionFieldType.STRING, base_url=base_url)


def extract_extra_field_from_node(
    node: Selector,
    field_selector: FieldSelector,
    field_type: ExtractionFieldType | None = None,
    *,
    base_url: str | None = None,
) -> str | int | float | bool | list[str] | None:
    """Extract, clean, transform, and coerce one extra_fields value across fallback selectors."""
    for expr in field_selector.expr:
        raw_values = extract_values(node, expr)
        if not raw_values:
            continue
        if field_type == ExtractionFieldType.LIST and field_selector.transform is None:
            cleaned_values = [
                cleaned
                for raw in raw_values
                if raw.strip()
                and (cleaned := _clean_html_candidate(expr, raw, None)) is not None
                and cleaned.strip()
            ]
            if not cleaned_values:
                continue
            raw_input: Any = cleaned_values if len(cleaned_values) > 1 else cleaned_values[0]
            coerced = coerce_extracted_field(raw_input, field_type, base_url=base_url)
            if coerced is not None:
                return coerced
            continue

        if (
            field_selector.transform == "parse_price"
            or field_type == ExtractionFieldType.PRICE
        ):
            price_val = _extract_price_value(
                raw_values,
                field_selector,
                expr=expr,
                base_url=base_url,
                clean_html=True,
            )
            if price_val is not None:
                return price_val
            continue

        if field_selector.transform == "join_whitespace":
            transform = field_selector.transform
            cleaned_parts = [
                cleaned
                for v in raw_values
                if v.strip()
                and (cleaned := _clean_html_candidate(expr, v, transform)) is not None
                and cleaned.strip()
            ]
            candidate: str | None = " ".join(cleaned_parts) or None
        else:
            raw_first = next((v for v in raw_values if v.strip()), None)
            candidate = (
                _clean_html_candidate(expr, raw_first, field_selector.transform)
                if raw_first is not None
                else None
            )
        if candidate is None:
            continue
        out = apply_transform(
            candidate,
            field_selector.transform,
            pattern=field_selector.pattern,
            base_url=base_url,
        )
        coerced = (
            coerce_extracted_field(out, field_type, base_url=base_url)
            if field_type is not None
            else _coerce_undeclared_extra_value(out, base_url=base_url)
        )
        if coerced is not None:
            return coerced
    return None


def _extract_field(
    node: Selector,
    selector_config: SelectorConfig,
    field_name: str,
    *,
    base_url: str,
    aliases: tuple[str, ...] = (),
) -> Any:
    field_selector = selector_config.fields.get(field_name)
    if field_selector is None:
        for alias in aliases:
            field_selector = selector_config.fields.get(alias)
            if field_selector is not None:
                break
    if field_selector is None:
        return None
    return extract_field_from_node(node, field_selector, base_url=base_url)


def _extract_tags_from_node(
    node: Selector,
    selector_config: SelectorConfig,
    *,
    base_url: str,
) -> tuple[str, ...]:
    field_selector = selector_config.fields.get("tags")
    if field_selector is None:
        return ()
    for expr in field_selector.expr:
        raw_values = extract_values(node, expr)
        if not raw_values:
            continue
        cleaned_values = [
            cleaned
            for raw in raw_values
            if raw.strip()
            and (cleaned := _clean_html_candidate(expr, raw, field_selector.transform)) is not None
            and cleaned.strip()
        ]
        if not cleaned_values:
            continue
        if field_selector.transform is not None:
            transformed = [
                out
                for val in cleaned_values
                if (
                    out := apply_transform(
                        val,
                        field_selector.transform,
                        pattern=field_selector.pattern,
                        base_url=base_url,
                    )
                )
                is not None
            ]
            if not transformed:
                continue
            raw_input: Any = transformed if len(transformed) > 1 else transformed[0]
        else:
            raw_input = cleaned_values if len(cleaned_values) > 1 else cleaned_values[0]
        coerced = coerce_extracted_field(raw_input, ExtractionFieldType.LIST)
        if isinstance(coerced, list) and coerced:
            return tuple(coerced)
    return ()


def _extract_embedded_core_field(
    item: Mapping[str, Any],
    selector_config: SelectorConfig,
    field_name: str,
    *,
    base_url: str,
    aliases: tuple[str, ...] = (),
) -> Any:
    field_selector = selector_config.fields.get(field_name)
    if field_selector is None:
        for alias in aliases:
            field_selector = selector_config.fields.get(alias)
            if field_selector is not None:
                break
    if field_selector is None:
        return None
    return extract_field_from_mapping(item, field_selector, base_url=base_url)


def _derive_embedded_external_id(
    item: Mapping[str, Any],
    *,
    canonical_url: str | None,
    used_url_fallback: bool,
) -> str:
    if canonical_url and not used_url_fallback:
        return hashlib.sha256(canonical_url.encode("utf-8")).hexdigest()[:16]
    canonical_json = json.dumps(item, sort_keys=True, default=str, separators=(",", ":"))
    return hashlib.sha256(canonical_json.encode("utf-8")).hexdigest()[:16]


def _coerce_embedded_extra_value(
    raw_value: Any,
    field_type: ExtractionFieldType | None,
    *,
    base_url: str | None = None,
) -> str | int | float | bool | list[str] | None:
    if raw_value is None:
        return None
    if field_type is not None:
        return coerce_extracted_field(raw_value, field_type, base_url=base_url)
    if isinstance(raw_value, (list, tuple)):
        coerced_list = coerce_extracted_field(raw_value, ExtractionFieldType.LIST)
        return coerced_list if isinstance(coerced_list, list) else None
    return _coerce_undeclared_extra_value(raw_value, base_url=base_url)


def _parse_embedded_state(
    doc: RawDocument,
    source: SourceConfig,
    selector_config: SelectorConfig,
) -> Sequence[RawMention]:
    embedded_cfg = selector_config.embedded_state
    if embedded_cfg is None or not doc.body.strip():
        return ()
    if selector_config.item_selector.partition(":")[0] != "json":
        return ()
    payload = extract_embedded_state_payload(doc.body, embedded_cfg)
    if payload is None:
        return ()
    raw_items = extract_json_path(payload, selector_config.item_selector)
    if isinstance(raw_items, Mapping):
        item_list: list[Mapping[str, Any]] = [raw_items]
    elif isinstance(raw_items, list):
        item_list = [entry for entry in raw_items if isinstance(entry, Mapping)]
    else:
        return ()
    if not item_list:
        return ()

    schema = resolve_extraction_schema(source)
    field_types = {spec.name: spec.field_type for spec in schema.fields}
    is_typed_schema = schema.preset != ExtractionPreset.MENTION
    has_url_selector = (
        "canonical_url" in selector_config.fields or "url" in selector_config.fields
    )
    has_id_selector = "external_id" in selector_config.fields
    has_body_selector = "body" in selector_config.fields

    mentions: list[RawMention] = []
    for item in item_list:
        raw_url = _extract_embedded_core_field(
            item, selector_config, "canonical_url", base_url=doc.url, aliases=("url",)
        )
        handle_url = resolve_handle_or_slug_url(
            raw_url,
            item=item,
            base_url=doc.url,
            selector_config=selector_config,
            preset=schema.preset,
        )
        canonical_url: str | None
        if handle_url is not None:
            canonical_url = handle_url
        elif is_typed_schema:
            coerced_url = coerce_extracted_field(
                raw_url, ExtractionFieldType.URL, base_url=doc.url
            )
            canonical_url = coerced_url if isinstance(coerced_url, str) else None
        else:
            canonical_url = as_optional_str(raw_url)
        used_url_fallback = False
        if canonical_url is None and (
            not has_url_selector
            or len(item_list) == 1
            or selector_config.detail_page is not None
            or doc.crawl_stage == "detail"
        ):
            canonical_url = _fallback_detail_url(doc.url)
            used_url_fallback = True

        external_id = as_optional_str(
            _extract_embedded_core_field(item, selector_config, "external_id", base_url=doc.url)
        )
        if external_id is None and not has_id_selector:
            external_id = _derive_embedded_external_id(
                item,
                canonical_url=canonical_url,
                used_url_fallback=used_url_fallback,
            )

        title = as_optional_str(
            _extract_embedded_core_field(item, selector_config, "title", base_url=doc.url)
        )
        body = as_optional_str(
            _extract_embedded_core_field(item, selector_config, "body", base_url=doc.url)
        )
        if body is None and not has_body_selector and title is not None:
            body = title

        raw_tags = _extract_embedded_core_field(item, selector_config, "tags", base_url=doc.url)
        coerced_tags = coerce_extracted_field(raw_tags, ExtractionFieldType.LIST)
        tags = tuple(coerced_tags) if isinstance(coerced_tags, list) else ()

        extra_fields: dict[str, Any] = {}
        for extra_name, extra_selector in selector_config.extra_fields.items():
            if resolve_core_field(extra_name) is not None:
                continue
            raw_extra = extract_field_from_mapping(item, extra_selector, base_url=doc.url)
            extra_fields[extra_name] = _coerce_embedded_extra_value(
                raw_extra,
                field_types.get(extra_name),
                base_url=doc.url,
            )

        mentions.append(
            RawMention(
                source_id=source.source_id,
                selector_version=selector_config.version,
                fetched_at=doc.fetched_at,
                external_id=external_id,
                canonical_url=canonical_url,
                thread_id=as_optional_str(
                    _extract_embedded_core_field(
                        item, selector_config, "thread_id", base_url=doc.url
                    )
                ),
                author_handle=as_optional_str(
                    _extract_embedded_core_field(
                        item,
                        selector_config,
                        "author_handle",
                        base_url=doc.url,
                        aliases=("author",),
                    )
                ),
                published_at=parse_datetime_utc(
                    _extract_embedded_core_field(
                        item,
                        selector_config,
                        "published_at",
                        base_url=doc.url,
                        aliases=("posted_at",),
                    )
                ),
                title=title,
                body=body,
                rating=coerce_float(
                    _extract_embedded_core_field(item, selector_config, "rating", base_url=doc.url)
                ),
                tags=tags,
                schema_preset=schema.preset.value,
                extra_fields=extra_fields,
            )
        )
    return tuple(mentions)


class StaticHtmlParser:
    """Declarative Tier 2 HTML parser powered by parsel CSS and XPath selectors."""

    def extract_detail_urls(
        self,
        doc: RawDocument,
        source: SourceConfig,
        selector_config: SelectorConfig,
    ) -> tuple[str, ...]:
        """Extract candidate detail-page URLs from a listing document."""
        _ = source
        return extract_detail_urls(doc, selector_config)

    def extract_next_page_url(
        self,
        doc: RawDocument,
        source: SourceConfig,
        selector_config: SelectorConfig,
    ) -> str | None:
        """Validate next_selector syntax and extract a same-origin next-page URL."""
        _ = source
        pagination = selector_config.pagination
        if pagination.next_selector is not None and doc.body.strip():
            parsed = _split_html_selector(pagination.next_selector)
            if parsed is not None:
                root = _build_selector(doc.body)
                if root is not None:
                    prefix, query = parsed
                    if prefix == "css":
                        root.css(query)
                    else:
                        root.xpath(query)
        return extract_next_page_url(doc, selector_config)

    def parse(
        self,
        doc: RawDocument,
        source: SourceConfig,
        selector_config: SelectorConfig,
    ) -> Sequence[RawMention]:
        """Parse static HTML into RawMention items without raising on bad markup."""
        if doc.not_modified or doc.crawl_stage == "listing_no_links":
            return ()
        if selector_config.embedded_state is not None:
            return _parse_embedded_state(doc, source, selector_config)
        root = _build_selector(doc.body)
        if root is None:
            return ()
        nodes = select_nodes(root, selector_config.item_selector)
        if not nodes:
            return ()

        schema = resolve_extraction_schema(source)
        field_types = {spec.name: spec.field_type for spec in schema.fields}
        is_typed_schema = schema.preset != ExtractionPreset.MENTION

        mentions: list[RawMention] = []
        for node in nodes:
            raw_url = _extract_field(
                node, selector_config, "canonical_url", base_url=doc.url, aliases=("url",)
            )
            canonical_url: str | None
            if is_typed_schema:
                coerced_url = coerce_extracted_field(
                    raw_url, ExtractionFieldType.URL, base_url=doc.url
                )
                canonical_url = coerced_url if isinstance(coerced_url, str) else None
            else:
                canonical_url = as_optional_str(raw_url)
            if canonical_url is None and (
                selector_config.detail_page is not None or doc.crawl_stage == "detail"
            ):
                canonical_url = _fallback_detail_url(doc.url)

            extra_fields: dict[str, Any] = {}
            for extra_name, extra_selector in selector_config.extra_fields.items():
                if resolve_core_field(extra_name) is not None:
                    continue
                extra_type = field_types.get(extra_name)
                extra_fields[extra_name] = extract_extra_field_from_node(
                    node,
                    extra_selector,
                    extra_type,
                    base_url=doc.url,
                )

            mentions.append(
                RawMention(
                    source_id=source.source_id,
                    selector_version=selector_config.version,
                    fetched_at=doc.fetched_at,
                    external_id=as_optional_str(
                        _extract_field(node, selector_config, "external_id", base_url=doc.url)
                    ),
                    canonical_url=canonical_url,
                    thread_id=as_optional_str(
                        _extract_field(node, selector_config, "thread_id", base_url=doc.url)
                    ),
                    author_handle=as_optional_str(
                        _extract_field(
                            node,
                            selector_config,
                            "author_handle",
                            base_url=doc.url,
                            aliases=("author",),
                        )
                    ),
                    published_at=parse_datetime_utc(
                        _extract_field(
                            node,
                            selector_config,
                            "published_at",
                            base_url=doc.url,
                            aliases=("posted_at",),
                        )
                    ),
                    title=as_optional_str(
                        _extract_field(node, selector_config, "title", base_url=doc.url)
                    ),
                    body=as_optional_str(
                        _extract_field(node, selector_config, "body", base_url=doc.url)
                    ),
                    rating=coerce_float(
                        _extract_field(node, selector_config, "rating", base_url=doc.url)
                    ),
                    tags=_extract_tags_from_node(node, selector_config, base_url=doc.url),
                    schema_preset=schema.preset.value,
                    extra_fields=extra_fields,
                )
            )
        return tuple(mentions)
