from __future__ import annotations

import hashlib
import json
import math
import re
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from typing import Any
from urllib.parse import urljoin, urlsplit, urlunsplit

from faramir.connectors.transforms import (
    as_optional_datetime,
    as_optional_float,
    as_optional_str,
    extract_field_from_mapping,
    extract_json_path,
)
from faramir.domain.enums import PaginationMode
from faramir.domain.field_coercion import coerce_extracted_field
from faramir.domain.models import RawDocument, RawMention, SourceConfig, validate_http_url
from faramir.domain.schemas import (
    ExtractionFieldType,
    resolve_core_field,
    resolve_extraction_schema,
)
from faramir.domain.selectors import FieldSelector, SelectorConfig

_UNSAFE_URL_SCHEMES = ("javascript:", "data:", "vbscript:")
_BARE_HANDLE_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{1,160}$")


def _resolve_shopify_handle_url(
    raw_value: Any,
    *,
    item: Mapping[str, Any],
    base_url: str,
    selector_config: SelectorConfig,
) -> str | None:
    if not isinstance(raw_value, str):
        return None
    cleaned = raw_value.replace("\x00", "").strip()
    if "/" in cleaned or ":" in cleaned or _BARE_HANDLE_RE.fullmatch(cleaned) is None:
        return None
    url_sel = selector_config.fields.get("canonical_url") or selector_config.fields.get("url")
    from_handle_expr = url_sel is not None and any(
        expr.strip() == "json:$.handle" for expr in url_sel.expr
    )
    is_shopify_like = (
        from_handle_expr
        or "products.json" in base_url.lower()
        or "variants" in item
        or "product_type" in item
    )
    if not is_shopify_like:
        return None
    try:
        parsed = urlsplit(base_url)
    except ValueError:
        return None
    if not parsed.scheme or not parsed.netloc:
        return None
    origin = urlunsplit((parsed.scheme, parsed.netloc, "/", "", ""))
    return _clean_http_url(f"/products/{cleaned}", base_url=origin)


def _clean_http_url(raw_value: Any, *, base_url: str) -> str | None:
    if not isinstance(raw_value, str):
        return None
    cleaned = raw_value.replace("\x00", "").strip()
    if not cleaned or cleaned.lower().startswith(_UNSAFE_URL_SCHEMES):
        return None
    try:
        resolved = urljoin(base_url, cleaned)
        validated = validate_http_url(resolved)
        parsed = urlsplit(validated)
        _ = parsed.port
    except ValueError:
        return None
    if parsed.username is not None or parsed.password is not None:
        return None
    return urlunsplit((parsed.scheme, parsed.netloc, parsed.path, parsed.query, ""))


def _fallback_doc_url(url: str) -> str:
    try:
        parsed = urlsplit(url)
        stripped = urlunsplit((parsed.scheme, parsed.netloc, parsed.path, parsed.query, ""))
        return validate_http_url(stripped)
    except ValueError:
        return url


def _extract_core_field(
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


def _extract_tags(raw_value: Any) -> tuple[str, ...]:
    coerced = coerce_extracted_field(raw_value, ExtractionFieldType.LIST)
    if isinstance(coerced, list):
        return tuple(coerced)
    return ()


def _coerce_undeclared_extra_value(
    raw_value: Any,
    *,
    base_url: str | None = None,
) -> str | int | float | bool | list[str] | None:
    """Preserve native JSON scalars and list[str] on undeclared extra_fields."""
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
    if isinstance(raw_value, (list, tuple)):
        coerced_list = coerce_extracted_field(raw_value, ExtractionFieldType.LIST)
        return coerced_list if isinstance(coerced_list, list) else None
    return coerce_extracted_field(raw_value, ExtractionFieldType.STRING, base_url=base_url)


def _extract_extra_field(
    item: Mapping[str, Any],
    field_selector: FieldSelector,
    field_type: ExtractionFieldType | None,
    *,
    base_url: str,
) -> str | int | float | bool | list[str] | None:
    raw_value = extract_field_from_mapping(item, field_selector, base_url=base_url)
    if raw_value is None:
        return None
    if field_type is not None:
        return coerce_extracted_field(raw_value, field_type, base_url=base_url)
    return _coerce_undeclared_extra_value(raw_value, base_url=base_url)


def _derive_fallback_external_id(
    item: Mapping[str, Any],
    *,
    canonical_url: str,
    used_url_fallback: bool,
) -> str:
    if not used_url_fallback:
        return hashlib.sha256(canonical_url.encode("utf-8")).hexdigest()[:16]
    canonical_json = json.dumps(item, sort_keys=True, default=str, separators=(",", ":"))
    return hashlib.sha256(canonical_json.encode("utf-8")).hexdigest()[:16]


def _derive_fallback_body(
    *,
    title: str | None,
    extra_fields: Mapping[str, Any],
    item: Mapping[str, Any],
    canonical_url: str,
) -> str:
    if title:
        return title
    parts: list[str] = []
    for key, val in sorted(extra_fields.items()):
        if val is None:
            continue
        rendered = ", ".join(str(v) for v in val) if isinstance(val, list) else str(val)
        if rendered.strip():
            parts.append(f"{key}: {rendered.strip()}")
    if parts:
        return " | ".join(parts)
    for key, val in sorted(item.items()):
        if isinstance(val, (str, int, float, bool)) and not isinstance(val, bool):
            text = str(val).strip()
            if text:
                parts.append(f"{key}: {text}")
                if len(parts) >= 6:
                    break
    return " | ".join(parts) if parts else canonical_url


def extract_next_cursor(doc: RawDocument, selector_config: SelectorConfig) -> str | None:
    """Extract a scalar next-page cursor from a JSON API response when configured."""
    pagination = selector_config.pagination
    if (
        pagination.mode != PaginationMode.CURSOR
        or pagination.next_selector is None
        or doc.not_modified
        or not doc.body.strip()
    ):
        return None
    try:
        payload: Any = json.loads(doc.body)
    except json.JSONDecodeError:
        return None
    raw_cursor = extract_json_path(payload, pagination.next_selector)
    return as_optional_str(raw_cursor)


class JsonApiParser:
    """Generic declarative parser for public JSON API responses (root or nested arrays)."""

    def parse(
        self,
        doc: RawDocument,
        source: SourceConfig,
        selector_config: SelectorConfig,
    ) -> Sequence[RawMention]:
        """Parse a JSON API document into RawMention items without raising."""
        if doc.not_modified or not doc.body.strip():
            return ()
        try:
            payload: Any = json.loads(doc.body)
        except json.JSONDecodeError:
            return ()

        raw_items = extract_json_path(payload, selector_config.item_selector)
        if not isinstance(raw_items, list):
            return ()

        schema = resolve_extraction_schema(source)
        field_types = {spec.name: spec.field_type for spec in schema.fields}
        fallback_url = _fallback_doc_url(doc.url)
        mentions: list[RawMention] = []

        for item in raw_items:
            if not isinstance(item, Mapping):
                continue

            raw_url = _extract_core_field(
                item,
                selector_config,
                "canonical_url",
                base_url=doc.url,
                aliases=("url",),
            )
            cleaned_url = _resolve_shopify_handle_url(
                raw_url,
                item=item,
                base_url=doc.url,
                selector_config=selector_config,
            ) or _clean_http_url(raw_url, base_url=doc.url)
            used_url_fallback = cleaned_url is None
            canonical_url = fallback_url if cleaned_url is None else cleaned_url

            external_id = as_optional_str(
                _extract_core_field(item, selector_config, "external_id", base_url=doc.url)
            )
            if external_id is None:
                external_id = _derive_fallback_external_id(
                    item,
                    canonical_url=canonical_url,
                    used_url_fallback=used_url_fallback,
                )

            title = as_optional_str(
                _extract_core_field(item, selector_config, "title", base_url=doc.url)
            )
            raw_body = as_optional_str(
                _extract_core_field(item, selector_config, "body", base_url=doc.url)
            )

            extra_fields: dict[str, Any] = {}
            for extra_name, extra_selector in selector_config.extra_fields.items():
                if resolve_core_field(extra_name) is not None:
                    continue
                extra_fields[extra_name] = _extract_extra_field(
                    item,
                    extra_selector,
                    field_types.get(extra_name),
                    base_url=doc.url,
                )

            body = (
                raw_body
                if raw_body is not None
                else _derive_fallback_body(
                    title=title,
                    extra_fields=extra_fields,
                    item=item,
                    canonical_url=canonical_url,
                )
            )

            tags = _extract_tags(
                _extract_core_field(item, selector_config, "tags", base_url=doc.url)
            )

            mentions.append(
                RawMention(
                    source_id=source.source_id,
                    selector_version=selector_config.version,
                    fetched_at=doc.fetched_at,
                    external_id=external_id,
                    canonical_url=canonical_url,
                    thread_id=as_optional_str(
                        _extract_core_field(item, selector_config, "thread_id", base_url=doc.url)
                    ),
                    author_handle=as_optional_str(
                        _extract_core_field(
                            item,
                            selector_config,
                            "author_handle",
                            base_url=doc.url,
                            aliases=("author",),
                        )
                    ),
                    published_at=as_optional_datetime(
                        _extract_core_field(
                            item,
                            selector_config,
                            "published_at",
                            base_url=doc.url,
                            aliases=("posted_at",),
                        )
                    ),
                    title=title,
                    body=body,
                    rating=as_optional_float(
                        _extract_core_field(item, selector_config, "rating", base_url=doc.url)
                    ),
                    tags=tags,
                    schema_preset=schema.preset.value,
                    extra_fields=extra_fields,
                )
            )

        return tuple(mentions)
