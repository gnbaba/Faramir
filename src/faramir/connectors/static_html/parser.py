from __future__ import annotations

from collections.abc import Sequence
from typing import Any
from urllib.parse import urljoin, urlsplit, urlunsplit

from parsel import Selector

from faramir.connectors.transforms import (
    apply_transform,
    as_optional_str,
    coerce_float,
    parse_datetime_utc,
)
from faramir.domain.enums import PaginationMode
from faramir.domain.models import RawDocument, RawMention, SourceConfig, validate_http_url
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


def _extract_field(
    node: Selector,
    selector_config: SelectorConfig,
    field_name: str,
    *,
    base_url: str,
) -> Any:
    field_selector = selector_config.fields.get(field_name)
    if field_selector is None:
        return None
    return extract_field_from_node(node, field_selector, base_url=base_url)


class StaticHtmlParser:
    """Declarative Tier 2 HTML parser powered by parsel CSS and XPath selectors."""

    def parse(
        self,
        doc: RawDocument,
        source: SourceConfig,
        selector_config: SelectorConfig,
    ) -> Sequence[RawMention]:
        """Parse static HTML into RawMention items without raising on bad markup."""
        if doc.not_modified:
            return ()
        root = _build_selector(doc.body)
        if root is None:
            return ()
        nodes = select_nodes(root, selector_config.item_selector)
        if not nodes:
            return ()

        mentions: list[RawMention] = []
        for node in nodes:
            mentions.append(
                RawMention(
                    source_id=source.source_id,
                    selector_version=selector_config.version,
                    fetched_at=doc.fetched_at,
                    external_id=as_optional_str(
                        _extract_field(node, selector_config, "external_id", base_url=doc.url)
                    ),
                    canonical_url=as_optional_str(
                        _extract_field(node, selector_config, "canonical_url", base_url=doc.url)
                    ),
                    thread_id=as_optional_str(
                        _extract_field(node, selector_config, "thread_id", base_url=doc.url)
                    ),
                    author_handle=as_optional_str(
                        _extract_field(node, selector_config, "author_handle", base_url=doc.url)
                    ),
                    published_at=parse_datetime_utc(
                        _extract_field(node, selector_config, "published_at", base_url=doc.url)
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
                )
            )
        return tuple(mentions)
