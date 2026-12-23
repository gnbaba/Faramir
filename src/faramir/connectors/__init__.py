from __future__ import annotations

from faramir.connectors.discourse import DiscourseConnector, DiscourseParser
from faramir.connectors.discovery import (
    DiscoveryPreview,
    SourceDiscoveryService,
    slugify_source_id,
)
from faramir.connectors.hacker_news import HackerNewsConnector, HackerNewsParser
from faramir.connectors.json_api import JsonApiConnector, JsonApiParser
from faramir.connectors.registry import (
    ConnectorRegistration,
    ConnectorRegistry,
    build_default_registry,
)
from faramir.connectors.rss_atom import RssAtomConnector, RssAtomParser
from faramir.connectors.static_html import StaticHtmlConnector, StaticHtmlParser
from faramir.connectors.transforms import (
    apply_transform,
    as_optional_datetime,
    as_optional_float,
    as_optional_str,
    coerce_float,
    extract_field_from_mapping,
    extract_json_path,
    parse_datetime_utc,
    strip_html,
)

__all__ = [
    "ConnectorRegistration",
    "ConnectorRegistry",
    "DiscourseConnector",
    "DiscourseParser",
    "DiscoveryPreview",
    "HackerNewsConnector",
    "HackerNewsParser",
    "JsonApiConnector",
    "JsonApiParser",
    "RssAtomConnector",
    "RssAtomParser",
    "SourceDiscoveryService",
    "StaticHtmlConnector",
    "StaticHtmlParser",
    "apply_transform",
    "as_optional_datetime",
    "as_optional_float",
    "as_optional_str",
    "build_default_registry",
    "coerce_float",
    "extract_field_from_mapping",
    "extract_json_path",
    "parse_datetime_utc",
    "slugify_source_id",
    "strip_html",
]
