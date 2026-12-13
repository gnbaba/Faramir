from __future__ import annotations

from faramir.connectors.discourse import DiscourseConnector, DiscourseParser
from faramir.connectors.hacker_news import HackerNewsConnector, HackerNewsParser
from faramir.connectors.rss_atom import RssAtomConnector, RssAtomParser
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
    "DiscourseConnector",
    "DiscourseParser",
    "HackerNewsConnector",
    "HackerNewsParser",
    "RssAtomConnector",
    "RssAtomParser",
    "apply_transform",
    "as_optional_datetime",
    "as_optional_float",
    "as_optional_str",
    "coerce_float",
    "extract_field_from_mapping",
    "extract_json_path",
    "parse_datetime_utc",
    "strip_html",
]
