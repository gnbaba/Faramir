from __future__ import annotations

from faramir.connectors.static_html.connector import StaticHtmlConnector
from faramir.connectors.static_html.parser import (
    StaticHtmlParser,
    extract_detail_urls,
    extract_field_from_node,
    extract_next_page_url,
    extract_values,
    select_nodes,
)

__all__ = [
    "StaticHtmlConnector",
    "StaticHtmlParser",
    "extract_detail_urls",
    "extract_field_from_node",
    "extract_next_page_url",
    "extract_values",
    "select_nodes",
]
