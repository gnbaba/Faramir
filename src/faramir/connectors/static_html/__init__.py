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
from faramir.connectors.static_html.sitemap import (
    SitemapParseResult,
    SitemapUrlEntry,
    collect_sitemap_pages,
    parse_sitemap_xml,
)

__all__ = [
    "SitemapParseResult",
    "SitemapUrlEntry",
    "StaticHtmlConnector",
    "StaticHtmlParser",
    "collect_sitemap_pages",
    "extract_detail_urls",
    "extract_field_from_node",
    "extract_next_page_url",
    "extract_values",
    "parse_sitemap_xml",
    "select_nodes",
]
