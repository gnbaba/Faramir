from __future__ import annotations

from collections.abc import Iterator, Sequence

from faramir.connectors.static_html.detail_crawler import (
    build_page_param_url,
    check_cancel,
    collect_detail_pages,
    record_partial,
    strip_fragment,
)
from faramir.connectors.static_html.parser import StaticHtmlParser, extract_next_page_url
from faramir.connectors.static_html.sitemap import collect_sitemap_pages
from faramir.domain.enums import ConnectorTier, ConnectorType, PaginationMode
from faramir.domain.models import (
    CrawlContext,
    RawDocument,
    RawMention,
    SourceCheckpoint,
    SourceConfig,
)
from faramir.domain.selectors import SelectorConfig
from faramir.ports.connectors import Parser
from faramir.ports.fetching import Fetcher

_HTML_ACCEPT_HEADERS = {"Accept": "text/html,application/xhtml+xml;q=0.9,*/*;q=0.8"}


def _page_reached_checkpoint(
    parsed: Sequence[RawMention],
    checkpoint: SourceCheckpoint | None,
) -> bool:
    if checkpoint is None or checkpoint.last_published_at is None:
        return False
    dated = [m.published_at for m in parsed if m.published_at is not None]
    return bool(dated) and min(dated) < checkpoint.last_published_at


class StaticHtmlConnector:
    """Tier 2 declarative static HTML connector powered by parsel."""

    def __init__(self, fetcher: Fetcher) -> None:
        self._fetcher = fetcher
        self._parser = StaticHtmlParser()

    @property
    def connector_type(self) -> ConnectorType:
        return ConnectorType.STATIC_HTML

    @property
    def tier(self) -> ConnectorTier:
        return ConnectorTier.STATIC_HTML

    @property
    def parser(self) -> Parser:
        return self._parser

    def collect(
        self,
        source: SourceConfig,
        selector_config: SelectorConfig,
        checkpoint: SourceCheckpoint | None = None,
    ) -> Iterator[RawDocument]:
        """Yield page 1 unfiltered, then paginate or crawl detail pages."""
        yield from self.collect_with_context(source, selector_config, checkpoint, context=None)

    def collect_with_context(
        self,
        source: SourceConfig,
        selector_config: SelectorConfig,
        checkpoint: SourceCheckpoint | None = None,
        context: CrawlContext | None = None,
    ) -> Iterator[RawDocument]:
        """Collect documents with optional cancellation and known-URL skip hooks."""
        if selector_config.sitemap is not None:
            yield from collect_sitemap_pages(
                self._fetcher,
                source,
                selector_config,
                checkpoint,
                context,
                _HTML_ACCEPT_HEADERS,
            )
            return

        if selector_config.detail_page is not None:
            yield from collect_detail_pages(
                self._fetcher,
                source,
                selector_config,
                context,
                _HTML_ACCEPT_HEADERS,
            )
            return

        mode = selector_config.pagination.mode
        if mode == PaginationMode.NEXT_LINK:
            yield from self._collect_next_link(source, selector_config, checkpoint, context)
            return
        if mode == PaginationMode.PAGE_PARAM:
            yield from self._collect_page_param(source, selector_config, checkpoint, context)
            return
        # PaginationMode.NONE and defensive PaginationMode.CURSOR yield page 1 once.
        check_cancel(context)
        yield self._fetcher.fetch(source.base_url, headers=_HTML_ACCEPT_HEADERS)

    def _collect_next_link(
        self,
        source: SourceConfig,
        selector_config: SelectorConfig,
        checkpoint: SourceCheckpoint | None,
        context: CrawlContext | None = None,
    ) -> Iterator[RawDocument]:
        visited_urls: set[str] = set()
        current_url: str | None = source.base_url
        max_pages = selector_config.pagination.max_pages

        for page_num in range(1, max_pages + 1):
            if current_url is None:
                break
            req_key = strip_fragment(current_url)
            if req_key in visited_urls:
                break
            visited_urls.add(req_key)
            check_cancel(context)
            doc = self._fetcher.fetch(current_url, headers=_HTML_ACCEPT_HEADERS)
            visited_urls.add(strip_fragment(doc.url))
            yield doc
            if doc.not_modified:
                break
            if page_num >= max_pages:
                next_url = extract_next_page_url(doc, selector_config)
                if next_url is not None and strip_fragment(next_url) not in visited_urls:
                    record_partial(context, "max_pages_reached")
                break
            parsed = self._parser.parse(doc, source, selector_config)
            if not parsed or _page_reached_checkpoint(parsed, checkpoint):
                break
            next_url = extract_next_page_url(doc, selector_config)
            if next_url is None or strip_fragment(next_url) in visited_urls:
                break
            current_url = next_url

    def _collect_page_param(
        self,
        source: SourceConfig,
        selector_config: SelectorConfig,
        checkpoint: SourceCheckpoint | None,
        context: CrawlContext | None = None,
    ) -> Iterator[RawDocument]:
        param_name = selector_config.pagination.param_name
        if not param_name or not param_name.strip():
            check_cancel(context)
            yield self._fetcher.fetch(source.base_url, headers=_HTML_ACCEPT_HEADERS)
            return
        clean_param = param_name.strip()
        max_pages = selector_config.pagination.max_pages

        for page_num in range(1, max_pages + 1):
            check_cancel(context)
            page_url = build_page_param_url(source.base_url, clean_param, page_num)
            doc = self._fetcher.fetch(page_url, headers=_HTML_ACCEPT_HEADERS)
            yield doc
            if doc.not_modified:
                break
            parsed = self._parser.parse(doc, source, selector_config)
            if page_num >= max_pages:
                if parsed:
                    record_partial(context, "max_pages_reached")
                break
            if not parsed or _page_reached_checkpoint(parsed, checkpoint):
                break
