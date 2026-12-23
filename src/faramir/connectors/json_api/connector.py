from __future__ import annotations

from collections.abc import Iterator
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

from faramir.connectors.json_api.parser import JsonApiParser, extract_next_cursor
from faramir.domain.enums import ConnectorTier, ConnectorType, PaginationMode
from faramir.domain.models import CrawlContext, RawDocument, SourceCheckpoint, SourceConfig
from faramir.domain.selectors import SelectorConfig
from faramir.ports.connectors import Parser
from faramir.ports.fetching import Fetcher

_JSON_ACCEPT_HEADERS = {"Accept": "application/json"}


def _check_cancel(context: CrawlContext | None) -> None:
    if context is not None and context.cancel_token is not None:
        context.cancel_token.raise_if_cancelled()


def _record_partial(context: CrawlContext | None, reason: str) -> None:
    if context is not None and context.record_partial_crawl is not None:
        context.record_partial_crawl(reason)


def build_query_param_url(base_url: str, param_name: str, value: str) -> str:
    """Set or replace param_name on base_url while preserving all existing query params."""
    split = urlsplit(base_url)
    params = [
        (k, v)
        for k, v in parse_qsl(split.query, keep_blank_values=True)
        if k != param_name
    ]
    params.append((param_name, value))
    return urlunsplit((split.scheme, split.netloc, split.path, urlencode(params), ""))


class JsonApiConnector:
    """Tier 1 generic declarative connector for public JSON APIs."""

    def __init__(self, fetcher: Fetcher) -> None:
        self._fetcher = fetcher
        self._parser = JsonApiParser()

    @property
    def connector_type(self) -> ConnectorType:
        return ConnectorType.JSON_API

    @property
    def tier(self) -> ConnectorTier:
        return ConnectorTier.API_FEED

    @property
    def parser(self) -> Parser:
        return self._parser

    def collect(
        self,
        source: SourceConfig,
        selector_config: SelectorConfig,
        checkpoint: SourceCheckpoint | None = None,
    ) -> Iterator[RawDocument]:
        """Collect JSON API pages according to selector_config.pagination."""
        yield from self.collect_with_context(source, selector_config, checkpoint, context=None)

    def collect_with_context(
        self,
        source: SourceConfig,
        selector_config: SelectorConfig,
        checkpoint: SourceCheckpoint | None = None,
        context: CrawlContext | None = None,
    ) -> Iterator[RawDocument]:
        """Collect JSON API pages with cancellation and explicit partial-crawl reporting."""
        _ = checkpoint
        mode = selector_config.pagination.mode
        if mode == PaginationMode.PAGE_PARAM:
            yield from self._collect_page_param(source, selector_config, context)
            return
        if mode == PaginationMode.CURSOR:
            yield from self._collect_cursor(source, selector_config, context)
            return
        _check_cancel(context)
        yield self._fetcher.fetch(source.base_url, headers=_JSON_ACCEPT_HEADERS)

    def _collect_page_param(
        self,
        source: SourceConfig,
        selector_config: SelectorConfig,
        context: CrawlContext | None,
    ) -> Iterator[RawDocument]:
        param_name = (selector_config.pagination.param_name or "page").strip() or "page"
        max_pages = selector_config.pagination.max_pages

        for page_num in range(1, max_pages + 1):
            _check_cancel(context)
            page_url = build_query_param_url(source.base_url, param_name, str(page_num))
            doc = self._fetcher.fetch(page_url, headers=_JSON_ACCEPT_HEADERS)
            yield doc
            if doc.not_modified:
                break
            parsed = self._parser.parse(doc, source, selector_config)
            if not parsed:
                break
            if page_num >= max_pages:
                _record_partial(context, "max_pages_reached")
                break

    def _collect_cursor(
        self,
        source: SourceConfig,
        selector_config: SelectorConfig,
        context: CrawlContext | None,
    ) -> Iterator[RawDocument]:
        param_name = (selector_config.pagination.param_name or "cursor").strip() or "cursor"
        max_pages = selector_config.pagination.max_pages
        seen_cursors: set[str] = set()
        current_cursor: str | None = None

        for page_num in range(1, max_pages + 1):
            _check_cancel(context)
            page_url = (
                source.base_url
                if current_cursor is None
                else build_query_param_url(source.base_url, param_name, current_cursor)
            )
            doc = self._fetcher.fetch(page_url, headers=_JSON_ACCEPT_HEADERS)
            next_cursor = None if doc.not_modified else extract_next_cursor(doc, selector_config)
            yield (
                doc.model_copy(update={"next_cursor": next_cursor})
                if next_cursor is not None
                else doc
            )
            if doc.not_modified:
                break
            if not next_cursor or next_cursor in seen_cursors:
                break
            if page_num >= max_pages:
                _record_partial(context, "max_pages_reached")
                break
            seen_cursors.add(next_cursor)
            current_cursor = next_cursor
