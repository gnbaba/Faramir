from __future__ import annotations

import json
from collections.abc import Iterator, Mapping
from datetime import datetime
from typing import Any
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

from faramir.connectors.hacker_news.parser import HackerNewsParser
from faramir.connectors.transforms import extract_json_path, parse_datetime_utc
from faramir.domain.enums import ConnectorTier, ConnectorType
from faramir.domain.models import RawDocument, SourceCheckpoint, SourceConfig
from faramir.domain.selectors import SelectorConfig
from faramir.ports.connectors import Parser
from faramir.ports.fetching import Fetcher


def _resolve_queries(source: SourceConfig) -> list[str | None]:
    raw_query = source.extra_params.get("query")
    if isinstance(raw_query, str) and raw_query.strip():
        return [raw_query.strip()]
    keywords: list[str | None] = [kw.strip() for kw in source.keywords if kw.strip()]
    return keywords or [None]


def _resolve_tags(source: SourceConfig) -> str:
    raw_tags = source.extra_params.get("tags")
    if isinstance(raw_tags, str) and raw_tags.strip():
        return raw_tags.strip()
    return "(story,comment)"


def _build_algolia_url(
    base_url: str, *, query: str | None, tags: str, param_name: str, page: int
) -> str:
    split = urlsplit(base_url)
    override_keys = {"tags", param_name} | ({"query"} if query is not None else set())
    params = [
        (k, v) for k, v in parse_qsl(split.query, keep_blank_values=True) if k not in override_keys
    ]
    params.append(("tags", tags))
    params.append((param_name, str(page)))
    if query is not None:
        params.append(("query", query))
    return urlunsplit((split.scheme, split.netloc, split.path, urlencode(params), split.fragment))


def _oldest_hit_timestamp(hits: list[Any]) -> datetime | None:
    timestamps: list[datetime] = []
    for hit in hits:
        if not isinstance(hit, Mapping):
            continue
        ts = parse_datetime_utc(hit.get("created_at"))
        if ts is None:
            ts = parse_datetime_utc(hit.get("created_at_i"))
        if ts is not None:
            timestamps.append(ts)
    return min(timestamps) if timestamps else None


def _should_stop_pagination(
    doc: RawDocument,
    item_selector: str,
    page: int,
    checkpoint: SourceCheckpoint | None,
) -> bool:
    if doc.not_modified or not doc.body.strip():
        return True
    try:
        payload: Any = json.loads(doc.body)
    except json.JSONDecodeError:
        return True
    if not isinstance(payload, Mapping):
        return True
    hits = extract_json_path(payload, item_selector)
    if not isinstance(hits, list) or not hits:
        return True
    nb_pages = payload.get("nbPages")
    if isinstance(nb_pages, int) and not isinstance(nb_pages, bool) and page + 1 >= nb_pages:
        return True
    if checkpoint is None or checkpoint.last_published_at is None:
        return False
    oldest = _oldest_hit_timestamp(hits)
    return oldest is not None and oldest < checkpoint.last_published_at


class HackerNewsConnector:
    """Tier 1 API connector for Hacker News Algolia Search API."""

    def __init__(self, fetcher: Fetcher) -> None:
        self._fetcher = fetcher
        self._parser = HackerNewsParser()

    @property
    def connector_type(self) -> ConnectorType:
        return ConnectorType.HACKER_NEWS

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
        """Yield HN Algolia pages per resolved keyword query, keeping page 0 unfiltered."""
        tags = _resolve_tags(source)
        max_pages = selector_config.pagination.max_pages
        param_name = selector_config.pagination.param_name or "page"
        headers = {"Accept": "application/json"}

        for query in _resolve_queries(source):
            for page in range(max_pages):
                url = _build_algolia_url(
                    source.base_url, query=query, tags=tags, param_name=param_name, page=page
                )
                doc = self._fetcher.fetch(url, headers=headers)
                yield doc
                if _should_stop_pagination(doc, selector_config.item_selector, page, checkpoint):
                    break
