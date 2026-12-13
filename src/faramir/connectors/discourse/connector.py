from __future__ import annotations

import json
from collections.abc import Iterator, Mapping
from typing import Any
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

from faramir.connectors.discourse.parser import DiscourseParser
from faramir.connectors.transforms import extract_json_path
from faramir.domain.enums import ConnectorTier, ConnectorType
from faramir.domain.models import RawDocument, SourceCheckpoint, SourceConfig
from faramir.domain.selectors import SelectorConfig
from faramir.ports.connectors import Parser
from faramir.ports.fetching import Fetcher


def _extract_post_ids(body: str, item_selector: str) -> list[int]:
    if not body.strip():
        return []
    try:
        payload: Any = json.loads(body)
    except json.JSONDecodeError:
        return []
    items = extract_json_path(payload, item_selector)
    if not isinstance(items, list):
        return []
    ids: list[int] = []
    for item in items:
        if not isinstance(item, Mapping):
            continue
        post_id = item.get("id")
        if isinstance(post_id, int) and not isinstance(post_id, bool):
            ids.append(post_id)
    return ids


def _parse_int_cursor(cursor: str | None) -> int | None:
    if cursor is None or not cursor.strip():
        return None
    try:
        return int(cursor.strip())
    except ValueError:
        return None


def _build_before_url(base_feed_url: str, param_name: str, before_id: int) -> str:
    split = urlsplit(base_feed_url)
    params = [(k, v) for k, v in parse_qsl(split.query, keep_blank_values=True) if k != param_name]
    params.append((param_name, str(before_id)))
    return urlunsplit((split.scheme, split.netloc, split.path, urlencode(params), split.fragment))


def _can_continue_pagination(
    doc: RawDocument,
    post_ids: list[int],
    prev_min_post_id: int | None,
    checkpoint_cursor: int | None,
) -> bool:
    if doc.not_modified or not post_ids:
        return False
    min_post_id = min(post_ids)
    if min_post_id <= 1:
        return False
    if prev_min_post_id is not None and min_post_id >= prev_min_post_id:
        return False
    return checkpoint_cursor is None or min_post_id > checkpoint_cursor


class DiscourseConnector:
    """Tier 1 API connector for Discourse `/posts.json` public feeds."""

    def __init__(self, fetcher: Fetcher) -> None:
        self._fetcher = fetcher
        self._parser = DiscourseParser()

    @property
    def connector_type(self) -> ConnectorType:
        return ConnectorType.DISCOURSE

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
        """Yield `/posts.json` page 1 (always unfiltered) and paginate with `?before=`."""
        feed_url = f"{source.base_url.rstrip('/')}/posts.json"
        headers = {"Accept": "application/json"}
        doc = self._fetcher.fetch(feed_url, headers=headers)
        post_ids = (
            [] if doc.not_modified else _extract_post_ids(doc.body, selector_config.item_selector)
        )
        next_cursor = str(max(post_ids)) if post_ids else None
        yield doc.model_copy(update={"next_cursor": next_cursor})

        max_pages = selector_config.pagination.max_pages
        param_name = selector_config.pagination.param_name or "before"
        checkpoint_cursor = _parse_int_cursor(checkpoint.cursor) if checkpoint else None
        prev_min_post_id: int | None = None

        for _page in range(2, max_pages + 1):
            if not _can_continue_pagination(doc, post_ids, prev_min_post_id, checkpoint_cursor):
                break
            min_post_id = min(post_ids)
            prev_min_post_id = min_post_id
            next_url = _build_before_url(feed_url, param_name, min_post_id)
            doc = self._fetcher.fetch(next_url, headers=headers)
            if doc.next_cursor is not None:
                doc = doc.model_copy(update={"next_cursor": None})
            yield doc
            if doc.not_modified:
                post_ids = []
            else:
                post_ids = _extract_post_ids(doc.body, selector_config.item_selector)
