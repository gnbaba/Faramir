from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from typing import Any

from pydantic import JsonValue

from faramir.connectors.transforms import (
    as_optional_datetime,
    as_optional_str,
    extract_field_from_mapping,
    extract_json_path,
)
from faramir.domain.models import RawDocument, RawMention, SourceConfig
from faramir.domain.selectors import SelectorConfig


def _extract_field(
    item: Mapping[str, Any],
    selector_config: SelectorConfig,
    field_name: str,
) -> Any:
    field_selector = selector_config.fields.get(field_name)
    if field_selector is None:
        return None
    return extract_field_from_mapping(item, field_selector)


def _extract_raw_meta(item: Mapping[str, Any]) -> dict[str, JsonValue]:
    meta: dict[str, JsonValue] = {}
    for key in ("url", "story_url"):
        raw_val = item.get(key)
        if isinstance(raw_val, str) and raw_val.strip():
            meta[key] = raw_val.strip()
    return meta


class HackerNewsParser:
    """Declarative parser for HN Algolia `/search_by_date` JSON responses."""

    def parse(
        self,
        doc: RawDocument,
        source: SourceConfig,
        selector_config: SelectorConfig,
    ) -> Sequence[RawMention]:
        """Parse HN Algolia JSON hits into RawMention items without raising."""
        if doc.not_modified or not doc.body.strip():
            return ()
        try:
            payload: Any = json.loads(doc.body)
        except json.JSONDecodeError:
            return ()
        raw_items = extract_json_path(payload, selector_config.item_selector)
        if not isinstance(raw_items, list):
            return ()

        mentions: list[RawMention] = []
        for item in raw_items:
            if not isinstance(item, Mapping):
                continue
            external_id = as_optional_str(_extract_field(item, selector_config, "external_id"))
            canonical_url = (
                f"https://news.ycombinator.com/item?id={external_id}"
                if external_id is not None
                else None
            )
            mentions.append(
                RawMention(
                    source_id=source.source_id,
                    selector_version=selector_config.version,
                    fetched_at=doc.fetched_at,
                    external_id=external_id,
                    canonical_url=canonical_url,
                    thread_id=as_optional_str(_extract_field(item, selector_config, "thread_id")),
                    author_handle=as_optional_str(
                        _extract_field(item, selector_config, "author_handle")
                    ),
                    published_at=as_optional_datetime(
                        _extract_field(item, selector_config, "published_at")
                    ),
                    title=as_optional_str(_extract_field(item, selector_config, "title")),
                    body=as_optional_str(_extract_field(item, selector_config, "body")),
                    raw_meta=_extract_raw_meta(item),
                )
            )
        return tuple(mentions)
