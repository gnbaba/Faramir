from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from typing import Any

from faramir.connectors.transforms import (
    as_optional_datetime,
    as_optional_str,
    extract_field_from_mapping,
    extract_json_path,
)
from faramir.domain.models import RawDocument, RawMention, SourceConfig
from faramir.domain.selectors import SelectorConfig


def _scalar_id_str(value: Any) -> str | None:
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        return str(value)
    return value.strip() or None if isinstance(value, str) else None


def _derive_discourse_url(item: Mapping[str, Any], base_url: str) -> str | None:
    raw_slug = item.get("topic_slug")
    topic_slug = raw_slug.strip() if isinstance(raw_slug, str) else ""
    topic_id = _scalar_id_str(item.get("topic_id"))
    post_number = _scalar_id_str(item.get("post_number"))
    if not (topic_slug and topic_id and post_number):
        return None
    return f"{base_url.rstrip('/')}/t/{topic_slug}/{topic_id}/{post_number}"


def _extract_field(
    item: Mapping[str, Any],
    selector_config: SelectorConfig,
    field_name: str,
    *,
    base_url: str | None = None,
) -> Any:
    field_selector = selector_config.fields.get(field_name)
    if field_selector is None:
        return None
    return extract_field_from_mapping(item, field_selector, base_url=base_url)


class DiscourseParser:
    """Declarative parser for Discourse `/posts.json` API responses."""

    def parse(
        self,
        doc: RawDocument,
        source: SourceConfig,
        selector_config: SelectorConfig,
    ) -> Sequence[RawMention]:
        """Parse Discourse JSON posts into RawMention items without raising."""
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
        base_url = source.base_url.rstrip("/")
        for item in raw_items:
            if not isinstance(item, Mapping):
                continue
            canonical_url = as_optional_str(
                _extract_field(item, selector_config, "canonical_url", base_url=base_url)
            )
            if canonical_url is None:
                canonical_url = _derive_discourse_url(item, base_url)
            mentions.append(
                RawMention(
                    source_id=source.source_id,
                    selector_version=selector_config.version,
                    fetched_at=doc.fetched_at,
                    external_id=as_optional_str(
                        _extract_field(item, selector_config, "external_id")
                    ),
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
                )
            )
        return tuple(mentions)
