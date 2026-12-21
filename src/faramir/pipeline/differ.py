from __future__ import annotations

import json
import math
from collections.abc import Collection, Mapping, Sequence
from datetime import datetime
from typing import Any
from uuid import UUID, uuid4

from faramir.domain.changes import (
    DEFAULT_IGNORE_FIELDS,
    MAX_CHANGE_VALUE_CHARS,
    ChangeEvent,
    ChangeEventType,
    ChangeSummary,
)
from faramir.domain.models import Mention, SourceConfig, ensure_utc

_CORE_TRACKED_FIELDS: tuple[str, ...] = (
    "title",
    "body",
    "rating",
    "tags",
    "canonical_url",
    "author_handle",
    "published_at",
    "schema_preset",
)

_FLOAT_EPSILON = 1e-6


def _is_finite_number(value: Any) -> bool:
    return (
        isinstance(value, (int, float))
        and not isinstance(value, bool)
        and math.isfinite(float(value))
    )


def _truncate_value(value: str | None) -> str | None:
    if value is None:
        return None
    if len(value) <= MAX_CHANGE_VALUE_CHARS:
        return value
    return f"{value[: MAX_CHANGE_VALUE_CHARS - 3]}..."


def _format_value(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        return ensure_utc(value).isoformat()
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, tuple):
        return json.dumps(list(value), sort_keys=True, separators=(",", ":"))
    if isinstance(value, (dict, list)):
        return json.dumps(value, sort_keys=True, separators=(",", ":"))
    if isinstance(value, str):
        return value
    return str(value)


def _equality_key(value: Any) -> tuple[str, Any]:
    if value is None:
        return ("none", None)
    if isinstance(value, bool):
        return ("bool", value)
    if isinstance(value, datetime):
        return ("datetime", ensure_utc(value).isoformat())
    if _is_finite_number(value):
        return ("number", float(value))
    if isinstance(value, (int, float)):
        return ("nonfinite", str(value))
    if isinstance(value, tuple):
        return ("json", json.dumps(list(value), sort_keys=True, separators=(",", ":")))
    if isinstance(value, (dict, list)):
        return ("json", json.dumps(value, sort_keys=True, separators=(",", ":")))
    if isinstance(value, str):
        return ("str", value)
    return (type(value).__name__, str(value))


def _diff_field_value(
    old_val: Any,
    new_val: Any,
    *,
    numeric_threshold_pct: float | None,
) -> tuple[str | None, str | None, float | None] | None:
    if old_val is None and new_val is None:
        return None

    if _is_finite_number(old_val) and _is_finite_number(new_val):
        old_num = float(old_val)
        new_num = float(new_val)
        if abs(new_num - old_num) < _FLOAT_EPSILON:
            return None
        delta_pct: float | None = None
        if abs(old_num) >= _FLOAT_EPSILON:
            delta_pct = round(((new_num - old_num) / abs(old_num)) * 100.0, 4)
        if (
            numeric_threshold_pct is not None
            and delta_pct is not None
            and abs(delta_pct) < numeric_threshold_pct
        ):
            return None
        return (
            _truncate_value(_format_value(old_val)),
            _truncate_value(_format_value(new_val)),
            delta_pct,
        )

    if _equality_key(old_val) == _equality_key(new_val):
        return None

    return (
        _truncate_value(_format_value(old_val)),
        _truncate_value(_format_value(new_val)),
        None,
    )


class ChangeDiffer:
    """Pure, I/O-free field-level differ comparing incoming mentions against stored state."""

    def diff_batch(
        self,
        *,
        source: SourceConfig,
        incoming: Sequence[Mention],
        existing_by_id: Mapping[str, Mention],
        prior_source_mention_count: int,
        run_id: UUID,
        detected_at: datetime,
        relisted_ids: Collection[str] = (),
    ) -> tuple[tuple[ChangeEvent, ...], ChangeSummary]:
        """Compute ADDED and CHANGED events for an incoming mention batch."""
        if prior_source_mention_count == 0:
            return (), ChangeSummary(baseline_indexed=True)

        detected_utc = ensure_utc(detected_at)
        deduped: dict[str, Mention] = {}
        for mention in incoming:
            deduped[mention.external_id] = mention

        ignored = DEFAULT_IGNORE_FIELDS | {
            f.strip() for f in source.change_ignore_fields if f.strip()
        }
        relisted_set = frozenset(relisted_ids)

        events: list[ChangeEvent] = []
        added_count = 0
        changed_count = 0

        for mention in deduped.values():
            old = existing_by_id.get(mention.external_id)
            if old is None or mention.external_id in relisted_set:
                added_count += 1
                events.append(
                    ChangeEvent(
                        event_id=uuid4(),
                        source_id=mention.source_id,
                        external_id=mention.external_id,
                        canonical_url=mention.canonical_url,
                        title=mention.title,
                        event_type=ChangeEventType.ADDED,
                        field_name=None,
                        old_value=None,
                        new_value=_truncate_value(mention.title or mention.body),
                        delta_pct=None,
                        run_id=run_id,
                        detected_at=detected_utc,
                    )
                )
                continue

            for field_name in _CORE_TRACKED_FIELDS:
                if field_name in ignored:
                    continue
                diff = _diff_field_value(
                    getattr(old, field_name),
                    getattr(mention, field_name),
                    numeric_threshold_pct=source.change_numeric_threshold_pct,
                )
                if diff is None:
                    continue
                old_str, new_str, delta_pct = diff
                changed_count += 1
                events.append(
                    ChangeEvent(
                        event_id=uuid4(),
                        source_id=mention.source_id,
                        external_id=mention.external_id,
                        canonical_url=mention.canonical_url,
                        title=mention.title,
                        event_type=ChangeEventType.CHANGED,
                        field_name=field_name,
                        old_value=old_str,
                        new_value=new_str,
                        delta_pct=delta_pct,
                        run_id=run_id,
                        detected_at=detected_utc,
                    )
                )

            extra_keys = sorted(old.extra_fields.keys() | mention.extra_fields.keys())
            for key in extra_keys:
                full_field = f"extra_fields.{key}"
                if key in ignored or full_field in ignored:
                    continue
                diff = _diff_field_value(
                    old.extra_fields.get(key),
                    mention.extra_fields.get(key),
                    numeric_threshold_pct=source.change_numeric_threshold_pct,
                )
                if diff is None:
                    continue
                old_str, new_str, delta_pct = diff
                changed_count += 1
                events.append(
                    ChangeEvent(
                        event_id=uuid4(),
                        source_id=mention.source_id,
                        external_id=mention.external_id,
                        canonical_url=mention.canonical_url,
                        title=mention.title,
                        event_type=ChangeEventType.CHANGED,
                        field_name=full_field,
                        old_value=old_str,
                        new_value=new_str,
                        delta_pct=delta_pct,
                        run_id=run_id,
                        detected_at=detected_utc,
                    )
                )

        summary = ChangeSummary(
            added=added_count,
            changed=changed_count,
            removed=0,
            baseline_indexed=False,
        )
        return tuple(events), summary


def diff_mentions(
    *,
    source: SourceConfig,
    incoming: Sequence[Mention],
    existing_by_id: Mapping[str, Mention],
    prior_source_mention_count: int,
    run_id: UUID,
    detected_at: datetime,
    relisted_ids: Collection[str] = (),
) -> tuple[tuple[ChangeEvent, ...], ChangeSummary]:
    """Convenience wrapper invoking ChangeDiffer.diff_batch."""
    return ChangeDiffer().diff_batch(
        source=source,
        incoming=incoming,
        existing_by_id=existing_by_id,
        prior_source_mention_count=prior_source_mention_count,
        run_id=run_id,
        detected_at=detected_at,
        relisted_ids=relisted_ids,
    )
