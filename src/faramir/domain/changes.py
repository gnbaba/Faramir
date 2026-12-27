from __future__ import annotations

import math
from collections.abc import Sequence
from datetime import UTC, datetime
from enum import StrEnum
from typing import Annotated, Literal
from urllib.parse import urlsplit
from uuid import UUID

from pydantic import AfterValidator, BaseModel, ConfigDict, Field, field_validator

DEFAULT_IGNORE_FIELDS: frozenset[str] = frozenset(
    {
        "fetched_at",
        "selector_version",
        "run_id",
        "raw_meta",
        "simhash",
        "content_hash",
        "near_dup_cluster_id",
        "source_id",
        "external_id",
    }
)

MAX_CHANGE_VALUE_CHARS = 500

AlertDirection = Literal["any", "increase", "decrease"]


def _ensure_utc(value: datetime) -> datetime:
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("Naive datetime is not permitted; timezone info is required")
    return value.astimezone(UTC)


def _validate_http_url(value: str) -> str:
    if any(ch.isspace() or ord(ch) < 32 for ch in value):
        raise ValueError(f"URL must not contain whitespace or control characters: {value!r}")
    parsed = urlsplit(value)
    if parsed.scheme not in {"http", "https"} or not parsed.hostname:
        raise ValueError(f"Expected http/https URL with host, got: {value!r}")
    return value


_UtcDatetime = Annotated[datetime, AfterValidator(_ensure_utc)]
_HttpUrlStr = Annotated[str, AfterValidator(_validate_http_url)]
_SlugStr = Annotated[str, Field(pattern=r"^[a-z0-9][a-z0-9_-]{1,63}$")]


class ChangeEventType(StrEnum):
    """Structured change event classification for monitored items."""

    ADDED = "added"
    CHANGED = "changed"
    REMOVED = "removed"


class ChangeEvent(BaseModel):
    """Immutable record of a field-level or lifecycle change detected after contract pass."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    event_id: UUID
    source_id: _SlugStr
    external_id: str = Field(min_length=1)
    canonical_url: _HttpUrlStr
    title: str | None = None
    event_type: ChangeEventType
    field_name: str | None = None
    old_value: str | None = None
    new_value: str | None = None
    delta_pct: float | None = None
    run_id: UUID | None = None
    detected_at: _UtcDatetime


class ChangeSummary(BaseModel):
    """Aggregate change-detection metrics recorded per scrape run."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    added: int = Field(default=0, ge=0)
    changed: int = Field(default=0, ge=0)
    removed: int = Field(default=0, ge=0)
    baseline_indexed: bool = False
    removal_check_skipped_reason: str | None = None


class PresenceUpdateResult(BaseModel):
    """Outcome of updating full-snapshot presence state for removal tracking."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    newly_removed: tuple[tuple[str, str, str | None], ...] = ()
    relisted_ids: frozenset[str] = frozenset()


class AlertRule(BaseModel):
    """Declarative noise-filtering rule evaluated against detected ChangeEvents."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    name: str = ""
    event_types: tuple[ChangeEventType, ...] = ()
    watch_fields: tuple[str, ...] = ()
    direction: AlertDirection = "any"
    min_delta_pct: float | None = Field(default=None, ge=0.0)
    keywords: tuple[str, ...] = ()

    @field_validator("name")
    @classmethod
    def _clean_name(cls, value: str) -> str:
        return value.strip()

    @field_validator("event_types")
    @classmethod
    def _dedupe_event_types(
        cls, value: tuple[ChangeEventType, ...]
    ) -> tuple[ChangeEventType, ...]:
        return tuple(dict.fromkeys(value))

    @field_validator("watch_fields", "keywords")
    @classmethod
    def _clean_string_tuple(cls, value: tuple[str, ...]) -> tuple[str, ...]:
        cleaned: list[str] = []
        seen: set[str] = set()
        for item in value:
            trimmed = item.strip()
            if trimmed and trimmed not in seen:
                seen.add(trimmed)
                cleaned.append(trimmed)
        return tuple(cleaned)


def _field_variants(field_name: str) -> tuple[str, str]:
    lowered = field_name.strip().lower()
    bare = lowered.removeprefix("extra_fields.")
    return lowered, bare


def _matches_alert_rule(event: ChangeEvent, rule: AlertRule) -> bool:
    if rule.event_types and event.event_type not in rule.event_types:
        return False

    if rule.watch_fields:
        if event.event_type == ChangeEventType.CHANGED:
            if not event.field_name:
                return False
            ev_lower, ev_bare = _field_variants(event.field_name)
            matched_field = False
            for wf in rule.watch_fields:
                wf_lower, wf_bare = _field_variants(wf)
                if ev_lower in {wf_lower, wf_bare} or ev_bare in {wf_lower, wf_bare}:
                    matched_field = True
                    break
            if not matched_field:
                return False
        elif event.event_type not in rule.event_types:
            return False

    if rule.direction == "increase" and (
        event.delta_pct is None
        or not math.isfinite(event.delta_pct)
        or event.delta_pct <= 0.0
    ):
        return False
    if rule.direction == "decrease" and (
        event.delta_pct is None
        or not math.isfinite(event.delta_pct)
        or event.delta_pct >= 0.0
    ):
        return False

    if rule.min_delta_pct is not None and (
        event.delta_pct is None
        or not math.isfinite(event.delta_pct)
        or abs(event.delta_pct) < rule.min_delta_pct
    ):
        return False

    if rule.keywords:
        haystack_title = (event.title or "").lower()
        haystack_new = str(event.new_value or "").lower()
        if not any(
            kw.lower() in haystack_title or kw.lower() in haystack_new
            for kw in rule.keywords
        ):
            return False

    return True


def filter_alertable_changes(
    events: Sequence[ChangeEvent],
    rules: Sequence[AlertRule],
) -> list[tuple[ChangeEvent, str]]:
    """Filter ChangeEvents against AlertRules (OR across rules, AND within each rule).

    Empty rules preserves legacy behavior by returning every event with an empty rule name.
    """
    if not events:
        return []
    if not rules:
        return [(event, "") for event in events]

    matched: list[tuple[ChangeEvent, str]] = []
    for event in events:
        for rule in rules:
            if _matches_alert_rule(event, rule):
                matched.append((event, rule.name))
                break
    return matched


evaluate_alert_rules = filter_alertable_changes
