from __future__ import annotations

from enum import StrEnum
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field

from faramir.domain.models import HttpUrlStr, SlugStr, UtcDatetime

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


class ChangeEventType(StrEnum):
    """Structured change event classification for monitored items."""

    ADDED = "added"
    CHANGED = "changed"
    REMOVED = "removed"


class ChangeEvent(BaseModel):
    """Immutable record of a field-level or lifecycle change detected after contract pass."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    event_id: UUID
    source_id: SlugStr
    external_id: str = Field(min_length=1)
    canonical_url: HttpUrlStr
    title: str | None = None
    event_type: ChangeEventType
    field_name: str | None = None
    old_value: str | None = None
    new_value: str | None = None
    delta_pct: float | None = None
    run_id: UUID | None = None
    detected_at: UtcDatetime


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
