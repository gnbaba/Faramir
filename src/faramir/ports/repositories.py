from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import datetime
from typing import Protocol, runtime_checkable
from uuid import UUID

from faramir.domain.changes import ChangeEvent, ChangeEventType, PresenceUpdateResult
from faramir.domain.contracts import VolumeBaseline
from faramir.domain.enums import QuarantineStatus
from faramir.domain.healing import QuarantinedBatch
from faramir.domain.models import (
    Mention,
    ScrapeRun,
    SimHashCandidate,
    SourceCheckpoint,
)
from faramir.domain.selectors import SelectorVersionRecord


@runtime_checkable
class MentionRepository(Protocol):
    """Persistence port for normalized mentions and deduplication lookups."""

    def upsert_batch(self, mentions: Sequence[Mention], run_id: UUID) -> int:
        """Insert or update mentions for run_id and return affected count."""
        ...

    def find_existing_urls(self, urls: Sequence[str]) -> Mapping[str, tuple[str, str]]:
        """Map known canonical URLs to (source_id, external_id)."""
        ...

    def find_recent_simhashes(self, since: datetime) -> Sequence[SimHashCandidate]:
        """Return SimHash candidates fetched since the given UTC timestamp."""
        ...

    def list_mentions(
        self,
        *,
        source_id: str | None = None,
        source_ids: Sequence[str] | None = None,
        presets: Sequence[str] | None = None,
        since: datetime | None = None,
        until: datetime | None = None,
        tag: str | None = None,
        tags: Sequence[str] | None = None,
        search: str | None = None,
        limit: int = 10_000,
        offset: int = 0,
    ) -> Sequence[Mention]:
        """Return persisted mentions matching optional source, preset, cutoff, tag, and search."""
        ...

    def list_extra_field_keys(
        self,
        *,
        source_ids: Sequence[str] | None = None,
    ) -> tuple[str, ...]:
        """Return sorted distinct extra_fields keys across all or selected sources."""
        ...

    def get_by_key(self, source_id: str, external_id: str) -> Mention | None:
        """Return a single persisted mention by natural key (source_id, external_id)."""
        ...

    def find_by_keys(
        self, source_id: str, external_ids: Sequence[str]
    ) -> Mapping[str, Mention]:
        """Return persisted mentions for source_id keyed by external_id."""
        ...

    def count_by_source(self, source_id: str | None = None) -> Mapping[str, int]:
        """Return persisted mention counts keyed by source_id."""
        ...


@runtime_checkable
class RunRepository(Protocol):
    """Persistence port for scrape_runs lifecycle and volume baselines."""

    def create_run(self, run: ScrapeRun) -> ScrapeRun:
        """Persist a new ScrapeRun record."""
        ...

    def finish_run(self, run: ScrapeRun) -> None:
        """Update an existing ScrapeRun with completion metrics and status."""
        ...

    def get_volume_baseline(self, source_id: str, window_days: int) -> VolumeBaseline:
        """Compute historical healthy volume baseline for source_id over window_days."""
        ...

    def get_latest_runs_by_source(self, source_id: str | None = None) -> Mapping[str, ScrapeRun]:
        """Return the most recent ScrapeRun per source_id."""
        ...


@runtime_checkable
class CheckpointRepository(Protocol):
    """Persistence port for incremental source checkpoints."""

    def get(self, source_id: str) -> SourceCheckpoint | None:
        """Return the saved checkpoint for source_id, if any."""
        ...

    def save(self, checkpoint: SourceCheckpoint) -> None:
        """Persist or update a source checkpoint."""
        ...


@runtime_checkable
class SelectorRepository(Protocol):
    """Persistence port for versioned selector specifications."""

    def get_active(self, source_id: str) -> SelectorVersionRecord | None:
        """Return the currently active selector version for source_id."""
        ...

    def list_history(self, source_id: str, limit: int = 10) -> Sequence[SelectorVersionRecord]:
        """Return recent selector versions for source_id ordered newest first."""
        ...

    def seed_from_yaml(
        self,
        record: SelectorVersionRecord,
        *,
        force_activate: bool = False,
    ) -> SelectorVersionRecord:
        """Insert a git-seeded selector version idempotently, optionally activating it."""
        ...

    def save_version(
        self,
        record: SelectorVersionRecord,
        *,
        activate: bool = False,
    ) -> SelectorVersionRecord:
        """Persist a selector version and optionally promote it to active."""
        ...


@runtime_checkable
class QuarantineRepository(Protocol):
    """Persistence port for quarantined batches awaiting review or replay."""

    def save_batch(self, batch: QuarantinedBatch) -> None:
        """Persist a quarantined batch record."""
        ...

    def list_pending(self, source_id: str | None = None) -> Sequence[QuarantinedBatch]:
        """Return pending-review quarantined batches, optionally filtered by source_id."""
        ...

    def list_by_status(
        self,
        status: QuarantineStatus,
        source_id: str | None = None,
        limit: int = 100,
    ) -> Sequence[QuarantinedBatch]:
        """Return quarantined batches matching status, optionally filtered by source_id."""
        ...

    def mark_resolved(self, batch_id: UUID, status: QuarantineStatus) -> None:
        """Transition a quarantined batch to a resolved status."""
        ...

    def count_pending_by_source(self, source_id: str | None = None) -> Mapping[str, int]:
        """Return pending_review quarantined batch counts keyed by source_id."""
        ...


@runtime_checkable
class ChangeEventRepository(Protocol):
    """Persistence port for structured field-level change events and presence tracking."""

    def record_batch(self, events: Sequence[ChangeEvent]) -> int:
        """Persist a batch of ChangeEvent records and return the inserted count."""
        ...

    def list_changes(
        self,
        *,
        source_id: str | None = None,
        event_type: ChangeEventType | None = None,
        field_name: str | None = None,
        run_id: UUID | None = None,
        since: datetime | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> Sequence[ChangeEvent]:
        """Return persisted change events ordered newest first."""
        ...

    def count_changes(
        self,
        *,
        source_id: str | None = None,
        event_type: ChangeEventType | None = None,
        since: datetime | None = None,
    ) -> int:
        """Return total count of persisted change events matching optional filters."""
        ...

    def record_presence_and_find_removals(
        self,
        *,
        source_id: str,
        seen_items: Sequence[tuple[str, str, str | None]],
        miss_threshold: int,
        observed_at: datetime,
    ) -> PresenceUpdateResult:
        """Update full-snapshot presence streaks and return newly removed and relisted items."""
        ...
