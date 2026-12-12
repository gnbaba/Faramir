from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Protocol, runtime_checkable

from faramir.domain.models import (
    DedupeResult,
    Mention,
    NormalizeResult,
    RawMention,
    SimHashCandidate,
    SourceConfig,
)


@runtime_checkable
class Normalizer(Protocol):
    """Validates and normalizes RawMention objects into canonical Mentions."""

    def normalize(
        self,
        raw_mentions: Sequence[RawMention],
        source: SourceConfig,
    ) -> NormalizeResult:
        """Normalize raw_mentions for source and track dropped item reasons."""
        ...


@runtime_checkable
class Deduplicator(Protocol):
    """Eliminates exact duplicates and clusters near-duplicate Mentions."""

    def deduplicate(
        self,
        mentions: Sequence[Mention],
        existing_urls: Mapping[str, tuple[str, str]],
        recent_simhashes: Sequence[SimHashCandidate],
    ) -> DedupeResult:
        """Deduplicate mentions against existing URLs and recent SimHash candidates."""
        ...


@runtime_checkable
class Tagger(Protocol):
    """Applies deterministic domain/keyword tags to a Mention."""

    def tag(self, mention: Mention, source: SourceConfig) -> Mention:
        """Return a Mention enriched with matched tags for source."""
        ...


@runtime_checkable
class Exporter(Protocol):
    """Writes normalized Mentions to an external sink or file path."""

    def export(self, mentions: Sequence[Mention], destination: str) -> int:
        """Export mentions to destination and return exported item count."""
        ...
