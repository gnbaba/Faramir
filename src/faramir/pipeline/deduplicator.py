from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from datetime import UTC, datetime, timedelta

from faramir.domain.models import DedupeResult, Mention, SimHashCandidate
from faramir.pipeline.normalizer import hamming_distance
from faramir.ports.repositories import MentionRepository


class TwoStageDeduplicator:
    """Performs exact identity/URL deduplication followed by SimHash clustering."""

    def __init__(
        self,
        mention_repo: MentionRepository | None = None,
        *,
        simhash_window_days: int = 14,
        hamming_threshold: int = 3,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        self._mention_repo = mention_repo
        self._simhash_window_days = simhash_window_days
        self._hamming_threshold = hamming_threshold
        self._clock: Callable[[], datetime] = clock or (lambda: datetime.now(UTC))

    def deduplicate(
        self,
        mentions: Sequence[Mention],
        existing_urls: Mapping[str, tuple[str, str]] | None = None,
        recent_simhashes: Sequence[SimHashCandidate] | None = None,
    ) -> DedupeResult:
        """Deduplicate mentions by (source_id, external_id), canonical_url, and SimHash.

        `existing_urls` maps `canonical_url -> (source_id, external_id)` row identity
        (rather than `content_hash`, which changes on post edits).
        """
        if not mentions:
            return DedupeResult(
                unique_mentions=(),
                exact_duplicates_dropped=0,
                near_duplicates_clustered=0,
            )

        stage_1a, dropped_1a = self._dedupe_by_identity(mentions)
        existing_by_url = self._resolve_existing_urls(stage_1a, existing_urls)
        stage_1b, dropped_1b = self._dedupe_by_url(stage_1a, existing_by_url)
        exact_dropped = dropped_1a + dropped_1b

        if not stage_1b:
            return DedupeResult(
                unique_mentions=(),
                exact_duplicates_dropped=exact_dropped,
                near_duplicates_clustered=0,
            )

        candidates = self._resolve_candidates(recent_simhashes)
        unique_mentions, clustered_count = self._cluster_near_duplicates(
            stage_1b,
            existing_by_url,
            candidates,
        )
        return DedupeResult(
            unique_mentions=tuple(unique_mentions),
            exact_duplicates_dropped=exact_dropped,
            near_duplicates_clustered=clustered_count,
        )

    def _dedupe_by_identity(self, mentions: Sequence[Mention]) -> tuple[list[Mention], int]:
        by_identity: dict[tuple[str, str], Mention] = {}
        for mention in mentions:
            identity = (mention.source_id, mention.external_id)
            if identity in by_identity:
                del by_identity[identity]
            by_identity[identity] = mention
        surviving = list(by_identity.values())
        return surviving, len(mentions) - len(surviving)

    def _resolve_existing_urls(
        self,
        mentions: Sequence[Mention],
        existing_urls: Mapping[str, tuple[str, str]] | None,
    ) -> Mapping[str, tuple[str, str]]:
        if existing_urls is not None:
            return existing_urls
        if self._mention_repo is None:
            return {}
        return self._mention_repo.find_existing_urls([m.canonical_url for m in mentions])

    def _dedupe_by_url(
        self,
        mentions: Sequence[Mention],
        existing_by_url: Mapping[str, tuple[str, str]],
    ) -> tuple[list[Mention], int]:
        seen_urls_in_batch: dict[str, tuple[str, str]] = {}
        surviving: list[Mention] = []
        dropped = 0

        for mention in mentions:
            identity = (mention.source_id, mention.external_id)
            owner = existing_by_url.get(mention.canonical_url) or seen_urls_in_batch.get(
                mention.canonical_url
            )
            if owner is not None and owner != identity:
                dropped += 1
                continue
            seen_urls_in_batch[mention.canonical_url] = identity
            surviving.append(mention)

        return surviving, dropped

    def _resolve_candidates(
        self,
        recent_simhashes: Sequence[SimHashCandidate] | None,
    ) -> list[SimHashCandidate]:
        raw_candidates: Sequence[SimHashCandidate]
        if recent_simhashes is not None:
            raw_candidates = recent_simhashes
        elif self._mention_repo is not None:
            since = self._clock() - timedelta(days=self._simhash_window_days)
            raw_candidates = self._mention_repo.find_recent_simhashes(since)
        else:
            raw_candidates = ()
        return [candidate for candidate in raw_candidates if candidate.simhash != 0]

    def _find_cluster_id(
        self,
        simhash: int,
        candidates: Sequence[SimHashCandidate],
    ) -> str | None:
        for candidate in candidates:
            if candidate.simhash == 0:
                continue
            if hamming_distance(simhash, candidate.simhash) <= self._hamming_threshold:
                return candidate.near_dup_cluster_id or candidate.content_hash
        return None

    def _cluster_near_duplicates(
        self,
        mentions: Sequence[Mention],
        existing_by_url: Mapping[str, tuple[str, str]],
        candidates: list[SimHashCandidate],
    ) -> tuple[list[Mention], int]:
        clustered_count = 0
        final_mentions: list[Mention] = []

        for mention in mentions:
            identity = (mention.source_id, mention.external_id)
            is_existing_edit = existing_by_url.get(mention.canonical_url) == identity
            if not is_existing_edit and mention.simhash != 0:
                cluster_id = self._find_cluster_id(mention.simhash, candidates)
                if cluster_id is not None:
                    mention = mention.model_copy(update={"near_dup_cluster_id": cluster_id})
                    clustered_count += 1
            if mention.simhash != 0:
                candidates.append(
                    SimHashCandidate(
                        simhash=mention.simhash,
                        content_hash=mention.content_hash,
                        near_dup_cluster_id=mention.near_dup_cluster_id,
                    )
                )
            final_mentions.append(mention)

        return final_mentions, clustered_count
