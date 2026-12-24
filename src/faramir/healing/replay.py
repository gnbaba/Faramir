from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

from faramir.domain.contracts import DataContract, VolumeBaseline
from faramir.domain.enums import QuarantineStatus
from faramir.domain.healing import QuarantinedBatch
from faramir.domain.models import DedupeResult, Mention, SourceConfig, validate_http_url
from faramir.domain.schemas import resolve_extraction_schema
from faramir.domain.selectors import SelectorConfig
from faramir.healing.memory import build_quarantine_document
from faramir.ports.connectors import Parser
from faramir.ports.processing import Deduplicator, Normalizer, Tagger
from faramir.ports.quality import ContractValidator
from faramir.ports.repositories import MentionRepository, QuarantineRepository

_REPLAYABLE_STATUSES = frozenset({QuarantineStatus.PENDING_REVIEW, QuarantineStatus.HEALED})
_LISTING_CRAWL_STAGES = frozenset({"listing_no_links", "listing"})


@dataclass(frozen=True, slots=True)
class ReplayOutcome:
    """Outcome summary from replaying a quarantined batch offline."""

    replayed: bool
    items_parsed: int
    items_upserted: int
    items_deduped: int
    items_dropped: int
    reason: str | None = None
    status: str | None = None
    message: str | None = None


def _rejected_outcome(
    reason: str,
    *,
    items_parsed: int = 0,
    message: str | None = None,
) -> ReplayOutcome:
    return ReplayOutcome(
        replayed=False,
        items_parsed=items_parsed,
        items_upserted=0,
        items_deduped=0,
        items_dropped=0,
        reason=reason,
        status=reason,
        message=message,
    )


class QuarantineReplayer:
    """Safely replays a quarantined payload using a verified selector specification."""

    def __init__(
        self,
        *,
        mention_repo: MentionRepository,
        quarantine_repo: QuarantineRepository,
        validator: ContractValidator,
        normalizer: Normalizer,
        deduplicator: Deduplicator,
        tagger: Tagger,
        keyword_matcher: Callable[[Mention, SourceConfig], bool] | None = None,
        simhash_window_days: int = 14,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        if simhash_window_days < 1:
            raise ValueError("simhash_window_days must be >= 1")
        self._mention_repo = mention_repo
        self._quarantine_repo = quarantine_repo
        self._validator = validator
        self._normalizer = normalizer
        self._deduplicator = deduplicator
        self._tagger = tagger
        self._keyword_matcher = keyword_matcher
        self._simhash_window_days = simhash_window_days
        self._clock: Callable[[], datetime] = clock or (lambda: datetime.now(UTC))

    def replay_batch(
        self,
        *,
        batch: QuarantinedBatch,
        parser: Parser,
        source: SourceConfig,
        selector_config: SelectorConfig,
        contract: DataContract,
        selector_version: str | None = None,
        allow_truncated_replay: bool = False,
    ) -> ReplayOutcome:
        """Parse, contract-check, normalize, dedupe, tag, and upsert a quarantined batch."""
        if batch.source_id != source.source_id:
            raise ValueError(
                f"Batch source_id {batch.source_id!r} != source.source_id {source.source_id!r}"
            )
        if batch.status not in _REPLAYABLE_STATUSES:
            return _rejected_outcome("invalid_batch_status")

        doc = build_quarantine_document(batch)
        if doc is None:
            return _rejected_outcome("missing_or_invalid_payload_or_source_url")
        if batch.raw_payload_truncated and not allow_truncated_replay:
            return _rejected_outcome("truncated_payload_blocked")
        if (
            source.require_keyword_match
            and any(kw.strip() for kw in source.keywords)
            and self._keyword_matcher is None
        ):
            return _rejected_outcome("missing_keyword_matcher")

        effective_spec = selector_config
        if selector_version is not None:
            if not selector_version.strip():
                raise ValueError("selector_version must not be empty")
            effective_spec = selector_config.model_copy(update={"version": selector_version})

        if batch.crawl_stage in _LISTING_CRAWL_STAGES or doc.crawl_stage in _LISTING_CRAWL_STAGES:
            if effective_spec.detail_page is None:
                return _rejected_outcome(
                    "contract_failed",
                    message="Active detail_page.link_selector still extracts 0 detail URLs",
                )
            extract_details = getattr(parser, "extract_detail_urls", None)
            raw_urls: tuple[str, ...] = ()
            if callable(extract_details):
                try:
                    raw_urls = tuple(extract_details(doc, source, effective_spec))
                except Exception:
                    raw_urls = ()
            valid_urls: list[str] = []
            for raw_url in raw_urls:
                if not isinstance(raw_url, str):
                    continue
                try:
                    valid_urls.append(validate_http_url(raw_url))
                except ValueError:
                    continue
            if not valid_urls:
                return _rejected_outcome(
                    "contract_failed",
                    message="Active detail_page.link_selector still extracts 0 detail URLs",
                )
            self._quarantine_repo.mark_resolved(batch.batch_id, QuarantineStatus.REPLAYED)
            return ReplayOutcome(
                replayed=False,
                items_parsed=0,
                items_upserted=0,
                items_deduped=0,
                items_dropped=0,
                reason="listing_stage_requires_live_crawl",
                status="listing_stage_requires_live_crawl",
                message=(
                    f"Verified {len(valid_urls)} detail URL(s) on listing page; "
                    "run a live scrape to fetch detail pages."
                ),
            )

        parsed = tuple(parser.parse(doc, source, effective_spec))
        if selector_version is not None:
            raw_mentions = tuple(
                rm.model_copy(update={"selector_version": selector_version})
                if rm.selector_version != selector_version
                else rm
                for rm in parsed
            )
        else:
            raw_mentions = parsed

        baseline = VolumeBaseline(
            source_id=source.source_id,
            window_days=contract.volume_rule.window_days,
            run_count=0,
            median_items=0.0,
        )
        report = self._validator.validate(
            raw_mentions,
            contract,
            baseline,
            extraction_schema=resolve_extraction_schema(source),
        )
        if not report.passed:
            return _rejected_outcome("contract_failed", items_parsed=len(raw_mentions))

        norm = self._normalizer.normalize(raw_mentions, source)
        if self._keyword_matcher is not None:
            matched = [m for m in norm.mentions if self._keyword_matcher(m, source)]
        else:
            matched = list(norm.mentions)
        keyword_dropped = len(norm.mentions) - len(matched)

        if matched:
            existing_urls = self._mention_repo.find_existing_urls(
                [m.canonical_url for m in matched]
            )
            since = self._clock() - timedelta(days=self._simhash_window_days)
            recent_simhashes = self._mention_repo.find_recent_simhashes(since)
            dedupe = self._deduplicator.deduplicate(matched, existing_urls, recent_simhashes)
        else:
            dedupe = DedupeResult(
                unique_mentions=(),
                exact_duplicates_dropped=0,
                near_duplicates_clustered=0,
            )

        tagged = tuple(self._tagger.tag(m, source) for m in dedupe.unique_mentions)
        upserted = self._mention_repo.upsert_batch(tagged, batch.run_id) if tagged else 0
        self._quarantine_repo.mark_resolved(batch.batch_id, QuarantineStatus.REPLAYED)
        return ReplayOutcome(
            replayed=True,
            items_parsed=len(raw_mentions),
            items_upserted=upserted,
            items_deduped=dedupe.exact_duplicates_dropped,
            items_dropped=norm.dropped_count + keyword_dropped,
            status="replayed",
        )
