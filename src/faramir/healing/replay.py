from __future__ import annotations

import json
import math
from collections.abc import Callable, Collection, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any, Protocol
from uuid import UUID, uuid4

from faramir.domain.changes import (
    DEFAULT_IGNORE_FIELDS,
    MAX_CHANGE_VALUE_CHARS,
    ChangeEvent,
    ChangeEventType,
    ChangeSummary,
)
from faramir.domain.contracts import (
    DataContract,
    VolumeBaseline,
    resolve_effective_contract,
)
from faramir.domain.enums import QuarantineStatus
from faramir.domain.healing import QuarantinedBatch
from faramir.domain.models import (
    DedupeResult,
    Mention,
    SourceConfig,
    ensure_utc,
    validate_http_url,
)
from faramir.domain.schemas import resolve_extraction_schema
from faramir.domain.selectors import SelectorConfig
from faramir.healing.memory import build_quarantine_document
from faramir.ports.connectors import Parser
from faramir.ports.processing import Deduplicator, Normalizer, Tagger
from faramir.ports.quality import ContractValidator
from faramir.ports.repositories import (
    ChangeEventRepository,
    MentionRepository,
    QuarantineRepository,
)

_REPLAYABLE_STATUSES = frozenset({QuarantineStatus.PENDING_REVIEW, QuarantineStatus.HEALED})
_LISTING_CRAWL_STAGES = frozenset({"listing_no_links", "listing"})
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


class _ChangeDifferLike(Protocol):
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
    ) -> tuple[tuple[ChangeEvent, ...], ChangeSummary]: ...


def _is_finite_number(value: Any) -> bool:
    return (
        isinstance(value, (int, float))
        and not isinstance(value, bool)
        and math.isfinite(float(value))
    )


def _truncate_change_value(value: str | None) -> str | None:
    if value is None or len(value) <= MAX_CHANGE_VALUE_CHARS:
        return value
    return f"{value[: MAX_CHANGE_VALUE_CHARS - 3]}..."


def _format_change_value(value: Any) -> str | None:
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
    return value if isinstance(value, str) else str(value)


def _equality_key(value: Any) -> tuple[str, Any]:
    if value is None:
        return ("none", None)
    if isinstance(value, bool):
        return ("bool", value)
    if isinstance(value, datetime):
        return ("datetime", ensure_utc(value).isoformat())
    if _is_finite_number(value):
        return ("number", float(value))
    if isinstance(value, tuple):
        return ("json", json.dumps(list(value), sort_keys=True, separators=(",", ":")))
    if isinstance(value, (dict, list)):
        return ("json", json.dumps(value, sort_keys=True, separators=(",", ":")))
    return ("str", value) if isinstance(value, str) else (type(value).__name__, str(value))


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
        delta_pct: float | None = (
            round(((new_num - old_num) / abs(old_num)) * 100.0, 4)
            if abs(old_num) >= _FLOAT_EPSILON
            else None
        )
        if (
            numeric_threshold_pct is not None
            and delta_pct is not None
            and abs(delta_pct) < numeric_threshold_pct
        ):
            return None
        return (
            _truncate_change_value(_format_change_value(old_val)),
            _truncate_change_value(_format_change_value(new_val)),
            delta_pct,
        )
    if _equality_key(old_val) == _equality_key(new_val):
        return None
    return (
        _truncate_change_value(_format_change_value(old_val)),
        _truncate_change_value(_format_change_value(new_val)),
        None,
    )


def _diff_replayed_mentions(
    *,
    source: SourceConfig,
    incoming: Sequence[Mention],
    existing_by_id: Mapping[str, Mention],
    prior_source_mention_count: int,
    run_id: UUID,
    detected_at: datetime,
) -> tuple[tuple[ChangeEvent, ...], ChangeSummary]:
    if prior_source_mention_count == 0:
        return (), ChangeSummary(baseline_indexed=True)
    detected_utc = ensure_utc(detected_at)
    deduped = {m.external_id: m for m in incoming}
    ignored = DEFAULT_IGNORE_FIELDS | {
        f.strip() for f in source.change_ignore_fields if f.strip()
    }
    events: list[ChangeEvent] = []
    added_count = 0
    changed_count = 0
    for mention in deduped.values():
        old = existing_by_id.get(mention.external_id)
        if old is None:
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
                    new_value=_truncate_change_value(mention.title or mention.body),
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
        for key in sorted(old.extra_fields.keys() | mention.extra_fields.keys()):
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
    return tuple(events), ChangeSummary(added=added_count, changed=changed_count)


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
        change_repo: ChangeEventRepository | None = None,
        change_differ: _ChangeDifferLike | None = None,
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
        self._change_repo = change_repo
        self._change_differ = change_differ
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

        effective_contract = resolve_effective_contract(
            contract,
            source=source,
            selector_config=effective_spec,
        )
        baseline = VolumeBaseline(
            source_id=source.source_id,
            window_days=effective_contract.volume_rule.window_days,
            run_count=0,
            median_items=0.0,
        )
        report = self._validator.validate(
            raw_mentions,
            effective_contract,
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
        change_events: tuple[ChangeEvent, ...] = ()
        if self._change_repo is not None and tagged:
            prior_count = self._mention_repo.count_by_source(source.source_id).get(
                source.source_id, 0
            )
            existing_by_id = self._mention_repo.find_by_keys(
                source.source_id, [m.external_id for m in tagged]
            )
            detected_at = self._clock()
            if self._change_differ is not None:
                change_events, _ = self._change_differ.diff_batch(
                    source=source,
                    incoming=tagged,
                    existing_by_id=existing_by_id,
                    prior_source_mention_count=prior_count,
                    run_id=batch.run_id,
                    detected_at=detected_at,
                )
            else:
                change_events, _ = _diff_replayed_mentions(
                    source=source,
                    incoming=tagged,
                    existing_by_id=existing_by_id,
                    prior_source_mention_count=prior_count,
                    run_id=batch.run_id,
                    detected_at=detected_at,
                )
        upserted = self._mention_repo.upsert_batch(tagged, batch.run_id) if tagged else 0
        if self._change_repo is not None and change_events:
            self._change_repo.record_batch(change_events)
        self._quarantine_repo.mark_resolved(batch.batch_id, QuarantineStatus.REPLAYED)
        return ReplayOutcome(
            replayed=True,
            items_parsed=len(raw_mentions),
            items_upserted=upserted,
            items_deduped=dedupe.exact_duplicates_dropped,
            items_dropped=norm.dropped_count + keyword_dropped,
            status="replayed",
        )
