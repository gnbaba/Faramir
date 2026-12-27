from __future__ import annotations

import logging
from collections.abc import Callable, Iterator, Mapping, Sequence
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID, uuid4

from faramir.domain import changes as dch
from faramir.domain import contracts as dc
from faramir.domain import enums as de
from faramir.domain import exceptions as dx
from faramir.domain import healing as dh
from faramir.domain import models as dm
from faramir.domain.cancellation import CancellationToken
from faramir.domain.html_cleaner import (
    clean_html_for_llm,
    detect_js_rendered_shell,
    extract_llm_dom_snippet,
)
from faramir.domain.interstitial import (
    InterstitialDetection,
    classify_interstitial,
    format_interstitial_violation,
)
from faramir.domain.memory import normalize_domain_key, sanitize_reason_code
from faramir.domain.schemas import resolve_extraction_schema
from faramir.domain.selectors import SelectorConfig
from faramir.pipeline.differ import ChangeDiffer
from faramir.pipeline.normalizer import canonicalize_url
from faramir.pipeline.tagger import matches_source_keywords
from faramir.ports import processing as proc
from faramir.ports import repositories as repos
from faramir.ports.connectors import Connector
from faramir.ports.memory import SiteMemoryStore
from faramir.ports.quality import AlertSink, ContractValidator

_LOGGER = logging.getLogger(__name__)
_NON_HTML_CONTENT_TOKENS = ("json", "xml", "rss", "atom", "plain")
_HTML_SNIFF_PREFIXES = ("<!doctype html", "<html", "<head", "<body")
_JS_SHELL_HINT = "Page appears to be a client-side JS shell with minimal static HTML"
_ERR_MAP: dict[type[Exception], tuple[de.RunStatus, de.AlertSeverity, str]] = {
    dx.PolicyBlockedError: (
        de.RunStatus.BLOCKED_BY_POLICY, de.AlertSeverity.WARNING, "Policy blocked"
    ),
    dx.NeedsPaidApiError: (
        de.RunStatus.NEEDS_PAID_API, de.AlertSeverity.WARNING, "Paid API required"
    ),
}


def _is_html_document(doc: dm.RawDocument) -> bool:
    ctype = (doc.content_type or "").lower()
    if "html" in ctype:
        return True
    if any(token in ctype for token in _NON_HTML_CONTENT_TOKENS):
        return False
    return doc.body.lstrip()[:64].lower().startswith(_HTML_SNIFF_PREFIXES)


def _prepare_quarantine_payloads(
    doc: dm.RawDocument | None,
    pol: dc.QuarantinePolicy,
) -> tuple[str | None, bool, str | None, bool]:
    if doc is None:
        return None, False, None, False
    if not _is_html_document(doc):
        payload, trunc = dh.truncate_utf8(doc.body, pol.max_raw_payload_bytes)
        snippet = dh.truncate_utf8(doc.body, pol.max_dom_snippet_bytes)[0]
        return payload, trunc, snippet, False

    is_js_shell = detect_js_rendered_shell(doc.body)
    cleaned = clean_html_for_llm(doc.body)
    snippet = extract_llm_dom_snippet(doc.body, max_bytes=pol.max_dom_snippet_bytes)
    if len(doc.body.encode("utf-8")) <= pol.max_raw_payload_bytes:
        return doc.body, False, snippet, is_js_shell
    if len(cleaned.encode("utf-8")) <= pol.max_raw_payload_bytes:
        return cleaned, False, snippet, is_js_shell
    payload, trunc = dh.truncate_utf8(cleaned, pol.max_raw_payload_bytes)
    return payload, trunc, snippet, is_js_shell


def _derive_drift_reason_code(
    is_js_shell: bool,
    doc: dm.RawDocument | None,
    violations: Sequence[dc.ContractViolation],
    interstitial: InterstitialDetection | None = None,
) -> str:
    if interstitial is not None:
        return (
            sanitize_reason_code(f"interstitial_{interstitial.kind.value}")
            or "interstitial_block"
        )
    if is_js_shell:
        return "js_rendered_shell"
    if doc is not None and doc.crawl_stage == "listing_no_links":
        return "listing_no_links"
    for violation in violations:
        code = sanitize_reason_code(violation.rule_name)
        if code is not None:
            return code
    return "contract_violation"


def _filter_by_checkpoint(
    raw_mentions: Sequence[dm.RawMention], cp: dm.SourceCheckpoint | None
) -> list[dm.RawMention]:
    if cp is None or cp.last_published_at is None:
        return list(raw_mentions)
    cutoff = cp.last_published_at
    return [rm for rm in raw_mentions if rm.published_at is None or rm.published_at >= cutoff]


def _max_published_at(
    raw_mentions: Sequence[dm.RawMention], cp: dm.SourceCheckpoint | None
) -> datetime | None:
    stamps = [rm.published_at for rm in raw_mentions if rm.published_at is not None]
    if cp is not None and cp.last_published_at is not None:
        stamps.append(cp.last_published_at)
    return max(stamps) if stamps else None


def _format_change_event_line(event: dch.ChangeEvent) -> str:
    if event.event_type == dch.ChangeEventType.ADDED:
        return f"+ {event.title or event.external_id}"
    if event.event_type == dch.ChangeEventType.REMOVED:
        return f"- {event.title or event.old_value or event.external_id}"
    field_label = event.field_name or "value"
    pct_suffix = f" ({event.delta_pct:+.1f}%)" if event.delta_pct is not None else ""
    return f"~ {field_label}: {event.old_value} -> {event.new_value}{pct_suffix}"


class PipelineOrchestrator:
    """Coordinates collect, contract validation, processing, and persistence stages."""

    def __init__(
        self, *, run_repo: repos.RunRepository, mention_repo: repos.MentionRepository,
        checkpoint_repo: repos.CheckpointRepository, quarantine_repo: repos.QuarantineRepository,
        contract_validator: ContractValidator, normalizer: proc.Normalizer,
        deduplicator: proc.Deduplicator, tagger: proc.Tagger, alert_sink: AlertSink,
        simhash_window_days: int = 14, clock: Callable[[], datetime] | None = None,
        memory_store: SiteMemoryStore | None = None,
        change_repo: repos.ChangeEventRepository | None = None,
        differ: ChangeDiffer | None = None,
        url_validator: Callable[[str], object] | None = None,
        sitemaps_lookup: Callable[[str], tuple[str, ...]] | None = None,
    ) -> None:
        self._run_repo, self._mention_repo = run_repo, mention_repo
        self._checkpoint_repo, self._quarantine_repo = checkpoint_repo, quarantine_repo
        self._contract_validator, self._normalizer = contract_validator, normalizer
        self._deduplicator, self._tagger, self._alert_sink = deduplicator, tagger, alert_sink
        self._simhash_window_days = simhash_window_days
        self._clock: Callable[[], datetime] = clock or (lambda: datetime.now(UTC))
        self._memory_store = memory_store
        self._change_repo = change_repo
        self._differ = differ or ChangeDiffer()
        self._url_validator = url_validator
        self._sitemaps_lookup = sitemaps_lookup

    def run_source(
        self, *, source: dm.SourceConfig, connector: Connector,
        selector_config: SelectorConfig, selector_version: str, contract: dc.DataContract,
        cancel_token: CancellationToken | None = None,
        defer_quarantine_alert: bool = False,
    ) -> dm.ScrapeRun:
        """Execute a full end-to-end ingestion run for source."""
        run = self._run_repo.create_run(dm.ScrapeRun(
            run_id=uuid4(), source_id=source.source_id, connector_type=source.connector_type,
            selector_version=selector_version, status=de.RunStatus.RUNNING,
            started_at=self._clock(),
        ))
        try:
            if cancel_token is not None:
                cancel_token.raise_if_cancelled()
            return self._run(
                run,
                source,
                connector,
                selector_config,
                selector_version,
                contract,
                cancel_token,
                defer_quarantine_alert=defer_quarantine_alert,
            )
        except dx.JobCancelledError:
            self._finish_cancelled(run)
            raise
        except Exception as exc:
            if cancel_token is not None and cancel_token.is_cancelled:
                self._finish_cancelled(run)
                raise dx.JobCancelledError("Cancelled by operator") from exc
            status, sev, label = next(
                (v for cls, v in _ERR_MAP.items() if isinstance(exc, cls)),
                (de.RunStatus.FAILED, de.AlertSeverity.CRITICAL, "Pipeline failed"),
            )
            msg = str(exc).strip() or type(exc).__name__
            return self._finish_error(run, status, sev, f"{label}: {source.source_id}", msg)

    def _run(
        self, run: dm.ScrapeRun, source: dm.SourceConfig, connector: Connector,
        selector_config: SelectorConfig, selector_version: str, contract: dc.DataContract,
        cancel_token: CancellationToken | None = None,
        *,
        defer_quarantine_alert: bool = False,
    ) -> dm.ScrapeRun:
        cp = self._checkpoint_repo.get(source.source_id)
        raw, doc, not_mod, all_304, cursor, used_browser, partial_reasons = self._collect(
            source, connector, selector_config, cp, cancel_token
        )
        if cancel_token is not None:
            cancel_token.raise_if_cancelled()
        effective_contract = dc.resolve_effective_contract(
            contract,
            source=source,
            selector_config=selector_config,
        )
        win = effective_contract.volume_rule.window_days
        base = self._run_repo.get_volume_baseline(source.source_id, win)
        report = self._contract_validator.validate(
            raw,
            effective_contract,
            base,
            all_not_modified=all_304,
            extraction_schema=resolve_extraction_schema(source),
        )
        if not report.passed:
            return self._quarantine(
                run,
                source,
                selector_config,
                selector_version,
                effective_contract,
                report,
                doc,
                raw,
                not_mod,
                defer_quarantine_alert=defer_quarantine_alert,
            )
        norm = self._normalizer.normalize(_filter_by_checkpoint(raw, cp), source)
        matched = [m for m in norm.mentions if matches_source_keywords(m, source)]
        dedupe = self._dedupe(matched)
        tagged = tuple(self._tagger.tag(m, source) for m in dedupe.unique_mentions)
        upserted, change_meta, change_events, change_summary = self._persist_and_detect_changes(
            run=run,
            source=source,
            raw=raw,
            tagged=tagged,
            all_304=all_304,
            partial_reasons=partial_reasons,
        )
        self._save_checkpoint(source.source_id, raw, cp, cursor)
        diag_meta: dict[str, Any] = {
            "near_duplicates_clustered": dedupe.near_duplicates_clustered,
        }
        if norm.dropped_reasons:
            diag_meta["dropped_reasons"] = dict(norm.dropped_reasons)
        run_meta = {**run.run_meta, **change_meta, **diag_meta}
        finished = run.model_copy(update={
            "status": de.RunStatus.SUCCEEDED, "finished_at": self._clock(),
            "items_fetched": len(raw), "items_upserted": upserted,
            "items_deduped": dedupe.exact_duplicates_dropped, "http_not_modified": not_mod,
            "items_dropped": norm.dropped_count + (len(norm.mentions) - len(matched)),
            "null_rates": dict(report.null_rates), "contract_passed": True,
            "run_meta": run_meta,
        })
        self._run_repo.finish_run(finished)
        if len(raw) > 0:
            self._record_memory_facts(
                doc.url if doc is not None else source.base_url,
                requires_js=used_browser,
                verified_preset=source.preset.value,
                verified_item_selector=selector_config.item_selector,
                verified_detail_link_selector=(
                    selector_config.detail_page.link_selector
                    if selector_config.detail_page is not None
                    else None
                ),
                verified_pagination_mode=selector_config.pagination.mode.value,
                verified_extra_fields=tuple(sorted(selector_config.extra_fields.keys())),
                last_verified_at=finished.finished_at,
                last_status="succeeded",
            )
        if (
            (source.alert_on_changes or bool(source.alert_rules))
            and change_summary is not None
            and not change_summary.baseline_indexed
            and len(change_events) > 0
        ):
            matched_pairs = dch.filter_alertable_changes(change_events, source.alert_rules)
            if matched_pairs:
                self._emit_change_alert(
                    source=source,
                    run_id=run.run_id,
                    events=tuple(ev for ev, _ in matched_pairs),
                    summary=change_summary,
                    rule_names=tuple(name for _, name in matched_pairs),
                    filtered_by_rules=bool(source.alert_rules),
                )
        return finished

    def _find_existing_canonical(
        self, urls: Sequence[str]
    ) -> Mapping[str, tuple[str, str]]:
        if not urls:
            return {}
        canon_by_raw = {raw_url: canonicalize_url(raw_url) or raw_url for raw_url in urls}
        unique_canon = list(dict.fromkeys(canon_by_raw.values()))
        stored = self._mention_repo.find_existing_urls(unique_canon)
        return {
            raw_url: stored[canon]
            for raw_url, canon in canon_by_raw.items()
            if canon in stored
        }

    def _persist_and_detect_changes(
        self,
        *,
        run: dm.ScrapeRun,
        source: dm.SourceConfig,
        raw: Sequence[dm.RawMention],
        tagged: Sequence[dm.Mention],
        all_304: bool,
        partial_reasons: tuple[str, ...],
    ) -> tuple[int, dict[str, object], tuple[dch.ChangeEvent, ...], dch.ChangeSummary | None]:
        if self._change_repo is None:
            upserted = self._mention_repo.upsert_batch(tagged, run.run_id) if tagged else 0
            return upserted, {}, (), None

        detected_at = self._clock()
        prior_count = self._mention_repo.count_by_source(source.source_id).get(
            source.source_id, 0
        )
        existing_by_id = (
            self._mention_repo.find_by_keys(
                source.source_id, [m.external_id for m in tagged]
            )
            if tagged
            else {}
        )

        snapshot_incomplete_reason: str | None = None
        if all_304:
            snapshot_incomplete_reason = "all_not_modified"
        elif partial_reasons:
            snapshot_incomplete_reason = partial_reasons[0]
        elif not raw:
            snapshot_incomplete_reason = "empty_snapshot"

        skip_reason: str | None
        if not source.detect_removals:
            skip_reason = "detect_removals_disabled"
        elif prior_count == 0:
            skip_reason = "cold_start_baseline"
        else:
            skip_reason = snapshot_incomplete_reason

        removed_events: tuple[dch.ChangeEvent, ...] = ()
        relisted_ids: frozenset[str] = frozenset()

        if source.detect_removals and snapshot_incomplete_reason is None:
            snapshot_norm = self._normalizer.normalize(raw, source)
            snapshot_mentions = (
                [m for m in snapshot_norm.mentions if matches_source_keywords(m, source)]
                if source.require_keyword_match
                else list(snapshot_norm.mentions)
            )
            seen_items = [
                (m.external_id, m.canonical_url, m.title) for m in snapshot_mentions
            ]
            if seen_items:
                presence = self._change_repo.record_presence_and_find_removals(
                    source_id=source.source_id,
                    seen_items=seen_items,
                    miss_threshold=source.removal_miss_threshold,
                    observed_at=detected_at,
                )
                if skip_reason is None:
                    relisted_ids = presence.relisted_ids
                    removed_events = tuple(
                        dch.ChangeEvent(
                            event_id=uuid4(),
                            source_id=source.source_id,
                            external_id=ext_id,
                            canonical_url=canon_url,
                            title=title,
                            event_type=dch.ChangeEventType.REMOVED,
                            field_name=None,
                            old_value=title or ext_id,
                            new_value=None,
                            delta_pct=None,
                            run_id=run.run_id,
                            detected_at=detected_at,
                        )
                        for ext_id, canon_url, title in presence.newly_removed
                    )
            elif skip_reason is None:
                skip_reason = "empty_snapshot"

        diff_events, diff_summary = self._differ.diff_batch(
            source=source,
            incoming=tagged,
            existing_by_id=existing_by_id,
            prior_source_mention_count=prior_count,
            run_id=run.run_id,
            detected_at=detected_at,
            relisted_ids=relisted_ids,
        )
        upserted = self._mention_repo.upsert_batch(tagged, run.run_id) if tagged else 0
        all_events = (*diff_events, *removed_events)
        if all_events:
            self._change_repo.record_batch(all_events)

        final_summary = diff_summary.model_copy(
            update={
                "removed": len(removed_events),
                "removal_check_skipped_reason": skip_reason,
            }
        )
        change_meta: dict[str, object] = {
            "changes_added": final_summary.added,
            "changes_changed": final_summary.changed,
            "changes_removed": final_summary.removed,
            "baseline_indexed": final_summary.baseline_indexed,
            "removal_check_skipped_reason": final_summary.removal_check_skipped_reason,
        }
        return upserted, change_meta, all_events, final_summary

    def _collect(
        self, source: dm.SourceConfig, connector: Connector,
        selector_config: SelectorConfig, checkpoint: dm.SourceCheckpoint | None,
        cancel_token: CancellationToken | None = None,
    ) -> tuple[
        list[dm.RawMention], dm.RawDocument | None, int, bool, str | None, bool, tuple[str, ...]
    ]:
        docs, not_mod, first_doc, cursor, used_browser = 0, 0, None, None, False
        all_raw: list[dm.RawMention] = []
        partial_reasons: list[str] = []
        collect_with_context = getattr(connector, "collect_with_context", None)
        doc_stream: Iterator[dm.RawDocument]
        if callable(collect_with_context):
            crawl_context = dm.CrawlContext(
                cancel_token=cancel_token,
                find_existing_urls=self._find_existing_canonical,
                record_partial_crawl=partial_reasons.append,
                url_validator=self._url_validator,
                sitemaps_lookup=self._sitemaps_lookup,
            )
            doc_stream = collect_with_context(
                source, selector_config, checkpoint, context=crawl_context
            )
        else:
            doc_stream = connector.collect(source, selector_config, checkpoint)
        for doc in doc_stream:
            if cancel_token is not None:
                cancel_token.raise_if_cancelled()
            docs += 1
            if doc.rendered_by_browser:
                used_browser = True
            if doc.crawl_capped:
                partial_reasons.append("load_more_capped")
            cursor = doc.next_cursor if doc.next_cursor is not None else cursor
            if doc.not_modified:
                not_mod += 1
                continue
            first_doc = first_doc or doc
            all_raw.extend(connector.parser.parse(doc, source, selector_config))
        non_304_docs = docs - not_mod
        if (
            connector.connector_type
            not in (de.ConnectorType.STATIC_HTML, de.ConnectorType.JSON_API)
            and selector_config.pagination.mode != de.PaginationMode.NONE
            and non_304_docs >= selector_config.pagination.max_pages
        ):
            partial_reasons.append("max_pages_reached")
        deduped_reasons = tuple(dict.fromkeys(partial_reasons))
        return (
            all_raw,
            first_doc,
            not_mod,
            docs > 0 and not_mod == docs,
            cursor,
            used_browser,
            deduped_reasons,
        )

    def _dedupe(self, matched: Sequence[dm.Mention]) -> dm.DedupeResult:
        if not matched:
            return dm.DedupeResult(
                unique_mentions=(), exact_duplicates_dropped=0, near_duplicates_clustered=0
            )
        urls = self._mention_repo.find_existing_urls([m.canonical_url for m in matched])
        since = self._clock() - timedelta(days=self._simhash_window_days)
        return self._deduplicator.deduplicate(
            matched, urls, self._mention_repo.find_recent_simhashes(since)
        )

    def _save_checkpoint(
        self, source_id: str, all_raw: Sequence[dm.RawMention],
        cp: dm.SourceCheckpoint | None, latest_cursor: str | None,
    ) -> None:
        max_pub = _max_published_at(all_raw, cp)
        cursor = latest_cursor if latest_cursor is not None else (cp.cursor if cp else None)
        if max_pub is None and cursor is None:
            return
        self._checkpoint_repo.save(dm.SourceCheckpoint(
            source_id=source_id, cursor=cursor, last_published_at=max_pub, updated_at=self._clock()
        ))

    def _quarantine(
        self,
        run: dm.ScrapeRun,
        source: dm.SourceConfig,
        selector_config: SelectorConfig,
        selector_version: str,
        contract: dc.DataContract,
        report: dc.ContractReport,
        doc: dm.RawDocument | None,
        all_raw: Sequence[dm.RawMention],
        not_mod: int,
        *,
        defer_quarantine_alert: bool = False,
    ) -> dm.ScrapeRun:
        pol = contract.quarantine_policy
        payload, trunc, snippet, is_js_shell = _prepare_quarantine_payloads(doc, pol)
        interstitial = (
            classify_interstitial(doc.body, content_type=doc.content_type, url=doc.url)
            if doc is not None
            else None
        )
        violations = report.violations
        if interstitial is not None:
            violations = (
                dc.ContractViolation(
                    rule_name="interstitial_block",
                    message=format_interstitial_violation(interstitial),
                    severity=de.AlertSeverity.WARNING,
                ),
                *violations,
            )
        if is_js_shell:
            violations = (
                *violations,
                dc.ContractViolation(
                    rule_name="js_rendered_shell",
                    message=_JS_SHELL_HINT,
                    severity=de.AlertSeverity.WARNING,
                ),
            )
        samples = tuple(rm.model_dump(mode="json") for rm in all_raw[: pol.sample_size])
        batch = dh.QuarantinedBatch(
            batch_id=uuid4(), run_id=run.run_id, source_id=source.source_id,
            selector_version=selector_version, item_count=len(all_raw),
            violations=violations, sample_mentions=samples,
            source_url=doc.url if doc else None, content_type=doc.content_type if doc else None,
            raw_payload=payload, raw_payload_truncated=trunc, dom_snippet=snippet,
            crawl_stage=doc.crawl_stage if doc else "single",
            rendered_by_browser=doc.rendered_by_browser if doc else False,
            created_at=self._clock(),
        )
        self._quarantine_repo.save_batch(batch)
        summary = "; ".join(v.message for v in violations).strip() or "Contract failed"
        finished_at = self._clock()
        run_meta = dict(run.run_meta)
        if interstitial is not None:
            run_meta["interstitial_block"] = interstitial.kind.value
            run_meta["interstitial_evidence"] = interstitial.evidence
        if defer_quarantine_alert:
            run_meta["quarantine_batch_id"] = str(batch.batch_id)
            run_meta["quarantine_alert_deferred"] = True
        finished = run.model_copy(update={
            "status": de.RunStatus.QUARANTINED, "finished_at": finished_at,
            "items_fetched": len(all_raw), "http_not_modified": not_mod,
            "null_rates": dict(report.null_rates), "contract_passed": False,
            "error_message": summary, "run_meta": run_meta,
        })
        self._run_repo.finish_run(finished)
        reason_code = _derive_drift_reason_code(
            is_js_shell, doc, report.violations, interstitial=interstitial
        )
        self._record_memory_drift(
            doc.url if doc is not None else source.base_url,
            failed_item_selector=selector_config.item_selector,
            failed_detail_link_selector=(
                selector_config.detail_page.link_selector
                if selector_config.detail_page is not None
                else None
            ),
            pagination_mode=selector_config.pagination.mode.value,
            preset=source.preset.value,
            failure_reason=reason_code,
            observed_at=finished_at,
            requires_js=True if (is_js_shell and interstitial is None) else None,
            last_status="js_shell" if (is_js_shell and interstitial is None) else "quarantined",
        )
        if not defer_quarantine_alert:
            self._emit_alert(
                source.source_id, de.AlertSeverity.CRITICAL, f"Quarantined: {source.source_id}",
                summary, run.run_id, {"batch_id": str(batch.batch_id)},
            )
        return finished

    def _finish_cancelled(self, run: dm.ScrapeRun) -> None:
        finished = run.model_copy(
            update={
                "status": de.RunStatus.FAILED,
                "finished_at": self._clock(),
                "error_message": "Cancelled by operator",
            }
        )
        self._run_repo.finish_run(finished)

    def _finish_error(
        self, run: dm.ScrapeRun, status: de.RunStatus, severity: de.AlertSeverity,
        title: str, message: str,
    ) -> dm.ScrapeRun:
        safe_msg = message.strip() or status.value
        upd: dict[str, object] = {
            "status": status, "finished_at": self._clock(), "error_message": safe_msg
        }
        finished = run.model_copy(update=upd)
        self._run_repo.finish_run(finished)
        self._emit_alert(run.source_id, severity, title, safe_msg, run.run_id)
        return finished

    def _record_memory_facts(
        self,
        url: str | None,
        *,
        requires_js: bool | None = None,
        verified_preset: str | None = None,
        verified_item_selector: str | None = None,
        verified_detail_link_selector: str | None = None,
        verified_pagination_mode: str | None = None,
        verified_extra_fields: Sequence[str] | None = None,
        last_verified_at: datetime | None = None,
        last_status: str | None = None,
    ) -> None:
        if self._memory_store is None or not url:
            return
        domain = normalize_domain_key(url)
        if domain is None:
            return
        try:
            self._memory_store.record_facts(
                domain,
                requires_js=requires_js,
                verified_preset=verified_preset,
                verified_item_selector=verified_item_selector,
                verified_detail_link_selector=verified_detail_link_selector,
                verified_pagination_mode=verified_pagination_mode,
                verified_extra_fields=verified_extra_fields,
                last_verified_at=last_verified_at,
                last_status=last_status,
            )
        except Exception as exc:
            _LOGGER.warning("Failed to record site memory for %s: %s", domain, exc)

    def _record_memory_drift(
        self,
        url: str | None,
        *,
        failed_item_selector: str | None = None,
        failed_detail_link_selector: str | None = None,
        pagination_mode: str | None = None,
        preset: str | None = None,
        failure_reason: str | None = None,
        observed_at: datetime | None = None,
        requires_js: bool | None = None,
        last_status: str = "quarantined",
    ) -> None:
        if self._memory_store is None or not url:
            return
        domain = normalize_domain_key(url)
        if domain is None:
            return
        try:
            self._memory_store.record_drift(
                domain,
                failed_item_selector=failed_item_selector,
                failed_detail_link_selector=failed_detail_link_selector,
                pagination_mode=pagination_mode,
                preset=preset,
                failure_reason=failure_reason,
                observed_at=observed_at,
                requires_js=requires_js,
                last_status=last_status,
            )
        except Exception as exc:
            _LOGGER.warning("Failed to record site memory drift for %s: %s", domain, exc)

    def _emit_change_alert(
        self,
        *,
        source: dm.SourceConfig,
        run_id: UUID,
        events: Sequence[dch.ChangeEvent],
        summary: dch.ChangeSummary,
        rule_names: Sequence[str] = (),
        filtered_by_rules: bool = False,
    ) -> None:
        matched_rules = tuple(dict.fromkeys(name for name in rule_names if name))
        if filtered_by_rules:
            added = sum(1 for ev in events if ev.event_type == dch.ChangeEventType.ADDED)
            changed = sum(1 for ev in events if ev.event_type == dch.ChangeEventType.CHANGED)
            removed = sum(1 for ev in events if ev.event_type == dch.ChangeEventType.REMOVED)
            rule_tag = f" [{', '.join(matched_rules)}]" if matched_rules else ""
            title = (
                f"[{source.source_id}] {len(events)} change(s) matched{rule_tag} "
                f"(+{added}/~{changed}/-{removed})"
            )
        else:
            added = summary.added
            changed = summary.changed
            removed = summary.removed
            title = (
                f"[{source.source_id}] {len(events)} change(s) detected "
                f"(+{added}/~{changed}/-{removed})"
            )

        lines: list[str] = []
        for idx, event in enumerate(events[:10]):
            line = _format_change_event_line(event)
            rule_label = rule_names[idx] if idx < len(rule_names) else ""
            if rule_label:
                lines.append(f"[{rule_label}] {line}")
            else:
                lines.append(line)
        if len(events) > 10:
            lines.append(f"... and {len(events) - 10} more")

        details: dict[str, Any] = {
            "added": added,
            "changed": changed,
            "removed": removed,
            "total": len(events),
            "run_id": str(run_id),
        }
        if matched_rules:
            details["matched_rules"] = list(matched_rules)

        self._emit_alert(
            source.source_id,
            de.AlertSeverity.INFO,
            title,
            "\n".join(lines),
            run_id,
            details,
        )

    def _emit_alert(
        self, source_id: str, severity: de.AlertSeverity, title: str, message: str,
        run_id: UUID, details: Mapping[str, Any] | None = None,
    ) -> None:
        try:
            self._alert_sink.send(dc.HealthAlert(
                source_id=source_id, severity=severity, title=title,
                message=message.strip() or title, created_at=self._clock(),
                run_id=run_id, details=dict(details or {}),
            ))
        except Exception as exc:
            _LOGGER.warning("Failed to dispatch alert %s: %s", title, exc)
