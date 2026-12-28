from __future__ import annotations

import logging
import re
import time
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Literal

from faramir.domain.cancellation import CancellationToken
from faramir.domain.contracts import (
    MAX_DOM_SNIPPET_BYTES,
    ContractViolation,
    DataContract,
    resolve_effective_contract,
)
from faramir.domain.enums import (
    AlertSeverity,
    ConnectorType,
    ParserEngine,
    QuarantineStatus,
    SelectorOrigin,
)
from faramir.domain.exceptions import LlmPermanentError, LlmTransientError
from faramir.domain.healing import (
    FailureReport,
    LlmDiagnostic,
    QuarantinedBatch,
    SourceVerificationContext,
    truncate_utf8,
)
from faramir.domain.html_cleaner import build_llm_dom_skeleton, build_llm_json_skeleton
from faramir.domain.interstitial import is_interstitial_violation
from faramir.domain.memory import (
    format_playbook_for_llm,
    normalize_domain_key,
    sanitize_memory_token,
)
from faramir.domain.models import RawDocument, SourceConfig
from faramir.domain.schemas import ExtractionSchema, resolve_extraction_schema
from faramir.domain.selector_hygiene import assess_selector_hygiene
from faramir.domain.selectors import SelectorConfig, SelectorVersionRecord, compute_spec_hash
from faramir.harness.fixture_runner import GoldenFixtureRunner
from faramir.healing.memory import (
    CandidateVerificationResult,
    FixtureCaseSpec,
    SelectorMemoryReplayer,
    build_quarantine_document,
    verify_candidate_spec,
    verify_candidate_spec_detailed,
)
from faramir.ports.connectors import Parser
from faramir.ports.healing import SelectorRepairer, StructuralSelectorSynthesizer
from faramir.ports.memory import SiteMemoryStore
from faramir.ports.quality import ContractValidator
from faramir.ports.repositories import QuarantineRepository, SelectorRepository

_LOGGER = logging.getLogger(__name__)

_MAX_PATTERN_LENGTH = 256
_MAX_FEEDBACK_CHARS = 1200
_NESTED_QUANTIFIER_RE = re.compile(r"\([^)]*[+*{][^)]*\)[+*?{]")
_STRUCTURED_TOKENS = ("json", "xml", "rss", "atom")
_TRANSIENT_BACKOFF_SCHEDULE: tuple[float, ...] = (1.0, 2.0, 4.0)
_CANCEL_SLEEP_SLICE_SECONDS = 0.1


def _sleep_with_cancel(
    delay_seconds: float,
    *,
    cancel_token: CancellationToken | None,
    sleep_fn: Callable[[float], None],
) -> None:
    """Sleep for delay_seconds in 0.1s cancel-aware slices honoring cancel_token."""
    remaining = max(0.0, float(delay_seconds))
    if remaining <= 0.0:
        return
    if cancel_token is None:
        sleep_fn(remaining)
        return
    while remaining > 1e-9:
        cancel_token.raise_if_cancelled()
        step = min(_CANCEL_SLEEP_SLICE_SECONDS, remaining)
        sleep_fn(step)
        remaining -= step
    cancel_token.raise_if_cancelled()


@dataclass(frozen=True, slots=True)
class HealOutcome:
    """Result of running bounded self-healing on a quarantined batch."""

    status: Literal[
        "healed_from_memory",
        "healed_by_structural",
        "healed_by_llm",
        "needs_human_review",
        "unhealed",
        "skipped",
        "skipped_interstitial",
    ]
    activated_record: SelectorVersionRecord | None = None
    draft_record: SelectorVersionRecord | None = None
    attempts_used: int = 0
    errors: tuple[str, ...] = ()
    diagnostic: LlmDiagnostic | None = None

    @property
    def activated(self) -> bool:
        """Return True when healing promoted a verified selector version to active."""
        return self.activated_record is not None


def validate_repair_boundaries(
    current_spec: SelectorConfig,
    candidate_spec: SelectorConfig,
) -> str | None:
    """Reject scope tampering or unsafe regex patterns in candidate_spec."""
    checks = (
        (
            candidate_spec.connector_type != current_spec.connector_type,
            f"connector_type tampered: {candidate_spec.connector_type.value} "
            f"!= {current_spec.connector_type.value}",
        ),
        (
            candidate_spec.tier != current_spec.tier,
            f"tier tampered: {int(candidate_spec.tier)} != {int(current_spec.tier)}",
        ),
        (
            candidate_spec.engine != current_spec.engine,
            f"engine tampered: {candidate_spec.engine.value} != {current_spec.engine.value}",
        ),
        (
            candidate_spec.pagination.mode != current_spec.pagination.mode,
            f"pagination.mode tampered: {candidate_spec.pagination.mode.value} "
            f"!= {current_spec.pagination.mode.value}",
        ),
        (
            candidate_spec.pagination.max_pages > current_spec.pagination.max_pages,
            f"pagination.max_pages increased: {candidate_spec.pagination.max_pages} "
            f"> {current_spec.pagination.max_pages}",
        ),
    )
    for violated, message in checks:
        if violated:
            return message

    if (candidate_spec.detail_page is None) != (current_spec.detail_page is None):
        return "detail_page tampered: cannot enable or disable detail-page crawling"
    if current_spec.detail_page is not None and candidate_spec.detail_page is not None:
        cur_dp = current_spec.detail_page
        cand_dp = candidate_spec.detail_page
        detail_checks = (
            (
                cand_dp.max_detail_pages > cur_dp.max_detail_pages,
                f"detail_page.max_detail_pages increased: {cand_dp.max_detail_pages} "
                f"> {cur_dp.max_detail_pages}",
            ),
            (
                cand_dp.same_origin_only != cur_dp.same_origin_only,
                f"detail_page.same_origin_only tampered: {cand_dp.same_origin_only} "
                f"!= {cur_dp.same_origin_only}",
            ),
            (
                cand_dp.skip_known_urls != cur_dp.skip_known_urls,
                f"detail_page.skip_known_urls tampered: {cand_dp.skip_known_urls} "
                f"!= {cur_dp.skip_known_urls}",
            ),
            (
                cand_dp.url_pattern != cur_dp.url_pattern,
                f"detail_page.url_pattern tampered: {cand_dp.url_pattern!r} "
                f"!= {cur_dp.url_pattern!r}",
            ),
        )
        for violated, message in detail_checks:
            if violated:
                return message
        if cand_dp.url_pattern is not None:
            if len(cand_dp.url_pattern) > _MAX_PATTERN_LENGTH:
                return f"detail_page.url_pattern length exceeds {_MAX_PATTERN_LENGTH} chars"
            if _NESTED_QUANTIFIER_RE.search(cand_dp.url_pattern) is not None:
                return "detail_page.url_pattern contains nested quantifier (ReDoS risk)"
            try:
                re.compile(cand_dp.url_pattern)
            except re.error as exc:
                return f"detail_page.url_pattern has invalid regex pattern: {exc}"

    if (candidate_spec.sitemap is None) != (current_spec.sitemap is None):
        return "sitemap tampered: cannot enable or disable sitemap crawling"
    if current_spec.sitemap is not None and candidate_spec.sitemap is not None:
        cur_sm = current_spec.sitemap
        cand_sm = candidate_spec.sitemap
        sitemap_checks = (
            (
                cand_sm.sitemap_url != cur_sm.sitemap_url,
                f"sitemap.sitemap_url tampered: {cand_sm.sitemap_url!r} "
                f"!= {cur_sm.sitemap_url!r}",
            ),
            (
                cand_sm.max_urls > cur_sm.max_urls,
                f"sitemap.max_urls increased: {cand_sm.max_urls} > {cur_sm.max_urls}",
            ),
            (
                cand_sm.max_index_depth > cur_sm.max_index_depth,
                f"sitemap.max_index_depth increased: {cand_sm.max_index_depth} "
                f"> {cur_sm.max_index_depth}",
            ),
            (
                cand_sm.max_child_sitemaps > cur_sm.max_child_sitemaps,
                f"sitemap.max_child_sitemaps increased: {cand_sm.max_child_sitemaps} "
                f"> {cur_sm.max_child_sitemaps}",
            ),
            (
                cand_sm.same_origin_only != cur_sm.same_origin_only,
                f"sitemap.same_origin_only tampered: {cand_sm.same_origin_only} "
                f"!= {cur_sm.same_origin_only}",
            ),
            (
                cand_sm.skip_known_urls != cur_sm.skip_known_urls,
                f"sitemap.skip_known_urls tampered: {cand_sm.skip_known_urls} "
                f"!= {cur_sm.skip_known_urls}",
            ),
            (
                cand_sm.use_lastmod_checkpoint != cur_sm.use_lastmod_checkpoint,
                f"sitemap.use_lastmod_checkpoint tampered: {cand_sm.use_lastmod_checkpoint} "
                f"!= {cur_sm.use_lastmod_checkpoint}",
            ),
            (
                cand_sm.url_pattern != cur_sm.url_pattern,
                f"sitemap.url_pattern tampered: {cand_sm.url_pattern!r} "
                f"!= {cur_sm.url_pattern!r}",
            ),
        )
        for violated, message in sitemap_checks:
            if violated:
                return message

    if (candidate_spec.load_more is None) != (current_spec.load_more is None):
        return "load_more tampered: cannot enable or disable load_more expansion"
    if current_spec.load_more is not None and candidate_spec.load_more is not None:
        cur_lm = current_spec.load_more
        cand_lm = candidate_spec.load_more
        load_more_checks = (
            (
                cand_lm.mode != cur_lm.mode,
                f"load_more.mode tampered: {cand_lm.mode!r} != {cur_lm.mode!r}",
            ),
            (
                cand_lm.max_steps > cur_lm.max_steps,
                f"load_more.max_steps increased: {cand_lm.max_steps} > {cur_lm.max_steps}",
            ),
            (
                cand_lm.wait_ms > cur_lm.wait_ms,
                f"load_more.wait_ms increased: {cand_lm.wait_ms} > {cur_lm.wait_ms}",
            ),
        )
        for violated, message in load_more_checks:
            if violated:
                return message

    if (
        candidate_spec.embedded_state is not None
        and candidate_spec.connector_type != ConnectorType.STATIC_HTML
    ):
        return "embedded_state is only permitted on static_html connectors"

    if candidate_spec.item_selector != current_spec.item_selector:
        item_hygiene = assess_selector_hygiene(candidate_spec.item_selector, role="item")
        if item_hygiene.is_fragile:
            return f"fragile item_selector ({', '.join(item_hygiene.reasons)})"

    if candidate_spec.detail_page is not None and (
        current_spec.detail_page is None
        or candidate_spec.detail_page.link_selector != current_spec.detail_page.link_selector
    ):
        dp_hygiene = assess_selector_hygiene(
            candidate_spec.detail_page.link_selector, role="detail_link"
        )
        if dp_hygiene.is_fragile:
            return f"fragile detail_page.link_selector ({', '.join(dp_hygiene.reasons)})"

    if (
        candidate_spec.pagination.next_selector is not None
        and candidate_spec.pagination.next_selector != current_spec.pagination.next_selector
    ):
        pag_hygiene = assess_selector_hygiene(
            candidate_spec.pagination.next_selector, role="pagination"
        )
        if pag_hygiene.is_fragile:
            return f"fragile pagination.next_selector ({', '.join(pag_hygiene.reasons)})"

    if (
        candidate_spec.load_more is not None
        and candidate_spec.load_more.button_selector is not None
        and (
            current_spec.load_more is None
            or candidate_spec.load_more.button_selector != current_spec.load_more.button_selector
        )
    ):
        lm_hygiene = assess_selector_hygiene(
            candidate_spec.load_more.button_selector, role="field"
        )
        if lm_hygiene.is_fragile:
            return f"fragile load_more.button_selector ({', '.join(lm_hygiene.reasons)})"

    if (
        "published_at" in current_spec.fields
        and "published_at" not in candidate_spec.fields
    ):
        return "field 'published_at' dropped from current_spec.fields"

    field_groups = (
        ("", candidate_spec.fields, current_spec.fields),
        ("extra_fields.", candidate_spec.extra_fields, current_spec.extra_fields),
    )
    for prefix, cand_fields, cur_fields in field_groups:
        for raw_name, field_sel in cand_fields.items():
            field_name = f"{prefix}{raw_name}"
            cur_field = cur_fields.get(raw_name)
            cur_exprs: tuple[str, ...] = cur_field.expr if cur_field is not None else ()
            if field_sel.expr != cur_exprs:
                added_exprs = [e for e in field_sel.expr if e not in cur_exprs]
                for expr in added_exprs:
                    f_hygiene = assess_selector_hygiene(expr, role="field")
                    if f_hygiene.is_fragile:
                        return (
                            f"fragile selector on {field_name!r} "
                            f"({', '.join(f_hygiene.reasons)})"
                        )
                has_clean_expr = any(
                    not assess_selector_hygiene(expr, role="field").is_fragile
                    for expr in field_sel.expr
                )
                if not has_clean_expr:
                    return (
                        f"fragile selector on {field_name!r}: "
                        "modified field must include at least one non-fragile selector"
                    )
            pattern = field_sel.pattern
            if pattern is None:
                continue
            if len(pattern) > _MAX_PATTERN_LENGTH:
                return f"field {field_name!r} pattern length exceeds {_MAX_PATTERN_LENGTH} chars"
            if _NESTED_QUANTIFIER_RE.search(pattern) is not None:
                return f"field {field_name!r} pattern contains nested quantifier (ReDoS risk)"
            try:
                re.compile(pattern)
            except re.error as exc:
                return f"field {field_name!r} has invalid regex pattern: {exc}"
    return None


def _is_truncated_structured_payload(batch: QuarantinedBatch, spec: SelectorConfig) -> bool:
    if not batch.raw_payload_truncated:
        return False
    if spec.engine in (ParserEngine.JSON_PATH, ParserEngine.XML_FEED):
        return True
    content_type = (batch.content_type or "").lower()
    return any(token in content_type for token in _STRUCTURED_TOKENS)


def _feedback_violation(attempt: int, rule_name: str, detail: str) -> ContractViolation:
    message = f"Attempt {attempt}: {detail}".strip()[:_MAX_FEEDBACK_CHARS]
    return ContractViolation(rule_name=rule_name, message=message, severity=AlertSeverity.WARNING)


def _format_rejected_selector_hint(candidate_spec: SelectorConfig) -> str:
    item_sel = sanitize_memory_token(candidate_spec.item_selector, max_len=100) or ""
    detail_sel = (
        sanitize_memory_token(candidate_spec.detail_page.link_selector, max_len=100)
        if candidate_spec.detail_page is not None
        else None
    )
    if detail_sel:
        return f"Rejected item_selector={item_sel!r}, detail_link_selector={detail_sel!r}"
    if item_sel:
        return f"Rejected item_selector={item_sel!r}"
    return "Rejected candidate selector"


def _build_anchor_samples(
    source_verification: SourceVerificationContext | None,
    *,
    limit: int = 3,
) -> tuple[str, ...]:
    if source_verification is None:
        return ()
    titles = source_verification.anchor_titles
    urls = source_verification.anchor_urls
    count = min(limit, max(len(titles), len(urls)))
    samples: list[str] = []
    for idx in range(count):
        parts: list[str] = []
        if idx < len(titles):
            clean_title = sanitize_memory_token(titles[idx], max_len=100)
            if clean_title:
                parts.append(f"title={clean_title!r}")
        if idx < len(urls):
            clean_url = sanitize_memory_token(urls[idx], max_len=120)
            if clean_url:
                parts.append(f"url={clean_url!r}")
        if parts:
            samples.append(" ".join(parts))
    return tuple(samples)


def _format_verification_feedback(
    candidate_spec: SelectorConfig,
    verify_res: CandidateVerificationResult,
    *,
    prefix_note: str = "",
) -> str:
    parts: list[str] = [_format_rejected_selector_hint(candidate_spec)]
    if verify_res.baseline_median is not None:
        parts.append(
            f"parsed_count={verify_res.parsed_count} "
            f"(baseline_median={verify_res.baseline_median:.1f})"
        )
    else:
        parts.append(f"parsed_count={verify_res.parsed_count}")

    non_zero_nulls = sorted(
        ((k, v) for k, v in verify_res.null_rates.items() if v > 0.0),
        key=lambda item: (-item[1], item[0]),
    )
    if non_zero_nulls:
        rates_str = ", ".join(f"{name}={rate:.2f}" for name, rate in non_zero_nulls[:6])
        parts.append(f"null_rates=[{rates_str}]")

    if verify_res.extracted_preview:
        parts.append("preview=" + " | ".join(verify_res.extracted_preview[:2]))

    if prefix_note:
        parts.append(prefix_note)

    details = "; ".join(verify_res.errors) or "Candidate verification failed"
    parts.append(f"errors={details}")
    return "; ".join(parts)


def _prepare_llm_skeleton(
    batch: QuarantinedBatch,
    doc: RawDocument,
    current_spec: SelectorConfig,
) -> str:
    source_text = batch.raw_payload if batch.raw_payload else (batch.dom_snippet or doc.body)
    ctype = (batch.content_type or doc.content_type or "").lower()
    stripped = source_text.lstrip()
    is_json = (
        "json" in ctype
        or current_spec.engine == ParserEngine.JSON_PATH
        or stripped.startswith(("{", "["))
    )
    if is_json:
        return build_llm_json_skeleton(source_text, max_bytes=MAX_DOM_SNIPPET_BYTES)
    if "html" in ctype or stripped.lower().startswith(
        ("<!doctype", "<html", "<head", "<body", "<main", "<article", "<div", "<section")
    ):
        return build_llm_dom_skeleton(source_text, max_bytes=MAX_DOM_SNIPPET_BYTES)
    return truncate_utf8(source_text, MAX_DOM_SNIPPET_BYTES)[0]


def _build_report(
    batch: QuarantinedBatch,
    attempt: int,
    prior_feedback: Sequence[ContractViolation],
    dom_snippet: str,
    *,
    anchor_samples: Sequence[str] = (),
    extracted_preview: Sequence[str] = (),
    null_rates: dict[str, float] | None = None,
) -> FailureReport:
    violations = (*batch.violations, *prior_feedback) or (
        ContractViolation(rule_name="quarantined_batch", message="Batch quarantined for repair"),
    )
    return FailureReport(
        source_id=batch.source_id,
        run_id=batch.run_id,
        selector_version=batch.selector_version,
        attempt_number=attempt,
        violations=violations,
        source_url=batch.source_url,
        content_type=batch.content_type,
        dom_snippet=dom_snippet,
        error_summary="; ".join(v.message for v in violations)[:500],
        anchor_samples=tuple(anchor_samples),
        extracted_preview=tuple(extracted_preview),
        null_rates=dict(null_rates) if null_rates else {},
    )


def _has_interstitial_block(batch: QuarantinedBatch) -> bool:
    return any(
        violation.rule_name == "interstitial_block"
        or is_interstitial_violation(violation.message)
        for violation in batch.violations
    )


def _can_auto_activate(
    *,
    fixture_cases: Sequence[FixtureCaseSpec],
    source_verification: SourceVerificationContext | None,
    quarantine_passed: bool,
    second_gate_passed: bool,
) -> bool:
    if not quarantine_passed:
        return False
    if fixture_cases:
        return second_gate_passed
    return (
        source_verification is not None
        and source_verification.allow_activation_without_connector_fixtures
        and second_gate_passed
    )


class SelfHealingEngine:
    """Bounded on-demand self-healing coordinator (memory -> structural -> <=3 LLM tries)."""

    def __init__(
        self,
        *,
        selector_repo: SelectorRepository,
        quarantine_repo: QuarantineRepository,
        memory_replayer: SelectorMemoryReplayer,
        spec_loader: Callable[[str], SelectorConfig],
        validator: ContractValidator,
        fixture_runner: GoldenFixtureRunner,
        repairer: SelectorRepairer | None = None,
        structural_synthesizer: StructuralSelectorSynthesizer | None = None,
        max_attempts: int = 3,
        clock: Callable[[], datetime] | None = None,
        memory_store: SiteMemoryStore | None = None,
        sleep_fn: Callable[[float], None] | None = None,
    ) -> None:
        if not (1 <= max_attempts <= 3):
            raise ValueError("max_attempts must be between 1 and 3")
        self._selector_repo = selector_repo
        self._quarantine_repo = quarantine_repo
        self._memory_replayer = memory_replayer
        self._spec_loader = spec_loader
        self._validator = validator
        self._fixture_runner = fixture_runner
        self._repairer = repairer
        self._structural_synthesizer = structural_synthesizer
        self._max_attempts = max_attempts
        self._clock: Callable[[], datetime] = clock or (lambda: datetime.now(UTC))
        self._memory_store = memory_store
        self._sleep_fn: Callable[[float], None] = sleep_fn or time.sleep

    def heal_batch(
        self,
        *,
        batch: QuarantinedBatch,
        parser: Parser,
        source: SourceConfig,
        current_spec: SelectorConfig,
        current_spec_yaml: str,
        contract: DataContract,
        fixture_cases: Sequence[FixtureCaseSpec] = (),
        source_verification: SourceVerificationContext | None = None,
        cancel_token: CancellationToken | None = None,
    ) -> HealOutcome:
        """Run interstitial gate, $0 memory replay, $0 structural healer, then bounded LLM."""
        if cancel_token is not None:
            cancel_token.raise_if_cancelled()
        if batch.source_id != source.source_id:
            raise ValueError(
                f"Batch source_id {batch.source_id!r} != source.source_id {source.source_id!r}"
            )
        if batch.status != QuarantineStatus.PENDING_REVIEW:
            return HealOutcome(
                status="skipped", errors=(f"invalid_batch_status:{batch.status.value}",)
            )
        if _has_interstitial_block(batch):
            return HealOutcome(
                status="skipped_interstitial",
                errors=("interstitial_soft_block_detected",),
            )
        doc = build_quarantine_document(batch)
        if doc is None:
            return HealOutcome(
                status="skipped", errors=("missing_or_invalid_payload_or_source_url",)
            )
        if _is_truncated_structured_payload(batch, current_spec):
            return HealOutcome(status="skipped", errors=("truncated_structured_payload",))

        effective_contract = resolve_effective_contract(
            contract,
            source=source,
            selector_config=current_spec,
        )
        current_spec_hash = compute_spec_hash(current_spec_yaml)
        memory_hit = self._memory_replayer.find_working_historical(
            batch=batch, current_spec_hash=current_spec_hash, parser=parser,
            source=source, contract=effective_contract, fixture_cases=fixture_cases,
            source_verification=source_verification,
        )
        if memory_hit is not None:
            record, activated_spec = memory_hit
            verified_at = self._clock()
            reactivated = record.model_copy(
                update={
                    "created_by": SelectorOrigin.SELF_HEAL_MEMORY,
                    "is_active": True,
                    "verified_at": verified_at,
                }
            )
            saved = self._selector_repo.save_version(reactivated, activate=True)
            self._quarantine_repo.mark_resolved(batch.batch_id, QuarantineStatus.HEALED)
            self._record_memory_facts(
                batch.source_url or source.base_url,
                requires_js=None,
                verified_preset=source.preset.value,
                verified_item_selector=activated_spec.item_selector,
                verified_detail_link_selector=(
                    activated_spec.detail_page.link_selector
                    if activated_spec.detail_page is not None
                    else None
                ),
                verified_pagination_mode=activated_spec.pagination.mode.value,
                verified_extra_fields=tuple(sorted(activated_spec.extra_fields.keys())),
                last_verified_at=verified_at,
                last_status="healed_from_memory",
            )
            return HealOutcome(status="healed_from_memory", activated_record=saved)

        structural_outcome, structural_draft = self._try_structural_synthesis(
            batch=batch,
            doc=doc,
            parser=parser,
            source=source,
            current_spec=current_spec,
            current_spec_hash=current_spec_hash,
            contract=effective_contract,
            fixture_cases=fixture_cases,
            source_verification=source_verification,
            cancel_token=cancel_token,
        )
        if structural_outcome is not None:
            return structural_outcome

        if self._repairer is None:
            if structural_draft is not None:
                draft_spec, draft_yaml, draft_errors = structural_draft
                draft = SelectorVersionRecord.from_spec(
                    source_id=source.source_id,
                    spec=draft_spec,
                    spec_yaml=draft_yaml,
                    created_by=SelectorOrigin.SELF_HEAL_STRUCTURAL,
                    is_active=False,
                    verified_at=None,
                )
                saved_draft = self._selector_repo.save_version(draft, activate=False)
                return HealOutcome(
                    status="needs_human_review",
                    draft_record=saved_draft,
                    errors=draft_errors,
                )
            return HealOutcome(status="unhealed", errors=("memory_miss_no_repairer_configured",))

        return self._run_llm_repair_loop(
            batch=batch, doc=doc, parser=parser, source=source, current_spec=current_spec,
            current_spec_hash=current_spec_hash, contract=effective_contract,
            fixture_cases=fixture_cases,
            source_verification=source_verification, cancel_token=cancel_token,
        )

    def _try_structural_synthesis(
        self,
        *,
        batch: QuarantinedBatch,
        doc: RawDocument,
        parser: Parser,
        source: SourceConfig,
        current_spec: SelectorConfig,
        current_spec_hash: str,
        contract: DataContract,
        fixture_cases: Sequence[FixtureCaseSpec],
        source_verification: SourceVerificationContext | None,
        cancel_token: CancellationToken | None,
    ) -> tuple[HealOutcome | None, tuple[SelectorConfig, str, tuple[str, ...]] | None]:
        if self._structural_synthesizer is None:
            return None, None
        if cancel_token is not None:
            cancel_token.raise_if_cancelled()

        anchor_titles = source_verification.anchor_titles if source_verification else ()
        anchor_urls = source_verification.anchor_urls if source_verification else ()
        try:
            candidates = self._structural_synthesizer.synthesize(
                batch=batch,
                source=source,
                current_spec=current_spec,
                anchor_titles=anchor_titles,
                anchor_urls=anchor_urls,
            )
        except Exception as exc:
            _LOGGER.warning("Structural synthesizer failed for %s: %s", source.source_id, exc)
            return None, None

        best_draft: tuple[SelectorConfig, str, tuple[str, ...]] | None = None
        for candidate in candidates:
            if cancel_token is not None:
                cancel_token.raise_if_cancelled()
            try:
                candidate_spec = self._spec_loader(candidate.spec_yaml)
            except Exception:
                continue
            if (
                compute_spec_hash(candidate.spec_yaml) == current_spec_hash
                or candidate_spec == current_spec
            ):
                continue
            if validate_repair_boundaries(current_spec, candidate_spec) is not None:
                continue

            q_ok, second_ok, verify_errors = verify_candidate_spec(
                candidate_spec=candidate_spec,
                doc=doc,
                parser=parser,
                source=source,
                contract=contract,
                validator=self._validator,
                fixture_runner=self._fixture_runner,
                fixture_cases=fixture_cases,
                source_verification=source_verification,
            )
            if _can_auto_activate(
                fixture_cases=fixture_cases,
                source_verification=source_verification,
                quarantine_passed=q_ok,
                second_gate_passed=second_ok,
            ):
                verified_at = self._clock()
                rec = SelectorVersionRecord.from_spec(
                    source_id=source.source_id,
                    spec=candidate_spec,
                    spec_yaml=candidate.spec_yaml,
                    created_by=SelectorOrigin.SELF_HEAL_STRUCTURAL,
                    is_active=True,
                    verified_at=verified_at,
                )
                saved = self._selector_repo.save_version(rec, activate=True)
                self._quarantine_repo.mark_resolved(batch.batch_id, QuarantineStatus.HEALED)
                self._record_memory_facts(
                    batch.source_url or source.base_url,
                    requires_js=None,
                    verified_preset=source.preset.value,
                    verified_item_selector=candidate_spec.item_selector,
                    verified_detail_link_selector=(
                        candidate_spec.detail_page.link_selector
                        if candidate_spec.detail_page is not None
                        else None
                    ),
                    verified_pagination_mode=candidate_spec.pagination.mode.value,
                    verified_extra_fields=tuple(sorted(candidate_spec.extra_fields.keys())),
                    last_verified_at=verified_at,
                    last_status="healed_by_structural",
                )
                return HealOutcome(status="healed_by_structural", activated_record=saved), None

            if q_ok and best_draft is None:
                best_draft = (candidate_spec, candidate.spec_yaml, verify_errors)

        return None, best_draft

    def _run_llm_repair_loop(
        self,
        *,
        batch: QuarantinedBatch,
        doc: RawDocument,
        parser: Parser,
        source: SourceConfig,
        current_spec: SelectorConfig,
        current_spec_hash: str,
        contract: DataContract,
        fixture_cases: Sequence[FixtureCaseSpec],
        source_verification: SourceVerificationContext | None = None,
        cancel_token: CancellationToken | None = None,
    ) -> HealOutcome:
        assert self._repairer is not None
        extraction_schema = resolve_extraction_schema(source)
        site_playbook = self._load_playbook_text(batch.source_url or source.base_url)
        anchor_samples = _build_anchor_samples(source_verification)
        prior_feedback: list[ContractViolation] = []
        last_null_rates: dict[str, float] = {}
        last_extracted_preview: tuple[str, ...] = ()
        best_draft: tuple[int, SelectorConfig, str, tuple[str, ...]] | None = None
        seen_candidate_hashes: set[str] = {current_spec_hash}
        seen_candidate_specs: list[SelectorConfig] = [current_spec]
        last_errors: tuple[str, ...] = ()
        last_diagnostic: LlmDiagnostic | None = None
        attempts_run = 0
        dom_snippet = _prepare_llm_skeleton(batch, doc, current_spec)
        allow_source_verification = (
            source_verification is not None
            and source_verification.allow_activation_without_connector_fixtures
        )

        for attempt in range(1, self._max_attempts + 1):
            if cancel_token is not None:
                cancel_token.raise_if_cancelled()
            attempts_run = attempt
            report = _build_report(
                batch,
                attempt,
                prior_feedback,
                dom_snippet,
                anchor_samples=anchor_samples,
                extracted_preview=last_extracted_preview,
                null_rates=last_null_rates,
            )
            try:
                candidate_spec, proposed_yaml, reject = self._request_and_check_proposal(
                    report,
                    current_spec,
                    current_spec_hash,
                    extraction_schema=extraction_schema,
                    site_playbook=site_playbook,
                    prior_hashes=seen_candidate_hashes,
                    prior_specs=seen_candidate_specs,
                )
            except LlmPermanentError as exc:
                diag = LlmDiagnostic(
                    category=exc.category,
                    action_hint=exc.action_hint,
                    status_code=exc.status_code,
                    permanent=True,
                )
                return HealOutcome(
                    status="unhealed",
                    attempts_used=attempt,
                    errors=(exc.action_hint,),
                    diagnostic=diag,
                )
            except LlmTransientError as exc:
                last_diagnostic = LlmDiagnostic(
                    category=exc.category,
                    action_hint=exc.action_hint,
                    status_code=exc.status_code,
                    permanent=False,
                )
                last_errors = (exc.action_hint,)
                prior_feedback.append(
                    _feedback_violation(attempt, f"llm_{exc.category.value}", exc.action_hint)
                )
                if attempt < self._max_attempts:
                    delay = (
                        max(0.5, min(30.0, float(exc.retry_after_seconds)))
                        if exc.retry_after_seconds is not None
                        else _TRANSIENT_BACKOFF_SCHEDULE[
                            min(attempt - 1, len(_TRANSIENT_BACKOFF_SCHEDULE) - 1)
                        ]
                    )
                    _sleep_with_cancel(
                        delay,
                        cancel_token=cancel_token,
                        sleep_fn=self._sleep_fn,
                    )
                continue

            if reject is not None:
                rule_name, err = reject
                last_errors = (err,)
                prior_feedback.append(_feedback_violation(attempt, rule_name, err))
                continue
            assert candidate_spec is not None and proposed_yaml is not None
            seen_candidate_hashes.add(compute_spec_hash(proposed_yaml))
            seen_candidate_specs.append(candidate_spec)

            verify_res = verify_candidate_spec_detailed(
                candidate_spec=candidate_spec, doc=doc, parser=parser, source=source,
                contract=contract, validator=self._validator,
                fixture_runner=self._fixture_runner, fixture_cases=fixture_cases,
                source_verification=source_verification,
            )
            q_ok = verify_res.quarantine_passed
            f_ok = verify_res.second_gate_passed
            contract_ok = verify_res.contract_passed
            anchor_ok = verify_res.anchor_passed
            verify_errors = verify_res.errors
            last_errors = verify_errors
            last_null_rates = {
                k: v
                for k, v in sorted(
                    verify_res.null_rates.items(),
                    key=lambda item: (-item[1], item[0]),
                )
                if v > 0.0
            }
            last_extracted_preview = verify_res.extracted_preview
            if _can_auto_activate(
                fixture_cases=fixture_cases,
                source_verification=source_verification,
                quarantine_passed=q_ok,
                second_gate_passed=f_ok,
            ):
                verified_at = self._clock()
                rec = SelectorVersionRecord.from_spec(
                    source_id=source.source_id, spec=candidate_spec, spec_yaml=proposed_yaml,
                    created_by=SelectorOrigin.SELF_HEAL_LLM, is_active=True,
                    verified_at=verified_at,
                )
                saved = self._selector_repo.save_version(rec, activate=True)
                self._quarantine_repo.mark_resolved(batch.batch_id, QuarantineStatus.HEALED)
                self._record_memory_facts(
                    batch.source_url or source.base_url,
                    requires_js=None,
                    verified_preset=source.preset.value,
                    verified_item_selector=candidate_spec.item_selector,
                    verified_detail_link_selector=(
                        candidate_spec.detail_page.link_selector
                        if candidate_spec.detail_page is not None
                        else None
                    ),
                    verified_pagination_mode=candidate_spec.pagination.mode.value,
                    verified_extra_fields=tuple(sorted(candidate_spec.extra_fields.keys())),
                    last_verified_at=verified_at,
                    last_status="healed_by_llm",
                )
                return HealOutcome(
                    status="healed_by_llm", activated_record=saved, attempts_used=attempt
                )

            if contract_ok:
                if best_draft is None or len(verify_errors) < best_draft[0]:
                    best_draft = (len(verify_errors), candidate_spec, proposed_yaml, verify_errors)
                if not fixture_cases and not allow_source_verification:
                    break
                if not anchor_ok:
                    msg = _format_verification_feedback(candidate_spec, verify_res)
                    prior_feedback.append(
                        _feedback_violation(attempt, "anchor_sanity_failed", msg)
                    )
                    continue
                msg = _format_verification_feedback(
                    candidate_spec,
                    verify_res,
                    prefix_note=(
                        "legacy golden fixtures failed — keep previous selectors "
                        "alongside new ones (CSS comma union or field expr fallbacks)"
                    ),
                )
                prior_feedback.append(_feedback_violation(attempt, "golden_fixture_failed", msg))
                continue

            msg = _format_verification_feedback(candidate_spec, verify_res)
            prior_feedback.append(_feedback_violation(attempt, "quarantine_contract_failed", msg))

        if best_draft is not None:
            _, draft_spec, draft_yaml, draft_errors = best_draft
            draft = SelectorVersionRecord.from_spec(
                source_id=source.source_id, spec=draft_spec, spec_yaml=draft_yaml,
                created_by=SelectorOrigin.SELF_HEAL_LLM, is_active=False, verified_at=None,
            )
            saved_draft = self._selector_repo.save_version(draft, activate=False)
            return HealOutcome(
                status="needs_human_review", draft_record=saved_draft,
                attempts_used=attempts_run, errors=draft_errors,
            )
        return HealOutcome(
            status="unhealed",
            attempts_used=attempts_run,
            errors=last_errors,
            diagnostic=last_diagnostic,
        )

    def _request_and_check_proposal(
        self,
        report: FailureReport,
        current_spec: SelectorConfig,
        current_spec_hash: str,
        *,
        extraction_schema: ExtractionSchema | None = None,
        site_playbook: str | None = None,
        prior_hashes: set[str] | None = None,
        prior_specs: Sequence[SelectorConfig] = (),
    ) -> tuple[SelectorConfig | None, str | None, tuple[str, str] | None]:
        assert self._repairer is not None
        proposal = self._repairer.propose_repair(
            report,
            current_spec,
            extraction_schema=extraction_schema,
            site_playbook=site_playbook,
        )
        if proposal is None:
            return None, None, ("repairer_no_proposal", "Repairer returned no proposal")
        try:
            candidate_spec = self._spec_loader(proposal.proposed_yaml)
        except Exception as exc:
            return None, None, ("invalid_proposed_yaml", f"Invalid proposed selector YAML: {exc}")
        candidate_hash = compute_spec_hash(proposal.proposed_yaml)
        if candidate_hash == current_spec_hash or candidate_spec == current_spec:
            return None, None, ("noop_proposal", "Proposal is identical to current broken selector")
        if (prior_hashes is not None and candidate_hash in prior_hashes) or any(
            candidate_spec == prior for prior in prior_specs
        ):
            return (
                None,
                None,
                (
                    "duplicate_proposal",
                    "Proposal repeats an already-rejected candidate from an earlier attempt; "
                    "try a different selector",
                ),
            )
        boundary_err = validate_repair_boundaries(current_spec, candidate_spec)
        if boundary_err is not None:
            return None, None, ("boundary_violation", boundary_err)
        return candidate_spec, proposal.proposed_yaml, None

    def _load_playbook_text(self, url: str | None) -> str | None:
        if self._memory_store is None or not url:
            return None
        domain = normalize_domain_key(url)
        if domain is None:
            return None
        try:
            playbook = self._memory_store.load(domain)
        except Exception as exc:
            _LOGGER.warning("Failed to load site memory for %s: %s", domain, exc)
            return None
        return format_playbook_for_llm(playbook) if playbook is not None else None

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
