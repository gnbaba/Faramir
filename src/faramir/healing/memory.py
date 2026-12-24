from __future__ import annotations

from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Literal

from faramir.domain.contracts import DataContract, VolumeBaseline
from faramir.domain.enums import SelectorOrigin
from faramir.domain.field_coercion import coerce_extracted_field
from faramir.domain.healing import QuarantinedBatch, SourceVerificationContext
from faramir.domain.memory import sanitize_memory_token
from faramir.domain.models import RawDocument, RawMention, SourceConfig, validate_http_url
from faramir.domain.schemas import ExtractionFieldType, resolve_extraction_schema
from faramir.domain.selector_hygiene import assess_selector_hygiene
from faramir.domain.selectors import SelectorConfig, SelectorVersionRecord
from faramir.harness.fixture_runner import GoldenFixtureRunner
from faramir.ports.connectors import Parser
from faramir.ports.quality import ContractValidator
from faramir.ports.repositories import SelectorRepository

_TRUSTED_ORIGINS = frozenset({SelectorOrigin.GIT_SEED, SelectorOrigin.HUMAN})
_VALID_CRAWL_STAGES: frozenset[str] = frozenset({"single", "detail", "listing_no_links"})


@dataclass(frozen=True, slots=True)
class FixtureCaseSpec:
    """Reference to a frozen golden fixture input and expected manifest pair."""

    name: str
    input_path: Path
    expected_path: Path


@dataclass(frozen=True, slots=True)
class CandidateVerificationResult:
    """Detailed verification outcome for multi-pass LLM repair feedback."""

    quarantine_passed: bool
    second_gate_passed: bool
    errors: tuple[str, ...]
    contract_passed: bool = False
    anchor_passed: bool = True
    parsed_count: int = 0
    baseline_median: float | None = None
    null_rates: dict[str, float] = field(default_factory=dict)
    extracted_preview: tuple[str, ...] = ()


def _format_preview_value(value: Any, *, max_len: int = 80) -> str | None:
    if value is None:
        return None
    if isinstance(value, (list, tuple)):
        rendered = ", ".join(str(item) for item in value[:3])
    else:
        rendered = str(value)
    return sanitize_memory_token(rendered, max_len=max_len)


def _build_extracted_preview(parsed: Sequence[RawMention], *, limit: int = 2) -> tuple[str, ...]:
    previews: list[str] = []
    for idx, item in enumerate(parsed[:limit], start=1):
        parts: list[str] = []
        title = _format_preview_value(item.title)
        url = _format_preview_value(item.canonical_url)
        if title is not None:
            parts.append(f"title={title!r}")
        if url is not None:
            parts.append(f"url={url!r}")
        extra_bits: list[str] = []
        for k, v in list(item.extra_fields.items())[:4]:
            formatted = _format_preview_value(v)
            if formatted is not None:
                extra_bits.append(f"{k}={formatted!r}")
        if extra_bits:
            parts.append(f"extra={{{', '.join(extra_bits)}}}")
        if not parts:
            parts.append("empty")
        previews.append(f"[{idx}] " + " ".join(parts))
    return tuple(previews)


def _coerce_crawl_stage(raw_stage: str) -> Literal["single", "detail", "listing_no_links"]:
    if raw_stage == "detail":
        return "detail"
    if raw_stage == "listing_no_links":
        return "listing_no_links"
    return "single"


def build_quarantine_document(batch: QuarantinedBatch) -> RawDocument | None:
    """Convert a quarantined batch payload into a RawDocument, or None if unusable."""
    if batch.raw_payload is None or not batch.raw_payload.strip() or batch.source_url is None:
        return None
    try:
        valid_url = validate_http_url(batch.source_url)
    except ValueError:
        return None
    return RawDocument(
        url=valid_url,
        status_code=200,
        content_type=batch.content_type or "text/html",
        body=batch.raw_payload,
        fetched_at=batch.created_at,
        crawl_stage=_coerce_crawl_stage(batch.crawl_stage),
        rendered_by_browser=batch.rendered_by_browser,
    )


def _verify_pagination_subselector(
    *,
    candidate_spec: SelectorConfig,
    doc: RawDocument,
    parser: Parser,
    source: SourceConfig,
) -> tuple[bool, list[str]]:
    next_selector = candidate_spec.pagination.next_selector
    if next_selector is None:
        return True, []
    hygiene = assess_selector_hygiene(next_selector, role="pagination")
    if hygiene.is_fragile:
        return False, [
            f"quarantine: fragile pagination.next_selector ({', '.join(hygiene.reasons)})"
        ]
    extract_next = getattr(parser, "extract_next_page_url", None)
    if callable(extract_next):
        try:
            extract_next(doc, source, candidate_spec)
        except Exception as exc:
            return False, [f"quarantine: pagination.next_selector syntax error: {exc}"]
    return True, []


def _verify_listing_detail_links(
    *,
    candidate_spec: SelectorConfig,
    doc: RawDocument,
    parser: Parser,
    source: SourceConfig,
) -> tuple[bool, list[str]]:
    detail_page = candidate_spec.detail_page
    if detail_page is None:
        return False, ["quarantine: listing_no_links batch requires detail_page configuration"]
    hygiene = assess_selector_hygiene(detail_page.link_selector, role="detail_link")
    if hygiene.is_fragile:
        return False, [
            f"quarantine: fragile detail_page.link_selector ({', '.join(hygiene.reasons)})"
        ]
    extract_details = getattr(parser, "extract_detail_urls", None)
    if not callable(extract_details):
        return False, ["quarantine: parser does not support detail URL extraction"]
    try:
        raw_urls = tuple(extract_details(doc, source, candidate_spec))
    except Exception as exc:
        return False, [f"quarantine: detail_page.link_selector failed: {exc}"]
    valid_urls: list[str] = []
    for raw_url in raw_urls:
        if not isinstance(raw_url, str):
            continue
        try:
            valid_urls.append(validate_http_url(raw_url))
        except ValueError:
            continue
    if not valid_urls:
        return False, ["quarantine: detail_page.link_selector extracted 0 valid detail URLs"]
    return True, []


def _extract_mention_field(mention: RawMention, field_name: str) -> Any:
    if field_name in mention.extra_fields:
        return mention.extra_fields[field_name]
    return getattr(mention, field_name, None)


def _is_parseable_numeric_value(value: Any, field_name: str) -> bool:
    if value is None or isinstance(value, bool):
        return False
    if field_name == "price" or "price" in field_name:
        return coerce_extracted_field(value, ExtractionFieldType.PRICE) is not None
    return (
        coerce_extracted_field(value, ExtractionFieldType.NUMBER) is not None
        or coerce_extracted_field(value, ExtractionFieldType.PRICE) is not None
    )


def _verify_anchor_sanity(
    *,
    parsed: Sequence[RawMention],
    candidate_spec: SelectorConfig,
    doc: RawDocument,
    source_verification: SourceVerificationContext,
) -> tuple[bool, list[str]]:
    if not parsed:
        return False, ["anchor: zero extracted items"]

    errors: list[str] = []
    non_null_urls: list[str] = []
    for item in parsed:
        if item.canonical_url is None:
            continue
        try:
            non_null_urls.append(validate_http_url(item.canonical_url))
        except ValueError:
            errors.append(f"anchor: invalid canonical_url scheme/format: {item.canonical_url!r}")
            break

    if (
        not errors
        and len(non_null_urls) >= 2
        and len(set(non_null_urls)) == 1
        and candidate_spec.detail_page is None
        and doc.crawl_stage != "detail"
    ):
        errors.append("anchor: extracted URLs collapsed to a single duplicate URL")

    for field_name in source_verification.anchor_numeric_fields:
        valid_count = sum(
            1
            for item in parsed
            if _is_parseable_numeric_value(_extract_mention_field(item, field_name), field_name)
        )
        needed = 1 if len(parsed) == 1 else (len(parsed) // 2) + 1
        if valid_count < needed:
            errors.append(
                f"anchor: numeric field {field_name!r} parseable on only "
                f"{valid_count}/{len(parsed)} items"
            )

    return not errors, errors


def verify_candidate_spec_detailed(
    *,
    candidate_spec: SelectorConfig,
    doc: RawDocument,
    parser: Parser,
    source: SourceConfig,
    contract: DataContract,
    validator: ContractValidator,
    fixture_runner: GoldenFixtureRunner,
    fixture_cases: Sequence[FixtureCaseSpec],
    source_verification: SourceVerificationContext | None = None,
) -> CandidateVerificationResult:
    """Verify candidate_spec and return rich diagnostics for multi-pass LLM feedback."""
    errors: list[str] = []
    pag_ok, pag_errors = _verify_pagination_subselector(
        candidate_spec=candidate_spec,
        doc=doc,
        parser=parser,
        source=source,
    )
    errors.extend(pag_errors)

    is_listing_detail_stage = (
        doc.crawl_stage == "listing_no_links" and candidate_spec.detail_page is not None
    )
    contract_passed = False
    anchor_ok = True
    parsed_count = 0
    baseline_median: float | None = None
    null_rates: dict[str, float] = {}
    extracted_preview: tuple[str, ...] = ()

    if is_listing_detail_stage:
        links_ok, link_errors = _verify_listing_detail_links(
            candidate_spec=candidate_spec,
            doc=doc,
            parser=parser,
            source=source,
        )
        errors.extend(link_errors)
        contract_passed = links_ok and pag_ok
        quarantine_passed = contract_passed
    else:
        parsed = tuple(parser.parse(doc, source, candidate_spec))
        parsed_count = len(parsed)
        extracted_preview = _build_extracted_preview(parsed)
        baseline = (
            source_verification.volume_baseline
            if source_verification is not None
            else VolumeBaseline(
                source_id=source.source_id,
                window_days=contract.volume_rule.window_days,
                run_count=0,
                median_items=0.0,
            )
        )
        if baseline.run_count > 0:
            baseline_median = baseline.median_items
        report = validator.validate(
            parsed,
            contract,
            baseline,
            extraction_schema=resolve_extraction_schema(source),
        )
        null_rates = dict(report.null_rates)
        contract_passed = report.passed and pag_ok
        quarantine_passed = contract_passed
        errors.extend(f"quarantine: {violation.message}" for violation in report.violations)

        if contract_passed and source_verification is not None:
            anchor_ok, anchor_errors = _verify_anchor_sanity(
                parsed=parsed,
                candidate_spec=candidate_spec,
                doc=doc,
                source_verification=source_verification,
            )
            errors.extend(anchor_errors)
            if not anchor_ok:
                quarantine_passed = False

    if fixture_cases:
        results = tuple(
            fixture_runner.verify_case(
                name=case.name,
                input_path=case.input_path,
                expected_path=case.expected_path,
                parser=parser,
                source=source,
                selector_config=candidate_spec,
                contract=contract,
            )
            for case in fixture_cases
        )
        fixtures_passed = all(result.passed for result in results)
        for result in results:
            if result.passed:
                continue
            if result.errors:
                errors.extend(f"fixture[{result.name}]: {err}" for err in result.errors)
            else:
                errors.append(f"fixture[{result.name}]: verification failed")
        return CandidateVerificationResult(
            quarantine_passed=quarantine_passed,
            second_gate_passed=fixtures_passed,
            errors=tuple(errors),
            contract_passed=contract_passed,
            anchor_passed=anchor_ok,
            parsed_count=parsed_count,
            baseline_median=baseline_median,
            null_rates=null_rates,
            extracted_preview=extracted_preview,
        )

    if (
        source_verification is not None
        and source_verification.allow_activation_without_connector_fixtures
    ):
        return CandidateVerificationResult(
            quarantine_passed=quarantine_passed,
            second_gate_passed=quarantine_passed and anchor_ok,
            errors=tuple(errors),
            contract_passed=contract_passed,
            anchor_passed=anchor_ok,
            parsed_count=parsed_count,
            baseline_median=baseline_median,
            null_rates=null_rates,
            extracted_preview=extracted_preview,
        )

    errors.append("no_golden_fixtures_configured")
    return CandidateVerificationResult(
        quarantine_passed=quarantine_passed,
        second_gate_passed=False,
        errors=tuple(errors),
        contract_passed=contract_passed,
        anchor_passed=anchor_ok,
        parsed_count=parsed_count,
        baseline_median=baseline_median,
        null_rates=null_rates,
        extracted_preview=extracted_preview,
    )


def verify_candidate_spec(
    *,
    candidate_spec: SelectorConfig,
    doc: RawDocument,
    parser: Parser,
    source: SourceConfig,
    contract: DataContract,
    validator: ContractValidator,
    fixture_runner: GoldenFixtureRunner,
    fixture_cases: Sequence[FixtureCaseSpec],
    source_verification: SourceVerificationContext | None = None,
) -> tuple[bool, bool, tuple[str, ...]]:
    """Verify candidate_spec against quarantined payload, sub-selectors, anchors, and fixtures."""
    detailed = verify_candidate_spec_detailed(
        candidate_spec=candidate_spec,
        doc=doc,
        parser=parser,
        source=source,
        contract=contract,
        validator=validator,
        fixture_runner=fixture_runner,
        fixture_cases=fixture_cases,
        source_verification=source_verification,
    )
    return detailed.quarantine_passed, detailed.second_gate_passed, detailed.errors


class SelectorMemoryReplayer:
    """Replays historical selector versions for $0 A/B layout flip recovery."""

    def __init__(
        self,
        *,
        selector_repo: SelectorRepository,
        spec_loader: Callable[[str], SelectorConfig],
        validator: ContractValidator,
        fixture_runner: GoldenFixtureRunner,
        history_limit: int = 10,
    ) -> None:
        if history_limit < 1:
            raise ValueError("history_limit must be >= 1")
        self._selector_repo = selector_repo
        self._spec_loader = spec_loader
        self._validator = validator
        self._fixture_runner = fixture_runner
        self._history_limit = history_limit

    def find_working_historical(
        self,
        *,
        batch: QuarantinedBatch,
        current_spec_hash: str | None,
        parser: Parser,
        source: SourceConfig,
        contract: DataContract,
        fixture_cases: Sequence[FixtureCaseSpec] = (),
        source_verification: SourceVerificationContext | None = None,
    ) -> tuple[SelectorVersionRecord, SelectorConfig] | None:
        """Return the first historical selector that passes verification, or None."""
        doc = build_quarantine_document(batch)
        if doc is None:
            return None

        history = self._selector_repo.list_history(batch.source_id, limit=self._history_limit)
        for record in history:
            if record.is_active:
                continue
            if current_spec_hash is not None and record.spec_hash == current_spec_hash:
                continue
            if not fixture_cases and not _is_trusted_historical(record):
                continue
            try:
                candidate_spec = self._spec_loader(record.spec_yaml)
            except Exception:
                continue
            quarantine_passed, fixtures_passed, _ = verify_candidate_spec(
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
            if fixture_cases and quarantine_passed and fixtures_passed:
                return record, candidate_spec
            if not fixture_cases and quarantine_passed:
                return record, candidate_spec
        return None


def _is_trusted_historical(record: SelectorVersionRecord) -> bool:
    return record.verified_at is not None or record.created_by in _TRUSTED_ORIGINS
