from __future__ import annotations

from collections.abc import Callable, Sequence
from dataclasses import dataclass
from pathlib import Path

from faramir.domain.contracts import DataContract, VolumeBaseline
from faramir.domain.enums import SelectorOrigin
from faramir.domain.healing import QuarantinedBatch
from faramir.domain.models import RawDocument, SourceConfig, validate_http_url
from faramir.domain.schemas import resolve_extraction_schema
from faramir.domain.selectors import SelectorConfig, SelectorVersionRecord
from faramir.harness.fixture_runner import GoldenFixtureRunner
from faramir.ports.connectors import Parser
from faramir.ports.quality import ContractValidator
from faramir.ports.repositories import SelectorRepository

_TRUSTED_ORIGINS = frozenset({SelectorOrigin.GIT_SEED, SelectorOrigin.HUMAN})


@dataclass(frozen=True, slots=True)
class FixtureCaseSpec:
    """Reference to a frozen golden fixture input and expected manifest pair."""

    name: str
    input_path: Path
    expected_path: Path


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
) -> tuple[bool, bool, tuple[str, ...]]:
    """Verify candidate_spec against both the quarantined payload and golden fixtures."""
    parsed = tuple(parser.parse(doc, source, candidate_spec))
    baseline = VolumeBaseline(
        source_id=source.source_id,
        window_days=contract.volume_rule.window_days,
        run_count=0,
        median_items=0.0,
    )
    report = validator.validate(
        parsed,
        contract,
        baseline,
        extraction_schema=resolve_extraction_schema(source),
    )
    quarantine_passed = report.passed
    errors = [f"quarantine: {violation.message}" for violation in report.violations]

    if not fixture_cases:
        errors.append("no_golden_fixtures_configured")
        return quarantine_passed, False, tuple(errors)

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
    return quarantine_passed, fixtures_passed, tuple(errors)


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
            )
            if fixture_cases and quarantine_passed and fixtures_passed:
                return record, candidate_spec
            if not fixture_cases and quarantine_passed:
                return record, candidate_spec
        return None


def _is_trusted_historical(record: SelectorVersionRecord) -> bool:
    return record.verified_at is not None or record.created_by in _TRUSTED_ORIGINS
