from __future__ import annotations

import json
import math
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from faramir.domain.contracts import DataContract, VolumeBaseline
from faramir.domain.models import RawDocument, RawMention, SourceConfig
from faramir.domain.schemas import resolve_extraction_schema
from faramir.domain.selectors import SelectorConfig
from faramir.harness.validator import DataContractValidator
from faramir.ports.connectors import Parser
from faramir.ports.quality import ContractValidator


@dataclass(frozen=True, slots=True)
class FixtureManifest:
    """Offline expectations loaded from a golden fixture expected.json manifest."""

    source_url: str
    content_type: str
    min_expected_items: int
    semantic_fields: tuple[str, ...]
    expected_items: tuple[Mapping[str, Any], ...]


@dataclass(frozen=True, slots=True)
class FixtureCaseResult:
    """Per-fixture outcome across structural, contract, and semantic checks."""

    name: str
    passed: bool
    structural_passed: bool
    contract_passed: bool
    semantic_passed: bool
    item_count: int
    errors: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class FixtureSuiteReport:
    """Aggregated outcome across a suite of golden fixture verification cases."""

    passed: bool
    results: tuple[FixtureCaseResult, ...]


def load_fixture_manifest(expected_json_path: Path) -> FixtureManifest:
    """Load and validate an offline golden fixture manifest from JSON."""
    try:
        raw: Any = json.loads(expected_json_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise ValueError(f"Failed to read fixture manifest {expected_json_path}: {exc}") from exc
    if not isinstance(raw, dict):
        raise ValueError(f"Fixture manifest must be a JSON object: {expected_json_path}")

    source_url = raw.get("source_url")
    content_type = raw.get("content_type")
    min_expected_items = raw.get("min_expected_items")
    semantic_fields = raw.get("semantic_fields")
    expected_items = raw.get("expected_items")

    if not isinstance(source_url, str) or not source_url.strip():
        raise ValueError("Fixture manifest requires non-empty string 'source_url'")
    if not isinstance(content_type, str) or not content_type.strip():
        raise ValueError("Fixture manifest requires non-empty string 'content_type'")
    if (
        isinstance(min_expected_items, bool)
        or not isinstance(min_expected_items, int)
        or min_expected_items < 0
    ):
        raise ValueError("Fixture manifest requires non-negative integer 'min_expected_items'")
    if not isinstance(semantic_fields, list) or not all(
        isinstance(f, str) and bool(f.strip()) for f in semantic_fields
    ):
        raise ValueError("Fixture manifest requires list of non-empty strings 'semantic_fields'")
    if not isinstance(expected_items, list) or not all(
        isinstance(item, dict) for item in expected_items
    ):
        raise ValueError("Fixture manifest requires list of objects 'expected_items'")

    return FixtureManifest(
        source_url=source_url,
        content_type=content_type,
        min_expected_items=min_expected_items,
        semantic_fields=tuple(semantic_fields),
        expected_items=tuple(expected_items),
    )


def _check_structural(
    parsed: Sequence[RawMention],
    manifest: FixtureManifest,
) -> list[str]:
    errors: list[str] = []
    if len(parsed) < manifest.min_expected_items:
        errors.append(
            f"structural: expected >= {manifest.min_expected_items} items, got {len(parsed)}"
        )
    if len(parsed) < len(manifest.expected_items):
        errors.append(
            f"structural: expected >= {len(manifest.expected_items)} expected items, "
            f"got {len(parsed)}"
        )
    for idx in range(min(len(parsed), len(manifest.expected_items))):
        mention = parsed[idx]
        expected_item = manifest.expected_items[idx]
        for field in manifest.semantic_fields:
            if not hasattr(mention, field):
                errors.append(f"structural: item[{idx}] missing attribute {field!r}")
            elif expected_item.get(field) is not None and getattr(mention, field) is None:
                errors.append(f"structural: item[{idx}].{field} is None")
    return errors


def _compare_semantic_value(idx: int, field: str, actual: Any, expected: Any) -> str | None:
    if isinstance(actual, datetime) and isinstance(expected, str):
        try:
            parsed_dt = datetime.fromisoformat(expected)
        except ValueError:
            return f"semantic: item[{idx}].{field} invalid expected ISO datetime {expected!r}"
        is_naive = parsed_dt.tzinfo is None or parsed_dt.utcoffset() is None
        expected_utc = parsed_dt.replace(tzinfo=UTC) if is_naive else parsed_dt.astimezone(UTC)
        if actual != expected_utc:
            return (
                f"semantic: item[{idx}].{field} mismatch: "
                f"actual={actual.isoformat()} != expected={expected_utc.isoformat()}"
            )
        return None
    if (
        isinstance(actual, float)
        and isinstance(expected, (int, float))
        and not isinstance(expected, bool)
    ):
        if not math.isclose(actual, float(expected), rel_tol=0.0, abs_tol=1e-6):
            return f"semantic: item[{idx}].{field} mismatch: actual={actual!r} != {expected!r}"
        return None
    if actual != expected:
        return f"semantic: item[{idx}].{field} mismatch: actual={actual!r} != {expected!r}"
    return None


def _check_semantic(
    parsed: Sequence[RawMention],
    manifest: FixtureManifest,
) -> list[str]:
    errors: list[str] = []
    if len(parsed) < len(manifest.expected_items):
        errors.append(
            f"semantic: item count mismatch: expected {len(manifest.expected_items)}, "
            f"got {len(parsed)}"
        )
    for idx in range(min(len(parsed), len(manifest.expected_items))):
        mention = parsed[idx]
        expected_item = manifest.expected_items[idx]
        for field in manifest.semantic_fields:
            if field not in expected_item:
                continue
            if not hasattr(mention, field):
                errors.append(f"semantic: item[{idx}] missing attribute {field!r}")
                continue
            err = _compare_semantic_value(idx, field, getattr(mention, field), expected_item[field])
            if err is not None:
                errors.append(err)
    return errors


class GoldenFixtureRunner:
    """Offline 3-check verification harness (structural, contract, semantic)."""

    def __init__(
        self,
        validator: ContractValidator | None = None,
        *,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        self._clock: Callable[[], datetime] = clock or (lambda: datetime.now(UTC))
        self._validator: ContractValidator = (
            validator if validator is not None else DataContractValidator(clock=self._clock)
        )

    def verify_case(
        self,
        *,
        name: str,
        input_path: Path,
        expected_path: Path,
        parser: Parser,
        source: SourceConfig,
        selector_config: SelectorConfig,
        contract: DataContract,
    ) -> FixtureCaseResult:
        """Run structural, data-contract, and semantic checks on one frozen fixture."""
        raw_text = input_path.read_text(encoding="utf-8")
        manifest = load_fixture_manifest(expected_path)
        doc = RawDocument(
            url=manifest.source_url,
            status_code=200,
            content_type=manifest.content_type,
            body=raw_text,
            fetched_at=self._clock(),
        )
        parsed = tuple(parser.parse(doc, source, selector_config))

        structural_errors = _check_structural(parsed, manifest)
        structural_passed = not structural_errors

        baseline = VolumeBaseline(
            source_id=source.source_id,
            window_days=contract.volume_rule.window_days,
            run_count=0,
            median_items=0.0,
        )
        contract_report = self._validator.validate(
            parsed,
            contract,
            baseline,
            extraction_schema=resolve_extraction_schema(source),
        )
        contract_errors = [f"contract: {v.message}" for v in contract_report.violations]
        contract_passed = contract_report.passed

        semantic_errors = _check_semantic(parsed, manifest)
        semantic_passed = not semantic_errors

        return FixtureCaseResult(
            name=name,
            passed=structural_passed and contract_passed and semantic_passed,
            structural_passed=structural_passed,
            contract_passed=contract_passed,
            semantic_passed=semantic_passed,
            item_count=len(parsed),
            errors=tuple([*structural_errors, *contract_errors, *semantic_errors]),
        )

    def verify_suite(self, results: Sequence[FixtureCaseResult]) -> FixtureSuiteReport:
        """Aggregate individual fixture results into a suite-level report."""
        collected = tuple(results)
        return FixtureSuiteReport(
            passed=bool(collected) and all(res.passed for res in collected),
            results=collected,
        )
