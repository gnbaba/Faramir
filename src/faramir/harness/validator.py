from __future__ import annotations

import math
import re
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime

from faramir.domain import contracts as dc
from faramir.domain.enums import ExpectedFieldType
from faramir.domain.field_coercion import parse_datetime_utc
from faramir.domain.models import RawMention, validate_http_url
from faramir.domain.schemas import (
    ExtractionFieldSpec,
    ExtractionFieldType,
    ExtractionPreset,
    ExtractionSchema,
    resolve_core_field,
)

ScalarJson = str | int | float | bool | None
_OBS_LIMIT = 200


@dataclass(frozen=True, slots=True)
class _CheckFailure:
    rule_name: str
    message: str
    observed: ScalarJson
    expected: ScalarJson


_ValueChecker = Callable[[object, dc.FieldRule, datetime, float], list[_CheckFailure]]


def _is_null(value: object) -> bool:
    if value is None:
        return True
    if isinstance(value, str):
        return not value.strip()
    if isinstance(value, (list, tuple)):
        return len(value) == 0
    return False


def _check_str(
    val: object, rule: dc.FieldRule, _now: datetime, _skew: float
) -> list[_CheckFailure]:
    if not isinstance(val, str):
        return [_CheckFailure("type_mismatch", "Expected str", type(val).__name__, "str")]
    failures: list[_CheckFailure] = []
    length = len(val.strip())
    if rule.min_value is not None and length < rule.min_value:
        failures.append(_CheckFailure("min_length", "Below min_value", length, rule.min_value))
    if rule.max_value is not None and length > rule.max_value:
        failures.append(_CheckFailure("max_length", "Above max_value", length, rule.max_value))
    if rule.pattern is not None and re.search(rule.pattern, val) is None:
        pat_err = _CheckFailure("pattern_mismatch", "Fails pattern", val[:_OBS_LIMIT], rule.pattern)
        failures.append(pat_err)
    return failures


def _check_url(
    val: object, _rule: dc.FieldRule, _now: datetime, _skew: float
) -> list[_CheckFailure]:
    if not isinstance(val, str):
        return [_CheckFailure("type_mismatch", "Expected URL string", type(val).__name__, "url")]
    try:
        validate_http_url(val)
    except ValueError:
        return [_CheckFailure("invalid_url", "Invalid HTTP/HTTPS URL", val[:_OBS_LIMIT], "url")]
    return []


def _check_datetime(
    val: object, rule: dc.FieldRule, now: datetime, max_skew: float
) -> list[_CheckFailure]:
    if not isinstance(val, datetime) or val.tzinfo is None or val.utcoffset() is None:
        return [_CheckFailure("type_mismatch", "Expected UTC datetime", type(val).__name__, "utc")]
    skew_limit = rule.max_value if rule.max_value is not None else max_skew
    skew = (val - now).total_seconds()
    if skew > skew_limit:
        return [_CheckFailure("future_skew", "Exceeds future skew", round(skew, 2), skew_limit)]
    return []


def _check_bounds(value: int | float, rule: dc.FieldRule) -> list[_CheckFailure]:
    below = rule.min_value is not None and value < rule.min_value
    above = rule.max_value is not None and value > rule.max_value
    if not (below or above):
        return []
    bounds = f"[{rule.min_value}, {rule.max_value}]"
    return [_CheckFailure("value_bounds", "Outside bounds", value, bounds)]


def _check_float(
    val: object, rule: dc.FieldRule, _now: datetime, _skew: float
) -> list[_CheckFailure]:
    if isinstance(val, bool) or not isinstance(val, (int, float)) or not math.isfinite(val):
        observed: ScalarJson = str(val) if isinstance(val, float) else type(val).__name__
        return [_CheckFailure("type_mismatch", "Expected finite float", observed, "float")]
    return _check_bounds(float(val), rule)


def _check_int(
    val: object, rule: dc.FieldRule, _now: datetime, _skew: float
) -> list[_CheckFailure]:
    if isinstance(val, bool) or not isinstance(val, int):
        return [_CheckFailure("type_mismatch", "Expected int", type(val).__name__, "int")]
    return _check_bounds(val, rule)


_FIELD_CHECKERS: dict[ExpectedFieldType, _ValueChecker] = {
    ExpectedFieldType.STR: _check_str,
    ExpectedFieldType.URL: _check_url,
    ExpectedFieldType.DATETIME_UTC: _check_datetime,
    ExpectedFieldType.FLOAT: _check_float,
    ExpectedFieldType.INT: _check_int,
}


def _check_schema_value(
    val: object, field_type: ExtractionFieldType, now: datetime, max_skew: float
) -> list[_CheckFailure]:
    if field_type == ExtractionFieldType.STRING:
        if not isinstance(val, str):
            return [_CheckFailure("type_mismatch", "Expected str", type(val).__name__, "string")]
        return []
    if field_type in (ExtractionFieldType.NUMBER, ExtractionFieldType.PRICE):
        if isinstance(val, bool) or not isinstance(val, (int, float)) or not math.isfinite(val):
            obs: ScalarJson = str(val) if isinstance(val, float) else type(val).__name__
            return [_CheckFailure("type_mismatch", "Expected finite number", obs, field_type.value)]
        return []
    if field_type == ExtractionFieldType.URL:
        if not isinstance(val, str):
            return [
                _CheckFailure("type_mismatch", "Expected URL string", type(val).__name__, "url")
            ]
        try:
            validate_http_url(val)
        except ValueError:
            return [_CheckFailure("invalid_url", "Invalid HTTP/HTTPS URL", val[:_OBS_LIMIT], "url")]
        return []
    if field_type == ExtractionFieldType.DATE:
        parsed_dt = (
            val
            if isinstance(val, datetime) and val.tzinfo is not None and val.utcoffset() is not None
            else (parse_datetime_utc(val) if isinstance(val, str) else None)
        )
        if parsed_dt is None:
            return [_CheckFailure("type_mismatch", "Expected UTC date", type(val).__name__, "date")]
        skew = (parsed_dt - now).total_seconds()
        if skew > max_skew:
            return [_CheckFailure("future_skew", "Exceeds future skew", round(skew, 2), max_skew)]
        return []
    if field_type == ExtractionFieldType.BOOLEAN:
        if not isinstance(val, bool):
            return [_CheckFailure("type_mismatch", "Expected bool", type(val).__name__, "boolean")]
        return []
    if field_type == ExtractionFieldType.LIST:
        if not isinstance(val, (list, tuple)) or not all(isinstance(item, str) for item in val):
            return [
                _CheckFailure("type_mismatch", "Expected list[str]", type(val).__name__, "list")
            ]
        return []
    return []


class DataContractValidator:
    """Validates RawMention batches against volume baselines and FieldRules."""

    def __init__(
        self, clock: Callable[[], datetime] | None = None, *, max_future_skew_seconds: float = 300.0
    ) -> None:
        self._clock: Callable[[], datetime] = clock or (lambda: datetime.now(UTC))
        self._max_future_skew_seconds = max_future_skew_seconds

    def validate(
        self, raw_mentions: Sequence[RawMention], contract: dc.DataContract,
        baseline: dc.VolumeBaseline, *, all_not_modified: bool = False,
        extraction_schema: ExtractionSchema | None = None,
    ) -> dc.ContractReport:
        """Validate raw_mentions against contract and baseline before checkpointing."""
        if all_not_modified and not raw_mentions:
            return dc.ContractReport(passed=True, item_count=0)
        if extraction_schema is not None and extraction_schema.preset != ExtractionPreset.MENTION:
            return self._validate_with_schema(raw_mentions, contract, baseline, extraction_schema)
        if not raw_mentions:
            if contract.volume_rule.allow_zero_items:
                return dc.ContractReport(passed=True, item_count=0)
            v = dc.ContractViolation(
                rule_name="zero_items", message="Expected >= 1 item, got 0", observed=0, expected=1
            )
            return dc.ContractReport(passed=False, item_count=0, violations=(v,))
        violations: list[dc.ContractViolation] = []
        self._check_volume(len(raw_mentions), contract, baseline, violations)
        now = self._clock()
        null_rates = {
            r.field_name: self._check_field_rule(raw_mentions, r, now, violations)
            for r in contract.field_rules
        }
        return dc.ContractReport(
            passed=not violations, violations=tuple(violations),
            null_rates=null_rates, item_count=len(raw_mentions),
        )

    def _validate_with_schema(
        self,
        raw_mentions: Sequence[RawMention],
        contract: dc.DataContract,
        baseline: dc.VolumeBaseline,
        schema: ExtractionSchema,
    ) -> dc.ContractReport:
        min_items = schema.min_items
        if not raw_mentions:
            if contract.volume_rule.allow_zero_items or min_items == 0:
                return dc.ContractReport(passed=True, item_count=0)
            v = dc.ContractViolation(
                rule_name="zero_items",
                message=f"Expected >= {min_items} item, got 0",
                observed=0,
                expected=min_items,
            )
            return dc.ContractReport(passed=False, item_count=0, violations=(v,))

        violations: list[dc.ContractViolation] = []
        if len(raw_mentions) < min_items:
            violations.append(
                dc.ContractViolation(
                    rule_name="min_items",
                    message=f"Expected >= {min_items} items, got {len(raw_mentions)}",
                    observed=len(raw_mentions),
                    expected=min_items,
                )
            )
        self._check_volume(len(raw_mentions), contract, baseline, violations)
        now = self._clock()
        null_rates = {
            spec.name: self._check_schema_field(raw_mentions, spec, now, violations)
            for spec in schema.fields
        }
        return dc.ContractReport(
            passed=not violations,
            violations=tuple(violations),
            null_rates=null_rates,
            item_count=len(raw_mentions),
        )

    def _check_schema_field(
        self,
        raw_mentions: Sequence[RawMention],
        spec: ExtractionFieldSpec,
        now: datetime,
        violations: list[dc.ContractViolation],
    ) -> float:
        total = len(raw_mentions)
        core_attr = resolve_core_field(spec.name)
        values = (
            [getattr(m, core_attr, None) for m in raw_mentions]
            if core_attr is not None
            else [m.extra_fields.get(spec.name) for m in raw_mentions]
        )
        non_null = [v for v in values if not _is_null(v)]
        raw_null_rate = (total - len(non_null)) / total
        null_rate = round(raw_null_rate, 4)
        allowed_null_rate = (
            spec.max_null_rate
            if spec.max_null_rate is not None
            else (0.0 if spec.required else 1.0)
        )
        if raw_null_rate > allowed_null_rate:
            observed = null_rate if null_rate > allowed_null_rate else raw_null_rate
            msg = f"Field {spec.name!r} null rate {observed:.6f} > {allowed_null_rate:.4f}"
            violations.append(
                dc.ContractViolation(
                    rule_name="max_null_rate",
                    field_name=spec.name,
                    message=msg,
                    observed=observed,
                    expected=allowed_null_rate,
                )
            )
        if not non_null:
            return null_rate
        counts: dict[str, int] = {}
        samples: dict[str, _CheckFailure] = {}
        for value in non_null:
            for failure in _check_schema_value(
                value, spec.field_type, now, self._max_future_skew_seconds
            ):
                counts[failure.rule_name] = counts.get(failure.rule_name, 0) + 1
                samples.setdefault(failure.rule_name, failure)
        for rule_name, count in counts.items():
            sample = samples[rule_name]
            msg = f"{sample.message} ({count}/{len(non_null)} non-null items failed)"
            violations.append(
                dc.ContractViolation(
                    rule_name=rule_name,
                    field_name=spec.name,
                    message=msg,
                    observed=sample.observed,
                    expected=sample.expected,
                )
            )
        return null_rate

    def _check_volume(
        self, total: int, contract: dc.DataContract, baseline: dc.VolumeBaseline,
        violations: list[dc.ContractViolation],
    ) -> None:
        vol = contract.volume_rule
        if baseline.run_count < vol.min_baseline_runs or baseline.median_items <= 0:
            return
        ratio = total / baseline.median_items
        if ratio < vol.min_ratio_to_baseline:
            msg = f"Volume ratio {ratio:.4f} < {vol.min_ratio_to_baseline:.4f}"
            violations.append(dc.ContractViolation(
                rule_name="volume_drop", message=msg,
                observed=round(ratio, 4), expected=vol.min_ratio_to_baseline,
            ))

    def _check_field_rule(
        self, raw_mentions: Sequence[RawMention], rule: dc.FieldRule,
        now: datetime, violations: list[dc.ContractViolation],
    ) -> float:
        total = len(raw_mentions)
        non_null = [v for m in raw_mentions if not _is_null(v := getattr(m, rule.field_name, None))]
        raw_null_rate = (total - len(non_null)) / total
        null_rate = round(raw_null_rate, 4)
        effective_max_null = 0.0 if rule.required else rule.max_null_rate
        if raw_null_rate > effective_max_null:
            observed = null_rate if null_rate > effective_max_null else raw_null_rate
            msg = f"Field {rule.field_name!r} null rate {observed:.6f} > {effective_max_null:.4f}"
            violations.append(dc.ContractViolation(
                rule_name="max_null_rate", field_name=rule.field_name,
                message=msg, observed=observed, expected=effective_max_null,
            ))
        self._check_non_null_values(non_null, rule, now, violations)
        return null_rate

    def _check_non_null_values(
        self, non_null: Sequence[object], rule: dc.FieldRule,
        now: datetime, violations: list[dc.ContractViolation],
    ) -> None:
        if not non_null:
            return
        checker = _FIELD_CHECKERS[rule.expected_type]
        counts: dict[str, int] = {}
        samples: dict[str, _CheckFailure] = {}
        for value in non_null:
            for failure in checker(value, rule, now, self._max_future_skew_seconds):
                counts[failure.rule_name] = counts.get(failure.rule_name, 0) + 1
                samples.setdefault(failure.rule_name, failure)
        for rule_name, count in counts.items():
            sample = samples[rule_name]
            msg = f"{sample.message} ({count}/{len(non_null)} non-null items failed)"
            violations.append(dc.ContractViolation(
                rule_name=rule_name, field_name=rule.field_name,
                message=msg, observed=sample.observed, expected=sample.expected,
            ))
