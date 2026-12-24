from __future__ import annotations

import re
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, JsonValue, model_validator

from faramir.domain.enums import AlertSeverity, ConnectorType, ExpectedFieldType
from faramir.domain.models import SlugStr, SourceConfig, UtcDatetime
from faramir.domain.schemas import ExtractionPreset
from faramir.domain.selectors import SelectorConfig

MAX_RAW_PAYLOAD_BYTES = 262_144
MAX_DOM_SNIPPET_BYTES = 16_384


class FieldRule(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    field_name: str = Field(min_length=1)
    expected_type: ExpectedFieldType
    required: bool = False
    max_null_rate: float = Field(default=1.0, ge=0.0, le=1.0)
    min_value: float | None = None
    max_value: float | None = None
    pattern: str | None = None

    @model_validator(mode="after")
    def _validate_bounds_and_pattern(self) -> FieldRule:
        if (
            self.min_value is not None
            and self.max_value is not None
            and self.min_value > self.max_value
        ):
            raise ValueError("min_value must be less than or equal to max_value")
        if self.pattern is not None:
            try:
                re.compile(self.pattern)
            except re.error as exc:
                raise ValueError(f"Invalid regex pattern {self.pattern!r}: {exc}") from exc
        return self


class VolumeRule(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    window_days: int = Field(default=7, ge=1)
    min_baseline_runs: int = Field(default=3, ge=1)
    min_ratio_to_baseline: float = Field(default=0.25, ge=0.0, le=1.0)
    allow_zero_items: bool = False


class QuarantinePolicy(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    max_raw_payload_bytes: int = Field(
        default=MAX_RAW_PAYLOAD_BYTES, ge=1, le=MAX_RAW_PAYLOAD_BYTES
    )
    max_dom_snippet_bytes: int = Field(
        default=MAX_DOM_SNIPPET_BYTES, ge=1, le=MAX_DOM_SNIPPET_BYTES
    )
    sample_size: int = Field(default=10, ge=1)


class GoldenFixtureCase(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    name: str = Field(min_length=1)
    raw_body: str
    content_type: str = "text/html"
    expected_min_items: int = Field(default=1, ge=0)
    expected_fields: dict[str, JsonValue] = Field(default_factory=dict)


class GoldenFixtureSuite(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    source_id: SlugStr
    cases: tuple[GoldenFixtureCase, ...] = ()


class DataContract(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    source_id: SlugStr
    version: str = Field(default="1.0.0", min_length=1)
    field_rules: tuple[FieldRule, ...] = ()
    volume_rule: VolumeRule = Field(default_factory=VolumeRule)
    quarantine_policy: QuarantinePolicy = Field(default_factory=QuarantinePolicy)


class VolumeBaseline(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    source_id: SlugStr
    window_days: int = Field(default=7, ge=1)
    run_count: int = Field(default=0, ge=0)
    median_items: float = Field(default=0.0, ge=0.0)


class ContractViolation(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    rule_name: str = Field(min_length=1)
    message: str = Field(min_length=1)
    field_name: str | None = None
    severity: AlertSeverity = AlertSeverity.CRITICAL
    observed: JsonValue = None
    expected: JsonValue = None


class ContractReport(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    passed: bool
    violations: tuple[ContractViolation, ...] = ()
    null_rates: dict[str, float] = Field(default_factory=dict)
    item_count: int = Field(default=0, ge=0)

    @model_validator(mode="after")
    def _validate_consistency(self) -> ContractReport:
        if self.passed and self.violations:
            raise ValueError("A passing ContractReport cannot contain violations")
        if not self.passed and not self.violations:
            raise ValueError("A failing ContractReport must include at least one violation")
        return self


class HealthAlert(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    source_id: SlugStr
    severity: AlertSeverity
    title: str = Field(min_length=1)
    message: str = Field(min_length=1)
    created_at: UtcDatetime
    run_id: UUID | None = None
    details: dict[str, JsonValue] = Field(default_factory=dict)


def resolve_effective_contract(
    contract: DataContract,
    *,
    source: SourceConfig,
    selector_config: SelectorConfig,
) -> DataContract:
    """Align static_html MENTION contract when a dateless listing spec omits published_at."""
    if (
        source.connector_type != ConnectorType.STATIC_HTML
        or source.preset != ExtractionPreset.MENTION
        or "published_at" in selector_config.fields
        or "posted_at" in selector_config.fields
    ):
        return contract
    filtered_rules = tuple(
        rule for rule in contract.field_rules if rule.field_name != "published_at"
    )
    if len(filtered_rules) == len(contract.field_rules):
        return contract
    return contract.model_copy(update={"field_rules": filtered_rules})
