from __future__ import annotations

from dataclasses import dataclass
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, JsonValue, model_validator

from faramir.domain.contracts import (
    MAX_DOM_SNIPPET_BYTES,
    MAX_RAW_PAYLOAD_BYTES,
    ContractViolation,
    VolumeBaseline,
)
from faramir.domain.enums import LlmErrorCategory, QuarantineStatus, SelectorOrigin
from faramir.domain.models import SlugStr, UtcDatetime
from faramir.domain.selectors import SelectorConfig


def truncate_utf8(text: str, max_bytes: int) -> tuple[str, bool]:
    """Truncate text to at most max_bytes UTF-8 bytes without splitting code points."""
    if max_bytes < 0:
        raise ValueError("max_bytes must be non-negative")
    encoded = text.encode("utf-8")
    if len(encoded) <= max_bytes:
        return text, False
    return encoded[:max_bytes].decode("utf-8", errors="ignore"), True


def _validate_utf8_limit(value: str | None, limit: int, field_name: str) -> None:
    if value is not None and len(value.encode("utf-8")) > limit:
        raise ValueError(f"{field_name} exceeds {limit} UTF-8 bytes")


class QuarantinedBatch(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    batch_id: UUID
    run_id: UUID
    source_id: SlugStr
    selector_version: str = Field(min_length=1)
    status: QuarantineStatus = QuarantineStatus.PENDING_REVIEW
    item_count: int = Field(ge=0)
    violations: tuple[ContractViolation, ...] = ()
    sample_mentions: tuple[dict[str, JsonValue], ...] = ()
    source_url: str | None = None
    content_type: str | None = None
    raw_payload: str | None = None
    raw_payload_truncated: bool = False
    dom_snippet: str | None = None
    crawl_stage: str = "single"
    rendered_by_browser: bool = False
    created_at: UtcDatetime
    resolved_at: UtcDatetime | None = None

    @model_validator(mode="after")
    def _validate_payload_sizes(self) -> QuarantinedBatch:
        _validate_utf8_limit(self.raw_payload, MAX_RAW_PAYLOAD_BYTES, "raw_payload")
        _validate_utf8_limit(self.dom_snippet, MAX_DOM_SNIPPET_BYTES, "dom_snippet")
        return self


class FailureReport(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    source_id: SlugStr
    run_id: UUID
    selector_version: str = Field(min_length=1)
    attempt_number: int = Field(ge=1, le=3)
    violations: tuple[ContractViolation, ...] = Field(min_length=1)
    source_url: str | None = None
    content_type: str | None = None
    dom_snippet: str | None = None
    error_summary: str | None = None
    anchor_samples: tuple[str, ...] = ()
    extracted_preview: tuple[str, ...] = ()
    null_rates: dict[str, float] = Field(default_factory=dict)

    @model_validator(mode="after")
    def _validate_snippet_size(self) -> FailureReport:
        _validate_utf8_limit(self.dom_snippet, MAX_DOM_SNIPPET_BYTES, "dom_snippet")
        return self


class RepairProposal(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    source_id: SlugStr
    origin: SelectorOrigin
    proposed_spec: SelectorConfig
    proposed_yaml: str = Field(min_length=1)
    rationale: str = Field(min_length=1)
    confidence: float = Field(default=0.0, ge=0.0, le=1.0)


class LlmDiagnostic(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    category: LlmErrorCategory
    action_hint: str = Field(min_length=1)
    status_code: int | None = None
    permanent: bool = False


class LlmProbeResult(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    ok: bool
    message: str = Field(min_length=1)
    model_found: bool | None = None
    status_code: int | None = None
    category: LlmErrorCategory | None = None
    rate_limit_remaining_requests: int | None = None
    rate_limit_limit_requests: int | None = None
    rate_limit_remaining_tokens: int | None = None
    rate_limit_limit_tokens: int | None = None
    credit_balance_usd: float | None = None
    credit_limit_usd: float | None = None
    warning: str | None = None


@dataclass(frozen=True, slots=True)
class StructuralCandidate:
    """Deterministic ($0) candidate selector synthesized from a quarantined payload."""

    spec_yaml: str
    strategy: str
    notes: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class SourceVerificationContext:
    """Source-scoped verification inputs replacing mismatched connector fixtures."""

    volume_baseline: VolumeBaseline
    anchor_urls: tuple[str, ...] = ()
    anchor_titles: tuple[str, ...] = ()
    anchor_numeric_fields: tuple[str, ...] = ()
    allow_activation_without_connector_fixtures: bool = False
