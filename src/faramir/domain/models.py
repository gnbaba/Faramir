from __future__ import annotations

import re
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Annotated, Literal
from urllib.parse import urlsplit, urlunsplit
from uuid import UUID

from pydantic import AfterValidator, BaseModel, ConfigDict, Field, JsonValue

from faramir.domain.cancellation import CancellationToken
from faramir.domain.changes import AlertRule
from faramir.domain.enums import AutoHealMode, ConnectorType, HttpProfile, RunStatus
from faramir.domain.schemas import ExtractionFieldSpec, ExtractionPreset

_RECIPE_SLUG_RE = re.compile(r"^[a-z0-9][a-z0-9_-]{1,63}$")

_U64_MAX = (1 << 64) - 1
_I64_MIN = -(1 << 63)
_I64_MAX = (1 << 63) - 1
_U64_MOD = 1 << 64


def ensure_utc(value: datetime) -> datetime:
    """Validate an aware datetime and normalize it to UTC."""
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("Naive datetime is not permitted; timezone info is required")
    return value.astimezone(UTC)


def validate_http_url(value: str) -> str:
    """Require an HTTP or HTTPS URL with a valid host and no control/whitespace chars."""
    if any(ch.isspace() or ord(ch) < 32 for ch in value):
        raise ValueError(f"URL must not contain whitespace or control characters: {value!r}")
    parsed = urlsplit(value)
    if parsed.scheme not in {"http", "https"} or not parsed.hostname:
        raise ValueError(f"Expected http/https URL with host, got: {value!r}")
    return value


def to_pg_bigint(u64: int) -> int:
    """Convert an unsigned 64-bit integer to signed PostgreSQL BIGINT."""
    if isinstance(u64, bool) or not (0 <= u64 <= _U64_MAX):
        raise ValueError(f"Unsigned 64-bit integer out of range: {u64!r}")
    return u64 - _U64_MOD if u64 > _I64_MAX else u64


def from_pg_bigint(i64: int) -> int:
    """Convert a signed PostgreSQL BIGINT back to an unsigned 64-bit integer."""
    if isinstance(i64, bool) or not (_I64_MIN <= i64 <= _I64_MAX):
        raise ValueError(f"Signed 64-bit integer out of range: {i64!r}")
    return i64 + _U64_MOD if i64 < 0 else i64


_ALLOWED_PROXY_SCHEMES = frozenset({"http", "https", "socks5", "socks5h"})


def validate_proxy_url(value: str | None) -> str | None:
    """Validate an optional HTTP/HTTPS/SOCKS5 proxy URL with a non-empty host."""
    if value is None:
        return None
    if not value or any(ch.isspace() or ord(ch) < 32 or ord(ch) == 127 for ch in value):
        raise ValueError("Proxy URL must not be empty or contain whitespace/control characters")
    parsed = urlsplit(value)
    if parsed.scheme.lower() not in _ALLOWED_PROXY_SCHEMES or not parsed.hostname:
        raise ValueError(
            "Proxy URL must use http://, https://, socks5://, or socks5h:// with a non-empty host"
        )
    try:
        _ = parsed.port
    except ValueError as exc:
        raise ValueError(f"Proxy URL has an invalid port: {exc}") from exc
    return value


def validate_storage_state_path(value: str | None) -> str | None:
    """Validate an optional Playwright storage-state JSON file path."""
    if value is None:
        return None
    if not value.strip():
        raise ValueError("storage_state_path must not be empty")
    if "\x00" in value or any(ord(ch) < 32 or ord(ch) == 127 for ch in value):
        raise ValueError("storage_state_path must not contain null bytes or control characters")
    return value


def redact_proxy_url(proxy_url: str | None) -> str | None:
    """Strip embedded proxy credentials (username:password@ -> ***@) for safe logging."""
    if proxy_url is None:
        return None
    parsed = urlsplit(proxy_url)
    if parsed.username is None and parsed.password is None:
        return proxy_url
    host = parsed.hostname or ""
    host_part = f"[{host}]" if ":" in host else host
    try:
        port = parsed.port
    except ValueError:
        port = None
    port_part = f":{port}" if port is not None else ""
    return urlunsplit(
        (parsed.scheme, f"***@{host_part}{port_part}", parsed.path, parsed.query, parsed.fragment)
    )


def validate_recipe_slug(value: str) -> str:
    """Validate a strict recipe slug matching ^[a-z0-9][a-z0-9_-]{1,63}$."""
    if not isinstance(value, str) or not _RECIPE_SLUG_RE.match(value):
        raise ValueError(
            f"Invalid recipe slug {value!r}: must match ^[a-z0-9][a-z0-9_-]{{1,63}}$"
        )
    return value


UtcDatetime = Annotated[datetime, AfterValidator(ensure_utc)]
HttpUrlStr = Annotated[str, AfterValidator(validate_http_url)]
ProxyUrlStr = Annotated[str | None, AfterValidator(validate_proxy_url)]
StorageStatePathStr = Annotated[str | None, AfterValidator(validate_storage_state_path)]
RecipeSlugStr = Annotated[str, AfterValidator(validate_recipe_slug)]
SlugStr = Annotated[str, Field(pattern=r"^[a-z0-9][a-z0-9_-]{1,63}$")]
ContentHashStr = Annotated[str, Field(pattern=r"^[0-9a-fA-F]{64}$")]
SimHashInt = Annotated[int, Field(ge=0, le=_U64_MAX)]


class SourceConfig(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    source_id: SlugStr
    connector_type: ConnectorType
    base_url: HttpUrlStr
    keywords: tuple[str, ...] = ()
    require_keyword_match: bool = False
    selector_path: str | None = None
    contract_path: str | None = None
    preset: ExtractionPreset = ExtractionPreset.MENTION
    fields: tuple[ExtractionFieldSpec, ...] = ()
    allow_browser_fallback: bool = False
    http_profile: HttpProfile = HttpProfile.POLITE
    proxy_url: ProxyUrlStr = None
    storage_state_path: StorageStatePathStr = None
    detect_removals: bool = False
    removal_miss_threshold: int = Field(default=2, ge=1, le=20)
    change_ignore_fields: tuple[str, ...] = ()
    change_numeric_threshold_pct: float | None = Field(default=None, ge=0.0, le=10000.0)
    alert_on_changes: bool = False
    alert_rules: tuple[AlertRule, ...] = ()
    post_run_recipes: tuple[RecipeSlugStr, ...] = ()
    post_run_webhooks: tuple[HttpUrlStr, ...] = ()
    auto_heal: AutoHealMode = AutoHealMode.OFF
    extra_params: dict[str, JsonValue] = Field(default_factory=dict)


class SourceCheckpoint(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    source_id: SlugStr
    cursor: str | None = None
    last_published_at: UtcDatetime | None = None
    updated_at: UtcDatetime


class HttpCacheEntry(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    url: HttpUrlStr
    etag: str | None = None
    last_modified: str | None = None
    status_code: int = Field(ge=100, le=599)
    updated_at: UtcDatetime


class CapturedJsonResponse(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    url: HttpUrlStr
    status_code: int = Field(ge=200, le=299)
    content_type: str
    body: str
    method: Literal["GET"] = "GET"


class RawDocument(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    url: HttpUrlStr
    status_code: int = Field(ge=100, le=599)
    content_type: str
    body: str
    fetched_at: UtcDatetime
    not_modified: bool = False
    etag: str | None = None
    last_modified: str | None = None
    next_cursor: str | None = None
    rendered_by_browser: bool = False
    crawl_stage: Literal["single", "detail", "listing_no_links"] = "single"
    crawl_capped: bool = False
    captured_json_responses: tuple[CapturedJsonResponse, ...] = ()


class RawMention(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    source_id: SlugStr
    selector_version: str = Field(min_length=1)
    fetched_at: UtcDatetime
    external_id: str | None = None
    canonical_url: str | None = None
    thread_id: str | None = None
    author_handle: str | None = None
    published_at: UtcDatetime | None = None
    title: str | None = None
    body: str | None = None
    rating: float | None = None
    tags: tuple[str, ...] = ()
    schema_preset: str = "mention"
    extra_fields: dict[str, JsonValue] = Field(default_factory=dict)
    raw_meta: dict[str, JsonValue] = Field(default_factory=dict)


class Mention(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    source_id: SlugStr
    external_id: str = Field(min_length=1)
    canonical_url: HttpUrlStr
    thread_id: str | None = None
    author_handle: str | None = None
    published_at: UtcDatetime | None = None
    fetched_at: UtcDatetime
    title: str | None = None
    body: str
    rating: float | None = Field(default=None, ge=0.0, le=100.0)
    tags: tuple[str, ...] = ()
    content_hash: ContentHashStr
    simhash: SimHashInt
    near_dup_cluster_id: str | None = None
    selector_version: str = Field(min_length=1)
    schema_preset: str = "mention"
    extra_fields: dict[str, JsonValue] = Field(default_factory=dict)
    raw_meta: dict[str, JsonValue] = Field(default_factory=dict)


class NormalizeResult(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    mentions: tuple[Mention, ...]
    dropped_count: int = Field(ge=0)
    dropped_reasons: dict[str, int] = Field(default_factory=dict)


class SimHashCandidate(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    simhash: SimHashInt
    content_hash: ContentHashStr
    near_dup_cluster_id: str | None = None


class DedupeResult(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    unique_mentions: tuple[Mention, ...]
    exact_duplicates_dropped: int = Field(ge=0)
    near_duplicates_clustered: int = Field(ge=0)


class ScrapeRun(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    run_id: UUID
    source_id: SlugStr
    connector_type: ConnectorType
    selector_version: str = Field(min_length=1)
    status: RunStatus
    started_at: UtcDatetime
    finished_at: UtcDatetime | None = None
    items_fetched: int = Field(default=0, ge=0)
    items_upserted: int = Field(default=0, ge=0)
    items_deduped: int = Field(default=0, ge=0)
    items_dropped: int = Field(default=0, ge=0)
    http_not_modified: int = Field(default=0, ge=0)
    null_rates: dict[str, float] = Field(default_factory=dict)
    contract_passed: bool | None = None
    error_message: str | None = None
    run_meta: dict[str, JsonValue] = Field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class CrawlContext:
    """Optional runtime hooks passed from orchestrator to multi-level connectors."""

    cancel_token: CancellationToken | None = None
    find_existing_urls: Callable[[Sequence[str]], Mapping[str, tuple[str, str]]] | None = None
    record_partial_crawl: Callable[[str], None] | None = None
    url_validator: Callable[[str], object] | None = None
    sitemaps_lookup: Callable[[str], tuple[str, ...]] | None = None
