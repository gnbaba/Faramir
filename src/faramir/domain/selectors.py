from __future__ import annotations

import hashlib
import re
from collections.abc import Mapping
from datetime import datetime
from enum import StrEnum
from typing import Annotated, Any, Literal
from urllib.parse import urlsplit

from pydantic import AfterValidator, BaseModel, BeforeValidator, ConfigDict, Field, model_validator

from faramir.domain.enums import (
    ConnectorTier,
    ConnectorType,
    PaginationMode,
    ParserEngine,
    SelectorOrigin,
)
from faramir.domain.models import ContentHashStr, HttpUrlStr, SlugStr, UtcDatetime

_VALID_SELECTOR_PREFIXES = frozenset({"css", "xpath", "json"})
ALLOWED_TRANSFORMS: frozenset[str] = frozenset(
    {
        "strip",
        "to_str",
        "join_whitespace",
        "strip_html",
        "resolve_relative_url",
        "regex_group",
        "parse_iso_or_fuzzy_utc",
        "to_float",
        "parse_price",
    }
)
_VERSION_HASH_SUFFIX_RE = re.compile(r"\+[0-9a-fA-F]{8}$")
_SPEC_HASH_RE = re.compile(r"[0-9a-fA-F]{8,}")
_MAX_URL_PATTERN_LENGTH = 256
_NESTED_QUANTIFIER_RE = re.compile(r"\([^)]*[+*{][^)]*\)[+*?{]")
_EMBEDDED_SCRIPT_ID_RE = re.compile(r"^[A-Za-z0-9_.-]{1,64}$")
_EMBEDDED_WINDOW_VAR_RE = re.compile(r"^[A-Za-z_$][A-Za-z0-9_$.]{0,63}$")


def validate_prefixed_selector(expression: str) -> str:
    """Require selector expression to start with css:, xpath:, or json:."""
    prefix, sep, body = expression.partition(":")
    if sep != ":" or prefix not in _VALID_SELECTOR_PREFIXES or not body.strip():
        raise ValueError(
            "Selector must start with css:, xpath:, or json: with non-empty body; "
            f"got {expression!r}"
        )
    return expression


def compute_spec_hash(spec_yaml: str) -> str:
    """Compute SHA-256 hex digest for a selector YAML specification."""
    return hashlib.sha256(spec_yaml.encode("utf-8")).hexdigest()


def build_versioned_id(base_version: str, spec_hash: str) -> str:
    """Build `<base_version>+<spec_hash[:8]>` idempotently."""
    clean_base = _VERSION_HASH_SUFFIX_RE.sub("", base_version.strip())
    if not clean_base:
        raise ValueError("base_version must not be empty")
    if _SPEC_HASH_RE.fullmatch(spec_hash) is None:
        raise ValueError("spec_hash must be at least 8 hexadecimal characters")
    return f"{clean_base}+{spec_hash[:8]}"


PrefixedSelector = Annotated[str, AfterValidator(validate_prefixed_selector)]


class PaginationSpec(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    mode: PaginationMode = PaginationMode.NONE
    param_name: str | None = None
    next_selector: PrefixedSelector | None = None
    max_pages: int = Field(default=1, ge=1)

    @model_validator(mode="after")
    def _validate_mode_requirements(self) -> PaginationSpec:
        if self.mode == PaginationMode.NEXT_LINK and not self.next_selector:
            raise ValueError("next_selector is required when pagination mode is next_link")
        if self.mode in {PaginationMode.PAGE_PARAM, PaginationMode.CURSOR} and (
            not self.param_name or not self.param_name.strip()
        ):
            raise ValueError("param_name is required for page_param and cursor pagination")
        return self


class FieldSelector(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    expr: tuple[PrefixedSelector, ...] = Field(min_length=1)
    attr: str | None = None
    transform: str | None = None
    pattern: str | None = None
    join_with: str = "\n"
    required: bool = False

    @model_validator(mode="after")
    def _validate_regex_transform(self) -> FieldSelector:
        if self.transform is not None and self.transform not in ALLOWED_TRANSFORMS:
            allowed = ", ".join(sorted(ALLOWED_TRANSFORMS))
            raise ValueError(
                f"Unknown transform {self.transform!r}; allowed transforms: {allowed}"
            )
        if self.transform != "regex_group":
            return self
        if not self.pattern:
            raise ValueError("pattern is required when transform is 'regex_group'")
        try:
            re.compile(self.pattern)
        except re.error as exc:
            raise ValueError(f"Invalid regex pattern {self.pattern!r}: {exc}") from exc
        return self


def _coerce_extra_fields(value: Any) -> Any:
    if not isinstance(value, Mapping):
        return value
    normalized: dict[Any, Any] = {}
    for key, item in value.items():
        if isinstance(item, str):
            normalized[key] = {"expr": (item,)}
        elif isinstance(item, (list, tuple)):
            normalized[key] = {"expr": tuple(item)}
        else:
            normalized[key] = item
    return normalized


def _validate_url_regex_pattern(url_pattern: str) -> None:
    if not url_pattern.strip():
        raise ValueError("url_pattern must not be blank when provided")
    if len(url_pattern) > _MAX_URL_PATTERN_LENGTH:
        raise ValueError(
            f"url_pattern length exceeds {_MAX_URL_PATTERN_LENGTH} chars"
        )
    if _NESTED_QUANTIFIER_RE.search(url_pattern) is not None:
        raise ValueError("url_pattern contains nested quantifier (ReDoS risk)")
    try:
        re.compile(url_pattern)
    except re.error as exc:
        raise ValueError(
            f"Invalid url_pattern regex {url_pattern!r}: {exc}"
        ) from exc


class DetailPageSpec(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    link_selector: PrefixedSelector
    max_detail_pages: int = Field(default=20, ge=1, le=200)
    url_pattern: str | None = None
    same_origin_only: bool = True
    skip_known_urls: bool = True

    @model_validator(mode="after")
    def _validate_url_pattern(self) -> DetailPageSpec:
        if self.url_pattern is not None:
            _validate_url_regex_pattern(self.url_pattern)
        return self


class SitemapSpec(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    sitemap_url: HttpUrlStr | None = None
    max_urls: int = Field(default=20, ge=1, le=500)
    max_index_depth: int = Field(default=2, ge=1, le=2)
    max_child_sitemaps: int = Field(default=5, ge=1, le=20)
    url_pattern: str | None = None
    same_origin_only: bool = True
    skip_known_urls: bool = True
    use_lastmod_checkpoint: bool = True

    @model_validator(mode="after")
    def _validate_sitemap(self) -> SitemapSpec:
        if self.sitemap_url is not None:
            parsed = urlsplit(self.sitemap_url)
            if parsed.username is not None or parsed.password is not None:
                raise ValueError("sitemap_url must not contain embedded credentials")
        if self.url_pattern is not None:
            _validate_url_regex_pattern(self.url_pattern)
        return self


class LoadMoreSpec(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    mode: Literal["click", "scroll"] = "click"
    button_selector: PrefixedSelector | None = None
    max_steps: int = Field(default=3, ge=1, le=10)
    wait_ms: int = Field(default=1000, ge=100, le=5000)

    @model_validator(mode="after")
    def _validate_load_more(self) -> LoadMoreSpec:
        if self.mode == "click" and self.button_selector is None:
            raise ValueError("button_selector is required when load_more mode is 'click'")
        if self.button_selector is not None:
            prefix = self.button_selector.partition(":")[0]
            if prefix not in {"css", "xpath"}:
                raise ValueError(
                    "load_more.button_selector must start with 'css:' or 'xpath:'"
                )
        return self


class EmbeddedStateKind(StrEnum):
    """Supported Tier 0 embedded structured-state extraction sources in HTML."""

    JSON_LD = "json_ld"
    SCRIPT_ID = "script_id"
    WINDOW_VAR = "window_var"


class EmbeddedStateConfig(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    kind: EmbeddedStateKind
    script_id: str | None = None
    window_var: str | None = None
    schema_types: tuple[str, ...] = ()

    @model_validator(mode="after")
    def _validate_embedded_state(self) -> EmbeddedStateConfig:
        if self.script_id is not None and _EMBEDDED_SCRIPT_ID_RE.fullmatch(self.script_id) is None:
            raise ValueError(
                "embedded_state.script_id must match ^[A-Za-z0-9_.-]{1,64}$"
            )
        if (
            self.window_var is not None
            and _EMBEDDED_WINDOW_VAR_RE.fullmatch(self.window_var) is None
        ):
            raise ValueError(
                "embedded_state.window_var must match ^[A-Za-z_$][A-Za-z0-9_$.]{0,63}$"
            )
        if self.kind == EmbeddedStateKind.SCRIPT_ID and not self.script_id:
            raise ValueError("script_id is required when embedded_state.kind is 'script_id'")
        if self.kind == EmbeddedStateKind.WINDOW_VAR and not self.window_var:
            raise ValueError("window_var is required when embedded_state.kind is 'window_var'")
        return self


class SelectorConfig(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    version: str = Field(min_length=1)
    connector_type: ConnectorType
    engine: ParserEngine
    item_selector: PrefixedSelector
    fields: dict[str, FieldSelector] = Field(default_factory=dict)
    extra_fields: Annotated[
        dict[str, FieldSelector], BeforeValidator(_coerce_extra_fields)
    ] = Field(default_factory=dict)
    pagination: PaginationSpec = Field(default_factory=PaginationSpec)
    detail_page: DetailPageSpec | None = None
    sitemap: SitemapSpec | None = None
    load_more: LoadMoreSpec | None = None
    embedded_state: EmbeddedStateConfig | None = None
    tier: ConnectorTier = ConnectorTier.API_FEED

    @model_validator(mode="after")
    def _validate_mode_combinations(self) -> SelectorConfig:
        if self.sitemap is not None and self.detail_page is not None:
            raise ValueError("sitemap cannot be combined with detail_page")
        if self.sitemap is not None and self.load_more is not None:
            raise ValueError("sitemap cannot be combined with load_more")
        if self.embedded_state is not None:
            if self.item_selector.partition(":")[0] != "json":
                raise ValueError(
                    "item_selector must start with 'json:' when embedded_state is configured"
                )
            for field_group, mapping in (
                ("fields", self.fields),
                ("extra_fields", self.extra_fields),
            ):
                for field_name, field_sel in mapping.items():
                    for expr in field_sel.expr:
                        if expr.partition(":")[0] != "json":
                            raise ValueError(
                                f"{field_group}.{field_name} selector {expr!r} must start with "
                                "'json:' when embedded_state is configured"
                            )
        return self


class SelectorVersionRecord(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    source_id: SlugStr
    connector_type: ConnectorType
    version: str = Field(min_length=1)
    tier: ConnectorTier
    spec_yaml: str = Field(min_length=1)
    spec_hash: ContentHashStr
    is_active: bool = False
    created_by: SelectorOrigin = SelectorOrigin.GIT_SEED
    verified_at: UtcDatetime | None = None
    created_at: UtcDatetime | None = None

    @classmethod
    def from_spec(
        cls,
        *,
        source_id: str,
        spec: SelectorConfig,
        spec_yaml: str,
        created_by: SelectorOrigin = SelectorOrigin.GIT_SEED,
        is_active: bool = False,
        verified_at: datetime | None = None,
    ) -> SelectorVersionRecord:
        spec_hash = compute_spec_hash(spec_yaml)
        version = build_versioned_id(spec.version, spec_hash)
        return cls(
            source_id=source_id,
            connector_type=spec.connector_type,
            version=version,
            tier=spec.tier,
            spec_yaml=spec_yaml,
            spec_hash=spec_hash,
            is_active=is_active,
            created_by=created_by,
            verified_at=verified_at,
        )
