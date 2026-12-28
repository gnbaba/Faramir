from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime
from enum import StrEnum
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, field_validator

from faramir.domain.changes import ChangeEventType
from faramir.domain.models import Mention
from faramir.domain.models import validate_recipe_slug as validate_recipe_slug

_WINDOWS_RESERVED_STEMS: frozenset[str] = frozenset(
    {
        "CON",
        "PRN",
        "AUX",
        "NUL",
        *(f"COM{i}" for i in range(1, 10)),
        *(f"LPT{i}" for i in range(1, 10)),
    }
)


class CompileFormat(StrEnum):
    """Supported output formats for Compile Studio."""

    CSV = "csv"
    JSON = "json"
    JSONL = "jsonl"
    MARKDOWN = "markdown"
    OBSIDIAN = "obsidian"
    OBSIDIAN_VAULT = "obsidian_vault"
    XLSX = "xlsx"
    RSS = "rss"


class CompileDedupeMode(StrEnum):
    """Cross-source deduplication strategy during compilation."""

    NONE = "none"
    CANONICAL_URL = "canonical_url"
    NEAR_DUP_CLUSTER_ID = "near_dup_cluster_id"


class CompileSortOrder(StrEnum):
    """Deterministic row ordering options for compiled datasets."""

    PUBLISHED_DESC = "published_desc"
    FETCHED_DESC = "fetched_desc"
    SOURCE_ASC = "source_asc"


CORE_COMPILE_COLUMNS: tuple[str, ...] = (
    "source_id",
    "external_id",
    "canonical_url",
    "thread_id",
    "author_handle",
    "published_at",
    "fetched_at",
    "title",
    "body",
    "rating",
    "tags",
    "content_hash",
    "simhash",
    "near_dup_cluster_id",
    "selector_version",
    "schema_preset",
)

DEFAULT_COMPILE_CORE_COLUMNS: tuple[str, ...] = (
    "title",
    "canonical_url",
    "source_id",
    "published_at",
    "schema_preset",
)

_CORE_COLUMNS_SET: frozenset[str] = frozenset(CORE_COMPILE_COLUMNS)
_CORE_COLUMNS_LOWER: frozenset[str] = frozenset(col.lower() for col in CORE_COMPILE_COLUMNS)

_FORMAT_EXTENSIONS: dict[CompileFormat, str] = {
    CompileFormat.CSV: ".csv",
    CompileFormat.JSON: ".json",
    CompileFormat.JSONL: ".jsonl",
    CompileFormat.MARKDOWN: ".md",
    CompileFormat.OBSIDIAN: ".md",
    CompileFormat.OBSIDIAN_VAULT: "",
    CompileFormat.XLSX: ".xlsx",
    CompileFormat.RSS: ".xml",
}


def format_extension(fmt: CompileFormat) -> str:
    """Return canonical file extension for a CompileFormat."""
    return _FORMAT_EXTENSIONS[fmt]


def validate_output_filename(value: str) -> str:
    """Validate a strict relative output filename safe on POSIX and Windows."""
    if not isinstance(value, str) or not value:
        raise ValueError("output_filename must be a non-empty relative filename")
    if value != value.strip():
        raise ValueError("output_filename must not have leading or trailing whitespace")
    if value.endswith("."):
        raise ValueError("output_filename must not end with '.'")
    if "\x00" in value or any(ord(ch) < 32 or ord(ch) == 127 for ch in value):
        raise ValueError("output_filename must not contain NUL or control characters")
    if "/" in value or "\\" in value:
        raise ValueError("output_filename must not contain path separators")
    if ".." in value:
        raise ValueError("output_filename must not contain '..'")
    if ":" in value:
        raise ValueError("output_filename must not contain ':' or drive letters")
    stem = value.split(".", 1)[0].upper()
    if stem in _WINDOWS_RESERVED_STEMS:
        raise ValueError(f"output_filename uses reserved Windows device name: {value!r}")
    return value


class CompileFilter(BaseModel):
    """Query, deduplication, sort, and row-limit settings for a compilation."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    source_ids: tuple[str, ...] = ()
    presets: tuple[str, ...] = ()
    tags: tuple[str, ...] = ()
    since: datetime | None = None
    until: datetime | None = None
    search: str | None = None
    deduplicate: CompileDedupeMode = CompileDedupeMode.CANONICAL_URL
    sort_order: CompileSortOrder = CompileSortOrder.FETCHED_DESC
    limit: int = Field(default=1000, ge=1, le=250_000)
    changed_only: bool = False
    change_event_types: tuple[ChangeEventType, ...] = ()

    @field_validator("change_event_types")
    @classmethod
    def _dedupe_change_event_types(
        cls, value: tuple[ChangeEventType, ...]
    ) -> tuple[ChangeEventType, ...]:
        return tuple(dict.fromkeys(value))

    @field_validator("source_ids", "presets", "tags")
    @classmethod
    def _clean_string_tuple(cls, value: tuple[str, ...]) -> tuple[str, ...]:
        cleaned: list[str] = []
        seen: set[str] = set()
        for item in value:
            trimmed = item.strip()
            if trimmed and trimmed not in seen:
                seen.add(trimmed)
                cleaned.append(trimmed)
        return tuple(cleaned)

    @field_validator("search")
    @classmethod
    def _clean_search(cls, value: str | None) -> str | None:
        if value is None:
            return None
        trimmed = value.strip()
        return trimmed or None


class CompileRecipe(BaseModel):
    """Repeatable, validated YAML recipe for multi-source compilation."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    name: str
    description: str = ""
    format: CompileFormat = CompileFormat.CSV
    columns: tuple[str, ...] = ()
    filters: CompileFilter = Field(default_factory=CompileFilter)
    output_filename: str | None = None

    @field_validator("name")
    @classmethod
    def _validate_name(cls, value: str) -> str:
        return validate_recipe_slug(value)

    @field_validator("columns")
    @classmethod
    def _clean_columns(cls, value: tuple[str, ...]) -> tuple[str, ...]:
        return tuple(col.strip() for col in value if col.strip())

    @field_validator("output_filename")
    @classmethod
    def _validate_output_filename(cls, value: str | None) -> str | None:
        if value is None:
            return None
        return validate_output_filename(value)


class ResolvedColumn(BaseModel):
    """Unambiguously resolved core or extra_fields output column."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    specifier: str
    is_extra: bool
    key: str
    header: str


class CompiledDataset(BaseModel):
    """In-memory compiled projection ready for preview or atomic file export."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    rows: tuple[dict[str, Any], ...]
    columns: tuple[ResolvedColumn, ...]
    sources_included: tuple[str, ...]
    duplicates_removed: int
    total_matched: int
    warnings: tuple[str, ...] = ()
    mentions: tuple[Mention, ...] = ()


class CompileResult(BaseModel):
    """Outcome summary returned after writing a compiled dataset to disk."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    output_path: str
    format: CompileFormat
    row_count: int
    sources_included: tuple[str, ...]
    columns_written: tuple[str, ...]
    duplicates_removed: int
    warnings: tuple[str, ...] = ()
    notes_written: int = 0
    notes_unchanged: int = 0
    notes_skipped_unmanaged: int = 0


def resolve_compile_columns(
    requested: Sequence[str],
    *,
    available_extra_keys: Sequence[str] = (),
) -> tuple[ResolvedColumn, ...]:
    """Resolve ordered core and extra.<key> column specifiers without header collisions."""
    raw_specs = [spec.strip() for spec in requested if spec.strip()]
    if not raw_specs:
        sorted_extras = sorted({key.strip() for key in available_extra_keys if key.strip()})
        raw_specs = [
            *DEFAULT_COMPILE_CORE_COLUMNS,
            *(f"extra.{key}" for key in sorted_extras),
        ]

    resolved: list[ResolvedColumn] = []
    seen_targets: set[tuple[bool, str]] = set()
    used_headers_lower: set[str] = set()

    for spec in raw_specs:
        if spec.startswith("extra."):
            extra_key = spec[len("extra.") :].strip()
            if not extra_key:
                raise ValueError(f"Invalid column specifier: {spec!r}")
            is_extra = True
            key = extra_key
            canonical_spec = f"extra.{extra_key}"
        elif spec in _CORE_COLUMNS_SET:
            is_extra = False
            key = spec
            canonical_spec = spec
        else:
            is_extra = True
            key = spec
            canonical_spec = f"extra.{spec}"

        target = (is_extra, key)
        if target in seen_targets:
            continue
        seen_targets.add(target)

        if is_extra:
            header = f"extra_{key}" if key.lower() in _CORE_COLUMNS_LOWER else key
            while header.lower() in used_headers_lower:
                header = f"extra_{header}"
        else:
            header = key

        used_headers_lower.add(header.lower())
        resolved.append(
            ResolvedColumn(
                specifier=canonical_spec,
                is_extra=is_extra,
                key=key,
                header=header,
            )
        )

    return tuple(resolved)
