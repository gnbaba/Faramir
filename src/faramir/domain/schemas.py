from __future__ import annotations

import re
from collections.abc import Sequence
from enum import StrEnum
from typing import TYPE_CHECKING

from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator, model_validator

if TYPE_CHECKING:
    from faramir.domain.models import SourceConfig

MAX_CUSTOM_PRESET_FIELDS = 16

_PRESET_SLUG_RE = re.compile(r"^[a-z0-9][a-z0-9_-]{1,63}$")
_SHORTHAND_SPLIT_RE = re.compile(r"[,\r\n]+")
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


class ExtractionFieldType(StrEnum):
    STRING = "string"
    NUMBER = "number"
    PRICE = "price"
    URL = "url"
    DATE = "date"
    BOOLEAN = "boolean"
    LIST = "list"


class ExtractionPreset(StrEnum):
    MENTION = "mention"
    ARTICLE = "article"
    PRODUCT = "product"
    JOB = "job"
    CUSTOM = "custom"


CORE_FIELD_ALIASES: dict[str, str] = {
    "url": "canonical_url",
    "author": "author_handle",
    "posted_at": "published_at",
}

CORE_FIELDS: frozenset[str] = frozenset(
    {
        "title",
        "canonical_url",
        "body",
        "published_at",
        "author_handle",
        "rating",
        "external_id",
    }
)


def resolve_core_field(name: str) -> str | None:
    """Map a schema field name or alias to its core Mention column, or None for extra_fields."""
    if name in CORE_FIELD_ALIASES:
        return CORE_FIELD_ALIASES[name]
    if name in CORE_FIELDS:
        return name
    return None


class ExtractionFieldSpec(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    name: str = Field(pattern=r"^[a-z][a-z0-9_]*$")
    field_type: ExtractionFieldType = ExtractionFieldType.STRING
    required: bool = False
    max_null_rate: float | None = Field(default=None, ge=0.0, le=1.0)
    description: str = ""


class ExtractionSchema(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    preset: ExtractionPreset = ExtractionPreset.MENTION
    fields: tuple[ExtractionFieldSpec, ...] = ()
    min_items: int = Field(default=1, ge=0)


class PresetSuggestion(BaseModel):
    """Ephemeral probe-time preset suggestion inferred from page structured data."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    label: str
    preset: ExtractionPreset
    fields: tuple[ExtractionFieldSpec, ...] = ()
    detected_type: str


PRESET_SCHEMAS: dict[ExtractionPreset, ExtractionSchema] = {
    ExtractionPreset.MENTION: ExtractionSchema(
        preset=ExtractionPreset.MENTION,
        fields=(),
        min_items=1,
    ),
    ExtractionPreset.ARTICLE: ExtractionSchema(
        preset=ExtractionPreset.ARTICLE,
        fields=(
            ExtractionFieldSpec(
                name="title",
                field_type=ExtractionFieldType.STRING,
                required=True,
                description="Article or changelog headline.",
            ),
            ExtractionFieldSpec(
                name="url",
                field_type=ExtractionFieldType.URL,
                required=True,
                description="Canonical article URL.",
            ),
            ExtractionFieldSpec(
                name="published_at",
                field_type=ExtractionFieldType.DATE,
                required=False,
                description="Publication date in UTC.",
            ),
            ExtractionFieldSpec(
                name="summary",
                field_type=ExtractionFieldType.STRING,
                required=False,
                description="Short article excerpt or summary.",
            ),
            ExtractionFieldSpec(
                name="author",
                field_type=ExtractionFieldType.STRING,
                required=False,
                description="Author name or handle.",
            ),
            ExtractionFieldSpec(
                name="category",
                field_type=ExtractionFieldType.STRING,
                required=False,
                description="Article category or section.",
            ),
        ),
        min_items=1,
    ),
    ExtractionPreset.PRODUCT: ExtractionSchema(
        preset=ExtractionPreset.PRODUCT,
        fields=(
            ExtractionFieldSpec(
                name="title",
                field_type=ExtractionFieldType.STRING,
                required=True,
                description="Product title or name.",
            ),
            ExtractionFieldSpec(
                name="url",
                field_type=ExtractionFieldType.URL,
                required=True,
                description="Canonical product page URL.",
            ),
            ExtractionFieldSpec(
                name="price",
                field_type=ExtractionFieldType.PRICE,
                required=True,
                max_null_rate=0.25,
                description="Numeric product price.",
            ),
            ExtractionFieldSpec(
                name="currency",
                field_type=ExtractionFieldType.STRING,
                required=False,
                description="Currency code or symbol.",
            ),
            ExtractionFieldSpec(
                name="availability",
                field_type=ExtractionFieldType.STRING,
                required=False,
                description="Stock or availability label.",
            ),
            ExtractionFieldSpec(
                name="rating",
                field_type=ExtractionFieldType.NUMBER,
                required=False,
                description="Numeric product rating.",
            ),
            ExtractionFieldSpec(
                name="sku",
                field_type=ExtractionFieldType.STRING,
                required=False,
                description="Stock keeping unit or catalog identifier.",
            ),
            ExtractionFieldSpec(
                name="image_url",
                field_type=ExtractionFieldType.URL,
                required=False,
                description="Primary product image URL.",
            ),
        ),
        min_items=1,
    ),
    ExtractionPreset.JOB: ExtractionSchema(
        preset=ExtractionPreset.JOB,
        fields=(
            ExtractionFieldSpec(
                name="title",
                field_type=ExtractionFieldType.STRING,
                required=True,
                description="Job title.",
            ),
            ExtractionFieldSpec(
                name="url",
                field_type=ExtractionFieldType.URL,
                required=True,
                description="Canonical job posting URL.",
            ),
            ExtractionFieldSpec(
                name="company",
                field_type=ExtractionFieldType.STRING,
                required=True,
                description="Hiring company name.",
            ),
            ExtractionFieldSpec(
                name="location",
                field_type=ExtractionFieldType.STRING,
                required=False,
                description="Job location or remote policy.",
            ),
            ExtractionFieldSpec(
                name="salary",
                field_type=ExtractionFieldType.STRING,
                required=False,
                description="Compensation or salary range.",
            ),
            ExtractionFieldSpec(
                name="employment_type",
                field_type=ExtractionFieldType.STRING,
                required=False,
                description="Employment type (full-time, contract, etc.).",
            ),
            ExtractionFieldSpec(
                name="posted_at",
                field_type=ExtractionFieldType.DATE,
                required=False,
                description="Date job was posted.",
            ),
        ),
        min_items=1,
    ),
    ExtractionPreset.CUSTOM: ExtractionSchema(
        preset=ExtractionPreset.CUSTOM,
        fields=(),
        min_items=1,
    ),
}


_BUILTIN_PRESET_SLUGS: frozenset[str] = frozenset(preset.value for preset in ExtractionPreset)

_FIELD_TYPE_ALIASES: dict[str, ExtractionFieldType] = {
    "text": ExtractionFieldType.STRING,
    "bool": ExtractionFieldType.BOOLEAN,
}
_REQUIRED_FLAGS: frozenset[str] = frozenset({"required", "true", "1"})
_OPTIONAL_FLAGS: frozenset[str] = frozenset({"optional", "false", "0"})


def _default_label_from_slug(slug: str) -> str:
    return " ".join(part.capitalize() for part in re.split(r"[-_]+", slug) if part)


def validate_preset_slug(slug: str) -> str:
    """Validate a reusable custom preset slug safe across POSIX/Windows and non-colliding."""
    if not isinstance(slug, str):
        raise ValueError(f"Invalid preset slug {slug!r}: expected a string")
    cleaned = slug.strip()
    if not _PRESET_SLUG_RE.match(cleaned):
        raise ValueError(
            f"Invalid preset slug {slug!r}: must match ^[a-z0-9][a-z0-9_-]{{1,63}}$ "
            "(lowercase letters, digits, '-' or '_'; 2-64 chars)."
        )
    if cleaned.upper() in _WINDOWS_RESERVED_STEMS:
        raise ValueError(f"Invalid preset slug {slug!r}: uses reserved Windows filename")
    if cleaned in _BUILTIN_PRESET_SLUGS:
        reserved = ", ".join(p.value for p in ExtractionPreset)
        raise ValueError(
            f"Invalid preset slug {slug!r}: shadows built-in preset ({reserved})."
        )
    return cleaned


class CustomPresetTemplate(BaseModel):
    """Reusable user-defined extraction preset template stored in presets/<slug>.yaml."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    slug: str
    label: str = ""
    description: str = ""
    fields: tuple[ExtractionFieldSpec, ...] = Field(
        min_length=1,
        max_length=MAX_CUSTOM_PRESET_FIELDS,
    )

    @field_validator("slug")
    @classmethod
    def _validate_slug(cls, value: str) -> str:
        return validate_preset_slug(value)

    @field_validator("fields")
    @classmethod
    def _validate_unique_targets(
        cls,
        value: tuple[ExtractionFieldSpec, ...],
    ) -> tuple[ExtractionFieldSpec, ...]:
        seen: dict[str, str] = {}
        for spec in value:
            target = resolve_core_field(spec.name) or spec.name
            if target in seen:
                raise ValueError(
                    f"Duplicate field target {target!r}: "
                    f"{seen[target]!r} and {spec.name!r} map to the same field."
                )
            seen[target] = spec.name
        return value

    @model_validator(mode="after")
    def _normalize_label(self) -> CustomPresetTemplate:
        cleaned_label = self.label.strip()
        if not cleaned_label:
            cleaned_label = _default_label_from_slug(self.slug)
        if cleaned_label != self.label:
            object.__setattr__(self, "label", cleaned_label)
        return self


def parse_custom_fields_shorthand(raw: str) -> tuple[ExtractionFieldSpec, ...]:
    """Parse comma/newline shorthand (`name`, `name:type`, `name:type:required|optional`)."""
    tokens = [segment.strip() for segment in _SHORTHAND_SPLIT_RE.split(raw) if segment.strip()]
    if not tokens:
        raise ValueError(
            "Enter at least one field (e.g. title:string, url:url:required, price:price)."
        )
    if len(tokens) > MAX_CUSTOM_PRESET_FIELDS:
        raise ValueError(
            f"Custom presets support at most {MAX_CUSTOM_PRESET_FIELDS} fields "
            f"(got {len(tokens)})."
        )

    allowed_types = ", ".join(ft.value for ft in ExtractionFieldType)
    specs: list[ExtractionFieldSpec] = []
    seen_targets: dict[str, str] = {}

    for token in tokens:
        parts = [part.strip() for part in token.split(":")]
        if len(parts) not in (1, 2, 3) or not parts[0]:
            raise ValueError(
                f"Invalid field spec {token!r}. Expected 'name', 'name:type', "
                "or 'name:type:required|optional'."
            )
        if len(parts) >= 2 and not parts[1]:
            raise ValueError(
                f"Missing field type in {token!r}. Allowed types: {allowed_types}."
            )
        if len(parts) == 3 and not parts[2]:
            raise ValueError(
                f"Missing required flag in {token!r}. Expected 'required' or 'optional'."
            )

        name = parts[0]
        if len(parts) == 1:
            field_type = ExtractionFieldType.STRING
        else:
            raw_type = parts[1].lower()
            aliased = _FIELD_TYPE_ALIASES.get(raw_type)
            if aliased is not None:
                field_type = aliased
            else:
                try:
                    field_type = ExtractionFieldType(raw_type)
                except ValueError as exc:
                    raise ValueError(
                        f"Unknown field type {parts[1]!r} for field {name!r}. "
                        f"Allowed types: {allowed_types}."
                    ) from exc

        required = False
        if len(parts) == 3:
            flag = parts[2].lower()
            if flag in _REQUIRED_FLAGS:
                required = True
            elif flag in _OPTIONAL_FLAGS:
                required = False
            else:
                raise ValueError(
                    f"Invalid required flag {parts[2]!r} for field {name!r}. "
                    "Expected 'required' or 'optional'."
                )

        try:
            spec = ExtractionFieldSpec(name=name, field_type=field_type, required=required)
        except ValidationError as exc:
            raise ValueError(
                f"Invalid field name {name!r}: must match ^[a-z][a-z0-9_]*$ "
                "(lowercase letters, digits, and underscores)."
            ) from exc

        target = resolve_core_field(spec.name) or spec.name
        if target in seen_targets:
            raise ValueError(
                f"Duplicate field target {target!r}: "
                f"{seen_targets[target]!r} and {spec.name!r} map to the same field."
            )
        seen_targets[target] = spec.name
        specs.append(spec)

    return tuple(specs)


def format_custom_fields_shorthand(fields: Sequence[ExtractionFieldSpec]) -> str:
    """Serialize ExtractionFieldSpec items to canonical comma-separated shorthand."""
    parts: list[str] = []
    for spec in fields:
        if spec.required:
            parts.append(f"{spec.name}:{spec.field_type.value}:required")
        elif spec.field_type == ExtractionFieldType.STRING:
            parts.append(spec.name)
        else:
            parts.append(f"{spec.name}:{spec.field_type.value}")
    return ", ".join(parts)


def merge_field_specs(
    base: Sequence[ExtractionFieldSpec],
    overrides: Sequence[ExtractionFieldSpec],
) -> tuple[ExtractionFieldSpec, ...]:
    """Merge field specs last-write-wins keyed by alias-normalized core target or field name."""
    merged: dict[str, ExtractionFieldSpec] = {}
    for spec in (*base, *overrides):
        key = resolve_core_field(spec.name) or spec.name
        merged[key] = spec
    return tuple(merged.values())


def ensure_canonical_url_field(
    fields: Sequence[ExtractionFieldSpec],
) -> tuple[tuple[ExtractionFieldSpec, ...], bool]:
    """Ensure a canonical_url-mapped field exists, prepending url:url:required if missing."""
    existing = tuple(fields)
    if any(resolve_core_field(spec.name) == "canonical_url" for spec in existing):
        return existing, False
    if len(existing) >= MAX_CUSTOM_PRESET_FIELDS:
        raise ValueError(
            f"Custom presets support at most {MAX_CUSTOM_PRESET_FIELDS} fields including "
            f"the required 'url' field (got {len(existing)} fields without 'url')."
        )
    url_spec = ExtractionFieldSpec(
        name="url",
        field_type=ExtractionFieldType.URL,
        required=True,
        description="Item canonical URL",
    )
    return (url_spec, *existing), True


def resolve_extraction_schema(source: SourceConfig) -> ExtractionSchema:
    """Resolve the effective ExtractionSchema by merging preset defaults with source.fields."""
    base = PRESET_SCHEMAS[source.preset]
    if not source.fields:
        return base
    return ExtractionSchema(
        preset=source.preset,
        fields=merge_field_specs(base.fields, source.fields),
        min_items=base.min_items,
    )
