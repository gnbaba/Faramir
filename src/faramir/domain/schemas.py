from __future__ import annotations

from enum import StrEnum
from typing import TYPE_CHECKING

from pydantic import BaseModel, ConfigDict, Field

if TYPE_CHECKING:
    from faramir.domain.models import SourceConfig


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
    description: str = ""


class ExtractionSchema(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    preset: ExtractionPreset = ExtractionPreset.MENTION
    fields: tuple[ExtractionFieldSpec, ...] = ()
    min_items: int = Field(default=1, ge=0)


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


def resolve_extraction_schema(source: SourceConfig) -> ExtractionSchema:
    """Resolve the effective ExtractionSchema by merging preset defaults with source.fields."""
    base = PRESET_SCHEMAS[source.preset]
    if not source.fields:
        return base
    merged: dict[str, ExtractionFieldSpec] = {spec.name: spec for spec in base.fields}
    for spec in source.fields:
        merged[spec.name] = spec
    return ExtractionSchema(
        preset=source.preset,
        fields=tuple(merged.values()),
        min_items=base.min_items,
    )
