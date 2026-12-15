from __future__ import annotations

import math
from datetime import UTC, datetime

import pytest
from pydantic import ValidationError

from faramir.domain.enums import ConnectorType
from faramir.domain.field_coercion import coerce_extracted_field, parse_datetime_utc
from faramir.domain.models import SourceConfig
from faramir.domain.schemas import (
    CORE_FIELD_ALIASES,
    CORE_FIELDS,
    PRESET_SCHEMAS,
    ExtractionFieldSpec,
    ExtractionFieldType,
    ExtractionPreset,
    resolve_core_field,
    resolve_extraction_schema,
)


def test_presets_core_field_aliases_and_locked_source_config() -> None:
    assert set(PRESET_SCHEMAS) == set(ExtractionPreset)
    assert CORE_FIELD_ALIASES == {
        "url": "canonical_url",
        "author": "author_handle",
        "posted_at": "published_at",
    }
    for core_name in CORE_FIELDS:
        assert resolve_core_field(core_name) == core_name
    for alias, target in CORE_FIELD_ALIASES.items():
        assert resolve_core_field(alias) == target
    for extra_name in (
        "price",
        "currency",
        "availability",
        "sku",
        "image_url",
        "summary",
        "company",
    ):
        assert resolve_core_field(extra_name) is None

    # Article preset required/optional fields
    article = PRESET_SCHEMAS[ExtractionPreset.ARTICLE]
    assert {f.name for f in article.fields if f.required} == {"title", "url"}
    assert {f.name for f in article.fields if not f.required} == {
        "published_at",
        "summary",
        "author",
        "category",
    }

    # Product preset required/optional fields
    product = PRESET_SCHEMAS[ExtractionPreset.PRODUCT]
    assert {f.name for f in product.fields if f.required} == {"title", "url", "price"}
    assert {f.name for f in product.fields if not f.required} == {
        "currency",
        "availability",
        "rating",
        "sku",
        "image_url",
    }

    # Job preset required/optional fields
    job = PRESET_SCHEMAS[ExtractionPreset.JOB]
    assert {f.name for f in job.fields if f.required} == {"title", "url", "company"}
    assert {f.name for f in job.fields if not f.required} == {
        "location",
        "salary",
        "employment_type",
        "posted_at",
    }

    # Locked SourceConfig rejects alternate extraction_schema key under extra="forbid"
    with pytest.raises(ValidationError):
        SourceConfig.model_validate(
            {
                "source_id": "books-shop",
                "connector_type": "static_html",
                "base_url": "https://books.toscrape.com",
                "extraction_schema": {"preset": "product"},
            }
        )

    # resolve_extraction_schema merges preset defaults with custom field overrides/additions
    custom_source = SourceConfig(
        source_id="books-shop",
        connector_type=ConnectorType.STATIC_HTML,
        base_url="https://books.toscrape.com",
        preset=ExtractionPreset.PRODUCT,
        fields=(
            ExtractionFieldSpec(name="sku", field_type=ExtractionFieldType.STRING, required=True),
            ExtractionFieldSpec(name="upc", field_type=ExtractionFieldType.STRING, required=False),
        ),
    )
    resolved = resolve_extraction_schema(custom_source)
    by_name = {f.name: f for f in resolved.fields}
    assert resolved.preset == ExtractionPreset.PRODUCT
    assert by_name["price"].required is True
    assert by_name["sku"].required is True
    assert "upc" in by_name

    # Custom preset with arbitrary fields
    custom_only = SourceConfig(
        source_id="custom-dir",
        connector_type=ConnectorType.STATIC_HTML,
        base_url="https://example.com/dir",
        preset=ExtractionPreset.CUSTOM,
        fields=(
            ExtractionFieldSpec(name="title", field_type=ExtractionFieldType.STRING, required=True),
            ExtractionFieldSpec(name="url", field_type=ExtractionFieldType.URL, required=True),
            ExtractionFieldSpec(
                name="tags_list", field_type=ExtractionFieldType.LIST, required=False
            ),
        ),
    )
    resolved_custom = resolve_extraction_schema(custom_only)
    assert resolved_custom.preset == ExtractionPreset.CUSTOM
    assert [f.name for f in resolved_custom.fields] == ["title", "url", "tags_list"]

    # Alias-normalized override replaces built-in alias without leaving duplicates
    article_override = SourceConfig(
        source_id="changelog-override",
        connector_type=ConnectorType.STATIC_HTML,
        base_url="https://example.com/changelog",
        preset=ExtractionPreset.ARTICLE,
        fields=(
            ExtractionFieldSpec(
                name="canonical_url", field_type=ExtractionFieldType.URL, required=True
            ),
            ExtractionFieldSpec(
                name="author_handle", field_type=ExtractionFieldType.STRING, required=True
            ),
        ),
    )
    resolved_article = resolve_extraction_schema(article_override)
    article_names = [f.name for f in resolved_article.fields]
    assert "canonical_url" in article_names
    assert "url" not in article_names
    assert "author_handle" in article_names
    assert "author" not in article_names
    assert len(article_names) == len(PRESET_SCHEMAS[ExtractionPreset.ARTICLE].fields)


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("$1,299.00", 1299.0),
        ("$1,299", 1299.0),
        ("£51.77", 51.77),
        ("€51,77", 51.77),
        ("1.299,00 €", 1299.0),
        ("USD 49.95", 49.95),
        ("1 299,50 €", 1299.5),
        (42, 42.0),
        (19.99, 19.99),
        ("Free", None),
        ("N/A", None),
        ("TBD", None),
        ("NaN", None),
        ("inf", None),
        ("-inf", None),
        ("+inf", None),
        ("$NaN", None),
        ("1.2.3", None),
        ("", None),
        ("   ", None),
        (True, None),
        (False, None),
        (math.nan, None),
        (math.inf, None),
        (-math.inf, None),
    ],
)
def test_price_and_number_coercion(raw: object, expected: float | None) -> None:
    for field_type in (ExtractionFieldType.PRICE, ExtractionFieldType.NUMBER):
        result = coerce_extracted_field(raw, field_type)
        if expected is None:
            assert result is None
        else:
            assert isinstance(result, float)
            assert result == pytest.approx(expected)


@pytest.mark.parametrize(
    ("raw", "base_url", "expected"),
    [
        (
            "catalogue/a-light-in-the-attic_1000/index.html",
            "https://books.toscrape.com/index.html",
            "https://books.toscrape.com/catalogue/a-light-in-the-attic_1000/index.html",
        ),
        (
            "/changelog/next-release",
            "https://vercel.com/changelog",
            "https://vercel.com/changelog/next-release",
        ),
        (
            "https://example.com/item/1",
            None,
            "https://example.com/item/1",
        ),
        ("javascript:alert(1)", "https://example.com/", None),
        ("JAVASCRIPT:void(0)", "https://example.com/", None),
        ("data:text/html,<script>alert(1)</script>", "https://example.com/", None),
        ("vbscript:msgbox(1)", "https://example.com/", None),
        ("https://user:secret@example.com/item", None, None),
        ("https://example.com/bad\x00path", None, None),
        ("ftp://example.com/file", None, None),
        ("   ", "https://example.com/", None),
        (12345, "https://example.com/", None),
    ],
)
def test_url_coercion_security_and_resolution(
    raw: object, base_url: str | None, expected: str | None
) -> None:
    assert coerce_extracted_field(raw, ExtractionFieldType.URL, base_url=base_url) == expected


def test_date_boolean_list_and_string_coercion() -> None:
    # Date coercion
    assert parse_datetime_utc("2026-03-15T10:30:00Z") == datetime(2026, 3, 15, 10, 30, tzinfo=UTC)
    assert parse_datetime_utc("2026-03-15") == datetime(2026, 3, 15, 0, 0, tzinfo=UTC)
    assert parse_datetime_utc("Sun, 15 Mar 2026 10:30:00 GMT") == datetime(
        2026, 3, 15, 10, 30, tzinfo=UTC
    )
    assert parse_datetime_utc(1700000000) == datetime.fromtimestamp(1700000000, tz=UTC)
    assert parse_datetime_utc(True) is None
    assert parse_datetime_utc(math.inf) is None
    assert parse_datetime_utc(10**20) is None
    assert parse_datetime_utc("not-a-date") is None

    assert (
        coerce_extracted_field("2026-03-15T10:30:00Z", ExtractionFieldType.DATE)
        == "2026-03-15T10:30:00+00:00"
    )
    assert coerce_extracted_field("invalid", ExtractionFieldType.DATE) is None

    # Boolean coercion
    for truthy in (True, 1, "true", "YES", "In Stock", " available "):
        assert coerce_extracted_field(truthy, ExtractionFieldType.BOOLEAN) is True
    for falsy in (False, 0, "false", "No", "Out of Stock", "unavailable"):
        assert coerce_extracted_field(falsy, ExtractionFieldType.BOOLEAN) is False
    for ambiguous in ("maybe", "2", 2, "", None):
        assert coerce_extracted_field(ambiguous, ExtractionFieldType.BOOLEAN) is None

    # List coercion
    assert coerce_extracted_field(" python, rust | python ; go ", ExtractionFieldType.LIST) == [
        "python",
        "rust",
        "go",
    ]
    assert coerce_extracted_field([" A ", "B", "A", "   ", None], ExtractionFieldType.LIST) == [
        "A",
        "B",
    ]
    assert coerce_extracted_field(" , ; | ", ExtractionFieldType.LIST) is None
    assert coerce_extracted_field([], ExtractionFieldType.LIST) is None

    # String coercion
    assert coerce_extracted_field("  hello\x00   world\n ", ExtractionFieldType.STRING) == (
        "hello world"
    )
    assert coerce_extracted_field("  \x00  ", ExtractionFieldType.STRING) is None
    assert coerce_extracted_field(True, ExtractionFieldType.STRING) is None
