from __future__ import annotations

from pathlib import Path

import pytest
from pydantic import ValidationError

from faramir.domain.schemas import (
    CustomPresetTemplate,
    ExtractionFieldSpec,
    ExtractionFieldType,
    ensure_canonical_url_field,
    format_custom_fields_shorthand,
    merge_field_specs,
    parse_custom_fields_shorthand,
    validate_preset_slug,
)
from faramir.infrastructure.presets import (
    list_preset_templates,
    load_preset_template,
    presets_dir_for_config,
    save_preset_template,
)


@pytest.mark.parametrize("valid_slug", ["real-estate", "job_hunt_2", "a1", "  real-estate  "])
def test_validate_preset_slug_accepts_valid_slugs(valid_slug: str) -> None:
    assert validate_preset_slug(valid_slug) == valid_slug.strip()


@pytest.mark.parametrize(
    "bad_slug",
    [
        "mention",
        "article",
        "product",
        "job",
        "custom",
        "../evil",
        "a/b",
        "a\\b",
        "Real-Estate",
        "MY_PRESET",
        "bad slug",
        "x",
        "",
        "con",
        "prn",
        "aux",
        "nul",
        "com1",
        "lpt9",
    ],
)
def test_validate_preset_slug_rejects_reserved_traversal_and_invalid_chars(bad_slug: str) -> None:
    with pytest.raises(ValueError):
        validate_preset_slug(bad_slug)


def test_shorthand_parse_format_roundtrip_and_validation() -> None:
    raw = "url:url:required, price:price, location, is_remote:bool, summary:text:optional"
    parsed = parse_custom_fields_shorthand(raw)
    assert [(f.name, f.field_type, f.required) for f in parsed] == [
        ("url", ExtractionFieldType.URL, True),
        ("price", ExtractionFieldType.PRICE, False),
        ("location", ExtractionFieldType.STRING, False),
        ("is_remote", ExtractionFieldType.BOOLEAN, False),
        ("summary", ExtractionFieldType.STRING, False),
    ]

    formatted = format_custom_fields_shorthand(parsed)
    assert formatted == "url:url:required, price:price, location, is_remote:boolean, summary"
    assert parse_custom_fields_shorthand(formatted) == parsed

    # Required string preserves explicit :string:required for clean round-trip
    req_str = (
        ExtractionFieldSpec(name="title", field_type=ExtractionFieldType.STRING, required=True),
    )
    assert format_custom_fields_shorthand(req_str) == "title:string:required"
    assert parse_custom_fields_shorthand("title:string:required") == req_str

    # Newline-separated input also works
    multiline = parse_custom_fields_shorthand("title:string:required\n\nrent:price\nlocation")
    assert [f.name for f in multiline] == ["title", "rent", "location"]

    # Rejects empty, alias-normalized duplicates, invalid names/types/flags, and >16 fields
    with pytest.raises(ValueError, match="at least one field"):
        parse_custom_fields_shorthand(" , \n ")

    with pytest.raises(ValueError, match="canonical_url"):
        parse_custom_fields_shorthand("url:url, canonical_url:url")

    with pytest.raises(ValueError, match="author_handle"):
        parse_custom_fields_shorthand("author:string, author_handle:string")

    with pytest.raises(ValueError, match="Invalid field name"):
        parse_custom_fields_shorthand("BadName:string")

    with pytest.raises(
        ValueError,
        match="Allowed types: string, number, price, url, date, boolean, list",
    ):
        parse_custom_fields_shorthand("price:currency")

    with pytest.raises(ValueError, match="required"):
        parse_custom_fields_shorthand("title:string:maybe")

    too_many = ", ".join(f"field_{i}" for i in range(17))
    with pytest.raises(ValueError, match="16"):
        parse_custom_fields_shorthand(too_many)


def test_ensure_canonical_url_field_and_template_validation() -> None:
    fields = (
        ExtractionFieldSpec(name="rent", field_type=ExtractionFieldType.PRICE),
        ExtractionFieldSpec(name="location", field_type=ExtractionFieldType.STRING),
    )
    ensured, added = ensure_canonical_url_field(fields)
    assert added is True
    assert ensured[0].name == "url"
    assert ensured[0].field_type == ExtractionFieldType.URL
    assert ensured[0].required is True
    assert [f.name for f in ensured] == ["url", "rent", "location"]

    # Existing url or canonical_url leaves fields untouched
    already_url, added_url = ensure_canonical_url_field(ensured)
    assert added_url is False
    assert already_url == ensured

    with_canonical = (
        ExtractionFieldSpec(
            name="canonical_url", field_type=ExtractionFieldType.URL, required=True
        ),
        *fields,
    )
    unchanged, added_canonical = ensure_canonical_url_field(with_canonical)
    assert added_canonical is False
    assert unchanged == with_canonical

    # 16 fields without url cannot prepend a 17th
    sixteen_no_url = tuple(ExtractionFieldSpec(name=f"f_{i}") for i in range(16))
    with pytest.raises(ValueError, match="16"):
        ensure_canonical_url_field(sixteen_no_url)

    # CustomPresetTemplate derives label cleanly and forbids extra keys like min_items
    tpl = CustomPresetTemplate(slug="real-estate", fields=fields)
    assert tpl.label == "Real Estate"
    with pytest.raises(ValidationError):
        CustomPresetTemplate.model_validate(
            {"slug": "real-estate", "fields": fields, "min_items": 2}
        )

    # merge_field_specs replaces core aliases in-place last-write-wins
    merged = merge_field_specs(
        (
            ExtractionFieldSpec(name="title", required=True),
            ExtractionFieldSpec(name="url", field_type=ExtractionFieldType.URL, required=True),
        ),
        (
            ExtractionFieldSpec(
                name="canonical_url", field_type=ExtractionFieldType.URL, required=False
            ),
            ExtractionFieldSpec(name="price", field_type=ExtractionFieldType.PRICE),
        ),
    )
    assert [f.name for f in merged] == ["title", "canonical_url", "price"]
    assert merged[1].required is False


def test_preset_store_roundtrip_auto_url_security_and_corrupt_skip(tmp_path: Path) -> None:
    cfg_path = tmp_path / "config.yaml"
    presets_dir = presets_dir_for_config(cfg_path)
    assert presets_dir == tmp_path.resolve() / "presets"
    assert list_preset_templates(presets_dir) == ()

    # Saving without url automatically ensures url:url:required on disk
    tpl = CustomPresetTemplate(
        slug="real-estate",
        description="Rental listings",
        fields=(
            ExtractionFieldSpec(name="rent", field_type=ExtractionFieldType.PRICE),
            ExtractionFieldSpec(name="location", field_type=ExtractionFieldType.STRING),
        ),
    )
    saved_path = save_preset_template(presets_dir, tpl)
    assert saved_path == presets_dir / "real-estate.yaml"
    assert saved_path.is_file()

    loaded = load_preset_template(presets_dir, "real-estate")
    assert loaded.slug == "real-estate"
    assert loaded.label == "Real Estate"
    assert loaded.description == "Rental listings"
    assert [f.name for f in loaded.fields] == ["url", "rent", "location"]
    assert loaded.fields[0].field_type == ExtractionFieldType.URL
    assert loaded.fields[0].required is True

    # Rejects path traversal
    with pytest.raises(ValueError):
        load_preset_template(presets_dir, "../escape")

    # Rejects slug/filename mismatch
    (presets_dir / "other-slug.yaml").write_text(
        "slug: real-estate\nfields:\n  - name: title\n",
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="does not match filename"):
        load_preset_template(presets_dir, "other-slug")

    # list_preset_templates skips corrupted/mismatched YAML without failing
    (presets_dir / "broken.yaml").write_text(":::not valid yaml:::\n\t[\n", encoding="utf-8")
    listed = list_preset_templates(presets_dir)
    assert [item.slug for item in listed] == ["real-estate"]
