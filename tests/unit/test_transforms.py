from __future__ import annotations

from datetime import UTC, datetime, timedelta, timezone

import pytest

from faramir.connectors.transforms import (
    apply_transform,
    as_optional_datetime,
    as_optional_float,
    as_optional_str,
    coerce_float,
    extract_field_from_mapping,
    extract_json_path,
    parse_datetime_utc,
    strip_html,
)
from faramir.domain.selectors import FieldSelector


def test_extract_json_path_nested_and_list_indices() -> None:
    payload = {
        "id": 42,
        "meta": {"author": {"handle": "alice"}},
        "items": [
            {"value": "first", "tags": ["a", "b"]},
            {"value": "second", "matrix": [[10, 20], [30, 40]]},
        ],
    }

    assert extract_json_path(payload, "json:$") == payload
    assert extract_json_path(payload, "$") == payload
    assert extract_json_path(payload, "json:$.id") == 42
    assert extract_json_path(payload, "$.meta.author.handle") == "alice"
    assert extract_json_path(payload, "json:$.items[0].value") == "first"
    assert extract_json_path(payload, "json:$.items[0].tags[1]") == "b"
    assert extract_json_path(payload, "json:$.items[1].matrix[1][0]") == 30
    assert extract_json_path([{"k": "v"}], "json:$[0].k") == "v"


def test_extract_json_path_returns_none_on_invalid_or_missing_paths() -> None:
    payload = {
        "name": "faramir",
        "raw": b"bytes",
        "items": [{"value": "only"}],
    }

    bad_paths = [
        "",
        "   ",
        "json:",
        "json:$.",
        "json:$.missing",
        "json:$.meta.missing",
        "json:$.items[1].value",
        "json:$.items[-1].value",
        "json:$.items[abc].value",
        "json:$.items[0]extra",
        "json:$.items[]",
        "json:$.items[0]..value",
        "json:$.items[0].",
        "json:$.name[0]",
        "json:$.raw[0]",
        "json:$.name.subkey",
        "json:$.items.not_an_index",
        "json:$bad",
    ]

    for expr in bad_paths:
        assert extract_json_path(payload, expr) is None, f"Expected None for {expr!r}"


def test_strip_html_removes_scripts_styles_separates_blocks_and_unescapes_once() -> None:
    html = (
        "<style>.hidden { display: none; }</style>"
        "<p>Hello</p><p>World</p>"
        "<script>const x = '<p>ignored</p>';</script>"
        "<div>A &amp;lt; B &amp; C</div>"
    )
    assert strip_html(html) == "Hello World A &lt; B & C"


def test_strip_html_handles_stray_closing_script_and_style_tags() -> None:
    dirty = "</script></style><p>Keep</p><script>drop me</script></style><span>Text</span>"
    assert strip_html(dirty) == "Keep Text"


def test_strip_html_returns_none_for_empty_or_tag_only_html() -> None:
    assert strip_html("") is None
    assert strip_html("   \n\t  ") is None
    assert strip_html("<div><br/><p>  </p></div><script>var a = 1;</script>") is None


def test_parse_datetime_utc_accepts_valid_formats_and_normalizes_to_utc() -> None:
    assert parse_datetime_utc("2026-03-01T12:30:00Z") == datetime(2026, 3, 1, 12, 30, tzinfo=UTC)
    assert parse_datetime_utc("2026-03-01T14:30:00+02:00") == datetime(
        2026, 3, 1, 12, 30, tzinfo=UTC
    )
    assert parse_datetime_utc("Sun, 01 Mar 2026 12:30:00 -0000") == datetime(
        2026, 3, 1, 12, 30, tzinfo=UTC
    )
    assert parse_datetime_utc("2026-03-01") == datetime(2026, 3, 1, 0, 0, tzinfo=UTC)

    epoch_dt = parse_datetime_utc(1772368200)
    assert epoch_dt == datetime.fromtimestamp(1772368200, tz=UTC)
    assert parse_datetime_utc(1772368200.5) == datetime.fromtimestamp(1772368200.5, tz=UTC)

    naive = datetime(2026, 3, 1, 12, 30)
    assert parse_datetime_utc(naive) == datetime(2026, 3, 1, 12, 30, tzinfo=UTC)

    offset_tz = timezone(timedelta(hours=-5))
    aware = datetime(2026, 3, 1, 7, 30, tzinfo=offset_tz)
    assert parse_datetime_utc(aware) == datetime(2026, 3, 1, 12, 30, tzinfo=UTC)


@pytest.mark.parametrize(
    "bad_value",
    [
        None,
        True,
        False,
        "",
        "   ",
        "not-a-date",
        "Mon, 99 Xyz 2026 99:99:99 GMT",
        float("nan"),
        float("inf"),
        float("-inf"),
        1e20,
        -1e20,
        "9999-12-31T23:59:59-05:00",
        "0001-01-01T00:00:00+05:00",
        datetime(9999, 12, 31, 23, 59, 59, tzinfo=timezone(timedelta(hours=-5))),
        datetime(1, 1, 1, 0, 0, 0, tzinfo=timezone(timedelta(hours=5))),
        object(),
    ],
)
def test_parse_datetime_utc_rejects_invalid_and_extreme_values(bad_value: object) -> None:
    assert parse_datetime_utc(bad_value) is None


def test_coerce_float_valid_and_invalid_inputs() -> None:
    assert coerce_float(42) == 42.0
    assert coerce_float(3.5) == 3.5
    assert coerce_float(" -12.25 ") == -12.25
    assert coerce_float(0) == 0.0

    bad_floats: tuple[object, ...] = (
        None,
        True,
        False,
        "",
        "  ",
        "abc",
        float("nan"),
        float("inf"),
        float("-inf"),
        [],
    )
    for bad in bad_floats:
        assert coerce_float(bad) is None


def test_apply_transform_variants_and_unknown() -> None:
    assert apply_transform(None, "strip") is None
    assert apply_transform("  keep  ", None) == "  keep  "
    assert apply_transform("  hello  ", "strip") == "hello"
    assert apply_transform("   ", "strip") is None
    assert apply_transform(123, "to_str") == "123"
    assert apply_transform(["  one ", None, "two\n\tthree"], "join_whitespace") == "one two three"
    assert apply_transform("  one\n\ttwo  ", "join_whitespace") == "one two"
    assert apply_transform(["   "], "join_whitespace") is None
    assert apply_transform("<p>Hi</p><p>There</p>", "strip_html") == "Hi There"

    assert (
        apply_transform("/t/123", "resolve_relative_url", base_url="https://example.com/forum/")
        == "https://example.com/t/123"
    )
    assert (
        apply_transform("   ", "resolve_relative_url", base_url="https://example.com/forum/")
        is None
    )
    assert (
        apply_transform(
            "http://[invalid", "resolve_relative_url", base_url="https://example.com/forum/"
        )
        is None
    )
    assert apply_transform("/t/123", "resolve_relative_url") == "/t/123"

    assert apply_transform("post-987", "regex_group", pattern=r"post-(\d+)") == "987"
    assert apply_transform("post-987", "regex_group", pattern=r"\d+") == "987"
    assert apply_transform("no-digits", "regex_group", pattern=r"(\d+)") is None
    assert apply_transform("post-987", "regex_group", pattern="[unclosed") is None
    assert apply_transform("post-987", "regex_group", pattern=None) is None

    assert apply_transform("2026-03-01T00:00:00Z", "parse_iso_or_fuzzy_utc") == datetime(
        2026, 3, 1, 0, 0, tzinfo=UTC
    )
    assert apply_transform("4.75", "to_float") == 4.75
    assert apply_transform("value", "nonexistent_transform") is None


def test_extract_field_from_mapping_runs_transform_inside_fallback_loop() -> None:
    date_selector = FieldSelector(
        expr=("json:$.bad_date", "json:$.created_at"),
        transform="parse_iso_or_fuzzy_utc",
    )
    payload_date = {"bad_date": "not-a-timestamp", "created_at": "2026-03-01T10:00:00Z"}
    assert extract_field_from_mapping(payload_date, date_selector) == datetime(
        2026, 3, 1, 10, 0, tzinfo=UTC
    )

    float_selector = FieldSelector(
        expr=("json:$.primary_score", "json:$.fallback_score"),
        transform="to_float",
    )
    assert extract_field_from_mapping(
        {"primary_score": "NaN", "fallback_score": "9.5"}, float_selector
    ) == 9.5
    assert (
        extract_field_from_mapping({"primary_score": 0, "fallback_score": 5}, float_selector) == 0.0
    )

    regex_selector = FieldSelector(
        expr=("json:$.slug", "json:$.url"),
        transform="regex_group",
        pattern=r"id=(\d+)",
    )
    assert (
        extract_field_from_mapping(
            {"slug": "missing", "url": "https://x.test/?id=55"}, regex_selector
        )
        == "55"
    )

    url_selector = FieldSelector(
        expr=("json:$.canonical", "json:$.relative"),
        transform="resolve_relative_url",
    )
    assert (
        extract_field_from_mapping(
            {"canonical": "   ", "relative": "/posts/42"},
            url_selector,
            base_url="https://forum.example.com",
        )
        == "https://forum.example.com/posts/42"
    )

    plain_selector = FieldSelector(expr=("json:$.blank", "json:$.title"))
    assert extract_field_from_mapping({"blank": "   ", "title": "Valid Title"}, plain_selector) == (
        "Valid Title"
    )


def test_non_scalar_json_coerces_to_none_and_falls_back() -> None:
    for transform in ("strip", "to_str", "strip_html", "resolve_relative_url"):
        expected = (
            "https://example.com/valid-value"
            if transform == "resolve_relative_url"
            else "valid-value"
        )
        for bad_val in (True, False, {"html": "<p>x</p>"}, ["a", "b"]):
            assert apply_transform(bad_val, transform, base_url="https://example.com") is None
            sel = FieldSelector(expr=("json:$.primary", "json:$.fallback"), transform=transform)
            assert (
                extract_field_from_mapping(
                    {"primary": bad_val, "fallback": "valid-value"},
                    sel,
                    base_url="https://example.com",
                )
                == expected
            )

    regex_selector = FieldSelector(
        expr=("json:$.primary", "json:$.fallback"),
        transform="regex_group",
        pattern=r"id=(\d+)",
    )
    for bad_val in (False, {"id": "12"}, ["id=12"]):
        assert apply_transform(bad_val, "regex_group", pattern=r"id=(\d+)") is None
        assert (
            extract_field_from_mapping(
                {"primary": bad_val, "fallback": "item?id=99"}, regex_selector
            )
            == "99"
        )


def test_optional_coercion_helpers() -> None:
    assert as_optional_str("  hello ") == "hello"
    assert as_optional_str(123) == "123"
    assert as_optional_str("   ") is None
    assert as_optional_str(True) is None
    assert as_optional_str({"a": 1}) is None
    assert as_optional_str(["a"]) is None

    assert as_optional_datetime("2026-03-01T00:00:00Z") == datetime(2026, 3, 1, 0, 0, tzinfo=UTC)
    assert as_optional_datetime("bad") is None

    assert as_optional_float("3.25") == 3.25
    assert as_optional_float(True) is None
