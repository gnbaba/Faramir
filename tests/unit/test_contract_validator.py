from __future__ import annotations

import math
from datetime import UTC, datetime, timedelta

from faramir.domain.contracts import DataContract, FieldRule, VolumeBaseline, VolumeRule
from faramir.domain.enums import ExpectedFieldType
from faramir.domain.models import RawMention
from faramir.domain.schemas import PRESET_SCHEMAS, ExtractionPreset
from faramir.harness.validator import DataContractValidator
from faramir.ports.quality import ContractValidator

NOW = datetime(2026, 3, 20, 12, 0, tzinfo=UTC)


def _raw(**overrides: object) -> RawMention:
    payload: dict[str, object] = {
        "source_id": "hn-main",
        "selector_version": "1.0.0",
        "fetched_at": NOW,
        "external_id": "item-1",
        "canonical_url": "https://news.ycombinator.com/item?id=1",
        "published_at": NOW - timedelta(minutes=5),
        "title": "Hello world",
        "body": "Valid mention body content",
        "rating": 80.0,
    }
    payload.update(overrides)
    return RawMention.model_validate(payload)


def _baseline(*, run_count: int = 5, median_items: float = 10.0) -> VolumeBaseline:
    return VolumeBaseline(
        source_id="hn-main",
        window_days=7,
        run_count=run_count,
        median_items=median_items,
    )


def test_not_modified_waiver_and_protocol_compliance() -> None:
    validator = DataContractValidator(clock=lambda: NOW)
    assert isinstance(validator, ContractValidator)

    contract = DataContract(
        source_id="hn-main",
        volume_rule=VolumeRule(allow_zero_items=False),
    )
    report = validator.validate([], contract, _baseline(), all_not_modified=True)
    assert report.passed is True
    assert report.item_count == 0
    assert report.violations == ()


def test_zero_item_failure_vs_allow_zero_items_without_zero_division() -> None:
    validator = DataContractValidator(clock=lambda: NOW)
    strict_contract = DataContract(
        source_id="hn-main",
        field_rules=(
            FieldRule(
                field_name="body",
                expected_type=ExpectedFieldType.STR,
                required=True,
            ),
        ),
        volume_rule=VolumeRule(allow_zero_items=False, min_baseline_runs=1),
    )
    fail_report = validator.validate(
        [], strict_contract, _baseline(run_count=5, median_items=0.0)
    )
    assert fail_report.passed is False
    assert fail_report.item_count == 0
    assert [v.rule_name for v in fail_report.violations] == ["zero_items"]

    permissive_contract = DataContract(
        source_id="hn-main",
        volume_rule=VolumeRule(allow_zero_items=True),
    )
    pass_report = validator.validate([], permissive_contract, _baseline())
    assert pass_report.passed is True
    assert pass_report.item_count == 0


def test_cold_start_skips_volume_check_and_rolling_drop_triggers_violation() -> None:
    validator = DataContractValidator(clock=lambda: NOW)
    contract = DataContract(
        source_id="hn-main",
        volume_rule=VolumeRule(window_days=7, min_baseline_runs=3, min_ratio_to_baseline=0.25),
    )
    items = [_raw(external_id=f"id-{i}") for i in range(2)]

    cold_report = validator.validate(items, contract, _baseline(run_count=2, median_items=100.0))
    assert cold_report.passed is True

    drop_report = validator.validate(items, contract, _baseline(run_count=5, median_items=20.0))
    assert drop_report.passed is False
    assert len(drop_report.violations) == 1
    violation = drop_report.violations[0]
    assert violation.rule_name == "volume_drop"
    assert violation.observed == 0.1
    assert violation.expected == 0.25


def test_null_rate_drift_treats_whitespace_as_null_and_enforces_required() -> None:
    validator = DataContractValidator(clock=lambda: NOW)
    contract = DataContract(
        source_id="hn-main",
        field_rules=(
            FieldRule(
                field_name="title",
                expected_type=ExpectedFieldType.STR,
                required=False,
                max_null_rate=0.25,
            ),
            FieldRule(
                field_name="body",
                expected_type=ExpectedFieldType.STR,
                required=True,
                max_null_rate=0.5,
            ),
        ),
    )
    items = [
        _raw(external_id="1", title="   ", body="ok"),
        _raw(external_id="2", title=None, body=" \t\n "),
    ]
    report = validator.validate(items, contract, _baseline(run_count=0))
    assert report.passed is False
    assert report.null_rates == {"title": 1.0, "body": 0.5}
    by_field = {v.field_name: v for v in report.violations}
    assert by_field["title"].rule_name == "max_null_rate"
    assert by_field["title"].expected == 0.25
    assert by_field["body"].rule_name == "max_null_rate"
    assert by_field["body"].expected == 0.0


def test_field_type_and_constraint_violations_summarized_once_per_check_type() -> None:
    validator = DataContractValidator(clock=lambda: NOW, max_future_skew_seconds=300.0)
    contract = DataContract(
        source_id="hn-main",
        field_rules=(
            FieldRule(
                field_name="external_id",
                expected_type=ExpectedFieldType.STR,
                min_value=4.0,
                max_value=10.0,
                pattern=r"^id-\d+$",
            ),
            FieldRule(field_name="canonical_url", expected_type=ExpectedFieldType.URL),
            FieldRule(field_name="published_at", expected_type=ExpectedFieldType.DATETIME_UTC),
            FieldRule(
                field_name="rating",
                expected_type=ExpectedFieldType.FLOAT,
                min_value=0.0,
                max_value=100.0,
            ),
        ),
    )
    bad_bool_rating = _raw(
        external_id="x",
        canonical_url="/bad",
        published_at=NOW + timedelta(minutes=10),
    ).model_copy(update={"rating": True})
    nan_rating = _raw(external_id="y", canonical_url="/bad-2", rating=math.nan)
    inf_rating = _raw(external_id="id-123", rating=math.inf)
    neg_inf_rating = _raw(external_id="id-124", rating=-math.inf)
    out_of_bounds_rating = _raw(external_id="id-125", rating=150.0)
    too_long_id = _raw(external_id="id-12345678901")

    report = validator.validate(
        [
            bad_bool_rating,
            nan_rating,
            inf_rating,
            neg_inf_rating,
            out_of_bounds_rating,
            too_long_id,
        ],
        contract,
        _baseline(run_count=0),
    )
    assert report.passed is False
    keys = [(v.field_name, v.rule_name) for v in report.violations]
    assert len(keys) == len(set(keys))
    assert ("external_id", "min_length") in keys
    assert ("external_id", "max_length") in keys
    assert ("external_id", "pattern_mismatch") in keys
    assert ("canonical_url", "invalid_url") in keys
    assert ("published_at", "future_skew") in keys
    assert ("rating", "type_mismatch") in keys
    assert ("rating", "value_bounds") in keys


def test_int_field_rejects_bool_and_enforces_bounds() -> None:
    validator = DataContractValidator(clock=lambda: NOW)
    contract = DataContract(
        source_id="hn-main",
        field_rules=(
            FieldRule(
                field_name="rating",
                expected_type=ExpectedFieldType.INT,
                min_value=1.0,
                max_value=5.0,
            ),
        ),
    )
    bool_val = _raw().model_copy(update={"rating": False})
    low_int = _raw(external_id="2").model_copy(update={"rating": 0})
    report = validator.validate([bool_val, low_int], contract, _baseline(run_count=0))
    assert report.passed is False
    rules = {(v.field_name, v.rule_name) for v in report.violations}
    assert rules == {("rating", "type_mismatch"), ("rating", "value_bounds")}


def test_unrounded_null_rate_catches_tiny_breach_and_truncates_observed_strings() -> None:
    validator = DataContractValidator(clock=lambda: NOW)
    contract = DataContract(
        source_id="hn-main",
        field_rules=(
            FieldRule(field_name="body", expected_type=ExpectedFieldType.STR, required=True),
        ),
    )
    items = [_raw(external_id="ok")] * 24_999 + [_raw(external_id="missing", body=None)]
    report = validator.validate(items, contract, _baseline(run_count=0))
    assert report.passed is False
    assert report.null_rates == {"body": 0.0}
    assert len(report.violations) == 1
    assert report.violations[0].rule_name == "max_null_rate"
    assert report.violations[0].observed == 1 / 25_000

    trunc_contract = DataContract(
        source_id="hn-main",
        field_rules=(
            FieldRule(field_name="title", expected_type=ExpectedFieldType.STR, pattern=r"^ok$"),
            FieldRule(field_name="canonical_url", expected_type=ExpectedFieldType.URL),
        ),
    )
    long_bad = "x" * 350
    trunc_report = validator.validate(
        [_raw(title=long_bad, canonical_url=f"bad://{long_bad}")],
        trunc_contract,
        _baseline(run_count=0),
    )
    assert trunc_report.passed is False
    by_rule = {v.rule_name: v for v in trunc_report.violations}
    assert isinstance(by_rule["pattern_mismatch"].observed, str)
    assert len(by_rule["pattern_mismatch"].observed) == 200
    assert isinstance(by_rule["invalid_url"].observed, str)
    assert len(by_rule["invalid_url"].observed) == 200


def test_schema_aware_validation_for_article_and_product_presets() -> None:
    validator = DataContractValidator(clock=lambda: NOW)
    legacy_forum_contract = DataContract(
        source_id="catalog-src",
        field_rules=(
            FieldRule(field_name="body", expected_type=ExpectedFieldType.STR, required=True),
            FieldRule(
                field_name="published_at",
                expected_type=ExpectedFieldType.DATETIME_UTC,
                required=True,
            ),
        ),
    )

    # Article batch without body or published_at passes under article preset
    article_item = _raw(
        external_id=None,
        body=None,
        published_at=None,
        title="Next.js 16 Release",
        canonical_url="https://vercel.com/changelog/nextjs-16",
        schema_preset="article",
        extra_fields={"summary": "Release notes"},
    )
    article_report = validator.validate(
        [article_item],
        legacy_forum_contract,
        _baseline(run_count=0),
        extraction_schema=PRESET_SCHEMAS[ExtractionPreset.ARTICLE],
    )
    assert article_report.passed is True
    assert article_report.null_rates["title"] == 0.0
    assert article_report.null_rates["url"] == 0.0

    # Product batch passes with required title, url, price (no body/published_at needed)
    product_item = _raw(
        external_id=None,
        body=None,
        published_at=None,
        title="A Light in the Attic",
        canonical_url="https://books.toscrape.com/catalogue/a-light/index.html",
        schema_preset="product",
        extra_fields={"price": 51.77, "availability": "In stock"},
    )
    product_ok = validator.validate(
        [product_item],
        legacy_forum_contract,
        _baseline(run_count=0),
        extraction_schema=PRESET_SCHEMAS[ExtractionPreset.PRODUCT],
    )
    assert product_ok.passed is True
    assert product_ok.null_rates["price"] == 0.0

    # Product batch quarantines when required price is missing/None
    product_missing_price = product_item.model_copy(
        update={"extra_fields": {"price": None, "availability": "In stock"}}
    )
    product_fail = validator.validate(
        [product_missing_price],
        legacy_forum_contract,
        _baseline(run_count=0),
        extraction_schema=PRESET_SCHEMAS[ExtractionPreset.PRODUCT],
    )
    assert product_fail.passed is False
    assert product_fail.null_rates["price"] == 1.0
    assert any(
        v.field_name == "price" and v.rule_name == "max_null_rate" for v in product_fail.violations
    )

