from __future__ import annotations

import pytest
from pydantic import ValidationError

from faramir.connectors.static_html.parser import StaticHtmlParser
from faramir.connectors.transforms import _TRANSFORMS, apply_transform
from faramir.domain.contracts import ContractReport, ContractViolation, FieldRule
from faramir.domain.enums import (
    ConnectorTier,
    ConnectorType,
    ExpectedFieldType,
    PaginationMode,
    ParserEngine,
)
from faramir.domain.exceptions import SelectorConfigError
from faramir.domain.models import RawDocument, SourceConfig
from faramir.domain.selectors import (
    ALLOWED_TRANSFORMS,
    DetailPageSpec,
    FieldSelector,
    PaginationSpec,
    SelectorConfig,
    SelectorVersionRecord,
    build_versioned_id,
    compute_spec_hash,
)
from faramir.infrastructure.config import parse_selector_yaml


def test_selector_config_prefix_validation() -> None:
    cfg = SelectorConfig(
        version="1.0.0",
        connector_type=ConnectorType.STATIC_HTML,
        engine=ParserEngine.PARSEL_HTML,
        item_selector="css:article.post",
        fields={
            "title": FieldSelector(expr=("xpath:.//h2/text()", "json:$.title")),
        },
    )
    assert cfg.item_selector == "css:article.post"

    for bad_selector in ("article.post", "regex:foo", "css:   ", "xpath:", "json: "):
        with pytest.raises(ValidationError):
            SelectorConfig(
                version="1.0.0",
                connector_type=ConnectorType.STATIC_HTML,
                engine=ParserEngine.PARSEL_HTML,
                item_selector=bad_selector,
                fields={"title": FieldSelector(expr=("css:h2",))},
            )


def test_selector_version_record_and_idempotent_version_id() -> None:
    spec_yaml = "version: 1.2.0\nitem_selector: css:div.row\n"
    spec = SelectorConfig(
        version="1.2.0",
        connector_type=ConnectorType.STATIC_HTML,
        engine=ParserEngine.PARSEL_HTML,
        item_selector="css:div.row",
        fields={"body": FieldSelector(expr=("css:p",))},
    )
    expected_hash = compute_spec_hash(spec_yaml)
    record = SelectorVersionRecord.from_spec(
        source_id="product-hunt",
        spec=spec,
        spec_yaml=spec_yaml,
    )
    assert record.spec_hash == expected_hash
    assert record.version == f"1.2.0+{expected_hash[:8]}"
    assert build_versioned_id(record.version, expected_hash) == record.version

    with pytest.raises(ValueError):
        build_versioned_id("v1", "not-hex!!")


def test_field_selector_regex_group_validation() -> None:
    valid = FieldSelector(
        expr=("css:a::attr(href)",),
        transform="regex_group",
        pattern=r"id=(\d+)",
    )
    assert valid.pattern == r"id=(\d+)"

    with pytest.raises(ValidationError):
        FieldSelector(expr=("css:a",), transform="regex_group", pattern=None)

    with pytest.raises(ValidationError):
        FieldSelector(expr=("css:a",), transform="regex_group", pattern="")

    with pytest.raises(ValidationError):
        FieldSelector(expr=("css:a",), transform="regex_group", pattern="[unclosed")


def test_pagination_spec_dependencies() -> None:
    assert PaginationSpec(mode=PaginationMode.NONE).mode == PaginationMode.NONE
    assert (
        PaginationSpec(
            mode=PaginationMode.NEXT_LINK,
            next_selector="css:a.next::attr(href)",
        ).next_selector
        == "css:a.next::attr(href)"
    )
    assert (
        PaginationSpec(mode=PaginationMode.PAGE_PARAM, param_name="page").param_name == "page"
    )
    assert (
        PaginationSpec(mode=PaginationMode.CURSOR, param_name="after").param_name == "after"
    )

    with pytest.raises(ValidationError):
        PaginationSpec(mode=PaginationMode.NEXT_LINK)

    with pytest.raises(ValidationError):
        PaginationSpec(mode=PaginationMode.NEXT_LINK, next_selector="a.next")

    with pytest.raises(ValidationError):
        PaginationSpec(mode=PaginationMode.PAGE_PARAM)

    with pytest.raises(ValidationError):
        PaginationSpec(mode=PaginationMode.CURSOR, param_name="  ")


def test_field_rule_and_contract_report_invariants() -> None:
    rule = FieldRule(
        field_name="rating",
        expected_type=ExpectedFieldType.FLOAT,
        min_value=0.0,
        max_value=100.0,
    )
    assert rule.min_value == 0.0

    with pytest.raises(ValidationError):
        FieldRule(
            field_name="rating",
            expected_type=ExpectedFieldType.FLOAT,
            min_value=10.0,
            max_value=5.0,
        )

    violation = ContractViolation(rule_name="null_rate", message="Too many nulls")
    assert ContractReport(passed=True).passed is True
    assert ContractReport(passed=False, violations=(violation,)).passed is False

    with pytest.raises(ValidationError):
        ContractReport(passed=True, violations=(violation,))

    with pytest.raises(ValidationError):
        ContractReport(passed=False, violations=())


def test_allowed_transforms_sync_and_strict_field_selector_validation() -> None:
    assert set(_TRANSFORMS) == ALLOWED_TRANSFORMS
    assert apply_transform("£51.77", "unknown") is None

    with pytest.raises(ValidationError, match="Unknown transform 'strip_price'"):
        FieldSelector(expr=("css:.price_color::text",), transform="strip_price")

    bad_yaml = (
        "version: '1.0.0'\n"
        "connector_type: static_html\n"
        "engine: parsel_html\n"
        "tier: 2\n"
        "item_selector: 'css:article.product_pod'\n"
        "extra_fields:\n"
        "  price:\n"
        "    expr:\n"
        "      - 'css:.price_color::text'\n"
        "    transform: strip_price\n"
    )
    with pytest.raises(SelectorConfigError, match="strip_price"):
        parse_selector_yaml(bad_yaml)


def test_detail_page_spec_validation_and_parser_canonical_url_fallback() -> None:
    from datetime import UTC, datetime

    valid = DetailPageSpec(
        link_selector="css:article h2 a::attr(href)",
        max_detail_pages=25,
        url_pattern=r"/products/\d+$",
    )
    assert valid.same_origin_only is True
    assert valid.skip_known_urls is True

    for bad_link in ("", "   ", "article a", "css:   "):
        with pytest.raises(ValidationError):
            DetailPageSpec(link_selector=bad_link)

    for bad_cap in (0, -1, 201):
        with pytest.raises(ValidationError):
            DetailPageSpec(link_selector="css:a::attr(href)", max_detail_pages=bad_cap)

    for bad_pattern in ("", "   ", "[unclosed", r"(a+)+", "a" * 257):
        with pytest.raises(ValidationError):
            DetailPageSpec(link_selector="css:a::attr(href)", url_pattern=bad_pattern)

    with pytest.raises(ValidationError):
        DetailPageSpec.model_validate(
            {"link_selector": "css:a::attr(href)", "unknown_key": True}
        )

    source = SourceConfig(
        source_id="detail-src",
        connector_type=ConnectorType.STATIC_HTML,
        base_url="https://example.com/list",
    )
    doc = RawDocument(
        url="https://example.com/products/42#reviews",
        status_code=200,
        content_type="text/html; charset=utf-8",
        body="<main><h1>Product 42</h1><p>Full description</p></main>",
        fetched_at=datetime(2026, 12, 15, 12, 0, tzinfo=UTC),
    )
    base_spec = SelectorConfig(
        version="1.0.0",
        connector_type=ConnectorType.STATIC_HTML,
        tier=ConnectorTier.STATIC_HTML,
        engine=ParserEngine.PARSEL_HTML,
        item_selector="css:main",
        fields={
            "title": FieldSelector(expr=("css:h1::text",)),
            "body": FieldSelector(expr=("css:p::text",)),
        },
    )
    parser = StaticHtmlParser()

    # Without detail_page, missing canonical_url stays None
    no_detail = parser.parse(doc, source, base_spec)
    assert len(no_detail) == 1
    assert no_detail[0].canonical_url is None

    # With detail_page, missing canonical_url falls back to fragment-stripped doc.url
    with_detail = parser.parse(doc, source, base_spec.model_copy(update={"detail_page": valid}))
    assert len(with_detail) == 1
    assert with_detail[0].canonical_url == "https://example.com/products/42"


