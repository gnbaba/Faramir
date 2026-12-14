from __future__ import annotations

import pytest
from pydantic import ValidationError

from faramir.connectors.transforms import _TRANSFORMS, apply_transform
from faramir.domain.contracts import ContractReport, ContractViolation, FieldRule
from faramir.domain.enums import (
    ConnectorType,
    ExpectedFieldType,
    PaginationMode,
    ParserEngine,
)
from faramir.domain.exceptions import SelectorConfigError
from faramir.domain.selectors import (
    ALLOWED_TRANSFORMS,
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

