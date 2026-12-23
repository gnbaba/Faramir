from __future__ import annotations

import json
from collections.abc import Mapping
from datetime import UTC, datetime
from pathlib import Path

import pytest

from faramir.connectors import build_default_registry
from faramir.domain.enums import ConnectorType
from faramir.domain.models import RawDocument, SourceConfig
from faramir.harness import GoldenFixtureRunner, load_fixture_manifest
from faramir.infrastructure.config import load_data_contract, load_selector_config

_REPO_ROOT = Path(__file__).resolve().parents[2]
_FIXTURES_DIR = _REPO_ROOT / "tests" / "fixtures"
_FIXED_NOW = datetime(2026, 12, 13, 12, 0, tzinfo=UTC)


class _DummyFetcher:
    def fetch(self, url: str, *, headers: Mapping[str, str] | None = None) -> RawDocument:
        raise AssertionError(f"GoldenFixtureRunner must stay offline; unexpected fetch: {url}")


_LAUNCH_FIXTURES: tuple[tuple[ConnectorType, str, str, str], ...] = (
    (
        ConnectorType.DISCOURSE,
        "discourse",
        "discourse/posts.json",
        "https://forum.example.org",
    ),
    (
        ConnectorType.HACKER_NEWS,
        "hacker_news",
        "hacker_news/algolia_search.json",
        "https://hn.algolia.com/api/v1/search_by_date",
    ),
    (
        ConnectorType.JSON_API,
        "json_api",
        "json_api/items.json",
        "https://api.example.com/v1/items",
    ),
    (
        ConnectorType.RSS_ATOM,
        "rss_atom",
        "rss_atom/sample_feed.xml",
        "https://blog.example.com/feed.xml",
    ),
    (
        ConnectorType.STATIC_HTML,
        "static_html",
        "static_html/directory_page.html",
        "https://reviews.example.com/directory",
    ),
)


def test_golden_fixture_suite_passes_all_five_connectors() -> None:
    registry = build_default_registry()
    runner = GoldenFixtureRunner(clock=lambda: _FIXED_NOW)
    fetcher = _DummyFetcher()
    results = []

    for conn_type, fixture_dir, input_subpath, base_url in _LAUNCH_FIXTURES:
        connector = registry.create(conn_type, fetcher)
        selector_cfg, _ = load_selector_config(registry.get_default_selector_path(conn_type))
        contract = load_data_contract(registry.get_default_contract_path(conn_type))
        source = SourceConfig(
            source_id=contract.source_id,
            connector_type=conn_type,
            base_url=base_url,
        )
        res = runner.verify_case(
            name=fixture_dir,
            input_path=_FIXTURES_DIR / input_subpath,
            expected_path=_FIXTURES_DIR / fixture_dir / "expected.json",
            parser=connector.parser,
            source=source,
            selector_config=selector_cfg,
            contract=contract,
        )
        assert res.structural_passed is True, f"{fixture_dir} structural failed: {res.errors}"
        assert res.contract_passed is True, f"{fixture_dir} contract failed: {res.errors}"
        assert res.semantic_passed is True, f"{fixture_dir} semantic failed: {res.errors}"
        assert res.passed is True, f"{fixture_dir} failed: {res.errors}"
        assert res.item_count >= 3
        results.append(res)

    suite = runner.verify_suite(results)
    assert suite.passed is True
    assert len(suite.results) == 5
    assert runner.verify_suite(()).passed is False


def test_golden_fixture_broken_selector_fails_all_three_checks_without_index_error() -> None:
    registry = build_default_registry()
    connector = registry.create(ConnectorType.STATIC_HTML, _DummyFetcher())
    selector_cfg, _ = load_selector_config(
        registry.get_default_selector_path(ConnectorType.STATIC_HTML)
    )
    broken_cfg = selector_cfg.model_copy(update={"item_selector": "css:article.does-not-exist"})
    contract = load_data_contract(registry.get_default_contract_path(ConnectorType.STATIC_HTML))
    source = SourceConfig(
        source_id=contract.source_id,
        connector_type=ConnectorType.STATIC_HTML,
        base_url="https://reviews.example.com/directory",
    )

    runner = GoldenFixtureRunner(clock=lambda: _FIXED_NOW)
    res = runner.verify_case(
        name="static_html_broken",
        input_path=_FIXTURES_DIR / "static_html" / "directory_page.html",
        expected_path=_FIXTURES_DIR / "static_html" / "expected.json",
        parser=connector.parser,
        source=source,
        selector_config=broken_cfg,
        contract=contract,
    )
    assert res.item_count == 0
    assert res.structural_passed is False
    assert res.contract_passed is False
    assert res.semantic_passed is False
    assert res.passed is False
    assert any("semantic:" in err for err in res.errors)


def test_golden_fixture_defensive_semantic_checks_and_clock_sync(tmp_path: Path) -> None:
    registry = build_default_registry()
    connector = registry.create(ConnectorType.STATIC_HTML, _DummyFetcher())
    selector_cfg, _ = load_selector_config(
        registry.get_default_selector_path(ConnectorType.STATIC_HTML)
    )
    contract = load_data_contract(registry.get_default_contract_path(ConnectorType.STATIC_HTML))
    source = SourceConfig(
        source_id=contract.source_id,
        connector_type=ConnectorType.STATIC_HTML,
        base_url="https://reviews.example.com/directory",
    )
    html_path = _FIXTURES_DIR / "static_html" / "directory_page.html"

    # Sparse expected_item + naive ISO datetime normalizes cleanly to UTC.
    sparse_expected = tmp_path / "sparse.json"
    sparse_expected.write_text(
        json.dumps(
            {
                "source_url": "https://reviews.example.com/directory",
                "content_type": "text/html; charset=utf-8",
                "min_expected_items": 1,
                "semantic_fields": ["external_id", "published_at", "rating"],
                "expected_items": [
                    {
                        "external_id": "rev-101",
                        "published_at": "2026-12-10T14:30:00",
                    }
                ],
            }
        ),
        encoding="utf-8",
    )
    runner = GoldenFixtureRunner(clock=lambda: _FIXED_NOW)
    sparse_res = runner.verify_case(
        name="sparse_ok",
        input_path=html_path,
        expected_path=sparse_expected,
        parser=connector.parser,
        source=source,
        selector_config=selector_cfg,
        contract=contract,
    )
    assert sparse_res.passed is True, sparse_res.errors

    # Unknown semantic field, malformed ISO date, and value mismatch produce clean errors.
    bad_expected = tmp_path / "bad_semantic.json"
    bad_expected.write_text(
        json.dumps(
            {
                "source_url": "https://reviews.example.com/directory",
                "content_type": "text/html; charset=utf-8",
                "min_expected_items": 1,
                "semantic_fields": ["external_id", "published_at", "nonexistent_field"],
                "expected_items": [
                    {
                        "external_id": "wrong-id",
                        "published_at": "not-an-iso-date",
                        "nonexistent_field": "abc",
                    }
                ],
            }
        ),
        encoding="utf-8",
    )
    bad_res = runner.verify_case(
        name="bad_semantic",
        input_path=html_path,
        expected_path=bad_expected,
        parser=connector.parser,
        source=source,
        selector_config=selector_cfg,
        contract=contract,
    )
    assert bad_res.structural_passed is False
    assert bad_res.semantic_passed is False
    assert bad_res.passed is False
    assert any("invalid expected ISO datetime" in err for err in bad_res.errors)
    assert any("nonexistent_field" in err for err in bad_res.errors)
    assert any("wrong-id" in err for err in bad_res.errors)

    # Injected clock synchronizes fetched_at and DataContractValidator future_skew check.
    past_clock = datetime(2026, 12, 1, 0, 0, tzinfo=UTC)
    skew_runner = GoldenFixtureRunner(clock=lambda: past_clock)
    skew_res = skew_runner.verify_case(
        name="clock_sync",
        input_path=html_path,
        expected_path=sparse_expected,
        parser=connector.parser,
        source=source,
        selector_config=selector_cfg,
        contract=contract,
    )
    assert skew_res.contract_passed is False
    assert any("Exceeds future skew" in err for err in skew_res.errors)


def test_load_fixture_manifest_rejects_malformed_json(tmp_path: Path) -> None:
    bad_json = tmp_path / "broken.json"
    bad_json.write_text("{not valid json", encoding="utf-8")
    with pytest.raises(ValueError, match="Failed to read fixture manifest"):
        load_fixture_manifest(bad_json)

    missing_keys = tmp_path / "missing.json"
    missing_keys.write_text(json.dumps({"source_url": "https://example.com"}), encoding="utf-8")
    with pytest.raises(ValueError, match="content_type"):
        load_fixture_manifest(missing_keys)
