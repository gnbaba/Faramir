from __future__ import annotations

import json
from collections.abc import Mapping
from contextlib import AbstractContextManager
from datetime import UTC, datetime
from pathlib import Path
from types import TracebackType

import pytest
from pydantic import ValidationError
from typer.testing import CliRunner

from faramir.connectors.discovery import DiscoveryPreview, SourceDiscoveryService
from faramir.connectors.registry import build_default_registry
from faramir.connectors.static_html.embedded_state import (
    discover_embedded_state_candidate,
    extract_json_ld_entities,
    extract_script_id_json,
    extract_window_var_json,
)
from faramir.connectors.static_html.parser import StaticHtmlParser
from faramir.domain.contracts import DataContract, VolumeBaseline
from faramir.domain.enums import ConnectorTier, ConnectorType, ParserEngine
from faramir.domain.exceptions import FetchError
from faramir.domain.models import RawDocument, SourceConfig
from faramir.domain.schemas import (
    ExtractionFieldSpec,
    ExtractionFieldType,
    ExtractionPreset,
    resolve_extraction_schema,
)
from faramir.domain.selectors import (
    EmbeddedStateConfig,
    EmbeddedStateKind,
    FieldSelector,
    SelectorConfig,
)
from faramir.harness.validator import DataContractValidator
from faramir.infrastructure.config import (
    load_app_config,
    load_data_contract,
    load_selector_config,
    parse_selector_yaml,
)
from faramir.interfaces.bootstrap import (
    append_source_to_config,
    build_initial_config_yaml,
    build_source_config_from_preview,
    resolve_source_contract,
    resolve_source_selector_path,
)
from faramir.interfaces.cli import app as cli_app

NOW = datetime(2026, 12, 24, 12, 0, tzinfo=UTC)


class _DictFetcher:
    def __init__(self, responses: Mapping[str, RawDocument]) -> None:
        self._responses = dict(responses)

    def fetch(self, url: str, *, headers: Mapping[str, str] | None = None) -> RawDocument:
        if url not in self._responses:
            raise FetchError(url, "Not found", status_code=404)
        return self._responses[url]


def _default_spec_loader(
    connector_type: ConnectorType,
    source_id: str,
) -> tuple[SelectorConfig, DataContract]:
    registry = build_default_registry()
    spec, _ = load_selector_config(registry.get_default_selector_path(connector_type))
    contract = load_data_contract(
        registry.get_default_contract_path(connector_type),
        source_id=source_id,
    )
    return spec, contract


def _html_doc(url: str, body: str) -> RawDocument:
    return RawDocument(
        url=url,
        status_code=200,
        content_type="text/html; charset=utf-8",
        body=body,
        fetched_at=NOW,
    )


def _make_discovery_service(url: str, html: str) -> SourceDiscoveryService:
    return SourceDiscoveryService(
        fetcher=_DictFetcher({url: _html_doc(url, html)}),
        registry=build_default_registry(),
        validator=DataContractValidator(clock=lambda: NOW),
        default_spec_loader=_default_spec_loader,
    )


def test_jsonld_itemlist_products_discover_parse_and_yaml_round_trip() -> None:
    url = "https://shop.example.com/catalog"
    ld = {
        "@context": "https://schema.org",
        "@graph": [
            {"@type": "Organization", "name": "Shop Example"},
            {
                "@type": "ItemList",
                "itemListElement": [
                    {
                        "@type": "ListItem",
                        "position": 1,
                        "url": "https://shop.example.com/p/widget-a",
                        "item": {
                            "@type": "Product",
                            "name": "Widget Alpha",
                            "sku": "SKU-001",
                            "description": "Precision widget alpha",
                            "offers": {
                                "@type": "Offer",
                                "price": "49.99",
                                "priceCurrency": "USD",
                                "availability": "https://schema.org/InStock",
                            },
                        },
                    },
                    {
                        "@type": "ListItem",
                        "position": 2,
                        "item": {
                            "@type": "Product",
                            "name": "Widget Beta",
                            "url": "https://shop.example.com/p/widget-b",
                            "sku": "SKU-002",
                            "description": "Precision widget beta",
                            "offers": {
                                "@type": "Offer",
                                "price": "79.50",
                                "priceCurrency": "USD",
                                "availability": "https://schema.org/InStock",
                            },
                        },
                    },
                ],
            },
        ],
    }
    html = (
        "<!doctype html><html><head>"
        f'<script type="application/ld+json">{json.dumps(ld)}</script>'
        "</head><body><div id='app'>Loading...</div></body></html>"
    )

    service = _make_discovery_service(url, html)
    preview = service.discover(url, preset=ExtractionPreset.PRODUCT)
    assert preview.contract_passed is True
    assert preview.connector_type == ConnectorType.STATIC_HTML
    assert preview.custom_selector_yaml is not None
    assert any("embedded json_ld state" in note for note in preview.notes)

    reparsed_spec = parse_selector_yaml(preview.custom_selector_yaml)
    assert reparsed_spec.embedded_state is not None
    assert reparsed_spec.embedded_state.kind == EmbeddedStateKind.JSON_LD
    assert reparsed_spec.embedded_state.schema_types == ("Product",)

    source = SourceConfig(
        source_id="shop-example-com",
        connector_type=ConnectorType.STATIC_HTML,
        base_url=url,
        preset=ExtractionPreset.PRODUCT,
    )
    parsed = StaticHtmlParser().parse(_html_doc(url, html), source, reparsed_spec)
    assert len(parsed) == 2
    assert parsed[0].title == "Widget Alpha"
    assert parsed[0].canonical_url == "https://shop.example.com/p/widget-a"
    assert parsed[0].extra_fields["price"] == 49.99
    assert parsed[1].title == "Widget Beta"
    assert parsed[1].extra_fields["price"] == 79.5


def test_jsonld_job_postings_and_news_articles_round_trip() -> None:
    jobs_url = "https://careers.example.com/openings"
    jobs_ld = [
        {
            "@type": "JobPosting",
            "title": "Senior Backend Engineer",
            "url": "https://careers.example.com/jobs/1",
            "datePosted": "2026-12-20T10:00:00Z",
            "description": "Build distributed ingestion pipelines.",
            "hiringOrganization": {"@type": "Organization", "name": "Acme Labs"},
            "jobLocation": {
                "@type": "Place",
                "address": {"addressLocality": "Remote", "addressCountry": "US"},
            },
        },
        {
            "@type": "JobPosting",
            "title": "Staff Data Engineer",
            "url": "https://careers.example.com/jobs/2",
            "datePosted": "2026-12-21T10:00:00Z",
            "description": "Own PostgreSQL analytics storage.",
            "hiringOrganization": {"@type": "Organization", "name": "Acme Labs"},
        },
    ]
    jobs_html = (
        "<html><head>"
        f'<script type="application/ld+json; charset=utf-8">{json.dumps(jobs_ld)}</script>'
        "</head><body><main>Jobs</main></body></html>"
    )
    jobs_preview = _make_discovery_service(jobs_url, jobs_html).discover(
        jobs_url, preset=ExtractionPreset.JOB
    )
    assert jobs_preview.contract_passed is True
    assert jobs_preview.custom_selector_yaml is not None
    jobs_spec = parse_selector_yaml(jobs_preview.custom_selector_yaml)
    jobs_source = SourceConfig(
        source_id="careers-example-com",
        connector_type=ConnectorType.STATIC_HTML,
        base_url=jobs_url,
        preset=ExtractionPreset.JOB,
    )
    job_mentions = StaticHtmlParser().parse(_html_doc(jobs_url, jobs_html), jobs_source, jobs_spec)
    assert len(job_mentions) == 2
    assert job_mentions[0].extra_fields["company"] == "Acme Labs"
    assert job_mentions[0].title == "Senior Backend Engineer"

    news_url = "https://news.example.com/latest"
    news_ld = {
        "@context": "https://schema.org",
        "@graph": [
            {
                "@type": "NewsArticle",
                "headline": "Faramir Releases Tier 0 Extraction",
                "url": "https://news.example.com/a/1",
                "datePublished": "2026-12-22T08:00:00Z",
                "author": {"@type": "Person", "name": "Elena Vance"},
                "description": "Deterministic JSON-LD extraction eliminates selector drift.",
            },
            {
                "@type": "NewsArticle",
                "headline": "Pre-Heal Interstitial Classifier Live",
                "url": "https://news.example.com/a/2",
                "datePublished": "2026-12-23T09:30:00Z",
                "author": {"@type": "Person", "name": "Marcus Chen"},
                "description": "Soft blocks are now isolated before LLM healing.",
            },
        ],
    }
    news_html = (
        "<html><head>"
        f'<script type="application/ld+json">{json.dumps(news_ld)}</script>'
        "</head><body><main>News</main></body></html>"
    )
    news_preview = _make_discovery_service(news_url, news_html).discover(news_url)
    assert news_preview.contract_passed is True
    assert news_preview.custom_selector_yaml is not None
    news_spec = parse_selector_yaml(news_preview.custom_selector_yaml)
    news_source = SourceConfig(
        source_id="news-example-com",
        connector_type=ConnectorType.STATIC_HTML,
        base_url=news_url,
        preset=news_preview.preset,
        fields=news_preview.fields,
    )
    news_mentions = StaticHtmlParser().parse(_html_doc(news_url, news_html), news_source, news_spec)
    assert len(news_mentions) == 2
    assert news_mentions[0].title == "Faramir Releases Tier 0 Extraction"
    assert news_mentions[0].author_handle == "Elena Vance"


def test_jsonld_metadata_only_page_is_ignored() -> None:
    url = "https://corp.example.com/about"
    metadata_ld = {
        "@context": "https://schema.org",
        "@graph": [
            {"@type": "Organization", "name": "Corp Example", "url": "https://corp.example.com"},
            {"@type": "WebSite", "name": "Corp Site", "url": "https://corp.example.com"},
            {
                "@type": "BreadcrumbList",
                "itemListElement": [
                    {"@type": "ListItem", "position": 1, "name": "Home", "item": "https://corp.example.com"},
                    {"@type": "ListItem", "position": 2, "name": "About", "item": url},
                ],
            },
        ],
    }
    html = (
        "<html><head>"
        f'<script type="application/ld+json">{json.dumps(metadata_ld)}</script>'
        "</head><body><p>About us</p></body></html>"
    )
    assert extract_json_ld_entities(html) == []
    assert (
        discover_embedded_state_candidate(
            html, source_id="corp-example-com", base_url=url, preset=ExtractionPreset.MENTION
        )
        is None
    )
    preview = _make_discovery_service(url, html).discover(url)
    assert preview.needs_manual_selectors is True
    assert preview.custom_selector_yaml is None


def test_next_data_listing_discovers_and_round_trips_at_zero_cost() -> None:
    url = "https://store.example.com/laptops"
    next_data = {
        "props": {
            "pageProps": {
                "products": [
                    {
                        "id": "lap-1",
                        "title": "ThinkBook Pro 14",
                        "url": "/laptops/thinkbook-pro-14",
                        "price": 1299.0,
                        "description": "Lightweight developer laptop.",
                    },
                    {
                        "id": "lap-2",
                        "title": "UltraDev Air 15",
                        "url": "/laptops/ultradev-air-15",
                        "price": 1499.0,
                        "description": "High-battery engineering workstation.",
                    },
                ]
            }
        }
    }
    html = (
        "<!doctype html><html><head><title>Laptops</title></head><body>"
        '<div id="__next"></div>'
        f'<script id="__NEXT_DATA__" type="application/json">{json.dumps(next_data)}</script>'
        "</body></html>"
    )
    preview = _make_discovery_service(url, html).discover(url)
    assert preview.contract_passed is True
    assert preview.connector_type == ConnectorType.STATIC_HTML
    assert preview.custom_selector_yaml is not None
    assert any("__NEXT_DATA__" in note for note in preview.notes)

    reparsed = parse_selector_yaml(preview.custom_selector_yaml)
    assert reparsed.embedded_state is not None
    assert reparsed.embedded_state.kind == EmbeddedStateKind.SCRIPT_ID
    assert reparsed.embedded_state.script_id == "__NEXT_DATA__"
    assert reparsed.item_selector == "json:$.props.pageProps.products"

    source = SourceConfig(
        source_id="store-example-com",
        connector_type=ConnectorType.STATIC_HTML,
        base_url=url,
        preset=preview.preset,
        fields=preview.fields,
    )
    parsed = StaticHtmlParser().parse(_html_doc(url, html), source, reparsed)
    assert len(parsed) == 2
    assert parsed[0].title == "ThinkBook Pro 14"
    assert parsed[0].canonical_url == "https://store.example.com/laptops/thinkbook-pro-14"
    assert parsed[0].extra_fields["price"] == 1299.0


def test_window_initial_state_balanced_brace_scanner_handles_escaped_quotes_and_braces() -> None:
    url = "https://board.example.com/feed"
    state_obj = {
        "feed": {
            "posts": [
                {
                    "id": "p-1",
                    "title": 'Quote "hello } world { test"',
                    "url": "https://board.example.com/p/1",
                    "body": 'Contains escaped \\"quotes\\" and closing }}} braces.',
                    "published_at": "2026-12-20T12:00:00Z",
                },
                {
                    "id": "p-2",
                    "title": "Second [bracket] {brace} post",
                    "url": "https://board.example.com/p/2",
                    "body": "Another clean post body.",
                    "published_at": "2026-12-21T12:00:00Z",
                },
            ]
        }
    }
    html = (
        "<html><body><script>"
        f"window.__INITIAL_STATE__ = {json.dumps(state_obj)};\n"
        "console.log('after state { not json }');"
        "</script></body></html>"
    )
    extracted = extract_window_var_json(html, "__INITIAL_STATE__")
    assert extracted == state_obj

    preview = _make_discovery_service(url, html).discover(url)
    assert preview.contract_passed is True
    assert preview.custom_selector_yaml is not None
    reparsed = parse_selector_yaml(preview.custom_selector_yaml)
    assert reparsed.embedded_state is not None
    assert reparsed.embedded_state.kind == EmbeddedStateKind.WINDOW_VAR
    assert reparsed.embedded_state.window_var == "__INITIAL_STATE__"


def test_embedded_state_malformed_oversized_and_nuxt_devalue_fail_gracefully() -> None:
    malformed_html = (
        '<html><head><script type="application/ld+json">{invalid json</script>'
        '<script id="__NEXT_DATA__">{not valid</script>'
        "<script>window.__INITIAL_STATE__ = {unclosed: true;</script>"
        "</head><body></body></html>"
    )
    assert extract_json_ld_entities(malformed_html) == []
    assert extract_script_id_json(malformed_html, "__NEXT_DATA__") is None
    assert extract_window_var_json(malformed_html, "__INITIAL_STATE__") is None

    # Oversized script block (> 2 MiB) skipped without raising
    huge_payload = json.dumps({"items": [{"title": "x" * 2_050_000}]})
    oversized_html = (
        f'<html><body><script id="__NEXT_DATA__">{huge_payload}</script></body></html>'
    )
    assert extract_script_id_json(oversized_html, "__NEXT_DATA__") is None

    # Nuxt 3 flat devalue array rejected cleanly
    nuxt_devalue = '[["ShallowReactive", 1], {"data": 2}, {"products": 3}, [4], "hello"]'
    nuxt_html = f'<html><body><script id="__NUXT_DATA__">{nuxt_devalue}</script></body></html>'
    assert extract_script_id_json(nuxt_html, "__NUXT_DATA__") is None


def test_selector_config_embedded_state_validation_guards() -> None:
    # Reject injection characters in script_id and window_var
    with pytest.raises(ValidationError):
        EmbeddedStateConfig(kind=EmbeddedStateKind.SCRIPT_ID, script_id='bad"id<script>')

    with pytest.raises(ValidationError):
        EmbeddedStateConfig(
            kind=EmbeddedStateKind.WINDOW_VAR,
            window_var="__INITIAL_STATE__; alert(1)",
        )

    # Require script_id / window_var for their respective kinds
    with pytest.raises(ValidationError):
        EmbeddedStateConfig(kind=EmbeddedStateKind.SCRIPT_ID)

    with pytest.raises(ValidationError):
        EmbeddedStateConfig(kind=EmbeddedStateKind.WINDOW_VAR)

    # Reject css: field selectors when embedded_state is configured
    with pytest.raises(ValidationError, match="json:"):
        SelectorConfig(
            version="1.0.0",
            connector_type=ConnectorType.STATIC_HTML,
            tier=ConnectorTier.STATIC_HTML,
            engine=ParserEngine.PARSEL_HTML,
            item_selector="json:$",
            embedded_state=EmbeddedStateConfig(kind=EmbeddedStateKind.JSON_LD),
            fields={"title": FieldSelector(expr=("css:h1::text",))},
        )

    # Reject css: item_selector when embedded_state is configured
    with pytest.raises(ValidationError, match="json:"):
        SelectorConfig(
            version="1.0.0",
            connector_type=ConnectorType.STATIC_HTML,
            tier=ConnectorTier.STATIC_HTML,
            engine=ParserEngine.PARSEL_HTML,
            item_selector="css:article.card",
            embedded_state=EmbeddedStateConfig(kind=EmbeddedStateKind.JSON_LD),
        )


def test_discover_on_http_200_cloudflare_challenge_returns_actionable_block_note() -> None:
    url = "https://protected.example.com/listings"
    cf_html = (
        "<!doctype html><html><head><title>Just a moment...</title>"
        '<script src="/cdn-cgi/challenge-platform/h/b/orchestrate/chl_page/v1"></script>'
        "</head><body><p>Checking your browser before accessing protected.example.com.</p>"
        "</body></html>"
    )
    preview = _make_discovery_service(url, cf_html).discover(url)
    assert preview.contract_passed is False
    assert preview.needs_manual_selectors is True
    assert preview.custom_selector_yaml is None
    assert preview.custom_selector_config is None
    assert preview.sample_mentions == ()
    assert any("Blocked by cloudflare_challenge:" in note for note in preview.notes)
    assert any("not a selector failure" in note for note in preview.notes)
    assert any(
        v.startswith("interstitial_block:cloudflare_challenge:")
        for v in preview.contract_violations
    )


def test_single_entity_jsonld_product_promotion_and_missing_block_returns_empty() -> None:
    url = "https://shop.example.com/items/pro-mouse"
    single_product_html = (
        "<html><head><script type='application/ld+json'>"
        + json.dumps(
            {
                "@context": "https://schema.org",
                "@type": "Product",
                "name": "Pro Wireless Mouse",
                "offers": {"@type": "Offer", "price": 89.0, "priceCurrency": "USD"},
            }
        )
        + "</script></head><body><h1>Pro Wireless Mouse</h1></body></html>"
    )
    preview = _make_discovery_service(url, single_product_html).discover(
        url, preset=ExtractionPreset.PRODUCT
    )
    assert preview.contract_passed is True
    assert preview.custom_selector_yaml is not None
    spec = parse_selector_yaml(preview.custom_selector_yaml)

    source = SourceConfig(
        source_id="shop-example-com",
        connector_type=ConnectorType.STATIC_HTML,
        base_url=url,
        preset=ExtractionPreset.PRODUCT,
    )
    parsed = StaticHtmlParser().parse(_html_doc(url, single_product_html), source, spec)
    assert len(parsed) == 1
    assert parsed[0].canonical_url == url
    assert parsed[0].extra_fields["price"] == 89.0

    # Missing embedded block returns () cleanly without raising
    empty_parsed = StaticHtmlParser().parse(
        _html_doc(url, "<html><body><p>Removed JSON-LD</p></body></html>"),
        source,
        spec,
    )
    assert empty_parsed == ()


class _StubDiscoveryCtx(AbstractContextManager["_StubDiscoveryCtx"]):
    def __init__(self, service: SourceDiscoveryService) -> None:
        self.service = service

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        return None


def test_embedded_state_inferred_preset_persists_through_bootstrap_and_cli_without_quarantine(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    url = "https://store.example.com/keyboards"
    next_data = {
        "props": {
            "pageProps": {
                "products": [
                    {
                        "id": "kb-1",
                        "title": "Mechanical 75% Keyboard",
                        "url": "/keyboards/mech-75",
                        "price": 159.0,
                        "description": "Hot-swappable aluminum tactile keyboard.",
                    },
                    {
                        "id": "kb-2",
                        "title": "Low-Profile Split Board",
                        "url": "/keyboards/split-lp",
                        "price": 219.5,
                        "description": "Ergonomic wireless mechanical keyboard.",
                    },
                ]
            }
        }
    }
    html = (
        "<!doctype html><html><head><title>Keyboards</title></head><body>"
        '<div id="__next"></div>'
        f'<script id="__NEXT_DATA__" type="application/json">{json.dumps(next_data)}</script>'
        "</body></html>"
    )

    service = _make_discovery_service(url, html)
    preview = service.discover(url)
    assert preview.contract_passed is True
    assert preview.connector_type == ConnectorType.STATIC_HTML
    assert preview.preset == ExtractionPreset.PRODUCT
    assert preview.custom_selector_config is not None
    assert preview.custom_selector_config.embedded_state is not None

    # 1. bootstrap.build_source_config_from_preview adopts inferred preset & survives reload
    source_cfg, sel_yaml = build_source_config_from_preview(preview)
    assert source_cfg.preset == ExtractionPreset.PRODUCT
    assert sel_yaml is not None

    cfg_path = tmp_path / "config.yaml"
    cfg_path.write_text(
        build_initial_config_yaml(
            connector_types=(ConnectorType.RSS_ATOM,),
            keywords=(),
        ),
        encoding="utf-8",
    )
    append_source_to_config(
        config_path=cfg_path,
        source=source_cfg,
        custom_selector_yaml=sel_yaml,
    )

    reloaded_app = load_app_config(cfg_path, environ={})
    reloaded_src = next(
        s for s in reloaded_app.sources if s.source_id == source_cfg.source_id
    )
    assert reloaded_src.preset == ExtractionPreset.PRODUCT

    registry = build_default_registry()
    reloaded_spec, _ = load_selector_config(
        resolve_source_selector_path(reloaded_src, registry, base_dir=tmp_path)
    )
    reloaded_contract = resolve_source_contract(reloaded_src, registry, base_dir=tmp_path)
    parsed = tuple(StaticHtmlParser().parse(_html_doc(url, html), reloaded_src, reloaded_spec))
    assert len(parsed) == 2
    report = DataContractValidator(clock=lambda: NOW).validate(
        parsed,
        reloaded_contract,
        VolumeBaseline(
            source_id=reloaded_src.source_id,
            window_days=reloaded_contract.volume_rule.window_days,
        ),
        extraction_schema=resolve_extraction_schema(reloaded_src),
    )
    assert report.passed is True

    # 2. Explicit user preset/fields override still wins over Tier 0 inferred schema
    custom_field = ExtractionFieldSpec(
        name="sku", field_type=ExtractionFieldType.STRING, required=False
    )
    override_src, _ = build_source_config_from_preview(
        preview,
        preset=ExtractionPreset.CUSTOM,
        fields=(custom_field,),
    )
    assert override_src.preset == ExtractionPreset.CUSTOM
    assert override_src.fields == (custom_field,)

    # 3. Non-embedded static_html preview preserves default preset=MENTION
    css_spec = SelectorConfig(
        version="1.0.0",
        connector_type=ConnectorType.STATIC_HTML,
        tier=ConnectorTier.STATIC_HTML,
        engine=ParserEngine.PARSEL_HTML,
        item_selector="css:article.card",
        fields={"title": FieldSelector(expr=("css:h2::text",))},
    )
    non_embedded_preview = DiscoveryPreview(
        source_id="plain-html",
        connector_type=ConnectorType.STATIC_HTML,
        base_url="https://plain.example.com/list",
        sample_mentions=(),
        contract_passed=True,
        contract_violations=(),
        custom_selector_yaml="version: '1.0.0'\n",
        custom_selector_config=css_spec,
        preset=ExtractionPreset.PRODUCT,
        fields=(custom_field,),
    )
    non_embedded_src, _ = build_source_config_from_preview(non_embedded_preview)
    assert non_embedded_src.preset == ExtractionPreset.MENTION
    assert non_embedded_src.fields == ()

    # 4. End-to-end `faramir add --yes` CLI path preserves inferred preset in config.yaml
    cli_dir = tmp_path / "cli_ws"
    cli_dir.mkdir()
    cli_cfg_path = cli_dir / "config.yaml"
    cli_cfg_path.write_text(
        build_initial_config_yaml(
            connector_types=(ConnectorType.RSS_ATOM,),
            keywords=(),
        ),
        encoding="utf-8",
    )
    monkeypatch.setattr(
        "faramir.interfaces.cli.build_discovery_service",
        lambda **_kwargs: _StubDiscoveryCtx(_make_discovery_service(url, html)),
    )
    result = CliRunner().invoke(
        cli_app,
        ["--plain", "add", url, "--config", str(cli_cfg_path), "--yes", "--no-llm"],
    )
    assert result.exit_code == 0, result.output
    cli_reloaded = load_app_config(cli_cfg_path, environ={})
    cli_src = next(s for s in cli_reloaded.sources if s.source_id == preview.source_id)
    assert cli_src.preset == ExtractionPreset.PRODUCT
    cli_spec, _ = load_selector_config(
        resolve_source_selector_path(cli_src, registry, base_dir=cli_dir)
    )
    cli_contract = resolve_source_contract(cli_src, registry, base_dir=cli_dir)
    cli_parsed = tuple(StaticHtmlParser().parse(_html_doc(url, html), cli_src, cli_spec))
    cli_report = DataContractValidator(clock=lambda: NOW).validate(
        cli_parsed,
        cli_contract,
        VolumeBaseline(
            source_id=cli_src.source_id,
            window_days=cli_contract.volume_rule.window_days,
        ),
        extraction_schema=resolve_extraction_schema(cli_src),
    )
    assert cli_report.passed is True


def _build_35_ssr_noise_scripts() -> str:
    parts: list[str] = []
    for idx in range(35):
        kind = idx % 3
        if kind == 0:
            parts.append(
                f'<script src="https://cdn.example.com/chunks/app-{idx}.js" defer></script>'
            )
        elif kind == 1:
            parts.append(
                f"<script>var _gtm_{idx} = {{event: 'pageview', step: {idx}}};</script>"
            )
        else:
            parts.append(
                f'<script>self.__next_f.push([1, "chunk-{idx}-payload"]);</script>'
            )
    return "\n".join(parts)


def test_script_collector_survives_35_preceding_ssr_scripts_and_keeps_dos_cap() -> None:
    noise = _build_35_ssr_noise_scripts()

    # 1. #__NEXT_DATA__ after 35 mixed SSR/analytics/RSC scripts
    next_url = "https://ssr-shop.example.com/gadgets"
    next_payload = {
        "props": {
            "pageProps": {
                "products": [
                    {
                        "id": "g-1",
                        "title": "USB-C Dock Pro",
                        "url": "/gadgets/dock-pro",
                        "price": 129.0,
                        "description": "12-port aluminum dock.",
                    },
                    {
                        "id": "g-2",
                        "title": "NVMe Enclosure",
                        "url": "/gadgets/nvme-box",
                        "price": 49.0,
                        "description": "40Gbps USB4 enclosure.",
                    },
                ]
            }
        }
    }
    next_html = (
        f"<!doctype html><html><head>{noise}</head><body>"
        '<div id="__next"></div>'
        f'<script id="__NEXT_DATA__" type="application/json">{json.dumps(next_payload)}</script>'
        "</body></html>"
    )
    assert extract_script_id_json(next_html, "__NEXT_DATA__") == next_payload
    next_preview = _make_discovery_service(next_url, next_html).discover(next_url)
    assert next_preview.contract_passed is True
    assert next_preview.custom_selector_config is not None
    assert next_preview.custom_selector_config.embedded_state is not None
    assert next_preview.custom_selector_config.embedded_state.script_id == "__NEXT_DATA__"

    # 2. application/ld+json after 35 mixed scripts
    ld_url = "https://ssr-ld.example.com/catalog"
    ld_payload = {
        "@context": "https://schema.org",
        "@type": "ItemList",
        "itemListElement": [
            {
                "@type": "Product",
                "name": "Studio Mic",
                "url": "https://ssr-ld.example.com/p/mic",
                "sku": "MIC-1",
                "offers": {"@type": "Offer", "price": "199.00", "priceCurrency": "USD"},
            },
            {
                "@type": "Product",
                "name": "Boom Arm",
                "url": "https://ssr-ld.example.com/p/arm",
                "sku": "ARM-2",
                "offers": {"@type": "Offer", "price": "79.00", "priceCurrency": "USD"},
            },
        ],
    }
    ld_html = (
        f"<!doctype html><html><head>{noise}"
        f'<script type="application/ld+json">{json.dumps(ld_payload)}</script>'
        "</head><body><main>Catalog</main></body></html>"
    )
    assert len(extract_json_ld_entities(ld_html, schema_types=("Product",))) == 2
    ld_preview = _make_discovery_service(ld_url, ld_html).discover(
        ld_url, preset=ExtractionPreset.PRODUCT
    )
    assert ld_preview.contract_passed is True
    assert ld_preview.custom_selector_config is not None
    assert ld_preview.custom_selector_config.embedded_state is not None
    assert ld_preview.custom_selector_config.embedded_state.kind == EmbeddedStateKind.JSON_LD

    # 3. window.__INITIAL_STATE__ after 35 mixed scripts
    win_url = "https://ssr-win.example.com/posts"
    win_payload = {
        "feed": {
            "posts": [
                {
                    "id": "w-1",
                    "title": "Post One",
                    "url": "https://ssr-win.example.com/posts/1",
                    "body": "Body of post one.",
                    "published_at": "2026-12-20T12:00:00Z",
                },
                {
                    "id": "w-2",
                    "title": "Post Two",
                    "url": "https://ssr-win.example.com/posts/2",
                    "body": "Body of post two.",
                    "published_at": "2026-12-21T12:00:00Z",
                },
            ]
        }
    }
    win_html = (
        f"<!doctype html><html><body>{noise}"
        f"<script>window.__INITIAL_STATE__ = {json.dumps(win_payload)};</script>"
        "</body></html>"
    )
    assert extract_window_var_json(win_html, "__INITIAL_STATE__") == win_payload
    win_preview = _make_discovery_service(win_url, win_html).discover(win_url)
    assert win_preview.contract_passed is True
    assert win_preview.custom_selector_config is not None
    assert win_preview.custom_selector_config.embedded_state is not None
    assert win_preview.custom_selector_config.embedded_state.window_var == "__INITIAL_STATE__"

    # 4. Single oversized script (> 2_000_000 chars) is still safely skipped
    oversized_body = json.dumps({"items": [{"title": "z" * 2_050_000}]})
    oversized_html = (
        f"<html><body>{noise}"
        f'<script id="__NEXT_DATA__">{oversized_body}</script>'
        f"<script>window.__INITIAL_STATE__ = {oversized_body};</script>"
        "</body></html>"
    )
    assert extract_script_id_json(oversized_html, "__NEXT_DATA__") is None
    assert extract_window_var_json(oversized_html, "__INITIAL_STATE__") is None

