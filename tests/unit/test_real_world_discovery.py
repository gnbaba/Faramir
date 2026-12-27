from __future__ import annotations

import json
from collections.abc import Callable, Iterator, Mapping
from datetime import UTC, datetime
from pathlib import Path
from uuid import UUID

import pytest

from faramir.connectors.discovery import SourceDiscoveryService, score_selector_config_hygiene
from faramir.connectors.json_api.parser import JsonApiParser
from faramir.connectors.json_api.xhr_discovery import is_promotable_xhr_url, rank_xhr_candidates
from faramir.connectors.registry import build_default_registry
from faramir.connectors.static_html.parser import StaticHtmlParser, extract_detail_urls
from faramir.connectors.transforms import apply_transform, coerce_float
from faramir.domain.contracts import DataContract, VolumeBaseline
from faramir.domain.enums import ConnectorType, RunStatus
from faramir.domain.exceptions import FetchError
from faramir.domain.healing import QuarantinedBatch
from faramir.domain.models import (
    CapturedJsonResponse,
    Mention,
    RawDocument,
    ScrapeRun,
    SourceCheckpoint,
    SourceConfig,
)
from faramir.domain.schemas import ExtractionPreset
from faramir.domain.selectors import EmbeddedStateKind, FieldSelector, SelectorConfig
from faramir.harness.validator import DataContractValidator
from faramir.healing.loop import validate_repair_boundaries
from faramir.infrastructure.config import (
    load_data_contract,
    load_selector_config,
    parse_selector_yaml,
)
from faramir.pipeline.deduplicator import TwoStageDeduplicator
from faramir.pipeline.normalizer import MentionNormalizer
from faramir.pipeline.orchestrator import PipelineOrchestrator
from faramir.pipeline.tagger import RuleBasedTagger

NOW = datetime(2026, 12, 24, 15, 0, tzinfo=UTC)


class _OfflineFetcher:
    def __init__(self, responses: Mapping[str, RawDocument]) -> None:
        self._responses = dict(responses)
        self.requested_urls: list[str] = []

    def fetch(self, url: str, *, headers: Mapping[str, str] | None = None) -> RawDocument:
        self.requested_urls.append(url)
        doc = self._responses.get(url)
        if doc is None:
            raise FetchError(url, "Not found", status_code=404)
        return doc


def _doc(url: str, body: str) -> RawDocument:
    return RawDocument(
        url=url,
        status_code=200,
        content_type="text/html; charset=utf-8",
        body=body,
        fetched_at=NOW,
    )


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


def _make_zero_llm_service(
    responses: Mapping[str, RawDocument],
) -> tuple[SourceDiscoveryService, _OfflineFetcher]:
    fetcher = _OfflineFetcher(responses)
    service = SourceDiscoveryService(
        fetcher=fetcher,
        registry=build_default_registry(),
        validator=DataContractValidator(clock=lambda: NOW),
        default_spec_loader=_default_spec_loader,
        selector_drafter=None,
    )
    return service, fetcher


def test_shopify_product_group_two_level_collection_and_detail_zero_llm() -> None:
    listing_url = "https://www.keychron.example/collections/all-keyboards"
    product_slugs = (
        "keychron-k8-he-wireless-keyboard",
        "keychron-q1-max-qmk-wireless",
        "keychron-v1-max-qmk-wireless",
        "keychron-q6-pro-full-size",
        "keychron-k2-pro-qmk-via",
        "keychron-lemokey-p1-pro",
    )
    product_urls = [
        f"https://www.keychron.example/collections/all-keyboards/products/{slug}"
        for slug in product_slugs
    ]
    cards_html = "\n".join(
        f'<div class="product-card">'
        f'<a class="product-card-link" href="/collections/all-keyboards/products/{slug}">'
        f"{slug.replace('-', ' ').title()}</a>"
        f"</div>"
        for slug in product_slugs
    )
    listing_html = (
        "<!doctype html><html><body>"
        '<header><nav><a href="/collections/all">All</a>'
        '<a href="/cart">Cart</a><a href="/account">Account</a></nav></header>'
        f'<main><div class="collection-grid">{cards_html}</div></main>'
        '<footer><a href="/privacy">Privacy</a><a href="/terms">Terms</a></footer>'
        "</body></html>"
    )

    detail_ld = {
        "@context": "https://schema.org",
        "@type": "ProductGroup",
        "name": "Keychron K8 HE Wireless Magnetic Switch Keyboard",
        "description": "Hall-effect magnetic switch TKL keyboard with 2.4 GHz and Bluetooth.",
        "productGroupID": "K8-HE-GRP",
        "brand": {"@type": "Brand", "name": "Keychron"},
        "hasVariant": [
            {
                "@type": "Product",
                "name": "Keychron K8 HE - White Standard",
                "sku": "K8H-W0",
                "offers": {
                    "@type": "Offer",
                    "price": "119.00",
                    "priceCurrency": "USD",
                    "availability": "https://schema.org/OutOfStock",
                },
            },
            {
                "@type": "Product",
                "name": "Keychron K8 HE - Special Edition Wood",
                "sku": "K8H-A1",
                "image": "https://cdn.keychron.example/k8-he-wood.jpg",
                "offers": {
                    "@type": "Offer",
                    "price": "139.00",
                    "priceCurrency": "USD",
                    "availability": "https://schema.org/InStock",
                },
            },
        ],
    }
    detail_html = (
        "<!doctype html><html><head>"
        f'<script type="application/ld+json">{json.dumps(detail_ld)}</script>'
        "</head><body><main><h1>Keychron K8 HE</h1></main></body></html>"
    )

    first_detail_url = product_urls[0]
    service, _ = _make_zero_llm_service(
        {
            listing_url: _doc(listing_url, listing_html),
            first_detail_url: _doc(first_detail_url, detail_html),
        }
    )

    preview = service.discover(
        listing_url,
        preset=ExtractionPreset.PRODUCT,
        crawl_details=True,
    )
    assert preview.contract_passed is True
    assert preview.needs_manual_selectors is False
    assert preview.custom_selector_config is not None
    assert preview.custom_selector_yaml is not None
    assert preview.custom_selector_config.embedded_state is not None
    assert preview.custom_selector_config.embedded_state.kind == EmbeddedStateKind.JSON_LD
    assert preview.custom_selector_config.detail_page is not None
    assert any("Tier 0 embedded json_ld" in note and "$0 LLM" in note for note in preview.notes)

    reparsed = parse_selector_yaml(preview.custom_selector_yaml)
    assert reparsed.embedded_state is not None
    assert reparsed.embedded_state.kind == EmbeddedStateKind.JSON_LD
    assert reparsed.detail_page is not None
    assert validate_repair_boundaries(reparsed, reparsed) is None

    extracted_urls = extract_detail_urls(_doc(listing_url, listing_html), reparsed)
    assert list(extracted_urls) == product_urls

    source = SourceConfig(
        source_id=preview.source_id,
        connector_type=ConnectorType.STATIC_HTML,
        base_url=listing_url,
        preset=ExtractionPreset.PRODUCT,
    )
    detail_doc = _doc(first_detail_url, detail_html).model_copy(update={"crawl_stage": "detail"})
    parsed = StaticHtmlParser().parse(detail_doc, source, reparsed)
    assert len(parsed) == 1
    assert parsed[0].title == "Keychron K8 HE Wireless Magnetic Switch Keyboard"
    assert parsed[0].canonical_url == first_detail_url
    assert parsed[0].extra_fields["price"] == pytest.approx(139.0)
    assert parsed[0].extra_fields["currency"] == "USD"
    assert parsed[0].extra_fields["sku"] == "K8H-A1"
    assert parsed[0].extra_fields["brand"] == "Keychron"


def test_direct_product_group_aggregate_offer_and_offers_list_url_fallback() -> None:
    # 1. Direct ProductGroup page without top-level url and list @type
    pg_url = "https://shop.example.com/products/ergo-chair"
    pg_ld = {
        "@context": "https://schema.org",
        "@type": ["ProductGroup"],
        "name": "ErgoPro Mesh Chair",
        "brand": {"@type": "Brand", "name": "ErgoWorks"},
        "hasVariant": [
            {
                "@type": "Product",
                "sku": "CHAIR-BLK",
                "offers": {
                    "@type": "Offer",
                    "price": "449.00",
                    "priceCurrency": "USD",
                    "availability": "https://schema.org/OutOfStock",
                },
            },
            {
                "@type": "Product",
                "sku": "CHAIR-GRY",
                "offers": {
                    "@type": "Offer",
                    "price": "479.50",
                    "priceCurrency": "USD",
                    "availability": "https://schema.org/InStock",
                },
            },
        ],
    }
    pg_html = (
        "<!doctype html><html><head>"
        f'<script type="application/ld+json">{json.dumps(pg_ld)}</script>'
        "</head><body><h1>ErgoPro Mesh Chair</h1></body></html>"
    )
    pg_service, _ = _make_zero_llm_service({pg_url: _doc(pg_url, pg_html)})
    pg_preview = pg_service.discover(pg_url, preset=ExtractionPreset.PRODUCT)
    assert pg_preview.contract_passed is True
    assert len(pg_preview.sample_mentions) == 1
    assert pg_preview.sample_mentions[0].canonical_url == pg_url
    assert pg_preview.sample_mentions[0].extra_fields["price"] == pytest.approx(479.5)
    assert pg_preview.sample_mentions[0].extra_fields["brand"] == "ErgoWorks"

    # 2. AggregateOffer with lowPrice and list @type
    agg_url = "https://shop.example.com/products/usb-hub"
    agg_ld = {
        "@context": "https://schema.org",
        "@type": ["Product", "IndividualProduct"],
        "name": "Thunderbolt 4 Hub",
        "offers": {
            "@type": "AggregateOffer",
            "lowPrice": "89.99",
            "highPrice": "129.99",
            "priceCurrency": "USD",
            "offerCount": 4,
        },
    }
    agg_html = (
        "<!doctype html><html><head>"
        f'<script type="application/ld+json">{json.dumps(agg_ld)}</script>'
        "</head><body><h1>Thunderbolt 4 Hub</h1></body></html>"
    )
    agg_service, _ = _make_zero_llm_service({agg_url: _doc(agg_url, agg_html)})
    agg_preview = agg_service.discover(agg_url, preset=ExtractionPreset.PRODUCT)
    assert agg_preview.contract_passed is True
    assert len(agg_preview.sample_mentions) == 1
    assert agg_preview.sample_mentions[0].canonical_url == agg_url
    assert agg_preview.sample_mentions[0].extra_fields["price"] == pytest.approx(89.99)

    # 3. offers as list[dict] picking first InStock offer with price
    list_url = "https://shop.example.com/products/desk-mat"
    list_ld = {
        "@context": "https://schema.org",
        "@type": "Product",
        "name": "Wool Felt Desk Mat",
        "offers": [
            {
                "@type": "Offer",
                "price": "39.00",
                "priceCurrency": "USD",
                "availability": "https://schema.org/OutOfStock",
            },
            {
                "@type": "Offer",
                "price": "44.25",
                "priceCurrency": "USD",
                "availability": "https://schema.org/InStock",
            },
        ],
    }
    list_html = (
        "<!doctype html><html><head>"
        f'<script type="application/ld+json">{json.dumps(list_ld)}</script>'
        "</head><body><h1>Wool Felt Desk Mat</h1></body></html>"
    )
    list_service, _ = _make_zero_llm_service({list_url: _doc(list_url, list_html)})
    list_preview = list_service.discover(list_url, preset=ExtractionPreset.PRODUCT)
    assert list_preview.contract_passed is True
    assert len(list_preview.sample_mentions) == 1
    assert list_preview.sample_mentions[0].canonical_url == list_url
    assert list_preview.sample_mentions[0].extra_fields["price"] == pytest.approx(44.25)


def test_two_level_detail_crawl_without_jsonld_opengraph_and_price_class_fallback() -> None:
    listing_url = "https://boutique.example.com/gear"
    detail_url = "https://boutique.example.com/gear/titanium-pen"
    listing_html = (
        "<!doctype html><html><body>"
        '<nav><a href="/about">About</a><a href="/contact">Contact</a></nav>'
        "<main>"
        '<article class="gear-item"><a href="/gear/titanium-pen">Titanium Pen</a></article>'
        '<article class="gear-item"><a href="/gear/brass-ruler">Brass Ruler</a></article>'
        '<article class="gear-item"><a href="/gear/field-notebook">Field Notebook</a></article>'
        '<article class="gear-item"><a href="/gear/leather-folio">Leather Folio</a></article>'
        "</main></body></html>"
    )
    og_detail_html = (
        "<!doctype html><html><head>"
        '<meta property="og:title" content="Machined Titanium Pen">'
        '<meta property="og:description" content="Grade 5 CNC titanium everyday carry pen.">'
        '<meta property="product:price:amount" content="49.50">'
        '<meta property="product:price:currency" content="USD">'
        "</head><body><main><h1>Machined Titanium Pen</h1>"
        "<p>Grade 5 CNC titanium everyday carry pen.</p>"
        "</main></body></html>"
    )
    service, _ = _make_zero_llm_service(
        {
            listing_url: _doc(listing_url, listing_html),
            detail_url: _doc(detail_url, og_detail_html),
        }
    )
    preview = service.discover(
        listing_url,
        preset=ExtractionPreset.PRODUCT,
        crawl_details=True,
    )
    assert preview.contract_passed is True
    assert preview.needs_manual_selectors is False
    assert preview.custom_selector_yaml is not None
    assert preview.custom_selector_config is not None
    assert preview.custom_selector_config.detail_page is not None
    assert preview.custom_selector_config.embedded_state is None
    assert preview.sample_mentions[0].title == "Machined Titanium Pen"
    assert preview.sample_mentions[0].canonical_url == detail_url
    assert preview.sample_mentions[0].extra_fields["price"] == pytest.approx(49.5)
    assert preview.sample_mentions[0].extra_fields["currency"] == "USD"

    reparsed = parse_selector_yaml(preview.custom_selector_yaml)
    assert reparsed.detail_page is not None
    assert len(extract_detail_urls(_doc(listing_url, listing_html), reparsed)) == 4

    # Fallback when price is in clean DOM price class alongside OpenGraph metadata
    cls_detail_html = (
        "<!doctype html><html><head>"
        '<meta property="og:title" content="Machined Titanium Pen">'
        '<meta name="description" content="Precision machined titanium pen.">'
        "</head><body><main><h1>Machined Titanium Pen</h1>"
        '<span class="product-price">$64.00</span>'
        "</main></body></html>"
    )
    cls_service, _ = _make_zero_llm_service(
        {
            listing_url: _doc(listing_url, listing_html),
            detail_url: _doc(detail_url, cls_detail_html),
        }
    )
    cls_preview = cls_service.discover(
        listing_url,
        preset=ExtractionPreset.PRODUCT,
        crawl_details=True,
    )
    assert cls_preview.contract_passed is True
    assert cls_preview.sample_mentions[0].extra_fields["price"] == pytest.approx(64.0)


def test_single_page_html_product_catalog_ignores_chrome_at_zero_llm() -> None:
    catalog_url = "https://web-scraping.example/products"
    products = (
        ("box-of-chocolates", "Box of Artisan Chocolates", "Handcrafted dark truffles.", "$29.99"),
        ("orange-energy-drink", "Orange Energy Potion", "Citrus sparkling blend.", "$14.50"),
        ("blue-running-shoes", "Blue Trail Running Shoes", "Lightweight mesh upper.", "$89.00"),
        ("classic-beanie", "Classic Wool Beanie", "Warm merino winter cap.", "$24.00"),
        ("leather-backpack", "Travel Leather Backpack", "Water-resistant daypack.", "$149.95"),
    )
    cards = "\n".join(
        f'<div class="product-card">'
        f'  <h3 class="product-title"><a href="/product/{slug}">{title}</a></h3>'
        f'  <p class="product-desc">{desc}</p>'
        f'  <span class="product-price">{price}</span>'
        f"</div>"
        for slug, title, desc, price in products
    )
    html = (
        "<!doctype html><html><body>"
        "<header><nav>"
        '<a href="/home">Home</a><a href="/products">Products</a>'
        '<a href="/reviews">Reviews</a><a href="/login">Login</a>'
        "</nav></header>"
        f'<main><div class="products-grid">{cards}</div></main>'
        '<footer><a href="/privacy">Privacy</a><a href="/terms">Terms</a></footer>'
        "</body></html>"
    )

    service, _ = _make_zero_llm_service({catalog_url: _doc(catalog_url, html)})
    preview = service.discover(catalog_url, preset=ExtractionPreset.PRODUCT)

    assert preview.contract_passed is True
    assert preview.needs_manual_selectors is False
    assert preview.custom_selector_yaml is not None
    assert preview.custom_selector_config is not None
    assert score_selector_config_hygiene(preview.custom_selector_config)[0] == 0.0
    assert any("repeating HTML structure ($0 LLM)" in note for note in preview.notes)

    reparsed = parse_selector_yaml(preview.custom_selector_yaml)
    source = SourceConfig(
        source_id=preview.source_id,
        connector_type=ConnectorType.STATIC_HTML,
        base_url=catalog_url,
        preset=ExtractionPreset.PRODUCT,
    )
    parsed = StaticHtmlParser().parse(_doc(catalog_url, html), source, reparsed)
    assert len(parsed) == 5
    assert [m.title for m in parsed] == [p[1] for p in products]
    assert [m.extra_fields["price"] for m in parsed] == pytest.approx(
        [29.99, 14.5, 89.0, 24.0, 149.95]
    )
    assert all(
        m.canonical_url and m.canonical_url.startswith("https://web-scraping.example/product/")
        for m in parsed
    )


def test_single_page_github_trending_and_greenhouse_job_board_zero_llm() -> None:
    # 1. GitHub Trending-style <article class="Box-row"> listing (default discover())
    gh_url = "https://github.example/trending"
    repos = (
        ("faramir-dev/faramir", "PostgreSQL-native public signal ingestion engine."),
        ("pydantic/pydantic", "Data validation using Python type hints."),
        ("astral-sh/ruff", "An extremely fast Python linter and code formatter."),
        ("encode/httpx", "A next generation HTTP client for Python."),
        ("scrapy/parsel", "Library to extract data from HTML and XML using XPath and CSS."),
    )
    repo_rows = "\n".join(
        f'<article class="Box-row">'
        f'  <h2 class="h3 lh-condensed"><a href="/{repo}">{repo}</a></h2>'
        f'  <p class="col-9 color-fg-muted my-1 pr-4">{desc}</p>'
        f"</article>"
        for repo, desc in repos
    )
    gh_html = (
        "<!doctype html><html><body>"
        '<header><nav><a href="/explore">Explore</a><a href="/topics">Topics</a></nav></header>'
        f"<main>{repo_rows}</main>"
        "</body></html>"
    )
    gh_service, _ = _make_zero_llm_service({gh_url: _doc(gh_url, gh_html)})
    gh_preview = gh_service.discover(gh_url)
    assert gh_preview.contract_passed is True
    assert gh_preview.needs_manual_selectors is False
    assert gh_preview.custom_selector_yaml is not None
    assert gh_preview.custom_selector_config is not None
    assert score_selector_config_hygiene(gh_preview.custom_selector_config)[0] == 0.0
    assert any("repeating HTML structure ($0 LLM)" in note for note in gh_preview.notes)
    gh_spec = parse_selector_yaml(gh_preview.custom_selector_yaml)
    assert gh_spec.item_selector == "css:article.Box-row"

    # 2. Greenhouse-style <div class="opening"> job board with JOB preset
    jobs_url = "https://boards.greenhouse.example/acme"
    jobs = (
        ("1001", "Senior Backend Engineer", "Acme Corp", "Remote - US"),
        ("1002", "Staff Data Engineer", "Acme Corp", "New York, NY"),
        ("1003", "Site Reliability Engineer", "Acme Corp", "London, UK"),
        ("1004", "Security Engineer", "Acme Corp", "San Francisco, CA"),
    )
    job_rows = "\n".join(
        f'<div class="opening">'
        f'  <a class="job-title" href="/acme/jobs/{jid}">{title}</a>'
        f'  <span class="company">{company}</span>'
        f'  <span class="location">{loc}</span>'
        f"</div>"
        for jid, title, company, loc in jobs
    )
    jobs_html = (
        "<!doctype html><html><body>"
        '<header><nav><a href="/about">About</a><a href="/careers">Careers</a></nav></header>'
        f'<main><section class="level-0">{job_rows}</section></main>'
        "</body></html>"
    )
    jobs_service, _ = _make_zero_llm_service({jobs_url: _doc(jobs_url, jobs_html)})
    jobs_preview = jobs_service.discover(jobs_url, preset=ExtractionPreset.JOB)
    assert jobs_preview.contract_passed is True
    assert jobs_preview.needs_manual_selectors is False
    assert jobs_preview.custom_selector_yaml is not None
    assert jobs_preview.custom_selector_config is not None
    assert score_selector_config_hygiene(jobs_preview.custom_selector_config)[0] == 0.0

    jobs_spec = parse_selector_yaml(jobs_preview.custom_selector_yaml)
    jobs_source = SourceConfig(
        source_id=jobs_preview.source_id,
        connector_type=ConnectorType.STATIC_HTML,
        base_url=jobs_url,
        preset=ExtractionPreset.JOB,
    )
    parsed_jobs = StaticHtmlParser().parse(_doc(jobs_url, jobs_html), jobs_source, jobs_spec)
    assert len(parsed_jobs) == 4
    assert parsed_jobs[0].title == "Senior Backend Engineer"
    assert parsed_jobs[0].extra_fields["company"] == "Acme Corp"
    assert parsed_jobs[0].extra_fields["location"] == "Remote - US"


def test_negative_false_positive_guard_rejects_chrome_only_and_priceless_menus() -> None:
    # 1. Chrome-only page (<nav>, <header>, <form>, <footer>) must NOT pass PRODUCT discovery
    chrome_url = "https://chrome-only.example/store"
    chrome_html = (
        "<!doctype html><html><body>"
        "<header><nav>"
        '<div class="nav-item"><a href="/cat/a">Category A</a><span>$10.00</span></div>'
        '<div class="nav-item"><a href="/cat/b">Category B</a><span>$20.00</span></div>'
        '<div class="nav-item"><a href="/cat/c">Category C</a><span>$30.00</span></div>'
        "</nav></header>"
        "<form>"
        '<div class="filter-opt"><a href="/f/1">Filter 1</a><span>$5.00</span></div>'
        '<div class="filter-opt"><a href="/f/2">Filter 2</a><span>$6.00</span></div>'
        '<div class="filter-opt"><a href="/f/3">Filter 3</a><span>$7.00</span></div>'
        "</form>"
        "<footer>"
        '<div class="foot-link"><a href="/privacy">Privacy Policy</a></div>'
        '<div class="foot-link"><a href="/terms">Terms of Service</a></div>'
        '<div class="foot-link"><a href="/cookies">Cookie Policy</a></div>'
        "</footer>"
        "</body></html>"
    )
    chrome_service, _ = _make_zero_llm_service({chrome_url: _doc(chrome_url, chrome_html)})
    chrome_preview = chrome_service.discover(chrome_url, preset=ExtractionPreset.PRODUCT)
    assert chrome_preview.contract_passed is False
    assert chrome_preview.needs_manual_selectors is True
    assert chrome_preview.custom_selector_yaml is None

    # 2. Category menu cards inside <main> without real prices must NOT pass PRODUCT discovery
    menu_url = "https://categories.example/shop"
    menu_html = (
        "<!doctype html><html><body><main>"
        '<div class="category-card"><h3><a href="/c/keyboards">Keyboards</a></h3></div>'
        '<div class="category-card"><h3><a href="/c/mice">Mice</a></h3></div>'
        '<div class="category-card"><h3><a href="/c/keycaps">Keycaps</a></h3></div>'
        '<div class="category-card"><h3><a href="/c/switches">Switches</a></h3></div>'
        "</main></body></html>"
    )
    menu_service, _ = _make_zero_llm_service({menu_url: _doc(menu_url, menu_html)})
    menu_preview = menu_service.discover(menu_url, preset=ExtractionPreset.PRODUCT)
    assert menu_preview.contract_passed is False
    assert menu_preview.needs_manual_selectors is True
    assert menu_preview.custom_selector_yaml is None


# --- Slice R3 Real-World Benchmark Regression Tests (All Offline, $0 LLM) ---


def test_r3_shopify_products_json_no_parsel_crash_variants_price_and_handle_urls() -> None:
    json_url = "https://www.keychron.example/collections/all-keyboards/products.json"
    shopify_payload = json.dumps(
        {
            "products": [
                {
                    "id": 9001,
                    "title": "Keychron Q1 Max QMK Wireless",
                    "handle": "keychron-q1-max-qmk-wireless",
                    "vendor": "Keychron",
                    "product_type": "Mechanical Keyboard",
                    "variants": [
                        {"id": 1, "price": "209.00", "sku": "Q1M-M1", "available": True}
                    ],
                    "images": [{"src": "https://cdn.keychron.example/q1-max.jpg"}],
                },
                {
                    "id": 9002,
                    "title": "Keychron K8 Pro QMK/VIA",
                    "handle": "keychron-k8-pro-qmk-via",
                    "vendor": "Keychron",
                    "product_type": "Mechanical Keyboard",
                    "variants": [
                        {"id": 2, "price": "99.00", "sku": "K8P-G1", "available": True}
                    ],
                    "images": [{"src": "https://cdn.keychron.example/k8-pro.jpg"}],
                },
                {
                    "id": 9003,
                    "title": "Keychron V1 Max Wireless",
                    "handle": "keychron-v1-max-wireless",
                    "vendor": "Keychron",
                    "product_type": "Mechanical Keyboard",
                    "variants": [
                        {"id": 3, "price": "94.50", "sku": "V1M-D1", "available": False}
                    ],
                    "images": [{"src": "https://cdn.keychron.example/v1-max.jpg"}],
                },
            ]
        }
    )
    json_doc = RawDocument(
        url=json_url,
        status_code=200,
        content_type="application/json; charset=utf-8",
        body=shopify_payload,
        fetched_at=NOW,
    )
    service, _ = _make_zero_llm_service({json_url: json_doc})
    preview = service.discover(json_url, preset=ExtractionPreset.PRODUCT)

    assert preview.connector_type == ConnectorType.JSON_API
    assert preview.contract_passed is True
    assert preview.needs_manual_selectors is False
    assert preview.custom_selector_yaml is not None
    assert preview.custom_selector_config is not None
    assert preview.custom_selector_config.extra_fields["price"].expr == (
        "json:$.variants[0].price",
    )

    reparsed = parse_selector_yaml(preview.custom_selector_yaml)
    source = SourceConfig(
        source_id=preview.source_id,
        connector_type=ConnectorType.JSON_API,
        base_url=json_url,
        preset=ExtractionPreset.PRODUCT,
    )
    parsed = JsonApiParser().parse(json_doc, source, reparsed)
    assert len(parsed) == 3
    assert [m.title for m in parsed] == [
        "Keychron Q1 Max QMK Wireless",
        "Keychron K8 Pro QMK/VIA",
        "Keychron V1 Max Wireless",
    ]
    assert [m.extra_fields["price"] for m in parsed] == pytest.approx([209.0, 99.0, 94.5])
    assert [m.canonical_url for m in parsed] == [
        "https://www.keychron.example/products/keychron-q1-max-qmk-wireless",
        "https://www.keychron.example/products/keychron-k8-pro-qmk-via",
        "https://www.keychron.example/products/keychron-v1-max-wireless",
    ]

    # Also confirm invalid/unmatched JSON never crashes into parsel .css()
    empty_json_url = "https://www.keychron.example/empty.json"
    empty_doc = RawDocument(
        url=empty_json_url,
        status_code=200,
        content_type="text/plain",
        body='{"status": "ok"}',
        fetched_at=NOW,
    )
    empty_svc, _ = _make_zero_llm_service({empty_json_url: empty_doc})
    empty_preview = empty_svc.discover(empty_json_url, preset=ExtractionPreset.PRODUCT)
    assert empty_preview.connector_type == ConnectorType.JSON_API
    assert empty_preview.contract_passed is False
    assert empty_preview.needs_manual_selectors is True


def test_r3_github_trending_e2e_add_to_run_and_healing_drop_published_at_guard() -> None:
    gh_url = "https://github.example/trending"
    repos = (
        ("nextlevelbuilder/ui-ux-pro-max-skill", "AI skill providing UI/UX design intelligence."),
        ("google-gemini/demolab", "Skills and scripts to build Gemini model demos."),
        ("google/skills", "Agent Skills for Google products and technologies."),
        ("faramir-dev/faramir", "Headless PostgreSQL-native public signal ingestion engine."),
    )
    rows_html = "\n".join(
        f'<article class="Box-row">'
        f'  <h2 class="h3 lh-condensed">'
        f'    <a class="Link" href="/{repo}">'
        f'      <span class="d-none">Hidden Icon Label</span>{repo}'
        f"    </a>"
        f"  </h2>"
        f'  <p class="col-9 color-fg-muted my-1 pr-4">{desc}</p>'
        f"</article>"
        for repo, desc in repos
    )
    gh_html = f"<!doctype html><html><body><main>{rows_html}</main></body></html>"
    gh_doc = _doc(gh_url, gh_html)

    service, _ = _make_zero_llm_service({gh_url: gh_doc})
    preview = service.discover(gh_url, preset=ExtractionPreset.MENTION)
    assert preview.contract_passed is True
    assert preview.preset == ExtractionPreset.MENTION
    assert preview.custom_selector_yaml is not None
    assert preview.custom_selector_config is not None
    assert "d-none" not in preview.custom_selector_yaml
    assert "published_at" not in preview.custom_selector_config.fields

    spec = parse_selector_yaml(preview.custom_selector_yaml)
    source = SourceConfig(
        source_id=preview.source_id,
        connector_type=ConnectorType.STATIC_HTML,
        base_url=gh_url,
        preset=ExtractionPreset.MENTION,
    )
    _, contract = _default_spec_loader(ConnectorType.STATIC_HTML, source.source_id)

    class _MemRunRepo:
        def __init__(self) -> None:
            self.finished: list[ScrapeRun] = []

        def create_run(self, run: ScrapeRun) -> ScrapeRun:
            return run

        def finish_run(self, run: ScrapeRun) -> ScrapeRun:
            self.finished.append(run)
            return run

        def get_volume_baseline(self, source_id: str, window_days: int) -> VolumeBaseline:
            return VolumeBaseline(source_id=source_id, window_days=window_days)

    class _MemMentionRepo:
        def __init__(self) -> None:
            self.saved: list[Mention] = []

        def find_existing_urls(self, urls: list[str]) -> dict[str, tuple[str, str]]:
            return {}

        def find_recent_simhashes(self, since: datetime) -> list[tuple[str, int]]:
            return []

        def upsert_batch(self, mentions: tuple[Mention, ...], run_id: UUID) -> int:
            self.saved.extend(mentions)
            return len(mentions)

        def count_by_source(self, source_id: str | None = None) -> dict[str, int]:
            return {source.source_id: len(self.saved)}

        def find_by_keys(
            self, source_id: str, external_ids: list[str]
        ) -> dict[str, Mention]:
            return {}

    class _MemCheckpointRepo:
        def get(self, source_id: str) -> SourceCheckpoint | None:
            return None

        def save(self, checkpoint: SourceCheckpoint) -> None:
            return None

    class _MemQuarantineRepo:
        def __init__(self) -> None:
            self.batches: list[QuarantinedBatch] = []

        def save_batch(self, batch: QuarantinedBatch) -> QuarantinedBatch:
            self.batches.append(batch)
            return batch

        def list_pending(self, source_id: str | None = None) -> tuple[QuarantinedBatch, ...]:
            return tuple(self.batches)

        def get_by_id(self, batch_id: UUID) -> QuarantinedBatch | None:
            return None

        def mark_resolved(self, batch_id: UUID, status: object) -> None:
            return None

    class _NoopAlertSink:
        def emit(self, alert: object) -> None:
            return None

    class _SingleDocConnector:
        connector_type = ConnectorType.STATIC_HTML
        parser = StaticHtmlParser()

        def collect(
            self,
            src: SourceConfig,
            sel: SelectorConfig,
            cp: SourceCheckpoint | None = None,
        ) -> Iterator[RawDocument]:
            yield gh_doc

    q_repo = _MemQuarantineRepo()
    m_repo = _MemMentionRepo()
    orchestrator = PipelineOrchestrator(
        run_repo=_MemRunRepo(),  # type: ignore[arg-type]
        mention_repo=m_repo,  # type: ignore[arg-type]
        checkpoint_repo=_MemCheckpointRepo(),
        quarantine_repo=q_repo,  # type: ignore[arg-type]
        contract_validator=DataContractValidator(clock=lambda: NOW),
        normalizer=MentionNormalizer(),
        deduplicator=TwoStageDeduplicator(),
        tagger=RuleBasedTagger(),
        alert_sink=_NoopAlertSink(),  # type: ignore[arg-type]
        clock=lambda: NOW,
    )
    run = orchestrator.run_source(
        source=source,
        connector=_SingleDocConnector(),  # type: ignore[arg-type]
        selector_config=spec,
        selector_version="1.0.0",
        contract=contract,
    )
    assert run.status == RunStatus.SUCCEEDED
    assert run.items_upserted == 4
    assert len(q_repo.batches) == 0
    assert all(
        m.title is not None and "Hidden Icon Label" not in m.title for m in m_repo.saved
    )

    # Healing boundary guard: dropping published_at from a spec that had it MUST be rejected
    spec_with_date = spec.model_copy(
        update={
            "fields": {
                **spec.fields,
                "published_at": FieldSelector(
                    expr=("css:time::attr(datetime)",),
                    transform="parse_iso_or_fuzzy_utc",
                ),
            }
        }
    )
    drop_err = validate_repair_boundaries(spec_with_date, spec)
    assert drop_err is not None
    assert "published_at" in drop_err


def test_r3_yc_posthog_rejected_algolia_allowed_and_rendered_dom_fallback() -> None:
    yc_url = "https://www.ycombinator.example/companies"
    posthog_url = (
        "https://us-assets.i.posthog.com/array/"
        "phc_kqzJJG8aN5nevL0k1oW4Z8iAGswsxBnsWqIBcOuxjah/config"
    )
    posthog_body = json.dumps(
        {
            "sessionRecording": {
                "urlTriggers": [
                    {"matching": "regex", "url": "/companies"},
                    {"matching": "regex", "url": "/jobs"},
                    {"matching": "regex", "url": "/apply"},
                ]
            }
        }
    )

    # 1. PostHog telemetry host/path is strictly rejected
    ok_ph, reason_ph = is_promotable_xhr_url(posthog_url)
    assert ok_ph is False
    assert reason_ph == "telemetry_or_noise"

    # 2. Playwright-rendered YC HTML with only PostHog XHR falls back to rendered DOM ($0)
    yc_rendered_html = (
        "<!doctype html><html><body><main>"
        '<a class="company-card" href="/companies/stripe">'
        '  <span class="company-name">Stripe</span>'
        '  <p class="company-desc">Financial infrastructure platform for the internet.</p>'
        "</a>"
        '<a class="company-card" href="/companies/airbnb">'
        '  <span class="company-name">Airbnb</span>'
        '  <p class="company-desc">Global marketplace for lodging and experiences.</p>'
        "</a>"
        '<a class="company-card" href="/companies/dropbox">'
        '  <span class="company-name">Dropbox</span>'
        '  <p class="company-desc">Cloud file storage and team collaboration tools.</p>'
        "</a>"
        "</main></body></html>"
    )
    yc_doc = RawDocument(
        url=yc_url,
        status_code=200,
        content_type="text/html; charset=utf-8",
        body=yc_rendered_html,
        fetched_at=NOW,
        rendered_by_browser=True,
        captured_json_responses=(
            CapturedJsonResponse(
                url=posthog_url,
                status_code=200,
                content_type="application/json",
                body=posthog_body,
            ),
        ),
    )
    posthog_doc = RawDocument(
        url=posthog_url,
        status_code=200,
        content_type="application/json",
        body=posthog_body,
        fetched_at=NOW,
    )
    yc_fetcher = _OfflineFetcher({yc_url: yc_doc})
    yc_direct_fetcher = _OfflineFetcher({posthog_url: posthog_doc})
    yc_service = SourceDiscoveryService(
        fetcher=yc_fetcher,
        registry=build_default_registry(),
        validator=DataContractValidator(clock=lambda: NOW),
        default_spec_loader=_default_spec_loader,
        direct_http_fetcher=yc_direct_fetcher,
        selector_drafter=None,
    )
    yc_preview = yc_service.discover(
        yc_url,
        preset=ExtractionPreset.MENTION,
        allow_browser_fallback=True,
    )
    assert yc_preview.connector_type == ConnectorType.STATIC_HTML
    assert yc_preview.preset == ExtractionPreset.MENTION
    assert yc_preview.contract_passed is True
    assert [m.title for m in yc_preview.sample_mentions] == ["Stripe", "Airbnb", "Dropbox"]
    assert posthog_url not in yc_direct_fetcher.requested_urls

    # 3. Legitimate third-party Algolia JSON API is NOT blocked by host mismatch
    algolia_url = "https://45bwzj1sgc-dsn.algolia.net/1/indexes/YCCompany_production/queries"
    ok_alg, _ = is_promotable_xhr_url(algolia_url)
    assert ok_alg is True
    algolia_body = json.dumps(
        {
            "results": [
                {
                    "hits": [
                        {
                            "objectID": "yc-1",
                            "name": "Stripe",
                            "url": "https://www.ycombinator.com/companies/stripe",
                            "description": "Financial infrastructure for the internet.",
                        },
                        {
                            "objectID": "yc-2",
                            "name": "Airbnb",
                            "url": "https://www.ycombinator.com/companies/airbnb",
                            "description": "Book unique homes and experiences.",
                        },
                        {
                            "objectID": "yc-3",
                            "name": "Coinbase",
                            "url": "https://www.ycombinator.com/companies/coinbase",
                            "description": "Cryptocurrency exchange and wallet platform.",
                        },
                    ]
                }
            ]
        }
    )
    alg_cands = rank_xhr_candidates(
        (
            CapturedJsonResponse(
                url=algolia_url,
                status_code=200,
                content_type="application/json",
                body=algolia_body,
            ),
        ),
        page_url=yc_url,
    )
    assert len(alg_cands) == 1
    assert alg_cands[0].item_selector == "json:$.results[0].hits"

    yc_alg_doc = yc_doc.model_copy(
        update={
            "captured_json_responses": (
                CapturedJsonResponse(
                    url=algolia_url,
                    status_code=200,
                    content_type="application/json",
                    body=algolia_body,
                ),
            )
        }
    )
    alg_probe_doc = RawDocument(
        url=algolia_url,
        status_code=200,
        content_type="application/json",
        body=algolia_body,
        fetched_at=NOW,
    )
    alg_service = SourceDiscoveryService(
        fetcher=_OfflineFetcher({yc_url: yc_alg_doc}),
        registry=build_default_registry(),
        validator=DataContractValidator(clock=lambda: NOW),
        default_spec_loader=_default_spec_loader,
        direct_http_fetcher=_OfflineFetcher({algolia_url: alg_probe_doc}),
        selector_drafter=None,
    )
    alg_preview = alg_service.discover(
        yc_url,
        preset=ExtractionPreset.MENTION,
        allow_browser_fallback=True,
    )
    assert alg_preview.connector_type == ConnectorType.JSON_API
    assert alg_preview.base_url == algolia_url
    assert alg_preview.contract_passed is True
    assert [m.title for m in alg_preview.sample_mentions] == ["Stripe", "Airbnb", "Coinbase"]


def test_r3_weworkremotely_rss_job_company_and_failing_rss_html_fallthrough() -> None:
    # 1. WeWorkRemotely-style RSS with "Company: Role Title" passes JOB contract cleanly
    wwr_page_url = "https://weworkremotely.example/remote-jobs"
    wwr_rss_url = "https://weworkremotely.example/remote-jobs.rss"
    wwr_html = (
        "<!doctype html><html><head>"
        '<link rel="alternate" type="application/rss+xml" href="/remote-jobs.rss">'
        "</head><body><main></main></body></html>"
    )
    wwr_rss = """<?xml version="1.0" encoding="UTF-8"?>
<rss version="2.0">
  <channel>
    <title>We Work Remotely: Remote Jobs</title>
    <link>https://weworkremotely.example/remote-jobs</link>
    <item>
      <guid>job-1</guid>
      <title>Acme Corp: Senior Python Engineer</title>
      <link>https://weworkremotely.example/remote-jobs/acme-senior-python</link>
      <pubDate>Tue, 22 Dec 2026 18:00:00 GMT</pubDate>
      <description>Build reliable distributed ingestion pipelines.</description>
    </item>
    <item>
      <guid>job-2</guid>
      <title>Lemon.io: Staff Backend Developer</title>
      <link>https://weworkremotely.example/remote-jobs/lemon-staff-backend</link>
      <pubDate>Tue, 22 Dec 2026 12:00:00 GMT</pubDate>
      <description>Work on core platform services.</description>
    </item>
  </channel>
</rss>
"""
    wwr_service, _ = _make_zero_llm_service(
        {
            wwr_page_url: _doc(wwr_page_url, wwr_html),
            wwr_rss_url: RawDocument(
                url=wwr_rss_url,
                status_code=200,
                content_type="application/rss+xml",
                body=wwr_rss,
                fetched_at=NOW,
            ),
        }
    )
    wwr_preview = wwr_service.discover(wwr_page_url, preset=ExtractionPreset.JOB)
    assert wwr_preview.connector_type == ConnectorType.RSS_ATOM
    assert wwr_preview.contract_passed is True
    assert wwr_preview.sample_mentions[0].extra_fields["company"] == "Acme Corp"
    assert wwr_preview.sample_mentions[1].extra_fields["company"] == "Lemon.io"

    # 2. RSS without company info MUST NOT short-circuit; falls through to HTML JOB discovery
    fallback_page = "https://board.example/jobs"
    fallback_rss = "https://board.example/jobs.rss"
    fallback_html = (
        "<!doctype html><html><head>"
        "<title>Jobs at Orbital Labs</title>"
        '<link rel="alternate" type="application/rss+xml" href="/jobs.rss">'
        "</head><body><main>"
        '<div class="job-opening"><a class="job-link" href="/jobs/1">Rust Systems Engineer</a>'
        '<span class="location">Remote</span></div>'
        '<div class="job-opening"><a class="job-link" href="/jobs/2">ML Infrastructure Engineer</a>'
        '<span class="location">NYC</span></div>'
        '<div class="job-opening"><a class="job-link" href="/jobs/3">Platform SRE</a>'
        '<span class="location">London</span></div>'
        "</main></body></html>"
    )
    companyless_rss = """<?xml version="1.0" encoding="UTF-8"?>
<rss version="2.0">
  <channel>
    <title>Generic Jobs Feed</title>
    <link>https://board.example/jobs</link>
    <item>
      <guid>j-1</guid>
      <title>Rust Systems Engineer</title>
      <link>https://board.example/jobs/1</link>
      <pubDate>Tue, 22 Dec 2026 18:00:00 GMT</pubDate>
      <description>Systems engineering role.</description>
    </item>
  </channel>
</rss>
"""
    fb_service, _ = _make_zero_llm_service(
        {
            fallback_page: _doc(fallback_page, fallback_html),
            fallback_rss: RawDocument(
                url=fallback_rss,
                status_code=200,
                content_type="application/rss+xml",
                body=companyless_rss,
                fetched_at=NOW,
            ),
        }
    )
    fb_preview = fb_service.discover(fallback_page, preset=ExtractionPreset.JOB)
    assert fb_preview.connector_type == ConnectorType.STATIC_HTML
    assert fb_preview.contract_passed is True
    assert fb_preview.sample_mentions[0].extra_fields["company"] == "Orbital Labs"
    assert any("falling back to HTML discovery" in note for note in fb_preview.notes)


def test_r3_amazon_mixed_siblings_data_component_type_and_offscreen_price() -> None:
    amz_url = "https://www.amazon.example/s?k=mechanical+keyboard"
    items = (
        ("B01KEY01", "Keychron K2 Pro Wireless Mechanical Keyboard", "$99.99"),
        ("B01KEY02", "NuPhy Air75 V2 Low Profile Keyboard", "$119.95"),
        ("B01KEY03", "Epomaker TH80 Pro 75% Hot Swappable Keyboard", "$79.99"),
        ("B01KEY04", "Logitech MX Mechanical Wireless Illuminated", "$169.00"),
        ("B01KEY05", "Royal Kludge RK61 60% Wireless Keyboard", "$49.99"),
    )
    cards: list[str] = []
    for idx, (asin, title, price) in enumerate(items):
        if idx in (1, 3):
            cards.append(
                '<div class="s-result-item s-widget ad-banner">'
                '<span class="promo">Sponsored Brand Banner</span></div>'
            )
        cards.append(
            f'<div data-component-type="s-search-result" data-asin="{asin}" '
            f'class="sg-col-20-of-24 s-result-item">'
            f'  <h2><a class="a-link-normal" href="/dp/{asin}">'
            f'    <span class="a-text-normal">{title}</span>'
            f"  </a></h2>"
            f'  <span class="a-price">'
            f'    <span class="a-offscreen">{price}</span>'
            f'    <span aria-hidden="true">{price}</span>'
            f"  </span>"
            f"</div>"
        )
    amz_html = (
        "<!doctype html><html><head><title>Amazon.com : mechanical keyboard</title></head>"
        f'<body><main><div class="s-main-slot">{"".join(cards)}</div></main></body></html>'
    )
    service, _ = _make_zero_llm_service({amz_url: _doc(amz_url, amz_html)})
    preview = service.discover(amz_url, preset=ExtractionPreset.PRODUCT)

    assert preview.contract_passed is True
    assert preview.needs_manual_selectors is False
    assert preview.custom_selector_yaml is not None
    assert preview.custom_selector_config is not None
    assert preview.custom_selector_config.item_selector == (
        'css:div[data-component-type="s-search-result"]'
    )

    spec = parse_selector_yaml(preview.custom_selector_yaml)
    source = SourceConfig(
        source_id=preview.source_id,
        connector_type=ConnectorType.STATIC_HTML,
        base_url=amz_url,
        preset=ExtractionPreset.PRODUCT,
    )
    parsed = StaticHtmlParser().parse(_doc(amz_url, amz_html), source, spec)
    assert len(parsed) == 5
    assert [m.title for m in parsed] == [t for _, t, _ in items]
    assert [m.extra_fields["price"] for m in parsed] == pytest.approx(
        [99.99, 119.95, 79.99, 169.0, 49.99]
    )


def test_r3_steam_repeating_anchor_cards_with_free_to_play_price() -> None:
    steam_url = "https://store.steampowered.example/search/?filter=topsellers"
    games = (
        ("1091500", "Cyberpunk 2077", "$59.99"),
        ("1245620", "Elden Ring", "$59.99"),
        ("730", "Counter-Strike 2", "Free To Play"),
        ("1086940", "Baldur's Gate 3", "$59.99"),
        ("413150", "Stardew Valley", "$14.99"),
    )
    rows = "\n".join(
        f'<a class="search_result_row" data-ds-appid="{appid}" href="/app/{appid}/">'
        f'  <div class="responsive_search_name_combined">'
        f'    <span class="title">{name}</span>'
        f'    <div class="discount_final_price">{price}</div>'
        f"  </div>"
        f"</a>"
        for appid, name, price in games
    )
    steam_html = (
        "<!doctype html><html><head><title>Steam Search</title></head>"
        f'<body><main><div id="search_resultsRows">{rows}</div></main></body></html>'
    )
    service, _ = _make_zero_llm_service({steam_url: _doc(steam_url, steam_html)})
    preview = service.discover(steam_url, preset=ExtractionPreset.PRODUCT)

    assert preview.contract_passed is True
    assert preview.needs_manual_selectors is False
    assert preview.custom_selector_yaml is not None
    assert preview.custom_selector_config is not None
    assert preview.custom_selector_config.item_selector == "css:a.search_result_row"
    assert preview.custom_selector_config.fields["canonical_url"].expr == ("xpath:./@href",)

    spec = parse_selector_yaml(preview.custom_selector_yaml)
    source = SourceConfig(
        source_id=preview.source_id,
        connector_type=ConnectorType.STATIC_HTML,
        base_url=steam_url,
        preset=ExtractionPreset.PRODUCT,
    )
    parsed = StaticHtmlParser().parse(_doc(steam_url, steam_html), source, spec)
    assert len(parsed) == 5
    assert [m.title for m in parsed] == [name for _, name, _ in games]
    assert [m.extra_fields["price"] for m in parsed] == pytest.approx(
        [59.99, 59.99, 0.0, 59.99, 14.99]
    )
    assert parsed[2].canonical_url == "https://store.steampowered.example/app/730/"

    # Generic to_float("Free") MUST still return None (never coerce ratings/counts to 0.0)
    assert coerce_float("Free") is None
    assert apply_transform("Free", "to_float") is None


def test_r3_greenhouse_single_company_ats_job_board_without_per_row_company() -> None:
    gh_jobs_url = "https://job-boards.greenhouse.example/anthropic"
    jobs = (
        ("401", "Research Engineer, Alignment", "San Francisco, CA"),
        ("402", "Staff Distributed Systems Engineer", "New York, NY"),
        ("403", "Security Infrastructure Engineer", "London, UK"),
        ("404", "Developer Relations Engineer", "Remote - US"),
    )
    rows = "\n".join(
        f'<tr class="job-post">'
        f'  <td class="cell">'
        f'    <a href="/anthropic/jobs/{jid}">'
        f'      <p class="job-title">{title}</p>'
        f'      <p class="location">{loc}</p>'
        f"    </a>"
        f"  </td>"
        f"</tr>"
        for jid, title, loc in jobs
    )
    gh_jobs_html = (
        "<!doctype html><html><head>"
        "<title>Jobs at Anthropic</title>"
        '<meta property="og:type" content="article">'
        "</head><body><main>"
        f'<table class="job-table"><tbody>{rows}</tbody></table>'
        "</main></body></html>"
    )
    service, _ = _make_zero_llm_service({gh_jobs_url: _doc(gh_jobs_url, gh_jobs_html)})
    preview = service.discover(gh_jobs_url, preset=ExtractionPreset.JOB)

    assert preview.contract_passed is True
    assert preview.needs_manual_selectors is False
    assert preview.custom_selector_yaml is not None
    assert all(s.preset != ExtractionPreset.ARTICLE for s in preview.suggested_presets)

    spec = parse_selector_yaml(preview.custom_selector_yaml)
    source = SourceConfig(
        source_id=preview.source_id,
        connector_type=ConnectorType.STATIC_HTML,
        base_url=gh_jobs_url,
        preset=ExtractionPreset.JOB,
    )
    parsed = StaticHtmlParser().parse(_doc(gh_jobs_url, gh_jobs_html), source, spec)
    assert len(parsed) == 4
    assert [m.title for m in parsed] == [t for _, t, _ in jobs]
    assert all(m.extra_fields["company"] == "Anthropic" for m in parsed)
    assert [m.extra_fields["location"] for m in parsed] == [loc for _, _, loc in jobs]


def test_r3_keychron_crawl_details_utility_classes_zero_llm_product_group() -> None:
    listing_url = "https://www.keychron.example/collections/all-keyboards"
    slugs = ("keychron-q1-pro", "keychron-k2-he", "keychron-v3-max", "keychron-q6-max")
    # Utility-only Tailwind classes on wrappers & anchors (no semantic card class)
    cards = "\n".join(
        f'<div class="flex flex-col p-4">'
        f'  <a class="block text-sm font-medium" href="/products/{slug}">'
        f"    {slug.replace('-', ' ').title()}</a>"
        f"</div>"
        for slug in slugs
    )
    listing_html = (
        "<!doctype html><html><body>"
        '<header><nav><a href="/cart">Cart</a><a href="/account">Account</a></nav></header>'
        f'<main><div class="grid gap-4">{cards}</div></main>'
        "</body></html>"
    )
    detail_url = f"https://www.keychron.example/products/{slugs[0]}"
    detail_ld = {
        "@context": "https://schema.org",
        "@type": "ProductGroup",
        "name": "Keychron Q1 Pro Wireless Custom Mechanical Keyboard",
        "hasVariant": [
            {
                "@type": "Product",
                "sku": "Q1P-M1",
                "offers": {
                    "@type": "Offer",
                    "price": "199.00",
                    "priceCurrency": "USD",
                    "availability": "https://schema.org/InStock",
                },
            }
        ],
    }
    detail_html = (
        "<!doctype html><html><head>"
        f'<script type="application/ld+json">{json.dumps(detail_ld)}</script>'
        "</head><body><main><h1>Keychron Q1 Pro</h1></main></body></html>"
    )
    service, _ = _make_zero_llm_service(
        {
            listing_url: _doc(listing_url, listing_html),
            detail_url: _doc(detail_url, detail_html),
        }
    )
    preview = service.discover(
        listing_url,
        preset=ExtractionPreset.PRODUCT,
        crawl_details=True,
    )
    assert preview.contract_passed is True
    assert preview.needs_manual_selectors is False
    assert not any("no LLM key configured" in n for n in preview.notes)
    assert preview.custom_selector_config is not None
    assert preview.custom_selector_config.embedded_state is not None
    assert preview.custom_selector_config.detail_page is not None
    assert preview.sample_mentions[0].extra_fields["price"] == pytest.approx(199.0)


# --- Slice R3.1 Real-World 10/11 Extraction & Parity Regression Tests (Offline, $0 LLM) ---


def test_r31_large_dom_pruned_main_amazon_php_currency_steam_and_tech_spec_guards() -> None:
    from faramir.domain.field_coercion import CURRENCY_PRICE_RE, coerce_extracted_field
    from faramir.domain.schemas import ExtractionFieldType

    # 1. Currency table parses ISO-4217 & regional symbols cleanly while rejecting tech specs
    for raw_price, expected in (
        ("PHP 1,926.92", 1926.92),
        ("₱1,926.92", 1926.92),
        ("S$ 149.00", 149.0),
        ("RM 299.50", 299.5),
        ("USD 49.95", 49.95),
        ("1.299,00 €", 1299.0),
    ):
        assert CURRENCY_PRICE_RE.search(raw_price) is not None
        assert coerce_extracted_field(raw_price, ExtractionFieldType.PRICE) == pytest.approx(
            expected
        )
        assert apply_transform(raw_price, "parse_price") == pytest.approx(expected)

    for tech_spec in ("USB 3.0", "DDR 5", "RTX 4090", "QMK 2", "USB 3", "try 3 times"):
        assert CURRENCY_PRICE_RE.search(tech_spec) is None
        assert coerce_extracted_field(tech_spec, ExtractionFieldType.PRICE) is None
        assert apply_transform(tech_spec, "parse_price") is None

    assert coerce_extracted_field("Free", ExtractionFieldType.PRICE) is None
    assert apply_transform("Free", "parse_price") == pytest.approx(0.0)

    # 2. Amazon-like 3,500+ boilerplate nav/aside/svg nodes before <main> with PHP prices
    boilerplate_nav = "".join(
        f'<li><a href="/cat/{i}"><span>Category {i}</span></a>'
        '<svg><path d="M0 0"></path></svg></li>'
        for i in range(900)
    )
    boilerplate_aside = "".join(
        f'<div class="facet-row"><label><span>Filter {i}</span></label></div>'
        for i in range(900)
    )
    amz_url = "https://www.amazon.example/s?k=keyboard"
    amz_items = (
        ("B09PHP01", "Keychron K2 Wireless Keyboard", "PHP 1,926.92"),
        ("B09PHP02", "NuPhy Air75 Low Profile", "PHP 6,450.00"),
        ("B09PHP03", "Epomaker TH80 Hot Swap", "PHP 4,199.50"),
        ("B09PHP04", "Logitech MX Mechanical", "PHP 8,995.00"),
        ("B09PHP05", "Royal Kludge RK61 Wireless", "PHP 2,350.25"),
    )
    amz_cards = "".join(
        f'<div data-component-type="s-search-result" data-asin="{asin}" class="s-result-item">'
        f'  <h2><a class="a-link-normal" href="/dp/{asin}">'
        f'    <span class="a-text-normal">{title}</span>'
        f"  </a></h2>"
        f'  <span class="a-price">'
        f'    <span class="a-offscreen">{price}</span>'
        f'    <span aria-hidden="true">{price}</span>'
        f"  </span>"
        f"</div>"
        for asin, title, price in amz_items
    )
    amz_html = (
        "<!doctype html><html><body>"
        f"<header><nav><ul>{boilerplate_nav}</ul></nav></header>"
        f"<aside>{boilerplate_aside}</aside>"
        f'<main><div class="s-main-slot">{amz_cards}</div></main>'
        "</body></html>"
    )
    amz_service, _ = _make_zero_llm_service({amz_url: _doc(amz_url, amz_html)})
    amz_preview = amz_service.discover(amz_url, preset=ExtractionPreset.PRODUCT)
    assert amz_preview.contract_passed is True
    assert amz_preview.custom_selector_yaml is not None
    assert amz_preview.custom_selector_config is not None
    assert amz_preview.custom_selector_config.item_selector == (
        'css:div[data-component-type="s-search-result"]'
    )
    amz_spec = parse_selector_yaml(amz_preview.custom_selector_yaml)
    amz_parsed = StaticHtmlParser().parse(
        _doc(amz_url, amz_html),
        SourceConfig(
            source_id=amz_preview.source_id,
            connector_type=ConnectorType.STATIC_HTML,
            base_url=amz_url,
            preset=ExtractionPreset.PRODUCT,
        ),
        amz_spec,
    )
    assert len(amz_parsed) == 5
    assert amz_parsed[0].extra_fields["price"] == pytest.approx(1926.92)
    assert [m.extra_fields["price"] for m in amz_parsed] == pytest.approx(
        [1926.92, 6450.0, 4199.5, 8995.0, 2350.25]
    )

    # 3. Steam-like 3,500+ header/sidebar nodes before 5 <a class="search_result_row"> (no <main>)
    steam_url = "https://store.steampowered.example/search/?filter=topsellers"
    steam_games = (
        ("1091500", "Cyberpunk 2077", "PHP 2,599.00"),
        ("1245620", "Elden Ring", "PHP 2,399.95"),
        ("730", "Counter-Strike 2", "Free To Play"),
        ("1086940", "Baldur's Gate 3", "PHP 2,599.00"),
        ("413150", "Stardew Valley", "PHP 419.95"),
    )
    steam_rows = "".join(
        f'<a class="search_result_row" data-ds-appid="{appid}" href="/app/{appid}/">'
        f'  <div class="responsive_search_name_combined">'
        f'    <span class="title">{name}</span>'
        f'    <div class="discount_final_price">{price}</div>'
        f"  </div>"
        f"</a>"
        for appid, name, price in steam_games
    )
    steam_html = (
        "<!doctype html><html><body>"
        f"<header><nav><ul>{boilerplate_nav}</ul></nav></header>"
        f"<aside>{boilerplate_aside}</aside>"
        f'<div class="page_content"><div id="search_resultsRows">{steam_rows}</div></div>'
        "</body></html>"
    )
    steam_service, _ = _make_zero_llm_service({steam_url: _doc(steam_url, steam_html)})
    steam_preview = steam_service.discover(steam_url, preset=ExtractionPreset.PRODUCT)
    assert steam_preview.contract_passed is True
    assert steam_preview.custom_selector_yaml is not None
    steam_spec = parse_selector_yaml(steam_preview.custom_selector_yaml)
    steam_parsed = StaticHtmlParser().parse(
        _doc(steam_url, steam_html),
        SourceConfig(
            source_id=steam_preview.source_id,
            connector_type=ConnectorType.STATIC_HTML,
            base_url=steam_url,
            preset=ExtractionPreset.PRODUCT,
        ),
        steam_spec,
    )
    assert len(steam_parsed) == 5
    assert [m.title for m in steam_parsed] == [name for _, name, _ in steam_games]
    assert [m.extra_fields["price"] for m in steam_parsed] == pytest.approx(
        [2599.0, 2399.95, 0.0, 2599.0, 419.95]
    )


def test_r31_headless_next_data_handle_url_resolution_and_anti_url_collapse_gate() -> None:
    # 1. Gymshark-like #__NEXT_DATA__ hits with handle, price, sku, inStock (no variants/url)
    gs_url = "https://www.gymshark.example/collections/mens-t-shirts"
    next_payload = {
        "props": {
            "pageProps": {
                "hits": [
                    {
                        "id": "gs-1",
                        "title": "Crest T-Shirt - Black",
                        "handle": "gymshark-crest-t-shirt-black-aw24",
                        "price": 30,
                        "sku": "B5B5F-BB2J",
                        "inStock": True,
                    },
                    {
                        "id": "gs-2",
                        "title": "Arrival Regular Fit T-Shirt - Navy",
                        "handle": "gymshark-arrival-t-shirt-navy-aw24",
                        "price": 26,
                        "sku": "B2A3K-UBCY",
                        "inStock": True,
                    },
                    {
                        "id": "gs-3",
                        "title": "Apex Seamless T-Shirt - Charcoal",
                        "handle": "gymshark-apex-seamless-t-shirt-charcoal",
                        "price": 44,
                        "sku": "A4A8Q-GB7N",
                        "inStock": False,
                    },
                    {
                        "id": "gs-4",
                        "title": "Power Washed Oversized T-Shirt - Olive",
                        "handle": "gymshark-power-oversized-t-shirt-olive",
                        "price": 38,
                        "sku": "A5A9P-EBTF",
                        "inStock": True,
                    },
                ]
            }
        }
    }
    gs_html = (
        "<!doctype html><html><head><title>Mens T-Shirts</title></head><body>"
        '<div id="__next"></div>'
        f'<script id="__NEXT_DATA__" type="application/json">{json.dumps(next_payload)}</script>'
        "</body></html>"
    )
    gs_service, _ = _make_zero_llm_service({gs_url: _doc(gs_url, gs_html)})
    gs_preview = gs_service.discover(gs_url, preset=ExtractionPreset.PRODUCT)
    assert gs_preview.contract_passed is True
    assert gs_preview.custom_selector_yaml is not None
    gs_spec = parse_selector_yaml(gs_preview.custom_selector_yaml)
    gs_parsed = StaticHtmlParser().parse(
        _doc(gs_url, gs_html),
        SourceConfig(
            source_id=gs_preview.source_id,
            connector_type=ConnectorType.STATIC_HTML,
            base_url=gs_url,
            preset=ExtractionPreset.PRODUCT,
        ),
        gs_spec,
    )
    assert len(gs_parsed) == 4
    assert [m.canonical_url for m in gs_parsed] == [
        "https://www.gymshark.example/products/gymshark-crest-t-shirt-black-aw24",
        "https://www.gymshark.example/products/gymshark-arrival-t-shirt-navy-aw24",
        "https://www.gymshark.example/products/gymshark-apex-seamless-t-shirt-charcoal",
        "https://www.gymshark.example/products/gymshark-power-oversized-t-shirt-olive",
    ]
    assert [m.extra_fields["price"] for m in gs_parsed] == pytest.approx([30.0, 26.0, 44.0, 38.0])

    # 2. Anti-URL-collapse gate: 5 items sharing 1 canonical_url MUST fail discovery
    collapse_url = "https://collapsed.example/api/items"
    collapsed_json = json.dumps(
        {
            "items": [
                {"id": f"i-{idx}", "title": f"Collapsed Item {idx}", "price": 10 + idx}
                for idx in range(5)
            ]
        }
    )
    collapse_doc = RawDocument(
        url=collapse_url,
        status_code=200,
        content_type="application/json",
        body=collapsed_json,
        fetched_at=NOW,
    )
    collapse_service, _ = _make_zero_llm_service({collapse_url: collapse_doc})
    collapse_preview = collapse_service.discover(collapse_url, preset=ExtractionPreset.PRODUCT)
    assert collapse_preview.contract_passed is False
    assert collapse_preview.needs_manual_selectors is True

    # Direct _evaluate check verifies explicit URL collapse violation message
    collapse_spec = SelectorConfig.model_validate(
        {
            "version": "1.0.0",
            "connector_type": "json_api",
            "tier": 1,
            "engine": "json_path",
            "item_selector": "json:$.items",
            "fields": {
                "external_id": {"expr": ["json:$.id"], "transform": "to_str"},
                "title": {"expr": ["json:$.title"], "transform": "strip"},
                "body": {"expr": ["json:$.title"], "transform": "strip"},
            },
            "extra_fields": {"price": {"expr": ["json:$.price"]}},
        }
    )
    eval_preview, eval_count = collapse_service._evaluate(
        connector_type=ConnectorType.JSON_API,
        source_id="collapsed-example",
        base_url=collapse_url,
        keywords=(),
        target_doc=collapse_doc,
        selector_override=collapse_spec,
        preset=ExtractionPreset.PRODUCT,
    )
    assert eval_count == 5
    assert eval_preview.contract_passed is False
    assert any("URL collapse:" in v for v in eval_preview.contract_violations)


def test_r31_detail_link_heuristics_excludes_announcement_banner_and_sibling_collections() -> None:
    from faramir.connectors.static_html.detail_link_heuristics import find_candidate_detail_urls
    from faramir.connectors.structural_healer import synthesize_detail_link_selectors

    listing_url = "https://www.keychron.example/collections/all-keyboards"
    product_slugs = (
        "keychron-q1-max",
        "keychron-k2-he",
        "keychron-v1-max",
        "keychron-q6-max",
        "keychron-k8-pro",
        "keychron-q3-he",
    )
    cards = "\n".join(
        f'<div class="grid-product">'
        f'  <a class="grid-product__link" href="/collections/all-keyboards/products/{slug}">'
        f"    {slug.replace('-', ' ').title()}</a>"
        f"</div>"
        for slug in product_slugs
    )
    html = (
        "<!doctype html><html><body>"
        '<div class="announcement__text">'
        '  <a href="/collections/holiday-sale-2026">Holiday Sale 2026 - Save 20%</a>'
        "</div>"
        '<div class="promo-bar">'
        '  <a href="/collections/clearance-deals">Clearance Deals Now Live</a>'
        "</div>"
        "<main>"
        '<div class="collection-pills">'
        '  <a href="/collections/wireless-keyboards">Wireless Keyboards</a>'
        '  <a href="/collections/low-profile-keyboards">Low Profile Keyboards</a>'
        '  <a href="/collections/custom-keyboards">Custom Keyboards</a>'
        "</div>"
        f'<div class="collection-grid">{cards}</div>'
        "</main></body></html>"
    )
    listing_doc = _doc(listing_url, html)

    candidates = find_candidate_detail_urls(listing_doc, max_candidates=10)
    assert len(candidates) == 6
    assert all("/products/" in url for url in candidates)
    assert all("holiday-sale-2026" not in url for url in candidates)

    ranked = synthesize_detail_link_selectors(listing_doc, max_candidates=3)
    assert ranked
    top_sel, top_urls = ranked[0]
    assert "announcement" not in top_sel
    assert len(set(top_urls)) >= 2
    assert all("/products/" in url for url in top_urls)


def test_r31_static_html_parser_css_xpath_tags_parity() -> None:
    html = (
        "<!doctype html><html><body><main>"
        '<article class="post">'
        '  <h2><a href="/posts/1">First Post</a></h2>'
        '  <p class="summary">First summary text here.</p>'
        '  <div class="tags"><span class="tag">python</span><span class="tag">postgres</span></div>'
        "</article>"
        '<article class="post">'
        '  <h2><a href="/posts/2">Second Post</a></h2>'
        '  <p class="summary">Second summary text here.</p>'
        '  <div class="tags"><span class="tag">rust, sqlite</span></div>'
        "</article>"
        "</main></body></html>"
    )
    spec = SelectorConfig.model_validate(
        {
            "version": "1.0.0",
            "connector_type": "static_html",
            "tier": 2,
            "engine": "parsel_html",
            "item_selector": "css:article.post",
            "fields": {
                "external_id": {"expr": ["css:h2 a::attr(href)"]},
                "canonical_url": {
                    "expr": ["css:h2 a::attr(href)"],
                    "transform": "resolve_relative_url",
                },
                "title": {"expr": ["css:h2 a::text"], "transform": "strip"},
                "body": {"expr": ["css:p.summary::text"], "transform": "strip"},
                "tags": {"expr": ["css:.tag::text"]},
            },
        }
    )
    source = SourceConfig(
        source_id="tags-parity",
        connector_type=ConnectorType.STATIC_HTML,
        base_url="https://blog.example.com/",
    )
    parsed = StaticHtmlParser().parse(_doc("https://blog.example.com/", html), source, spec)
    assert len(parsed) == 2
    assert parsed[0].tags == ("python", "postgres")
    assert parsed[1].tags == ("rust", "sqlite")


def test_r31_site_playbook_verified_selector_seed_fast_path() -> None:
    from faramir.domain.memory import SitePlaybook

    url = "https://known.example.com/catalog"
    html = (
        "<!doctype html><html><body><main>"
        '<div class="promo-slot"><a href="/p/a">Promo A</a><span>$10.00</span></div>'
        '<div class="promo-slot"><a href="/p/b">Promo B</a><span>$20.00</span></div>'
        '<div class="promo-slot"><a href="/p/c">Promo C</a><span>$30.00</span></div>'
        '<div class="promo-slot"><a href="/p/d">Promo D</a><span>$40.00</span></div>'
        '<section class="verified-product">'
        '  <h3><a href="/products/alpha">Verified Alpha</a></h3>'
        '  <span class="price">$199.00</span>'
        "</section>"
        '<section class="verified-product">'
        '  <h3><a href="/products/beta">Verified Beta</a></h3>'
        '  <span class="price">$249.00</span>'
        "</section>"
        "</main></body></html>"
    )

    class _MemStore:
        def load(self, domain: str) -> SitePlaybook | None:
            if domain == "known.example.com":
                return SitePlaybook(
                    domain=domain,
                    verified_item_selector="css:section.verified-product",
                    strategy_health="healthy",
                )
            return None

        def record_facts(self, domain: str, **kwargs: object) -> SitePlaybook | None:
            return None

        def record_drift(self, domain: str, **kwargs: object) -> SitePlaybook | None:
            return None

        def list_domains(self) -> tuple[str, ...]:
            return ("known.example.com",)

    service = SourceDiscoveryService(
        fetcher=_OfflineFetcher({url: _doc(url, html)}),
        registry=build_default_registry(),
        validator=DataContractValidator(clock=lambda: NOW),
        default_spec_loader=_default_spec_loader,
        selector_drafter=None,
        memory_store=_MemStore(),
    )
    preview = service.discover(url, preset=ExtractionPreset.PRODUCT)
    assert preview.contract_passed is True
    assert preview.custom_selector_config is not None
    assert preview.custom_selector_config.item_selector == "css:section.verified-product"
    assert [m.title for m in preview.sample_mentions] == ["Verified Alpha", "Verified Beta"]


# --- Slice R3.2: Close All 5 Remaining Round-3 Extraction Gaps (Offline, $0 LLM) ---


def test_r32_amazon_sidebar_filter_noise_and_practical_price_null_tolerance() -> None:
    from faramir.domain.models import RawMention
    from faramir.domain.schemas import PRESET_SCHEMAS

    amz_url = "https://www.amazon.example/s?k=mechanical+keyboard"
    sidebar_filters = "".join(
        f'<li class="a-spacing-micro">'
        f'  <a class="a-link-normal s-navigation-item" href="/s?k=keyboard&rh=f_{i}">'
        f'    <input type="checkbox" id="chk-{i}"><label for="chk-{i}">Brand {i}</label>'
        f"  </a>"
        f"</li>"
        for i in range(155)
    )
    priced_items = (
        ("B0R32AMZ01", "Keychron K2 Pro Wireless Keyboard", "PHP 1,926.92"),
        ("B0R32AMZ02", "NuPhy Air75 V2 Low Profile Keyboard", "PHP 6,450.00"),
        ("B0R32AMZ03", "Epomaker TH80 Pro Hot Swap Keyboard", "PHP 4,199.50"),
        ("B0R32AMZ04", "Logitech MX Mechanical Wireless", "PHP 8,995.00"),
        ("B0R32AMZ05", "Royal Kludge RK61 60% Wireless", "PHP 2,350.25"),
        ("B0R32AMZ06", "Akko 5075B Plus Gasket Mount", "PHP 3,890.00"),
        ("B0R32AMZ07", "Aula F75 Tri-Mode Mechanical", "PHP 2,799.00"),
    )
    cards = [
        f'<div data-component-type="s-search-result" data-asin="{asin}" class="s-result-item">'
        f'  <h2><a class="a-link-normal" href="/dp/{asin}">'
        f'    <span class="a-text-normal">{title}</span>'
        f"  </a></h2>"
        f'  <span class="a-price">'
        f'    <span class="a-offscreen">{price}</span>'
        f'    <span aria-hidden="true">{price}</span>'
        f"  </span>"
        f"</div>"
        for asin, title, price in priced_items
    ]
    # 8th card has "See options" and no .a-price -> 1/8 = 12.5% null (<= 25% allowed)
    cards.append(
        '<div data-component-type="s-search-result" data-asin="B0R32AMZ08" class="s-result-item">'
        '  <h2><a class="a-link-normal" href="/dp/B0R32AMZ08">'
        '    <span class="a-text-normal">Wooting 60HE Analog Keyboard</span>'
        "  </a></h2>"
        '  <span class="a-color-secondary">See options</span>'
        "</div>"
    )
    amz_html = (
        "<!doctype html><html><body>"
        f'<div id="search"><div class="s-left-rail"><ul>{sidebar_filters}</ul></div>'
        f'<div class="s-main-slot">{"".join(cards)}</div></div>'
        "</body></html>"
    )

    service, _ = _make_zero_llm_service({amz_url: _doc(amz_url, amz_html)})
    preview = service.discover(amz_url, preset=ExtractionPreset.PRODUCT)

    assert preview.contract_passed is True
    assert preview.needs_manual_selectors is False
    assert preview.custom_selector_yaml is not None
    assert preview.custom_selector_config is not None
    assert preview.custom_selector_config.item_selector == (
        'css:div[data-component-type="s-search-result"]'
    )

    spec = parse_selector_yaml(preview.custom_selector_yaml)
    source = SourceConfig(
        source_id=preview.source_id,
        connector_type=ConnectorType.STATIC_HTML,
        base_url=amz_url,
        preset=ExtractionPreset.PRODUCT,
    )
    parsed = StaticHtmlParser().parse(_doc(amz_url, amz_html), source, spec)
    assert len(parsed) == 8
    assert parsed[0].title == "Keychron K2 Pro Wireless Keyboard"
    assert parsed[0].canonical_url == "https://www.amazon.example/dp/B0R32AMZ01"
    assert parsed[0].extra_fields["price"] == pytest.approx(1926.92)
    assert parsed[7].extra_fields.get("price") is None

    # 50%-null price batch (2/4 missing) MUST still fail PRODUCT contract (0.50 > 0.25)
    validator = DataContractValidator(clock=lambda: NOW)
    _, default_contract = _default_spec_loader(ConnectorType.STATIC_HTML, "amz-half-null")
    half_null_batch = [
        RawMention(
            source_id="amz-half-null",
            selector_version="1.0.0",
            fetched_at=NOW,
            title=f"Keyboard {i}",
            canonical_url=f"https://www.amazon.example/dp/B0000{i}",
            extra_fields={"price": 99.0 if i < 2 else None},
        )
        for i in range(4)
    ]
    report = validator.validate(
        half_null_batch,
        default_contract,
        VolumeBaseline(source_id="amz-half-null", window_days=7),
        extraction_schema=PRESET_SCHEMAS[ExtractionPreset.PRODUCT],
    )
    assert report.passed is False
    assert report.null_rates["price"] == pytest.approx(0.5)
    assert any(
        v.field_name == "price" and v.rule_name == "max_null_rate" for v in report.violations
    )


def test_r32_steam_300_sidebar_filters_and_first_six_free_stride_price_sampling() -> None:
    steam_url = "https://store.steampowered.example/search/?filter=topsellers"
    filter_rows = "".join(
        f'<div class="tab_filter_control_row" data-param="tags" data-value="{i}">'
        f'  <span class="tab_filter_control_checkbox"></span>'
        f'  <span class="tab_filter_control_label">Tag {i}</span>'
        f"</div>"
        for i in range(310)
    )
    games = (
        ("730", "Counter-Strike 2", "Free"),
        ("570", "Dota 2", "Free"),
        ("1172470", "Apex Legends", "Free"),
        ("2357570", "Overwatch 2", "Free"),
        ("2074920", "The First Descendant", "Free"),
        ("2767030", "Marvel Rivals", "Free"),
        ("1091500", "Cyberpunk 2077", "₱1,399.60"),
        ("1245620", "Elden Ring", "₱2,399.95"),
        ("1086940", "Baldur's Gate 3", "₱2,599.00"),
        ("413150", "Stardew Valley", "₱419.95"),
        ("1145360", "Hades", "₱765.00"),
        ("367520", "Hollow Knight", "₱459.95"),
    )
    rows = "".join(
        f'<a class="search_result_row" data-ds-appid="{appid}" href="/app/{appid}/">'
        f'  <div class="responsive_search_name_combined">'
        f'    <span class="title">{name}</span>'
        f'    <div class="discount_final_price">{price}</div>'
        f"  </div>"
        f"</a>"
        for appid, name, price in games
    )
    steam_html = (
        "<!doctype html><html><head><title>Steam Search</title></head><body>"
        f'<div class="rightcol"><div id="additional_search_options">{filter_rows}</div></div>'
        f'<div class="leftcol"><div id="search_resultsRows">{rows}</div></div>'
        "</body></html>"
    )

    service, _ = _make_zero_llm_service({steam_url: _doc(steam_url, steam_html)})
    preview = service.discover(steam_url, preset=ExtractionPreset.PRODUCT)

    assert preview.contract_passed is True
    assert preview.needs_manual_selectors is False
    assert preview.custom_selector_yaml is not None
    assert preview.custom_selector_config is not None
    assert preview.custom_selector_config.item_selector == "css:a.search_result_row"

    spec = parse_selector_yaml(preview.custom_selector_yaml)
    source = SourceConfig(
        source_id=preview.source_id,
        connector_type=ConnectorType.STATIC_HTML,
        base_url=steam_url,
        preset=ExtractionPreset.PRODUCT,
    )
    parsed = StaticHtmlParser().parse(_doc(steam_url, steam_html), source, spec)
    assert len(parsed) == 12
    assert [m.extra_fields["price"] for m in parsed[:6]] == pytest.approx([0.0] * 6)
    assert parsed[6].extra_fields["price"] == pytest.approx(1399.6)
    assert [m.extra_fields["price"] for m in parsed[6:]] == pytest.approx(
        [1399.6, 2399.95, 2599.0, 419.95, 765.0, 459.95]
    )


def test_r32_keychron_collection_product_paths_crawl_details_and_inpage_fallback() -> None:
    from faramir.connectors.static_html.detail_link_heuristics import find_candidate_detail_urls

    listing_url = "https://www.keychron.example/collections/all-keyboards"
    slugs = (
        "keychron-k8-he-wireless",
        "keychron-q1-max-qmk",
        "keychron-v1-max-wireless",
        "keychron-q6-max-full",
        "keychron-k2-he-special",
        "keychron-q3-he-tkl",
    )
    cards = "\n".join(
        f'<div class="grid-product">'
        f'  <a class="grid-product__link" href="/collections/all-keyboards/products/{slug}">'
        f'    <div class="grid-product__title">{slug.replace("-", " ").title()}</div>'
        f'    <span class="grid-product__price">$139.00</span>'
        f"  </a>"
        f"</div>"
        for slug in slugs
    )
    # Realistic Shopify Impulse wrapper with drawer-page-content + announcement banner
    listing_html = (
        '<!doctype html><html><body class="template-collection has-cart-drawer">'
        '<div id="PageContainer" class="page-container drawer-page-content">'
        '<div class="announcement__text">'
        '  <a href="/collections/holiday-sale-2026">Holiday Sale 2026 - Save 20%</a>'
        "</div>"
        "<main>"
        '<div class="collection-tabs">'
        '  <a href="/collections/wireless-keyboards">Wireless</a>'
        '  <a href="/collections/low-profile-keyboards">Low Profile</a>'
        '  <a href="/collections/custom-keyboards">Custom</a>'
        "</div>"
        f'<div class="collection-grid">{cards}</div>'
        "</main></div></body></html>"
    )
    listing_doc = _doc(listing_url, listing_html)

    candidates = find_candidate_detail_urls(listing_doc, max_candidates=10)
    assert len(candidates) == 6
    assert all("/collections/all-keyboards/products/keychron-" in u for u in candidates)
    assert all("holiday-sale-2026" not in u for u in candidates)

    detail_url = f"https://www.keychron.example/collections/all-keyboards/products/{slugs[0]}"
    detail_ld = {
        "@context": "https://schema.org",
        "@type": "ProductGroup",
        "name": "Keychron K8 HE Wireless Magnetic Switch Keyboard",
        "hasVariant": [
            {
                "@type": "Product",
                "sku": "K8H-A1",
                "offers": {
                    "@type": "Offer",
                    "price": "139.00",
                    "priceCurrency": "USD",
                    "availability": "https://schema.org/InStock",
                },
            }
        ],
    }
    detail_html = (
        "<!doctype html><html><head>"
        f'<script type="application/ld+json">{json.dumps(detail_ld)}</script>'
        "</head><body><main><h1>Keychron K8 HE</h1></main></body></html>"
    )
    service, _ = _make_zero_llm_service(
        {
            listing_url: listing_doc,
            detail_url: _doc(detail_url, detail_html),
        }
    )
    preview = service.discover(
        listing_url,
        preset=ExtractionPreset.PRODUCT,
        crawl_details=True,
    )
    assert preview.contract_passed is True
    assert preview.needs_manual_selectors is False
    assert preview.custom_selector_config is not None
    assert preview.custom_selector_config.detail_page is not None
    assert preview.custom_selector_config.embedded_state is not None
    assert preview.sample_mentions[0].extra_fields["price"] == pytest.approx(139.0)

    # If detail pages fail to fetch (404), crawl_details=True cleanly falls back to listing cards
    fallback_service, _ = _make_zero_llm_service({listing_url: listing_doc})
    fallback_preview = fallback_service.discover(
        listing_url,
        preset=ExtractionPreset.PRODUCT,
        crawl_details=True,
    )
    assert fallback_preview.contract_passed is True
    assert any(
        "Detail crawl unavailable; extracted directly from listing cards ($0 LLM)" in note
        for note in fallback_preview.notes
    )
    assert fallback_preview.sample_mentions[0].extra_fields["price"] == pytest.approx(139.0)


def test_r32_ridge_hybrid_ssr_csr_fallback_requires_js_persistence_and_503_guard(
    tmp_path: Path,
) -> None:
    from faramir.domain.cancellation import CancellationToken
    from faramir.domain.selectors import LoadMoreSpec
    from faramir.infrastructure.http import FallbackBrowserFetcher
    from faramir.infrastructure.memory_store import FileSiteMemoryStore
    from faramir.interfaces.bootstrap import (
        build_source_config_from_preview,
        persist_discovery_memory,
    )

    ridge_url = "https://ridge.com/collections/wallets"
    # Large (>100 KB) static SSR shell with filter facets and 0 product cards
    facet_blob = "".join(
        f'<div class="facet-group"><label for="f-{i}">Filter Option {i} {"x" * 160}</label>'
        f'<input type="checkbox" id="f-{i}"></div>'
        for i in range(450)
    )
    static_html = (
        f"<!doctype html><html><head><title>Ridge Wallets</title></head>"
        f'<body><main><div id="filters">{facet_blob}</div>'
        f'<div id="product-grid-root"></div></main></body></html>'
    )
    assert len(static_html.encode("utf-8")) > 100_000

    ridge_products = (
        ("carbon-fiber-3k", "Carbon Fiber 3K Wallet", "$125.00"),
        ("matte-titanium", "Matte Titanium Wallet", "$105.00"),
        ("burnt-titanium", "Burnt Titanium Wallet", "$115.00"),
        ("gunmetal-aluminum", "Gunmetal Aluminum Wallet", "$95.00"),
        ("forged-ember", "Forged Ember Wallet", "$150.00"),
        ("matte-olive", "Matte Olive Wallet", "$95.00"),
    )
    rendered_cards = "".join(
        f'<div class="tvg_react_product_card_-nKmNq_card">'
        f'  <a class="tvg_react_product_card_-nKmNq_link" href="/products/{slug}">'
        f'    <h3 class="tvg_react_product_card_-nKmNq_title">{title}</h3>'
        f"  </a>"
        f'  <span class="tvg_react_product_card_-nKmNq_price">{price}</span>'
        f"</div>"
        for slug, title, price in ridge_products
    )
    rendered_html = (
        f"<!doctype html><html><head><title>Ridge Wallets</title></head>"
        f'<body><main><div class="product-grid">{rendered_cards}</div></main></body></html>'
    )
    rendered_doc = RawDocument(
        url=ridge_url,
        status_code=200,
        content_type="text/html; charset=utf-8",
        body=rendered_html,
        fetched_at=NOW,
        rendered_by_browser=True,
    )

    class _StubBrowserRenderer:
        def __init__(self, result: RawDocument | Exception) -> None:
            self._result = result
            self.calls: list[str] = []

        def render(
            self,
            url: str,
            *,
            user_agent: str,
            headers: Mapping[str, str] | None = None,
            cancel_token: CancellationToken | None = None,
            is_url_allowed: Callable[[str], bool] | None = None,
            load_more: LoadMoreSpec | None = None,
            capture_json_responses: bool = False,
        ) -> RawDocument:
            self.calls.append(url)
            if isinstance(self._result, Exception):
                raise self._result
            return self._result

    # 1. Static SSR shell fails -> retries Playwright -> passes with non-fragile selector
    renderer = _StubBrowserRenderer(rendered_doc)
    service = SourceDiscoveryService(
        fetcher=_OfflineFetcher({ridge_url: _doc(ridge_url, static_html)}),
        registry=build_default_registry(),
        validator=DataContractValidator(clock=lambda: NOW),
        default_spec_loader=_default_spec_loader,
        selector_drafter=None,
        browser_renderer=renderer,
    )
    preview = service.discover(
        ridge_url,
        preset=ExtractionPreset.PRODUCT,
        allow_browser_fallback=True,
    )
    assert renderer.calls == [ridge_url]
    assert preview.contract_passed is True
    assert preview.rendered_by_browser is True
    assert preview.custom_selector_yaml is not None
    assert preview.custom_selector_config is not None
    assert "-nKmNq" not in preview.custom_selector_config.item_selector
    assert "tvg_react_product_card" in preview.custom_selector_config.item_selector
    assert score_selector_config_hygiene(preview.custom_selector_config)[0] == 0.0
    assert preview.sample_mentions[0].title == "Carbon Fiber 3K Wallet"
    assert preview.sample_mentions[0].extra_fields["price"] == pytest.approx(125.0)

    # 2. Saving persists requires_js=True into memory/ridge.com.md preserving operator notes
    memory_dir = tmp_path / "memory"
    memory_dir.mkdir(parents=True, exist_ok=True)
    ridge_mem_file = memory_dir / "ridge.com.md"
    ridge_mem_file.write_text(
        "---\ndomain: ridge.com\nrequires_js: false\n---\n\nOperator note: keep intact.\n",
        encoding="utf-8",
    )
    source_cfg, _ = build_source_config_from_preview(
        preview,
        preset=ExtractionPreset.PRODUCT,
        allow_browser_fallback=True,
    )
    assert source_cfg.allow_browser_fallback is True
    saved_pb = persist_discovery_memory(preview, memory_dir=memory_dir)
    assert saved_pb is not None
    assert saved_pb.requires_js is True
    store = FileSiteMemoryStore(memory_dir)
    reloaded = store.load("ridge.com")
    assert reloaded is not None
    assert reloaded.requires_js is True
    assert "Operator note: keep intact." in reloaded.operator_notes

    # 3. Runtime parity: FallbackBrowserFetcher honors requires_js=True on the first run
    class _AllowRobots:
        def is_allowed(self, url: str, user_agent: str) -> bool:
            return True

        def crawl_delay(self, url: str, user_agent: str) -> float | None:
            return None

        def content_signals(self, url: str) -> Mapping[str, str]:
            return {}

        def sitemaps(self, url: str) -> tuple[str, ...]:
            return ()

    class _NoopRateLimiter:
        def acquire(self, domain: str, min_interval_seconds: float | None = None) -> None:
            return None

    run_primary = _OfflineFetcher({ridge_url: _doc(ridge_url, static_html)})
    run_renderer = _StubBrowserRenderer(rendered_doc)
    run_fetcher = FallbackBrowserFetcher(
        primary=run_primary,
        browser_renderer=run_renderer,
        robots_policy=_AllowRobots(),
        rate_limiter=_NoopRateLimiter(),
        memory_store=store,
    )
    run_doc = run_fetcher.fetch(ridge_url)
    assert run_doc.rendered_by_browser is True
    assert run_primary.requested_urls == []
    assert run_renderer.calls == [ridge_url]

    # 4. 503 guard: Playwright 503 error does NOT crash discover() or set rendered_by_browser
    err_renderer = _StubBrowserRenderer(
        FetchError(ridge_url, "HTTP 503 Service Unavailable", status_code=503)
    )
    err_service = SourceDiscoveryService(
        fetcher=_OfflineFetcher({ridge_url: _doc(ridge_url, static_html)}),
        registry=build_default_registry(),
        validator=DataContractValidator(clock=lambda: NOW),
        default_spec_loader=_default_spec_loader,
        selector_drafter=None,
        browser_renderer=err_renderer,
    )
    err_preview = err_service.discover(
        ridge_url,
        preset=ExtractionPreset.PRODUCT,
        allow_browser_fallback=True,
    )
    assert err_renderer.calls == [ridge_url]
    assert err_preview.contract_passed is False
    assert err_preview.rendered_by_browser is False
    assert any("Browser fallback retry failed" in note for note in err_preview.notes)


def test_r32_palantir_lever_bare_title_ats_company_zero_browser_calls() -> None:
    from faramir.domain.cancellation import CancellationToken
    from faramir.domain.selectors import LoadMoreSpec

    lever_url = "https://jobs.lever.co/palantir"
    roles = (
        ("id-1", "Forward Deployed Software Engineer", "New York, NY"),
        ("id-2", "Software Engineer - Infrastructure", "Washington, DC"),
        ("id-3", "Product Designer", "London, UK"),
        ("id-4", "Information Security Engineer", "Palo Alto, CA"),
        ("id-5", "AI Platform Engineer", "Denver, CO"),
        ("id-6", "Site Reliability Engineer", "Seattle, WA"),
    )
    postings = "".join(
        f'<div class="posting">'
        f'  <a class="posting-title" href="https://jobs.lever.co/palantir/{jid}">'
        f'    <h5 data-qa="posting-name">{title}</h5>'
        f'    <div class="posting-categories">'
        f'      <span class="sort-by-location location">{loc}</span>'
        f"    </div>"
        f"  </a>"
        f"</div>"
        for jid, title, loc in roles
    )
    lever_html = (
        "<!doctype html><html><head>"
        "<title>Palantir Technologies</title>"
        "</head><body><main>"
        f'<div class="postings-group">{postings}</div>'
        "</main></body></html>"
    )

    class _MustNotCallBrowser:
        def __init__(self) -> None:
            self.calls = 0

        def render(
            self,
            url: str,
            *,
            user_agent: str,
            headers: Mapping[str, str] | None = None,
            cancel_token: CancellationToken | None = None,
            is_url_allowed: Callable[[str], bool] | None = None,
            load_more: LoadMoreSpec | None = None,
            capture_json_responses: bool = False,
        ) -> RawDocument:
            self.calls += 1
            raise AssertionError("Browser should not be invoked for static Lever ATS page")

    browser = _MustNotCallBrowser()
    service = SourceDiscoveryService(
        fetcher=_OfflineFetcher({lever_url: _doc(lever_url, lever_html)}),
        registry=build_default_registry(),
        validator=DataContractValidator(clock=lambda: NOW),
        default_spec_loader=_default_spec_loader,
        selector_drafter=None,
        browser_renderer=browser,
    )
    preview = service.discover(
        lever_url,
        preset=ExtractionPreset.JOB,
        allow_browser_fallback=True,
    )

    assert browser.calls == 0
    assert preview.contract_passed is True
    assert preview.rendered_by_browser is False
    assert preview.needs_manual_selectors is False
    assert preview.custom_selector_yaml is not None

    spec = parse_selector_yaml(preview.custom_selector_yaml)
    source = SourceConfig(
        source_id=preview.source_id,
        connector_type=ConnectorType.STATIC_HTML,
        base_url=lever_url,
        preset=ExtractionPreset.JOB,
    )
    parsed = StaticHtmlParser().parse(_doc(lever_url, lever_html), source, spec)
    assert len(parsed) == 6
    assert all(m.extra_fields["company"] == "Palantir Technologies" for m in parsed)
    assert [m.title for m in parsed] == [title for _, title, _ in roles]
    assert [m.extra_fields["location"] for m in parsed] == [loc for _, _, loc in roles]


# --- Slice R3.3: Final Extraction Polish Pass (All Offline, $0 LLM) ---


def test_r33_steam_content_bearing_form_traversal_skips_login_form() -> None:
    steam_url = "https://store.steampowered.example/search/?filter=topsellers"
    games = tuple(
        (str(10000 + i), f"Top Seller Adventure Game {i} Deluxe Edition", f"${19.99 + i:.2f}")
        for i in range(1, 13)
    )
    rows = "".join(
        f'<a class="search_result_row" data-ds-appid="{appid}" href="/app/{appid}/">'
        f'  <div class="responsive_search_name_combined">'
        f'    <span class="title">{name}</span>'
        f'    <div class="search_released">12 Dec, 2026 - Very Positive Reviews</div>'
        f'    <div class="discount_final_price">{price}</div>'
        f"  </div>"
        f"</a>"
        for appid, name, price in games
    )
    steam_html = (
        "<!doctype html><html><head><title>Steam Top Sellers</title></head><body>"
        '<div class="top_bar">'
        '<form id="login_form">'
        '  <input type="text" name="username">'
        '  <input type="password" name="password">'
        '  <div class="login-card"><a href="/login">Sign In Now</a><span>$1.00</span></div>'
        '  <div class="login-card"><a href="/join">Join Steam Free</a><span>$2.00</span></div>'
        '  <div class="login-card"><a href="/help">Support Help</a><span>$3.00</span></div>'
        "</form>"
        "</div>"
        '<form id="advsearchform" action="/search/">'
        f'  <div id="search_resultsRows">{rows}</div>'
        "</form>"
        "</body></html>"
    )

    service, _ = _make_zero_llm_service({steam_url: _doc(steam_url, steam_html)})
    preview = service.discover(steam_url, preset=ExtractionPreset.PRODUCT)

    assert preview.contract_passed is True
    assert preview.needs_manual_selectors is False
    assert preview.custom_selector_yaml is not None
    assert preview.custom_selector_config is not None
    assert preview.custom_selector_config.item_selector == "css:a.search_result_row"

    spec = parse_selector_yaml(preview.custom_selector_yaml)
    source = SourceConfig(
        source_id=preview.source_id,
        connector_type=ConnectorType.STATIC_HTML,
        base_url=steam_url,
        preset=ExtractionPreset.PRODUCT,
    )
    parsed = StaticHtmlParser().parse(_doc(steam_url, steam_html), source, spec)
    assert len(parsed) == 12
    assert [m.title for m in parsed] == [name for _, name, _ in games]
    assert parsed[0].extra_fields["price"] == pytest.approx(20.99)
    assert all("Sign In" not in (m.title or "") for m in parsed)


def test_r33_palantir_lever_nested_leaf_card_dominance_over_postings_group() -> None:
    lever_url = "https://jobs.lever.co/palantir"
    departments = (
        (
            "Engineering",
            (
                ("eng-1", "Forward Deployed Software Engineer", "New York, NY"),
                ("eng-2", "Software Engineer - Infrastructure", "Washington, DC"),
                ("eng-3", "Site Reliability Engineer", "Seattle, WA"),
            ),
        ),
        (
            "Design",
            (
                ("des-1", "Product Designer", "London, UK"),
                ("des-2", "Design Systems Engineer", "Palo Alto, CA"),
                ("des-3", "UX Researcher", "New York, NY"),
            ),
        ),
        (
            "Security",
            (
                ("sec-1", "Information Security Engineer", "Palo Alto, CA"),
                ("sec-2", "Cryptography Engineer", "Denver, CO"),
                ("sec-3", "Detection & Response Lead", "Washington, DC"),
            ),
        ),
    )
    groups_html = []
    expected_titles: list[str] = []
    for dept_name, postings in departments:
        cards = []
        for jid, title, loc in postings:
            expected_titles.append(title)
            cards.append(
                f'<div class="posting">'
                f'  <a class="posting-title" href="https://jobs.lever.co/palantir/{jid}">'
                f'    <h5 data-qa="posting-name">{title}</h5>'
                f'    <div class="posting-categories">'
                f'      <span class="sort-by-location location">{loc}</span>'
                f"    </div>"
                f"  </a>"
                f"</div>"
            )
        groups_html.append(
            f'<div class="postings-group">'
            f'  <div class="posting-category-title large-category-label">{dept_name}</div>'
            f'  {"".join(cards)}'
            f"</div>"
        )

    lever_html = (
        "<!doctype html><html><head>"
        "<title>Palantir Technologies</title>"
        "</head><body><main>"
        f'<div class="postings-wrapper">{"".join(groups_html)}</div>'
        "</main></body></html>"
    )

    service, _ = _make_zero_llm_service({lever_url: _doc(lever_url, lever_html)})
    preview = service.discover(lever_url, preset=ExtractionPreset.JOB)

    assert preview.contract_passed is True
    assert preview.needs_manual_selectors is False
    assert preview.custom_selector_yaml is not None
    assert preview.custom_selector_config is not None
    assert preview.custom_selector_config.item_selector == "css:div.posting"

    spec = parse_selector_yaml(preview.custom_selector_yaml)
    source = SourceConfig(
        source_id=preview.source_id,
        connector_type=ConnectorType.STATIC_HTML,
        base_url=lever_url,
        preset=ExtractionPreset.JOB,
    )
    parsed = StaticHtmlParser().parse(_doc(lever_url, lever_html), source, spec)
    assert len(parsed) == 9
    assert [m.title for m in parsed] == expected_titles
    assert all(m.title not in {"Engineering", "Design", "Security"} for m in parsed)
    assert all(m.extra_fields["company"] == "Palantir Technologies" for m in parsed)


def test_r33_python_org_jobs_primary_link_title_company_alignment_and_salary_guard() -> None:
    py_url = "https://www.python.org/jobs/"
    jobs = (
        ("8239", "Backend Engineer", "Adanos Software GmbH", "Berlin, Germany"),
        ("8240", "Senior Python Developer", "Cinder Systems Inc", "Remote, US"),
        ("8241", "Data Platform Architect", "Nordic Analytics AB", "Stockholm, Sweden"),
        ("8242", "Machine Learning Engineer", "Helios AI Labs", "London, UK"),
        ("8243", "Distributed Systems Engineer", "Stratos Cloud Ltd", "Toronto, Canada"),
    )
    items_html = "".join(
        f"<li>"
        f'  <h2 class="listing-company">'
        f'    <span class="listing-company-name">'
        f'      <span class="listing-new">New</span>'
        f'      <a href="/jobs/{jid}/">{title}</a><br/>{company}'
        f"    </span>"
        f'    <span class="listing-location"><a href="/jobs/loc/">{loc}</a></span>'
        f"  </h2>"
        f'  <span class="listing-company-category">'
        f'    <a href="/jobs/type/dev/">Developer / Engineer</a>'
        f"  </span>"
        f"</li>"
        for jid, title, company, loc in jobs
    )
    py_html = (
        "<!doctype html><html><head><title>Python Job Board</title></head><body>"
        f'<main><ol class="list-recent-jobs list-row-container menu">{items_html}</ol></main>'
        "</body></html>"
    )

    service, _ = _make_zero_llm_service({py_url: _doc(py_url, py_html)})
    preview = service.discover(py_url, preset=ExtractionPreset.JOB)

    assert preview.contract_passed is True
    assert preview.needs_manual_selectors is False
    assert preview.custom_selector_yaml is not None
    assert preview.custom_selector_config is not None
    assert "salary" not in preview.custom_selector_config.extra_fields

    spec = parse_selector_yaml(preview.custom_selector_yaml)
    source = SourceConfig(
        source_id=preview.source_id,
        connector_type=ConnectorType.STATIC_HTML,
        base_url=py_url,
        preset=ExtractionPreset.JOB,
    )
    parsed = StaticHtmlParser().parse(_doc(py_url, py_html), source, spec)
    assert len(parsed) == 5
    assert parsed[0].title == "Backend Engineer"
    assert parsed[0].extra_fields["company"] == "Adanos Software GmbH"
    assert "salary" not in parsed[0].extra_fields
    assert [m.title for m in parsed] == [title for _, title, _, _ in jobs]
    assert [m.extra_fields["company"] for m in parsed] == [company for _, _, company, _ in jobs]


def test_r33_framework_tailwind_utility_grid_and_prose_dual_price_parsing() -> None:
    from faramir.connectors.transforms import parse_price

    # 1. Unit assertions for prose-prefixed, dual sale, and tech-spec price parsing
    assert parse_price("Starting at\n\n $799") == pytest.approx(799.0)
    assert parse_price("From €499.00") == pytest.approx(499.0)
    assert parse_price("$95 $76") == pytest.approx(76.0)
    assert parse_price("Was $549 Now $499") == pytest.approx(499.0)
    assert parse_price("USB 3.0") is None
    assert parse_price("DDR 5") is None
    assert parse_price("RTX 4090") is None
    assert parse_price("Starting in 2026") is None

    # 2. Tailwind utility-only card grid discovery at $0 LLM with prose-prefixed prices
    fw_url = "https://frame.work/marketplace"
    products = (
        ("laptop-13", "Framework Laptop 13", "Starting at\n\n          $799"),
        ("laptop-16", "Framework Laptop 16", "Starting at\n\n          $1,399"),
        ("laptop-12", "Framework Laptop 12", "Starting at\n\n          $549"),
        ("desktop", "Framework Desktop", "Starting at\n\n          $1,099"),
        ("expansion-bay", "Graphics Module", "Was $549 Now $499"),
    )
    cards_html = "".join(
        f'<div class="flex flex-col pt-4 relative">'
        f'  <a class="block relative" href="/products/{slug}">'
        f'    <h3 class="text-lg font-semibold">{title}</h3>'
        f"  </a>"
        f'  <span class="text-sm text-gray-600">{price}</span>'
        f"</div>"
        for slug, title, price in products
    )
    fw_html = (
        "<!doctype html><html><head><title>Framework Marketplace</title></head><body>"
        '<header><div class="flex flex-col pt-4 relative"><a href="/about">About</a></div></header>'
        "<main>"
        '<div class="flex flex-col pt-4 relative"><h1>Modular Hardware</h1></div>'
        f'<div class="grid gap-4">{cards_html}</div>'
        "</main></body></html>"
    )

    service, _ = _make_zero_llm_service({fw_url: _doc(fw_url, fw_html)})
    preview = service.discover(fw_url, preset=ExtractionPreset.PRODUCT)

    assert preview.contract_passed is True
    assert preview.needs_manual_selectors is False
    assert preview.custom_selector_yaml is not None
    assert preview.custom_selector_config is not None
    assert score_selector_config_hygiene(preview.custom_selector_config)[0] == 0.0
    assert preview.custom_selector_config.item_selector != "css:div.flex-col"

    spec = parse_selector_yaml(preview.custom_selector_yaml)
    source = SourceConfig(
        source_id=preview.source_id,
        connector_type=ConnectorType.STATIC_HTML,
        base_url=fw_url,
        preset=ExtractionPreset.PRODUCT,
    )
    parsed = StaticHtmlParser().parse(_doc(fw_url, fw_html), source, spec)
    assert len(parsed) == 5
    assert [m.title for m in parsed] == [title for _, title, _ in products]
    assert [m.extra_fields["price"] for m in parsed] == pytest.approx(
        [799.0, 1399.0, 549.0, 1099.0, 499.0]
    )


def test_r5_body_falls_back_to_title_and_rejects_negative_scored_filter_menu() -> None:
    """Items missing optional descriptions fall back to title; filter menus never win."""
    url = "https://repos.example.com/trending"
    filter_links = "".join(
        f'<a class="select-menu-item" href="/trending?lang=l{i}">'
        f'<span class="select-menu-item-text">Language {i}</span></a>'
        for i in range(40)
    )
    cards = (
        '<article class="repo-card"><h2><a href="/org/alpha">Alpha Engine</a></h2>'
        '<p class="repo-desc">Fast Rust query runtime.</p></article>'
        '<article class="repo-card"><h2><a href="/org/beta">Beta Runtime</a></h2>'
        '<p class="repo-desc">Zero-copy stream parser.</p></article>'
        '<article class="repo-card"><h2><a href="/org/gamma">Gamma Toolkit</a></h2>'
        "</article>"
        '<article class="repo-card"><h2><a href="/org/delta">Delta CLI</a></h2>'
        '<p class="repo-desc">Compact terminal profiler.</p></article>'
    )
    html = (
        "<!doctype html><html><head><title>Trending Repos</title></head><body><main>"
        f'<div class="filters">{filter_links}</div>'
        f'<div class="repo-list">{cards}</div>'
        "</main></body></html>"
    )
    service, _ = _make_zero_llm_service({url: _doc(url, html)})
    preview = service.discover(url, preset=ExtractionPreset.MENTION)

    assert preview.contract_passed is True
    assert preview.custom_selector_config is not None
    assert preview.custom_selector_config.item_selector == "css:article.repo-card"
    assert preview.custom_selector_yaml is not None

    spec = parse_selector_yaml(preview.custom_selector_yaml)
    source = SourceConfig(
        source_id=preview.source_id,
        connector_type=ConnectorType.STATIC_HTML,
        base_url=url,
        preset=ExtractionPreset.MENTION,
    )
    parsed = StaticHtmlParser().parse(_doc(url, html), source, spec)
    assert len(parsed) == 4
    assert [m.title for m in parsed] == [
        "Alpha Engine",
        "Beta Runtime",
        "Gamma Toolkit",
        "Delta CLI",
    ]
    assert all(isinstance(m.body, str) and m.body.strip() for m in parsed)
    assert parsed[2].body == "Gamma Toolkit"


def test_r5_bdi_price_inside_data_testid_price_container() -> None:
    """Standard HTML5 <bdi> prices inside data-testid='price' resolve cleanly at $0 LLM."""
    url = "https://parts.example.com/catalog/trackpads"
    items = (
        ("air-2020", "Laptop 13 Trackpad (2020)", "$65.99"),
        ("air-2022", "Laptop 13 Trackpad (2022)", "$89.99"),
        ("pro-2021", "Laptop 14 Trackpad (2021)", "$49.99"),
        ("pro-2023", "Laptop 16 Trackpad (2023)", "$74.50"),
    )
    cards = "".join(
        '<article class="group relative" data-testid="list-view-product">'
        f'  <a href="/products/{slug}"><h3 class="text-base font-medium" '
        f'data-testid="heading-product-title">{title}</h3></a>'
        '  <div data-slot="price" data-testid="price" class="font-semibold inline-flex">'
        f"    <bdi>{price}</bdi>"
        "  </div>"
        "</article>"
        for slug, title, price in items
    )
    html = (
        "<!doctype html><html><head><title>Trackpads</title></head>"
        f"<body><main>{cards}</main></body></html>"
    )
    service, _ = _make_zero_llm_service({url: _doc(url, html)})
    preview = service.discover(url, preset=ExtractionPreset.PRODUCT)

    assert preview.contract_passed is True
    assert preview.custom_selector_yaml is not None
    assert preview.custom_selector_config is not None
    assert preview.custom_selector_config.item_selector == (
        'css:article[data-testid="list-view-product"]'
    )

    spec = parse_selector_yaml(preview.custom_selector_yaml)
    source = SourceConfig(
        source_id=preview.source_id,
        connector_type=ConnectorType.STATIC_HTML,
        base_url=url,
        preset=ExtractionPreset.PRODUCT,
    )
    parsed = StaticHtmlParser().parse(_doc(url, html), source, spec)
    assert len(parsed) == 4
    assert [m.title for m in parsed] == [title for _, title, _ in items]
    assert [m.extra_fields["price"] for m in parsed] == pytest.approx([65.99, 89.99, 49.99, 74.5])


def test_r5_split_text_node_sale_price_extracts_sale_amount_not_lead_in() -> None:
    """Multi-text-node price paragraphs split by a strikethrough span parse exact sale prices."""
    url = "https://hardware.example.com/laptops"
    cards = (
        '<article class="product-tile">'
        '  <a class="block" href="/products/lap-a">'
        '    <h3 class="font-medium">Modular Laptop 12</h3>'
        '    <p class="text-xs whitespace-nowrap">\n'
        "          Starting at\n\n          $799\n        </p>"
        "  </a>"
        "</article>"
        '<article class="product-tile">'
        '  <a class="block" href="/products/lap-b">'
        '    <h3 class="font-medium">Modular Laptop 13</h3>'
        '    <p class="text-xs whitespace-nowrap">\n          Starting at\n'
        '      <span class="sr-only">Original price </span>'
        '      <span class="line-through">$899</span>\n'
        '      <span class="sr-only">Sale price</span>\n          $549\n        </p>'
        "  </a>"
        "</article>"
        '<article class="product-tile">'
        '  <a class="block" href="/products/lap-c">'
        '    <h3 class="font-medium">Modular Laptop 16</h3>'
        '    <p class="text-xs whitespace-nowrap">\n          Starting at\n'
        '      <span class="line-through">$1,699</span>\n          $1,299\n        </p>'
        "  </a>"
        "</article>"
        '<article class="product-tile">'
        '  <a class="block" href="/products/lap-d">'
        '    <h3 class="font-medium">Modular Desktop</h3>'
        '    <p class="text-xs whitespace-nowrap">\n'
        "          Starting at\n\n          $1,099\n        </p>"
        "  </a>"
        "</article>"
    )
    html = (
        "<!doctype html><html><head><title>Laptops</title></head>"
        f"<body><main>{cards}</main></body></html>"
    )
    service, _ = _make_zero_llm_service({url: _doc(url, html)})
    preview = service.discover(url, preset=ExtractionPreset.PRODUCT)

    assert preview.contract_passed is True
    assert preview.custom_selector_yaml is not None
    spec = parse_selector_yaml(preview.custom_selector_yaml)
    source = SourceConfig(
        source_id=preview.source_id,
        connector_type=ConnectorType.STATIC_HTML,
        base_url=url,
        preset=ExtractionPreset.PRODUCT,
    )
    parsed = StaticHtmlParser().parse(_doc(url, html), source, spec)
    assert len(parsed) == 4
    assert [m.extra_fields["price"] for m in parsed] == pytest.approx(
        [799.0, 549.0, 1299.0, 1099.0]
    )


def test_r5_minority_show_more_stub_nodes_excluded_via_css_not() -> None:
    """Grouped job lists with trailing 'Show more' stub <li> items exclude stubs via :not()."""
    url = "https://careers.smartrecruiters.com/acme"
    html = (
        "<!doctype html><html><head><title>Careers at Acme</title>"
        '<meta property="og:site_name" content="Acme"></head><body><main>'
        '<section class="openings-section">'
        '  <header><h3 class="opening-title">Singapore</h3></header>'
        '  <ul class="opening-jobs">'
        '    <li class="opening-job"><a class="link--block" href="https://jobs.smartrecruiters.com/acme/1">'
        '      <h4 class="details-title">Staff Systems Engineer</h4></a></li>'
        '    <li class="opening-job"><a class="link--block" href="https://jobs.smartrecruiters.com/acme/2">'
        '      <h4 class="details-title">Senior Data Engineer</h4></a></li>'
        '    <li class="opening-job"><a class="link--block" href="https://jobs.smartrecruiters.com/acme/3">'
        '      <h4 class="details-title">Lead Security Architect</h4></a></li>'
        '    <li class="opening-job js-more-container"><ul><li>'
        '      <a class="js-more" href="?page=2">Show more jobs</a></li></ul></li>'
        "  </ul>"
        "</section>"
        '<section class="openings-section">'
        '  <header><h3 class="opening-title">Bangalore, India</h3></header>'
        '  <ul class="opening-jobs">'
        '    <li class="opening-job"><a class="link--block" href="https://jobs.smartrecruiters.com/acme/4">'
        '      <h4 class="details-title">Principal ML Engineer</h4></a></li>'
        '    <li class="opening-job"><a class="link--block" href="https://jobs.smartrecruiters.com/acme/5">'
        '      <h4 class="details-title">Backend Platform Engineer</h4></a></li>'
        '    <li class="opening-job"><a class="link--block" href="https://jobs.smartrecruiters.com/acme/6">'
        '      <h4 class="details-title">Product Analytics Manager</h4></a></li>'
        "  </ul>"
        "</section>"
        "</main></body></html>"
    )
    service, _ = _make_zero_llm_service({url: _doc(url, html)})
    preview = service.discover(url, preset=ExtractionPreset.JOB)

    assert preview.contract_passed is True
    assert preview.custom_selector_yaml is not None
    assert preview.custom_selector_config is not None
    assert preview.custom_selector_config.item_selector == (
        "css:li.opening-job:not(.js-more-container)"
    )

    spec = parse_selector_yaml(preview.custom_selector_yaml)
    source = SourceConfig(
        source_id=preview.source_id,
        connector_type=ConnectorType.STATIC_HTML,
        base_url=url,
        preset=ExtractionPreset.JOB,
    )
    parsed = StaticHtmlParser().parse(_doc(url, html), source, spec)
    assert len(parsed) == 6
    assert "Singapore" not in [m.title for m in parsed]
    assert "Bangalore, India" not in [m.title for m in parsed]
    assert parsed[0].title == "Staff Systems Engineer"
    assert all(m.extra_fields["company"] == "Acme" for m in parsed)


def test_r5_generic_application_json_script_id_discovery_with_handle_and_relative_image() -> None:
    """Non-__NEXT_DATA__ <script id='...' type='application/json'> catalogs work at Tier 0."""
    url = "https://shop.example.com/collections/all-products"
    js_noise = "".join(
        f'<script id="js-init-{i}" type="text/javascript">window.x{i}=1;</script>'
        for i in range(30)
    )
    cfg_json = json.dumps({"shopId": 123, "currencyCode": "USD", "features": [{"k": "a"}]})
    catalog_json = json.dumps(
        {
            "currencyCode": "USD",
            "items": [
                {
                    "id": "SKU-001",
                    "name": "Titanium Wallet - Gunmetal",
                    "brand": "Example Gear",
                    "price": "76.0",
                    "compareAtPrice": "95.0",
                    "handle": "titanium-wallet-gunmetal",
                    "image": "//shop.example.com/cdn/files/gunmetal.jpg",
                },
                {
                    "id": "SKU-002",
                    "name": "Carbon KeyCase - Matte Black",
                    "brand": "Example Gear",
                    "price": "45.0",
                    "compareAtPrice": "55.0",
                    "handle": "carbon-keycase-matte-black",
                    "image": "//shop.example.com/cdn/files/keycase.jpg",
                },
                {
                    "id": "SKU-003",
                    "name": "Magnetic Power Bank - Olive",
                    "brand": "Example Gear",
                    "price": "89.0",
                    "compareAtPrice": "99.0",
                    "handle": "magnetic-power-bank-olive",
                    "image": "//shop.example.com/cdn/files/powerbank.jpg",
                },
            ],
        }
    )
    html = (
        f"<!doctype html><html><head><title>All Products</title>{js_noise}"
        f'<script id="store-settings" type="application/json">{cfg_json}</script>'
        f'<script id="catalog-collection-view" type="application/json">{catalog_json}</script>'
        "</head><body><main><div class='shopify-section'></div></main></body></html>"
    )
    service, _ = _make_zero_llm_service({url: _doc(url, html)})
    preview = service.discover(url, preset=ExtractionPreset.PRODUCT)

    assert preview.contract_passed is True
    assert preview.custom_selector_yaml is not None
    assert preview.custom_selector_config is not None
    assert preview.custom_selector_config.embedded_state is not None
    assert preview.custom_selector_config.embedded_state.script_id == "catalog-collection-view"

    spec = parse_selector_yaml(preview.custom_selector_yaml)
    source = SourceConfig(
        source_id=preview.source_id,
        connector_type=ConnectorType.STATIC_HTML,
        base_url=url,
        preset=ExtractionPreset.PRODUCT,
    )
    parsed = StaticHtmlParser().parse(_doc(url, html), source, spec)
    assert len(parsed) == 3
    assert parsed[0].title == "Titanium Wallet - Gunmetal"
    assert parsed[0].canonical_url == "https://shop.example.com/products/titanium-wallet-gunmetal"
    assert parsed[0].extra_fields["price"] == pytest.approx(76.0)
    assert parsed[0].extra_fields["image"] == "https://shop.example.com/cdn/files/gunmetal.jpg"


def test_r5_single_company_ats_company_selector_survives_title_variation() -> None:
    """Single-company ATS document-level company selector handles both 'Jobs at X' and bare 'X'."""
    url = "https://job-boards.greenhouse.io/acme"
    rows = "".join(
        f'<tr class="job-post"><td class="cell">'
        f'<a href="/acme/jobs/{i}"><p class="body">Engineer Role {i}</p></a></td></tr>'
        for i in range(1, 5)
    )
    html_jobs_at = (
        "<!doctype html><html><head><title>Jobs at Acme Labs</title>"
        '<meta property="og:title" content="Acme Labs"></head>'
        f"<body><main><table>{rows}</table></main></body></html>"
    )
    html_bare_title = (
        "<!doctype html><html><head><title>Acme Labs</title>"
        '<meta property="og:title" content="Acme Labs"></head>'
        f"<body><main><table>{rows}</table></main></body></html>"
    )
    html_og_only = (
        "<!doctype html><html><head><title></title>"
        '<meta property="og:title" content="Acme Labs"></head>'
        f"<body><main><table>{rows}</table></main></body></html>"
    )

    service, _ = _make_zero_llm_service({url: _doc(url, html_jobs_at)})
    preview = service.discover(url, preset=ExtractionPreset.JOB)
    assert preview.contract_passed is True
    assert preview.custom_selector_yaml is not None

    spec = parse_selector_yaml(preview.custom_selector_yaml)
    source = SourceConfig(
        source_id=preview.source_id,
        connector_type=ConnectorType.STATIC_HTML,
        base_url=url,
        preset=ExtractionPreset.JOB,
    )
    for variant_html in (html_jobs_at, html_bare_title, html_og_only):
        parsed = StaticHtmlParser().parse(_doc(url, variant_html), source, spec)
        assert len(parsed) == 4
        assert all(m.extra_fields["company"] == "Acme Labs" for m in parsed)


def test_v050_deals_page_rejects_generic_cta_link_and_extracts_real_titles_zero_llm() -> None:
    """Deals cards with generic 'Product details' links must select real titles at $0 LLM."""
    url = "https://deals.example.com/events/winter-sale"
    cards = "".join(
        '<div class="deal-card">'
        f'  <a class="deal-cta" href="/dp/B000{i}">Product details</a>'
        f'  <span class="deal-title">Keyboard Model {i}</span>'
        f'  <span class="deal-price">${69 + i * 10}.99</span>'
        "</div>"
        for i in range(1, 7)
    )
    html = (
        "<!doctype html><html><head><title>Winter Sale</title></head>"
        f"<body><main><div class='deals-grid'>{cards}</div></main></body></html>"
    )
    service, _ = _make_zero_llm_service({url: _doc(url, html)})
    preview = service.discover(url, preset=ExtractionPreset.PRODUCT)

    assert preview.contract_passed is True
    assert preview.custom_selector_yaml is not None
    assert preview.custom_selector_config is not None

    spec = parse_selector_yaml(preview.custom_selector_yaml)
    source = SourceConfig(
        source_id=preview.source_id,
        connector_type=ConnectorType.STATIC_HTML,
        base_url=url,
        preset=ExtractionPreset.PRODUCT,
    )
    parsed = StaticHtmlParser().parse(_doc(url, html), source, spec)
    assert len(parsed) == 6
    assert [m.title for m in parsed] == [f"Keyboard Model {i}" for i in range(1, 7)]
    assert all(m.title != "Product details" for m in parsed)
    assert [m.extra_fields["price"] for m in parsed] == pytest.approx(
        [79.99, 89.99, 99.99, 109.99, 119.99, 129.99]
    )

    # Also verify fallback to img::attr(alt) when CTA link is the only text inside each card
    alt_url = "https://deals.example.com/events/image-deals"
    alt_cards = "".join(
        '<div class="deal-tile">'
        f'  <a class="deal-btn" href="/dp/M00{i}">Shop now!</a>'
        f'  <img src="/img/m{i}.jpg" alt="Wireless Mouse Model {i}" />'
        f'  <span class="deal-price">${39 + i * 5}.99</span>'
        "</div>"
        for i in range(1, 7)
    )
    alt_html = (
        "<!doctype html><html><head><title>Image Deals</title></head>"
        f"<body><main>{alt_cards}</main></body></html>"
    )
    alt_service, _ = _make_zero_llm_service({alt_url: _doc(alt_url, alt_html)})
    alt_preview = alt_service.discover(alt_url, preset=ExtractionPreset.PRODUCT)
    assert alt_preview.contract_passed is True
    assert alt_preview.custom_selector_yaml is not None
    alt_spec = parse_selector_yaml(alt_preview.custom_selector_yaml)
    alt_source = SourceConfig(
        source_id=alt_preview.source_id,
        connector_type=ConnectorType.STATIC_HTML,
        base_url=alt_url,
        preset=ExtractionPreset.PRODUCT,
    )
    alt_parsed = StaticHtmlParser().parse(_doc(alt_url, alt_html), alt_source, alt_spec)
    assert len(alt_parsed) == 6
    assert [m.title for m in alt_parsed] == [f"Wireless Mouse Model {i}" for i in range(1, 7)]


def test_v050_anti_title_collapse_gate_fails_closed_on_repeated_cta_titles() -> None:
    """Payloads where >=75% of >=4 items share one identical title MUST fail discovery."""
    # 1. Direct evaluation through discover() on a 5-item RSS payload with collapsed titles
    rss_url = "https://deals.example.com/feed.xml"
    rss_items = "".join(
        "<item>"
        f"<guid>deal-{i}</guid>"
        "<title>Product details</title>"
        f"<link>https://deals.example.com/dp/B00{i}</link>"
        f"<description>Flash deal offer number {i} with steep discount.</description>"
        "<pubDate>Thu, 24 Dec 2026 12:00:00 GMT</pubDate>"
        "</item>"
        for i in range(1, 6)
    )
    rss_body = f'<?xml version="1.0"?><rss version="2.0"><channel>{rss_items}</channel></rss>'
    rss_doc = RawDocument(
        url=rss_url,
        status_code=200,
        content_type="application/rss+xml",
        body=rss_body,
        fetched_at=NOW,
    )
    service, _ = _make_zero_llm_service({rss_url: rss_doc})
    preview = service.discover(rss_url)
    assert preview.contract_passed is False
    assert any(
        "Title collapse: 5/5 items share identical title 'Product details'" in v
        for v in preview.contract_violations
    )

    # 2. HTML deals page containing ONLY generic CTA text (no distinct title or alt) fails closed
    cta_only_url = "https://deals.example.com/events/cta-only"
    cta_cards = "".join(
        '<div class="deal-card">'
        f'  <a href="/dp/C00{i}">Product details...</a>'
        f'  <span class="deal-price">${49 + i * 10}.00</span>'
        "</div>"
        for i in range(1, 6)
    )
    cta_html = f"<!doctype html><html><body><main>{cta_cards}</main></body></html>"
    cta_service, _ = _make_zero_llm_service({cta_only_url: _doc(cta_only_url, cta_html)})
    cta_preview = cta_service.discover(cta_only_url, preset=ExtractionPreset.PRODUCT)
    assert cta_preview.contract_passed is False
    assert cta_preview.needs_manual_selectors is True

