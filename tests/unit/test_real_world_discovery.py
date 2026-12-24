from __future__ import annotations

import json
from collections.abc import Iterator, Mapping
from datetime import UTC, datetime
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
