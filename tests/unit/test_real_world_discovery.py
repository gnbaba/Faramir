from __future__ import annotations

import json
from collections.abc import Mapping
from datetime import UTC, datetime

import pytest

from faramir.connectors.discovery import SourceDiscoveryService, score_selector_config_hygiene
from faramir.connectors.registry import build_default_registry
from faramir.connectors.static_html.parser import StaticHtmlParser, extract_detail_urls
from faramir.domain.contracts import DataContract
from faramir.domain.enums import ConnectorType
from faramir.domain.exceptions import FetchError
from faramir.domain.models import RawDocument, SourceConfig
from faramir.domain.schemas import ExtractionPreset
from faramir.domain.selectors import EmbeddedStateKind, SelectorConfig
from faramir.harness.validator import DataContractValidator
from faramir.healing.loop import validate_repair_boundaries
from faramir.infrastructure.config import (
    load_data_contract,
    load_selector_config,
    parse_selector_yaml,
)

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
