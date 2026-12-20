from __future__ import annotations

import json

from faramir.connectors.static_html.schema_detector import detect_page_presets
from faramir.domain.schemas import ExtractionFieldType, ExtractionPreset


def test_jsonld_graph_ignores_chrome_and_detects_product() -> None:
    payload = {
        "@context": "https://schema.org",
        "@graph": [
            {"@type": "WebSite", "name": "Acme Shop"},
            {"@type": "Organization", "name": "Acme Inc"},
            {"@type": "BreadcrumbList", "itemListElement": []},
            {"@type": ["https://schema.org/Product", "IndividualProduct"], "name": "Widget"},
        ],
    }
    html = (
        "<!doctype html><html><head>"
        f'<script type="application/ld+json">{json.dumps(payload)}</script>'
        "</head><body></body></html>"
    )
    suggestions = detect_page_presets(html)
    assert len(suggestions) == 1
    assert suggestions[0].preset == ExtractionPreset.PRODUCT
    assert suggestions[0].label == "Product Catalog"
    assert suggestions[0].detected_type == "Product"
    assert suggestions[0].fields == ()


def test_jsonld_itemlist_unwraps_listitem_dict_and_skips_plain_strings() -> None:
    payload = {
        "@context": "https://schema.org",
        "@type": "ItemList",
        "itemListElement": [
            "Plain string entry that must not crash",
            {"@type": "ListItem", "position": 1, "item": "https://example.com/jobs/0"},
            {
                "@type": "ListItem",
                "position": 2,
                "item": {"@type": "schema:JobPosting", "title": "Staff Backend Engineer"},
            },
        ],
    }
    html = f'<script type="application/ld+json">{json.dumps(payload)}</script>'
    suggestions = detect_page_presets(html)
    assert len(suggestions) == 1
    assert suggestions[0].preset == ExtractionPreset.JOB
    assert suggestions[0].label == "Job Board"
    assert suggestions[0].detected_type == "JobPosting"
    assert suggestions[0].fields == ()


def test_jsonld_webpage_main_entity_detects_article() -> None:
    payload = {
        "@context": "https://schema.org",
        "@type": "WebPage",
        "mainEntity": {
            "@type": "http://schema.org/Article",
            "headline": "Zero-Token Schema Detection",
        },
    }
    html = f'<script type="application/ld+json">{json.dumps(payload)}</script>'
    suggestions = detect_page_presets(html)
    assert len(suggestions) == 1
    assert suggestions[0].preset == ExtractionPreset.ARTICLE
    assert suggestions[0].label == "Article / Changelog"
    assert suggestions[0].detected_type == "Article"


def test_jsonld_nested_offer_inside_event_does_not_bleed_product() -> None:
    payload = {
        "@context": "https://schema.org",
        "@type": "Event",
        "name": "Postgres Summit",
        "offers": {
            "@type": "Offer",
            "price": "50",
            "priceCurrency": "USD",
            "itemOffered": {"@type": "Product", "name": "Ticket"},
        },
        "organizer": {"@type": "Organization", "name": "PG Conf"},
    }
    html = f'<script type="application/ld+json">{json.dumps(payload)}</script>'
    suggestions = detect_page_presets(html)
    assert len(suggestions) == 1
    assert suggestions[0].preset == ExtractionPreset.CUSTOM
    assert suggestions[0].label == "Event"
    assert suggestions[0].detected_type == "Event"
    field_map = {f.name: (f.field_type, f.required) for f in suggestions[0].fields}
    assert field_map["url"] == (ExtractionFieldType.URL, True)
    assert field_map["title"] == (ExtractionFieldType.STRING, True)
    assert field_map["start_date"] == (ExtractionFieldType.DATE, False)
    assert field_map["price"] == (ExtractionFieldType.PRICE, False)


def test_jsonld_charset_comment_wrapper_and_fail_closed_malformed_inputs() -> None:
    valid_html = (
        '<script type="application/ld+json; charset=utf-8">'
        '<!-- {"@type": "Course", "name": "Distributed Systems"} -->'
        "</script>"
    )
    suggestions = detect_page_presets(valid_html)
    assert len(suggestions) == 1
    assert suggestions[0].label == "Course"
    assert suggestions[0].preset == ExtractionPreset.CUSTOM
    assert any(f.name == "url" and f.required for f in suggestions[0].fields)

    # Malformed JSON, NUL bytes, whitespace, and deeply nested (>16) JSON fail closed to ()
    assert detect_page_presets("") == ()
    assert detect_page_presets("   \n\t ") == ()
    assert detect_page_presets('<script type="application/ld+json">{bad json</script>') == ()
    nul_html = '<html>\x00<script type="application/ld+json">{"@type":"Product"}</script></html>'
    assert detect_page_presets(nul_html) == ()

    deep: dict[str, object] = {"@type": "Product"}
    for _ in range(20):
        deep = {"@type": "WebPage", "mainEntity": deep}
    deep_html = f'<script type="application/ld+json">{json.dumps(deep)}</script>'
    assert detect_page_presets(deep_html) == ()


def test_microdata_recipe_includes_required_url_field() -> None:
    html = (
        '<html><body><div itemscope itemtype="https://schema.org/Recipe">'
        "<h1>Sourdough</h1></div></body></html>"
    )
    suggestions = detect_page_presets(html)
    assert len(suggestions) == 1
    assert suggestions[0].preset == ExtractionPreset.CUSTOM
    assert suggestions[0].label == "Recipe"
    assert suggestions[0].detected_type == "Recipe"
    field_map = {f.name: (f.field_type, f.required) for f in suggestions[0].fields}
    assert field_map["url"] == (ExtractionFieldType.URL, True)
    assert field_map["ingredients"] == (ExtractionFieldType.LIST, False)


def test_opengraph_article_detected() -> None:
    html = '<html><head><meta property="og:type" content="article"></head><body></body></html>'
    suggestions = detect_page_presets(html)
    assert len(suggestions) == 1
    assert suggestions[0].preset == ExtractionPreset.ARTICLE
    assert suggestions[0].label == "Article / Changelog"
    assert suggestions[0].detected_type == "Article"


def test_signal_precedence_and_deduplication() -> None:
    html = (
        "<html><head>"
        '<meta property="og:type" content="product">'
        '<script type="application/ld+json">{"@type": "ProductCollection"}</script>'
        '</head><body><div itemtype="https://schema.org/Product"></div></body></html>'
    )
    suggestions = detect_page_presets(html)
    assert len(suggestions) == 1
    assert suggestions[0].preset == ExtractionPreset.PRODUCT
    assert suggestions[0].label == "Product Catalog"
    # JSON-LD runs first, so detected_type reflects ProductCollection over Microdata/OG
    assert suggestions[0].detected_type == "ProductCollection"


def test_opengraph_strictly_gated_as_fallback_when_structured_data_matches() -> None:
    # 1. JSON-LD Product + boilerplate og:type=article -> Product ONLY
    jsonld_and_og = (
        "<html><head>"
        '<script type="application/ld+json">{"@type": "Product", "name": "Widget"}</script>'
        '<meta property="og:type" content="article">'
        "</head><body></body></html>"
    )
    res_jsonld = detect_page_presets(jsonld_and_og)
    assert [(s.preset, s.detected_type) for s in res_jsonld] == [
        (ExtractionPreset.PRODUCT, "Product")
    ]

    # 2. Microdata Recipe + boilerplate og:type=article -> Recipe ONLY
    microdata_and_og = (
        "<html><head>"
        '<meta property="og:type" content="article">'
        '</head><body><div itemscope itemtype="https://schema.org/Recipe"></div></body></html>'
    )
    res_micro = detect_page_presets(microdata_and_og)
    assert [(s.preset, s.detected_type) for s in res_micro] == [
        (ExtractionPreset.CUSTOM, "Recipe")
    ]

    # 3. Chrome-only JSON-LD (0 mapped entities) + og:type=article -> OpenGraph fallback runs
    chrome_only_and_og = (
        "<html><head>"
        '<script type="application/ld+json">{"@type": "WebSite", "name": "Blog"}</script>'
        '<meta property="og:type" content="article">'
        "</head><body></body></html>"
    )
    res_fallback = detect_page_presets(chrome_only_and_og)
    assert [(s.preset, s.detected_type) for s in res_fallback] == [
        (ExtractionPreset.ARTICLE, "Article")
    ]


def test_include_opengraph_false_skips_opengraph_fallback() -> None:
    og_only_html = (
        '<html><head><meta property="og:type" content="article"></head><body></body></html>'
    )
    assert detect_page_presets(og_only_html, include_opengraph=False) == ()
    res_default = detect_page_presets(og_only_html, include_opengraph=True)
    assert len(res_default) == 1
    assert res_default[0].label == "Article / Changelog"
    assert res_default[0].preset == ExtractionPreset.ARTICLE


