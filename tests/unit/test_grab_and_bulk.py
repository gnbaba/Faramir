from __future__ import annotations

import csv
import io
import json
import os
from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import feedparser
import openpyxl
import pytest
from typer.testing import CliRunner

from faramir.connectors.discovery import (
    DiscoveryPreview,
    SourceDiscoveryService,
    slugify_source_id,
)
from faramir.connectors.registry import build_default_registry
from faramir.domain import (
    AutoHealMode,
    ConnectorType,
    DataContract,
    FetchError,
    Mention,
    PolicyBlockedError,
    RawDocument,
    SelectorConfig,
    SourceConfig,
)
from faramir.domain.cancellation import CancellationToken
from faramir.domain.compile import (
    CompileDedupeMode,
    CompileFilter,
    CompileFormat,
    CompileRecipe,
    CompileSortOrder,
    format_extension,
)
from faramir.domain.enums import HttpProfile
from faramir.domain.schemas import ExtractionPreset
from faramir.harness.validator import DataContractValidator
from faramir.infrastructure.config import (
    load_app_config,
    load_data_contract,
    load_selector_config,
    parse_selector_yaml,
)
from faramir.infrastructure.exports.compile_writers import write_compiled_dataset
from faramir.infrastructure.memory_store import FileSiteMemoryStore
from faramir.interfaces import cli as cli_mod
from faramir.interfaces.bootstrap import (
    append_sources_to_config,
    build_initial_config_yaml,
    write_config_safely,
)
from faramir.pipeline.compiler import MentionCompiler, compile_mentions_in_memory

_RUNNER = CliRunner()
_BASE_TIME = datetime(2026, 12, 20, 12, 0, tzinfo=UTC)


def _make_mention(
    *,
    source_id: str = "shop-a",
    external_id: str = "ext-1",
    canonical_url: str = "https://shop.example.com/products/1",
    published_at: datetime | None = _BASE_TIME,
    fetched_at: datetime = _BASE_TIME,
    title: str | None = "Mechanical Keyboard",
    body: str = "Compact tactile mechanical keyboard",
    tags: tuple[str, ...] = ("keyboards",),
    schema_preset: str = "product",
    extra_fields: dict[str, Any] | None = None,
) -> Mention:
    return Mention(
        source_id=source_id,
        external_id=external_id,
        canonical_url=canonical_url,
        published_at=published_at,
        fetched_at=fetched_at,
        title=title,
        body=body,
        tags=tags,
        content_hash="a" * 64,
        simhash=99,
        selector_version="1.0.0+deadbeef",
        schema_preset=schema_preset,
        extra_fields=extra_fields or {},
    )


def _catalog_html(count: int = 8) -> str:
    items = []
    for idx in range(1, count + 1):
        items.append(
            f'<article class="product-card" data-product-id="sku-{idx}">'
            f'  <h2 class="product-title">'
            f'<a href="/products/item-{idx}">Keyboard Model {idx}</a></h2>'
            f'  <span class="product-price">${99 + idx}.99</span>'
            f'  <p class="product-desc">Hot-swappable wireless keyboard #{idx}</p>'
            f"</article>"
        )
    return f"<!doctype html><html><body><main>{''.join(items)}</main></body></html>"


def _jsonld_product_page(name: str, price: float, url: str) -> str:
    payload = {
        "@context": "https://schema.org",
        "@type": "Product",
        "name": name,
        "description": f"Detailed specs for {name}",
        "url": url,
        "offers": {
            "@type": "Offer",
            "price": f"{price:.2f}",
            "priceCurrency": "USD",
            "availability": "https://schema.org/InStock",
        },
    }
    return (
        "<!doctype html><html><head>"
        f'<script type="application/ld+json">{json.dumps(payload)}</script>'
        f"</head><body><h1>{name}</h1></body></html>"
    )


class _FakeFetcher:
    def __init__(self, responses: Mapping[str, RawDocument | Exception]) -> None:
        self._responses = dict(responses)
        self.requested_urls: list[str] = []

    def fetch(self, url: str, *, headers: Mapping[str, str] | None = None) -> RawDocument:
        self.requested_urls.append(url)
        outcome = self._responses.get(url)
        if outcome is None:
            raise FetchError(url, "Not found", status_code=404)
        if isinstance(outcome, Exception):
            raise outcome
        return outcome


class _StubRobots:
    def __init__(
        self,
        *,
        sitemaps: Sequence[str] = (),
        disallowed_prefixes: Sequence[str] = (),
    ) -> None:
        self._sitemaps = tuple(sitemaps)
        self._disallowed = tuple(disallowed_prefixes)

    def is_allowed(self, url: str, user_agent: str) -> bool:
        return not any(url.startswith(pfx) for pfx in self._disallowed)

    def crawl_delay(self, url: str, user_agent: str) -> float | None:
        return None

    def sitemaps(self, url: str) -> tuple[str, ...]:
        return self._sitemaps

    def content_signals(self, url: str) -> Mapping[str, str]:
        return {}


def _doc(
    url: str,
    body: str,
    *,
    content_type: str = "text/html",
    rendered_by_browser: bool = False,
) -> RawDocument:
    return RawDocument(
        url=url,
        status_code=200,
        content_type=content_type,
        body=body,
        fetched_at=_BASE_TIME,
        rendered_by_browser=rendered_by_browser,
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


# --- 1. CompileFormat.JSON & Pure In-Memory Compiler ---


def test_compile_mentions_in_memory_filters_dedupes_sorts_and_writes_all_formats(
    tmp_path: Path,
) -> None:
    assert format_extension(CompileFormat.JSON) == ".json"

    m_old = _make_mention(
        source_id="shop-a",
        external_id="a-1",
        canonical_url="https://shop.example.com/products/shared",
        fetched_at=_BASE_TIME,
        published_at=_BASE_TIME,
        title="Keychron Q1 Old",
        extra_fields={"price": 199.0},
    )
    m_fresh = _make_mention(
        source_id="shop-b",
        external_id="b-1",
        canonical_url="https://shop.example.com/products/shared",
        fetched_at=_BASE_TIME + timedelta(minutes=15),
        published_at=_BASE_TIME + timedelta(minutes=15),
        title="Keychron Q1 Fresh — Café",
        extra_fields={"price": 179.0},
    )
    m_other = _make_mention(
        source_id="shop-b",
        external_id="b-2",
        canonical_url="https://shop.example.com/products/v1",
        fetched_at=_BASE_TIME + timedelta(minutes=5),
        published_at=_BASE_TIME + timedelta(minutes=5),
        title="Keychron V1",
        extra_fields={"price": 89.0},
    )
    m_filtered_out = _make_mention(
        source_id="news-site",
        external_id="n-1",
        canonical_url="https://news.example.com/story",
        fetched_at=_BASE_TIME + timedelta(minutes=20),
        title="Unrelated News",
        schema_preset="article",
        tags=("news",),
        extra_fields={"price": 0.0},
    )

    recipe = CompileRecipe(
        name="in-memory-keyboards",
        format=CompileFormat.JSON,
        columns=("title", "price", "canonical_url"),
        filters=CompileFilter(
            presets=("product",),
            tags=("keyboards",),
            search="keychron",
            deduplicate=CompileDedupeMode.CANONICAL_URL,
            sort_order=CompileSortOrder.FETCHED_DESC,
            limit=10,
        ),
    )

    dataset = compile_mentions_in_memory(
        [m_old, m_fresh, m_other, m_filtered_out],
        recipe,
    )
    static_dataset = MentionCompiler.compile_mentions_in_memory(
        [m_old, m_fresh, m_other, m_filtered_out],
        recipe,
    )
    assert dataset == static_dataset
    assert dataset.total_matched == 3
    assert dataset.duplicates_removed == 1
    assert [row["title"] for row in dataset.rows] == ["Keychron Q1 Fresh — Café", "Keychron V1"]
    assert [row["price"] for row in dataset.rows] == [179.0, 89.0]

    # Write every key output format cleanly from the in-memory CompiledDataset (zero DB)
    json_dest = tmp_path / "out.json"
    write_compiled_dataset(dataset, recipe, json_dest)
    loaded_json = json.loads(json_dest.read_text(encoding="utf-8"))
    assert loaded_json == [
        {
            "title": "Keychron Q1 Fresh — Café",
            "price": 179.0,
            "canonical_url": "https://shop.example.com/products/shared",
        },
        {
            "title": "Keychron V1",
            "price": 89.0,
            "canonical_url": "https://shop.example.com/products/v1",
        },
    ]

    csv_dest = tmp_path / "out.csv"
    write_compiled_dataset(
        dataset, recipe.model_copy(update={"format": CompileFormat.CSV}), csv_dest
    )
    with csv_dest.open("r", encoding="utf-8", newline="") as fh:
        csv_rows = list(csv.reader(fh))
    assert csv_rows[0] == ["title", "price", "canonical_url"]
    assert len(csv_rows) == 3

    xlsx_dest = tmp_path / "out.xlsx"
    write_compiled_dataset(
        dataset, recipe.model_copy(update={"format": CompileFormat.XLSX}), xlsx_dest
    )
    wb = openpyxl.load_workbook(xlsx_dest)
    assert wb.active is not None
    assert wb.active.max_row == 3

    md_dest = tmp_path / "out.md"
    write_compiled_dataset(
        dataset, recipe.model_copy(update={"format": CompileFormat.MARKDOWN}), md_dest
    )
    assert "Keychron Q1 Fresh — Café" in md_dest.read_text(encoding="utf-8")

    rss_dest = tmp_path / "out.xml"
    write_compiled_dataset(
        dataset, recipe.model_copy(update={"format": CompileFormat.RSS}), rss_dest
    )
    parsed_rss = feedparser.parse(io.BytesIO(rss_dest.read_bytes()))
    assert parsed_rss.bozo is False
    assert len(parsed_rss.entries) == 2


# --- 2. Zero-Ceremony `faramir grab` & `--save` Graduation ---


def test_cli_grab_zero_ceremony_full_page1_auto_format_and_stdout(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    work_dir = tmp_path / "clean_grab_cwd"
    work_dir.mkdir()
    monkeypatch.chdir(work_dir)
    monkeypatch.setenv("FARAMIR_NO_DOTENV", "1")
    monkeypatch.setenv("FARAMIR_HOME", str(tmp_path / "fake_home"))

    catalog_url = "https://shop.example.com/catalog"
    fetcher = _FakeFetcher({catalog_url: _doc(catalog_url, _catalog_html(8))})
    service = SourceDiscoveryService(
        fetcher=fetcher,
        registry=build_default_registry(),
        validator=DataContractValidator(),
        default_spec_loader=_default_spec_loader,
    )
    seen_build_kwargs: list[dict[str, Any]] = []

    @contextmanager
    def _fake_build_discovery(**kwargs: Any) -> Iterator[Any]:
        seen_build_kwargs.append(dict(kwargs))

        class _Holder:
            def __init__(self, svc: SourceDiscoveryService) -> None:
                self.service = svc

        yield _Holder(service)

    monkeypatch.setattr(cli_mod, "build_discovery_service", _fake_build_discovery)
    monkeypatch.setattr(cli_mod, "is_curl_cffi_available", lambda: False)
    monkeypatch.setattr(cli_mod, "is_playwright_available", lambda: False)

    # 1. Plain JSON output via --out out.json: extracts ALL 8 page-1 items (NOT capped at 3)
    out_json = work_dir / "exports" / "out.json"
    res_json = _RUNNER.invoke(
        cli_mod.app,
        ["grab", catalog_url, "--preset", "product", "--out", str(out_json)],
    )
    assert res_json.exit_code == 0, res_json.output
    assert out_json.is_file()
    rows = json.loads(out_json.read_text(encoding="utf-8"))
    assert isinstance(rows, list)
    assert len(rows) == 8
    assert {round(float(r["price"]), 2) for r in rows} == {
        round(99 + idx + 0.99, 2) for idx in range(1, 9)
    }
    assert "Tip: add --save to track changes on a schedule" in res_json.output
    # Graceful degradation when curl_cffi & playwright are missing
    assert seen_build_kwargs[-1]["http_profile"] == HttpProfile.POLITE
    assert seen_build_kwargs[-1]["allow_browser_fallback"] is False
    assert seen_build_kwargs[-1]["memory_dir"] is None

    # Zero-ceremony invariant: NO config.yaml, faramir.db, selectors/, or memory/ created!
    assert not (work_dir / "config.yaml").exists()
    assert not (work_dir / "faramir.db").exists()
    assert not (work_dir / "selectors").exists()
    assert not (work_dir / "memory").exists()
    assert not (tmp_path / "fake_home").exists()

    # 2. Auto-format inference for .xlsx and .csv
    out_xlsx = work_dir / "items.xlsx"
    res_xlsx = _RUNNER.invoke(
        cli_mod.app,
        ["grab", catalog_url, "--preset", "product", "--out", str(out_xlsx)],
    )
    assert res_xlsx.exit_code == 0, res_xlsx.output
    wb = openpyxl.load_workbook(out_xlsx)
    assert wb.active is not None
    assert wb.active.max_row == 9  # header + 8 items

    out_csv = work_dir / "items.csv"
    res_csv = _RUNNER.invoke(
        cli_mod.app,
        [
            "grab",
            catalog_url,
            "--preset",
            "product",
            "--columns",
            "title,price",
            "--limit",
            "5",
            "--out",
            str(out_csv),
        ],
    )
    assert res_csv.exit_code == 0, res_csv.output
    with out_csv.open("r", encoding="utf-8", newline="") as fh:
        csv_rows = list(csv.reader(fh))
    assert csv_rows[0] == ["title", "price"]
    assert len(csv_rows) == 6  # header + 5 limited rows

    # 3. Omitting --out prints clean stdout table (default) or JSON (--format json)
    res_table = _RUNNER.invoke(
        cli_mod.app,
        ["--plain", "grab", catalog_url, "--preset", "product", "--limit", "3"],
    )
    assert res_table.exit_code == 0, res_table.output
    assert "Keyboard Model " in res_table.output
    assert "Grabbed 3 item(s)" in res_table.output

    res_stdout_json = _RUNNER.invoke(
        cli_mod.app,
        ["grab", catalog_url, "--preset", "product", "--format", "json", "--limit", "2"],
    )
    assert res_stdout_json.exit_code == 0, res_stdout_json.output
    assert '"Keyboard Model ' in res_stdout_json.output


def test_cli_grab_save_graduation_and_failure_guard(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("FARAMIR_NO_DOTENV", "1")
    monkeypatch.setattr(cli_mod, "is_curl_cffi_available", lambda: True)
    monkeypatch.setattr(cli_mod, "is_playwright_available", lambda: True)

    grad_cfg = tmp_path / "grad" / "config.yaml"
    catalog_url = "https://shop.example.com/collections/keyboards"
    empty_url = "https://empty.example.com/nothing"

    fetcher = _FakeFetcher(
        {
            catalog_url: _doc(
                catalog_url,
                _catalog_html(4),
                rendered_by_browser=True,
            ),
            empty_url: _doc(empty_url, "<html><body><p>Nothing here</p></body></html>"),
        }
    )
    service = SourceDiscoveryService(
        fetcher=fetcher,
        registry=build_default_registry(),
        validator=DataContractValidator(),
        default_spec_loader=_default_spec_loader,
    )

    @contextmanager
    def _fake_build_discovery(**kwargs: Any) -> Iterator[Any]:
        class _Holder:
            def __init__(self, svc: SourceDiscoveryService) -> None:
                self.service = svc

        yield _Holder(service)

    monkeypatch.setattr(cli_mod, "build_discovery_service", _fake_build_discovery)

    # 1. Failed extraction exits 1 and creates NO output file and NO config/selectors
    broken_out = tmp_path / "broken.json"
    res_fail = _RUNNER.invoke(
        cli_mod.app,
        [
            "grab",
            empty_url,
            "--preset",
            "product",
            "--out",
            str(broken_out),
            "--save",
            "--config",
            str(grad_cfg),
        ],
    )
    assert res_fail.exit_code == 1
    assert not broken_out.exists()
    assert not grad_cfg.exists()

    # 2. Successful grab --save initializes workspace, writes selector + auto_heal + requires_js
    res_save = _RUNNER.invoke(
        cli_mod.app,
        [
            "grab",
            catalog_url,
            "--preset",
            "product",
            "--save",
            "--auto-heal",
            "deterministic",
            "--config",
            str(grad_cfg),
        ],
    )
    assert res_save.exit_code == 0, res_save.output
    assert grad_cfg.is_file()
    loaded = load_app_config(grad_cfg, environ={})
    assert len(loaded.sources) == 1
    saved_src = loaded.sources[0]
    assert saved_src.source_id == "shop-example-com"
    assert saved_src.auto_heal == AutoHealMode.DETERMINISTIC
    assert saved_src.allow_browser_fallback is True
    assert (grad_cfg.parent / "selectors" / "shop-example-com.yaml").is_file()

    playbook = FileSiteMemoryStore(grad_cfg.parent / "memory").load("shop.example.com")
    assert playbook is not None
    assert playbook.requires_js is True


# --- 3. Automatic Sitemap Escape Hatch ---


def test_discovery_sitemap_escape_hatch_happy_path_negative_guard_and_ssrf(
    tmp_path: Path,
) -> None:
    _ = tmp_path
    base_url = "https://shop.example.com/"
    sitemap_url = "https://shop.example.com/sitemap.xml"
    prod_a = "https://shop.example.com/products/alpha"
    prod_b = "https://shop.example.com/products/beta"
    prod_c = "https://shop.example.com/products/gamma"
    sitemap_xml = (
        '<?xml version="1.0" encoding="UTF-8"?>'
        '<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">'
        f"  <url><loc>{prod_a}</loc><lastmod>2026-12-10T00:00:00Z</lastmod></url>"
        f"  <url><loc>{prod_b}</loc><lastmod>2026-12-15T00:00:00Z</lastmod></url>"
        f"  <url><loc>{prod_c}</loc><lastmod>2026-12-20T00:00:00Z</lastmod></url>"
        "</urlset>"
    )

    # 1. HTML fails (0 items) -> auto-drafts valid sitemap + embedded_state SelectorConfig
    fetcher = _FakeFetcher(
        {
            base_url: _doc(base_url, "<html><body><p>Empty landing shell</p></body></html>"),
            sitemap_url: _doc(sitemap_url, sitemap_xml, content_type="application/xml"),
            prod_a: _doc(prod_a, _jsonld_product_page("Alpha Board", 129.0, prod_a)),
            prod_b: _doc(prod_b, _jsonld_product_page("Beta Board", 149.0, prod_b)),
            prod_c: _doc(prod_c, _jsonld_product_page("Gamma Board", 169.0, prod_c)),
        }
    )
    service = SourceDiscoveryService(
        fetcher=fetcher,
        registry=build_default_registry(),
        validator=DataContractValidator(),
        default_spec_loader=_default_spec_loader,
        robots_policy=_StubRobots(sitemaps=(sitemap_url,)),
    )
    preview = service.discover(base_url, preset=ExtractionPreset.PRODUCT, max_sample_items=None)
    assert preview.contract_passed is True
    assert preview.needs_manual_selectors is False
    assert preview.custom_selector_yaml is not None
    assert len(preview.sample_mentions) == 3
    assert any("sitemap fallback ($0 LLM)" in note for note in preview.notes)

    # Newest lastmod sampled first
    assert [m.title for m in preview.sample_mentions] == [
        "Gamma Board",
        "Beta Board",
        "Alpha Board",
    ]
    assert [m.extra_fields.get("price") for m in preview.sample_mentions] == [
        169.0,
        149.0,
        129.0,
    ]

    # Round-trips cleanly through parse_selector_yaml with SitemapSpec + EmbeddedStateConfig
    round_tripped = parse_selector_yaml(preview.custom_selector_yaml)
    assert round_tripped.sitemap is not None
    assert round_tripped.sitemap.sitemap_url == sitemap_url
    assert round_tripped.sitemap.max_urls == 20
    assert round_tripped.sitemap.same_origin_only is True
    assert round_tripped.sitemap.skip_known_urls is True
    assert round_tripped.sitemap.use_lastmod_checkpoint is True
    assert round_tripped.embedded_state is not None

    # 2. Negative guard: when HTML discovery ALREADY passes, ZERO sitemap requests are made
    happy_fetcher = _FakeFetcher(
        {
            base_url: _doc(base_url, _catalog_html(5)),
            sitemap_url: _doc(sitemap_url, sitemap_xml, content_type="application/xml"),
        }
    )
    happy_service = SourceDiscoveryService(
        fetcher=happy_fetcher,
        registry=build_default_registry(),
        validator=DataContractValidator(),
        default_spec_loader=_default_spec_loader,
        robots_policy=_StubRobots(sitemaps=(sitemap_url,)),
    )
    happy_preview = happy_service.discover(base_url, preset=ExtractionPreset.PRODUCT)
    assert happy_preview.contract_passed is True
    assert sitemap_url not in happy_fetcher.requested_urls

    # 3. SSRF guard: robots.txt sitemap pointing to 127.0.0.1 is blocked cleanly (never fetched)
    ssrf_sitemap = "http://127.0.0.1/sitemap.xml"
    ssrf_fetcher = _FakeFetcher(
        {
            base_url: _doc(base_url, "<html><body><p>Empty landing shell</p></body></html>"),
            ssrf_sitemap: _doc(ssrf_sitemap, sitemap_xml, content_type="application/xml"),
        }
    )

    def _url_validator(candidate: str) -> str:
        if "127.0.0.1" in candidate:
            raise PolicyBlockedError(candidate, "Private host blocked", block_reason="ssrf_blocked")
        return candidate

    ssrf_service = SourceDiscoveryService(
        fetcher=ssrf_fetcher,
        registry=build_default_registry(),
        validator=DataContractValidator(),
        default_spec_loader=_default_spec_loader,
        robots_policy=_StubRobots(sitemaps=(ssrf_sitemap,)),
        url_validator=_url_validator,
    )
    ssrf_preview = ssrf_service.discover(base_url, preset=ExtractionPreset.PRODUCT)
    assert ssrf_preview.contract_passed is False
    assert ssrf_sitemap not in ssrf_fetcher.requested_urls
    assert any("URL policy" in note for note in ssrf_preview.notes)

    # 4. Cancelled token skips sitemap fallback cleanly
    cancel = CancellationToken()
    cancel.cancel()
    cancel_fetcher = _FakeFetcher(
        {
            base_url: _doc(base_url, "<html><body><p>Empty</p></body></html>"),
            sitemap_url: _doc(sitemap_url, sitemap_xml, content_type="application/xml"),
        }
    )
    cancel_service = SourceDiscoveryService(
        fetcher=cancel_fetcher,
        registry=build_default_registry(),
        validator=DataContractValidator(),
        default_spec_loader=_default_spec_loader,
        robots_policy=_StubRobots(sitemaps=(sitemap_url,)),
        cancel_token=cancel,
    )
    cancel_preview = cancel_service.discover(base_url, preset=ExtractionPreset.PRODUCT)
    assert cancel_preview.contract_passed is False
    assert sitemap_url not in cancel_fetcher.requested_urls


    # 5. Sitemap index (<sitemapindex>) fetches at most 1 top-level + 1 product child sitemap
    index_url = "https://shop.example.com/sitemap_index.xml"
    child_pages_url = "https://shop.example.com/sitemap_pages.xml"
    child_products_url = "https://shop.example.com/sitemap_products.xml"
    index_xml = (
        '<?xml version="1.0" encoding="UTF-8"?>'
        '<sitemapindex xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">'
        f"  <sitemap><loc>{child_pages_url}</loc></sitemap>"
        f"  <sitemap><loc>{child_products_url}</loc></sitemap>"
        "</sitemapindex>"
    )
    idx_fetcher = _FakeFetcher(
        {
            base_url: _doc(base_url, "<html><body><p>Empty landing shell</p></body></html>"),
            index_url: _doc(index_url, index_xml, content_type="application/xml"),
            child_products_url: _doc(
                child_products_url, sitemap_xml, content_type="application/xml"
            ),
            prod_a: _doc(prod_a, _jsonld_product_page("Alpha Board", 129.0, prod_a)),
            prod_b: _doc(prod_b, _jsonld_product_page("Beta Board", 149.0, prod_b)),
            prod_c: _doc(prod_c, _jsonld_product_page("Gamma Board", 169.0, prod_c)),
        }
    )
    idx_service = SourceDiscoveryService(
        fetcher=idx_fetcher,
        registry=build_default_registry(),
        validator=DataContractValidator(),
        default_spec_loader=_default_spec_loader,
        robots_policy=_StubRobots(sitemaps=(index_url,)),
    )
    idx_preview = idx_service.discover(base_url, preset=ExtractionPreset.PRODUCT)
    assert idx_preview.contract_passed is True
    assert idx_preview.custom_selector_yaml is not None
    assert child_pages_url not in idx_fetcher.requested_urls
    assert child_products_url in idx_fetcher.requested_urls
    idx_parsed = parse_selector_yaml(idx_preview.custom_selector_yaml)
    assert idx_parsed.sitemap is not None
    assert idx_parsed.sitemap.sitemap_url == child_products_url


# --- 4. Collision-Safe Path Slugs, Atomic Batch Config & `--from-file` ---


def test_slugify_source_id_path_aware_collisions_and_length_clamping() -> None:
    # 1-arg backward compatibility
    assert slugify_source_id("https://www.keychron.com/collections/all-keyboards") == "keychron-com"

    # Path-aware collision resolution skipping generic segments & extensions
    assert (
        slugify_source_id(
            "https://www.keychron.com/collections/all-keyboards",
            existing_ids={"keychron-com"},
        )
        == "keychron-com-all-keyboards"
    )
    assert (
        slugify_source_id(
            "https://jobs.lever.co/palantir",
            existing_ids={"jobs-lever-co"},
        )
        == "jobs-lever-co-palantir"
    )
    assert (
        slugify_source_id(
            "https://github.com/trending",
            existing_ids={"github-com"},
        )
        == "github-com-trending"
    )
    assert (
        slugify_source_id(
            "https://api.example.com/v1/releases.json",
            existing_ids={"api-example-com"},
        )
        == "api-example-com-releases"
    )

    # Double collision falls back cleanly to _2, _3
    assert (
        slugify_source_id(
            "https://www.keychron.com/collections/all-keyboards",
            existing_ids={"keychron-com", "keychron-com-all-keyboards"},
        )
        == "keychron-com-all-keyboards_2"
    )

    # Long host + long path segments clamp safely to <= 64 chars and pass SourceConfig regex
    long_url = (
        "https://very-long-subdomain-name.enterprise-catalog.example.com/"
        "category-one-super-long-name/subcategory-two-extra-long-name.html"
    )
    first = slugify_source_id(long_url)
    second = slugify_source_id(long_url, existing_ids={first})
    third = slugify_source_id(long_url, existing_ids={first, second})
    for slug in (first, second, third):
        assert 2 <= len(slug) <= 64
        SourceConfig(source_id=slug, connector_type=ConnectorType.STATIC_HTML, base_url=long_url)
    assert len({first, second, third}) == 3


def test_write_config_safely_and_append_sources_to_config_atomic_single_replace(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cfg_path = tmp_path / "config.yaml"
    starter = build_initial_config_yaml(
        connector_types=(ConnectorType.RSS_ATOM,),
        keywords=(),
    )
    write_config_safely(starter, cfg_path)
    assert cfg_path.is_file()
    assert list(tmp_path.glob("*.tmp")) == []

    selector_yaml = (
        "version: '1.0.0'\n"
        "connector_type: static_html\n"
        "tier: 2\n"
        "engine: parsel_html\n"
        "item_selector: 'css:article.product-card'\n"
        "fields:\n"
        "  title:\n"
        "    expr:\n"
        "      - 'css:h2 a::text'\n"
        "  canonical_url:\n"
        "    expr:\n"
        "      - 'css:h2 a::attr(href)'\n"
        "    transform: resolve_relative_url\n"
    )
    src_a = SourceConfig(
        source_id="keychron-com",
        connector_type=ConnectorType.STATIC_HTML,
        base_url="https://www.keychron.com/collections/keyboards",
        preset=ExtractionPreset.PRODUCT,
    )
    src_b = SourceConfig(
        source_id="keychron-com-mice",
        connector_type=ConnectorType.STATIC_HTML,
        base_url="https://www.keychron.com/collections/mice",
        preset=ExtractionPreset.PRODUCT,
    )

    replace_targets: list[Path] = []
    real_replace = os.replace

    def _spy_replace(src: Any, dst: Any) -> None:
        replace_targets.append(Path(dst))
        real_replace(src, dst)

    monkeypatch.setattr(os, "replace", _spy_replace)
    app_cfg = append_sources_to_config(
        cfg_path,
        [
            (src_a, selector_yaml, True),
            (src_b, selector_yaml, False),
        ],
    )
    # Exactly ONE atomic replace on config.yaml for the entire batch
    assert replace_targets.count(cfg_path) == 1
    assert [s.source_id for s in app_cfg.sources] == [
        "engineering-rss",
        "keychron-com",
        "keychron-com-mice",
    ]
    assert (tmp_path / "selectors" / "keychron-com.yaml").is_file()
    assert (tmp_path / "selectors" / "keychron-com-mice.yaml").is_file()
    assert list(tmp_path.glob("*.tmp")) == []
    assert list((tmp_path / "selectors").glob("*.tmp")) == []

    # Browser-rendered entry persisted requires_js=True in FileSiteMemoryStore
    playbook = FileSiteMemoryStore(tmp_path / "memory").load("www.keychron.com")
    assert playbook is not None
    assert playbook.requires_js is True

    # Duplicate source_id inside batch is rejected BEFORE touching disk
    before_text = cfg_path.read_text(encoding="utf-8")
    with pytest.raises(ValueError, match="Duplicate source_id"):
        append_sources_to_config(
            cfg_path,
            [
                (
                    SourceConfig(
                        source_id="dup-id",
                        connector_type=ConnectorType.RSS_ATOM,
                        base_url="https://a.example.com/feed.xml",
                    ),
                    None,
                    False,
                ),
                (
                    SourceConfig(
                        source_id="dup-id",
                        connector_type=ConnectorType.RSS_ATOM,
                        base_url="https://b.example.com/feed.xml",
                    ),
                    None,
                    False,
                ),
            ],
        )
    assert cfg_path.read_text(encoding="utf-8") == before_text


def test_cli_add_from_file_comments_dedupe_partial_failure_slugs_and_shared_playbook(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("FARAMIR_NO_DOTENV", "1")
    cfg_path = tmp_path / "bulk" / "config.yaml"
    urls_file = tmp_path / "urls.txt"

    url_1 = "https://www.keychron.com/collections/all-keyboards"
    url_2 = "https://www.keychron.com/collections/wireless-mice"
    url_blocked = "https://www.ebay.com/sch/i.html?_nkw=keyboard"
    url_invalid = "ftp://not-http.example.com/list"

    urls_file.write_text(
        "\ufeff"
        + "\n".join(
            [
                "# Production batch file",
                "",
                f"  {url_1}  ",
                url_1,  # exact duplicate -> deduplicated
                url_blocked,
                url_invalid,
                url_2,
                "# trailing comment",
            ]
        )
        + "\n",
        encoding="utf-8",
    )

    fetcher = _FakeFetcher(
        {
            url_1: _doc(url_1, _catalog_html(4)),
            url_2: _doc(url_2, _catalog_html(3)),
            url_blocked: PolicyBlockedError(
                url_blocked, "Blocked by robots.txt", block_reason="robots_disallowed"
            ),
        }
    )

    playbook_seen_on_second_url: list[str | None] = []

    @contextmanager
    def _fake_build_discovery(
        *,
        memory_dir: Path | None = None,
        **kwargs: Any,
    ) -> Iterator[Any]:
        assert memory_dir is not None
        store = FileSiteMemoryStore(memory_dir)
        real_service = SourceDiscoveryService(
            fetcher=fetcher,
            registry=build_default_registry(),
            validator=DataContractValidator(),
            default_spec_loader=_default_spec_loader,
            memory_store=store,
        )

        class _SpyService:
            def discover(self, url: str, **d_kwargs: Any) -> DiscoveryPreview:
                if url == url_2:
                    pb = store.load(url_1)
                    playbook_seen_on_second_url.append(
                        pb.verified_item_selector if pb is not None else None
                    )
                return real_service.discover(url, **d_kwargs)

        class _Holder:
            service = _SpyService()

        yield _Holder()

    monkeypatch.setattr(cli_mod, "build_discovery_service", _fake_build_discovery)

    # Guard: passing both positional URL and --from-file exits 2
    both_res = _RUNNER.invoke(
        cli_mod.app,
        ["add", url_1, "--from-file", str(urls_file), "--config", str(cfg_path)],
    )
    assert both_res.exit_code == 2

    # Guard: passing neither URL nor --from-file exits 2
    neither_res = _RUNNER.invoke(
        cli_mod.app,
        ["add", "--config", str(cfg_path)],
    )
    assert neither_res.exit_code == 2

    # Run bulk onboarding: succeeds despite blocked eBay URL & invalid ftp URL
    res = _RUNNER.invoke(
        cli_mod.app,
        [
            "--plain",
            "add",
            "--from-file",
            str(urls_file),
            "--preset",
            "product",
            "--yes",
            "--config",
            str(cfg_path),
        ],
    )
    assert res.exit_code == 0, res.output
    assert "attempted=4 added=2 failed=2" in res.output
    assert "robots.txt" in res.output
    assert "Invalid URL" in res.output

    # Both passing URLs on keychron.com received distinct path-aware slugs
    loaded = load_app_config(cfg_path, environ={})
    assert [s.source_id for s in loaded.sources] == [
        "keychron-com",
        "keychron-com-wireless-mice",
    ]
    assert (cfg_path.parent / "selectors" / "keychron-com.yaml").is_file()
    assert (cfg_path.parent / "selectors" / "keychron-com-wireless-mice.yaml").is_file()

    # URL #2 observed the verified Domain Playbook written after URL #1 succeeded!
    assert len(playbook_seen_on_second_url) == 1
    assert playbook_seen_on_second_url[0] is not None
