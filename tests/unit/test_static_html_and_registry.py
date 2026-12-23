from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

import pytest

from faramir.connectors import (
    ConnectorRegistration,
    ConnectorRegistry,
    StaticHtmlConnector,
    StaticHtmlParser,
    build_default_registry,
)
from faramir.connectors.static_html import extract_next_page_url
from faramir.domain.enums import ConnectorTier, ConnectorType, PaginationMode, ParserEngine
from faramir.domain.models import RawDocument, RawMention, SourceCheckpoint, SourceConfig
from faramir.domain.schemas import ExtractionFieldSpec, ExtractionFieldType, ExtractionPreset
from faramir.domain.selectors import FieldSelector, PaginationSpec, SelectorConfig
from faramir.infrastructure.config import load_data_contract, load_selector_config
from faramir.ports.connectors import Connector, Parser

_REPO_ROOT = Path(__file__).resolve().parents[2]
_STATIC_DIR = _REPO_ROOT / "src" / "faramir" / "connectors" / "static_html"
_FIXTURE_HTML = _REPO_ROOT / "tests" / "fixtures" / "static_html" / "directory_page.html"
_FIXED_NOW = datetime(2026, 12, 12, 12, 0, tzinfo=UTC)


class _FakeFetcher:
    def __init__(self, responses: dict[str, RawDocument] | list[RawDocument]) -> None:
        self._responses = responses
        self.calls: list[tuple[str, Mapping[str, str] | None]] = []

    def fetch(self, url: str, *, headers: Mapping[str, str] | None = None) -> RawDocument:
        self.calls.append((url, headers))
        if isinstance(self._responses, list):
            return self._responses[len(self.calls) - 1]
        if url in self._responses:
            return self._responses[url]
        raise AssertionError(f"Unexpected fetch URL: {url}")


def _doc(
    url: str,
    body: str,
    *,
    status_code: int = 200,
    not_modified: bool = False,
) -> RawDocument:
    return RawDocument(
        url=url,
        status_code=status_code,
        content_type="text/html; charset=utf-8",
        body=body,
        fetched_at=_FIXED_NOW,
        not_modified=not_modified,
    )


def _source(base_url: str = "https://reviews.example.com/directory") -> SourceConfig:
    return SourceConfig(
        source_id="reviews-dir",
        connector_type=ConnectorType.STATIC_HTML,
        base_url=base_url,
    )


def _card_html(review_id: str, dt: str | None = None, next_href: str | None = None) -> str:
    time_html = f'<time class="review-date" datetime="{dt}">{dt}</time>' if dt else ""
    next_html = (
        f'<a class="pagination-next" href="{next_href}">Next</a>' if next_href is not None else ""
    )
    return (
        f'<article class="review-card" data-review-id="{review_id}">'
        f'<a class="permalink" href="/reviews/{review_id}">Link</a>'
        f"{time_html}"
        f'<div class="review-body"><p>Body for {review_id}</p></div>'
        f"</article>{next_html}"
    )


def test_static_html_protocol_compliance_and_real_yaml_configs() -> None:
    connector = StaticHtmlConnector(_FakeFetcher([]))
    parser = StaticHtmlParser()

    assert isinstance(connector, Connector)
    assert isinstance(parser, Parser)
    assert isinstance(connector.parser, Parser)
    assert connector.connector_type == ConnectorType.STATIC_HTML
    assert connector.tier == ConnectorTier.STATIC_HTML

    selector_cfg, _ = load_selector_config(_STATIC_DIR / "selectors.yaml")
    assert selector_cfg.connector_type == ConnectorType.STATIC_HTML
    assert selector_cfg.tier == ConnectorTier.STATIC_HTML
    assert selector_cfg.engine == ParserEngine.PARSEL_HTML

    contract = load_data_contract(_STATIC_DIR / "contract.yaml")
    assert contract.source_id == "static-html-default"
    assert len(contract.field_rules) == 5


def test_static_html_parser_extracts_fallbacks_nested_text_and_defensive_coercion() -> None:
    selector_cfg, _ = load_selector_config(_STATIC_DIR / "selectors.yaml")
    parser = StaticHtmlParser()
    source = _source()
    doc = _doc(source.base_url, _FIXTURE_HTML.read_text(encoding="utf-8"))

    mentions = list(parser.parse(doc, source, selector_cfg))
    assert len(mentions) == 3

    # Card 1 proves primary xpath data-review-id beats permalink fallback and joins nested tags.
    assert mentions[0].external_id == "rev-101"
    assert mentions[0].canonical_url == "https://reviews.example.com/reviews/primary-slug-without-id"
    assert mentions[0].author_handle == "maya_eng"
    assert mentions[0].published_at == datetime(2026, 12, 10, 14, 30, tzinfo=UTC)
    assert mentions[0].body == "Deployed Faramir in staging. Zero-LLM default path kept costs flat."
    assert mentions[0].rating == 4.5

    # Card 2 proves fallback href regex_group, fallback user-profile author, and fallback time text.
    assert mentions[1].external_id == "rev-102"
    assert mentions[1].canonical_url == "https://reviews.example.com/reviews/rev-102"
    assert mentions[1].author_handle == "liam_ops"
    assert mentions[1].published_at == datetime(2026, 12, 9, 9, 0, tzinfo=UTC)
    assert mentions[1].rating == 5.0

    # Custom SelectorConfig omitting transforms must still coerce fields safely.
    no_transform_cfg = SelectorConfig(
        version="1.0.0",
        connector_type=ConnectorType.STATIC_HTML,
        tier=ConnectorTier.STATIC_HTML,
        engine=ParserEngine.PARSEL_HTML,
        item_selector="css:article.card",
        fields={
            "external_id": FieldSelector(expr=("xpath:./@data-id",)),
            "published_at": FieldSelector(expr=("css:time::text",)),
            "rating": FieldSelector(expr=("css:span.score::text",)),
            "body": FieldSelector(expr=("css:p::text",)),
        },
    )
    custom_html = (
        '<article class="card" data-id="  c-1  ">'
        "<time>2026-12-10T10:00:00Z</time>"
        '<span class="score">4.25</span>'
        "<p>  Coerced cleanly  </p>"
        "</article>"
        '<article class="card" data-id="c-2">'
        "<time>not-a-date</time>"
        '<span class="score">not-a-number</span>'
        "<p>Bad fields become None</p>"
        "</article>"
    )
    coerced = list(parser.parse(_doc(source.base_url, custom_html), source, no_transform_cfg))
    assert len(coerced) == 2
    assert coerced[0].external_id == "c-1"
    assert coerced[0].published_at == datetime(2026, 12, 10, 10, 0, tzinfo=UTC)
    assert coerced[0].rating == 4.25
    assert coerced[0].body == "Coerced cleanly"
    assert coerced[1].published_at is None
    assert coerced[1].rating is None


def test_static_html_parser_tolerates_bad_syntax_null_bytes_and_empty_html() -> None:
    parser = StaticHtmlParser()
    source = _source()
    bad_cfg = SelectorConfig(
        version="1.0.0",
        connector_type=ConnectorType.STATIC_HTML,
        tier=ConnectorTier.STATIC_HTML,
        engine=ParserEngine.PARSEL_HTML,
        item_selector="css:article.card",
        fields={
            "external_id": FieldSelector(expr=("css:div[[[invalid", "xpath:///[broken")),
            "body": FieldSelector(expr=("json:$.unsupported",)),
        },
    )
    html = '<article class="card"><p>Content</p></article>'
    parsed = list(parser.parse(_doc(source.base_url, html), source, bad_cfg))
    assert len(parsed) == 1
    assert parsed[0].external_id is None
    assert parsed[0].body is None

    # Null bytes in HTML and broken item_selector must never raise.
    assert parser.parse(_doc(source.base_url, "<html>\x00<article/></html>"), source, bad_cfg) == ()
    broken_item_cfg = bad_cfg.model_copy(update={"item_selector": "css:article[[["})
    assert parser.parse(_doc(source.base_url, html), source, broken_item_cfg) == ()
    assert parser.parse(_doc(source.base_url, "   "), source, bad_cfg) == ()
    assert parser.parse(_doc(source.base_url, "<div>No cards</div>"), source, bad_cfg) == ()
    doc_304 = _doc(source.base_url, html, status_code=304, not_modified=True)
    assert parser.parse(doc_304, source, bad_cfg) == ()


def test_extract_next_page_url_security_and_edge_cases() -> None:
    selector_cfg, _ = load_selector_config(_STATIC_DIR / "selectors.yaml")
    base_url = "https://reviews.example.com/directory"

    # Relative link resolved and fragment stripped.
    doc_rel = _doc(base_url, _card_html("rev-1", next_href="?page=2#top"))
    assert extract_next_page_url(doc_rel, selector_cfg) == "https://reviews.example.com/directory?page=2"

    # Explicit default port :443 on https is same-origin.
    doc_port = _doc(base_url, _card_html("rev-1", next_href="https://reviews.example.com:443/directory?page=2"))
    assert extract_next_page_url(doc_port, selector_cfg) == "https://reviews.example.com:443/directory?page=2"

    # Blank/whitespace href, cross-origin, malformed port, and embedded userinfo are rejected.
    for blocked_href in (
        "",
        "   ",
        "https://evil.example.net/directory?page=2",
        "http://reviews.example.com/directory?page=2",
        "https://reviews.example.com:99999/directory?page=2",
        "https://user:pass@reviews.example.com/directory?page=2",
        "javascript:alert(1)",
    ):
        bad_doc = _doc(base_url, _card_html("rev-1", next_href=blocked_href))
        assert extract_next_page_url(bad_doc, selector_cfg) is None, (
            f"Should block {blocked_href!r}"
        )


def test_static_html_connector_next_link_cycles_max_pages_dateless_and_checkpoint(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    selector_cfg, _ = load_selector_config(_STATIC_DIR / "selectors.yaml")
    source = _source("https://reviews.example.com/directory#frag")

    # Cycle detection via fragment-normalized requested AND post-redirect doc.url.
    p1 = _doc(
        "https://reviews.example.com/directory/v1",
        _card_html("rev-1", next_href="/directory/v2#sec"),
    )
    p2 = _doc(
        "https://reviews.example.com/directory/v2",
        _card_html("rev-2", next_href="/directory/v1#again"),
    )
    fetcher = _FakeFetcher(
        {
            "https://reviews.example.com/directory#frag": p1,
            "https://reviews.example.com/directory/v2": p2,
        }
    )
    docs = list(StaticHtmlConnector(fetcher).collect(source, selector_cfg))
    assert len(docs) == 2
    assert [u for u, _ in fetcher.calls] == [
        "https://reviews.example.com/directory#frag",
        "https://reviews.example.com/directory/v2",
    ]

    # Short-circuit on max_pages without needlessly parsing the final allowed page.
    capped_cfg = selector_cfg.model_copy(
        update={
            "pagination": PaginationSpec(
                mode=PaginationMode.NEXT_LINK,
                next_selector="css:a.pagination-next::attr(href)",
                max_pages=2,
            )
        }
    )
    base = "https://reviews.example.com/directory"
    capped_fetcher = _FakeFetcher(
        [
            _doc(base, _card_html("rev-1", next_href="?page=2")),
            _doc(f"{base}?page=2", _card_html("rev-2", next_href="?page=3")),
        ]
    )
    connector = StaticHtmlConnector(capped_fetcher)
    parse_calls = 0
    real_parse = connector._parser.parse

    def _spy_parse(
        doc: RawDocument,
        src: SourceConfig,
        cfg: SelectorConfig,
    ) -> Sequence[RawMention]:
        nonlocal parse_calls
        parse_calls += 1
        return real_parse(doc, src, cfg)

    monkeypatch.setattr(connector._parser, "parse", _spy_parse)
    capped_docs = list(connector.collect(_source(), capped_cfg))
    assert len(capped_docs) == 2
    assert parse_calls == 1

    # Dateless pages with active checkpoint never raise min([]) ValueError and paginate safely.
    checkpoint = SourceCheckpoint(
        source_id="reviews-dir",
        last_published_at=datetime(2026, 12, 10, 0, 0, tzinfo=UTC),
        updated_at=_FIXED_NOW,
    )
    dateless_fetcher = _FakeFetcher(
        [
            _doc(base, _card_html("rev-1", dt=None, next_href="?page=2")),
            _doc(f"{base}?page=2", _card_html("rev-2", dt=None, next_href=None)),
        ]
    )
    dateless_docs = list(
        StaticHtmlConnector(dateless_fetcher).collect(
            _source(), selector_cfg, checkpoint=checkpoint
        )
    )
    assert len(dateless_docs) == 2

    # Page 1 is always yielded unfiltered; stops after page 2 when oldest < checkpoint.
    cp_fetcher = _FakeFetcher(
        [
            _doc(base, _card_html("rev-1", dt="2026-12-11T00:00:00Z", next_href="?page=2")),
            _doc(
                f"{base}?page=2",
                _card_html("rev-2", dt="2026-12-09T00:00:00Z", next_href="?page=3"),
            ),
            _doc(
                f"{base}?page=3",
                _card_html("rev-3", dt="2026-12-08T00:00:00Z", next_href=None),
            ),
        ]
    )
    cp_docs = list(
        StaticHtmlConnector(cp_fetcher).collect(_source(), selector_cfg, checkpoint=checkpoint)
    )
    assert len(cp_docs) == 2

    # Even when page 1 is older than checkpoint, page 1 is still yielded (pre-checkpoint invariant).
    old_p1_fetcher = _FakeFetcher(
        [_doc(base, _card_html("rev-1", dt="2026-12-01T00:00:00Z", next_href="?page=2"))]
    )
    old_p1_docs = list(
        StaticHtmlConnector(old_p1_fetcher).collect(_source(), selector_cfg, checkpoint=checkpoint)
    )
    assert len(old_p1_docs) == 1


def test_static_html_connector_page_param_and_cursor_modes() -> None:
    selector_cfg, _ = load_selector_config(_STATIC_DIR / "selectors.yaml")
    page_param_cfg = selector_cfg.model_copy(
        update={
            "pagination": PaginationSpec(
                mode=PaginationMode.PAGE_PARAM,
                param_name="page",
                max_pages=4,
            )
        }
    )
    source = _source("https://reviews.example.com/directory?sort=recent&page=99")

    # Replaces existing page param without duplication, preserves sort=recent, stops on empty page.
    fetcher = _FakeFetcher(
        [
            _doc("https://reviews.example.com/directory?sort=recent&page=1", _card_html("rev-1")),
            _doc("https://reviews.example.com/directory?sort=recent&page=2", "<div>Empty</div>"),
        ]
    )
    docs = list(StaticHtmlConnector(fetcher).collect(source, page_param_cfg))
    assert len(docs) == 2
    for idx, (called_url, _) in enumerate(fetcher.calls, start=1):
        qs = parse_qs(urlsplit(called_url).query)
        assert qs["sort"] == ["recent"]
        assert qs["page"] == [str(idx)]

    # Stops immediately on 304 Not Modified.
    page1_url = "https://reviews.example.com/directory?sort=recent&page=1"
    fetcher_304 = _FakeFetcher([_doc(page1_url, "", status_code=304, not_modified=True)])
    assert len(list(StaticHtmlConnector(fetcher_304).collect(source, page_param_cfg))) == 1

    # Defensive CURSOR mode yields page 1 once and stops.
    cursor_cfg = selector_cfg.model_copy(
        update={
            "pagination": PaginationSpec(
                mode=PaginationMode.CURSOR, param_name="after", max_pages=3
            )
        }
    )
    cursor_fetcher = _FakeFetcher([_doc(source.base_url, _card_html("rev-1"))])
    assert len(list(StaticHtmlConnector(cursor_fetcher).collect(source, cursor_cfg))) == 1


def test_connector_registry_defaults_and_error_handling() -> None:
    registry = build_default_registry()
    expected_types = (
        ConnectorType.DISCOURSE,
        ConnectorType.HACKER_NEWS,
        ConnectorType.JSON_API,
        ConnectorType.RSS_ATOM,
        ConnectorType.STATIC_HTML,
    )
    assert registry.registered_types() == expected_types

    fetcher = _FakeFetcher([])
    for conn_type in expected_types:
        connector = registry.create(conn_type, fetcher)
        assert isinstance(connector, Connector)
        assert connector.connector_type == conn_type
        assert registry.get_default_selector_path(conn_type).is_file()
        assert registry.get_default_contract_path(conn_type).is_file()

    # Duplicate registration raises ValueError.
    with pytest.raises(ValueError, match="already registered"):
        registry.register(
            ConnectorRegistration(
                connector_type=ConnectorType.STATIC_HTML,
                factory=StaticHtmlConnector,
                default_selector_path=_STATIC_DIR / "selectors.yaml",
                default_contract_path=_STATIC_DIR / "contract.yaml",
            )
        )

    # Empty registry raises KeyError on unknown type.
    empty_registry = ConnectorRegistry()
    with pytest.raises(KeyError, match="Unregistered connector type"):
        empty_registry.create(ConnectorType.STATIC_HTML, fetcher)
    with pytest.raises(KeyError, match="Unregistered connector type"):
        empty_registry.get_default_selector_path(ConnectorType.DISCOURSE)
    with pytest.raises(KeyError, match="Unregistered connector type"):
        empty_registry.get_default_contract_path(ConnectorType.RSS_ATOM)


def test_static_html_extra_fields_shorthand_strip_html_and_schema_coercion() -> None:
    spec = SelectorConfig.model_validate(
        {
            "version": "1.0.0",
            "connector_type": "static_html",
            "tier": 2,
            "engine": "parsel_html",
            "item_selector": "css:article.product_pod",
            "fields": {
                "title": {"expr": ["css:h3 a::attr(title)", "css:h3 a::text"]},
                "canonical_url": {"expr": ["css:h3 a::attr(href)"]},
            },
            "extra_fields": {
                "price": "css:.price_color",
                "availability": ["css:.missing-stock::text", "css:.availability"],
                "image_url": {"expr": ["css:img::attr(src)"]},
                "in_stock": "css:.availability",
                "title": "css:h3 a::text",
            },
        }
    )
    assert spec.extra_fields["price"].expr == ("css:.price_color",)
    assert spec.extra_fields["availability"].expr == (
        "css:.missing-stock::text",
        "css:.availability",
    )

    product_source = SourceConfig(
        source_id="books-catalog",
        connector_type=ConnectorType.STATIC_HTML,
        base_url="https://books.toscrape.com/index.html",
        preset=ExtractionPreset.PRODUCT,
        fields=(ExtractionFieldSpec(name="in_stock", field_type=ExtractionFieldType.BOOLEAN),),
    )
    html = (
        '<article class="product_pod">'
        '<img src="media/cache/book1.jpg" />'
        '<h3><a href="catalogue/light-in-attic/index.html" '
        'title="A Light in the Attic">Light</a></h3>'
        '<p class="price_color">£51.77</p>'
        '<p class="availability"><i></i> In stock </p>'
        "</article>"
        '<article class="product_pod">'
        '<h3><a href="catalogue/free-book/index.html" title="Free Book">Free</a></h3>'
        '<p class="price_color">Free</p>'
        "</article>"
    )
    parsed = list(
        StaticHtmlParser().parse(
            _doc("https://books.toscrape.com/index.html", html),
            product_source,
            spec,
        )
    )
    assert len(parsed) == 2

    first = parsed[0]
    assert first.schema_preset == "product"
    assert first.title == "A Light in the Attic"
    assert first.canonical_url == "https://books.toscrape.com/catalogue/light-in-attic/index.html"
    assert "title" not in first.extra_fields
    assert first.extra_fields["price"] == pytest.approx(51.77)
    assert first.extra_fields["availability"] == "In stock"
    assert first.extra_fields["image_url"] == "https://books.toscrape.com/media/cache/book1.jpg"
    assert first.extra_fields["in_stock"] is True

    second = parsed[1]
    assert second.extra_fields["price"] is None
    assert second.extra_fields["availability"] is None


def test_undeclared_extra_fields_preserve_typed_transforms_diff_and_xlsx() -> None:
    import io
    from uuid import uuid4

    import openpyxl

    from faramir.connectors.static_html import parser as static_parser_mod
    from faramir.domain.compile import (
        CompiledDataset,
        CompileFormat,
        CompileRecipe,
        resolve_compile_columns,
    )
    from faramir.infrastructure.exports.xlsx_writer import render_compiled_xlsx_bytes
    from faramir.pipeline.differ import ChangeDiffer
    from faramir.pipeline.normalizer import MentionNormalizer

    spec = SelectorConfig.model_validate(
        {
            "version": "1.0.0",
            "connector_type": "static_html",
            "tier": 2,
            "engine": "parsel_html",
            "item_selector": "css:article.product",
            "fields": {
                "external_id": {"expr": ["xpath:./@data-id"]},
                "canonical_url": {
                    "expr": ["css:a::attr(href)"],
                    "transform": "resolve_relative_url",
                },
                "title": {"expr": ["css:h2::text"], "transform": "strip"},
                "body": {"expr": ["css:p.desc::text"], "transform": "strip"},
            },
            "extra_fields": {
                "delta": {"expr": ["css:span.delta::text"], "transform": "to_float"},
                "formula_note": {"expr": ["css:span.note::text"], "transform": "strip"},
                "nan_num": {"expr": ["css:span.nan::text"], "transform": "to_float"},
                "inf_num": {"expr": ["css:span.inf::text"], "transform": "to_float"},
                "updated_at": {
                    "expr": ["css:time.upd::attr(datetime)"],
                    "transform": "parse_iso_or_fuzzy_utc",
                },
                "code": {"expr": ["css:span.code::text"], "transform": "to_float"},
            },
        }
    )

    # `delta`, `formula_note`, `nan_num`, `inf_num`, `updated_at` are UNDECLARED;
    # `code` is EXPLICITLY declared as STRING so schema coercion must win over `to_float`.
    source = SourceConfig(
        source_id="typed-shop",
        connector_type=ConnectorType.STATIC_HTML,
        base_url="https://shop.example.com/catalog",
        preset=ExtractionPreset.PRODUCT,
        fields=(ExtractionFieldSpec(name="code", field_type=ExtractionFieldType.STRING),),
    )

    html_v1 = (
        '<article class="product" data-id="p-1">'
        '<a href="/p-1"><h2>Widget</h2></a>'
        '<p class="desc">Body</p>'
        '<span class="delta">-15.5</span>'
        '<span class="note">-2+3</span>'
        '<span class="nan">NaN</span>'
        '<span class="inf">inf</span>'
        '<time class="upd" datetime="2026-12-20T12:00:00Z">Dec 20</time>'
        '<span class="code">42.5</span>'
        "</article>"
    )
    html_v2 = html_v1.replace("-15.5", "-31.0")

    parser = StaticHtmlParser()
    raw_v1 = list(parser.parse(_doc(source.base_url, html_v1), source, spec))
    raw_v2 = list(parser.parse(_doc(source.base_url, html_v2), source, spec))
    assert len(raw_v1) == 1
    ef1 = raw_v1[0].extra_fields

    # 1. Undeclared to_float stays native float; date transform becomes ISO-8601 UTC string.
    assert isinstance(ef1["delta"], float) and ef1["delta"] == -15.5
    assert ef1["updated_at"] == "2026-12-20T12:00:00+00:00"
    # 2. Raw string "-2+3" stays str.
    assert ef1["formula_note"] == "-2+3"
    # 3. Non-finite floats ("NaN" / "inf") coerce safely to None.
    assert ef1["nan_num"] is None
    assert ef1["inf_num"] is None
    # 4. Explicit STRING schema spec wins over to_float transform.
    assert isinstance(ef1["code"], str) and ef1["code"] == "42.5"

    # Also verify non-finite float returned directly by a transform safely coerces to None.
    assert static_parser_mod._coerce_undeclared_extra_value(float("nan")) is None
    assert static_parser_mod._coerce_undeclared_extra_value(float("inf")) is None
    assert static_parser_mod._coerce_undeclared_extra_value(True) is True

    # Verify ChangeDiffer computes accurate delta_pct on undeclared numeric extra_fields.delta.
    normalizer = MentionNormalizer()
    m1 = normalizer.normalize(raw_v1, source).mentions[0]
    m2 = normalizer.normalize(raw_v2, source).mentions[0]
    events, summary = ChangeDiffer().diff_batch(
        source=source,
        incoming=[m2],
        existing_by_id={m1.external_id: m1},
        prior_source_mention_count=1,
        run_id=uuid4(),
        detected_at=_FIXED_NOW,
    )
    assert summary.changed == 1
    delta_ev = next(ev for ev in events if ev.field_name == "extra_fields.delta")
    assert delta_ev.old_value == "-15.5"
    assert delta_ev.new_value == "-31.0"
    assert delta_ev.delta_pct == pytest.approx(-100.0)

    # Verify render_compiled_xlsx_bytes writes native float -15.5 while escaping "-2+3".
    cols = resolve_compile_columns(["title", "extra.delta", "extra.formula_note", "extra.code"])
    dataset = CompiledDataset(
        rows=(
            {
                "title": m1.title,
                "delta": m1.extra_fields["delta"],
                "formula_note": m1.extra_fields["formula_note"],
                "code": m1.extra_fields["code"],
            },
        ),
        columns=cols,
        sources_included=(source.source_id,),
        duplicates_removed=0,
        total_matched=1,
        mentions=(m1,),
    )
    xlsx_bytes = render_compiled_xlsx_bytes(
        dataset, CompileRecipe(name="typed-test", format=CompileFormat.XLSX)
    )
    wb = openpyxl.load_workbook(io.BytesIO(xlsx_bytes))
    ws = wb.active
    assert ws is not None
    assert isinstance(ws.cell(row=2, column=2).value, float)
    assert ws.cell(row=2, column=2).value == -15.5
    assert ws.cell(row=2, column=3).value == "'-2+3"
    assert ws.cell(row=2, column=4).value == "42.5"

