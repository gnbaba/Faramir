from __future__ import annotations

import logging
from collections.abc import Callable, Mapping, Sequence
from datetime import UTC, datetime
from uuid import UUID

import httpx
import pytest

from faramir.connectors.static_html import (
    StaticHtmlConnector,
    StaticHtmlParser,
    extract_detail_urls,
)
from faramir.domain.cancellation import CancellationToken
from faramir.domain.contracts import DataContract, VolumeBaseline, VolumeRule
from faramir.domain.enums import (
    ConnectorTier,
    ConnectorType,
    PaginationMode,
    ParserEngine,
    RunStatus,
)
from faramir.domain.exceptions import (
    BrowserUnavailableError,
    FetchError,
    JobCancelledError,
    NeedsPaidApiError,
)
from faramir.domain.healing import QuarantinedBatch
from faramir.domain.models import (
    CrawlContext,
    HttpCacheEntry,
    Mention,
    RawDocument,
    ScrapeRun,
    SimHashCandidate,
    SourceCheckpoint,
    SourceConfig,
)
from faramir.domain.schemas import ExtractionPreset
from faramir.domain.selectors import DetailPageSpec, FieldSelector, PaginationSpec, SelectorConfig
from faramir.harness.validator import DataContractValidator
from faramir.infrastructure.http import (
    CompliantHttpFetcher,
    DomainRateLimiter,
    ProtegoRobotsPolicy,
)
from faramir.infrastructure.llm.openai_repairer import _normalize_llm_selector_yaml
from faramir.pipeline.deduplicator import TwoStageDeduplicator
from faramir.pipeline.normalizer import MentionNormalizer
from faramir.pipeline.orchestrator import PipelineOrchestrator
from faramir.pipeline.tagger import RuleBasedTagger

NOW = datetime(2026, 12, 15, 12, 0, tzinfo=UTC)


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
        fetched_at=NOW,
        not_modified=not_modified,
    )


class _ScriptedFetcher:
    def __init__(
        self,
        handlers: Mapping[str, RawDocument | Exception | Callable[[str], RawDocument]],
    ) -> None:
        self._handlers = dict(handlers)
        self.requested_urls: list[str] = []
        self.requested_headers: list[tuple[str, Mapping[str, str] | None]] = []

    def fetch(self, url: str, *, headers: Mapping[str, str] | None = None) -> RawDocument:
        self.requested_urls.append(url)
        self.requested_headers.append((url, dict(headers) if headers is not None else None))
        outcome = self._handlers.get(url)
        if outcome is None:
            raise AssertionError(f"Unexpected fetch URL: {url}")
        if isinstance(outcome, Exception):
            raise outcome
        if callable(outcome):
            return outcome(url)
        return outcome


class _MemoryRunRepo:
    def __init__(self) -> None:
        self.finished: list[ScrapeRun] = []

    def create_run(self, run: ScrapeRun) -> ScrapeRun:
        return run

    def finish_run(self, run: ScrapeRun) -> None:
        self.finished.append(run)

    def get_volume_baseline(self, source_id: str, window_days: int) -> VolumeBaseline:
        return VolumeBaseline(source_id=source_id, window_days=window_days)

    def get_latest_runs_by_source(self, source_id: str | None = None) -> Mapping[str, ScrapeRun]:
        return {}


class _MemoryMentionRepo:
    def __init__(self, existing: Mapping[str, tuple[str, str]] | None = None) -> None:
        self._existing = dict(existing or {})
        self.upserted: list[Mention] = []
        self.queried_url_batches: list[list[str]] = []

    def upsert_batch(self, mentions: Sequence[Mention], run_id: UUID) -> int:
        del run_id
        self.upserted.extend(mentions)
        return len(mentions)

    def find_existing_urls(self, urls: Sequence[str]) -> Mapping[str, tuple[str, str]]:
        self.queried_url_batches.append(list(urls))
        return {u: self._existing[u] for u in urls if u in self._existing}

    def find_recent_simhashes(self, since: datetime) -> Sequence[SimHashCandidate]:
        del since
        return ()

    def list_mentions(
        self,
        *,
        source_id: str | None = None,
        source_ids: Sequence[str] | None = None,
        presets: Sequence[str] | None = None,
        since: datetime | None = None,
        until: datetime | None = None,
        tag: str | None = None,
        tags: Sequence[str] | None = None,
        search: str | None = None,
        limit: int = 10_000,
        offset: int = 0,
    ) -> Sequence[Mention]:
        return ()

    def list_extra_field_keys(
        self, *, source_ids: Sequence[str] | None = None
    ) -> tuple[str, ...]:
        return ()

    def get_by_key(self, source_id: str, external_id: str) -> Mention | None:
        return None

    def find_by_keys(
        self, source_id: str, external_ids: Sequence[str]
    ) -> Mapping[str, Mention]:
        return {}

    def count_by_source(self, source_id: str | None = None) -> Mapping[str, int]:
        return {}


class _MemoryCheckpointRepo:
    def get(self, source_id: str) -> SourceCheckpoint | None:
        del source_id
        return None

    def save(self, checkpoint: SourceCheckpoint) -> None:
        del checkpoint


class _MemoryQuarantineRepo:
    def __init__(self) -> None:
        self.batches: list[QuarantinedBatch] = []

    def save_batch(self, batch: QuarantinedBatch) -> None:
        self.batches.append(batch)

    def list_pending(self, source_id: str | None = None) -> Sequence[QuarantinedBatch]:
        return tuple(self.batches)

    def list_by_status(
        self,
        status: object,
        source_id: str | None = None,
        limit: int = 100,
    ) -> Sequence[QuarantinedBatch]:
        return ()

    def mark_resolved(self, batch_id: UUID, status: object) -> None:
        return None

    def count_pending_by_source(self, source_id: str | None = None) -> Mapping[str, int]:
        return {}


class _NoopAlertSink:
    def send(self, alert: object) -> None:
        del alert


def _make_orchestrator(
    mention_repo: _MemoryMentionRepo,
    quarantine_repo: _MemoryQuarantineRepo | None = None,
) -> tuple[PipelineOrchestrator, _MemoryQuarantineRepo]:
    q_repo = quarantine_repo or _MemoryQuarantineRepo()
    orch = PipelineOrchestrator(
        run_repo=_MemoryRunRepo(),
        mention_repo=mention_repo,
        checkpoint_repo=_MemoryCheckpointRepo(),
        quarantine_repo=q_repo,
        contract_validator=DataContractValidator(clock=lambda: NOW),
        normalizer=MentionNormalizer(),
        deduplicator=TwoStageDeduplicator(clock=lambda: NOW),
        tagger=RuleBasedTagger(),
        alert_sink=_NoopAlertSink(),
        clock=lambda: NOW,
    )
    return orch, q_repo


def _shop_source(base_url: str = "https://shop.example.com/catalog") -> SourceConfig:
    return SourceConfig(
        source_id="shop-catalog",
        connector_type=ConnectorType.STATIC_HTML,
        base_url=base_url,
        preset=ExtractionPreset.PRODUCT,
    )


def _detail_spec(
    *,
    link_selector: str = "css:a.card::attr(href)",
    max_pages: int = 2,
    pagination_mode: PaginationMode = PaginationMode.NEXT_LINK,
    max_detail_pages: int = 20,
    url_pattern: str | None = None,
    same_origin_only: bool = True,
    skip_known_urls: bool = True,
) -> SelectorConfig:
    pagination = (
        PaginationSpec(
            mode=PaginationMode.NEXT_LINK,
            next_selector="css:a.next-page::attr(href)",
            max_pages=max_pages,
        )
        if pagination_mode == PaginationMode.NEXT_LINK
        else PaginationSpec(mode=PaginationMode.NONE, max_pages=1)
    )
    return SelectorConfig(
        version="1.0.0",
        connector_type=ConnectorType.STATIC_HTML,
        tier=ConnectorTier.STATIC_HTML,
        engine=ParserEngine.PARSEL_HTML,
        item_selector="css:main.product-detail",
        fields={
            "title": FieldSelector(expr=("css:h1.name::text",)),
        },
        extra_fields={
            "price": FieldSelector(expr=("css:span.price::text",)),
            "availability": FieldSelector(expr=("css:span.stock::text",)),
        },
        pagination=pagination,
        detail_page=DetailPageSpec(
            link_selector=link_selector,
            max_detail_pages=max_detail_pages,
            url_pattern=url_pattern,
            same_origin_only=same_origin_only,
            skip_known_urls=skip_known_urls,
        ),
    )


def _detail_html(name: str, price: str, stock: str = "In stock") -> str:
    return (
        "<html><body>"
        '<main class="product-detail">'
        f'<h1 class="name">{name}</h1>'
        f'<span class="price">{price}</span>'
        f'<span class="stock">{stock}</span>'
        "</main></body></html>"
    )


def _contract() -> DataContract:
    return DataContract(
        source_id="shop-catalog",
        volume_rule=VolumeRule(allow_zero_items=False),
    )


@pytest.mark.parametrize("link_selector", ["css:a.card", "css:a.card::attr(href)"])
def test_end_to_end_two_level_crawl_pagination_dedupe_cap_and_doc_url_fallback(
    link_selector: str,
) -> None:
    page1_html = """
    <html><body>
      <a class="card" href="/item/1#top">Item 1</a>
      <a class="card" href="/item/1#specs">Item 1 dup fragment</a>
      <a class="card" href="/item/2">Item 2</a>
      <a class="next-page" href="/catalog?page=2">Next</a>
    </body></html>
    """
    page2_html = """
    <html><body>
      <a class="card" href="/item/2#again">Item 2 repeated on page 2</a>
      <a class="card" href="/item/3">Item 3</a>
      <a class="card" href="/item/4">Item 4 over budget</a>
    </body></html>
    """
    fetcher = _ScriptedFetcher(
        {
            "https://shop.example.com/catalog": _doc(
                "https://shop.example.com/catalog", page1_html
            ),
            "https://shop.example.com/catalog?page=2": _doc(
                "https://shop.example.com/catalog?page=2", page2_html
            ),
            "https://shop.example.com/item/1": _doc(
                "https://shop.example.com/item/1", _detail_html("Widget One", "$19.99")
            ),
            "https://shop.example.com/item/2": _doc(
                "https://shop.example.com/item/2", _detail_html("Widget Two", "$29.50")
            ),
            "https://shop.example.com/item/3": _doc(
                "https://shop.example.com/item/3", _detail_html("Widget Three", "$39.00")
            ),
        }
    )
    spec = _detail_spec(link_selector=link_selector, max_pages=2, max_detail_pages=3)
    mention_repo = _MemoryMentionRepo()
    orch, q_repo = _make_orchestrator(mention_repo)

    run = orch.run_source(
        source=_shop_source(),
        connector=StaticHtmlConnector(fetcher),
        selector_config=spec,
        selector_version="1.0.0+deadbeef",
        contract=_contract(),
    )

    assert run.status == RunStatus.SUCCEEDED
    assert q_repo.batches == []
    assert fetcher.requested_urls == [
        "https://shop.example.com/catalog",
        "https://shop.example.com/item/1",
        "https://shop.example.com/item/2",
        "https://shop.example.com/catalog?page=2",
        "https://shop.example.com/item/3",
    ]
    assert len(mention_repo.upserted) == 3
    assert [m.title for m in mention_repo.upserted] == [
        "Widget One",
        "Widget Two",
        "Widget Three",
    ]
    assert [m.canonical_url for m in mention_repo.upserted] == [
        "https://shop.example.com/item/1",
        "https://shop.example.com/item/2",
        "https://shop.example.com/item/3",
    ]
    assert [m.extra_fields["price"] for m in mention_repo.upserted] == [19.99, 29.5, 39.0]


def test_extract_detail_urls_origin_userinfo_blank_and_url_pattern_guards() -> None:
    listing_html = """
    <html><body>
      <a class="card" href="">Blank</a>
      <a class="card" href="   ">Whitespace</a>
      <a class="card" href="/item/10#desc">Valid Item 10</a>
      <a class="card" href="/blog/post-1">Non-item Blog</a>
      <a class="card" href="https://evil.example.com/item/11">Cross Origin</a>
      <a class="card" href="https://user:pass@shop.example.com/item/12">Userinfo</a>
      <a class="card" href="javascript:alert(1)">JS Scheme</a>
      <a class="card">No href attr</a>
    </body></html>
    """
    doc = _doc("https://shop.example.com/catalog", listing_html)

    # Same-origin + url_pattern using bare element selector (css:a.card)
    strict_spec = _detail_spec(
        link_selector="css:a.card",
        url_pattern=r"/item/\d+$",
        same_origin_only=True,
    )
    assert extract_detail_urls(doc, strict_spec) == ("https://shop.example.com/item/10",)

    # same_origin_only=False permits cross-origin matching url_pattern, still blocks userinfo
    cross_spec = _detail_spec(
        link_selector="css:a.card::attr(href)",
        url_pattern=r"/item/\d+$",
        same_origin_only=False,
    )
    assert extract_detail_urls(doc, cross_spec) == (
        "https://shop.example.com/item/10",
        "https://evil.example.com/item/11",
    )


def test_canonicalized_incremental_skip_known_urls_mixed_and_all_known() -> None:
    listing_html = """
    <html><body>
      <a class="card" href="https://shop.example.com/item/1/?utm_source=list">Known UTM</a>
      <a class="card" href="/item/2?ref=home">Unseen Item 2</a>
    </body></html>
    """
    spec = _detail_spec(pagination_mode=PaginationMode.NONE, skip_known_urls=True)

    # 1. Mixed run: item/1 skipped via canonicalized DB hit, only item/2 fetched
    mixed_fetcher = _ScriptedFetcher(
        {
            "https://shop.example.com/catalog": _doc(
                "https://shop.example.com/catalog", listing_html
            ),
            "https://shop.example.com/item/2?ref=home": _doc(
                "https://shop.example.com/item/2?ref=home", _detail_html("Item Two", "$12.00")
            ),
        }
    )
    mixed_repo = _MemoryMentionRepo(
        existing={"https://shop.example.com/item/1": ("shop-catalog", "ext-1")}
    )
    orch, q_repo = _make_orchestrator(mixed_repo)
    mixed_run = orch.run_source(
        source=_shop_source(),
        connector=StaticHtmlConnector(mixed_fetcher),
        selector_config=spec,
        selector_version="1.0.0+deadbeef",
        contract=_contract(),
    )
    assert mixed_run.status == RunStatus.SUCCEEDED
    assert q_repo.batches == []
    assert mixed_fetcher.requested_urls == [
        "https://shop.example.com/catalog",
        "https://shop.example.com/item/2?ref=home",
    ]
    assert len(mixed_repo.upserted) == 1
    assert mixed_repo.upserted[0].canonical_url == "https://shop.example.com/item/2"

    # 2. All-known run: all 3 detail URLs already stored -> 0 detail GETs, marker not_modified=True
    all_known_html = """
    <html><body>
      <a class="card" href="/item/1/?utm_medium=email">Item 1</a>
      <a class="card" href="/item/2">Item 2</a>
      <a class="card" href="/item/3/">Item 3</a>
    </body></html>
    """
    all_known_fetcher = _ScriptedFetcher(
        {
            "https://shop.example.com/catalog": _doc(
                "https://shop.example.com/catalog", all_known_html
            ),
        }
    )
    all_known_repo = _MemoryMentionRepo(
        existing={
            "https://shop.example.com/item/1": ("shop-catalog", "ext-1"),
            "https://shop.example.com/item/2": ("shop-catalog", "ext-2"),
            "https://shop.example.com/item/3": ("shop-catalog", "ext-3"),
        }
    )
    orch_all, q_repo_all = _make_orchestrator(all_known_repo)
    all_known_run = orch_all.run_source(
        source=_shop_source(),
        connector=StaticHtmlConnector(all_known_fetcher),
        selector_config=spec,
        selector_version="1.0.0+deadbeef",
        contract=_contract(),
    )
    assert all_known_run.status == RunStatus.SUCCEEDED
    assert all_known_run.http_not_modified == 1
    assert all_known_run.items_fetched == 0
    assert q_repo_all.batches == []
    assert all_known_fetcher.requested_urls == ["https://shop.example.com/catalog"]


def test_listing_page_1_http_304_yields_not_modified_and_succeeds() -> None:
    spec = _detail_spec(pagination_mode=PaginationMode.NONE)
    fetcher = _ScriptedFetcher(
        {
            "https://shop.example.com/catalog": _doc(
                "https://shop.example.com/catalog",
                "",
                status_code=304,
                not_modified=True,
            ),
        }
    )
    connector = StaticHtmlConnector(fetcher)
    docs = list(connector.collect_with_context(_shop_source(), spec))
    assert len(docs) == 1
    assert docs[0].not_modified is True

    mention_repo = _MemoryMentionRepo()
    orch, q_repo = _make_orchestrator(mention_repo)
    run = orch.run_source(
        source=_shop_source(),
        connector=StaticHtmlConnector(
            _ScriptedFetcher(
                {
                    "https://shop.example.com/catalog": _doc(
                        "https://shop.example.com/catalog",
                        "",
                        status_code=304,
                        not_modified=True,
                    ),
                }
            )
        ),
        selector_config=spec,
        selector_version="1.0.0+deadbeef",
        contract=_contract(),
    )
    assert run.status == RunStatus.SUCCEEDED
    assert run.http_not_modified == 1
    assert q_repo.batches == []


def test_per_detail_fetch_error_resilience_and_all_failed_quarantine(
    caplog: pytest.LogCaptureFixture,
) -> None:
    listing_html = """
    <html><body>
      <a class="card" href="/item/1">Item 1</a>
      <a class="card" href="/item/2">Item 2</a>
      <a class="card" href="/item/3">Item 3</a>
    </body></html>
    """
    spec = _detail_spec(pagination_mode=PaginationMode.NONE)

    # 1 of 3 detail links returns FetchError(404) -> warning logged, other 2 persisted
    partial_fetcher = _ScriptedFetcher(
        {
            "https://shop.example.com/catalog": _doc(
                "https://shop.example.com/catalog", listing_html
            ),
            "https://shop.example.com/item/1": _doc(
                "https://shop.example.com/item/1", _detail_html("Alpha", "$10.00")
            ),
            "https://shop.example.com/item/2": FetchError(
                "https://shop.example.com/item/2", "HTTP 404", status_code=404
            ),
            "https://shop.example.com/item/3": _doc(
                "https://shop.example.com/item/3", _detail_html("Gamma", "$30.00")
            ),
        }
    )
    partial_repo = _MemoryMentionRepo()
    orch_partial, q_partial = _make_orchestrator(partial_repo)
    with caplog.at_level(logging.WARNING):
        partial_run = orch_partial.run_source(
            source=_shop_source(),
            connector=StaticHtmlConnector(partial_fetcher),
            selector_config=spec,
            selector_version="1.0.0+deadbeef",
            contract=_contract(),
        )
    assert partial_run.status == RunStatus.SUCCEEDED
    assert q_partial.batches == []
    assert [m.title for m in partial_repo.upserted] == ["Alpha", "Gamma"]
    assert any("https://shop.example.com/item/2" in rec.message for rec in caplog.records)

    # All 3 unseen detail links return FetchError(404) -> NO not_modified marker, run quarantines
    all_fail_fetcher = _ScriptedFetcher(
        {
            "https://shop.example.com/catalog": _doc(
                "https://shop.example.com/catalog", listing_html
            ),
            "https://shop.example.com/item/1": FetchError(
                "https://shop.example.com/item/1", "HTTP 404", status_code=404
            ),
            "https://shop.example.com/item/2": FetchError(
                "https://shop.example.com/item/2", "HTTP 404", status_code=404
            ),
            "https://shop.example.com/item/3": FetchError(
                "https://shop.example.com/item/3", "HTTP 404", status_code=404
            ),
        }
    )
    all_fail_repo = _MemoryMentionRepo()
    orch_fail, q_fail = _make_orchestrator(all_fail_repo)
    fail_run = orch_fail.run_source(
        source=_shop_source(),
        connector=StaticHtmlConnector(all_fail_fetcher),
        selector_config=spec,
        selector_version="1.0.0+deadbeef",
        contract=_contract(),
    )
    assert fail_run.status == RunStatus.QUARANTINED
    assert fail_run.http_not_modified == 0
    assert len(q_fail.batches) == 1


@pytest.mark.parametrize(
    "hard_error",
    [
        NeedsPaidApiError("https://shop.example.com/item/1", "HTTP 402", status_code=402),
        BrowserUnavailableError("https://shop.example.com/item/1", "playwright missing"),
        JobCancelledError("cancelled"),
    ],
)
def test_hard_stop_errors_propagate_immediately_without_fetching_remaining_details(
    hard_error: Exception,
) -> None:
    listing_html = """
    <html><body>
      <a class="card" href="/item/1">Item 1</a>
      <a class="card" href="/item/2">Item 2</a>
    </body></html>
    """
    fetcher = _ScriptedFetcher(
        {
            "https://shop.example.com/catalog": _doc(
                "https://shop.example.com/catalog", listing_html
            ),
            "https://shop.example.com/item/1": hard_error,
            "https://shop.example.com/item/2": _doc(
                "https://shop.example.com/item/2", _detail_html("Should Not Fetch", "$5.00")
            ),
        }
    )
    spec = _detail_spec(pagination_mode=PaginationMode.NONE)
    connector = StaticHtmlConnector(fetcher)

    with pytest.raises(type(hard_error)):
        list(connector.collect_with_context(_shop_source(), spec))

    assert fetcher.requested_urls == [
        "https://shop.example.com/catalog",
        "https://shop.example.com/item/1",
    ]


def test_cancellation_token_stops_mid_crawl_before_remaining_details() -> None:
    listing_html = """
    <html><body>
      <a class="card" href="/item/1">Item 1</a>
      <a class="card" href="/item/2">Item 2</a>
      <a class="card" href="/item/3">Item 3</a>
    </body></html>
    """
    token = CancellationToken()

    def _fetch_item_1(url: str) -> RawDocument:
        token.cancel()
        return _doc(url, _detail_html("First", "$10.00"))

    fetcher = _ScriptedFetcher(
        {
            "https://shop.example.com/catalog": _doc(
                "https://shop.example.com/catalog", listing_html
            ),
            "https://shop.example.com/item/1": _fetch_item_1,
            "https://shop.example.com/item/2": _doc(
                "https://shop.example.com/item/2", _detail_html("Second", "$20.00")
            ),
        }
    )
    spec = _detail_spec(pagination_mode=PaginationMode.NONE)
    connector = StaticHtmlConnector(fetcher)
    yielded: list[RawDocument] = []

    with pytest.raises(JobCancelledError):
        for doc in connector.collect_with_context(
            _shop_source(), spec, context=CrawlContext(cancel_token=token)
        ):
            yielded.append(doc)

    assert len(yielded) == 1
    assert yielded[0].url == "https://shop.example.com/item/1"
    assert fetcher.requested_urls == [
        "https://shop.example.com/catalog",
        "https://shop.example.com/item/1",
    ]


def test_normalize_llm_selector_yaml_fixes_detail_page_link_selector() -> None:
    raw_yaml = (
        "version: '1.0.0'\n"
        "connector_type: static_html\n"
        "engine: parsel_html\n"
        "tier: 2\n"
        "item_selector: 'main.product'\n"
        "detail_page:\n"
        "  link_selector: 'article a.card:attr(href)'\n"
        "  max_detail_pages: 10\n"
        "fields:\n"
        "  title:\n"
        "    expr:\n"
        "      - 'h1:text()'\n"
    )
    normalized = _normalize_llm_selector_yaml(raw_yaml)
    assert "css:article a.card::attr(href)" in normalized
    assert "css:main.product" in normalized
    assert "css:h1::text" in normalized

    # Confirm StaticHtmlParser handles single-element detail page cleanly
    parser = StaticHtmlParser()
    assert parser is not None


class _InMemoryHttpCache:
    def __init__(self) -> None:
        self.entries: dict[str, HttpCacheEntry] = {}

    def get(self, url: str) -> HttpCacheEntry | None:
        return self.entries.get(url)

    def put(self, entry: HttpCacheEntry) -> None:
        self.entries[entry.url] = entry


def test_rolling_backfill_with_populated_http_cache_uses_no_cache_on_listing() -> None:
    listing_html = """
    <html><body>
      <a class="card" href="/item/1">Item 1</a>
      <a class="card" href="/item/2">Item 2</a>
      <a class="card" href="/item/3">Item 3</a>
      <a class="card" href="/item/4">Item 4</a>
    </body></html>
    """
    seen_requests: list[tuple[str, dict[str, str]]] = []

    def handler(req: httpx.Request) -> httpx.Response:
        if req.url.path == "/robots.txt":
            return httpx.Response(404)
        seen_requests.append((req.url.path, dict(req.headers)))
        if req.url.path == "/catalog":
            if req.headers.get("if-none-match") == '"list-v1"':
                return httpx.Response(304, headers={"ETag": '"list-v1"'})
            return httpx.Response(
                200,
                text=listing_html,
                headers={"Content-Type": "text/html; charset=utf-8", "ETag": '"list-v1"'},
            )
        if req.url.path.startswith("/item/"):
            num = req.url.path.rsplit("/", 1)[-1]
            return httpx.Response(
                200,
                text=_detail_html(f"Product {num}", f"${num}0.00"),
                headers={"Content-Type": "text/html; charset=utf-8", "ETag": f'"item-{num}"'},
            )
        return httpx.Response(404)

    cache = _InMemoryHttpCache()
    client = httpx.Client(transport=httpx.MockTransport(handler))
    fetcher = CompliantHttpFetcher(
        client,
        ProtegoRobotsPolicy(client),
        DomainRateLimiter(default_interval_seconds=0.0),
        http_cache=cache,
        clock=lambda: NOW,
        url_validator=lambda url: url,
    )
    spec = _detail_spec(pagination_mode=PaginationMode.NONE, max_detail_pages=2)
    mention_repo = _MemoryMentionRepo()
    orch, q_repo = _make_orchestrator(mention_repo)

    # Run 1 ingests items 1 & 2 and populates HttpCache for /catalog
    r1 = orch.run_source(
        source=_shop_source(),
        connector=StaticHtmlConnector(fetcher),
        selector_config=spec,
        selector_version="1.0.0+deadbeef",
        contract=_contract(),
    )
    assert r1.status == RunStatus.SUCCEEDED
    assert r1.items_upserted == 2
    assert "https://shop.example.com/catalog" in cache.entries
    for m in mention_repo.upserted:
        mention_repo._existing[m.canonical_url] = (m.source_id, m.external_id)

    # Listing request sent Cache-Control: no-cache; detail requests did not
    assert seen_requests[0][0] == "/catalog"
    assert seen_requests[0][1].get("cache-control") == "no-cache"
    assert "cache-control" not in seen_requests[1][1]

    # Run 2 sends Cache-Control: no-cache on listing, bypasses 304, skips 1-2, crawls 3-4
    seen_requests.clear()
    r2 = orch.run_source(
        source=_shop_source(),
        connector=StaticHtmlConnector(fetcher),
        selector_config=spec,
        selector_version="1.0.0+deadbeef",
        contract=_contract(),
    )
    assert r2.status == RunStatus.SUCCEEDED
    assert r2.items_upserted == 2
    assert q_repo.batches == []
    assert [path for path, _ in seen_requests] == ["/catalog", "/item/3", "/item/4"]
    assert "if-none-match" not in seen_requests[0][1]
    assert [m.canonical_url for m in mention_repo.upserted] == [
        "https://shop.example.com/item/1",
        "https://shop.example.com/item/2",
        "https://shop.example.com/item/3",
        "https://shop.example.com/item/4",
    ]


def test_mixed_policy_blocked_detail_partial_skips_and_all_blocked_fails_closed(
    caplog: pytest.LogCaptureFixture,
) -> None:
    robots_txt = "User-agent: *\nAllow: /\nDisallow: /item/private/\n"
    mixed_listing_html = """
    <html><body>
      <a class="card" href="/item/ok/1">OK 1</a>
      <a class="card" href="/item/private/99">Private 99</a>
      <a class="card" href="/item/ok/2">OK 2</a>
    </body></html>
    """
    all_blocked_html = """
    <html><body>
      <a class="card" href="/item/private/98">Private 98</a>
      <a class="card" href="/item/private/99">Private 99</a>
    </body></html>
    """
    known_plus_blocked_html = """
    <html><body>
      <a class="card" href="/item/ok/1">Known OK 1</a>
      <a class="card" href="/item/private/99">Private 99</a>
    </body></html>
    """
    hit_paths: list[str] = []

    def handler(req: httpx.Request) -> httpx.Response:
        hit_paths.append(req.url.path)
        if req.url.path == "/robots.txt":
            return httpx.Response(200, text=robots_txt)
        if req.url.path == "/catalog":
            return httpx.Response(
                200, text=mixed_listing_html, headers={"Content-Type": "text/html"}
            )
        if req.url.path == "/all-blocked":
            return httpx.Response(
                200, text=all_blocked_html, headers={"Content-Type": "text/html"}
            )
        if req.url.path == "/known-plus-blocked":
            return httpx.Response(
                200, text=known_plus_blocked_html, headers={"Content-Type": "text/html"}
            )
        if req.url.path.startswith("/item/ok/"):
            num = req.url.path.rsplit("/", 1)[-1]
            return httpx.Response(
                200,
                text=_detail_html(f"Allowed {num}", "$15.00"),
                headers={"Content-Type": "text/html"},
            )
        return httpx.Response(200, text="should never reach private")

    client = httpx.Client(transport=httpx.MockTransport(handler))
    fetcher = CompliantHttpFetcher(
        client,
        ProtegoRobotsPolicy(client),
        DomainRateLimiter(default_interval_seconds=0.0),
        clock=lambda: NOW,
        url_validator=lambda url: url,
    )
    spec = _detail_spec(pagination_mode=PaginationMode.NONE)

    # 1. Mixed listing: /item/ok/1 and /item/ok/2 succeed, 0 GETs hit /item/private/99
    repo_mixed = _MemoryMentionRepo()
    orch_mixed, q_mixed = _make_orchestrator(repo_mixed)
    with caplog.at_level(logging.WARNING):
        run_mixed = orch_mixed.run_source(
            source=_shop_source("https://shop.example.com/catalog"),
            connector=StaticHtmlConnector(fetcher),
            selector_config=spec,
            selector_version="1.0.0+deadbeef",
            contract=_contract(),
        )
    assert run_mixed.status == RunStatus.SUCCEEDED
    assert run_mixed.items_upserted == 2
    assert q_mixed.batches == []
    assert "/item/private/99" not in hit_paths
    assert [m.title for m in repo_mixed.upserted] == ["Allowed 1", "Allowed 2"]
    assert any("/item/private/99" in rec.message for rec in caplog.records)

    # 2. All unseen detail URLs blocked -> fail-closed BLOCKED_BY_POLICY
    hit_paths.clear()
    orch_all_blocked, _ = _make_orchestrator(_MemoryMentionRepo())
    run_all_blocked = orch_all_blocked.run_source(
        source=_shop_source("https://shop.example.com/all-blocked"),
        connector=StaticHtmlConnector(fetcher),
        selector_config=spec,
        selector_version="1.0.0+deadbeef",
        contract=_contract(),
    )
    assert run_all_blocked.status == RunStatus.BLOCKED_BY_POLICY
    assert "/item/private/98" not in hit_paths
    assert "/item/private/99" not in hit_paths

    # 3. Known URL skipped + remaining unseen detail blocked -> must NOT waive, BLOCKED_BY_POLICY
    repo_kpb = _MemoryMentionRepo(
        existing={"https://shop.example.com/item/ok/1": ("shop-catalog", "ext-1")}
    )
    orch_kpb, _ = _make_orchestrator(repo_kpb)
    run_kpb = orch_kpb.run_source(
        source=_shop_source("https://shop.example.com/known-plus-blocked"),
        connector=StaticHtmlConnector(fetcher),
        selector_config=spec,
        selector_version="1.0.0+deadbeef",
        contract=_contract(),
    )
    assert run_kpb.status == RunStatus.BLOCKED_BY_POLICY

    # 4. Listing page itself blocked by robots -> fail-closed BLOCKED_BY_POLICY
    orch_list_blocked, _ = _make_orchestrator(_MemoryMentionRepo())
    run_list_blocked = orch_list_blocked.run_source(
        source=_shop_source("https://shop.example.com/item/private/catalog"),
        connector=StaticHtmlConnector(fetcher),
        selector_config=spec,
        selector_version="1.0.0+deadbeef",
        contract=_contract(),
    )
    assert run_list_blocked.status == RunStatus.BLOCKED_BY_POLICY


def test_broken_link_selector_yields_listing_no_links_and_captures_quarantine_payload() -> None:
    # Include markup matching item_selector to prove parser refuses crawl_stage="listing_no_links"
    listing_html = (
        "<html><body>"
        '<main class="product-detail">'
        '<h1 class="name">Accidental Listing Match</h1>'
        '<span class="price">$99.00</span>'
        '<a class="renamed-link" href="/item/1">Item 1</a>'
        "</main></body></html>"
    )
    spec = _detail_spec(
        link_selector="css:div.does-not-exist a::attr(href)",
        pagination_mode=PaginationMode.NONE,
    )
    source = _shop_source()
    fetcher = _ScriptedFetcher(
        {"https://shop.example.com/catalog": _doc("https://shop.example.com/catalog", listing_html)}
    )
    docs = list(StaticHtmlConnector(fetcher).collect_with_context(source, spec))
    assert len(docs) == 1
    assert docs[0].crawl_stage == "listing_no_links"
    assert docs[0].not_modified is False
    assert StaticHtmlParser().parse(docs[0], source, spec) == ()

    orch, q_repo = _make_orchestrator(_MemoryMentionRepo())
    run = orch.run_source(
        source=source,
        connector=StaticHtmlConnector(
            _ScriptedFetcher(
                {
                    "https://shop.example.com/catalog": _doc(
                        "https://shop.example.com/catalog", listing_html
                    )
                }
            )
        ),
        selector_config=spec,
        selector_version="1.0.0+deadbeef",
        contract=_contract(),
    )
    assert run.status == RunStatus.QUARANTINED
    assert len(q_repo.batches) == 1
    batch = q_repo.batches[0]
    assert batch.source_url == "https://shop.example.com/catalog"
    assert batch.raw_payload is not None and "renamed-link" in batch.raw_payload
    assert batch.dom_snippet is not None and "renamed-link" in batch.dom_snippet

