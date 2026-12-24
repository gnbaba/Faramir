from __future__ import annotations

import json
import sys
import types
from collections.abc import Callable, Mapping, Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlsplit
from uuid import uuid4

import httpx
import pytest
from typer.testing import CliRunner

from faramir.connectors.discovery import DiscoveryPreview, SourceDiscoveryService
from faramir.connectors.json_api import (
    JsonApiConnector,
    JsonApiParser,
    draft_json_api_selector,
    is_promotable_xhr_url,
    rank_xhr_candidates,
    sanitize_url_for_note,
)
from faramir.connectors.json_api.xhr_discovery import serialize_json_api_selector_yaml
from faramir.connectors.registry import build_default_registry
from faramir.domain.contracts import DataContract, VolumeBaseline
from faramir.domain.enums import ConnectorTier, ConnectorType, PaginationMode, ParserEngine
from faramir.domain.exceptions import PolicyBlockedError
from faramir.domain.models import (
    CapturedJsonResponse,
    CrawlContext,
    Mention,
    RawDocument,
    ScrapeRun,
    SimHashCandidate,
    SourceCheckpoint,
    SourceConfig,
)
from faramir.domain.schemas import (
    ExtractionFieldSpec,
    ExtractionFieldType,
    ExtractionPreset,
    resolve_extraction_schema,
)
from faramir.domain.selectors import FieldSelector, PaginationSpec, SelectorConfig
from faramir.harness.validator import DataContractValidator
from faramir.infrastructure.browser.playwright_renderer import PlaywrightBrowserRenderer
from faramir.infrastructure.config import (
    load_app_config,
    load_data_contract,
    load_selector_config,
    parse_selector_yaml,
)
from faramir.infrastructure.http.fallback_fetcher import FallbackBrowserFetcher
from faramir.infrastructure.http.ssrf import validate_public_http_url
from faramir.interfaces import cli as cli_mod
from faramir.interfaces.bootstrap import build_discovery_service
from faramir.pipeline.deduplicator import TwoStageDeduplicator
from faramir.pipeline.differ import ChangeDiffer
from faramir.pipeline.normalizer import MentionNormalizer
from faramir.pipeline.orchestrator import PipelineOrchestrator
from faramir.pipeline.tagger import RuleBasedTagger

_NOW = datetime(2026, 12, 12, 12, 0, tzinfo=UTC)
_RUNNER = CliRunner()


def _doc(
    url: str,
    body: str,
    *,
    status_code: int = 200,
    content_type: str = "application/json",
    not_modified: bool = False,
    rendered_by_browser: bool = False,
    captured_json_responses: tuple[CapturedJsonResponse, ...] = (),
) -> RawDocument:
    return RawDocument(
        url=url,
        status_code=status_code,
        content_type=content_type,
        body=body,
        fetched_at=_NOW,
        not_modified=not_modified,
        rendered_by_browser=rendered_by_browser,
        captured_json_responses=captured_json_responses,
    )


class _DictFetcher:
    def __init__(self, responses: Mapping[str, RawDocument | Exception]) -> None:
        self._responses = dict(responses)
        self.calls: list[tuple[str, Mapping[str, str] | None]] = []

    def fetch(self, url: str, *, headers: Mapping[str, str] | None = None) -> RawDocument:
        self.calls.append((url, headers))
        outcome = self._responses.get(url)
        if outcome is None:
            raise AssertionError(f"Unexpected fetch URL: {url}")
        if isinstance(outcome, Exception):
            raise outcome
        return outcome


def _default_spec_loader(
    connector_type: ConnectorType, source_id: str
) -> tuple[SelectorConfig, DataContract]:
    registry = build_default_registry()
    spec, _ = load_selector_config(registry.get_default_selector_path(connector_type))
    contract = load_data_contract(
        registry.get_default_contract_path(connector_type), source_id=source_id
    )
    return spec, contract


def test_json_api_parser_root_nested_urls_tags_extras_and_differ() -> None:
    parser = JsonApiParser()

    # 1. Root JSON array (json:$) with relative URL, malformed URL fallback, tags, undeclared extras
    root_payload = json.dumps(
        [
            {
                "id": 101,
                "url": "/p/widget-a",
                "title": "Widget A",
                "description": "<p>Fast <b>widget</b></p>",
                "tags": ["hardware", "featured"],
                "price": 49.99,
                "delta": -15.5,
                "in_stock": True,
                "count": 12,
            },
            {
                "id": 102,
                "url": "javascript:void(0)",
                "title": "Widget B",
                "description": "Second widget",
                "tags": "alpha, beta",
                "price": 59.99,
                "delta": 2.0,
                "in_stock": False,
                "count": 0,
            },
        ]
    )
    root_spec = SelectorConfig(
        version="1.0.0",
        connector_type=ConnectorType.JSON_API,
        tier=ConnectorTier.API_FEED,
        engine=ParserEngine.JSON_PATH,
        item_selector="json:$",
        fields={
            "external_id": FieldSelector(expr=("json:$.id",), transform="to_str", required=True),
            "canonical_url": FieldSelector(expr=("json:$.url",), transform="resolve_relative_url"),
            "title": FieldSelector(expr=("json:$.title",), transform="strip"),
            "body": FieldSelector(expr=("json:$.description",), transform="strip_html"),
            "tags": FieldSelector(expr=("json:$.tags",)),
        },
        extra_fields={
            "price": FieldSelector(expr=("json:$.price",)),
            "delta": FieldSelector(expr=("json:$.delta",)),
            "in_stock": FieldSelector(expr=("json:$.in_stock",)),
            "count": FieldSelector(expr=("json:$.count",)),
        },
    )
    source = SourceConfig(
        source_id="widgets-api",
        connector_type=ConnectorType.JSON_API,
        base_url="https://api.example.com/v1/widgets",
    )
    raw_items = list(parser.parse(_doc(source.base_url, root_payload), source, root_spec))
    assert len(raw_items) == 2

    assert raw_items[0].external_id == "101"
    assert raw_items[0].canonical_url == "https://api.example.com/p/widget-a"
    assert raw_items[0].body == "Fast widget"
    assert raw_items[0].tags == ("hardware", "featured")
    assert raw_items[0].extra_fields["price"] == 49.99
    assert isinstance(raw_items[0].extra_fields["price"], float)
    assert raw_items[0].extra_fields["delta"] == -15.5
    assert raw_items[0].extra_fields["in_stock"] is True
    assert raw_items[0].extra_fields["count"] == 12
    assert isinstance(raw_items[0].extra_fields["count"], int)

    # Malformed javascript: URL safely falls back to doc.url
    assert raw_items[1].canonical_url == "https://api.example.com/v1/widgets"
    assert raw_items[1].tags == ("alpha", "beta")
    assert raw_items[1].extra_fields["in_stock"] is False

    # Normalizer preserves native JSON tags and extra_fields; ChangeDiffer computes delta_pct
    normalizer = MentionNormalizer()
    norm = normalizer.normalize(raw_items, source)
    assert norm.dropped_count == 0
    assert norm.mentions[0].tags == ("hardware", "featured")

    updated_raw = raw_items[0].model_copy(
        update={"extra_fields": {**raw_items[0].extra_fields, "price": 59.99}}
    )
    updated_norm = normalizer.normalize([updated_raw], source)
    differ = ChangeDiffer()
    events, summary = differ.diff_batch(
        run_id=uuid4(),
        source=source,
        incoming=updated_norm.mentions,
        existing_by_id={norm.mentions[0].external_id: norm.mentions[0]},
        prior_source_mention_count=1,
        detected_at=_NOW,
    )
    assert summary.changed == 1
    price_event = next(e for e in events if e.field_name == "extra_fields.price")
    assert price_event.delta_pct == pytest.approx(20.004, rel=1e-3)

    # 2. Nested JSON array (json:$.data.items) with declared ExtractionFieldSpec coercion
    nested_payload = json.dumps(
        {
            "data": {
                "items": [
                    {
                        "sku": "SKU-9",
                        "title": "Nested Product",
                        "link": "/shop/sku-9",
                        "price": "$129.50",
                        "available": "in stock",
                    }
                ]
            }
        }
    )
    nested_source = SourceConfig(
        source_id="nested-products",
        connector_type=ConnectorType.JSON_API,
        base_url="https://shop.example.com/api/catalog",
        preset=ExtractionPreset.PRODUCT,
        fields=(
            ExtractionFieldSpec(
                name="available",
                field_type=ExtractionFieldType.BOOLEAN,
                required=False,
            ),
        ),
    )
    nested_spec = SelectorConfig(
        version="1.0.0",
        connector_type=ConnectorType.JSON_API,
        tier=ConnectorTier.API_FEED,
        engine=ParserEngine.JSON_PATH,
        item_selector="json:$.data.items",
        fields={
            "external_id": FieldSelector(expr=("json:$.sku",), transform="to_str"),
            "title": FieldSelector(expr=("json:$.title",), transform="strip"),
            "canonical_url": FieldSelector(expr=("json:$.link",)),
        },
        extra_fields={
            "price": FieldSelector(expr=("json:$.price",)),
            "available": FieldSelector(expr=("json:$.available",)),
        },
    )
    nested_mentions = list(
        parser.parse(_doc(nested_source.base_url, nested_payload), nested_source, nested_spec)
    )
    assert len(nested_mentions) == 1
    assert nested_mentions[0].canonical_url == "https://shop.example.com/shop/sku-9"
    assert nested_mentions[0].extra_fields["price"] == 129.5
    assert nested_mentions[0].extra_fields["available"] is True
    assert nested_mentions[0].schema_preset == ExtractionPreset.PRODUCT.value


def test_json_api_connector_pagination_modes_and_orchestrator_removals() -> None:
    # 1. PAGE_PARAM preserves existing query params and emits max_pages_reached when capped
    base_url = "https://api.example.com/v1/items?category=books&limit=2"
    page1_url = "https://api.example.com/v1/items?category=books&limit=2&page=1"
    page2_url = "https://api.example.com/v1/items?category=books&limit=2&page=2"
    fetcher = _DictFetcher(
        {
            page1_url: _doc(
                page1_url,
                json.dumps({"items": [{"id": "1", "title": "Book 1", "url": "/b/1"}]}),
            ),
            page2_url: _doc(
                page2_url,
                json.dumps({"items": [{"id": "2", "title": "Book 2", "url": "/b/2"}]}),
            ),
        }
    )
    page_spec = SelectorConfig(
        version="1.0.0",
        connector_type=ConnectorType.JSON_API,
        tier=ConnectorTier.API_FEED,
        engine=ParserEngine.JSON_PATH,
        item_selector="json:$.items",
        pagination=PaginationSpec(mode=PaginationMode.PAGE_PARAM, param_name="page", max_pages=2),
        fields={
            "external_id": FieldSelector(expr=("json:$.id",), transform="to_str"),
            "title": FieldSelector(expr=("json:$.title",)),
            "canonical_url": FieldSelector(expr=("json:$.url",)),
        },
    )
    source = SourceConfig(
        source_id="books-api",
        connector_type=ConnectorType.JSON_API,
        base_url=base_url,
    )
    partials: list[str] = []
    docs = list(
        JsonApiConnector(fetcher).collect_with_context(
            source,
            page_spec,
            context=CrawlContext(record_partial_crawl=partials.append),
        )
    )
    assert len(docs) == 2
    assert parse_qs(urlsplit(fetcher.calls[1][0]).query) == {
        "category": ["books"],
        "limit": ["2"],
        "page": ["2"],
    }
    assert partials == ["max_pages_reached"]

    # 2. CURSOR pagination preserves existing params, stops on repeat/null, emits partial on cap
    cur_base = "https://api.example.com/v1/feed?lang=en"
    cur_p2 = "https://api.example.com/v1/feed?lang=en&cursor=abc"
    cur_fetcher = _DictFetcher(
        {
            cur_base: _doc(
                cur_base,
                json.dumps({"items": [{"id": "1", "title": "A"}], "next": "abc"}),
            ),
            cur_p2: _doc(
                cur_p2,
                json.dumps({"items": [{"id": "2", "title": "B"}], "next": "def"}),
            ),
        }
    )
    cur_spec = SelectorConfig(
        version="1.0.0",
        connector_type=ConnectorType.JSON_API,
        tier=ConnectorTier.API_FEED,
        engine=ParserEngine.JSON_PATH,
        item_selector="json:$.items",
        pagination=PaginationSpec(
            mode=PaginationMode.CURSOR,
            param_name="cursor",
            next_selector="json:$.next",
            max_pages=2,
        ),
        fields={
            "external_id": FieldSelector(expr=("json:$.id",), transform="to_str"),
            "title": FieldSelector(expr=("json:$.title",)),
        },
    )
    cur_partials: list[str] = []
    cur_docs = list(
        JsonApiConnector(cur_fetcher).collect_with_context(
            source.model_copy(update={"base_url": cur_base}),
            cur_spec,
            context=CrawlContext(record_partial_crawl=cur_partials.append),
        )
    )
    assert len(cur_docs) == 2
    assert cur_docs[0].next_cursor == "abc"
    assert cur_partials == ["max_pages_reached"]

    # Repeated cursor terminates cleanly without emitting max_pages_reached
    rep_fetcher = _DictFetcher(
        {
            cur_base: _doc(
                cur_base,
                json.dumps({"items": [{"id": "1", "title": "A"}], "next": "loop"}),
            ),
            "https://api.example.com/v1/feed?lang=en&cursor=loop": _doc(
                "https://api.example.com/v1/feed?lang=en&cursor=loop",
                json.dumps({"items": [{"id": "2", "title": "B"}], "next": "loop"}),
            ),
        }
    )
    rep_partials: list[str] = []
    rep_docs = list(
        JsonApiConnector(rep_fetcher).collect_with_context(
            source.model_copy(update={"base_url": cur_base}),
            cur_spec.model_copy(
                update={"pagination": cur_spec.pagination.model_copy(update={"max_pages": 5})}
            ),
            context=CrawlContext(record_partial_crawl=rep_partials.append),
        )
    )
    assert len(rep_docs) == 2
    assert rep_partials == []

    # 3. PaginationMode.NONE inside PipelineOrchestrator keeps detect_removals active!
    single_url = "https://api.example.com/v1/catalog"
    single_fetcher = _DictFetcher(
        {
            single_url: _doc(
                single_url,
                json.dumps(
                    {
                        "items": [
                            {"id": "1", "title": "Item 1", "url": "https://api.example.com/i/1"},
                            {"id": "2", "title": "Item 2", "url": "https://api.example.com/i/2"},
                        ]
                    }
                ),
            )
        }
    )
    single_source = SourceConfig(
        source_id="single-json",
        connector_type=ConnectorType.JSON_API,
        base_url=single_url,
        detect_removals=True,
        removal_miss_threshold=1,
    )
    single_spec = page_spec.model_copy(
        update={"pagination": PaginationSpec(mode=PaginationMode.NONE, max_pages=1)}
    )
    _, contract = _default_spec_loader(ConnectorType.JSON_API, "single-json")

    class _MemRunRepo:
        def create_run(self, run: ScrapeRun) -> ScrapeRun:
            return run

        def finish_run(self, run: ScrapeRun) -> None:
            pass

        def get_volume_baseline(self, source_id: str, window_days: int) -> VolumeBaseline:
            return VolumeBaseline(source_id=source_id, window_days=window_days)

        def get_latest_runs_by_source(
            self, source_id: str | None = None
        ) -> Mapping[str, ScrapeRun]:
            return {}

    class _MemMentionRepo:
        def upsert_batch(self, mentions: Sequence[Mention], run_id: Any) -> int:
            return len(mentions)

        def find_existing_urls(self, urls: Sequence[str]) -> Mapping[str, tuple[str, str]]:
            return {}

        def find_recent_simhashes(self, since: datetime) -> Sequence[SimHashCandidate]:
            return ()

        def list_mentions(self, **kwargs: Any) -> Sequence[Mention]:
            return ()

        def list_extra_field_keys(self, **kwargs: Any) -> tuple[str, ...]:
            return ()

        def get_by_key(self, source_id: str, external_id: str) -> Mention | None:
            return None

        def find_by_keys(
            self, source_id: str, external_ids: Sequence[str]
        ) -> Mapping[str, Mention]:
            return {}

        def count_by_source(self, source_id: str | None = None) -> Mapping[str, int]:
            return {"single-json": 2}

    class _MemCheckpointRepo:
        def get(self, source_id: str) -> SourceCheckpoint | None:
            return None

        def save(self, checkpoint: SourceCheckpoint) -> None:
            pass

    class _MemQuarantineRepo:
        def save_batch(self, batch: Any) -> None:
            pass

        def list_pending(self, source_id: str | None = None) -> Sequence[Any]:
            return ()

        def list_by_status(
            self,
            status: Any,
            source_id: str | None = None,
            limit: int = 100,
        ) -> Sequence[Any]:
            return ()

        def mark_resolved(self, batch_id: Any, status: Any) -> None:
            pass

        def count_pending_by_source(self, source_id: str | None = None) -> Mapping[str, int]:
            return {}

    class _MemChangeRepo:
        def __init__(self) -> None:
            self.presence_called = False

        def record_batch(self, events: Sequence[Any]) -> int:
            return len(events)

        def list_changes(self, **kwargs: Any) -> Sequence[Any]:
            return ()

        def count_changes(self, **kwargs: Any) -> int:
            return 0

        def record_presence_and_find_removals(self, **kwargs: Any) -> Any:
            from faramir.domain.changes import PresenceUpdateResult

            self.presence_called = True
            return PresenceUpdateResult()

    class _NoopAlertSink:
        def send(self, alert: Any) -> None:
            pass

    change_repo = _MemChangeRepo()
    mention_repo = _MemMentionRepo()
    orch = PipelineOrchestrator(
        run_repo=_MemRunRepo(),
        mention_repo=mention_repo,
        checkpoint_repo=_MemCheckpointRepo(),
        quarantine_repo=_MemQuarantineRepo(),
        contract_validator=DataContractValidator(clock=lambda: _NOW),
        normalizer=MentionNormalizer(),
        deduplicator=TwoStageDeduplicator(mention_repo),
        tagger=RuleBasedTagger(),
        alert_sink=_NoopAlertSink(),
        change_repo=change_repo,
        clock=lambda: _NOW,
    )
    run = orch.run_source(
        source=single_source,
        connector=JsonApiConnector(single_fetcher),
        selector_config=single_spec,
        selector_version="1.0.0+deadbeef",
        contract=contract,
    )
    assert run.contract_passed is True
    assert change_repo.presence_called is True
    assert run.run_meta.get("removal_check_skipped_reason") is None


def test_xhr_discovery_filters_ranks_sanitizes_and_drafts_valid_contract() -> None:
    assert sanitize_url_for_note(
        "https://user:pass@api.shop.example/v1/products?token=secret123&page=1#top"
    ) == "https://api.shop.example/v1/products"

    for noisy in (
        "https://www.google-analytics.com/g/collect",
        "https://o123.ingest.sentry.io/api/1/envelope/",
        "https://shop.example/i18n/en.json",
        "https://shop.example/manifest.json",
        "https://shop.example/health",
        "https://shop.example/metrics",
    ):
        ok, reason = is_promotable_xhr_url(noisy)
        assert ok is False and reason == "telemetry_or_noise"

    for tokenized in (
        "https://api.shop.example/v1/products?token=abc",
        "https://api.shop.example/v1/products?api_key=xyz",
        "https://api.shop.example/v1/products?sig=123",
    ):
        ok, reason = is_promotable_xhr_url(tokenized)
        assert ok is False and reason == "tokenized_query_params"

    responses = (
        CapturedJsonResponse(
            url="https://api.shop.example/v1/config",
            status_code=200,
            content_type="application/json",
            body=json.dumps({"flags": [{"key": "a", "value": "1"}, {"key": "b", "value": "2"}]}),
        ),
        CapturedJsonResponse(
            url="https://api.shop.example/v1/products?api_key=leak_me",
            status_code=200,
            content_type="application/json",
            body=json.dumps({"products": [{"id": 1, "title": "A"}, {"id": 2, "title": "B"}]}),
        ),
        CapturedJsonResponse(
            url="https://shop.example/api/products",
            status_code=200,
            content_type="application/json",
            body=json.dumps(
                {
                    "products": [
                        {
                            "id": 1,
                            "title": "Mechanical Keyboard",
                            "url": "/p/mech-kb",
                            "price": 149.0,
                            "currency": "USD",
                            "sku": "KB-01",
                        },
                        {
                            "id": 2,
                            "title": "Ergonomic Mouse",
                            "url": "/p/ergo-mouse",
                            "price": 89.5,
                            "currency": "USD",
                            "sku": "MS-02",
                        },
                    ]
                }
            ),
        ),
    )
    ranked = rank_xhr_candidates(responses, page_url="https://shop.example/store")
    assert len(ranked) >= 1
    assert ranked[0].url == "https://shop.example/api/products"
    assert ranked[0].item_selector == "json:$.products"

    spec, preset, fields = draft_json_api_selector(
        ranked[0], source_url="https://shop.example/api/products"
    )
    assert spec.connector_type == ConnectorType.JSON_API
    assert spec.engine == ParserEngine.JSON_PATH
    assert preset == ExtractionPreset.PRODUCT

    # Round-trip YAML serialization without third-party yaml inside connectors/
    yaml_text = serialize_json_api_selector_yaml(spec)
    reparsed = parse_selector_yaml(yaml_text)
    assert reparsed == spec

    # Passes DataContractValidator cleanly
    source = SourceConfig(
        source_id="shop-products",
        connector_type=ConnectorType.JSON_API,
        base_url="https://shop.example/api/products",
        preset=preset,
        fields=fields,
    )
    parsed = JsonApiParser().parse(
        _doc(source.base_url, responses[2].body), source, spec
    )
    _, contract = _default_spec_loader(ConnectorType.JSON_API, source.source_id)
    report = DataContractValidator(clock=lambda: _NOW).validate(
        parsed,
        contract,
        VolumeBaseline(source_id=source.source_id, window_days=7),
        extraction_schema=resolve_extraction_schema(source),
    )
    assert report.passed is True, report.violations


def test_playwright_renderer_xhr_capture_non_blocking_bounded_and_ssrf_safe(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    in_callback = False
    body_called_during_callback = False

    class _FakeXhrRequest:
        def __init__(self, method: str) -> None:
            self.method = method

    class _FakeXhrResponse:
        def __init__(
            self,
            url: str,
            *,
            method: str = "GET",
            status: int = 200,
            headers: Mapping[str, str] | None = None,
            payload: bytes | Exception = b'{"items":[{"id":1},{"id":2}]}',
        ) -> None:
            self.url = url
            self.request = _FakeXhrRequest(method)
            self.status = status
            self.headers = dict(headers or {"content-type": "application/json"})
            self._payload = payload
            self.body_calls = 0

        def body(self) -> bytes:
            nonlocal body_called_during_callback
            if in_callback:
                body_called_during_callback = True
            self.body_calls += 1
            if isinstance(self._payload, Exception):
                raise self._payload
            return self._payload

    xhr_responses: list[_FakeXhrResponse] = [
        _FakeXhrResponse("https://shop.example/api/post", method="POST"),
        _FakeXhrResponse("https://shop.example/api/missing", status=404),
        _FakeXhrResponse(
            "https://shop.example/page.html",
            headers={"content-type": "text/html"},
        ),
        _FakeXhrResponse(
            "https://shop.example/api/too-big-header",
            headers={"content-type": "application/json", "content-length": str(600_000)},
        ),
        _FakeXhrResponse(
            "https://shop.example/api/too-big-body",
            payload=b"x" * (524_288 + 10),
        ),
        _FakeXhrResponse("http://127.0.0.1/internal.json"),
        _FakeXhrResponse(
            "https://shop.example/api/evicted",
            payload=RuntimeError("Response body evicted"),
        ),
        *(
            _FakeXhrResponse(
                f"https://shop.example/api/valid/{idx}",
                headers={"content-type": "application/vnd.api+json"},
                payload=json.dumps({"items": [{"id": idx}, {"id": idx + 100}]}).encode("utf-8"),
            )
            for idx in range(18)
        ),
    ]

    class _FakePage:
        def __init__(self) -> None:
            self.url = "https://shop.example/"
            self._response_handler: Callable[[Any], None] | None = None

        def route(self, _pattern: str, _handler: Any) -> None:
            pass

        def on(self, event: str, handler: Callable[[Any], None]) -> None:
            if event == "response":
                self._response_handler = handler

        def goto(self, url: str, *, wait_until: str, timeout: int) -> Any:
            nonlocal in_callback
            self.url = url
            if self._response_handler is not None:
                in_callback = True
                try:
                    for resp in xhr_responses:
                        self._response_handler(resp)
                finally:
                    in_callback = False
            return types.SimpleNamespace(status=200)

        def wait_for_load_state(self, _state: str, *, timeout: int) -> None:
            pass

        def content(self) -> str:
            return "<html><body><div id='app'>Rendered</div></body></html>"

        def close(self) -> None:
            pass

    class _FakeContext:
        def new_page(self) -> _FakePage:
            return _FakePage()

        def close(self) -> None:
            pass

    class _FakeBrowser:
        def new_context(self, **kwargs: Any) -> _FakeContext:
            return _FakeContext()

        def close(self) -> None:
            pass

    class _FakePlaywrightCM:
        def __enter__(self) -> Any:
            return types.SimpleNamespace(
                chromium=types.SimpleNamespace(launch=lambda **_kw: _FakeBrowser())
            )

        def __exit__(self, *args: Any) -> None:
            pass

    fake_sync_api = types.ModuleType("playwright.sync_api")
    fake_sync_api.sync_playwright = lambda: _FakePlaywrightCM()  # type: ignore[attr-defined]
    fake_pkg = types.ModuleType("playwright")
    fake_pkg.sync_api = fake_sync_api  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "playwright", fake_pkg)
    monkeypatch.setitem(sys.modules, "playwright.sync_api", fake_sync_api)

    # Mock DNS resolution to a public IP for shop.example while keeping real 127.0.0.1 SSRF block
    import socket

    real_getaddrinfo = socket.getaddrinfo

    def _fake_getaddrinfo(host: Any, port: Any, *args: Any, **kwargs: Any) -> Any:
        if host == "shop.example":
            sockaddr = ("93.184.216.34", int(port or 443))
            return [(socket.AF_INET, socket.SOCK_STREAM, 6, "", sockaddr)]
        return real_getaddrinfo(host, port, *args, **kwargs)

    monkeypatch.setattr(socket, "getaddrinfo", _fake_getaddrinfo)

    renderer = PlaywrightBrowserRenderer(allow_private_hosts=False, clock=lambda: _NOW)
    doc = renderer.render(
        "https://shop.example/",
        user_agent="FaramirBot/0.1",
        capture_json_responses=True,
    )
    assert body_called_during_callback is False
    assert len(doc.captured_json_responses) == 15
    captured_urls = [r.url for r in doc.captured_json_responses]
    assert all(u.startswith("https://shop.example/api/valid/") for u in captured_urls)
    assert not any("127.0.0.1" in u for u in captured_urls)
    assert not any("evicted" in u for u in captured_urls)


def test_discovery_direct_json_and_xhr_promotion_and_refusals() -> None:
    registry = build_default_registry()
    validator = DataContractValidator(clock=lambda: _NOW)

    products_json = json.dumps(
        {
            "products": [
                {
                    "id": "p1",
                    "title": "Alpha Synth",
                    "url": "/p/alpha",
                    "price": 299.0,
                    "currency": "USD",
                },
                {
                    "id": "p2",
                    "title": "Beta Synth",
                    "url": "/p/beta",
                    "price": 399.0,
                    "currency": "USD",
                },
            ]
        }
    )

    # 1. Direct public JSON endpoint
    direct_url = "https://catalog.example/api/v1/products"
    direct_fetcher = _DictFetcher(
        {
            direct_url: _doc(direct_url, products_json),
            "https://catalog.example/posts.json": _doc(
                "https://catalog.example/posts.json",
                "Not Found",
                status_code=404,
                content_type="text/plain",
            ),
        }
    )
    direct_svc = SourceDiscoveryService(
        fetcher=direct_fetcher,
        registry=registry,
        validator=validator,
        default_spec_loader=_default_spec_loader,
    )
    direct_preview = direct_svc.discover(direct_url)
    assert direct_preview.connector_type == ConnectorType.JSON_API
    assert direct_preview.base_url == direct_url
    assert direct_preview.contract_passed is True
    assert direct_preview.preset == ExtractionPreset.PRODUCT
    assert direct_preview.custom_selector_yaml is not None

    # 2. Browser SPA XHR promotion via cookie-free direct_http_fetcher
    spa_url = "https://spa.example/catalog"
    xhr_url = "https://spa.example/api/products"
    spa_html = "<html><body><div id='root'></div><script src='/app.js'></script></body></html>"
    spa_doc = _doc(
        spa_url,
        spa_html,
        content_type="text/html; charset=utf-8",
        rendered_by_browser=True,
        captured_json_responses=(
            CapturedJsonResponse(
                url=xhr_url,
                status_code=200,
                content_type="application/json",
                body=products_json,
            ),
        ),
    )
    primary_fetcher = _DictFetcher(
        {
            spa_url: spa_doc,
            "https://spa.example/posts.json": PolicyBlockedError(
                "https://spa.example/posts.json", "404"
            ),
        }
    )
    probe_fetcher = _DictFetcher({xhr_url: _doc(xhr_url, products_json)})
    promoted_svc = SourceDiscoveryService(
        fetcher=primary_fetcher,
        registry=registry,
        validator=validator,
        default_spec_loader=_default_spec_loader,
        direct_http_fetcher=probe_fetcher,
    )
    promoted = promoted_svc.discover(spa_url, allow_browser_fallback=True)
    assert promoted.connector_type == ConnectorType.JSON_API
    assert promoted.base_url == xhr_url
    assert promoted.contract_passed is True
    assert any("Promoted browser XHR endpoint" in n for n in promoted.notes)

    # 3. Refusals: 401 auth-bound, tokenized query param, redirect to 127.0.0.1 or ?token=, robots
    class _DisallowRobots:
        def is_allowed(self, url: str, user_agent: str) -> bool:
            return "blocked-by-robots" not in url

        def crawl_delay(self, url: str, user_agent: str) -> float | None:
            return None

        def sitemaps(self, url: str) -> tuple[str, ...]:
            return ()

        def content_signals(self, url: str) -> Mapping[str, str]:
            return {}

    refusal_cases: list[tuple[str, RawDocument | Exception, str | None]] = [
        (
            "https://spa.example/api/private",
            PolicyBlockedError("https://spa.example/api/private", "HTTP 401", status_code=401),
            None,
        ),
        (
            "https://spa.example/api/redir-ssrf",
            _doc("http://127.0.0.1/secret.json", products_json),
            None,
        ),
        (
            "https://spa.example/api/redir-tok",
            _doc("https://spa.example/api/out?token=topsecret999", products_json),
            "topsecret999",
        ),
        (
            "https://spa.example/api/blocked-by-robots",
            _doc("https://spa.example/api/blocked-by-robots", products_json),
            None,
        ),
    ]
    for cand_url, probe_result, secret_marker in refusal_cases:
        refusal_doc = _doc(
            spa_url,
            spa_html,
            content_type="text/html; charset=utf-8",
            rendered_by_browser=True,
            captured_json_responses=(
                CapturedJsonResponse(
                    url="https://spa.example/api/secret?api_key=supersecret123",
                    status_code=200,
                    content_type="application/json",
                    body=products_json,
                ),
                CapturedJsonResponse(
                    url=cand_url,
                    status_code=200,
                    content_type="application/json",
                    body=products_json,
                ),
            ),
        )
        refusal_svc = SourceDiscoveryService(
            fetcher=_DictFetcher(
                {
                    spa_url: refusal_doc,
                    "https://spa.example/posts.json": PolicyBlockedError(
                        "https://spa.example/posts.json", "404"
                    ),
                }
            ),
            registry=registry,
            validator=validator,
            default_spec_loader=_default_spec_loader,
            direct_http_fetcher=_DictFetcher({cand_url: probe_result}),
            url_validator=lambda u: validate_public_http_url(u, allow_private_hosts=False)
            if "127.0.0.1" in u
            else u,
            robots_policy=_DisallowRobots(),
        )
        fallback = refusal_svc.discover(spa_url, allow_browser_fallback=True)
        assert fallback.connector_type == ConnectorType.STATIC_HTML
        joined_notes = "\n".join(fallback.notes)
        assert "supersecret123" not in joined_notes
        if secret_marker is not None:
            assert secret_marker not in joined_notes


def test_build_discovery_service_cookie_isolation_proof(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    seen_probe_cookies: list[str | None] = []
    seen_probe_auth: list[str | None] = []

    def _handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/robots.txt":
            return httpx.Response(200, text="User-agent: *\nAllow: /\n")
        if request.url.path == "/page":
            return httpx.Response(
                200,
                text="<html><body>ok</body></html>",
                headers={
                    "content-type": "text/html",
                    "set-cookie": "session_id=leaked_session; Path=/",
                },
            )
        if request.url.path == "/api/probe":
            seen_probe_cookies.append(request.headers.get("cookie"))
            seen_probe_auth.append(request.headers.get("authorization"))
            return httpx.Response(
                200,
                text='{"items":[{"id":1},{"id":2}]}',
                headers={
                    "content-type": "application/json",
                    "set-cookie": "probe_cookie=should_be_cleared; Path=/",
                },
            )
        return httpx.Response(404, text="not found")

    transport = httpx.MockTransport(_handler)
    real_client = httpx.Client

    def _patched_client(*args: Any, **kwargs: Any) -> httpx.Client:
        kwargs["transport"] = transport
        return real_client(*args, **kwargs)

    import socket

    monkeypatch.setattr(
        socket,
        "getaddrinfo",
        lambda host, port, type=0: [
            (socket.AF_INET, socket.SOCK_STREAM, 6, "", ("93.184.216.34", int(port or 443)))
        ],
    )
    monkeypatch.setattr(httpx, "Client", _patched_client)

    with build_discovery_service(
        enable_llm=False,
        allow_browser_fallback=True,
        default_rate_limit_seconds=0.0,
    ) as container:
        assert container.probe_http_client is not None
        assert container.probe_http_client is not container.http_client
        # Verify FallbackBrowserFetcher enabled XHR capture for discovery
        assert isinstance(container.service._fetcher, FallbackBrowserFetcher)
        assert container.service._fetcher._capture_json_responses is True

        # Primary client receives Set-Cookie from /page
        container.http_client.get("https://iso.example/page")
        assert container.http_client.cookies.get("session_id") == "leaked_session"

        # Probe fetcher must NEVER forward session_id or retain probe_cookie
        assert container.service._direct_http_fetcher is not None
        container.service._direct_http_fetcher.fetch(
            "https://iso.example/api/probe",
            headers={"Cookie": "injected=1", "Authorization": "Bearer secret"},
        )
        container.service._direct_http_fetcher.fetch("https://iso.example/api/probe")
        assert seen_probe_cookies == [None, None]
        assert seen_probe_auth == [None, None]
        assert len(container.probe_http_client.cookies) == 0


def test_cli_add_promoted_json_api_persists_base_url_and_disables_browser_fallback(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cfg_path = tmp_path / "config.yaml"
    cfg_path.write_text(
        'database_url: "sqlite:///faramir.db"\nsources: []\n',
        encoding="utf-8",
    )

    promoted_spec = SelectorConfig(
        version="1.0.0",
        connector_type=ConnectorType.JSON_API,
        tier=ConnectorTier.API_FEED,
        engine=ParserEngine.JSON_PATH,
        item_selector="json:$.products",
        fields={
            "external_id": FieldSelector(expr=("json:$.id",), transform="to_str", required=True),
            "title": FieldSelector(expr=("json:$.title",), transform="strip"),
            "body": FieldSelector(expr=("json:$.title",), transform="strip", required=True),
            "canonical_url": FieldSelector(expr=("json:$.url",), transform="resolve_relative_url"),
        },
        extra_fields={"price": FieldSelector(expr=("json:$.price",))},
    )
    promoted_yaml = serialize_json_api_selector_yaml(promoted_spec)
    preview = DiscoveryPreview(
        source_id="spa-shop",
        connector_type=ConnectorType.JSON_API,
        base_url="https://spa.example/api/products",
        sample_mentions=(),
        contract_passed=True,
        contract_violations=(),
        custom_selector_yaml=promoted_yaml,
        custom_selector_config=promoted_spec,
        preset=ExtractionPreset.PRODUCT,
        notes=("Promoted browser XHR endpoint to cookie-free json_api: https://spa.example/api/products",),
    )

    class _FakeDiscoveryService:
        def discover(self, *args: Any, **kwargs: Any) -> DiscoveryPreview:
            return preview

    class _FakeContainer:
        service = _FakeDiscoveryService()

        def __enter__(self) -> _FakeContainer:
            return self

        def __exit__(self, *args: Any) -> None:
            pass

    monkeypatch.setattr(cli_mod, "build_discovery_service", lambda **_kw: _FakeContainer())

    res = _RUNNER.invoke(
        cli_mod.app,
        [
            "--plain",
            "add",
            "https://spa.example/catalog",
            "--config",
            str(cfg_path),
            "--allow-browser",
            "--yes",
        ],
    )
    assert res.exit_code == 0, res.output
    loaded = load_app_config(cfg_path, environ={})
    assert len(loaded.sources) == 1
    saved = loaded.sources[0]
    assert saved.connector_type == ConnectorType.JSON_API
    assert saved.base_url == "https://spa.example/api/products"
    assert saved.allow_browser_fallback is False
    assert saved.preset == ExtractionPreset.PRODUCT
    assert (tmp_path / "selectors" / "spa-shop.yaml").is_file()
