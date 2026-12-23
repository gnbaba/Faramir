from __future__ import annotations

import socket
import sys
import types
from collections.abc import Callable, Mapping
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
from pydantic import ValidationError

from faramir.connectors.static_html import StaticHtmlConnector
from faramir.domain.cancellation import CancellationToken
from faramir.domain.contracts import DataContract, FieldRule, VolumeRule
from faramir.domain.enums import (
    ConnectorTier,
    ConnectorType,
    ExpectedFieldType,
    ParserEngine,
    RunStatus,
)
from faramir.domain.exceptions import BrowserUnavailableError, JobCancelledError
from faramir.domain.models import RawDocument, SourceConfig
from faramir.domain.selectors import (
    DetailPageSpec,
    FieldSelector,
    LoadMoreSpec,
    SelectorConfig,
    SitemapSpec,
)
from faramir.harness.validator import DataContractValidator
from faramir.infrastructure.alerts import LoggingAlertSink
from faramir.infrastructure.browser.playwright_renderer import (
    PlaywrightBrowserRenderer,
    _to_playwright_selector,
)
from faramir.infrastructure.config import AppConfig
from faramir.infrastructure.db.sqlite import (
    SqliteChangeEventRepository,
    SqliteCheckpointRepository,
    SqliteDatabase,
    SqliteMentionRepository,
    SqliteQuarantineRepository,
    SqliteRunRepository,
    run_sqlite_migrations,
)
from faramir.infrastructure.http import FallbackBrowserFetcher
from faramir.interfaces.bootstrap import (
    build_container,
    ensure_migrations_applied,
    resolve_default_migrations_dir,
    run_single_source,
)
from faramir.pipeline.deduplicator import TwoStageDeduplicator
from faramir.pipeline.normalizer import MentionNormalizer
from faramir.pipeline.orchestrator import PipelineOrchestrator
from faramir.pipeline.tagger import RuleBasedTagger

NOW = datetime(2026, 12, 22, 14, 0, tzinfo=UTC)


def _mock_public_dns(monkeypatch: pytest.MonkeyPatch, ip: str = "93.184.216.34") -> None:
    monkeypatch.setattr(
        socket,
        "getaddrinfo",
        lambda host, port, type=0: [
            (socket.AF_INET, socket.SOCK_STREAM, 6, "", (ip, int(port or 80)))
        ],
    )


class _FakeLocator:
    def __init__(self, page: _FakeLoadMorePage, selector: str) -> None:
        self._page = page
        self._selector = selector

    @property
    def first(self) -> _FakeLocator:
        return self

    def count(self) -> int:
        return 1 if self._page.button_remaining > 0 else 0

    def is_visible(self) -> bool:
        return self._page.button_remaining > 0

    def click(self, *, timeout: int = 5000) -> None:
        self._page.clicked_selectors.append(self._selector)
        self._page.button_remaining -= 1
        self._page.step_num += 1
        if self._page.on_step is not None:
            self._page.on_step(self._page.step_num)
        if self._page.grow_on_step:
            self._page.items.append(f'<article class="card">Item {self._page.step_num}</article>')


class _FakeLoadMorePage:
    def __init__(
        self,
        *,
        button_remaining: int = 10,
        grow_on_step: bool = True,
        on_step: Callable[[int], None] | None = None,
    ) -> None:
        self.url = "https://example.com/list"
        self.button_remaining = button_remaining
        self.grow_on_step = grow_on_step
        self.on_step = on_step
        self.step_num = 0
        self.items: list[str] = ['<article class="card">Item 0</article>']
        self.clicked_selectors: list[str] = []
        self.evaluated_scripts: list[str] = []
        self.waits: list[int] = []
        self.closed = False

    def route(self, pattern: str, handler: Any) -> None:
        return None

    def goto(self, url: str, *, wait_until: str, timeout: int) -> Any:
        self.url = url
        return types.SimpleNamespace(status=200)

    def wait_for_load_state(self, state: str, *, timeout: int) -> None:
        return None

    def locator(self, selector: str) -> _FakeLocator:
        return _FakeLocator(self, selector)

    def evaluate(self, script: str) -> None:
        self.evaluated_scripts.append(script)
        self.step_num += 1
        if self.on_step is not None:
            self.on_step(self.step_num)
        if self.grow_on_step:
            self.items.append(f'<article class="card">Scroll {self.step_num}</article>')

    def wait_for_timeout(self, ms: int) -> None:
        self.waits.append(ms)

    def content(self) -> str:
        return "<html><body>" + "".join(self.items) + "</body></html>"

    def close(self) -> None:
        self.closed = True


class _FakeContext:
    def __init__(self, page: _FakeLoadMorePage) -> None:
        self.page = page
        self.closed = False

    def new_page(self) -> _FakeLoadMorePage:
        return self.page

    def close(self) -> None:
        self.closed = True


class _FakeBrowser:
    def __init__(self, context: _FakeContext) -> None:
        self.context = context
        self.closed = False

    def new_context(self, **kwargs: Any) -> _FakeContext:
        return self.context

    def close(self) -> None:
        self.closed = True


def _install_fake_playwright(
    monkeypatch: pytest.MonkeyPatch,
    browser: _FakeBrowser,
) -> None:
    pw_mod = types.ModuleType("playwright")
    sync_mod = types.ModuleType("playwright.sync_api")

    class _Ctx:
        def __init__(self) -> None:
            self.chromium = types.SimpleNamespace(launch=lambda *, headless=True: browser)

        def __enter__(self) -> _Ctx:
            return self

        def __exit__(self, *args: object) -> None:
            return None

    sync_mod.sync_playwright = lambda: _Ctx()  # type: ignore[attr-defined]
    pw_mod.sync_api = sync_mod  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "playwright", pw_mod)
    monkeypatch.setitem(sys.modules, "playwright.sync_api", sync_mod)


def test_load_more_spec_and_selector_config_validation() -> None:
    # Click mode requires button_selector
    with pytest.raises(ValidationError, match="button_selector"):
        LoadMoreSpec(mode="click")

    # Scroll mode allows button_selector=None
    scroll = LoadMoreSpec(mode="scroll", max_steps=5, wait_ms=500)
    assert scroll.button_selector is None

    # max_steps bounded to 1..10, extra="forbid", and json: prefix rejected
    with pytest.raises(ValidationError):
        LoadMoreSpec(mode="scroll", max_steps=11)
    with pytest.raises(ValidationError):
        LoadMoreSpec(mode="scroll", max_steps=0)
    with pytest.raises(ValidationError):
        LoadMoreSpec.model_validate({"mode": "scroll", "unknown_flag": True})
    with pytest.raises(ValidationError, match="css:' or 'xpath:"):
        LoadMoreSpec(mode="click", button_selector="json:$.more")

    base_kwargs: dict[str, Any] = {
        "version": "1.0.0",
        "connector_type": ConnectorType.STATIC_HTML,
        "tier": ConnectorTier.STATIC_HTML,
        "engine": ParserEngine.PARSEL_HTML,
        "item_selector": "css:article.card",
    }
    # Reject sitemap + detail_page
    with pytest.raises(ValidationError, match="sitemap cannot be combined with detail_page"):
        SelectorConfig(
            **base_kwargs,
            sitemap=SitemapSpec(),
            detail_page=DetailPageSpec(link_selector="css:a.item::attr(href)"),
        )
    # Reject sitemap + load_more
    with pytest.raises(ValidationError, match="sitemap cannot be combined with load_more"):
        SelectorConfig(
            **base_kwargs,
            sitemap=SitemapSpec(),
            load_more=LoadMoreSpec(mode="click", button_selector="css:button.more"),
        )
    # Allow load_more + detail_page
    combined = SelectorConfig(
        **base_kwargs,
        load_more=LoadMoreSpec(mode="click", button_selector="css:button.more"),
        detail_page=DetailPageSpec(link_selector="css:a.item::attr(href)"),
    )
    assert combined.load_more is not None and combined.detail_page is not None


def test_to_playwright_selector_handles_css_and_xpath() -> None:
    assert _to_playwright_selector("css:button.more") == "button.more"
    assert _to_playwright_selector("xpath:(//button)[2]") == "xpath=(//button)[2]"


def test_fallback_fetcher_scopes_load_more_strictly_to_listing_url() -> None:
    listing_url = "https://example.com/jobs"
    detail_url = "https://example.com/jobs/123"
    load_more_spec = LoadMoreSpec(mode="click", button_selector="css:button.more", max_steps=2)

    class _Primary:
        def fetch(self, url: str, *, headers: Mapping[str, str] | None = None) -> RawDocument:
            return RawDocument(
                url=url,
                status_code=200,
                content_type="text/html",
                body=(
                    "<html><body><article><p>"
                    + ("Server rendered detail text. " * 10)
                    + "</p></article></body></html>"
                ),
                fetched_at=NOW,
            )

    class _SpyRenderer:
        def __init__(self) -> None:
            self.calls: list[tuple[str, LoadMoreSpec | None]] = []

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
            self.calls.append((url, load_more))
            return RawDocument(
                url=url,
                status_code=200,
                content_type="text/html",
                body="<html><body>rendered</body></html>",
                fetched_at=NOW,
                rendered_by_browser=True,
            )

    class _AllowRobots:
        def is_allowed(self, url: str, user_agent: str) -> bool:
            return True

        def crawl_delay(self, url: str, user_agent: str) -> float | None:
            return None

        def sitemaps(self, url: str) -> tuple[str, ...]:
            return ()

        def content_signals(self, url: str) -> Mapping[str, str]:
            return {}

    class _NoopLimiter:
        def acquire(self, key: str, min_interval_seconds: float = 0.0) -> None:
            return None

    spy_renderer = _SpyRenderer()
    fetcher = FallbackBrowserFetcher(
        primary=_Primary(),
        browser_renderer=spy_renderer,
        robots_policy=_AllowRobots(),
        rate_limiter=_NoopLimiter(),
        load_more=load_more_spec,
        load_more_url=listing_url,
    )

    # Listing URL (even with fragment) triggers Playwright with load_more
    doc_list = fetcher.fetch(f"{listing_url}#top")
    assert doc_list.rendered_by_browser is True
    assert spy_renderer.calls == [(f"{listing_url}#top", load_more_spec)]

    # Detail URL uses HTTP primary (or if escalated, receives load_more=None)
    doc_detail = fetcher.fetch(detail_url)
    assert doc_detail.rendered_by_browser is False
    assert len(spy_renderer.calls) == 1

    # Even if detail page escalates as a JS shell, load_more passed to renderer is None
    class _JsShellPrimary:
        def fetch(self, url: str, *, headers: Mapping[str, str] | None = None) -> RawDocument:
            return RawDocument(
                url=url,
                status_code=200,
                content_type="text/html; charset=utf-8",
                body=(
                    f"<!DOCTYPE html><html><head><script>{'x' * 5000}</script></head>"
                    '<body><div id="__next"></div></body></html>'
                ),
                fetched_at=NOW,
            )

    spy2 = _SpyRenderer()
    fetcher2 = FallbackBrowserFetcher(
        primary=_JsShellPrimary(),
        browser_renderer=spy2,
        robots_policy=_AllowRobots(),
        rate_limiter=_NoopLimiter(),
        load_more=load_more_spec,
        load_more_url=listing_url,
    )
    fetcher2.fetch(detail_url)
    assert spy2.calls == [(detail_url, None)]


def test_playwright_load_more_natural_end_cap_orchestrator_and_cancellation(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    _mock_public_dns(monkeypatch)
    renderer = PlaywrightBrowserRenderer(clock=lambda: NOW)

    # 1. Button disappears after 2 clicks (max_steps=5) -> crawl_capped=False
    page_short = _FakeLoadMorePage(button_remaining=2, grow_on_step=True)
    browser_short = _FakeBrowser(_FakeContext(page_short))
    _install_fake_playwright(monkeypatch, browser_short)
    doc_short = renderer.render(
        "https://example.com/list",
        user_agent="FaramirTest/0.1",
        load_more=LoadMoreSpec(mode="click", button_selector="xpath:(//button)[2]", max_steps=5),
    )
    assert doc_short.crawl_capped is False
    assert page_short.clicked_selectors == ["xpath=(//button)[2]", "xpath=(//button)[2]"]
    assert "Item 2" in doc_short.body

    # 2. Hits max_steps=3 while DOM still grows -> crawl_capped=True + orchestrator skips removals
    page_capped = _FakeLoadMorePage(button_remaining=10, grow_on_step=True)
    browser_capped = _FakeBrowser(_FakeContext(page_capped))
    _install_fake_playwright(monkeypatch, browser_capped)
    doc_capped = renderer.render(
        "https://example.com/list",
        user_agent="FaramirTest/0.1",
        load_more=LoadMoreSpec(mode="scroll", max_steps=3, wait_ms=100),
    )
    assert doc_capped.crawl_capped is True
    assert len(page_capped.evaluated_scripts) == 3

    # Wire capped doc into PipelineOrchestrator to confirm removal_check_skipped_reason
    db = SqliteDatabase(f"sqlite:///{(tmp_path / 'load_more.db').as_posix()}")
    run_sqlite_migrations(db, resolve_default_migrations_dir(dialect="sqlite"))
    try:
        mention_repo = SqliteMentionRepository(db)
        orch = PipelineOrchestrator(
            run_repo=SqliteRunRepository(db),
            mention_repo=mention_repo,
            checkpoint_repo=SqliteCheckpointRepository(db),
            quarantine_repo=SqliteQuarantineRepository(db),
            contract_validator=DataContractValidator(),
            normalizer=MentionNormalizer(),
            deduplicator=TwoStageDeduplicator(mention_repo),
            tagger=RuleBasedTagger(()),
            alert_sink=LoggingAlertSink(),
            clock=lambda: NOW,
            change_repo=SqliteChangeEventRepository(db),
        )
        source = SourceConfig(
            source_id="lm-src",
            connector_type=ConnectorType.STATIC_HTML,
            base_url="https://example.com/list",
            detect_removals=True,
        )
        spec = SelectorConfig(
            version="1.0.0",
            connector_type=ConnectorType.STATIC_HTML,
            tier=ConnectorTier.STATIC_HTML,
            engine=ParserEngine.PARSEL_HTML,
            item_selector="css:article.card",
            fields={
                "external_id": FieldSelector(expr=("css:a::text",), transform="strip"),
                "title": FieldSelector(expr=("css:a::text",), transform="strip"),
                "body": FieldSelector(expr=("css:p::text",), transform="strip"),
                "canonical_url": FieldSelector(
                    expr=("css:a::attr(href)",), transform="resolve_relative_url"
                ),
            },
        )
        # Seed baseline run so Run 2 is past cold_start_baseline
        html_with_links = (
            '<html><body><article class="card">'
            '<a href="/i/1">Item 1</a><p>Card body text</p>'
            "</article></body></html>"
        )
        seed_doc = RawDocument(
            url="https://example.com/list",
            status_code=200,
            content_type="text/html",
            body=html_with_links,
            fetched_at=NOW,
            crawl_capped=False,
        )
        capped_doc = seed_doc.model_copy(update={"crawl_capped": True})

        class _SingleFetcher:
            def __init__(self, doc: RawDocument) -> None:
                self._doc = doc

            def fetch(self, url: str, *, headers: Mapping[str, str] | None = None) -> RawDocument:
                return self._doc

        contract = DataContract(
            source_id="lm-src",
            field_rules=(
                FieldRule(
                    field_name="title",
                    expected_type=ExpectedFieldType.STR,
                    required=True,
                    max_null_rate=0.0,
                ),
            ),
            volume_rule=VolumeRule(allow_zero_items=False),
        )
        run1 = orch.run_source(
            source=source,
            connector=StaticHtmlConnector(_SingleFetcher(seed_doc)),
            selector_config=spec,
            selector_version="1.0.0",
            contract=contract,
        )
        assert run1.status == RunStatus.SUCCEEDED
        run2 = orch.run_source(
            source=source,
            connector=StaticHtmlConnector(_SingleFetcher(capped_doc)),
            selector_config=spec,
            selector_version="1.0.0",
            contract=contract,
        )
        assert run2.status == RunStatus.SUCCEEDED
        assert run2.run_meta["removal_check_skipped_reason"] == "load_more_capped"
    finally:
        db.close()

    # 3. Cancellation mid-loop aborts cleanly and tears down page/context/browser
    token = CancellationToken()
    page_cancel = _FakeLoadMorePage(
        button_remaining=5,
        grow_on_step=True,
        on_step=lambda step: token.cancel() if step == 1 else None,
    )
    ctx_cancel = _FakeContext(page_cancel)
    browser_cancel = _FakeBrowser(ctx_cancel)
    _install_fake_playwright(monkeypatch, browser_cancel)
    with pytest.raises(JobCancelledError):
        renderer.render(
            "https://example.com/list",
            user_agent="FaramirTest/0.1",
            cancel_token=token,
            load_more=LoadMoreSpec(mode="click", button_selector="css:button.more", max_steps=5),
        )
    assert page_cancel.closed and ctx_cancel.closed and browser_cancel.closed


def test_run_single_source_rejects_load_more_without_allow_browser_fallback(
    tmp_path: Path,
) -> None:
    selector_file = tmp_path / "lm.yaml"
    selector_file.write_text(
        "version: '1.0.0'\n"
        "connector_type: static_html\n"
        "tier: 2\n"
        "engine: parsel_html\n"
        "item_selector: 'css:article.card'\n"
        "load_more:\n"
        "  mode: click\n"
        "  button_selector: 'css:button.more'\n"
        "  max_steps: 2\n"
        "fields:\n"
        "  title:\n"
        "    expr: ['css:h2::text']\n",
        encoding="utf-8",
    )
    src = SourceConfig(
        source_id="lm-no-browser",
        connector_type=ConnectorType.STATIC_HTML,
        base_url="https://example.com/list",
        selector_path=str(selector_file),
        allow_browser_fallback=False,
    )
    cfg = AppConfig(
        database_url=f"sqlite:///{(tmp_path / 'faramir.db').as_posix()}",
        sources=(src,),
    )
    with build_container(cfg) as container:
        ensure_migrations_applied(container.pool)
        with pytest.raises(BrowserUnavailableError, match="allow_browser_fallback"):
            run_single_source(container, src)
