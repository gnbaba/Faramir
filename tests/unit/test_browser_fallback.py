from __future__ import annotations

import builtins
import socket
import sys
import types
from collections.abc import Callable, Mapping, Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest

from faramir.domain.cancellation import CancellationToken
from faramir.domain.enums import ConnectorType
from faramir.domain.exceptions import (
    BrowserUnavailableError,
    FetchError,
    JobCancelledError,
    NeedsPaidApiError,
    PolicyBlockedError,
)
from faramir.domain.memory import SitePlaybook
from faramir.domain.models import RawDocument, SourceConfig
from faramir.domain.selectors import LoadMoreSpec
from faramir.infrastructure.browser import PlaywrightBrowserRenderer, _validate_browser_url
from faramir.infrastructure.config import AppConfig
from faramir.infrastructure.http import FallbackBrowserFetcher
from faramir.interfaces.bootstrap import (
    build_container,
    build_discovery_service,
    ensure_migrations_applied,
    run_single_source,
)

NOW = datetime(2026, 12, 15, 10, 0, tzinfo=UTC)

JS_SHELL_HTML = (
    f"<!DOCTYPE html><html><head><script>{'x' * 5000}</script></head>"
    '<body><div id="__next"></div></body></html>'
)
NORMAL_HTML = (
    "<!DOCTYPE html><html><body><article><p>"
    + ("Server-rendered visible content paragraph. " * 12)
    + "</p></article></body></html>"
)
RENDERED_HTML = (
    "<!DOCTYPE html><html><body>"
    '<div class="quote"><span class="text">Rendered quote by JS</span></div>'
    "</body></html>"
)


class _FakeRequest:
    def __init__(
        self,
        url: str,
        *,
        resource_type: str = "document",
        is_navigation: bool = False,
    ) -> None:
        self.url = url
        self.resource_type = resource_type
        self._is_navigation = is_navigation

    def is_navigation_request(self) -> bool:
        return self._is_navigation


class _FakeRoute:
    def __init__(self, request: _FakeRequest) -> None:
        self.request = request
        self.aborted: str | None = None
        self.continued: bool = False

    def abort(self, error_code: str = "failed") -> None:
        self.aborted = error_code

    def continue_(self) -> None:
        self.continued = True


class _FakeResponse:
    def __init__(self, status: int) -> None:
        self.status = status


class _FakePage:
    def __init__(
        self,
        *,
        status: int = 200,
        final_url: str | None = None,
        html: str = RENDERED_HTML,
        goto_error: Exception | None = None,
        settle_error: Exception | None = None,
        close_error: Exception | None = None,
        route_probes: Sequence[_FakeRequest] = (),
        on_goto: Callable[[], None] | None = None,
    ) -> None:
        self.status = status
        self.url = final_url if final_url is not None else ""
        self._html = html
        self._goto_error = goto_error
        self._settle_error = settle_error
        self._close_error = close_error
        self._route_probes = list(route_probes)
        self._on_goto = on_goto
        self.route_handler: Callable[[_FakeRoute], None] | None = None
        self.route_results: list[_FakeRoute] = []
        self.closed = False

    def route(self, pattern: str, handler: Callable[[_FakeRoute], None]) -> None:
        assert pattern == "**/*"
        self.route_handler = handler

    def goto(self, url: str, *, wait_until: str, timeout: int) -> _FakeResponse:
        if not self.url:
            self.url = url
        if self._on_goto is not None:
            self._on_goto()
        if self.route_handler is not None:
            for req in self._route_probes:
                route = _FakeRoute(req)
                self.route_handler(route)
                self.route_results.append(route)
        if self._goto_error is not None:
            raise self._goto_error
        return _FakeResponse(self.status)

    def wait_for_load_state(self, state: str, *, timeout: int) -> None:
        if self._settle_error is not None:
            raise self._settle_error

    def content(self) -> str:
        return self._html

    def close(self) -> None:
        self.closed = True
        if self._close_error is not None:
            raise self._close_error


class _FakeContext:
    def __init__(self, page: _FakePage) -> None:
        self.page = page
        self.closed = False
        self.kwargs: dict[str, Any] = {}

    def new_page(self) -> _FakePage:
        return self.page

    def close(self) -> None:
        self.closed = True


class _FakeBrowser:
    def __init__(self, context: _FakeContext) -> None:
        self.context = context
        self.closed = False

    def new_context(self, **kwargs: Any) -> _FakeContext:
        self.context.kwargs = dict(kwargs)
        return self.context

    def close(self) -> None:
        self.closed = True


class _FakeChromium:
    def __init__(
        self,
        browser: _FakeBrowser | None = None,
        *,
        launch_error: Exception | None = None,
    ) -> None:
        self._browser = browser
        self._launch_error = launch_error

    def launch(self, *, headless: bool = True) -> _FakeBrowser:
        assert headless is True
        if self._launch_error is not None:
            raise self._launch_error
        assert self._browser is not None
        return self._browser


class _FakePlaywrightContext:
    def __init__(self, chromium: _FakeChromium) -> None:
        self.chromium = chromium

    def __enter__(self) -> _FakePlaywrightContext:
        return self

    def __exit__(self, *args: object) -> None:
        return None


def _install_fake_playwright(
    monkeypatch: pytest.MonkeyPatch,
    chromium: _FakeChromium,
) -> None:
    pw_mod = types.ModuleType("playwright")
    sync_mod = types.ModuleType("playwright.sync_api")
    sync_mod.sync_playwright = lambda: _FakePlaywrightContext(chromium)  # type: ignore[attr-defined]
    pw_mod.sync_api = sync_mod  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "playwright", pw_mod)
    monkeypatch.setitem(sys.modules, "playwright.sync_api", sync_mod)


def _mock_public_dns(monkeypatch: pytest.MonkeyPatch, ip: str = "93.184.216.34") -> None:
    monkeypatch.setattr(
        socket,
        "getaddrinfo",
        lambda host, port, type=0: [
            (socket.AF_INET, socket.SOCK_STREAM, 6, "", (ip, int(port or 80)))
        ],
    )


def test_validate_browser_url_blocks_ssrf_and_unsafe_schemes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    unsafe_urls = (
        "http://127.0.0.1/admin",
        "http://10.0.0.1/internal",
        "http://169.254.169.254/latest/meta-data/",
        "http://[::ffff:127.0.0.1]/secret",
        "file:///etc/passwd",
        "http://user:pass@example.com/",
    )
    for bad_url in unsafe_urls:
        with pytest.raises(PolicyBlockedError):
            _validate_browser_url(bad_url)

    # DNS resolving a hostname to a private IP is also blocked
    monkeypatch.setattr(
        socket,
        "getaddrinfo",
        lambda host, port, type=0: [
            (socket.AF_INET, socket.SOCK_STREAM, 6, "", ("127.0.0.1", int(port or 80)))
        ],
    )
    with pytest.raises(PolicyBlockedError):
        _validate_browser_url("https://rebind.example.com/")

    # Public IP and public DNS pass cleanly
    _validate_browser_url("https://93.184.216.34/page")
    _mock_public_dns(monkeypatch)
    _validate_browser_url("https://quotes.toscrape.com/js/")

    # Local test server allowed ONLY with explicit allow_private_hosts=True
    _validate_browser_url("http://127.0.0.1:8000/test", allow_private_hosts=True)
    # Credentials and file:// remain blocked even when allow_private_hosts=True
    with pytest.raises(PolicyBlockedError):
        _validate_browser_url("file:///etc/passwd", allow_private_hosts=True)
    with pytest.raises(PolicyBlockedError):
        _validate_browser_url("http://user:pass@127.0.0.1:8000/", allow_private_hosts=True)


def test_playwright_renderer_missing_package_and_missing_binary(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _mock_public_dns(monkeypatch)
    target = "https://quotes.toscrape.com/js/"
    renderer = PlaywrightBrowserRenderer(clock=lambda: NOW)

    # 1. Missing playwright package -> BrowserUnavailableError(retryable=False) with install hint
    monkeypatch.delitem(sys.modules, "playwright", raising=False)
    monkeypatch.delitem(sys.modules, "playwright.sync_api", raising=False)
    real_import = builtins.__import__

    def _missing_playwright(
        name: str,
        globals: Mapping[str, object] | None = None,
        locals: Mapping[str, object] | None = None,
        fromlist: Sequence[str] = (),
        level: int = 0,
    ) -> Any:
        if name == "playwright" or name.startswith("playwright."):
            raise ImportError("No module named 'playwright'")
        return real_import(name, globals, locals, fromlist, level)

    monkeypatch.setattr(builtins, "__import__", _missing_playwright)
    with pytest.raises(BrowserUnavailableError) as missing_pkg:
        renderer.render(target, user_agent="FaramirTest/0.1")
    assert missing_pkg.value.url == target
    assert missing_pkg.value.retryable is False
    assert 'pip install "faramir-cli[browser]"' in str(missing_pkg.value)

    # 2. Missing Chromium executable -> BrowserUnavailableError(retryable=False) with binary hint
    monkeypatch.setattr(builtins, "__import__", real_import)
    _install_fake_playwright(
        monkeypatch,
        _FakeChromium(
            launch_error=RuntimeError(
                "BrowserType.launch: Executable doesn't exist at /ms-playwright/chromium"
            )
        ),
    )
    with pytest.raises(BrowserUnavailableError) as missing_bin:
        renderer.render(target, user_agent="FaramirTest/0.1")
    assert missing_bin.value.url == target
    assert missing_bin.value.retryable is False
    assert "playwright install chromium" in str(missing_bin.value)


@pytest.mark.parametrize(
    ("status_code", "expected_exc", "expected_retryable"),
    [
        (401, PolicyBlockedError, None),
        (403, PolicyBlockedError, None),
        (451, PolicyBlockedError, None),
        (402, NeedsPaidApiError, None),
        (429, FetchError, True),
        (500, FetchError, True),
        (404, FetchError, False),
    ],
)
def test_playwright_renderer_http_status_mapping_and_about_blank_fallback(
    monkeypatch: pytest.MonkeyPatch,
    status_code: int,
    expected_exc: type[Exception],
    expected_retryable: bool | None,
) -> None:
    _mock_public_dns(monkeypatch)
    target = "https://quotes.toscrape.com/js/"
    page = _FakePage(status=status_code, final_url="about:blank")
    context = _FakeContext(page)
    browser = _FakeBrowser(context)
    _install_fake_playwright(monkeypatch, _FakeChromium(browser))
    renderer = PlaywrightBrowserRenderer(clock=lambda: NOW)

    with pytest.raises(expected_exc) as exc_info:
        renderer.render(target, user_agent="FaramirTest/0.1")
    err: Any = exc_info.value
    assert err.url == target
    assert err.status_code == status_code
    if expected_retryable is not None:
        assert err.retryable is expected_retryable
    assert page.closed and context.closed and browser.closed


def test_playwright_renderer_route_filtering_robots_redirect_and_body_cap(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _mock_public_dns(monkeypatch)
    target = "https://quotes.toscrape.com/js/"

    # 1. Resource filtering + private IP subrequest + non-HTTP scheme + about:blank fallback
    probes = (
        _FakeRequest(
            "https://quotes.toscrape.com/js/",
            resource_type="document",
            is_navigation=True,
        ),
        _FakeRequest("https://quotes.toscrape.com/static/app.js", resource_type="script"),
        _FakeRequest("https://quotes.toscrape.com/api/quotes", resource_type="fetch"),
        _FakeRequest("https://quotes.toscrape.com/api/more", resource_type="xhr"),
        _FakeRequest("https://quotes.toscrape.com/logo.png", resource_type="image"),
        _FakeRequest("https://quotes.toscrape.com/video.mp4", resource_type="media"),
        _FakeRequest("https://quotes.toscrape.com/font.woff2", resource_type="font"),
        _FakeRequest("https://quotes.toscrape.com/app.css", resource_type="stylesheet"),
        _FakeRequest("data:text/plain;base64,SGk=", resource_type="script"),
        _FakeRequest("http://169.254.169.254/latest/meta-data/", resource_type="fetch"),
    )
    page = _FakePage(
        status=200,
        final_url="about:blank",
        html=RENDERED_HTML,
        settle_error=TimeoutError("networkidle timed out"),
        route_probes=probes,
    )
    context = _FakeContext(page)
    browser = _FakeBrowser(context)
    _install_fake_playwright(monkeypatch, _FakeChromium(browser))

    renderer = PlaywrightBrowserRenderer(clock=lambda: NOW)
    doc = renderer.render(
        target,
        user_agent="FaramirTest/0.1",
        headers={"Accept": "text/html", "User-Agent": "ignored-override"},
    )
    assert doc.url == target
    assert doc.status_code == 200
    assert doc.rendered_by_browser is True
    assert "Rendered quote by JS" in doc.body
    assert context.kwargs["user_agent"] == "FaramirTest/0.1"
    assert context.kwargs["extra_http_headers"] == {"Accept": "text/html"}

    by_url = {r.request.url: r for r in page.route_results}
    for allowed_url in (
        "https://quotes.toscrape.com/js/",
        "https://quotes.toscrape.com/static/app.js",
        "https://quotes.toscrape.com/api/quotes",
        "https://quotes.toscrape.com/api/more",
        "https://quotes.toscrape.com/app.css",
    ):
        assert by_url[allowed_url].continued is True
        assert by_url[allowed_url].aborted is None

    for blocked_url in (
        "https://quotes.toscrape.com/logo.png",
        "https://quotes.toscrape.com/video.mp4",
        "https://quotes.toscrape.com/font.woff2",
        "data:text/plain;base64,SGk=",
        "http://169.254.169.254/latest/meta-data/",
    ):
        assert by_url[blocked_url].aborted == "blockedbyclient"
        assert by_url[blocked_url].continued is False

    # 2. Cross-origin robots-disallowed redirect propagates PolicyBlockedError out of goto
    redirect_page = _FakePage(
        goto_error=RuntimeError("net::ERR_BLOCKED_BY_CLIENT"),
        route_probes=(
            _FakeRequest(
                "https://disallowed.other.example/private",
                resource_type="document",
                is_navigation=True,
            ),
        ),
    )
    _install_fake_playwright(monkeypatch, _FakeChromium(_FakeBrowser(_FakeContext(redirect_page))))
    with pytest.raises(PolicyBlockedError) as robots_err:
        renderer.render(
            target,
            user_agent="FaramirTest/0.1",
            is_url_allowed=lambda u: "disallowed.other.example" not in u,
        )
    assert robots_err.value.url == "https://disallowed.other.example/private"

    # 3. Rendered HTML exceeding max_response_bytes raises FetchError
    huge_page = _FakePage(status=200, html="<html>" + ("A" * 2048) + "</html>")
    _install_fake_playwright(monkeypatch, _FakeChromium(_FakeBrowser(_FakeContext(huge_page))))
    capped_renderer = PlaywrightBrowserRenderer(max_response_bytes=256, clock=lambda: NOW)
    with pytest.raises(FetchError, match="max_response_bytes"):
        capped_renderer.render(target, user_agent="FaramirTest/0.1")


def test_playwright_renderer_cancellation_and_teardown_on_close_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _mock_public_dns(monkeypatch)
    target = "https://quotes.toscrape.com/js/"
    renderer = PlaywrightBrowserRenderer(clock=lambda: NOW)

    # 1. Pre-cancelled token aborts before launching Chromium
    pre_token = CancellationToken()
    pre_token.cancel()
    with pytest.raises(JobCancelledError):
        renderer.render(target, user_agent="FaramirTest/0.1", cancel_token=pre_token)

    # 2. Cancelled mid-goto still closes page, context, and browser even if page.close raises
    mid_token = CancellationToken()
    page = _FakePage(
        goto_error=RuntimeError("Navigation interrupted"),
        close_error=RuntimeError("page already detached"),
        on_goto=mid_token.cancel,
    )
    context = _FakeContext(page)
    browser = _FakeBrowser(context)
    _install_fake_playwright(monkeypatch, _FakeChromium(browser))

    with pytest.raises(JobCancelledError):
        renderer.render(target, user_agent="FaramirTest/0.1", cancel_token=mid_token)
    assert page.closed is True
    assert context.closed is True
    assert browser.closed is True


class _StubPrimaryFetcher:
    def __init__(self, outcome: RawDocument | Exception) -> None:
        self._outcome = outcome
        self.calls: list[str] = []

    def fetch(self, url: str, *, headers: Mapping[str, str] | None = None) -> RawDocument:
        self.calls.append(url)
        if isinstance(self._outcome, Exception):
            raise self._outcome
        return self._outcome


class _StubBrowserRenderer:
    def __init__(self, doc: RawDocument) -> None:
        self._doc = doc
        self.calls: list[dict[str, Any]] = []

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
        self.calls.append(
            {
                "url": url,
                "user_agent": user_agent,
                "headers": headers,
                "cancel_token": cancel_token,
                "is_url_allowed": is_url_allowed,
                "load_more": load_more,
                "capture_json_responses": capture_json_responses,
            }
        )
        return self._doc


class _StubRobotsPolicy:
    def __init__(self, *, allowed: bool = True, delay: float | None = None) -> None:
        self.allowed = allowed
        self.delay = delay
        self.checked_urls: list[str] = []

    def is_allowed(self, url: str, user_agent: str) -> bool:
        self.checked_urls.append(url)
        return self.allowed

    def crawl_delay(self, url: str, user_agent: str) -> float | None:
        return self.delay

    def sitemaps(self, url: str) -> tuple[str, ...]:
        return ()

    def content_signals(self, url: str) -> Mapping[str, str]:
        return {}


class _StubRateLimiter:
    def __init__(self) -> None:
        self.calls: list[tuple[str, float]] = []

    def acquire(self, key: str, min_interval_seconds: float = 0.0) -> None:
        assert isinstance(min_interval_seconds, float)
        self.calls.append((key, min_interval_seconds))


class _StubMemoryStore:
    def __init__(self, playbooks: Mapping[str, SitePlaybook]) -> None:
        self._playbooks = dict(playbooks)

    def load(self, domain: str) -> SitePlaybook | None:
        return self._playbooks.get(domain)

    def record_facts(self, domain: str, **kwargs: Any) -> SitePlaybook | None:
        return self._playbooks.get(domain)

    def record_drift(self, domain: str, **kwargs: Any) -> SitePlaybook | None:
        return self._playbooks.get(domain)

    def list_domains(self) -> tuple[str, ...]:
        return tuple(sorted(self._playbooks))


def test_fallback_fetcher_skips_browser_for_normal_html_304_json_xml_and_errors() -> None:
    target = "https://example.com/feed"
    browser_doc = RawDocument(
        url=target,
        status_code=200,
        content_type="text/html; charset=utf-8",
        body=RENDERED_HTML,
        fetched_at=NOW,
        rendered_by_browser=True,
    )

    non_escalating_docs = (
        RawDocument(
            url=target,
            status_code=200,
            content_type="text/html; charset=utf-8",
            body=NORMAL_HTML,
            fetched_at=NOW,
        ),
        RawDocument(
            url=target,
            status_code=304,
            content_type="text/html",
            body="",
            fetched_at=NOW,
            not_modified=True,
        ),
        RawDocument(
            url=target,
            status_code=200,
            content_type="application/json",
            body=JS_SHELL_HTML,
            fetched_at=NOW,
        ),
        RawDocument(
            url=target,
            status_code=200,
            content_type="application/xml",
            body=JS_SHELL_HTML,
            fetched_at=NOW,
        ),
    )

    for doc in non_escalating_docs:
        renderer = _StubBrowserRenderer(browser_doc)
        limiter = _StubRateLimiter()
        fetcher = FallbackBrowserFetcher(
            primary=_StubPrimaryFetcher(doc),
            browser_renderer=renderer,
            robots_policy=_StubRobotsPolicy(),
            rate_limiter=limiter,
            user_agent="FaramirTest/0.1",
        )
        out = fetcher.fetch(target)
        assert out == doc
        assert renderer.calls == []
        assert limiter.calls == []

    # Compliance guardrail: PolicyBlockedError, NeedsPaidApiError, and FetchError never escalate
    for err in (
        PolicyBlockedError(target, "HTTP 403", status_code=403),
        PolicyBlockedError(target, "HTTP 401", status_code=401),
        PolicyBlockedError(target, "HTTP 451", status_code=451),
        NeedsPaidApiError(target, "HTTP 402", status_code=402),
        FetchError(target, "HTTP 503", status_code=503, retryable=True),
    ):
        renderer = _StubBrowserRenderer(browser_doc)
        fetcher = FallbackBrowserFetcher(
            primary=_StubPrimaryFetcher(err),
            browser_renderer=renderer,
            robots_policy=_StubRobotsPolicy(),
            rate_limiter=_StubRateLimiter(),
            user_agent="FaramirTest/0.1",
        )
        with pytest.raises(type(err)):
            fetcher.fetch(target)
        assert renderer.calls == []


def test_fallback_fetcher_escalates_js_shell_and_uses_memory_fast_path() -> None:
    target = "https://quotes.toscrape.com/js/"
    shell_doc = RawDocument(
        url=target,
        status_code=200,
        content_type="text/html; charset=utf-8",
        body=JS_SHELL_HTML,
        fetched_at=NOW,
    )
    rendered_doc = RawDocument(
        url=target,
        status_code=200,
        content_type="text/html; charset=utf-8",
        body=RENDERED_HTML,
        fetched_at=NOW,
        rendered_by_browser=True,
    )

    # 1. Cold-start escalation acquires rate limit with float 0.0 when crawl_delay is None
    primary = _StubPrimaryFetcher(shell_doc)
    renderer = _StubBrowserRenderer(rendered_doc)
    limiter = _StubRateLimiter()
    robots = _StubRobotsPolicy(allowed=True, delay=None)
    fetcher = FallbackBrowserFetcher(
        primary=primary,
        browser_renderer=renderer,
        robots_policy=robots,
        rate_limiter=limiter,
        user_agent="FaramirTest/0.1",
    )
    out = fetcher.fetch(target)
    assert out.rendered_by_browser is True
    assert primary.calls == [target]
    assert limiter.calls == [("quotes.toscrape.com", 0.0)]
    assert len(renderer.calls) == 1
    assert renderer.calls[0]["url"] == target

    # 2. Fast-path when site memory records requires_js=True skips primary.fetch and obeys robots
    memory_store = _StubMemoryStore(
        {"quotes.toscrape.com": SitePlaybook(domain="quotes.toscrape.com", requires_js=True)}
    )
    fast_primary = _StubPrimaryFetcher(shell_doc)
    fast_renderer = _StubBrowserRenderer(rendered_doc)
    fast_limiter = _StubRateLimiter()
    fast_robots = _StubRobotsPolicy(allowed=True, delay=2.5)
    fast_fetcher = FallbackBrowserFetcher(
        primary=fast_primary,
        browser_renderer=fast_renderer,
        robots_policy=fast_robots,
        rate_limiter=fast_limiter,
        user_agent="FaramirTest/0.1",
        memory_store=memory_store,
    )
    fast_out = fast_fetcher.fetch(target)
    assert fast_out.rendered_by_browser is True
    assert fast_primary.calls == []
    assert fast_robots.checked_urls == [target]
    assert fast_limiter.calls == [("quotes.toscrape.com", 2.5)]
    assert len(fast_renderer.calls) == 1

    # 3. Fast-path blocks when robots.txt disallows
    blocked_robots = _StubRobotsPolicy(allowed=False)
    blocked_renderer = _StubBrowserRenderer(rendered_doc)
    blocked_fetcher = FallbackBrowserFetcher(
        primary=_StubPrimaryFetcher(shell_doc),
        browser_renderer=blocked_renderer,
        robots_policy=blocked_robots,
        rate_limiter=_StubRateLimiter(),
        user_agent="FaramirTest/0.1",
        memory_store=memory_store,
    )
    with pytest.raises(PolicyBlockedError):
        blocked_fetcher.fetch(target)
    assert blocked_renderer.calls == []


def test_build_discovery_service_wraps_fetcher_only_when_allow_browser_fallback_is_true(
    tmp_path: Path,
) -> None:
    with build_discovery_service(
        enable_llm=False,
        memory_dir=tmp_path / "memory",
        allow_browser_fallback=False,
    ) as plain_ctx:
        assert not isinstance(plain_ctx.service._fetcher, FallbackBrowserFetcher)

    with build_discovery_service(
        enable_llm=False,
        memory_dir=tmp_path / "memory",
        allow_browser_fallback=True,
    ) as browser_ctx:
        assert isinstance(browser_ctx.service._fetcher, FallbackBrowserFetcher)

    # SourceConfig defaults allow_browser_fallback to False
    default_src = SourceConfig(
        source_id="plain-site",
        connector_type=ConnectorType.STATIC_HTML,
        base_url="https://example.com/",
    )
    assert default_src.allow_browser_fallback is False


def test_run_single_source_wraps_fetcher_only_when_allow_browser_fallback_is_true(
    tmp_path: Path,
) -> None:
    db_url = f"sqlite:///{(tmp_path / 'faramir.db').as_posix()}"
    plain_src = SourceConfig(
        source_id="plain-src",
        connector_type=ConnectorType.STATIC_HTML,
        base_url="https://example.com/plain",
        allow_browser_fallback=False,
    )
    browser_src = SourceConfig(
        source_id="browser-src",
        connector_type=ConnectorType.STATIC_HTML,
        base_url="https://example.com/js",
        allow_browser_fallback=True,
    )
    cfg = AppConfig(database_url=db_url, sources=(plain_src, browser_src))

    seen_fetchers: dict[str, object] = {}
    with build_container(cfg, memory_dir=tmp_path / "memory") as container:
        ensure_migrations_applied(container.pool)
        assert container.robots is not None
        assert container.rate_limiter is not None
        assert container.browser_renderer is not None
        assert container.memory_store is not None

        orig_create = container.registry.create

        def _spy_create(connector_type: ConnectorType, fetcher: Any) -> Any:
            seen_fetchers[str(len(seen_fetchers))] = fetcher
            return orig_create(connector_type, fetcher)

        container.registry.create = _spy_create  # type: ignore[method-assign]
        container.orchestrator.run_source = (  # type: ignore[method-assign]
            lambda **kwargs: kwargs["connector"]
        )
        run_single_source(container, plain_src)
        run_single_source(container, browser_src)

    assert not isinstance(seen_fetchers["0"], FallbackBrowserFetcher)
    assert isinstance(seen_fetchers["1"], FallbackBrowserFetcher)
