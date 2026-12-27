from __future__ import annotations

import ast
import builtins
import inspect
import socket
import sys
import types
from collections.abc import Callable, Mapping, Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import httpx
import pytest
from pydantic import ValidationError
from typer.testing import CliRunner

from faramir.connectors.discovery import DiscoveryPreview
from faramir.domain import (
    ConnectorType,
    FetchError,
    HttpCacheEntry,
    HttpProfile,
    NeedsPaidApiError,
    PolicyBlockedError,
    RawDocument,
    SourceConfig,
    redact_proxy_url,
)
from faramir.domain.cancellation import CancellationToken
from faramir.domain.exceptions import BrowserUnavailableError, JobCancelledError
from faramir.domain.schemas import ExtractionPreset
from faramir.infrastructure.browser import PlaywrightBrowserRenderer
from faramir.infrastructure.config import AppConfig, load_app_config
from faramir.infrastructure.http import CompliantHttpFetcher, FallbackBrowserFetcher
from faramir.infrastructure.http.curl_cffi_fetcher import (
    CurlCffiHttpFetcher,
    is_curl_cffi_available,
)
from faramir.interfaces.bootstrap import (
    append_source_to_config,
    build_container,
    build_discovery_service,
    build_initial_config_yaml,
    ensure_migrations_applied,
    run_single_source,
)
from faramir.interfaces.cli import app as cli_app
from faramir.interfaces.mcp_server import FaramirMcpService
from faramir.ports import Fetcher

NOW = datetime(2026, 12, 24, 12, 0, tzinfo=UTC)

TURNSTILE_HTML = (
    "<!DOCTYPE html><html><head><title>Just a moment...</title>"
    '<script src="https://challenges.cloudflare.com/turnstile/v0/api.js"></script>'
    '</head><body><div class="cf-turnstile"></div>'
    "<p>Verify you are human</p></body></html>"
)
RENDERED_HTML = (
    "<!DOCTYPE html><html><body>"
    '<article class="post"><h1>Real Content</h1><p>Loaded cleanly by Chromium.</p></article>'
    "</body></html>"
)


class _StubRobots:
    def __init__(self, *, allowed: bool = True, delay: float | None = None) -> None:
        self.allowed = allowed
        self.delay = delay
        self.calls: list[tuple[str, str]] = []

    def is_allowed(self, url: str, user_agent: str) -> bool:
        self.calls.append((url, user_agent))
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
        self.calls.append((key, min_interval_seconds))


class _InMemoryCache:
    def __init__(self) -> None:
        self.entries: dict[str, HttpCacheEntry] = {}

    def get(self, url: str) -> HttpCacheEntry | None:
        return self.entries.get(url)

    def put(self, entry: HttpCacheEntry) -> None:
        self.entries[entry.url] = entry


class _FakeCurlResponse:
    def __init__(
        self,
        status_code: int,
        *,
        body: str = "",
        headers: Mapping[str, str] | None = None,
        encoding: str = "utf-8",
    ) -> None:
        self.status_code = status_code
        self.headers = dict(headers or {})
        self.content = body.encode(encoding)
        self.text = body
        self.encoding = encoding


class _FakeCurlSession:
    def __init__(
        self,
        handler: Callable[[str, dict[str, Any]], _FakeCurlResponse],
    ) -> None:
        self._handler = handler
        self.calls: list[tuple[str, dict[str, Any]]] = []
        self.closed = False

    def get(self, url: str, **kwargs: Any) -> _FakeCurlResponse:
        self.calls.append((url, dict(kwargs)))
        return self._handler(url, kwargs)

    def close(self) -> None:
        self.closed = True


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
    def __init__(self, outcome: RawDocument | Exception) -> None:
        self._outcome = outcome
        self.calls: list[dict[str, Any]] = []

    def render(
        self,
        url: str,
        *,
        user_agent: str,
        headers: Mapping[str, str] | None = None,
        cancel_token: CancellationToken | None = None,
        is_url_allowed: Callable[[str], bool] | None = None,
        load_more: Any = None,
        capture_json_responses: bool = False,
    ) -> RawDocument:
        self.calls.append({"url": url, "user_agent": user_agent, "headers": headers})
        if isinstance(self._outcome, Exception):
            raise self._outcome
        return self._outcome


def _mock_public_dns(monkeypatch: pytest.MonkeyPatch, ip: str = "93.184.216.34") -> None:
    real_getaddrinfo = socket.getaddrinfo

    def _fake_getaddrinfo(host: Any, port: Any, *args: Any, **kwargs: Any) -> Any:
        if host in {"example.com", "shop.example", "proxy.example.com"}:
            return [(socket.AF_INET, socket.SOCK_STREAM, 6, "", (ip, int(port or 443)))]
        return real_getaddrinfo(host, port, *args, **kwargs)

    monkeypatch.setattr(socket, "getaddrinfo", _fake_getaddrinfo)


def test_curl_cffi_fetcher_ssrf_redirect_block_and_allow_redirects_false(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _mock_public_dns(monkeypatch)
    session = _FakeCurlSession(
        lambda url, kw: _FakeCurlResponse(
            302, headers={"Location": "http://127.0.0.1/secret"}
        )
    )
    fetcher = CurlCffiHttpFetcher(
        _StubRobots(allowed=True),
        _StubRateLimiter(),
        session=session,
        clock=lambda: NOW,
    )
    assert isinstance(fetcher, Fetcher)

    with pytest.raises(PolicyBlockedError) as exc_info:
        fetcher.fetch("https://example.com/start")

    assert exc_info.value.block_reason == "ssrf_blocked"
    assert len(session.calls) == 1
    _url, kwargs = session.calls[0]
    assert kwargs["allow_redirects"] is False
    assert kwargs["impersonate"] == "chrome"


def test_curl_cffi_fetcher_robots_disallow_impersonate_ua_and_cache() -> None:
    # 1. robots.txt disallow blocks before hitting curl_cffi session
    session_blocked = _FakeCurlSession(lambda url, kw: _FakeCurlResponse(200, body="never"))
    blocked_fetcher = CurlCffiHttpFetcher(
        _StubRobots(allowed=False),
        _StubRateLimiter(),
        url_validator=lambda u: u,
        session=session_blocked,
    )
    with pytest.raises(PolicyBlockedError) as exc_info:
        blocked_fetcher.fetch("https://example.com/private")
    assert exc_info.value.block_reason == "robots_disallowed"
    assert session_blocked.calls == []

    # 2. impersonate="chrome", FaramirBot UA never sent, Accept-Language set, 304 cache works
    step = 0

    def _handler(url: str, kw: dict[str, Any]) -> _FakeCurlResponse:
        nonlocal step
        step += 1
        if step == 1:
            return _FakeCurlResponse(
                200,
                body="<html>ok</html>",
                headers={
                    "Content-Type": "text/html; charset=utf-8",
                    "ETag": '"v1"',
                    "Last-Modified": "Thu, 24 Dec 2026 00:00:00 GMT",
                },
            )
        return _FakeCurlResponse(304, headers={"ETag": '"v1"'})

    session = _FakeCurlSession(_handler)
    cache = _InMemoryCache()
    fetcher = CurlCffiHttpFetcher(
        _StubRobots(allowed=True),
        _StubRateLimiter(),
        http_cache=cache,
        url_validator=lambda u: u,
        session=session,
        clock=lambda: NOW,
    )
    first = fetcher.fetch(
        "https://example.com/page",
        headers={"User-Agent": "FaramirBot/0.1"},
    )
    assert first.status_code == 200
    assert first.body == "<html>ok</html>"
    sent_headers = session.calls[0][1]["headers"]
    assert all(k.lower() != "user-agent" for k in sent_headers)
    assert sent_headers["Accept-Language"] == "en-US,en;q=0.9"
    assert session.calls[0][1]["impersonate"] == "chrome"
    assert session.calls[0][1]["allow_redirects"] is False

    second = fetcher.fetch("https://example.com/page")
    assert second.status_code == 304
    assert second.not_modified is True
    assert session.calls[1][1]["headers"]["If-None-Match"] == '"v1"'
    assert session.calls[1][1]["headers"]["If-Modified-Since"] == "Thu, 24 Dec 2026 00:00:00 GMT"


def test_curl_cffi_fetcher_proxy_redaction_fast_fail_and_cancellation() -> None:
    proxy_url = "http://alice:supersecret@proxy.example.com:8080"

    def _boom(url: str, kw: dict[str, Any]) -> _FakeCurlResponse:
        raise OSError(f"Proxy tunnel failed via {proxy_url}")

    session = _FakeCurlSession(_boom)
    fetcher = CurlCffiHttpFetcher(
        _StubRobots(allowed=True),
        _StubRateLimiter(),
        proxy_url=proxy_url,
        max_retries=0,
        url_validator=lambda u: u,
        session=session,
    )
    with pytest.raises(FetchError) as exc_info:
        fetcher.fetch("https://example.com/proxy-fail")

    err_text = str(exc_info.value)
    assert "supersecret" not in err_text
    assert "alice" not in err_text
    assert "http://***@proxy.example.com:8080" in err_text
    assert session.calls[0][1]["proxies"] == {"http": proxy_url, "https": proxy_url}

    # fast_fail_waf_statuses aborts 503 after 1 attempt with 0 sleeps and tags block_reason
    sleeps: list[float] = []
    waf_session = _FakeCurlSession(lambda url, kw: _FakeCurlResponse(503))
    waf_fetcher = CurlCffiHttpFetcher(
        _StubRobots(allowed=True),
        _StubRateLimiter(),
        max_retries=3,
        sleep=sleeps.append,
        url_validator=lambda u: u,
        fast_fail_waf_statuses=frozenset({429, 430, 503}),
        session=waf_session,
    )
    with pytest.raises(FetchError) as waf_err:
        waf_fetcher.fetch("https://example.com/amazon-503")
    assert waf_err.value.status_code == 503
    assert waf_err.value.block_reason == "http_503"
    assert len(waf_session.calls) == 1
    assert sleeps == []

    # CancellationToken.cancel() closes underlying curl_cffi session immediately
    token = CancellationToken()
    cancel_session = _FakeCurlSession(lambda url, kw: _FakeCurlResponse(200, body="ok"))
    cancel_fetcher = CurlCffiHttpFetcher(
        _StubRobots(allowed=True),
        _StubRateLimiter(),
        cancel_token=token,
        url_validator=lambda u: u,
        session=cancel_session,
    )
    assert cancel_session.closed is False
    token.cancel()
    assert cancel_session.closed is True
    with pytest.raises(JobCancelledError):
        cancel_fetcher.fetch("https://example.com/cancelled")


def test_curl_cffi_missing_package_raises_clear_install_hint(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    real_import = builtins.__import__

    def _missing_curl_cffi(
        name: str,
        globals: Mapping[str, object] | None = None,
        locals: Mapping[str, object] | None = None,
        fromlist: Sequence[str] = (),
        level: int = 0,
    ) -> Any:
        if name == "curl_cffi" or name.startswith("curl_cffi."):
            raise ImportError("No module named 'curl_cffi'")
        return real_import(name, globals, locals, fromlist, level)

    monkeypatch.delitem(sys.modules, "curl_cffi", raising=False)
    monkeypatch.delitem(sys.modules, "curl_cffi.requests", raising=False)
    monkeypatch.setattr(builtins, "__import__", _missing_curl_cffi)

    assert is_curl_cffi_available() is False
    with pytest.raises(RuntimeError, match="faramir-cli\\[stealth\\]"):
        CurlCffiHttpFetcher(_StubRobots(), _StubRateLimiter())


@pytest.mark.parametrize(
    "primary_outcome",
    [
        FetchError(
            "https://example.com/item",
            "HTTP 503",
            status_code=503,
            block_reason="http_503",
        ),
        FetchError(
            "https://example.com/item",
            "HTTP 429",
            status_code=429,
            block_reason="http_429",
        ),
        FetchError(
            "https://example.com/item",
            "HTTP 430",
            status_code=430,
            block_reason="http_430",
        ),
        PolicyBlockedError(
            "https://example.com/item",
            "HTTP 403",
            status_code=403,
            block_reason="http_403_waf",
        ),
        RawDocument(
            url="https://example.com/item",
            status_code=200,
            content_type="text/html; charset=utf-8",
            body=TURNSTILE_HTML,
            fetched_at=NOW,
        ),
    ],
)
def test_fallback_fetcher_escalates_waf_statuses_and_interstitials(
    primary_outcome: RawDocument | Exception,
) -> None:
    target = "https://example.com/item"
    rendered = RawDocument(
        url=target,
        status_code=200,
        content_type="text/html; charset=utf-8",
        body=RENDERED_HTML,
        fetched_at=NOW,
        rendered_by_browser=True,
    )
    renderer = _StubBrowserRenderer(rendered)
    limiter = _StubRateLimiter()
    fetcher = FallbackBrowserFetcher(
        primary=_StubPrimaryFetcher(primary_outcome),
        browser_renderer=renderer,
        robots_policy=_StubRobots(allowed=True),
        rate_limiter=limiter,
    )
    doc = fetcher.fetch(target)
    assert doc.rendered_by_browser is True
    assert "Real Content" in doc.body
    assert len(renderer.calls) == 1
    assert len(limiter.calls) == 1


@pytest.mark.parametrize(
    "hard_stop_exc",
    [
        PolicyBlockedError(
            "https://example.com/x",
            "Blocked by robots.txt",
            block_reason="robots_disallowed",
        ),
        PolicyBlockedError(
            "https://127.0.0.1/x",
            "Blocked private IP",
            block_reason="ssrf_blocked",
        ),
        PolicyBlockedError(
            "https://example.com/x",
            "HTTP 401",
            status_code=401,
            block_reason="http_401",
        ),
        PolicyBlockedError(
            "https://example.com/x",
            "HTTP 451",
            status_code=451,
            block_reason="http_451",
        ),
        NeedsPaidApiError("https://example.com/x", "HTTP 402 Payment Required", status_code=402),
    ],
)
def test_fallback_fetcher_never_escalates_hard_stops_or_cancelled_token(
    hard_stop_exc: Exception,
) -> None:
    target = "https://example.com/x"
    rendered = RawDocument(
        url=target,
        status_code=200,
        content_type="text/html",
        body=RENDERED_HTML,
        fetched_at=NOW,
        rendered_by_browser=True,
    )
    renderer = _StubBrowserRenderer(rendered)
    fetcher = FallbackBrowserFetcher(
        primary=_StubPrimaryFetcher(hard_stop_exc),
        browser_renderer=renderer,
        robots_policy=_StubRobots(allowed=True),
        rate_limiter=_StubRateLimiter(),
    )
    with pytest.raises(type(hard_stop_exc)):
        fetcher.fetch(target)
    assert renderer.calls == []

    # Cancelled token never escalates to Playwright
    cancelled = CancellationToken()
    cancelled.cancel()
    cancelled_renderer = _StubBrowserRenderer(rendered)
    cancelled_fetcher = FallbackBrowserFetcher(
        primary=_StubPrimaryFetcher(
            FetchError(target, "HTTP 503", status_code=503, block_reason="http_503")
        ),
        browser_renderer=cancelled_renderer,
        robots_policy=_StubRobots(allowed=True),
        rate_limiter=_StubRateLimiter(),
        cancel_token=cancelled,
    )
    with pytest.raises(JobCancelledError):
        cancelled_fetcher.fetch(target)
    assert cancelled_renderer.calls == []


def test_fallback_fetcher_preserves_interstitial_doc_and_combines_waf_errors() -> None:
    target = "https://example.com/turnstile"
    interstitial_doc = RawDocument(
        url=target,
        status_code=200,
        content_type="text/html; charset=utf-8",
        body=TURNSTILE_HTML,
        fetched_at=NOW,
    )
    # 200 OK interstitial + browser unavailable -> preserves original soft-block doc
    fetcher = FallbackBrowserFetcher(
        primary=_StubPrimaryFetcher(interstitial_doc),
        browser_renderer=_StubBrowserRenderer(
            BrowserUnavailableError(target, "Playwright not installed")
        ),
        robots_policy=_StubRobots(allowed=True),
        rate_limiter=_StubRateLimiter(),
    )
    preserved = fetcher.fetch(target)
    assert preserved == interstitial_doc

    # HTTP 503 + browser also fails -> surfaces clear combined error
    waf_fetcher = FallbackBrowserFetcher(
        primary=_StubPrimaryFetcher(
            FetchError(target, "HTTP 503", status_code=503, block_reason="http_503")
        ),
        browser_renderer=_StubBrowserRenderer(
            FetchError(target, "HTTP 503", status_code=503, retryable=True)
        ),
        robots_policy=_StubRobots(allowed=True),
        rate_limiter=_StubRateLimiter(),
    )
    with pytest.raises(FetchError, match="Primary HTTP failed.*browser fallback also failed"):
        waf_fetcher.fetch(target)


def test_httpx_fetcher_tags_block_reasons_and_fast_fails_waf_statuses() -> None:
    def _handler(req: httpx.Request) -> httpx.Response:
        if req.url.path == "/robots.txt":
            return httpx.Response(404)
        if req.url.path == "/waf":
            return httpx.Response(403)
        if req.url.path == "/throttle":
            return httpx.Response(430)
        return httpx.Response(503)

    sleeps: list[float] = []
    client = httpx.Client(transport=httpx.MockTransport(_handler))
    try:
        fetcher = CompliantHttpFetcher(
            client,
            _StubRobots(allowed=True),
            _StubRateLimiter(),
            max_retries=3,
            sleep=sleeps.append,
            url_validator=lambda u: u,
            fast_fail_waf_statuses=frozenset({429, 430, 503}),
        )
        with pytest.raises(PolicyBlockedError) as err_403:
            fetcher.fetch("https://example.com/waf")
        assert err_403.value.status_code == 403
        assert err_403.value.block_reason == "http_403_waf"

        with pytest.raises(FetchError) as err_430:
            fetcher.fetch("https://example.com/throttle")
        assert err_430.value.status_code == 430
        assert err_430.value.block_reason == "http_430"

        with pytest.raises(FetchError) as err_503:
            fetcher.fetch("https://example.com/amazon")
        assert err_503.value.status_code == 503
        assert err_503.value.block_reason == "http_503"
        assert sleeps == []
    finally:
        client.close()


def test_playwright_renderer_hardening_proxy_storage_state_and_redaction(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    _mock_public_dns(monkeypatch)
    state_file = tmp_path / "amazon.json"
    state_file.write_text(
        '{"cookies": [{"name": "sid", "value": "secret_cookie"}]}',
        encoding="utf-8",
    )

    captured_launch: dict[str, Any] = {}
    captured_context: dict[str, Any] = {}
    init_scripts: list[str] = []

    class _Page:
        url = "https://example.com/p"

        def route(self, pattern: str, handler: Any) -> None:
            pass

        def goto(self, url: str, *, wait_until: str, timeout: int) -> Any:
            return types.SimpleNamespace(status=200)

        def wait_for_load_state(self, state: str, *, timeout: int) -> None:
            pass

        def content(self) -> str:
            return RENDERED_HTML

        def close(self) -> None:
            pass

    class _Context:
        def add_init_script(self, script: str) -> None:
            init_scripts.append(script)

        def new_page(self) -> _Page:
            return _Page()

        def close(self) -> None:
            pass

    class _Browser:
        def new_context(self, **kwargs: Any) -> _Context:
            captured_context.update(kwargs)
            return _Context()

        def close(self) -> None:
            pass

    class _Chromium:
        def launch(self, **kwargs: Any) -> _Browser:
            captured_launch.update(kwargs)
            return _Browser()

    class _PW:
        def __enter__(self) -> Any:
            return types.SimpleNamespace(chromium=_Chromium())

        def __exit__(self, *args: Any) -> None:
            pass

    pw_mod = types.ModuleType("playwright")
    sync_mod = types.ModuleType("playwright.sync_api")
    sync_mod.sync_playwright = lambda: _PW()  # type: ignore[attr-defined]
    pw_mod.sync_api = sync_mod  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "playwright", pw_mod)
    monkeypatch.setitem(sys.modules, "playwright.sync_api", sync_mod)

    proxy_url = "http://bob:topsecret@proxy.example.com:8080"
    renderer = PlaywrightBrowserRenderer(
        proxy_url=proxy_url,
        storage_state_path=state_file,
        clock=lambda: NOW,
    )
    doc = renderer.render("https://example.com/p", user_agent="FaramirBot/0.1")
    assert doc.rendered_by_browser is True
    assert captured_launch["args"] == ["--disable-blink-features=AutomationControlled"]
    assert captured_launch["proxy"] == {
        "server": "http://proxy.example.com:8080",
        "username": "bob",
        "password": "topsecret",
    }
    assert captured_context["viewport"] == {"width": 1366, "height": 768}
    assert captured_context["locale"] == "en-US"
    assert "Chrome/" in captured_context["user_agent"]
    assert "HeadlessChrome" not in captured_context["user_agent"]
    assert "FaramirBot" not in captured_context["user_agent"]
    assert captured_context["storage_state"] == str(state_file)
    assert init_scripts == [
        "Object.defineProperty(navigator, 'webdriver', {get: () => undefined});"
    ]

    # Missing storage_state_path fails cleanly before launch
    missing_renderer = PlaywrightBrowserRenderer(storage_state_path=tmp_path / "missing.json")
    with pytest.raises(FetchError, match="storage_state file not found"):
        missing_renderer.render("https://example.com/p", user_agent="FaramirBot/0.1")


def test_source_config_validation_redaction_and_yaml_round_trip(tmp_path: Path) -> None:
    # 1. Valid SourceConfig fields round-trip cleanly via append_source_to_config + load_app_config
    cfg_path = tmp_path / "config.yaml"
    cfg_path.write_text(
        build_initial_config_yaml(connector_types=(ConnectorType.HACKER_NEWS,), keywords=()),
        encoding="utf-8",
    )
    src = SourceConfig(
        source_id="amazon-deals",
        connector_type=ConnectorType.STATIC_HTML,
        base_url="https://example.com/deals",
        allow_browser_fallback=True,
        http_profile=HttpProfile.BROWSER,
        proxy_url="socks5://proxy.example.com:1080",
        storage_state_path="cookies/amazon.json",
    )
    append_source_to_config(config_path=cfg_path, source=src)
    loaded = load_app_config(cfg_path, environ={})
    matched = next(s for s in loaded.sources if s.source_id == "amazon-deals")
    assert matched.http_profile == HttpProfile.BROWSER
    assert matched.proxy_url == "socks5://proxy.example.com:1080"
    assert matched.storage_state_path == "cookies/amazon.json"

    # 2. Invalid proxy_url and storage_state_path rejected by Pydantic validation
    for bad_proxy in (
        "file:///etc/passwd",
        "ftp://proxy.example.com:21",
        "http://",
        "http://proxy.example.com:8080/bad space",
    ):
        with pytest.raises(ValidationError):
            SourceConfig(
                source_id="bad-proxy",
                connector_type=ConnectorType.STATIC_HTML,
                base_url="https://example.com/",
                proxy_url=bad_proxy,
            )

    for bad_state in ("", "   ", "cookies/\x00bad.json"):
        with pytest.raises(ValidationError):
            SourceConfig(
                source_id="bad-state",
                connector_type=ConnectorType.STATIC_HTML,
                base_url="https://example.com/",
                storage_state_path=bad_state,
            )

    # 3. redact_proxy_url strips credentials cleanly
    assert (
        redact_proxy_url("http://alice:supersecret@proxy.example.com:8080")
        == "http://***@proxy.example.com:8080"
    )
    assert (
        redact_proxy_url("socks5://proxy.example.com:1080")
        == "socks5://proxy.example.com:1080"
    )
    assert redact_proxy_url(None) is None


def test_bootstrap_cli_and_mcp_wiring(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    # 1. MCP propose_source must NEVER expose storage_state_path
    propose_params = inspect.signature(FaramirMcpService.propose_source).parameters
    assert "storage_state_path" not in propose_params

    # 2. build_discovery_service uses CurlCffiHttpFetcher for browser profile and browser fallback
    assert is_curl_cffi_available() is True
    with build_discovery_service(
        enable_llm=False,
        http_profile=HttpProfile.BROWSER,
        allow_browser_fallback=False,
    ) as browser_disc:
        assert isinstance(browser_disc.service._fetcher, CurlCffiHttpFetcher)

    with build_discovery_service(
        enable_llm=False,
        http_profile=HttpProfile.POLITE,
        allow_browser_fallback=True,
    ) as fallback_disc:
        assert isinstance(fallback_disc.service._fetcher, FallbackBrowserFetcher)
        assert isinstance(fallback_disc.service._fetcher._primary, CurlCffiHttpFetcher)

    # 3. run_single_source wires CurlCffiHttpFetcher + resolved storage_state_path
    db_url = f"sqlite:///{(tmp_path / 'transport.db').as_posix()}"
    browser_src = SourceConfig(
        source_id="stealth-src",
        connector_type=ConnectorType.STATIC_HTML,
        base_url="https://example.com/stealth",
        allow_browser_fallback=True,
        http_profile=HttpProfile.BROWSER,
        proxy_url="http://proxy.example.com:8080",
        storage_state_path="cookies/site.json",
    )
    cfg = AppConfig(database_url=db_url, sources=(browser_src,))
    captured_fetchers: list[Any] = []
    with build_container(cfg, config_dir=tmp_path) as container:
        ensure_migrations_applied(container.pool)
        orig_create = container.registry.create

        def _spy_create(connector_type: ConnectorType, fetcher: Any) -> Any:
            captured_fetchers.append(fetcher)
            return orig_create(connector_type, fetcher)

        container.registry.create = _spy_create  # type: ignore[method-assign]
        container.orchestrator.run_source = (  # type: ignore[method-assign]
            lambda **kwargs: kwargs["connector"]
        )
        run_single_source(container, browser_src)

    assert len(captured_fetchers) == 1
    wrapped = captured_fetchers[0]
    assert isinstance(wrapped, FallbackBrowserFetcher)
    assert isinstance(wrapped._primary, CurlCffiHttpFetcher)
    assert isinstance(wrapped._browser_renderer, PlaywrightBrowserRenderer)
    assert wrapped._browser_renderer._storage_state_path == (
        tmp_path / "cookies/site.json"
    ).resolve()

    # 4. CLI `faramir add --http-profile browser --proxy ...` persists both flags
    cfg_path = tmp_path / "cli-config.yaml"
    cfg_path.write_text(
        build_initial_config_yaml(connector_types=(ConnectorType.HACKER_NEWS,), keywords=()),
        encoding="utf-8",
    )
    seen_discovery_kwargs: dict[str, Any] = {}

    class _FakeDiscoveryCtx:
        def __init__(self) -> None:
            self.service = types.SimpleNamespace(
                discover=lambda url, **kw: DiscoveryPreview(
                    source_id="stealth-cli-site",
                    connector_type=ConnectorType.RSS_ATOM,
                    base_url=url,
                    sample_mentions=(),
                    contract_passed=True,
                    contract_violations=(),
                    preset=ExtractionPreset.MENTION,
                    needs_manual_selectors=False,
                )
            )

        def __enter__(self) -> _FakeDiscoveryCtx:
            return self

        def __exit__(self, *args: Any) -> None:
            pass

    def _fake_build_discovery(**kwargs: Any) -> _FakeDiscoveryCtx:
        seen_discovery_kwargs.update(kwargs)
        return _FakeDiscoveryCtx()

    monkeypatch.setattr("faramir.interfaces.cli.build_discovery_service", _fake_build_discovery)
    runner = CliRunner()
    result = runner.invoke(
        cli_app,
        [
            "add",
            "https://example.com/feed.xml",
            "--config",
            str(cfg_path),
            "--http-profile",
            "browser",
            "--proxy",
            "http://proxy.example.com:8080",
            "--yes",
            "--no-llm",
        ],
    )
    assert result.exit_code == 0, result.output
    assert seen_discovery_kwargs["http_profile"] == HttpProfile.BROWSER
    assert seen_discovery_kwargs["proxy_url"] == "http://proxy.example.com:8080"

    saved_cfg = load_app_config(cfg_path, environ={})
    added = next(s for s in saved_cfg.sources if s.source_id == "stealth-cli-site")
    assert added.http_profile == HttpProfile.BROWSER
    assert added.proxy_url == "http://proxy.example.com:8080"


def test_curl_cffi_imports_strictly_confined_to_curl_cffi_fetcher() -> None:
    src_root = Path(__file__).resolve().parents[2] / "src" / "faramir"
    allowed_file = (src_root / "infrastructure" / "http" / "curl_cffi_fetcher.py").resolve()

    for py_file in src_root.rglob("*.py"):
        if py_file.resolve() == allowed_file:
            continue
        tree = ast.parse(py_file.read_text(encoding="utf-8"))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    assert alias.name.split(".")[0] != "curl_cffi", f"{py_file}: {alias.name}"
            elif isinstance(node, ast.ImportFrom) and node.module:
                assert node.module.split(".")[0] != "curl_cffi", f"{py_file}: {node.module}"


def test_r31_playwright_spa_hydration_wait_timeout_swallow_and_asset_blocking(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _mock_public_dns(monkeypatch)
    target = "https://example.com/companies"

    class _Req:
        def __init__(self, url: str, resource_type: str, is_nav: bool = False) -> None:
            self.url = url
            self.resource_type = resource_type
            self._is_nav = is_nav

        def is_navigation_request(self) -> bool:
            return self._is_nav

    class _Route:
        def __init__(self, req: _Req) -> None:
            self.request = req
            self.aborted: str | None = None
            self.continued = False

        def abort(self, code: str = "failed") -> None:
            self.aborted = code

        def continue_(self) -> None:
            self.continued = True

    hydrated_html = (
        "<!doctype html><html><body><main>"
        + "".join(
            f'<a class="company-card" href="/companies/co-{i}">Company {i} description text</a>'
            for i in range(15)
        )
        + "</main></body></html>"
    )
    shell_html = '<!doctype html><html><body><div id="root">Loading...</div></body></html>'

    def _run_with_page(*, raise_hydration_timeout: bool) -> tuple[RawDocument, Any]:
        route_results: list[_Route] = []
        wait_fn_calls: list[tuple[str, int]] = []
        wait_timeout_calls: list[int] = []
        hydrated_state = {"done": False}

        probes = (
            _Req(target, "document", is_nav=True),
            _Req("https://example.com/app.js", "script"),
            _Req("https://example.com/app.css", "stylesheet"),
            _Req("https://example.com/api/companies", "xhr"),
            _Req("https://example.com/api/search", "fetch"),
            _Req("https://example.com/logo.png", "image"),
            _Req("https://example.com/clip.mp4", "media"),
            _Req("https://example.com/font.woff2", "font"),
        )

        class _SpaPage:
            url = target

            def __init__(self) -> None:
                self._handler: Any = None

            def route(self, pattern: str, handler: Any) -> None:
                self._handler = handler

            def goto(self, url: str, *, wait_until: str, timeout: int) -> Any:
                for req in probes:
                    route = _Route(req)
                    self._handler(route)
                    route_results.append(route)
                return types.SimpleNamespace(status=200)

            def wait_for_load_state(self, state: str, *, timeout: int) -> None:
                return None

            def wait_for_function(self, expression: str, *, timeout: int) -> None:
                wait_fn_calls.append((expression, timeout))
                if raise_hydration_timeout:
                    raise TimeoutError("Page.wait_for_function: Timeout exceeded")
                hydrated_state["done"] = True

            def wait_for_timeout(self, ms: int) -> None:
                wait_timeout_calls.append(ms)

            def content(self) -> str:
                return hydrated_html if hydrated_state["done"] else shell_html

            def close(self) -> None:
                return None

        page = _SpaPage()

        class _Ctx:
            def new_page(self) -> _SpaPage:
                return page

            def close(self) -> None:
                return None

        class _Browser:
            def new_context(self, **kwargs: Any) -> _Ctx:
                return _Ctx()

            def close(self) -> None:
                return None

        class _Chromium:
            def launch(self, **kwargs: Any) -> _Browser:
                return _Browser()

        class _PW:
            def __enter__(self) -> Any:
                return types.SimpleNamespace(chromium=_Chromium())

            def __exit__(self, *args: Any) -> None:
                return None

        pw_mod = types.ModuleType("playwright")
        sync_mod = types.ModuleType("playwright.sync_api")
        sync_mod.sync_playwright = lambda: _PW()  # type: ignore[attr-defined]
        pw_mod.sync_api = sync_mod  # type: ignore[attr-defined]
        monkeypatch.setitem(sys.modules, "playwright", pw_mod)
        monkeypatch.setitem(sys.modules, "playwright.sync_api", sync_mod)

        renderer = PlaywrightBrowserRenderer(nav_timeout_ms=10_000, clock=lambda: NOW)
        doc = renderer.render(target, user_agent="FaramirBot/0.1")
        return doc, (route_results, wait_fn_calls, wait_timeout_calls)

    # 1. Pre-hydration shell triggers bounded wait_for_function + 400ms settle; stylesheet allowed
    doc_ok, (routes, fn_calls, settle_calls) = _run_with_page(raise_hydration_timeout=False)
    assert "Company 14" in doc_ok.body
    assert len(fn_calls) == 1
    assert 0 < fn_calls[0][1] <= 6_000
    assert settle_calls == [400]
    by_type = {r.request.resource_type: r for r in routes}
    for allowed_type in ("document", "script", "stylesheet", "xhr", "fetch"):
        assert by_type[allowed_type].continued is True
        assert by_type[allowed_type].aborted is None
    for blocked_type in ("image", "media", "font"):
        assert by_type[blocked_type].aborted == "blockedbyclient"
        assert by_type[blocked_type].continued is False

    # 2. TimeoutError on optional hydration wait is swallowed gracefully
    doc_timeout, (_routes2, fn_calls2, settle_calls2) = _run_with_page(
        raise_hydration_timeout=True
    )
    assert doc_timeout.body == shell_html
    assert len(fn_calls2) == 1
    assert settle_calls2 == []


def test_r31_curl_cffi_streaming_max_bytes_aborts_mid_stream_without_content_length() -> None:
    chunks_yielded = 0
    closed_flag = {"closed": False}

    class _StreamingCurlResponse:
        status_code = 200
        headers = {"Content-Type": "text/html; charset=utf-8"}
        encoding = "utf-8"

        def iter_content(self, chunk_size: int = 65_536) -> Any:
            nonlocal chunks_yielded
            for chunk in (b"a" * 30, b"b" * 30, b"c" * 30):
                chunks_yielded += 1
                yield chunk

        def close(self) -> None:
            closed_flag["closed"] = True

    session = _FakeCurlSession(lambda url, kw: _StreamingCurlResponse())  # type: ignore[arg-type,return-value]
    fetcher = CurlCffiHttpFetcher(
        _StubRobots(allowed=True),
        _StubRateLimiter(),
        max_response_bytes=50,
        url_validator=lambda u: u,
        session=session,
    )
    with pytest.raises(FetchError, match="max_response_bytes") as exc_info:
        fetcher.fetch("https://example.com/huge-stream")

    assert exc_info.value.retryable is False
    assert session.calls[0][1]["stream"] is True
    assert chunks_yielded == 2  # Aborted mid-stream before consuming chunk 3
    assert closed_flag["closed"] is True


def test_r33_playwright_large_ssr_networkidle_skeleton_and_scroll_nudge(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _mock_public_dns(monkeypatch)
    target = "https://example.com/collections/wallets"

    large_ssr_header_links = "".join(
        f'<a href="/nav/cat-{i}">Category {i}</a>' for i in range(40)
    )
    initial_large_html = (
        f"<!doctype html><html><body><header>{large_ssr_header_links}</header>"
        '<main><div class="product-skeleton animate-pulse">Loading...</div>'
        + ("<p>SSR marketing copy for wallet collection.</p>" * 20)
        + "</main></body></html>"
    )
    hydrated_after_scroll_html = (
        f"<!doctype html><html><body><header>{large_ssr_header_links}</header>"
        "<main>"
        + "".join(
            f'<div class="wallet-card"><a href="/products/wallet-{i}">Wallet {i}</a>'
            f"<span>$95.00</span></div>"
            for i in range(8)
        )
        + "</main></body></html>"
    )

    def _run_large_ssr(*, raise_timeouts: bool) -> tuple[RawDocument, dict[str, Any]]:
        log: dict[str, Any] = {
            "load_states": [],
            "wait_fns": [],
            "evals": [],
            "timeouts": [],
            "scrolled": False,
        }

        class _LargeSsrPage:
            url = target

            def route(self, pattern: str, handler: Any) -> None:
                return None

            def goto(self, url: str, *, wait_until: str, timeout: int) -> Any:
                return types.SimpleNamespace(status=200)

            def wait_for_load_state(self, state: str, *, timeout: int) -> None:
                log["load_states"].append((state, timeout))
                if raise_timeouts:
                    raise TimeoutError("wait_for_load_state timeout")

            def evaluate(self, script: str) -> Any:
                log["evals"].append(script)
                if "querySelectorAll" in script:
                    return {"skeletons": 1, "links": 40}
                if "window.scrollTo" in script:
                    log["scrolled"] = True
                return None

            def wait_for_function(self, expression: str, *, timeout: int) -> None:
                log["wait_fns"].append((expression, timeout))
                if raise_timeouts:
                    raise TimeoutError("wait_for_function timeout")

            def wait_for_timeout(self, ms: int) -> None:
                log["timeouts"].append(ms)
                if raise_timeouts:
                    raise TimeoutError("wait_for_timeout timeout")

            def content(self) -> str:
                return hydrated_after_scroll_html if log["scrolled"] else initial_large_html

            def close(self) -> None:
                return None

        page = _LargeSsrPage()

        class _Ctx:
            def new_page(self) -> _LargeSsrPage:
                return page

            def close(self) -> None:
                return None

        class _Browser:
            def new_context(self, **kwargs: Any) -> _Ctx:
                return _Ctx()

            def close(self) -> None:
                return None

        class _Chromium:
            def launch(self, **kwargs: Any) -> _Browser:
                return _Browser()

        class _PW:
            def __enter__(self) -> Any:
                return types.SimpleNamespace(chromium=_Chromium())

            def __exit__(self, *args: Any) -> None:
                return None

        pw_mod = types.ModuleType("playwright")
        sync_mod = types.ModuleType("playwright.sync_api")
        sync_mod.sync_playwright = lambda: _PW()  # type: ignore[attr-defined]
        pw_mod.sync_api = sync_mod  # type: ignore[attr-defined]
        monkeypatch.setitem(sys.modules, "playwright", pw_mod)
        monkeypatch.setitem(sys.modules, "playwright.sync_api", sync_mod)

        renderer = PlaywrightBrowserRenderer(
            nav_timeout_ms=15_000,
            settle_timeout_ms=5_000,
            clock=lambda: NOW,
        )
        return renderer.render(target, user_agent="FaramirBot/0.1"), log

    # 1. Normal large SSR page runs bounded networkidle (<=4000ms), skeleton wait, and scroll nudge
    doc_ok, log_ok = _run_large_ssr(raise_timeouts=False)
    assert "Wallet 7" in doc_ok.body
    assert len(log_ok["load_states"]) == 2
    assert log_ok["load_states"][0][0] == "networkidle"
    assert 0 < log_ok["load_states"][0][1] <= 4_000
    assert log_ok["load_states"][1][0] == "networkidle"
    assert 0 < log_ok["load_states"][1][1] <= 1_500
    assert len(log_ok["wait_fns"]) == 1
    assert 0 < log_ok["wait_fns"][0][1] <= 3_000
    assert any("window.scrollTo" in s for s in log_ok["evals"])
    assert log_ok["timeouts"] == [500]

    # 2. TimeoutErrors on networkidle, skeleton wait, and post-scroll settle are swallowed cleanly
    doc_to, log_to = _run_large_ssr(raise_timeouts=True)
    assert doc_to.rendered_by_browser is True
    assert "Wallet 7" in doc_to.body
    assert len(log_to["load_states"]) == 2
    assert len(log_to["wait_fns"]) == 1
    assert any("window.scrollTo" in s for s in log_to["evals"])
