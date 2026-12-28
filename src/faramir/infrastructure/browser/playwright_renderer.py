from __future__ import annotations

import asyncio
import contextlib
import inspect
import re
import sys
import threading
import time
from collections.abc import Callable, Mapping
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from urllib.parse import unquote, urlsplit

from faramir.domain.cancellation import CancellationToken
from faramir.domain.exceptions import (
    BrowserUnavailableError,
    FetchError,
    JobCancelledError,
    NeedsPaidApiError,
    PolicyBlockedError,
)
from faramir.domain.models import (
    CapturedJsonResponse,
    RawDocument,
    redact_proxy_url,
    validate_http_url,
    validate_proxy_url,
    validate_storage_state_path,
)
from faramir.domain.selectors import LoadMoreSpec
from faramir.infrastructure.http.ssrf import is_unsafe_ip, validate_public_http_url

_MAX_CAPTURED_JSON_RESPONSES = 15
_MAX_CANDIDATE_JSON_HANDLES = 25
_MAX_CAPTURED_JSON_BYTES = 524_288
_BLOCKED_RESOURCE_TYPES: frozenset[str] = frozenset({"image", "media", "font"})
_SPA_HYDRATION_MAX_WAIT_SECONDS = 6.0
_SPA_POST_HYDRATION_SETTLE_MS = 400
_SPA_SHELL_MIN_LINKS = 10
_SPA_SHELL_MIN_TEXT_CHARS = 400
_POST_LOAD_NETWORKIDLE_CAP_MS = 4_000
_SKELETON_WAIT_CAP_MS = 3_000
_SCROLL_NUDGE_NETWORKIDLE_CAP_MS = 1_500
_SCROLL_NUDGE_SETTLE_MS = 500
_SKELETON_SELECTOR_CSS = (
    '[aria-busy="true"], .animate-pulse, [class*="skeleton"], [class*="shimmer"]'
)
_SKELETON_MARKER_RE = re.compile(
    r'(?:aria-busy\s*=\s*["\']true["\']|animate-pulse|skeleton|shimmer)',
    re.IGNORECASE,
)
_COUNT_SKELETONS_AND_LINKS_JS = (
    "() => ({"
    f"  skeletons: document.querySelectorAll('{_SKELETON_SELECTOR_CSS}').length,"
    "  links: document.querySelectorAll('a[href]').length"
    "})"
)
_SCROLL_NUDGE_JS = "window.scrollTo(0, Math.min(900, document.body.scrollHeight))"
_SPA_HYDRATION_JS = (
    "() => {"
    "  const links = document.querySelectorAll('a[href]').length;"
    "  if (links >= 12) return true;"
    "  const textLen = (document.body && document.body.innerText"
    "    ? document.body.innerText.trim().length : 0);"
    "  return textLen >= 600 && links >= 5;"
    "}"
)
_BODY_SLICE_RE = re.compile(r"<body\b[^>]*>(.*)</body\s*>", re.IGNORECASE | re.DOTALL)
_SCRIPT_STYLE_RE = re.compile(
    r"<(script|style|noscript)\b[^>]*>.*?</\1\s*>",
    re.IGNORECASE | re.DOTALL,
)
_ANCHOR_HREF_RE = re.compile(
    r"""<a\b[^>]*\bhref\s*=\s*(?:"([^"]+)"|'([^']+)'|([^\s>]+))""",
    re.IGNORECASE,
)
_HTML_TAG_RE = re.compile(r"<[^>]+>")
_STRIPPED_EXTRA_HEADERS: frozenset[str] = frozenset(
    {"user-agent", "if-none-match", "if-modified-since"}
)
_CHROMIUM_HARDENING_ARGS: tuple[str, ...] = ("--disable-blink-features=AutomationControlled",)
_WEBDRIVER_INIT_SCRIPT = (
    "Object.defineProperty(navigator, 'webdriver', {get: () => undefined});"
)
_DEFAULT_VIEWPORT: dict[str, int] = {"width": 1366, "height": 768}
_DEFAULT_LOCALE = "en-US"
_POLICY_BLOCK_REASON: dict[int, str] = {
    401: "http_401",
    403: "http_403_waf",
    451: "http_451",
}
_FETCH_BLOCK_REASON: dict[int, str] = {
    429: "http_429",
    430: "http_430",
    503: "http_503",
}
_SECRET_URL_RE = re.compile(r"([a-zA-Z][a-zA-Z0-9+.-]*://)([^/\s@]+@)")
_MISSING_EXTRA_HINT = (
    'Playwright browser extra is not installed. Run: pip install "faramir-cli[browser]" '
    "&& playwright install chromium"
)
_MISSING_BINARY_HINT = (
    "Playwright Chromium binary is missing. Run: playwright install chromium"
)


def _default_chrome_user_agent() -> str:
    if sys.platform == "darwin":
        platform_token = "Macintosh; Intel Mac OS X 10_15_7"
    elif sys.platform.startswith("linux"):
        platform_token = "X11; Linux x86_64"
    else:
        platform_token = "Windows NT 10.0; Win64; x64"
    return (
        f"Mozilla/5.0 ({platform_token}) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
    )


def _resolve_browser_user_agent(user_agent: str) -> str:
    cleaned = user_agent.strip()
    lowered = cleaned.lower()
    if not cleaned or "headlesschrome" in lowered or lowered.startswith("faramirbot"):
        return _default_chrome_user_agent()
    return cleaned


def _parse_playwright_proxy(proxy_url: str) -> dict[str, str]:
    parsed = urlsplit(proxy_url)
    host = parsed.hostname or ""
    host_part = f"[{host}]" if ":" in host else host
    port_part = f":{parsed.port}" if parsed.port is not None else ""
    cfg: dict[str, str] = {"server": f"{parsed.scheme.lower()}://{host_part}{port_part}"}
    if parsed.username is not None:
        cfg["username"] = unquote(parsed.username)
    if parsed.password is not None:
        cfg["password"] = unquote(parsed.password)
    return cfg


def _redact_error_text(text: str, proxy_url: str | None) -> str:
    redacted = text
    if proxy_url:
        safe_proxy = redact_proxy_url(proxy_url)
        if safe_proxy is not None:
            redacted = redacted.replace(proxy_url, safe_proxy)
        parsed = urlsplit(proxy_url)
        if parsed.password:
            redacted = redacted.replace(parsed.password, "***")
            unquoted_pw = unquote(parsed.password)
            if unquoted_pw:
                redacted = redacted.replace(unquoted_pw, "***")
    return _SECRET_URL_RE.sub(r"\1***@", redacted)


def _supports_kwarg(fn: Any, kwarg: str) -> bool:
    try:
        params = inspect.signature(fn).parameters
    except (TypeError, ValueError):
        return False
    if kwarg in params:
        return True
    return any(p.kind == inspect.Parameter.VAR_KEYWORD for p in params.values())


def _origin(url: str) -> tuple[str, str, int]:
    parsed = urlsplit(url)
    scheme = parsed.scheme.lower()
    host = (parsed.hostname or "").lower()
    port = parsed.port if parsed.port is not None else (443 if scheme == "https" else 80)
    return (scheme, host, port)


def _is_unsafe_ip(raw_ip: str) -> bool:
    return is_unsafe_ip(raw_ip)


def _validate_browser_url(url: str, *, allow_private_hosts: bool = False) -> None:
    """Reject non-HTTP(S), credentialed, or private/loopback/link-local browser targets."""
    validate_public_http_url(url, allow_private_hosts=allow_private_hosts)


def _to_playwright_selector(expr: str) -> str:
    """Translate a prefixed Faramir HTML selector into Playwright's selector syntax."""
    prefix, sep, body = expr.partition(":")
    query = body.strip()
    if sep != ":" or not query:
        return expr.strip()
    if prefix == "xpath":
        return f"xpath={query}"
    if prefix == "css":
        return query
    return expr.strip()


def _filter_extra_headers(headers: Mapping[str, str] | None) -> dict[str, str]:
    if not headers:
        return {}
    return {
        k: v
        for k, v in headers.items()
        if k.strip().lower() not in _STRIPPED_EXTRA_HEADERS
    }


def _check_http_status(final_url: str, status: int) -> None:
    if status in _POLICY_BLOCK_REASON:
        raise PolicyBlockedError(
            final_url,
            f"HTTP {status}",
            status_code=status,
            block_reason=_POLICY_BLOCK_REASON[status],
        )
    if status == 402:
        raise NeedsPaidApiError(final_url, "HTTP 402 Payment Required", status_code=402)
    if status >= 400:
        raise FetchError(
            final_url,
            f"HTTP {status}",
            status_code=status,
            retryable=(status == 429 or status >= 500),
            block_reason=_FETCH_BLOCK_REASON.get(status),
        )


def _is_pre_hydration_shell(html: str) -> bool:
    """Detect minimal SPA shells (< 10 non-empty <a href> in <body> or < 400 body text chars)."""
    if not html or not html.strip():
        return True
    body_match = _BODY_SLICE_RE.search(html)
    body_html = body_match.group(1) if body_match is not None else html
    stripped_body = _SCRIPT_STYLE_RE.sub(" ", body_html)

    link_count = 0
    for match in _ANCHOR_HREF_RE.finditer(stripped_body):
        href = (match.group(1) or match.group(2) or match.group(3) or "").strip()
        if href and href != "#":
            link_count += 1
            if link_count >= _SPA_SHELL_MIN_LINKS:
                break
    if link_count < _SPA_SHELL_MIN_LINKS:
        return True

    visible_text = " ".join(_HTML_TAG_RE.sub(" ", stripped_body).split())
    return len(visible_text) < _SPA_SHELL_MIN_TEXT_CHARS


def _is_missing_executable_error(exc: Exception) -> bool:
    text = str(exc).lower()
    return "executable doesn't exist" in text or "playwright install" in text


def _is_json_content_type(content_type: str) -> bool:
    lowered = content_type.lower()
    return "application/json" in lowered or "+json" in lowered


def _parse_optional_content_length(raw_value: str | None) -> int | None:
    if not raw_value:
        return None
    stripped = raw_value.strip()
    if stripped.isascii() and stripped.isdigit():
        return int(stripped)
    return None


def _normalized_response_headers(response: Any) -> dict[str, str]:
    raw_headers = getattr(response, "headers", None)
    if not isinstance(raw_headers, Mapping):
        return {}
    return {str(k).strip().lower(): str(v) for k, v in raw_headers.items()}


def _drain_captured_json_responses(
    candidate_handles: list[tuple[Any, str, int, str]],
    *,
    cancel_token: CancellationToken | None,
) -> tuple[CapturedJsonResponse, ...]:
    captured: list[CapturedJsonResponse] = []
    for resp_obj, resp_url, resp_status, resp_ctype in candidate_handles:
        if len(captured) >= _MAX_CAPTURED_JSON_RESPONSES:
            break
        if cancel_token is not None:
            cancel_token.raise_if_cancelled()
        try:
            raw_bytes = resp_obj.body()
        except Exception:
            continue
        if not isinstance(raw_bytes, (bytes, bytearray)):
            continue
        if len(raw_bytes) == 0 or len(raw_bytes) > _MAX_CAPTURED_JSON_BYTES:
            continue
        body_text = bytes(raw_bytes).decode("utf-8", errors="replace")
        with contextlib.suppress(Exception):
            captured.append(
                CapturedJsonResponse(
                    url=resp_url,
                    status_code=resp_status,
                    content_type=resp_ctype,
                    body=body_text,
                )
            )
    return tuple(captured)


class _PlaywrightCancelHandle:
    """Thread-safe cancellation hook closing Playwright's browser on its event loop."""

    def __init__(self, browser: Any) -> None:
        self._browser = browser
        self._closed = False
        self._lock = threading.Lock()

    def close(self) -> None:
        with self._lock:
            if self._closed:
                return
            self._closed = True
        loop = getattr(self._browser, "_loop", None)
        impl = getattr(self._browser, "_impl_obj", None)
        close_coro = getattr(impl, "close", None)
        if loop is None or not callable(close_coro):
            return

        def _schedule_close() -> None:
            with contextlib.suppress(Exception):
                coro = (
                    close_coro(reason="Cancelled by operator")
                    if _supports_kwarg(close_coro, "reason")
                    else close_coro()
                )
                asyncio.ensure_future(coro)

        with contextlib.suppress(Exception):
            if not loop.is_closed():
                loop.call_soon_threadsafe(_schedule_close)


class PlaywrightBrowserRenderer:
    """Lazy, SSRF-guarded synchronous Playwright Chromium renderer."""

    def __init__(
        self,
        *,
        max_concurrent_browsers: int = 1,
        browser_semaphore: threading.Semaphore | None = None,
        nav_timeout_ms: int = 15_000,
        settle_timeout_ms: int = 5_000,
        max_response_bytes: int = 5 * 1024 * 1024,
        allow_private_hosts: bool = False,
        proxy_url: str | None = None,
        storage_state_path: Path | str | None = None,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        if max_concurrent_browsers < 1:
            raise ValueError("max_concurrent_browsers must be >= 1")
        if nav_timeout_ms < 1:
            raise ValueError("nav_timeout_ms must be >= 1")
        if settle_timeout_ms < 0:
            raise ValueError("settle_timeout_ms must be >= 0")
        if max_response_bytes < 1:
            raise ValueError("max_response_bytes must be >= 1")
        self._semaphore = (
            browser_semaphore
            if browser_semaphore is not None
            else threading.Semaphore(max_concurrent_browsers)
        )
        self._nav_timeout_ms = nav_timeout_ms
        self._settle_timeout_ms = settle_timeout_ms
        self._max_response_bytes = max_response_bytes
        self._allow_private_hosts = allow_private_hosts
        self._proxy_url = validate_proxy_url(proxy_url)
        if isinstance(storage_state_path, Path):
            validate_storage_state_path(str(storage_state_path))
            self._storage_state_path: Path | None = storage_state_path
        elif storage_state_path is not None:
            validated_path = validate_storage_state_path(storage_state_path)
            self._storage_state_path = Path(validated_path) if validated_path is not None else None
        else:
            self._storage_state_path = None
        self._clock: Callable[[], datetime] = clock or (lambda: datetime.now(UTC))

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
        """Render url in an isolated headless Chromium context on the caller thread."""
        if cancel_token is not None:
            cancel_token.raise_if_cancelled()

        _validate_browser_url(url, allow_private_hosts=self._allow_private_hosts)
        if self._storage_state_path is not None and not self._storage_state_path.is_file():
            raise FetchError(
                url,
                f"Playwright storage_state file not found: {self._storage_state_path.name}",
                retryable=False,
            )

        try:
            from playwright.sync_api import sync_playwright
        except ImportError as exc:
            raise BrowserUnavailableError(url, _MISSING_EXTRA_HINT) from exc

        extra_headers = _filter_extra_headers(headers)
        initial_origin = _origin(url)

        if cancel_token is None:
            self._semaphore.acquire()
        else:
            while not self._semaphore.acquire(timeout=0.1):
                cancel_token.raise_if_cancelled()
        try:
            if cancel_token is not None:
                cancel_token.raise_if_cancelled()
            return self._render_with_playwright(
                sync_playwright=sync_playwright,
                url=url,
                user_agent=user_agent,
                extra_headers=extra_headers,
                initial_origin=initial_origin,
                cancel_token=cancel_token,
                is_url_allowed=is_url_allowed,
                load_more=load_more,
                capture_json_responses=capture_json_responses,
            )
        finally:
            self._semaphore.release()

    def _run_load_more(
        self,
        *,
        page: Any,
        load_more: LoadMoreSpec,
        cancel_token: CancellationToken | None,
    ) -> bool:
        steps_completed = 0
        last_grew = False
        pw_selector = (
            _to_playwright_selector(load_more.button_selector)
            if load_more.button_selector is not None
            else None
        )
        for _ in range(load_more.max_steps):
            if cancel_token is not None:
                cancel_token.raise_if_cancelled()
            before_len = len(str(page.content()))
            if load_more.mode == "click":
                if pw_selector is None:
                    break
                locator = page.locator(pw_selector).first
                if int(locator.count()) == 0 or not bool(locator.is_visible()):
                    last_grew = False
                    break
                try:
                    locator.click(timeout=5_000)
                except Exception:
                    if cancel_token is not None and cancel_token.is_cancelled:
                        raise JobCancelledError("Cancelled by operator") from None
                    last_grew = False
                    break
                page.wait_for_timeout(load_more.wait_ms)
            else:
                page.evaluate("window.scrollTo(0, document.body.scrollHeight)")
                page.wait_for_timeout(load_more.wait_ms)

            if cancel_token is not None:
                cancel_token.raise_if_cancelled()
            after_len = len(str(page.content()))
            steps_completed += 1
            last_grew = after_len > before_len
            if not last_grew:
                break

        return steps_completed == load_more.max_steps and last_grew

    def _render_with_playwright(
        self,
        *,
        sync_playwright: Any,
        url: str,
        user_agent: str,
        extra_headers: dict[str, str],
        initial_origin: tuple[str, str, int],
        cancel_token: CancellationToken | None,
        is_url_allowed: Callable[[str], bool] | None,
        load_more: LoadMoreSpec | None = None,
        capture_json_responses: bool = False,
    ) -> RawDocument:
        blocked_errors: list[PolicyBlockedError] = []
        candidate_handles: list[tuple[Any, str, int, str]] = []

        def _handle_response(response: Any) -> None:
            if len(candidate_handles) >= _MAX_CANDIDATE_JSON_HANDLES:
                return
            try:
                method = str(response.request.method).upper()
                status_code = int(response.status)
            except Exception:
                return
            if method != "GET" or not (200 <= status_code < 300):
                return
            resp_headers = _normalized_response_headers(response)
            content_type = resp_headers.get("content-type", "")
            if not _is_json_content_type(content_type):
                return
            content_length = _parse_optional_content_length(resp_headers.get("content-length"))
            if content_length is not None and content_length > _MAX_CAPTURED_JSON_BYTES:
                return
            resp_url = str(getattr(response, "url", "") or "")
            try:
                validate_public_http_url(
                    resp_url, allow_private_hosts=self._allow_private_hosts
                )
            except Exception:
                return
            candidate_handles.append((response, resp_url, status_code, content_type))

        def _handle_route(route: Any) -> None:
            request = route.request
            req_url = str(request.url)
            resource_type = str(request.resource_type).lower()
            is_nav_doc = bool(request.is_navigation_request()) and resource_type == "document"
            scheme = urlsplit(req_url).scheme.lower()

            if scheme not in {"http", "https"}:
                if is_nav_doc:
                    blocked_errors.append(
                        PolicyBlockedError(
                            req_url,
                            f"Disallowed URL scheme: {scheme or 'unknown'}",
                            block_reason="ssrf_blocked",
                        )
                    )
                route.abort("blockedbyclient")
                return

            if resource_type in _BLOCKED_RESOURCE_TYPES:
                route.abort("blockedbyclient")
                return

            try:
                _validate_browser_url(req_url, allow_private_hosts=self._allow_private_hosts)
            except PolicyBlockedError as exc:
                if is_nav_doc:
                    blocked_errors.append(
                        exc
                        if exc.block_reason is not None
                        else PolicyBlockedError(
                            exc.url,
                            exc.reason,
                            status_code=exc.status_code,
                            block_reason="ssrf_blocked",
                        )
                    )
                route.abort("blockedbyclient")
                return
            except FetchError:
                route.abort("blockedbyclient")
                return

            if (
                is_nav_doc
                and _origin(req_url) != initial_origin
                and is_url_allowed is not None
                and not is_url_allowed(req_url)
            ):
                blocked_errors.append(
                    PolicyBlockedError(
                        req_url, "Blocked by robots.txt", block_reason="robots_disallowed"
                    )
                )
                route.abort("blockedbyclient")
                return

            route.continue_()

        proxy_cfg = _parse_playwright_proxy(self._proxy_url) if self._proxy_url else None
        effective_ua = _resolve_browser_user_agent(user_agent)

        with sync_playwright() as pw:
            browser: Any = None
            context: Any = None
            page: Any = None
            cancel_handle: _PlaywrightCancelHandle | None = None
            try:
                launch_kwargs: dict[str, Any] = {"headless": True}
                if _supports_kwarg(pw.chromium.launch, "args"):
                    launch_kwargs["args"] = list(_CHROMIUM_HARDENING_ARGS)
                if proxy_cfg is not None and _supports_kwarg(pw.chromium.launch, "proxy"):
                    launch_kwargs["proxy"] = proxy_cfg
                try:
                    browser = pw.chromium.launch(**launch_kwargs)
                except Exception as exc:
                    if cancel_token is not None and cancel_token.is_cancelled:
                        raise JobCancelledError("Cancelled by operator") from exc
                    if _is_missing_executable_error(exc):
                        raise BrowserUnavailableError(url, _MISSING_BINARY_HINT) from exc
                    safe_msg = _redact_error_text(str(exc), self._proxy_url)
                    raise FetchError(
                        url, f"Failed to launch Chromium: {safe_msg}", retryable=False
                    ) from exc

                if cancel_token is not None:
                    cancel_handle = _PlaywrightCancelHandle(browser)
                    cancel_token.register(cancel_handle)
                    cancel_token.raise_if_cancelled()

                context_kwargs: dict[str, Any] = {
                    "user_agent": effective_ua,
                    "ignore_https_errors": False,
                    "viewport": dict(_DEFAULT_VIEWPORT),
                    "locale": _DEFAULT_LOCALE,
                }
                if extra_headers:
                    context_kwargs["extra_http_headers"] = extra_headers
                if proxy_cfg is not None:
                    context_kwargs["proxy"] = proxy_cfg
                if self._storage_state_path is not None:
                    context_kwargs["storage_state"] = str(self._storage_state_path)
                context = browser.new_context(**context_kwargs)
                add_init_script = getattr(context, "add_init_script", None)
                if callable(add_init_script):
                    add_init_script(_WEBDRIVER_INIT_SCRIPT)
                page = context.new_page()
                page.route("**/*", _handle_route)
                if capture_json_responses:
                    page.on("response", _handle_response)

                if cancel_token is not None:
                    cancel_token.raise_if_cancelled()

                nav_started = time.monotonic()
                try:
                    response = page.goto(
                        url,
                        wait_until="domcontentloaded",
                        timeout=self._nav_timeout_ms,
                    )
                except Exception as exc:
                    if blocked_errors:
                        raise blocked_errors[0] from exc
                    if cancel_token is not None and cancel_token.is_cancelled:
                        raise JobCancelledError("Cancelled by operator") from exc
                    safe_msg = _redact_error_text(str(exc), self._proxy_url)
                    raise FetchError(
                        url, f"Browser navigation failed: {safe_msg}", retryable=True
                    ) from exc

                if blocked_errors and response is None:
                    raise blocked_errors[0]

                if cancel_token is not None:
                    cancel_token.raise_if_cancelled()

                raw_page_url = str(getattr(page, "url", "") or "")
                final_url = url
                if raw_page_url.startswith(("http://", "https://")):
                    with contextlib.suppress(ValueError):
                        final_url = validate_http_url(raw_page_url)

                status = int(response.status) if response is not None else 200
                _check_http_status(final_url, status)

                def _remaining_ms() -> int:
                    elapsed_ms = int((time.monotonic() - nav_started) * 1000)
                    return max(0, self._nav_timeout_ms - elapsed_ms)

                # 1. Bounded networkidle settle for lazy SSR+CSR client fetches
                wait_for_load_state = getattr(page, "wait_for_load_state", None)
                if self._settle_timeout_ms > 0 and callable(wait_for_load_state):
                    netidle_ms = min(
                        _POST_LOAD_NETWORKIDLE_CAP_MS,
                        self._settle_timeout_ms,
                        _remaining_ms(),
                    )
                    if netidle_ms > 0:
                        with contextlib.suppress(Exception):
                            wait_for_load_state("networkidle", timeout=netidle_ms)

                if cancel_token is not None:
                    cancel_token.raise_if_cancelled()

                # 2. Pre-hydration minimal shell wait (< 10 links or < 400 text chars)
                wait_for_fn = getattr(page, "wait_for_function", None)
                wait_for_timeout = getattr(page, "wait_for_timeout", None)
                evaluate_fn = getattr(page, "evaluate", None)
                if callable(wait_for_fn):
                    initial_html = str(page.content())
                    if _is_pre_hydration_shell(initial_html):
                        hydration_wait_ms = min(
                            int(_SPA_HYDRATION_MAX_WAIT_SECONDS * 1000),
                            _remaining_ms(),
                        )
                        if hydration_wait_ms > 0:
                            try:
                                wait_for_fn(_SPA_HYDRATION_JS, timeout=hydration_wait_ms)
                                if cancel_token is not None:
                                    cancel_token.raise_if_cancelled()
                                if callable(wait_for_timeout):
                                    wait_for_timeout(_SPA_POST_HYDRATION_SETTLE_MS)
                            except JobCancelledError:
                                raise
                            except Exception:
                                if cancel_token is not None and cancel_token.is_cancelled:
                                    raise JobCancelledError("Cancelled by operator") from None

                if cancel_token is not None:
                    cancel_token.raise_if_cancelled()

                # 3. Loading-skeleton settle wait when skeleton placeholders are present
                if callable(wait_for_fn) and _remaining_ms() > 0:
                    skeleton_count = 0
                    baseline_links = 0
                    if callable(evaluate_fn):
                        with contextlib.suppress(Exception):
                            probe = evaluate_fn(_COUNT_SKELETONS_AND_LINKS_JS)
                            if isinstance(probe, Mapping):
                                skeleton_count = int(probe.get("skeletons") or 0)
                                baseline_links = int(probe.get("links") or 0)
                    elif _SKELETON_MARKER_RE.search(str(page.content())) is not None:
                        skeleton_count = 1
                    if skeleton_count > 0:
                        skel_wait_ms = min(_SKELETON_WAIT_CAP_MS, _remaining_ms())
                        if skel_wait_ms > 0:
                            skeleton_clear_js = (
                                "() => {"
                                f"  const s = document.querySelectorAll("
                                f"'{_SKELETON_SELECTOR_CSS}').length;"
                                "  const l = document.querySelectorAll('a[href]').length;"
                                f"  return s < {skeleton_count} || l > {baseline_links};"
                                "}"
                            )
                            try:
                                wait_for_fn(skeleton_clear_js, timeout=skel_wait_ms)
                            except JobCancelledError:
                                raise
                            except Exception:
                                if cancel_token is not None and cancel_token.is_cancelled:
                                    raise JobCancelledError("Cancelled by operator") from None

                if cancel_token is not None:
                    cancel_token.raise_if_cancelled()

                # 4. Single IntersectionObserver scroll nudge for lazy grids (load_more is None)
                if (
                    load_more is None
                    and callable(evaluate_fn)
                    and _remaining_ms() > 0
                ):
                    try:
                        evaluate_fn(_SCROLL_NUDGE_JS)
                    except JobCancelledError:
                        raise
                    except Exception:
                        if cancel_token is not None and cancel_token.is_cancelled:
                            raise JobCancelledError("Cancelled by operator") from None
                    if cancel_token is not None:
                        cancel_token.raise_if_cancelled()
                    if self._settle_timeout_ms > 0 and callable(wait_for_load_state):
                        post_netidle_ms = min(
                            _SCROLL_NUDGE_NETWORKIDLE_CAP_MS,
                            self._settle_timeout_ms,
                            _remaining_ms(),
                        )
                        if post_netidle_ms > 0:
                            with contextlib.suppress(Exception):
                                wait_for_load_state("networkidle", timeout=post_netidle_ms)
                    if callable(wait_for_timeout) and _remaining_ms() > 0:
                        with contextlib.suppress(Exception):
                            wait_for_timeout(min(_SCROLL_NUDGE_SETTLE_MS, _remaining_ms()))

                if cancel_token is not None:
                    cancel_token.raise_if_cancelled()

                crawl_capped = False
                if load_more is not None:
                    crawl_capped = self._run_load_more(
                        page=page,
                        load_more=load_more,
                        cancel_token=cancel_token,
                    )

                captured_json: tuple[CapturedJsonResponse, ...] = (
                    _drain_captured_json_responses(
                        candidate_handles, cancel_token=cancel_token
                    )
                    if capture_json_responses
                    else ()
                )

                html = str(page.content())
                if len(html.encode("utf-8")) > self._max_response_bytes:
                    raise FetchError(
                        final_url,
                        "Rendered HTML exceeds max_response_bytes",
                        status_code=status,
                        retryable=False,
                    )

                return RawDocument(
                    url=final_url,
                    status_code=status,
                    content_type="text/html; charset=utf-8",
                    body=html,
                    fetched_at=self._clock(),
                    rendered_by_browser=True,
                    crawl_capped=crawl_capped,
                    captured_json_responses=captured_json,
                )
            except JobCancelledError:
                raise
            except Exception as exc:
                if cancel_token is not None and cancel_token.is_cancelled:
                    raise JobCancelledError("Cancelled by operator") from exc
                raise
            finally:
                if cancel_token is not None and cancel_handle is not None:
                    cancel_token.unregister(cancel_handle)
                if page is not None:
                    with contextlib.suppress(Exception):
                        page.close()
                if context is not None:
                    with contextlib.suppress(Exception):
                        context.close()
                if browser is not None:
                    with contextlib.suppress(Exception):
                        browser.close()
