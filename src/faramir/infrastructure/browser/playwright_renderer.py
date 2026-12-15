from __future__ import annotations

import contextlib
import ipaddress
import socket
import threading
from collections.abc import Callable, Mapping
from datetime import UTC, datetime
from typing import Any
from urllib.parse import urlsplit

from faramir.domain.cancellation import CancellationToken
from faramir.domain.exceptions import (
    BrowserUnavailableError,
    FetchError,
    JobCancelledError,
    NeedsPaidApiError,
    PolicyBlockedError,
)
from faramir.domain.models import RawDocument, validate_http_url

_BLOCKED_RESOURCE_TYPES: frozenset[str] = frozenset({"image", "media", "font", "stylesheet"})
_STRIPPED_EXTRA_HEADERS: frozenset[str] = frozenset(
    {"user-agent", "if-none-match", "if-modified-since"}
)
_MISSING_EXTRA_HINT = (
    'Playwright browser extra is not installed. Run: pip install "faramir[browser]" '
    "&& playwright install chromium"
)
_MISSING_BINARY_HINT = (
    "Playwright Chromium binary is missing. Run: playwright install chromium"
)


def _origin(url: str) -> tuple[str, str, int]:
    parsed = urlsplit(url)
    scheme = parsed.scheme.lower()
    host = (parsed.hostname or "").lower()
    port = parsed.port if parsed.port is not None else (443 if scheme == "https" else 80)
    return (scheme, host, port)


def _is_unsafe_ip(raw_ip: str) -> bool:
    clean = raw_ip.split("%", 1)[0]
    ip = ipaddress.ip_address(clean)
    candidates: list[ipaddress.IPv4Address | ipaddress.IPv6Address] = [ip]
    if isinstance(ip, ipaddress.IPv6Address) and ip.ipv4_mapped is not None:
        candidates.append(ip.ipv4_mapped)
    return any(
        addr.is_private
        or addr.is_loopback
        or addr.is_link_local
        or addr.is_multicast
        or addr.is_reserved
        or addr.is_unspecified
        for addr in candidates
    )


def _validate_browser_url(url: str, *, allow_private_hosts: bool = False) -> None:
    """Reject non-HTTP(S), credentialed, or private/loopback/link-local browser targets."""
    try:
        validate_http_url(url)
    except ValueError as exc:
        raise PolicyBlockedError(url, str(exc)) from exc

    parsed = urlsplit(url)
    scheme = parsed.scheme.lower()
    if scheme not in {"http", "https"}:
        raise PolicyBlockedError(url, f"Disallowed URL scheme: {scheme or 'unknown'}")
    if parsed.username is not None or parsed.password is not None:
        raise PolicyBlockedError(url, "Embedded URL credentials are not permitted")

    hostname = parsed.hostname
    if not hostname:
        raise PolicyBlockedError(url, "URL is missing a hostname")

    try:
        port = parsed.port if parsed.port is not None else (443 if scheme == "https" else 80)
    except ValueError as exc:
        raise PolicyBlockedError(url, f"Invalid URL port: {exc}") from exc

    if allow_private_hosts:
        return

    try:
        if _is_unsafe_ip(hostname):
            raise PolicyBlockedError(url, f"Blocked private or non-public IP: {hostname}")
        return
    except ValueError:
        pass

    try:
        infos = socket.getaddrinfo(hostname, port, type=socket.SOCK_STREAM)
    except OSError as exc:
        raise FetchError(
            url, f"DNS resolution failed for {hostname}: {exc}", retryable=True
        ) from exc

    if not infos:
        raise PolicyBlockedError(url, f"Host resolved to no addresses: {hostname}")

    for info in infos:
        sockaddr = info[4]
        resolved_ip = str(sockaddr[0])
        try:
            if _is_unsafe_ip(resolved_ip):
                raise PolicyBlockedError(
                    url,
                    f"Blocked private or non-public IP {resolved_ip} for host {hostname}",
                )
        except ValueError as exc:
            raise PolicyBlockedError(url, f"Invalid resolved IP: {resolved_ip}") from exc


def _filter_extra_headers(headers: Mapping[str, str] | None) -> dict[str, str]:
    if not headers:
        return {}
    return {
        k: v
        for k, v in headers.items()
        if k.strip().lower() not in _STRIPPED_EXTRA_HEADERS
    }


def _check_http_status(final_url: str, status: int) -> None:
    if status in (401, 403, 451):
        raise PolicyBlockedError(final_url, f"HTTP {status}", status_code=status)
    if status == 402:
        raise NeedsPaidApiError(final_url, "HTTP 402 Payment Required", status_code=402)
    if status >= 400:
        raise FetchError(
            final_url,
            f"HTTP {status}",
            status_code=status,
            retryable=(status == 429 or status >= 500),
        )


def _is_missing_executable_error(exc: Exception) -> bool:
    text = str(exc).lower()
    return "executable doesn't exist" in text or "playwright install" in text


class PlaywrightBrowserRenderer:
    """Lazy, SSRF-guarded synchronous Playwright Chromium renderer."""

    def __init__(
        self,
        *,
        max_concurrent_browsers: int = 1,
        nav_timeout_ms: int = 15_000,
        settle_timeout_ms: int = 5_000,
        max_response_bytes: int = 5 * 1024 * 1024,
        allow_private_hosts: bool = False,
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
        self._semaphore = threading.Semaphore(max_concurrent_browsers)
        self._nav_timeout_ms = nav_timeout_ms
        self._settle_timeout_ms = settle_timeout_ms
        self._max_response_bytes = max_response_bytes
        self._allow_private_hosts = allow_private_hosts
        self._clock: Callable[[], datetime] = clock or (lambda: datetime.now(UTC))

    def render(
        self,
        url: str,
        *,
        user_agent: str,
        headers: Mapping[str, str] | None = None,
        cancel_token: CancellationToken | None = None,
        is_url_allowed: Callable[[str], bool] | None = None,
    ) -> RawDocument:
        """Render url in an isolated headless Chromium context on the caller thread."""
        if cancel_token is not None:
            cancel_token.raise_if_cancelled()

        _validate_browser_url(url, allow_private_hosts=self._allow_private_hosts)

        try:
            from playwright.sync_api import sync_playwright
        except ImportError as exc:
            raise BrowserUnavailableError(url, _MISSING_EXTRA_HINT) from exc

        extra_headers = _filter_extra_headers(headers)
        initial_origin = _origin(url)

        self._semaphore.acquire()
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
            )
        finally:
            self._semaphore.release()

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
    ) -> RawDocument:
        blocked_errors: list[PolicyBlockedError] = []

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
                            req_url, f"Disallowed URL scheme: {scheme or 'unknown'}"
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
                    blocked_errors.append(exc)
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
                blocked_errors.append(PolicyBlockedError(req_url, "Blocked by robots.txt"))
                route.abort("blockedbyclient")
                return

            route.continue_()

        with sync_playwright() as pw:
            browser: Any = None
            context: Any = None
            page: Any = None
            try:
                try:
                    browser = pw.chromium.launch(headless=True)
                except Exception as exc:
                    if cancel_token is not None and cancel_token.is_cancelled:
                        raise JobCancelledError("Cancelled by operator") from exc
                    if _is_missing_executable_error(exc):
                        raise BrowserUnavailableError(url, _MISSING_BINARY_HINT) from exc
                    raise FetchError(
                        url, f"Failed to launch Chromium: {exc}", retryable=False
                    ) from exc

                context_kwargs: dict[str, Any] = {
                    "user_agent": user_agent,
                    "ignore_https_errors": False,
                }
                if extra_headers:
                    context_kwargs["extra_http_headers"] = extra_headers
                context = browser.new_context(**context_kwargs)
                page = context.new_page()
                page.route("**/*", _handle_route)

                if cancel_token is not None:
                    cancel_token.raise_if_cancelled()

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
                    raise FetchError(
                        url, f"Browser navigation failed: {exc}", retryable=True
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

                if self._settle_timeout_ms > 0:
                    with contextlib.suppress(Exception):
                        page.wait_for_load_state("networkidle", timeout=self._settle_timeout_ms)

                if cancel_token is not None:
                    cancel_token.raise_if_cancelled()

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
                )
            finally:
                if page is not None:
                    with contextlib.suppress(Exception):
                        page.close()
                if context is not None:
                    with contextlib.suppress(Exception):
                        context.close()
                if browser is not None:
                    with contextlib.suppress(Exception):
                        browser.close()
