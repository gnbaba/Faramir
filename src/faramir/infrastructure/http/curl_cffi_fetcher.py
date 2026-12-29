from __future__ import annotations

import contextlib
import gzip
import io
import math
import random
import re
import time
import zlib
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from types import TracebackType
from typing import Any
from urllib.parse import urljoin, urlsplit

from faramir import domain as d
from faramir.domain.cancellation import CancellationToken
from faramir.domain.exceptions import JobCancelledError
from faramir.infrastructure.http.ssrf import validate_public_http_url
from faramir.ports import HttpCache, RateLimiter, RobotsPolicy

_MISSING_CURL_CFFI_MSG = (
    "curl_cffi is required for browser HTTP profile. "
    "Install with: pip install 'faramir-cli[stealth]'"
)
_REDIRECT_STATUSES = frozenset({301, 302, 303, 307, 308})
_RETRYABLE_STATUSES = frozenset({429, 500, 502, 503, 504})
_CROSS_ORIGIN_STRIP_HEADERS = frozenset(
    {"authorization", "proxy-authorization", "cookie", "host"}
)
_CONDITIONAL_HEADERS = frozenset({"if-none-match", "if-modified-since"})
_CACHE_BYPASS_DIRECTIVES = frozenset({"no-cache", "no-store"})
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


def _import_curl_cffi_requests() -> Any:
    try:
        from curl_cffi import requests as curl_requests
    except ImportError as exc:
        raise RuntimeError(_MISSING_CURL_CFFI_MSG) from exc
    return curl_requests


def is_curl_cffi_available() -> bool:
    """Return True when the optional curl_cffi package can be imported."""
    try:
        _import_curl_cffi_requests()
    except RuntimeError:
        return False
    return True


@dataclass(frozen=True)
class _Redirect:
    status_code: int
    location: str | None


def _origin(url: str) -> tuple[str, str]:
    parsed = urlsplit(url)
    return (parsed.scheme.lower(), parsed.netloc.lower())


def _redact_error_text(text: str, proxy_url: str | None) -> str:
    redacted = text
    if proxy_url:
        safe_proxy = d.redact_proxy_url(proxy_url)
        if safe_proxy is not None:
            redacted = redacted.replace(proxy_url, safe_proxy)
    return _SECRET_URL_RE.sub(r"\1***@", redacted)


def _validate_url(url: str) -> None:
    try:
        d.validate_http_url(url)
    except ValueError as exc:
        raise d.FetchError(url, str(exc), retryable=False) from exc


def _parse_retry_after(raw: str | None) -> float | None:
    if raw is None:
        return None
    try:
        val = float(raw.strip())
    except ValueError:
        return None
    return val if math.isfinite(val) and val >= 0.0 else None


def _headers_get(headers: Mapping[str, Any] | None, target: str) -> str | None:
    if not headers:
        return None
    lowered = target.lower()
    for key, value in headers.items():
        if str(key).lower() == lowered:
            return str(value) if value is not None else None
    return None


def _bypasses_http_cache(headers: Mapping[str, str]) -> bool:
    raw_values = [
        value for key, value in headers.items() if key.lower() == "cache-control"
    ]
    directives = {
        part.split("=", 1)[0].strip().lower()
        for value in raw_values
        for part in value.split(",")
    }
    return bool(directives & _CACHE_BYPASS_DIRECTIVES)


def _is_gzip_payload(url: str, content_type: str, raw_bytes: bytes) -> bool:
    if len(raw_bytes) < 2 or raw_bytes[:2] != b"\x1f\x8b":
        return False
    return "gzip" in content_type.lower() or urlsplit(url).path.lower().endswith(".gz")


def _decompress_gzip_capped(
    url: str, raw_bytes: bytes, max_bytes: int, status_code: int
) -> bytes:
    out = bytearray()
    try:
        with gzip.GzipFile(fileobj=io.BytesIO(raw_bytes), mode="rb") as gz:
            while True:
                remaining = max_bytes - len(out) + 1
                chunk = gz.read(min(65_536, remaining))
                if not chunk:
                    break
                out.extend(chunk)
                if len(out) > max_bytes:
                    raise d.FetchError(
                        url,
                        "Decompressed gzip response exceeds size limit",
                        status_code=status_code,
                        retryable=False,
                    )
    except (gzip.BadGzipFile, EOFError, zlib.error, OSError) as exc:
        raise d.FetchError(
            url,
            f"Invalid gzip payload: {exc}",
            status_code=status_code,
            retryable=False,
        ) from exc
    return bytes(out)


def _check_stream_limits(
    url: str,
    status_code: int,
    *,
    deadline: float | None,
    total_timeout_seconds: float | None,
    cancel_token: CancellationToken | None,
) -> None:
    if cancel_token is not None:
        cancel_token.raise_if_cancelled()
    if deadline is not None and time.monotonic() > deadline:
        limit_label = (
            f"{total_timeout_seconds:.1f}s" if total_timeout_seconds is not None else "deadline"
        )
        raise d.FetchError(
            url,
            f"Request exceeded total wall-clock deadline ({limit_label})",
            status_code=status_code,
            retryable=False,
        )


def _read_capped_body(
    url: str,
    resp: Any,
    max_bytes: int,
    *,
    deadline: float | None = None,
    total_timeout_seconds: float | None = None,
    cancel_token: CancellationToken | None = None,
) -> str:
    msg = "Response exceeds max_response_bytes"
    status_code = int(resp.status_code)
    _check_stream_limits(
        url,
        status_code,
        deadline=deadline,
        total_timeout_seconds=total_timeout_seconds,
        cancel_token=cancel_token,
    )
    resp_headers = getattr(resp, "headers", None)
    raw_len = _headers_get(resp_headers, "content-length")
    len_text = raw_len.strip() if raw_len is not None else ""
    if len_text.isascii() and len_text.isdigit() and int(len_text) > max_bytes:
        raise d.FetchError(url, msg, status_code=status_code, retryable=False)

    iter_content = getattr(resp, "iter_content", None)
    if callable(iter_content):
        buf = bytearray()
        chunks = iter_content()
        for chunk in chunks:
            _check_stream_limits(
                url,
                status_code,
                deadline=deadline,
                total_timeout_seconds=total_timeout_seconds,
                cancel_token=cancel_token,
            )
            if not chunk:
                continue
            chunk_bytes = (
                bytes(chunk)
                if isinstance(chunk, (bytes, bytearray))
                else str(chunk).encode("utf-8", errors="replace")
            )
            buf.extend(chunk_bytes)
            if len(buf) > max_bytes:
                raise d.FetchError(url, msg, status_code=status_code, retryable=False)
        raw_bytes = bytes(buf)
    else:
        raw_content = getattr(resp, "content", None)
        if isinstance(raw_content, (bytes, bytearray)):
            raw_bytes = bytes(raw_content)
        else:
            raw_bytes = str(getattr(resp, "text", "") or "").encode("utf-8", errors="replace")
        if len(raw_bytes) > max_bytes:
            raise d.FetchError(url, msg, status_code=status_code, retryable=False)

    content_type = _headers_get(resp_headers, "content-type") or ""
    if _is_gzip_payload(url, content_type, raw_bytes):
        decompressed = _decompress_gzip_capped(url, raw_bytes, max_bytes, status_code)
        return decompressed.decode("utf-8", errors="replace")

    encoding = getattr(resp, "encoding", None) or "utf-8"
    try:
        return raw_bytes.decode(str(encoding), errors="replace")
    except LookupError:
        return raw_bytes.decode("utf-8", errors="replace")


def _build_doc(
    url: str,
    resp: Any,
    body: str,
    fetched_at: datetime,
    *,
    not_modified: bool = False,
) -> d.RawDocument:
    resp_headers = getattr(resp, "headers", None)
    return d.RawDocument(
        url=url,
        status_code=int(resp.status_code),
        content_type=_headers_get(resp_headers, "content-type") or "",
        body=body,
        fetched_at=fetched_at,
        not_modified=not_modified,
        etag=_headers_get(resp_headers, "etag"),
        last_modified=_headers_get(resp_headers, "last-modified"),
    )


class CurlCffiHttpFetcher:
    """Synchronous HTTP fetcher using curl_cffi Chrome TLS/JA4/HTTP2 impersonation."""

    def __init__(
        self,
        robots: RobotsPolicy,
        rate_limiter: RateLimiter,
        *,
        http_cache: HttpCache | None = None,
        impersonate: str = "chrome",
        proxy_url: str | None = None,
        timeout: float = 30.0,
        total_timeout_seconds: float | None = None,
        max_retries: int = 3,
        max_redirects: int = 5,
        base_backoff_seconds: float = 1.0,
        max_backoff_seconds: float = 60.0,
        max_response_bytes: int = 5_242_880,
        sleep: Callable[[float], None] | None = None,
        jitter_fn: Callable[[float, float], float] | None = None,
        clock: Callable[[], datetime] | None = None,
        cancel_token: CancellationToken | None = None,
        url_validator: Callable[[str], str] | None = None,
        fast_fail_waf_statuses: frozenset[int] = frozenset(),
        session: Any | None = None,
        robots_user_agent: str = "FaramirBot/0.6 (+https://github.com/gnbaba/Faramir)",
    ) -> None:
        self._robots = robots
        self._rate_limiter = rate_limiter
        self._http_cache = http_cache
        self._impersonate = impersonate
        self._proxy_url = d.validate_proxy_url(proxy_url)
        self._timeout = timeout
        if total_timeout_seconds is not None:
            if not math.isfinite(total_timeout_seconds) or total_timeout_seconds <= 0.0:
                raise ValueError("total_timeout_seconds must be a finite number > 0")
            self._total_timeout_seconds = float(total_timeout_seconds)
        else:
            self._total_timeout_seconds = max(timeout * 2.0, timeout + 2.0)
        self._max_retries = max_retries
        self._max_redirects = max_redirects
        self._base_backoff = base_backoff_seconds
        self._max_backoff = max_backoff_seconds
        self._max_response_bytes = max_response_bytes
        self._sleep = sleep or time.sleep
        self._jitter_fn = jitter_fn or random.uniform
        self._clock: Callable[[], datetime] = clock or (lambda: datetime.now(UTC))
        self._cancel_token = cancel_token
        self._url_validator: Callable[[str], str] = (
            url_validator if url_validator is not None else validate_public_http_url
        )
        self._fast_fail_waf_statuses = frozenset(fast_fail_waf_statuses)
        self._robots_user_agent = robots_user_agent
        self._closed = False

        if session is not None:
            self._session = session
        else:
            curl_requests = _import_curl_cffi_requests()
            self._session = curl_requests.Session(impersonate=impersonate)

        if self._cancel_token is not None:
            self._cancel_token.register(self)

    def __enter__(self) -> CurlCffiHttpFetcher:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        self.close()

    def close(self) -> None:
        """Idempotently close the underlying curl_cffi session."""
        if self._closed:
            return
        self._closed = True
        if self._cancel_token is not None:
            self._cancel_token.unregister(self)
        close_fn = getattr(self._session, "close", None)
        if callable(close_fn):
            with contextlib.suppress(Exception):
                close_fn()

    def _validate_target_url(self, url: str) -> str:
        _validate_url(url)
        try:
            validated = self._url_validator(url)
        except d.PolicyBlockedError as exc:
            reason_code = exc.block_reason or "ssrf_blocked"
            if "FARAMIR_ALLOW_PRIVATE_HOSTS" in exc.reason:
                if exc.block_reason is None:
                    raise d.PolicyBlockedError(
                        exc.url,
                        exc.reason,
                        status_code=exc.status_code,
                        block_reason=reason_code,
                    ) from exc
                raise
            raise d.PolicyBlockedError(
                exc.url,
                f"{exc.reason} (set FARAMIR_ALLOW_PRIVATE_HOSTS=1 for local dev)",
                status_code=exc.status_code,
                block_reason=reason_code,
            ) from exc
        except ValueError as exc:
            raise d.PolicyBlockedError(
                url,
                f"{exc} (set FARAMIR_ALLOW_PRIVATE_HOSTS=1 for local dev)",
                block_reason="ssrf_blocked",
            ) from exc
        return validated if isinstance(validated, str) and validated else url

    def _robots_url_for(self, url: str) -> str:
        parsed = urlsplit(url)
        host = parsed.hostname or ""
        host_part = f"[{host}]" if ":" in host else host
        try:
            port = parsed.port
        except ValueError as exc:
            raise d.PolicyBlockedError(
                url, f"Invalid URL port: {exc}", block_reason="ssrf_blocked"
            ) from exc
        authority = f"{host_part}:{port}" if port is not None else host_part
        return f"{parsed.scheme.lower()}://{authority}/robots.txt"

    def _is_cancelled(self) -> bool:
        return self._closed or (
            self._cancel_token is not None and self._cancel_token.is_cancelled
        )

    def _check_cancelled(self) -> None:
        if self._cancel_token is not None:
            self._cancel_token.raise_if_cancelled()
        if self._closed:
            raise JobCancelledError("HTTP session was closed")

    def _sleep_cancellable(self, seconds: float) -> None:
        self._check_cancelled()
        if seconds <= 0.0:
            return
        if self._sleep is not time.sleep or self._cancel_token is None:
            self._sleep(seconds)
            self._check_cancelled()
            return
        deadline = time.monotonic() + seconds
        while True:
            self._check_cancelled()
            remaining = deadline - time.monotonic()
            if remaining <= 0.0:
                return
            self._sleep(min(0.05, remaining))

    def fetch(self, url: str, *, headers: Mapping[str, str] | None = None) -> d.RawDocument:
        """Fetch url with Chrome TLS impersonation, SSRF/robots checks, and manual redirects."""
        self._check_cancelled()
        self._validate_target_url(url)

        base_headers: dict[str, str] = {}
        if headers:
            for key, value in headers.items():
                # Never overwrite Chrome's matching User-Agent with FaramirBot.
                if key.lower() == "user-agent" and "faramirbot" in value.lower():
                    continue
                base_headers[key] = value
        if not any(key.lower() == "accept-language" for key in base_headers):
            base_headers["Accept-Language"] = "en-US,en;q=0.9"

        initial_origin = _origin(url)
        current_url = url
        deadline: float | None = None

        for redirects_followed in range(self._max_redirects + 1):
            self._enforce_compliance(current_url)
            if deadline is None:
                deadline = time.monotonic() + self._total_timeout_seconds
            hop_headers = self._build_hop_headers(
                base_headers, current_url, url, initial_origin
            )
            outcome = self._request_with_retries(current_url, hop_headers, deadline=deadline)
            if isinstance(outcome, d.RawDocument):
                return outcome
            current_url = self._resolve_redirect(current_url, outcome, redirects_followed)
        raise AssertionError("Unreachable redirect loop exit")

    def _enforce_compliance(self, url: str) -> None:
        self._check_cancelled()
        self._validate_target_url(self._robots_url_for(url))
        allowed = self._robots.is_allowed(url, self._robots_user_agent)
        self._check_cancelled()
        if not allowed:
            raise d.PolicyBlockedError(
                url, "Blocked by robots.txt", block_reason="robots_disallowed"
            )
        delay = self._robots.crawl_delay(url, self._robots_user_agent)
        self._check_cancelled()
        domain = (urlsplit(url).hostname or "").lower()
        self._rate_limiter.acquire(
            domain, min_interval_seconds=delay if delay is not None else 0.0
        )
        self._check_cancelled()

    def _build_hop_headers(
        self,
        base: Mapping[str, str],
        current_url: str,
        initial_url: str,
        initial_origin: tuple[str, str],
    ) -> dict[str, str]:
        hop = dict(base)
        if _origin(current_url) != initial_origin:
            hop = {
                k: v for k, v in hop.items() if k.lower() not in _CROSS_ORIGIN_STRIP_HEADERS
            }
        if current_url != initial_url:
            hop = {k: v for k, v in hop.items() if k.lower() not in _CONDITIONAL_HEADERS}
        if not _bypasses_http_cache(base):
            cached = self._http_cache.get(current_url) if self._http_cache is not None else None
            if cached is not None and cached.etag:
                hop["If-None-Match"] = cached.etag
            if cached is not None and cached.last_modified:
                hop["If-Modified-Since"] = cached.last_modified
        return hop

    def _resolve_redirect(
        self, current_url: str, redirect: _Redirect, followed: int
    ) -> str:
        if not redirect.location:
            raise d.FetchError(
                current_url,
                "Redirect missing Location header",
                status_code=redirect.status_code,
            )
        if followed >= self._max_redirects:
            raise d.FetchError(
                current_url,
                f"Exceeded max_redirects ({self._max_redirects})",
                status_code=redirect.status_code,
            )
        next_url = urljoin(current_url, redirect.location)
        self._validate_target_url(next_url)
        return next_url

    def _request_with_retries(
        self,
        url: str,
        headers: dict[str, str],
        *,
        deadline: float,
    ) -> d.RawDocument | _Redirect:
        for attempt in range(self._max_retries + 1):
            self._check_cancelled()
            remaining = deadline - time.monotonic()
            if remaining <= 0.0:
                raise d.FetchError(
                    url,
                    f"Request exceeded total wall-clock deadline "
                    f"({self._total_timeout_seconds:.1f}s)",
                    retryable=False,
                )
            hop_timeout = max(0.5, min(self._timeout, remaining))
            request_kwargs: dict[str, Any] = {
                "headers": headers,
                "allow_redirects": False,
                "timeout": hop_timeout,
                "impersonate": self._impersonate,
                "stream": True,
            }
            if self._proxy_url is not None:
                request_kwargs["proxies"] = {
                    "http": self._proxy_url,
                    "https": self._proxy_url,
                }

            resp: Any = None
            try:
                resp = self._session.get(url, **request_kwargs)
                outcome = self._handle_response(url, resp, attempt, deadline=deadline)
            except d.FaramirError:
                raise
            except Exception as exc:
                if self._is_cancelled():
                    raise JobCancelledError("HTTP request cancelled") from exc
                if time.monotonic() >= deadline:
                    raise d.FetchError(
                        url,
                        f"Request exceeded total wall-clock deadline "
                        f"({self._total_timeout_seconds:.1f}s)",
                        retryable=False,
                    ) from exc
                err_text = _redact_error_text(str(exc), self._proxy_url)
                err_lower = err_text.lower()
                if (
                    "gzip" in err_lower
                    or "inflate" in err_lower
                    or "content encoding" in err_lower
                ):
                    raise d.FetchError(
                        url,
                        f"Malformed compressed response: {err_text}",
                        retryable=False,
                    ) from exc
                if attempt >= self._max_retries:
                    raise d.FetchError(url, err_text, retryable=True) from exc
                delay = self._compute_backoff(attempt, None)
                if self._sleep is time.sleep and time.monotonic() + delay >= deadline:
                    raise d.FetchError(
                        url,
                        f"Request exceeded total wall-clock deadline "
                        f"({self._total_timeout_seconds:.1f}s)",
                        retryable=False,
                    ) from exc
                self._sleep_cancellable(delay)
                continue
            finally:
                if resp is not None:
                    close_resp = getattr(resp, "close", None)
                    if callable(close_resp):
                        with contextlib.suppress(Exception):
                            close_resp()

            if isinstance(outcome, float):
                if self._sleep is time.sleep and time.monotonic() + outcome >= deadline:
                    raise d.FetchError(
                        url,
                        f"Request exceeded total wall-clock deadline "
                        f"({self._total_timeout_seconds:.1f}s)",
                        retryable=False,
                    )
                self._sleep_cancellable(outcome)
                continue
            return outcome
        raise AssertionError("Unreachable retry loop exit")

    def _handle_response(
        self,
        url: str,
        resp: Any,
        attempt: int,
        *,
        deadline: float,
    ) -> d.RawDocument | _Redirect | float:
        status = int(resp.status_code)
        resp_headers = getattr(resp, "headers", None)
        if 200 <= status < 300:
            return self._read_success_response(url, resp, deadline=deadline)
        if status in _REDIRECT_STATUSES:
            return _Redirect(status, _headers_get(resp_headers, "location"))
        if status == 304:
            return _build_doc(url, resp, "", self._clock(), not_modified=True)
        if status == 402:
            raise d.NeedsPaidApiError(url, "HTTP 402 Payment Required", status_code=402)
        if status in _POLICY_BLOCK_REASON:
            raise d.PolicyBlockedError(
                url,
                f"HTTP {status}",
                status_code=status,
                block_reason=_POLICY_BLOCK_REASON[status],
            )
        if (
            status in _RETRYABLE_STATUSES
            and status not in self._fast_fail_waf_statuses
            and attempt < self._max_retries
        ):
            return self._compute_backoff(attempt, _headers_get(resp_headers, "retry-after"))
        raise d.FetchError(
            url,
            f"HTTP {status}",
            status_code=status,
            retryable=status in _RETRYABLE_STATUSES,
            block_reason=_FETCH_BLOCK_REASON.get(status),
        )

    def _read_success_response(
        self,
        url: str,
        resp: Any,
        *,
        deadline: float,
    ) -> d.RawDocument:
        body = _read_capped_body(
            url,
            resp,
            self._max_response_bytes,
            deadline=deadline,
            total_timeout_seconds=self._total_timeout_seconds,
            cancel_token=self._cancel_token,
        )
        now = self._clock()
        resp_headers = getattr(resp, "headers", None)
        etag = _headers_get(resp_headers, "etag")
        last_mod = _headers_get(resp_headers, "last-modified")
        if self._http_cache is not None and (etag or last_mod):
            self._http_cache.put(
                d.HttpCacheEntry(
                    url=url,
                    etag=etag,
                    last_modified=last_mod,
                    status_code=int(resp.status_code),
                    updated_at=now,
                )
            )
        return _build_doc(url, resp, body, now, not_modified=False)

    def _compute_backoff(self, attempt: int, retry_after: str | None) -> float:
        parsed = _parse_retry_after(retry_after)
        if parsed is not None:
            return min(self._max_backoff, parsed)
        exp_delay = self._base_backoff * (1 << attempt) + self._jitter_fn(
            0.0, self._base_backoff
        )
        return min(self._max_backoff, max(0.0, float(exp_delay)))
