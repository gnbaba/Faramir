from __future__ import annotations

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
from typing import Any
from urllib.parse import urljoin, urlsplit

import httpx

from faramir import domain as d
from faramir.domain.cancellation import CancellationToken
from faramir.domain.exceptions import JobCancelledError
from faramir.infrastructure.http.ssrf import validate_public_http_url
from faramir.ports import HttpCache, RateLimiter, RobotsPolicy

_RETRYABLE_STATUSES = frozenset({429, 500, 502, 503, 504})
_CROSS_ORIGIN_STRIP_HEADERS = ("authorization", "proxy-authorization", "cookie", "host")
_CONDITIONAL_HEADERS = ("if-none-match", "if-modified-since")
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


def _redact_error_text(text: str, proxy_url: str | None) -> str:
    redacted = text
    if proxy_url:
        safe_proxy = d.redact_proxy_url(proxy_url)
        if safe_proxy is not None:
            redacted = redacted.replace(proxy_url, safe_proxy)
    return _SECRET_URL_RE.sub(r"\1***@", redacted)


def _bypasses_http_cache(headers: httpx.Headers) -> bool:
    directives = {
        part.split("=", 1)[0].strip().lower()
        for value in headers.get_list("cache-control")
        for part in value.split(",")
    }
    return bool(directives & _CACHE_BYPASS_DIRECTIVES)


@dataclass(frozen=True)
class _Redirect:
    status_code: int
    location: str | None


def _origin(url: str) -> tuple[str, str]:
    p = urlsplit(url)
    return (p.scheme.lower(), p.netloc.lower())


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


def _build_doc(
    url: str, resp: httpx.Response, body: str, fetched_at: datetime, *, not_modified: bool = False
) -> d.RawDocument:
    return d.RawDocument(
        url=url, status_code=resp.status_code, content_type=resp.headers.get("content-type", ""),
        body=body, fetched_at=fetched_at, not_modified=not_modified,
        etag=resp.headers.get("etag"), last_modified=resp.headers.get("last-modified"),
    )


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


_WIRE_CHUNK_SIZE = 16_384
_DECOMPRESS_SLICE_SIZE = 65_536
_GZIP_CODECS = frozenset({"gzip", "x-gzip"})
_SUPPORTED_STREAM_CODECS = frozenset({"gzip", "x-gzip", "deflate"})


def _parse_content_encodings(headers: httpx.Headers) -> list[str]:
    raw_values = headers.get_list("content-encoding")
    encodings: list[str] = []
    for raw in raw_values:
        for token in raw.split(","):
            cleaned = token.strip().lower()
            if cleaned and cleaned != "identity":
                encodings.append(cleaned)
    return encodings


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


def _iter_raw_wire_chunks(resp: httpx.Response) -> Any:
    if getattr(resp, "is_stream_consumed", False):
        cached = getattr(resp, "_content", None)
        if isinstance(cached, (bytes, bytearray)):
            raw = bytes(cached)
            return (
                raw[offset : offset + _WIRE_CHUNK_SIZE]
                for offset in range(0, len(raw), _WIRE_CHUNK_SIZE)
            )
    return resp.iter_raw()


def _decompress_raw_stream_capped(
    url: str,
    resp: httpx.Response,
    max_bytes: int,
    *,
    codec: str,
    deadline: float | None,
    total_timeout_seconds: float | None,
    cancel_token: CancellationToken | None,
) -> bytes:
    msg = "Response exceeds max_response_bytes"
    status_code = resp.status_code
    buf = bytearray()
    saw_wire_bytes = False
    is_gzip = codec in _GZIP_CODECS
    decompressor: Any = zlib.decompressobj(16 + zlib.MAX_WBITS) if is_gzip else None

    try:
        for wire_chunk in _iter_raw_wire_chunks(resp):
            _check_stream_limits(
                url,
                status_code,
                deadline=deadline,
                total_timeout_seconds=total_timeout_seconds,
                cancel_token=cancel_token,
            )
            if not wire_chunk:
                continue
            saw_wire_bytes = True
            pending = bytes(wire_chunk)

            if decompressor is None:
                # RFC 1950 zlib-wrapped deflate first; fall back to raw RFC 1951 deflate.
                first_remaining = max_bytes - len(buf)
                first_step = min(_DECOMPRESS_SLICE_SIZE, first_remaining + 1)
                candidate = zlib.decompressobj(zlib.MAX_WBITS)
                try:
                    out = candidate.decompress(pending, first_step)
                except zlib.error:
                    candidate = zlib.decompressobj(-zlib.MAX_WBITS)
                    out = candidate.decompress(pending, first_step)
                decompressor = candidate
                if out:
                    buf.extend(out)
                if len(buf) > max_bytes:
                    raise d.FetchError(url, msg, status_code=status_code, retryable=False)
                pending = decompressor.unconsumed_tail
                if len(buf) == max_bytes and pending:
                    raise d.FetchError(url, msg, status_code=status_code, retryable=False)

            while pending:
                _check_stream_limits(
                    url,
                    status_code,
                    deadline=deadline,
                    total_timeout_seconds=total_timeout_seconds,
                    cancel_token=cancel_token,
                )
                remaining = max_bytes - len(buf)
                step = min(_DECOMPRESS_SLICE_SIZE, remaining + 1)
                out = decompressor.decompress(pending, step)
                if out:
                    buf.extend(out)
                if len(buf) > max_bytes:
                    raise d.FetchError(url, msg, status_code=status_code, retryable=False)
                pending = decompressor.unconsumed_tail
                if len(buf) == max_bytes and pending:
                    raise d.FetchError(url, msg, status_code=status_code, retryable=False)
                if is_gzip and decompressor.eof and decompressor.unused_data and not pending:
                    pending = decompressor.unused_data
                    decompressor = zlib.decompressobj(16 + zlib.MAX_WBITS)
                    continue
                if not out and not pending:
                    break

        if not saw_wire_bytes:
            return b""

        assert decompressor is not None
        while True:
            _check_stream_limits(
                url,
                status_code,
                deadline=deadline,
                total_timeout_seconds=total_timeout_seconds,
                cancel_token=cancel_token,
            )
            remaining = max_bytes - len(buf)
            step = min(_DECOMPRESS_SLICE_SIZE, remaining + 1)
            flushed = decompressor.flush(step)
            if flushed:
                buf.extend(flushed)
            if len(buf) > max_bytes:
                raise d.FetchError(url, msg, status_code=status_code, retryable=False)
            if not flushed:
                break

        if is_gzip and not decompressor.eof:
            raise d.FetchError(
                url,
                "Malformed compressed response: truncated gzip stream",
                status_code=status_code,
                retryable=False,
            )
    except zlib.error as exc:
        raise d.FetchError(
            url,
            f"Malformed compressed response: {exc}",
            status_code=status_code,
            retryable=False,
        ) from exc

    return bytes(buf)


def _read_capped_body(
    url: str,
    resp: httpx.Response,
    max_bytes: int,
    *,
    deadline: float | None = None,
    total_timeout_seconds: float | None = None,
    cancel_token: CancellationToken | None = None,
) -> str:
    msg = "Response exceeds max_response_bytes"
    status_code = resp.status_code
    _check_stream_limits(
        url,
        status_code,
        deadline=deadline,
        total_timeout_seconds=total_timeout_seconds,
        cancel_token=cancel_token,
    )
    raw_len = resp.headers.get("content-length")
    len_text = raw_len.strip() if raw_len is not None else ""
    if len_text.isascii() and len_text.isdigit() and int(len_text) > max_bytes:
        raise d.FetchError(url, msg, status_code=status_code, retryable=False)

    encodings = _parse_content_encodings(resp.headers)
    has_iter_raw = callable(getattr(resp, "iter_raw", None))

    if encodings and has_iter_raw:
        if len(encodings) > 1:
            raise d.FetchError(
                url,
                f"Malformed compressed response: unsupported stacked Content-Encoding "
                f"({', '.join(encodings)})",
                status_code=status_code,
                retryable=False,
            )
        codec = encodings[0]
        if codec in _SUPPORTED_STREAM_CODECS:
            raw_bytes = _decompress_raw_stream_capped(
                url,
                resp,
                max_bytes,
                codec=codec,
                deadline=deadline,
                total_timeout_seconds=total_timeout_seconds,
                cancel_token=cancel_token,
            )
        else:
            buf = bytearray()
            try:
                for chunk in resp.iter_bytes():
                    _check_stream_limits(
                        url,
                        status_code,
                        deadline=deadline,
                        total_timeout_seconds=total_timeout_seconds,
                        cancel_token=cancel_token,
                    )
                    buf.extend(chunk)
                    if len(buf) > max_bytes:
                        raise d.FetchError(url, msg, status_code=status_code, retryable=False)
            except (httpx.DecodingError, zlib.error) as exc:
                raise d.FetchError(
                    url,
                    f"Malformed compressed response: {exc}",
                    status_code=status_code,
                    retryable=False,
                ) from exc
            raw_bytes = bytes(buf)
    else:
        buf = bytearray()
        try:
            for chunk in resp.iter_bytes():
                _check_stream_limits(
                    url,
                    status_code,
                    deadline=deadline,
                    total_timeout_seconds=total_timeout_seconds,
                    cancel_token=cancel_token,
                )
                buf.extend(chunk)
                if len(buf) > max_bytes:
                    raise d.FetchError(url, msg, status_code=status_code, retryable=False)
        except (httpx.DecodingError, zlib.error) as exc:
            raise d.FetchError(
                url,
                f"Malformed compressed response: {exc}",
                status_code=status_code,
                retryable=False,
            ) from exc
        raw_bytes = bytes(buf)
        content_type = resp.headers.get("content-type", "")
        if not encodings and _is_gzip_payload(url, content_type, raw_bytes):
            raw_bytes = _decompress_gzip_capped(url, raw_bytes, max_bytes, status_code)

    try:
        return raw_bytes.decode(resp.encoding or "utf-8", errors="replace")
    except LookupError:
        return raw_bytes.decode("utf-8", errors="replace")


def _derive_total_timeout_seconds(client: httpx.Client, explicit: float | None) -> float:
    if explicit is not None:
        if not math.isfinite(explicit) or explicit <= 0.0:
            raise ValueError("total_timeout_seconds must be a finite number > 0")
        return float(explicit)
    client_timeout = getattr(client, "timeout", None)
    candidates = [
        float(val)
        for val in (
            getattr(client_timeout, "read", None),
            getattr(client_timeout, "connect", None),
            getattr(client_timeout, "pool", None),
        )
        if isinstance(val, (int, float)) and math.isfinite(val) and val > 0.0
    ]
    base = max(candidates) if candidates else 30.0
    return max(base * 2.0, base + 2.0)


def _raise_err(exc: Exception) -> d.RawDocument:
    raise exc


class CompliantHttpFetcher:
    """Synchronous HTTP fetcher enforcing robots.txt, rate limits, retries, and body caps."""

    def __init__(
        self, client: httpx.Client, robots: RobotsPolicy, rate_limiter: RateLimiter, *,
        http_cache: HttpCache | None = None,
        user_agent: str = "FaramirBot/0.6 (+https://github.com/gnbaba/Faramir)",
        max_retries: int = 3, max_redirects: int = 5, base_backoff_seconds: float = 1.0,
        max_backoff_seconds: float = 60.0, max_response_bytes: int = 5_242_880,
        sleep: Callable[[float], None] | None = None,
        jitter_fn: Callable[[float, float], float] | None = None,
        clock: Callable[[], datetime] | None = None,
        cancel_token: CancellationToken | None = None,
        url_validator: Callable[[str], str] | None = None,
        proxy_url: str | None = None,
        fast_fail_waf_statuses: frozenset[int] = frozenset(),
        total_timeout_seconds: float | None = None,
    ) -> None:
        self._client, self._robots, self._rate_limiter = client, robots, rate_limiter
        self._http_cache, self._user_agent = http_cache, user_agent
        self._max_retries, self._max_redirects = max_retries, max_redirects
        self._base_backoff, self._max_backoff = base_backoff_seconds, max_backoff_seconds
        self._max_response_bytes = max_response_bytes
        self._sleep = sleep or time.sleep
        self._jitter_fn = jitter_fn or random.uniform
        self._clock: Callable[[], datetime] = clock or (lambda: datetime.now(UTC))
        self._cancel_token = cancel_token
        self._url_validator: Callable[[str], str] = (
            url_validator if url_validator is not None else validate_public_http_url
        )
        self._proxy_url = d.validate_proxy_url(proxy_url)
        self._fast_fail_waf_statuses = frozenset(fast_fail_waf_statuses)
        self._total_timeout_seconds = _derive_total_timeout_seconds(
            client, total_timeout_seconds
        )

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
        return (
            (self._cancel_token is not None and self._cancel_token.is_cancelled)
            or self._client.is_closed
        )

    def _check_cancelled(self) -> None:
        if self._cancel_token is not None:
            self._cancel_token.raise_if_cancelled()
        if self._client.is_closed:
            raise JobCancelledError("HTTP client was closed")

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

    def _build_hop_timeout(self, remaining_seconds: float) -> httpx.Timeout:
        clamped = max(0.5, remaining_seconds)
        client_timeout = getattr(self._client, "timeout", None)

        def _cap(attr: str) -> float:
            raw = getattr(client_timeout, attr, None)
            if isinstance(raw, (int, float)) and math.isfinite(raw) and raw > 0.0:
                return max(0.5, min(float(raw), clamped))
            return clamped

        return httpx.Timeout(
            timeout=clamped,
            connect=_cap("connect"),
            read=_cap("read"),
            write=_cap("write"),
            pool=_cap("pool"),
        )

    def fetch(self, url: str, *, headers: Mapping[str, str] | None = None) -> d.RawDocument:
        """Fetch url synchronously with compliance checks, redirects, caching, and retries."""
        self._validate_target_url(url)
        base_headers = httpx.Headers(headers or {})
        if "user-agent" not in base_headers:
            base_headers["User-Agent"] = self._user_agent
        if "accept-encoding" not in base_headers:
            base_headers["Accept-Encoding"] = "gzip, deflate"
        effective_ua, initial_origin, current_url = base_headers["user-agent"], _origin(url), url
        deadline: float | None = None

        for redirects_followed in range(self._max_redirects + 1):
            self._enforce_compliance(current_url, effective_ua)
            if deadline is None:
                deadline = time.monotonic() + self._total_timeout_seconds
            hop_headers = self._build_hop_headers(base_headers, current_url, url, initial_origin)
            outcome = self._request_with_retries(current_url, hop_headers, deadline=deadline)
            if isinstance(outcome, d.RawDocument):
                return outcome
            current_url = self._resolve_redirect(current_url, outcome, redirects_followed)
        raise AssertionError("Unreachable redirect loop exit")

    def _enforce_compliance(self, url: str, effective_ua: str) -> None:
        self._check_cancelled()
        self._validate_target_url(self._robots_url_for(url))
        allowed = self._robots.is_allowed(url, effective_ua)
        self._check_cancelled()
        if not allowed:
            raise d.PolicyBlockedError(
                url, "Blocked by robots.txt", block_reason="robots_disallowed"
            )
        delay = self._robots.crawl_delay(url, effective_ua)
        self._check_cancelled()
        domain = (urlsplit(url).hostname or "").lower()
        self._rate_limiter.acquire(domain, min_interval_seconds=delay if delay is not None else 0.0)
        self._check_cancelled()

    def _build_hop_headers(
        self, base: httpx.Headers, current_url: str, initial_url: str,
        initial_origin: tuple[str, str],
    ) -> httpx.Headers:
        hop = httpx.Headers(base)
        if _origin(current_url) != initial_origin:
            for name in _CROSS_ORIGIN_STRIP_HEADERS:
                hop.pop(name, None)
        if current_url != initial_url:
            for name in _CONDITIONAL_HEADERS:
                hop.pop(name, None)
        if not _bypasses_http_cache(base):
            cached = self._http_cache.get(current_url) if self._http_cache is not None else None
            if cached is not None and cached.etag:
                hop["If-None-Match"] = cached.etag
            if cached is not None and cached.last_modified:
                hop["If-Modified-Since"] = cached.last_modified
        return hop

    def _resolve_redirect(self, current_url: str, redirect: _Redirect, followed: int) -> str:
        if not redirect.location:
            raise d.FetchError(
                current_url, "Redirect missing Location header", status_code=redirect.status_code
            )
        if followed >= self._max_redirects:
            raise d.FetchError(
                current_url, f"Exceeded max_redirects ({self._max_redirects})",
                status_code=redirect.status_code,
            )
        next_url = urljoin(current_url, redirect.location)
        self._validate_target_url(next_url)
        return next_url

    def _request_with_retries(
        self,
        url: str,
        headers: httpx.Headers,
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
            hop_timeout = self._build_hop_timeout(remaining)
            try:
                with self._client.stream(
                    "GET",
                    url,
                    headers=headers,
                    follow_redirects=False,
                    timeout=hop_timeout,
                ) as r:
                    outcome = self._handle_response(url, r, attempt, deadline=deadline)
            except d.FaramirError:
                raise
            except (httpx.DecodingError, zlib.error) as exc:
                detail = _redact_error_text(str(exc), self._proxy_url)
                raise d.FetchError(
                    url,
                    f"Malformed compressed response: {detail}",
                    retryable=False,
                ) from exc
            except httpx.TransportError as exc:
                if self._is_cancelled():
                    raise JobCancelledError("HTTP request cancelled") from exc
                if time.monotonic() >= deadline:
                    raise d.FetchError(
                        url,
                        f"Request exceeded total wall-clock deadline "
                        f"({self._total_timeout_seconds:.1f}s)",
                        retryable=False,
                    ) from exc
                if attempt >= self._max_retries:
                    raise d.FetchError(
                        url,
                        _redact_error_text(str(exc), self._proxy_url),
                        retryable=True,
                    ) from exc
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
            except httpx.HTTPError as exc:
                raise d.FetchError(
                    url,
                    _redact_error_text(str(exc), self._proxy_url),
                    retryable=False,
                ) from exc
            except RuntimeError as exc:
                if self._is_cancelled():
                    raise JobCancelledError("HTTP request cancelled") from exc
                raise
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
        resp: httpx.Response,
        attempt: int,
        *,
        deadline: float,
    ) -> d.RawDocument | _Redirect | float:
        status = resp.status_code
        if 200 <= status < 300:
            return self._read_success_response(url, resp, deadline=deadline)
        handler = _STATUS_DISPATCH.get(status)
        if handler is not None:
            return handler(self, url, resp)
        if (
            status in _RETRYABLE_STATUSES
            and status not in self._fast_fail_waf_statuses
            and attempt < self._max_retries
        ):
            return self._compute_backoff(attempt, resp.headers.get("retry-after"))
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
        resp: httpx.Response,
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
        etag, last_mod = resp.headers.get("etag"), resp.headers.get("last-modified")
        if self._http_cache is not None and (etag or last_mod):
            self._http_cache.put(d.HttpCacheEntry(
                url=url, etag=etag, last_modified=last_mod,
                status_code=resp.status_code, updated_at=now,
            ))
        return _build_doc(url, resp, body, now, not_modified=False)

    def _compute_backoff(self, attempt: int, retry_after: str | None) -> float:
        parsed = _parse_retry_after(retry_after)
        if parsed is not None:
            return min(self._max_backoff, parsed)
        exp_delay = self._base_backoff * (1 << attempt) + self._jitter_fn(0.0, self._base_backoff)
        return min(self._max_backoff, max(0.0, float(exp_delay)))


_StatusHandler = Callable[[CompliantHttpFetcher, str, httpx.Response], d.RawDocument | _Redirect]
_STATUS_DISPATCH: dict[int, _StatusHandler] = {
    **{c: lambda _f, _u, r: _Redirect(r.status_code, r.headers.get("location"))
       for c in (301, 302, 303, 307, 308)},
    304: lambda f, u, r: _build_doc(u, r, "", f._clock(), not_modified=True),
    402: lambda _f, u, r: _raise_err(
        d.NeedsPaidApiError(u, "HTTP 402 Payment Required", status_code=r.status_code)
    ),
    **{
        c: lambda _f, u, r: _raise_err(
            d.PolicyBlockedError(
                u,
                f"HTTP {r.status_code}",
                status_code=r.status_code,
                block_reason=_POLICY_BLOCK_REASON[r.status_code],
            )
        )
        for c in (401, 403, 451)
    },
}
