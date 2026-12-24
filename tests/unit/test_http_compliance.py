from __future__ import annotations

from collections.abc import Callable, Iterator
from datetime import UTC, datetime

import httpx
import pytest

from faramir.domain import (
    FetchError,
    HttpCacheEntry,
    NeedsPaidApiError,
    PolicyBlockedError,
)
from faramir.domain.cancellation import CancellationToken
from faramir.domain.exceptions import JobCancelledError
from faramir.infrastructure.http import (
    CompliantHttpFetcher,
    DomainRateLimiter,
    ProtegoRobotsPolicy,
)
from faramir.ports import Fetcher, RateLimiter, RobotsPolicy


class _FakeClock:
    def __init__(self, initial: float = 100.0) -> None:
        self.now = initial

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


class _InMemoryHttpCache:
    def __init__(self) -> None:
        self.entries: dict[str, HttpCacheEntry] = {}

    def get(self, url: str) -> HttpCacheEntry | None:
        return self.entries.get(url)

    def put(self, entry: HttpCacheEntry) -> None:
        self.entries[entry.url] = entry


class _RecordingRateLimiter:
    def __init__(self) -> None:
        self.calls: list[tuple[str, float]] = []

    def acquire(self, key: str, min_interval_seconds: float = 0.0) -> None:
        self.calls.append((key, min_interval_seconds))


def _fixed_dt() -> datetime:
    return datetime(2026, 1, 1, 12, 0, 0, tzinfo=UTC)


def _allow_url(url: str) -> str:
    return url


def _make_client(handler: Callable[[httpx.Request], httpx.Response]) -> httpx.Client:
    return httpx.Client(transport=httpx.MockTransport(handler))


def test_protocol_compliance() -> None:
    client = _make_client(lambda req: httpx.Response(200, text="ok"))
    robots = ProtegoRobotsPolicy(client)
    limiter = DomainRateLimiter()
    fetcher = CompliantHttpFetcher(client, robots, limiter)

    assert isinstance(robots, RobotsPolicy)
    assert isinstance(limiter, RateLimiter)
    assert isinstance(fetcher, Fetcher)


def test_robots_200_allow_disallow_and_crawl_delay() -> None:
    robots_txt = (
        "User-agent: FaramirBot\n"
        "Disallow: /private\n"
        "Crawl-delay: 2.5\n"
        "\n"
        "User-agent: *\n"
        "Disallow: /admin\n"
    )
    client = _make_client(lambda req: httpx.Response(200, text=robots_txt))
    policy = ProtegoRobotsPolicy(client, user_agent="FaramirBot/0.1")

    assert policy.is_allowed("https://example.com/public", "") is True
    assert policy.is_allowed("https://example.com/private/doc", "") is False
    assert policy.crawl_delay("https://example.com/public", "") == 2.5
    assert policy.is_allowed("https://example.com/admin", "OtherBot/1.0") is False
    assert policy.crawl_delay("https://example.com/public", "OtherBot/1.0") is None


@pytest.mark.parametrize("status_code", [404, 418])
def test_robots_404_and_418_allow_all(status_code: int) -> None:
    client = _make_client(lambda req: httpx.Response(status_code))
    policy = ProtegoRobotsPolicy(client)

    assert policy.is_allowed("https://example.com/anything", "FaramirBot/0.1") is True
    assert policy.crawl_delay("https://example.com/anything", "FaramirBot/0.1") is None


@pytest.mark.parametrize("status_code", [401, 403])
def test_robots_401_and_403_disallow_all_and_cache(status_code: int) -> None:
    calls = 0

    def handler(req: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(status_code)

    clock = _FakeClock()
    policy = ProtegoRobotsPolicy(_make_client(handler), cache_ttl_seconds=60.0, clock=clock)

    assert policy.is_allowed("https://example.com/a", "FaramirBot/0.1") is False
    assert policy.is_allowed("https://example.com/b", "FaramirBot/0.1") is False
    assert policy.crawl_delay("https://example.com/a", "FaramirBot/0.1") is None
    assert calls == 1


@pytest.mark.parametrize("failure_mode", [429, 500, "connect_error"])
def test_robots_transient_failures_are_not_cached(failure_mode: int | str) -> None:
    calls = 0

    def handler(req: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        if calls == 1:
            if failure_mode == "connect_error":
                raise httpx.ConnectError("connection reset", request=req)
            assert isinstance(failure_mode, int)
            return httpx.Response(failure_mode)
        return httpx.Response(200, text="User-agent: *\nAllow: /\n")

    policy = ProtegoRobotsPolicy(_make_client(handler))

    assert policy.is_allowed("https://example.com/page", "FaramirBot/0.1") is False
    assert policy.is_allowed("https://example.com/page", "FaramirBot/0.1") is True
    assert calls == 2


def test_robots_ttl_cache_expires_and_refetches() -> None:
    calls = 0

    def handler(req: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(200, text="User-agent: *\nAllow: /\n")

    clock = _FakeClock(1000.0)
    policy = ProtegoRobotsPolicy(_make_client(handler), cache_ttl_seconds=30.0, clock=clock)

    assert policy.is_allowed("https://example.com/1", "FaramirBot/0.1") is True
    clock.advance(29.0)
    assert policy.is_allowed("https://example.com/2", "FaramirBot/0.1") is True
    assert calls == 1

    clock.advance(2.0)
    assert policy.is_allowed("https://example.com/3", "FaramirBot/0.1") is True
    assert calls == 2


def test_robots_truncates_body_at_max_robots_bytes() -> None:
    cap = 512 * 1024
    prefix = "User-agent: *\nDisallow: /early\n"
    padding = "#" * (cap - len(prefix) + 64)
    late_rule = "\nDisallow: /late\n"
    body = (prefix + padding + late_rule).encode("utf-8")

    client = _make_client(lambda req: httpx.Response(200, content=body))
    policy = ProtegoRobotsPolicy(client, max_robots_bytes=cap)

    assert policy.is_allowed("https://example.com/early", "FaramirBot/0.1") is False
    assert policy.is_allowed("https://example.com/late", "FaramirBot/0.1") is True


def test_rate_limiter_spacing_override_and_domain_isolation() -> None:
    clock = _FakeClock(10.0)
    sleeps: list[float] = []

    def fake_sleep(seconds: float) -> None:
        sleeps.append(seconds)
        clock.advance(seconds)

    limiter = DomainRateLimiter(
        default_interval_seconds=1.0,
        monotonic=clock,
        sleep=fake_sleep,
    )

    limiter.acquire("Example.COM")
    assert sleeps == []

    # Unrelated domain should not sleep
    limiter.acquire("other.org")
    assert sleeps == []

    # Immediate second hit on example.com waits 1.0s
    clock.advance(0.25)
    limiter.acquire("example.com")
    assert sleeps == [pytest.approx(0.75)]

    # Dynamic larger min_interval_seconds override is honored
    limiter.acquire("example.com", min_interval_seconds=3.0)
    assert sleeps == [pytest.approx(0.75), pytest.approx(3.0)]


def test_fetcher_invalid_url_raises_non_retryable() -> None:
    client = _make_client(lambda req: httpx.Response(200))
    fetcher = CompliantHttpFetcher(
        client, ProtegoRobotsPolicy(client), _RecordingRateLimiter(), url_validator=_allow_url
    )

    with pytest.raises(FetchError) as exc_info:
        fetcher.fetch("ftp://example.com/file")

    assert exc_info.value.retryable is False


def test_fetcher_uses_caller_ua_and_blocks_disallowed_without_target_hit() -> None:
    requested_paths: list[str] = []

    def handler(req: httpx.Request) -> httpx.Response:
        requested_paths.append(req.url.path)
        if req.url.path == "/robots.txt":
            return httpx.Response(
                200,
                text="User-agent: CustomBot\nDisallow: /secret\n\nUser-agent: *\nAllow: /\n",
            )
        return httpx.Response(200, text="should not reach")

    client = _make_client(handler)
    fetcher = CompliantHttpFetcher(
        client, ProtegoRobotsPolicy(client), _RecordingRateLimiter(), url_validator=_allow_url
    )

    with pytest.raises(PolicyBlockedError):
        fetcher.fetch(
            "https://example.com/secret/item",
            headers={"user-agent": "CustomBot/1.0"},
        )

    assert requested_paths == ["/robots.txt"]


def test_fetcher_conditional_headers_cache_put_and_304() -> None:
    seen_headers: list[dict[str, str]] = []
    step = 0

    def handler(req: httpx.Request) -> httpx.Response:
        nonlocal step
        if req.url.path == "/robots.txt":
            return httpx.Response(404)
        step += 1
        seen_headers.append(dict(req.headers))
        if step == 1:
            return httpx.Response(
                200,
                text="fresh body",
                headers={
                    "Content-Type": "text/html; charset=utf-8",
                    "ETag": '"v1"',
                    "Last-Modified": "Wed, 01 Jan 2026 00:00:00 GMT",
                },
            )
        return httpx.Response(
            304,
            headers={"ETag": '"v1"'},
        )

    cache = _InMemoryHttpCache()
    client = _make_client(handler)
    fetcher = CompliantHttpFetcher(
        client,
        ProtegoRobotsPolicy(client),
        _RecordingRateLimiter(),
        http_cache=cache,
        clock=_fixed_dt,
        url_validator=_allow_url,
    )

    first = fetcher.fetch("https://example.com/feed")
    assert first.status_code == 200
    assert first.body == "fresh body"
    assert first.not_modified is False
    assert first.etag == '"v1"'
    assert "https://example.com/feed" in cache.entries

    second = fetcher.fetch("https://example.com/feed")
    assert second.status_code == 304
    assert second.body == ""
    assert second.not_modified is True
    assert seen_headers[1]["if-none-match"] == '"v1"'
    assert seen_headers[1]["if-modified-since"] == "Wed, 01 Jan 2026 00:00:00 GMT"


def test_fetcher_non_retryable_status_codes_zero_retries() -> None:
    calls = 0
    status_to_return = 402

    def handler(req: httpx.Request) -> httpx.Response:
        nonlocal calls
        if req.url.path == "/robots.txt":
            return httpx.Response(404)
        calls += 1
        return httpx.Response(status_to_return)

    client = _make_client(handler)
    fetcher = CompliantHttpFetcher(
        client,
        ProtegoRobotsPolicy(client),
        _RecordingRateLimiter(),
        max_retries=3,
        url_validator=_allow_url,
    )

    with pytest.raises(NeedsPaidApiError):
        fetcher.fetch("https://example.com/paid")
    assert calls == 1

    for code in (401, 403, 451):
        calls = 0
        status_to_return = code
        with pytest.raises(PolicyBlockedError):
            fetcher.fetch("https://example.com/blocked")
        assert calls == 1

    calls = 0
    status_to_return = 404
    with pytest.raises(FetchError) as exc_info:
        fetcher.fetch("https://example.com/missing")
    assert calls == 1
    assert exc_info.value.retryable is False


def test_fetcher_retries_429_503_and_connect_error_then_raises() -> None:
    sleeps: list[float] = []
    attempt_responses: list[httpx.Response | Exception] = []

    def handler(req: httpx.Request) -> httpx.Response:
        if req.url.path == "/robots.txt":
            return httpx.Response(404)
        outcome = attempt_responses.pop(0)
        if isinstance(outcome, Exception):
            raise outcome
        return outcome

    client = _make_client(handler)
    fetcher = CompliantHttpFetcher(
        client,
        ProtegoRobotsPolicy(client),
        _RecordingRateLimiter(),
        max_retries=3,
        base_backoff_seconds=1.0,
        max_backoff_seconds=10.0,
        sleep=sleeps.append,
        jitter_fn=lambda _a, _b: 0.5,
        url_validator=_allow_url,
    )

    attempt_responses.extend(
        [
            httpx.Response(429, headers={"Retry-After": "99"}),
            httpx.Response(503),
            httpx.ConnectError("reset"),
            httpx.Response(200, text="recovered"),
        ]
    )
    doc = fetcher.fetch("https://example.com/flaky")
    assert doc.body == "recovered"
    assert sleeps == [10.0, 2.5, 4.5]

    sleeps.clear()
    attempt_responses.extend(
        [
            httpx.Response(503),
            httpx.Response(503),
            httpx.Response(503),
            httpx.Response(503),
        ]
    )
    with pytest.raises(FetchError) as exc_info:
        fetcher.fetch("https://example.com/down")
    assert exc_info.value.retryable is True
    assert exc_info.value.status_code == 503
    assert sleeps == [1.5, 2.5, 4.5]


def test_fetcher_aborts_oversized_content_length_and_stream() -> None:
    def cl_handler(req: httpx.Request) -> httpx.Response:
        if req.url.path == "/robots.txt":
            return httpx.Response(404)
        return httpx.Response(
            200,
            headers={"Content-Length": "100"},
            content=b"x" * 10,
        )

    cl_client = _make_client(cl_handler)
    cl_fetcher = CompliantHttpFetcher(
        cl_client,
        ProtegoRobotsPolicy(cl_client),
        _RecordingRateLimiter(),
        max_response_bytes=50,
        url_validator=_allow_url,
    )
    with pytest.raises(FetchError) as exc_cl:
        cl_fetcher.fetch("https://example.com/big-cl")
    assert exc_cl.value.retryable is False

    class _ChunkedStream(httpx.SyncByteStream):
        def __iter__(self) -> Iterator[bytes]:
            yield b"a" * 30
            yield b"b" * 30

    def stream_handler(req: httpx.Request) -> httpx.Response:
        if req.url.path == "/robots.txt":
            return httpx.Response(404)
        return httpx.Response(200, stream=_ChunkedStream())

    stream_client = _make_client(stream_handler)
    stream_fetcher = CompliantHttpFetcher(
        stream_client,
        ProtegoRobotsPolicy(stream_client),
        _RecordingRateLimiter(),
        max_response_bytes=50,
        url_validator=_allow_url,
    )
    with pytest.raises(FetchError) as exc_stream:
        stream_fetcher.fetch("https://example.com/big-stream")
    assert exc_stream.value.retryable is False


def test_fetcher_non_ascii_content_length_falls_through_to_stream_cap() -> None:
    def handler(req: httpx.Request) -> httpx.Response:
        if req.url.path == "/robots.txt":
            return httpx.Response(404)
        if req.url.path == "/small":
            return httpx.Response(200, headers=[(b"content-length", b"\xb2")], content=b"ok")
        return httpx.Response(200, headers=[(b"content-length", b"\xb2")], content=b"x" * 60)

    client = _make_client(handler)
    fetcher = CompliantHttpFetcher(
        client,
        ProtegoRobotsPolicy(client),
        _RecordingRateLimiter(),
        max_response_bytes=50,
        url_validator=_allow_url,
    )
    assert fetcher.fetch("https://example.com/small").body == "ok"
    with pytest.raises(FetchError) as exc_big:
        fetcher.fetch("https://example.com/big")
    assert exc_big.value.retryable is False


def test_robots_userinfo_stripped_and_malformed_authority_fails_closed() -> None:
    robots_requests: list[str] = []

    def handler(req: httpx.Request) -> httpx.Response:
        robots_requests.append(str(req.url))
        return httpx.Response(200, text="User-agent: *\nDisallow: /private\n")

    policy = ProtegoRobotsPolicy(_make_client(handler))
    assert policy.is_allowed("https://user:pass@example.com/public", "FaramirBot/0.1") is True
    assert policy.is_allowed("https://example.com/private", "FaramirBot/0.1") is False
    assert robots_requests == ["https://example.com/robots.txt"]
    assert policy.is_allowed("https://example.com:99999/page", "FaramirBot/0.1") is False
    assert policy.is_allowed("https://example.com:bad/page", "FaramirBot/0.1") is False
    assert len(robots_requests) == 1


def test_fetcher_redirect_checks_robots_and_strips_sensitive_headers() -> None:
    requested_urls: list[str] = []
    seen_headers_by_path: dict[str, dict[str, str]] = {}

    def handler(req: httpx.Request) -> httpx.Response:
        requested_urls.append(str(req.url))
        if req.url.host == "a.example" and req.url.path == "/robots.txt":
            return httpx.Response(404)
        if req.url.host == "a.example" and req.url.path == "/start":
            seen_headers_by_path["/start"] = dict(req.headers)
            return httpx.Response(302, headers={"Location": "/rel"})
        if req.url.host == "a.example" and req.url.path == "/rel":
            seen_headers_by_path["/rel"] = dict(req.headers)
            return httpx.Response(302, headers={"Location": "https://b.example/final"})
        if req.url.host == "b.example" and req.url.path == "/robots.txt":
            return httpx.Response(200, text="User-agent: *\nAllow: /\n")
        if req.url.host == "b.example" and req.url.path == "/final":
            seen_headers_by_path["/final"] = dict(req.headers)
            return httpx.Response(200, text="done")
        return httpx.Response(404)

    cache = _InMemoryHttpCache()
    cache.put(
        HttpCacheEntry(
            url="https://a.example/start",
            etag='"start-etag"',
            last_modified="Wed, 01 Jan 2026 00:00:00 GMT",
            status_code=200,
            updated_at=_fixed_dt(),
        )
    )
    cache.put(
        HttpCacheEntry(
            url="https://a.example/rel",
            etag='"rel-etag"',
            status_code=200,
            updated_at=_fixed_dt(),
        )
    )
    client = _make_client(handler)
    fetcher = CompliantHttpFetcher(
        client,
        ProtegoRobotsPolicy(client),
        _RecordingRateLimiter(),
        http_cache=cache,
        clock=_fixed_dt,
        url_validator=_allow_url,
    )

    doc = fetcher.fetch(
        "https://a.example/start",
        headers={
            "If-None-Match": '"caller-etag"',
            "If-Modified-Since": "Thu, 02 Jan 2026 00:00:00 GMT",
            "Authorization": "Bearer secret",
            "Proxy-Authorization": "Basic proxy",
            "Cookie": "session=abc",
        },
    )
    assert doc.body == "done"
    assert doc.url == "https://b.example/final"
    # Same-origin redirect hop gets its own cached ETag and does not leak /start conditional headers
    assert seen_headers_by_path["/rel"].get("if-none-match") == '"rel-etag"'
    assert "if-modified-since" not in seen_headers_by_path["/rel"]
    assert seen_headers_by_path["/rel"].get("authorization") == "Bearer secret"
    assert seen_headers_by_path["/rel"].get("cookie") == "session=abc"
    # Cross-origin redirect strips conditional and credential headers
    assert "if-none-match" not in seen_headers_by_path["/final"]
    assert "if-modified-since" not in seen_headers_by_path["/final"]
    assert "authorization" not in seen_headers_by_path["/final"]
    assert "proxy-authorization" not in seen_headers_by_path["/final"]
    assert "cookie" not in seen_headers_by_path["/final"]

    # Now block b.example via robots and verify /final is never requested
    requested_urls.clear()

    def blocked_handler(req: httpx.Request) -> httpx.Response:
        requested_urls.append(str(req.url))
        if req.url.host == "a.example" and req.url.path == "/robots.txt":
            return httpx.Response(404)
        if req.url.host == "a.example" and req.url.path == "/start":
            return httpx.Response(302, headers={"Location": "https://b.example/blocked"})
        if req.url.host == "b.example" and req.url.path == "/robots.txt":
            return httpx.Response(200, text="User-agent: *\nDisallow: /blocked\n")
        return httpx.Response(200, text="must not be hit")

    blocked_client = _make_client(blocked_handler)
    blocked_fetcher = CompliantHttpFetcher(
        blocked_client,
        ProtegoRobotsPolicy(blocked_client),
        _RecordingRateLimiter(),
        url_validator=_allow_url,
    )
    with pytest.raises(PolicyBlockedError):
        blocked_fetcher.fetch("https://a.example/start")
    assert "https://b.example/blocked" not in requested_urls


def test_fetcher_rejects_redirect_loops_and_missing_location() -> None:
    def loop_handler(req: httpx.Request) -> httpx.Response:
        if req.url.path == "/robots.txt":
            return httpx.Response(404)
        return httpx.Response(302, headers={"Location": "https://example.com/loop"})

    loop_client = _make_client(loop_handler)
    loop_fetcher = CompliantHttpFetcher(
        loop_client,
        ProtegoRobotsPolicy(loop_client),
        _RecordingRateLimiter(),
        max_redirects=2,
        url_validator=_allow_url,
    )
    with pytest.raises(FetchError) as exc_loop:
        loop_fetcher.fetch("https://example.com/loop")
    assert exc_loop.value.retryable is False

    def missing_loc_handler(req: httpx.Request) -> httpx.Response:
        if req.url.path == "/robots.txt":
            return httpx.Response(404)
        return httpx.Response(302)

    missing_client = _make_client(missing_loc_handler)
    missing_fetcher = CompliantHttpFetcher(
        missing_client,
        ProtegoRobotsPolicy(missing_client),
        _RecordingRateLimiter(),
        url_validator=_allow_url,
    )
    with pytest.raises(FetchError) as exc_missing:
        missing_fetcher.fetch("https://example.com/noloc")
    assert exc_missing.value.retryable is False


@pytest.mark.parametrize(
    "cache_control_header",
    [
        {"Cache-Control": "no-cache"},
        {"cache-control": "NO-CACHE, max-age=0"},
        {"Cache-Control": 'private, no-cache="Set-Cookie"'},
        {"Cache-Control": "no-store"},
    ],
)
def test_fetcher_cache_control_no_cache_bypasses_conditional_headers_across_redirects(
    cache_control_header: dict[str, str],
) -> None:
    seen_headers: dict[str, dict[str, str]] = {}

    def handler(req: httpx.Request) -> httpx.Response:
        if req.url.path == "/robots.txt":
            return httpx.Response(404)
        seen_headers[req.url.path] = dict(req.headers)
        if req.url.path == "/start":
            return httpx.Response(302, headers={"Location": "/final"})
        return httpx.Response(200, text="fresh-after-redirect")

    cache = _InMemoryHttpCache()
    cache.put(
        HttpCacheEntry(
            url="https://example.com/start",
            etag='"start-v1"',
            last_modified="Wed, 01 Jan 2026 00:00:00 GMT",
            status_code=200,
            updated_at=_fixed_dt(),
        )
    )
    cache.put(
        HttpCacheEntry(
            url="https://example.com/final",
            etag='"final-v1"',
            last_modified="Thu, 02 Jan 2026 00:00:00 GMT",
            status_code=200,
            updated_at=_fixed_dt(),
        )
    )

    client = _make_client(handler)
    fetcher = CompliantHttpFetcher(
        client,
        ProtegoRobotsPolicy(client),
        _RecordingRateLimiter(),
        http_cache=cache,
        clock=_fixed_dt,
        url_validator=_allow_url,
    )

    # Normal call attaches conditional headers from HttpCache on both hops
    seen_headers.clear()
    normal_doc = fetcher.fetch("https://example.com/start")
    assert normal_doc.body == "fresh-after-redirect"
    assert seen_headers["/start"].get("if-none-match") == '"start-v1"'
    assert seen_headers["/start"].get("if-modified-since") == "Wed, 01 Jan 2026 00:00:00 GMT"
    assert seen_headers["/final"].get("if-none-match") == '"final-v1"'
    assert seen_headers["/final"].get("if-modified-since") == "Thu, 02 Jan 2026 00:00:00 GMT"

    # Cache-Control bypass call omits conditional headers across every redirect hop
    seen_headers.clear()
    fresh_doc = fetcher.fetch("https://example.com/start", headers=cache_control_header)
    assert fresh_doc.body == "fresh-after-redirect"
    assert "if-none-match" not in seen_headers["/start"]
    assert "if-modified-since" not in seen_headers["/start"]
    assert "if-none-match" not in seen_headers["/final"]
    assert "if-modified-since" not in seen_headers["/final"]


def test_fetcher_cancel_during_transport_error_aborts_with_zero_retries_and_zero_sleep() -> None:
    token = CancellationToken()
    attempts = 0
    sleeps: list[float] = []

    def handler(req: httpx.Request) -> httpx.Response:
        nonlocal attempts
        if req.url.path == "/robots.txt":
            return httpx.Response(404)
        attempts += 1
        token.cancel()
        raise httpx.ReadError("socket closed", request=req)

    client = _make_client(handler)
    fetcher = CompliantHttpFetcher(
        client,
        ProtegoRobotsPolicy(client),
        _RecordingRateLimiter(),
        max_retries=3,
        sleep=sleeps.append,
        cancel_token=token,
        url_validator=_allow_url,
    )

    with pytest.raises(JobCancelledError):
        fetcher.fetch("https://example.com/slow")

    assert attempts == 1
    assert sleeps == []


def test_fetcher_closed_client_runtime_error_maps_to_cancelled_while_real_bugs_propagate() -> None:
    # Case 1: token.cancel() closes client -> RuntimeError maps to JobCancelledError (0 retries)
    token = CancellationToken()
    attempts = 0
    sleeps: list[float] = []

    def handler_closed(req: httpx.Request) -> httpx.Response:
        nonlocal attempts
        if req.url.path == "/robots.txt":
            return httpx.Response(404)
        attempts += 1
        raise RuntimeError("Cannot send a request, as the client has been closed.")

    client = _make_client(handler_closed)
    token.register(client)
    fetcher = CompliantHttpFetcher(
        client,
        ProtegoRobotsPolicy(client),
        _RecordingRateLimiter(),
        max_retries=3,
        sleep=sleeps.append,
        cancel_token=token,
        url_validator=_allow_url,
    )

    # Pre-warm robots cache before cancelling
    assert fetcher._robots.is_allowed("https://example.com/closed", "FaramirBot/0.1") is True
    token.cancel()

    with pytest.raises(JobCancelledError):
        fetcher.fetch("https://example.com/closed")
    assert attempts == 0
    assert sleeps == []

    # Case 2: RuntimeError raised mid-request after token.cancel() maps to JobCancelledError
    token2 = CancellationToken()
    attempts2 = 0

    def handler_mid_cancel(req: httpx.Request) -> httpx.Response:
        nonlocal attempts2
        if req.url.path == "/robots.txt":
            return httpx.Response(404)
        attempts2 += 1
        token2.cancel()
        raise RuntimeError("Cannot send a request, as the client has been closed.")

    client2 = _make_client(handler_mid_cancel)
    fetcher2 = CompliantHttpFetcher(
        client2,
        ProtegoRobotsPolicy(client2),
        _RecordingRateLimiter(),
        max_retries=3,
        sleep=sleeps.append,
        cancel_token=token2,
        url_validator=_allow_url,
    )
    with pytest.raises(JobCancelledError):
        fetcher2.fetch("https://example.com/mid")
    assert attempts2 == 1
    assert sleeps == []

    # Case 3: Genuine RuntimeError when NOT cancelled must NOT be masked
    client3 = _make_client(
        lambda req: (
            httpx.Response(404)
            if req.url.path == "/robots.txt"
            else (_ for _ in ()).throw(RuntimeError("unexpected transport bug"))
        )
    )
    fetcher3 = CompliantHttpFetcher(
        client3,
        ProtegoRobotsPolicy(client3),
        _RecordingRateLimiter(),
        max_retries=3,
        cancel_token=CancellationToken(),
        url_validator=_allow_url,
    )
    with pytest.raises(RuntimeError, match="unexpected transport bug"):
        fetcher3.fetch("https://example.com/bug")

