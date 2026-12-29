from __future__ import annotations

import threading
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from urllib.parse import urljoin, urlsplit

import httpx
import protego

from faramir.domain.exceptions import FetchError, PolicyBlockedError
from faramir.domain.models import validate_http_url
from faramir.infrastructure.http.ssrf import validate_public_http_url

_REDIRECT_STATUSES = frozenset({301, 302, 303, 307, 308})
_DEFAULT_MAX_REDIRECTS = 5


@dataclass(frozen=True)
class _RobotsEntry:
    expires_at: float
    parser: protego.Protego | None
    static_allowed: bool
    sitemaps: tuple[str, ...] = ()
    content_signals: Mapping[str, str] = field(default_factory=dict)


def _extract_sitemaps(parser: protego.Protego) -> tuple[str, ...]:
    valid: list[str] = []
    seen: set[str] = set()
    for raw in parser.sitemaps:
        candidate = str(raw).strip()
        if not candidate or candidate in seen:
            continue
        try:
            validate_http_url(candidate)
            parsed = urlsplit(candidate)
            _ = parsed.port
        except ValueError:
            continue
        if parsed.username is not None or parsed.password is not None:
            continue
        seen.add(candidate)
        valid.append(candidate)
    return tuple(valid)


def _parse_content_signals(text: str) -> dict[str, str]:
    signals: dict[str, str] = {}
    for raw_line in text.splitlines():
        cleaned = raw_line.split("#", 1)[0].strip()
        if not cleaned:
            continue
        directive, sep, value = cleaned.partition(":")
        if sep != ":" or directive.strip().lower() != "content-signal":
            continue
        for part in value.split(","):
            key_raw, eq, val_raw = part.partition("=")
            if eq != "=":
                continue
            key = key_raw.strip().lower()
            val = val_raw.strip().lower()
            if key and val:
                signals[key] = val
    return signals


def _extract_origin(url: str) -> tuple[str, str] | None:
    """Return userinfo-free (scheme, authority) for HTTP(S) URLs, or None if malformed."""
    parsed = urlsplit(url)
    scheme = parsed.scheme.lower()
    host = parsed.hostname
    try:
        port = parsed.port
    except ValueError:
        return None
    if scheme not in {"http", "https"} or not host:
        return None
    host_part = f"[{host}]" if ":" in host else host
    authority = f"{host_part}:{port}" if port is not None else host_part
    return (scheme, authority)


def _classify_non_200(status_code: int) -> tuple[bool, bool]:
    """Return (allowed, should_cache) for non-200 robots.txt status codes."""
    if status_code in {401, 403}:
        return False, True
    if 400 <= status_code < 500 and status_code != 429:
        return True, True
    return False, False


class ProtegoRobotsPolicy:
    """Thread-safe RFC 9309 robots.txt policy backed by protego and httpx."""

    def __init__(
        self,
        client: httpx.Client,
        *,
        user_agent: str = "FaramirBot/0.6 (+https://github.com/gnbaba/Faramir)",
        cache_ttl_seconds: float = 3600.0,
        max_robots_bytes: int = 524_288,
        max_redirects: int = _DEFAULT_MAX_REDIRECTS,
        url_validator: Callable[[str], str] | None = None,
        clock: Callable[[], float] | None = None,
    ) -> None:
        self._client = client
        self._user_agent = user_agent
        self._cache_ttl_seconds = cache_ttl_seconds
        self._max_robots_bytes = max_robots_bytes
        self._max_redirects = max(0, max_redirects)
        self._url_validator: Callable[[str], str] = (
            url_validator if url_validator is not None else validate_public_http_url
        )
        self._clock = clock or time.monotonic
        self._lock = threading.Lock()
        self._cache: dict[tuple[str, str], _RobotsEntry] = {}

    def is_allowed(self, url: str, user_agent: str) -> bool:
        """Return True if user_agent is permitted to fetch url."""
        effective_ua = user_agent.strip() or self._user_agent
        entry = self._get_entry(url)
        if entry.parser is None:
            return entry.static_allowed
        return bool(entry.parser.can_fetch(url, effective_ua))

    def crawl_delay(self, url: str, user_agent: str) -> float | None:
        """Return configured crawl-delay in seconds for url, if any."""
        effective_ua = user_agent.strip() or self._user_agent
        entry = self._get_entry(url)
        if entry.parser is None:
            return None
        delay = entry.parser.crawl_delay(effective_ua)
        return float(delay) if delay is not None else None

    def sitemaps(self, url: str) -> tuple[str, ...]:
        """Return deduplicated Sitemap URLs declared in robots.txt for url's origin."""
        return self._get_entry(url).sitemaps

    def content_signals(self, url: str) -> Mapping[str, str]:
        """Return advisory Content-Signal key/value directives from robots.txt."""
        return dict(self._get_entry(url).content_signals)

    def _get_entry(self, url: str) -> _RobotsEntry:
        origin = _extract_origin(url)
        if origin is None:
            return _RobotsEntry(expires_at=0.0, parser=None, static_allowed=False)

        with self._lock:
            cached = self._cache.get(origin)
            if cached is not None and self._clock() < cached.expires_at:
                return cached

        entry, should_cache = self._fetch_robots(origin[0], origin[1])
        if should_cache:
            with self._lock:
                self._cache[origin] = entry
        return entry

    def _fetch_robots(self, scheme: str, authority: str) -> tuple[_RobotsEntry, bool]:
        fail_closed = (_RobotsEntry(expires_at=0.0, parser=None, static_allowed=False), False)
        current_url = f"{scheme}://{authority}/robots.txt"
        try:
            for hops in range(self._max_redirects + 1):
                with self._client.stream(
                    "GET",
                    current_url,
                    headers={"User-Agent": self._user_agent},
                    follow_redirects=False,
                ) as resp:
                    if resp.status_code in _REDIRECT_STATUSES:
                        location = resp.headers.get("location")
                        if not location or hops >= self._max_redirects:
                            return fail_closed
                        next_url = urljoin(current_url, location)
                        try:
                            self._url_validator(next_url)
                        except (PolicyBlockedError, FetchError, ValueError):
                            return fail_closed
                        current_url = next_url
                        continue
                    if resp.status_code == 200:
                        text = self._read_capped_body(resp)
                        parser = protego.Protego.parse(text)
                        entry = _RobotsEntry(
                            expires_at=self._clock() + self._cache_ttl_seconds,
                            parser=parser,
                            static_allowed=True,
                            sitemaps=_extract_sitemaps(parser),
                            content_signals=_parse_content_signals(text),
                        )
                        return entry, True
                    allowed, should_cache = _classify_non_200(resp.status_code)
                    ttl = self._cache_ttl_seconds if should_cache else 0.0
                    return (
                        _RobotsEntry(
                            expires_at=self._clock() + ttl,
                            parser=None,
                            static_allowed=allowed,
                        ),
                        should_cache,
                    )
        except (httpx.HTTPError, httpx.InvalidURL):
            return fail_closed
        return fail_closed

    def _read_capped_body(self, resp: httpx.Response) -> str:
        buf = bytearray()
        for chunk in resp.iter_bytes():
            buf.extend(chunk)
            if len(buf) >= self._max_robots_bytes:
                break
        return bytes(buf[: self._max_robots_bytes]).decode("utf-8", errors="replace")
