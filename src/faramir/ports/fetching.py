from __future__ import annotations

from collections.abc import Mapping
from typing import Protocol, runtime_checkable

from faramir.domain.models import HttpCacheEntry, RawDocument


@runtime_checkable
class RobotsPolicy(Protocol):
    """Evaluates robots.txt crawl permissions and delay directives."""

    def is_allowed(self, url: str, user_agent: str) -> bool:
        """Return True if user_agent is permitted to fetch url."""
        ...

    def crawl_delay(self, url: str, user_agent: str) -> float | None:
        """Return configured crawl-delay in seconds for url, if any."""
        ...

    def sitemaps(self, url: str) -> tuple[str, ...]:
        """Return deduplicated Sitemap URLs declared in robots.txt for url's origin."""
        ...

    def content_signals(self, url: str) -> Mapping[str, str]:
        """Return advisory Content-Signal key/value directives from robots.txt."""
        ...


@runtime_checkable
class RateLimiter(Protocol):
    """Synchronously throttles outbound requests per target key."""

    def acquire(self, key: str, min_interval_seconds: float = 0.0) -> None:
        """Block until the rate limit window allows the next request for key."""
        ...


@runtime_checkable
class HttpCache(Protocol):
    """Stores and retrieves conditional HTTP validation metadata."""

    def get(self, url: str) -> HttpCacheEntry | None:
        """Return cached ETag/Last-Modified metadata for url, if present."""
        ...

    def put(self, entry: HttpCacheEntry) -> None:
        """Persist updated conditional HTTP cache metadata."""
        ...


@runtime_checkable
class Fetcher(Protocol):
    """Executes policy-checked HTTP GET requests and returns raw documents."""

    def fetch(self, url: str, *, headers: Mapping[str, str] | None = None) -> RawDocument:
        """Fetch url synchronously and return a RawDocument."""
        ...
