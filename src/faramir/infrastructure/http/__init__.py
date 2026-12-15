from __future__ import annotations

from faramir.infrastructure.http.fallback_fetcher import FallbackBrowserFetcher
from faramir.infrastructure.http.httpx_fetcher import CompliantHttpFetcher
from faramir.infrastructure.http.rate_limiter import DomainRateLimiter
from faramir.infrastructure.http.robots import ProtegoRobotsPolicy

__all__ = [
    "CompliantHttpFetcher",
    "DomainRateLimiter",
    "FallbackBrowserFetcher",
    "ProtegoRobotsPolicy",
]
