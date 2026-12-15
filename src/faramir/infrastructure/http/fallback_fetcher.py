from __future__ import annotations

from collections.abc import Mapping
from urllib.parse import urlsplit

from faramir.domain.cancellation import CancellationToken
from faramir.domain.exceptions import PolicyBlockedError
from faramir.domain.html_cleaner import detect_js_rendered_shell
from faramir.domain.memory import normalize_domain_key
from faramir.domain.models import RawDocument
from faramir.ports.browser import BrowserRenderer
from faramir.ports.fetching import Fetcher, RateLimiter, RobotsPolicy
from faramir.ports.memory import SiteMemoryStore

_HTML_SNIFF_PREFIXES = ("<!doctype html", "<html", "<head", "<body")


def _resolve_user_agent(headers: Mapping[str, str] | None, default_ua: str) -> str:
    if headers:
        for key, value in headers.items():
            if key.strip().lower() == "user-agent" and value.strip():
                return value.strip()
    return default_ua


def _is_html_document(doc: RawDocument) -> bool:
    ctype = (doc.content_type or "").strip().lower()
    if "html" in ctype:
        return True
    if ctype:
        return False
    return doc.body.lstrip()[:64].lower().startswith(_HTML_SNIFF_PREFIXES)


class FallbackBrowserFetcher:
    """Fetcher decorator escalating JS-rendered HTML shells to an optional BrowserRenderer."""

    def __init__(
        self,
        primary: Fetcher,
        browser_renderer: BrowserRenderer,
        robots_policy: RobotsPolicy,
        rate_limiter: RateLimiter,
        *,
        user_agent: str = "FaramirBot/0.1",
        memory_store: SiteMemoryStore | None = None,
        cancel_token: CancellationToken | None = None,
    ) -> None:
        self._primary = primary
        self._browser_renderer = browser_renderer
        self._robots_policy = robots_policy
        self._rate_limiter = rate_limiter
        self._user_agent = user_agent
        self._memory_store = memory_store
        self._cancel_token = cancel_token

    def fetch(self, url: str, *, headers: Mapping[str, str] | None = None) -> RawDocument:
        """Fetch url via HTTP first, or render directly if site memory marks requires_js=true."""
        effective_ua = _resolve_user_agent(headers, self._user_agent)

        if self._domain_requires_js(url):
            if not self._robots_policy.is_allowed(url, effective_ua):
                raise PolicyBlockedError(url, "Blocked by robots.txt")
            self._acquire_rate_limit(url, effective_ua)
            return self._render(url, effective_ua=effective_ua, headers=headers)

        doc = self._primary.fetch(url, headers=headers)
        if (
            doc.status_code != 200
            or doc.not_modified
            or not _is_html_document(doc)
            or not detect_js_rendered_shell(doc.body)
        ):
            return doc

        target_url = doc.url
        self._acquire_rate_limit(target_url, effective_ua)
        return self._render(target_url, effective_ua=effective_ua, headers=headers)

    def _domain_requires_js(self, url: str) -> bool:
        if self._memory_store is None:
            return False
        domain = normalize_domain_key(url)
        if domain is None:
            return False
        try:
            playbook = self._memory_store.load(domain)
        except Exception:
            return False
        return playbook is not None and playbook.requires_js is True

    def _acquire_rate_limit(self, url: str, effective_ua: str) -> None:
        delay = self._robots_policy.crawl_delay(url, effective_ua)
        min_interval = float(delay) if delay is not None else 0.0
        domain = (urlsplit(url).hostname or "").lower()
        self._rate_limiter.acquire(domain, min_interval_seconds=min_interval)

    def _render(
        self,
        url: str,
        *,
        effective_ua: str,
        headers: Mapping[str, str] | None,
    ) -> RawDocument:
        if self._cancel_token is not None:
            self._cancel_token.raise_if_cancelled()
        return self._browser_renderer.render(
            url,
            user_agent=effective_ua,
            headers=headers,
            cancel_token=self._cancel_token,
            is_url_allowed=lambda candidate: self._robots_policy.is_allowed(
                candidate, effective_ua
            ),
        )
