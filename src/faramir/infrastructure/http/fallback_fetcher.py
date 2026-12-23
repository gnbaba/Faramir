from __future__ import annotations

from collections.abc import Mapping
from urllib.parse import urlsplit, urlunsplit

from faramir.domain.cancellation import CancellationToken
from faramir.domain.exceptions import PolicyBlockedError
from faramir.domain.html_cleaner import detect_js_rendered_shell
from faramir.domain.memory import normalize_domain_key
from faramir.domain.models import RawDocument
from faramir.domain.selectors import LoadMoreSpec
from faramir.ports.browser import BrowserRenderer
from faramir.ports.fetching import Fetcher, RateLimiter, RobotsPolicy
from faramir.ports.memory import SiteMemoryStore

_HTML_SNIFF_PREFIXES = ("<!doctype html", "<html", "<head", "<body")


def _strip_fragment(url: str) -> str:
    parsed = urlsplit(url)
    return urlunsplit((parsed.scheme, parsed.netloc, parsed.path, parsed.query, ""))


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
        load_more: LoadMoreSpec | None = None,
        load_more_url: str | None = None,
        capture_json_responses: bool = False,
    ) -> None:
        self._primary = primary
        self._browser_renderer = browser_renderer
        self._robots_policy = robots_policy
        self._rate_limiter = rate_limiter
        self._user_agent = user_agent
        self._memory_store = memory_store
        self._cancel_token = cancel_token
        self._load_more = load_more
        self._load_more_url = _strip_fragment(load_more_url) if load_more_url is not None else None
        self._capture_json_responses = capture_json_responses

    def _effective_load_more(self, url: str) -> LoadMoreSpec | None:
        if self._load_more is None:
            return None
        if self._load_more_url is None:
            return self._load_more
        return self._load_more if _strip_fragment(url) == self._load_more_url else None

    def fetch(self, url: str, *, headers: Mapping[str, str] | None = None) -> RawDocument:
        """Fetch url via HTTP first, or render directly if requires_js or load_more applies."""
        effective_ua = _resolve_user_agent(headers, self._user_agent)
        active_load_more = self._effective_load_more(url)

        if self._domain_requires_js(url) or active_load_more is not None:
            if not self._robots_policy.is_allowed(url, effective_ua):
                raise PolicyBlockedError(url, "Blocked by robots.txt")
            self._acquire_rate_limit(url, effective_ua)
            return self._render(
                url,
                effective_ua=effective_ua,
                headers=headers,
                load_more=active_load_more,
            )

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
        return self._render(
            target_url,
            effective_ua=effective_ua,
            headers=headers,
            load_more=self._effective_load_more(target_url),
        )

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
        load_more: LoadMoreSpec | None = None,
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
            load_more=load_more,
            capture_json_responses=self._capture_json_responses,
        )
