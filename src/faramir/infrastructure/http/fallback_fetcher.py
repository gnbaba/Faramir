from __future__ import annotations

from collections.abc import Mapping
from urllib.parse import urlsplit, urlunsplit

from faramir.domain.cancellation import CancellationToken
from faramir.domain.exceptions import (
    BrowserUnavailableError,
    FetchError,
    JobCancelledError,
    PolicyBlockedError,
)
from faramir.domain.html_cleaner import detect_js_rendered_shell
from faramir.domain.interstitial import classify_interstitial
from faramir.domain.memory import normalize_domain_key
from faramir.domain.models import RawDocument
from faramir.domain.selectors import LoadMoreSpec
from faramir.ports.browser import BrowserRenderer
from faramir.ports.fetching import Fetcher, RateLimiter, RobotsPolicy
from faramir.ports.memory import SiteMemoryStore

_HTML_SNIFF_PREFIXES = ("<!doctype html", "<html", "<head", "<body")
_NON_ESCALATING_POLICY_REASONS = frozenset(
    {"robots_disallowed", "ssrf_blocked", "http_401", "http_451"}
)
_NON_ESCALATING_POLICY_STATUSES = frozenset({401, 451})
_ESCALATING_FETCH_STATUSES = frozenset({429, 430, 503})
_ESCALATING_FETCH_REASONS = frozenset({"http_429", "http_430", "http_503"})
_HARD_POLICY_REASONS = frozenset({"robots_disallowed", "ssrf_blocked"})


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
    """Fetcher decorator escalating JS shells and WAF soft-blocks to a BrowserRenderer."""

    def __init__(
        self,
        primary: Fetcher,
        browser_renderer: BrowserRenderer,
        robots_policy: RobotsPolicy,
        rate_limiter: RateLimiter,
        *,
        user_agent: str = "FaramirBot/0.6 (+https://github.com/gnbaba/Faramir)",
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

    def _is_cancelled(self) -> bool:
        return self._cancel_token is not None and self._cancel_token.is_cancelled

    def _should_escalate_policy_error(self, exc: PolicyBlockedError) -> bool:
        if self._is_cancelled():
            return False
        if exc.block_reason in _NON_ESCALATING_POLICY_REASONS:
            return False
        if exc.status_code in _NON_ESCALATING_POLICY_STATUSES:
            return False
        return exc.status_code == 403 and exc.block_reason == "http_403_waf"

    def _should_escalate_fetch_error(self, exc: FetchError) -> bool:
        if self._is_cancelled():
            return False
        if isinstance(exc, BrowserUnavailableError):
            return False
        return (
            exc.status_code in _ESCALATING_FETCH_STATUSES
            and exc.block_reason in _ESCALATING_FETCH_REASONS
        )

    def _escalate_after_error(
        self,
        url: str,
        original_exc: PolicyBlockedError | FetchError,
        *,
        effective_ua: str,
        headers: Mapping[str, str] | None,
    ) -> RawDocument:
        if self._cancel_token is not None:
            self._cancel_token.raise_if_cancelled()
        self._acquire_rate_limit(url, effective_ua)
        try:
            return self._render(
                url,
                effective_ua=effective_ua,
                headers=headers,
                load_more=self._effective_load_more(url),
            )
        except JobCancelledError:
            raise
        except PolicyBlockedError as browser_exc:
            if browser_exc.block_reason in _HARD_POLICY_REASONS:
                raise
            raise FetchError(
                url,
                (
                    f"Primary HTTP failed ({original_exc.reason}); "
                    f"browser fallback also failed ({browser_exc.reason})"
                ),
                status_code=browser_exc.status_code or original_exc.status_code,
                retryable=False,
                block_reason=browser_exc.block_reason or original_exc.block_reason,
            ) from browser_exc
        except BrowserUnavailableError as browser_exc:
            raise BrowserUnavailableError(
                url,
                (
                    f"Primary HTTP failed ({original_exc.reason}); "
                    f"browser fallback unavailable ({browser_exc.reason})"
                ),
            ) from browser_exc
        except FetchError as browser_exc:
            raise FetchError(
                url,
                (
                    f"Primary HTTP failed ({original_exc.reason}); "
                    f"browser fallback also failed ({browser_exc.reason})"
                ),
                status_code=browser_exc.status_code or original_exc.status_code,
                retryable=browser_exc.retryable,
                block_reason=browser_exc.block_reason or original_exc.block_reason,
            ) from browser_exc

    def fetch(self, url: str, *, headers: Mapping[str, str] | None = None) -> RawDocument:
        """Fetch url via HTTP first, escalating JS shells and WAF blocks to Playwright."""
        if self._cancel_token is not None:
            self._cancel_token.raise_if_cancelled()

        effective_ua = _resolve_user_agent(headers, self._user_agent)
        active_load_more = self._effective_load_more(url)

        if self._domain_requires_js(url) or active_load_more is not None:
            if not self._robots_policy.is_allowed(url, effective_ua):
                raise PolicyBlockedError(
                    url, "Blocked by robots.txt", block_reason="robots_disallowed"
                )
            self._acquire_rate_limit(url, effective_ua)
            return self._render(
                url,
                effective_ua=effective_ua,
                headers=headers,
                load_more=active_load_more,
            )

        try:
            doc = self._primary.fetch(url, headers=headers)
        except PolicyBlockedError as exc:
            if not self._should_escalate_policy_error(exc):
                raise
            return self._escalate_after_error(
                url, exc, effective_ua=effective_ua, headers=headers
            )
        except FetchError as exc:
            if not self._should_escalate_fetch_error(exc):
                raise
            return self._escalate_after_error(
                url, exc, effective_ua=effective_ua, headers=headers
            )

        if doc.status_code != 200 or doc.not_modified or not _is_html_document(doc):
            return doc

        is_js_shell = detect_js_rendered_shell(doc.body)
        is_interstitial = (
            False
            if is_js_shell
            else (
                classify_interstitial(
                    doc.body, content_type=doc.content_type, url=doc.url
                )
                is not None
            )
        )
        if not is_js_shell and not is_interstitial:
            return doc

        if self._cancel_token is not None:
            self._cancel_token.raise_if_cancelled()

        target_url = doc.url
        self._acquire_rate_limit(target_url, effective_ua)
        if is_js_shell:
            return self._render(
                target_url,
                effective_ua=effective_ua,
                headers=headers,
                load_more=self._effective_load_more(target_url),
            )

        try:
            return self._render(
                target_url,
                effective_ua=effective_ua,
                headers=headers,
                load_more=self._effective_load_more(target_url),
            )
        except JobCancelledError:
            raise
        except PolicyBlockedError as browser_exc:
            if browser_exc.block_reason in _HARD_POLICY_REASONS:
                raise
            return doc
        except (BrowserUnavailableError, FetchError):
            return doc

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
