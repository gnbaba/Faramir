from __future__ import annotations

import logging
from collections.abc import Iterator, Mapping
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

from faramir.connectors.static_html.parser import extract_detail_urls, extract_next_page_url
from faramir.domain.enums import PaginationMode
from faramir.domain.exceptions import (
    BrowserUnavailableError,
    FetchError,
    JobCancelledError,
    NeedsPaidApiError,
    PolicyBlockedError,
)
from faramir.domain.models import CrawlContext, RawDocument, SourceConfig
from faramir.domain.selectors import SelectorConfig
from faramir.ports.fetching import Fetcher

_LOGGER = logging.getLogger(__name__)


def check_cancel(context: CrawlContext | None) -> None:
    """Raise JobCancelledError if the active crawl context has been cancelled."""
    if context is not None and context.cancel_token is not None:
        context.cancel_token.raise_if_cancelled()


def record_partial(context: CrawlContext | None, reason: str) -> None:
    """Report a partial-crawl reason to the orchestrator when hook is attached."""
    if context is not None and context.record_partial_crawl is not None:
        context.record_partial_crawl(reason)


def strip_fragment(url: str) -> str:
    """Remove any #fragment component from url while preserving scheme/authority/path/query."""
    parsed = urlsplit(url)
    return urlunsplit((parsed.scheme, parsed.netloc, parsed.path, parsed.query, ""))


def build_page_param_url(base_url: str, param_name: str, page_num: int) -> str:
    """Return base_url with param_name replaced by page_num and fragment stripped."""
    parsed = urlsplit(base_url)
    params = [
        (k, v)
        for k, v in parse_qsl(parsed.query, keep_blank_values=True)
        if k != param_name
    ]
    params.append((param_name, str(page_num)))
    return urlunsplit((parsed.scheme, parsed.netloc, parsed.path, urlencode(params), ""))


def _iter_listing_pages(
    fetcher: Fetcher,
    source: SourceConfig,
    selector_config: SelectorConfig,
    context: CrawlContext | None,
    headers: Mapping[str, str],
) -> Iterator[RawDocument]:
    mode = selector_config.pagination.mode
    max_pages = selector_config.pagination.max_pages

    if mode == PaginationMode.NEXT_LINK:
        visited_listing: set[str] = set()
        current_url: str | None = source.base_url
        for page_num in range(1, max_pages + 1):
            if current_url is None:
                break
            req_key = strip_fragment(current_url)
            if req_key in visited_listing:
                break
            visited_listing.add(req_key)
            check_cancel(context)
            doc = fetcher.fetch(current_url, headers=headers)
            visited_listing.add(strip_fragment(doc.url))
            yield doc
            if doc.not_modified:
                break
            next_url = extract_next_page_url(doc, selector_config)
            if next_url is None or strip_fragment(next_url) in visited_listing:
                break
            if page_num >= max_pages:
                record_partial(context, "max_pages_reached")
                break
            current_url = next_url
        return

    if mode == PaginationMode.PAGE_PARAM:
        param_name = selector_config.pagination.param_name
        if not param_name or not param_name.strip():
            check_cancel(context)
            yield fetcher.fetch(source.base_url, headers=headers)
            return
        clean_param = param_name.strip()
        for page_num in range(1, max_pages + 1):
            check_cancel(context)
            page_url = build_page_param_url(source.base_url, clean_param, page_num)
            doc = fetcher.fetch(page_url, headers=headers)
            yield doc
            if doc.not_modified:
                break
            if page_num >= max_pages:
                if extract_detail_urls(doc, selector_config):
                    record_partial(context, "max_pages_reached")
                break
        return

    check_cancel(context)
    yield fetcher.fetch(source.base_url, headers=headers)


def collect_detail_pages(
    fetcher: Fetcher,
    source: SourceConfig,
    selector_config: SelectorConfig,
    context: CrawlContext | None,
    headers: Mapping[str, str],
) -> Iterator[RawDocument]:
    """Paginate listing pages, skip known URLs, and yield fetched detail-page documents."""
    detail_spec = selector_config.detail_page
    if detail_spec is None:
        return

    if detail_spec.skip_known_urls:
        record_partial(context, "skip_known_urls_enabled")

    first_listing_doc: RawDocument | None = None
    visited_detail_urls: set[str] = set()
    fetched_detail_count = 0
    total_candidates_seen = 0
    total_detail_docs_yielded = 0
    total_skipped_known = 0
    total_detail_fetch_errors = 0
    total_detail_policy_blocked = 0
    first_policy_error: PolicyBlockedError | None = None
    yielded_listing_304 = False
    listing_headers = {**headers, "Cache-Control": "no-cache"}

    for listing_doc in _iter_listing_pages(
        fetcher, source, selector_config, context, listing_headers
    ):
        if first_listing_doc is None:
            first_listing_doc = listing_doc
        if listing_doc.not_modified:
            if (
                total_detail_docs_yielded == 0
                and total_detail_fetch_errors == 0
                and total_detail_policy_blocked == 0
            ):
                yield listing_doc
                yielded_listing_304 = True
            break

        candidates = extract_detail_urls(listing_doc, selector_config)
        if not candidates:
            break
        total_candidates_seen += len(candidates)

        unseen_candidates: list[str] = []
        for url in candidates:
            key = strip_fragment(url)
            if key not in visited_detail_urls:
                visited_detail_urls.add(key)
                unseen_candidates.append(url)

        to_fetch = unseen_candidates
        if (
            detail_spec.skip_known_urls
            and unseen_candidates
            and context is not None
            and context.find_existing_urls is not None
        ):
            existing = set(context.find_existing_urls(unseen_candidates).keys())
            if existing:
                filtered: list[str] = []
                for url in unseen_candidates:
                    if url in existing:
                        total_skipped_known += 1
                    else:
                        filtered.append(url)
                to_fetch = filtered

        for detail_url in to_fetch:
            if fetched_detail_count >= detail_spec.max_detail_pages:
                record_partial(context, "max_detail_pages_reached")
                break
            check_cancel(context)
            try:
                detail_doc = fetcher.fetch(detail_url, headers=headers)
            except (
                JobCancelledError,
                NeedsPaidApiError,
                BrowserUnavailableError,
            ):
                raise
            except PolicyBlockedError as exc:
                total_detail_policy_blocked += 1
                record_partial(context, "partial_fetch_errors")
                if first_policy_error is None:
                    first_policy_error = exc
                _LOGGER.warning(
                    "Skipping policy-blocked detail fetch for source=%s url=%s: %s",
                    source.source_id,
                    detail_url,
                    exc,
                )
                continue
            except FetchError as exc:
                total_detail_fetch_errors += 1
                record_partial(context, "partial_fetch_errors")
                _LOGGER.warning(
                    "Skipping failed detail fetch for source=%s url=%s: %s",
                    source.source_id,
                    detail_url,
                    exc,
                )
                continue
            visited_detail_urls.add(strip_fragment(detail_doc.url))
            fetched_detail_count += 1
            total_detail_docs_yielded += 1
            yield detail_doc.model_copy(update={"crawl_stage": "detail"})

        if fetched_detail_count >= detail_spec.max_detail_pages:
            if (
                selector_config.pagination.mode == PaginationMode.NEXT_LINK
                and extract_next_page_url(listing_doc, selector_config) is not None
            ):
                record_partial(context, "max_detail_pages_reached")
            break

    if total_detail_docs_yielded == 0 and first_policy_error is not None:
        raise first_policy_error

    if (
        not yielded_listing_304
        and total_detail_docs_yielded == 0
        and total_candidates_seen == 0
        and first_listing_doc is not None
        and not first_listing_doc.not_modified
    ):
        yield first_listing_doc.model_copy(update={"crawl_stage": "listing_no_links"})
        return

    if (
        not yielded_listing_304
        and total_detail_docs_yielded == 0
        and total_skipped_known > 0
        and total_detail_fetch_errors == 0
        and total_detail_policy_blocked == 0
        and first_listing_doc is not None
    ):
        yield first_listing_doc.model_copy(update={"not_modified": True, "body": ""})
