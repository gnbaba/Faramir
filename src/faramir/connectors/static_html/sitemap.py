from __future__ import annotations

import gzip
import io
import logging
import re
import xml.etree.ElementTree as ET
import zlib
from collections import deque
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Literal
from urllib.parse import urlsplit

from faramir.connectors.static_html.detail_crawler import (
    check_cancel,
    record_partial,
    strip_fragment,
)
from faramir.connectors.static_html.parser import _normalized_origin
from faramir.connectors.transforms import parse_datetime_utc
from faramir.domain.exceptions import (
    BrowserUnavailableError,
    FetchError,
    JobCancelledError,
    NeedsPaidApiError,
    PolicyBlockedError,
)
from faramir.domain.models import (
    CrawlContext,
    RawDocument,
    SourceCheckpoint,
    SourceConfig,
    validate_http_url,
)
from faramir.domain.selectors import SelectorConfig
from faramir.ports.fetching import Fetcher

_LOGGER = logging.getLogger(__name__)

_DEFAULT_MAX_UNCOMPRESSED_BYTES = 5_242_880
_DTD_OR_ENTITY_RE = re.compile(r"<!\s*(?:DOCTYPE|ENTITY)\b", re.IGNORECASE)
_SITEMAP_ACCEPT_HEADERS = {
    "Accept": "application/xml,text/xml;q=0.9,application/gzip;q=0.8,*/*;q=0.5",
    "Cache-Control": "no-cache",
}


@dataclass(frozen=True, slots=True)
class SitemapUrlEntry:
    """Single parsed <url> entry from an XML sitemap <urlset>."""

    loc: str
    lastmod: datetime | None = None


@dataclass(frozen=True, slots=True)
class SitemapParseResult:
    """Parsed XML sitemap root (<urlset> or <sitemapindex>)."""

    kind: Literal["urlset", "sitemapindex"]
    urls: tuple[SitemapUrlEntry, ...] = ()
    child_sitemaps: tuple[str, ...] = ()


def _local_tag(tag: str) -> str:
    return tag.rsplit("}", 1)[-1].lower() if "}" in tag else tag.lower()


def _decompress_gzip_bytes(raw: bytes, *, max_bytes: int, source_url: str) -> bytes:
    out = bytearray()
    try:
        with gzip.GzipFile(fileobj=io.BytesIO(raw), mode="rb") as gz:
            while True:
                remaining = max_bytes - len(out) + 1
                chunk = gz.read(min(65_536, remaining))
                if not chunk:
                    break
                out.extend(chunk)
                if len(out) > max_bytes:
                    raise FetchError(
                        source_url,
                        "Decompressed sitemap exceeds max_uncompressed_bytes",
                        retryable=False,
                    )
    except (gzip.BadGzipFile, EOFError, zlib.error, OSError) as exc:
        raise FetchError(
            source_url,
            f"Invalid gzip sitemap payload: {exc}",
            retryable=False,
        ) from exc
    return bytes(out)


def parse_sitemap_xml(
    raw: bytes | str,
    *,
    max_uncompressed_bytes: int = _DEFAULT_MAX_UNCOMPRESSED_BYTES,
    source_url: str = "sitemap.xml",
) -> SitemapParseResult:
    """Parse XML or bomb-capped gzipped sitemap bytes/text into URLs or child sitemaps."""
    if isinstance(raw, bytes):
        if len(raw) >= 2 and raw[:2] == b"\x1f\x8b":
            raw_bytes = _decompress_gzip_bytes(
                raw, max_bytes=max_uncompressed_bytes, source_url=source_url
            )
        else:
            if len(raw) > max_uncompressed_bytes:
                raise FetchError(
                    source_url,
                    "Sitemap payload exceeds max_uncompressed_bytes",
                    retryable=False,
                )
            raw_bytes = raw
        text = raw_bytes.decode("utf-8", errors="replace")
    else:
        if len(raw.encode("utf-8")) > max_uncompressed_bytes:
            raise FetchError(
                source_url,
                "Sitemap payload exceeds max_uncompressed_bytes",
                retryable=False,
            )
        text = raw

    cleaned = text.lstrip("\ufeff").strip()
    if not cleaned:
        raise FetchError(source_url, "Empty sitemap XML payload", retryable=False)
    if _DTD_OR_ENTITY_RE.search(cleaned) is not None:
        raise FetchError(
            source_url,
            "XML DTD/ENTITY declarations are not permitted in sitemaps",
            retryable=False,
        )

    try:
        root = ET.fromstring(cleaned)
    except ET.ParseError as exc:
        raise FetchError(source_url, f"Malformed sitemap XML: {exc}", retryable=False) from exc

    kind = _local_tag(root.tag)
    if kind == "urlset":
        urls: list[SitemapUrlEntry] = []
        for elem in root:
            if _local_tag(elem.tag) != "url":
                continue
            loc_text: str | None = None
            lastmod_dt: datetime | None = None
            for child in elem:
                child_tag = _local_tag(child.tag)
                if child_tag == "loc" and child.text and child.text.strip():
                    loc_text = child.text.strip()
                elif child_tag == "lastmod" and child.text and child.text.strip():
                    lastmod_dt = parse_datetime_utc(child.text.strip())
            if loc_text is not None:
                urls.append(SitemapUrlEntry(loc=loc_text, lastmod=lastmod_dt))
        return SitemapParseResult(kind="urlset", urls=tuple(urls))

    if kind == "sitemapindex":
        children: list[str] = []
        for elem in root:
            if _local_tag(elem.tag) != "sitemap":
                continue
            for child in elem:
                if _local_tag(child.tag) == "loc" and child.text and child.text.strip():
                    children.append(child.text.strip())
                    break
        return SitemapParseResult(kind="sitemapindex", child_sitemaps=tuple(children))

    raise FetchError(
        source_url,
        f"Unexpected sitemap root element: <{kind}>",
        retryable=False,
    )


def _origin_url(url: str) -> str:
    parsed = urlsplit(url)
    scheme = parsed.scheme.lower()
    host = (parsed.hostname or "").lower()
    port = parsed.port
    host_part = f"[{host}]" if ":" in host else host
    is_default = (
        port is None
        or (scheme == "http" and port == 80)
        or (scheme == "https" and port == 443)
    )
    return f"{scheme}://{host_part}" if is_default else f"{scheme}://{host_part}:{port}"


def _resolve_sitemap_cutoff(checkpoint: SourceCheckpoint | None) -> datetime | None:
    if checkpoint is None:
        return None
    if checkpoint.cursor is not None:
        parsed_cursor = parse_datetime_utc(checkpoint.cursor)
        if parsed_cursor is not None:
            return parsed_cursor
    return checkpoint.last_published_at


def _validate_candidate_url(
    raw_url: str,
    *,
    base_origin: tuple[str, str, int] | None,
    same_origin_only: bool,
    compiled_pattern: re.Pattern[str] | None,
    url_validator: Callable[[str], object] | None,
) -> tuple[str | None, PolicyBlockedError | None]:
    cleaned = raw_url.strip()
    if not cleaned:
        return None, None
    try:
        validate_http_url(cleaned)
        parsed = urlsplit(cleaned)
        _ = parsed.port
    except ValueError:
        return None, None
    if parsed.username is not None or parsed.password is not None:
        return None, None
    normalized = strip_fragment(cleaned)
    if same_origin_only:
        target_origin = _normalized_origin(normalized)
        if base_origin is None or target_origin is None or target_origin != base_origin:
            return None, None
    if compiled_pattern is not None and compiled_pattern.search(normalized) is None:
        return None, None
    if url_validator is not None:
        try:
            url_validator(normalized)
        except PolicyBlockedError as exc:
            return None, exc
        except FetchError:
            return None, None
    return normalized, None


def _resolve_root_sitemaps(
    source: SourceConfig,
    selector_config: SelectorConfig,
    context: CrawlContext | None,
) -> tuple[str, ...]:
    spec = selector_config.sitemap
    assert spec is not None
    if spec.sitemap_url is not None:
        return (spec.sitemap_url,)
    if context is not None and context.sitemaps_lookup is not None:
        raw_sitemaps = context.sitemaps_lookup(source.base_url)
        discovered = tuple(dict.fromkeys(u.strip() for u in raw_sitemaps if u.strip()))
        if discovered:
            return discovered
    return (f"{_origin_url(source.base_url)}/sitemap.xml",)


def collect_sitemap_pages(
    fetcher: Fetcher,
    source: SourceConfig,
    selector_config: SelectorConfig,
    checkpoint: SourceCheckpoint | None,
    context: CrawlContext | None,
    headers: Mapping[str, str],
    *,
    clock: Callable[[], datetime] | None = None,
) -> Iterator[RawDocument]:
    """Expand XML sitemaps, filter incrementally by <lastmod>, and stream fetched pages."""
    spec = selector_config.sitemap
    if spec is None:
        return

    now_fn = clock or (lambda: datetime.now(UTC))
    base_origin = _normalized_origin(source.base_url)
    url_validator = context.url_validator if context is not None else None
    compiled_pattern = re.compile(spec.url_pattern) if spec.url_pattern is not None else None

    if spec.skip_known_urls:
        record_partial(context, "skip_known_urls_enabled")

    root_sitemaps = _resolve_root_sitemaps(source, selector_config, context)
    queue: deque[tuple[str, int]] = deque((url, 1) for url in root_sitemaps)
    visited_sitemaps: set[str] = set()
    child_sitemaps_fetched = 0
    collected_entries: dict[str, SitemapUrlEntry] = {}
    first_policy_error: PolicyBlockedError | None = None
    fetched_any_sitemap = False

    while queue:
        raw_sitemap_url, depth = queue.popleft()
        sitemap_url, policy_err = _validate_candidate_url(
            raw_sitemap_url,
            base_origin=base_origin,
            same_origin_only=spec.same_origin_only,
            compiled_pattern=None,
            url_validator=url_validator,
        )
        if policy_err is not None:
            record_partial(context, "partial_fetch_errors")
            if first_policy_error is None:
                first_policy_error = policy_err
            continue
        if sitemap_url is None or sitemap_url in visited_sitemaps:
            continue
        visited_sitemaps.add(sitemap_url)

        check_cancel(context)
        try:
            sitemap_doc = fetcher.fetch(sitemap_url, headers=_SITEMAP_ACCEPT_HEADERS)
        except (JobCancelledError, NeedsPaidApiError, BrowserUnavailableError):
            raise
        except PolicyBlockedError as exc:
            record_partial(context, "partial_fetch_errors")
            if first_policy_error is None:
                first_policy_error = exc
            if depth == 1 and len(root_sitemaps) == 1:
                raise
            continue
        except FetchError:
            record_partial(context, "partial_fetch_errors")
            if depth == 1 and len(root_sitemaps) == 1 and not fetched_any_sitemap:
                raise
            continue

        fetched_any_sitemap = True
        if sitemap_doc.not_modified or not sitemap_doc.body.strip():
            continue

        parsed = parse_sitemap_xml(sitemap_doc.body, source_url=sitemap_doc.url)
        if parsed.kind == "sitemapindex":
            if depth >= spec.max_index_depth:
                if parsed.child_sitemaps:
                    record_partial(context, "sitemap_max_depth_reached")
                continue
            for child_url in parsed.child_sitemaps:
                if child_sitemaps_fetched >= spec.max_child_sitemaps:
                    record_partial(context, "sitemap_max_child_sitemaps_reached")
                    break
                child_sitemaps_fetched += 1
                queue.append((child_url, depth + 1))
            continue

        for entry in parsed.urls:
            valid_loc, loc_policy_err = _validate_candidate_url(
                entry.loc,
                base_origin=base_origin,
                same_origin_only=spec.same_origin_only,
                compiled_pattern=compiled_pattern,
                url_validator=url_validator,
            )
            if loc_policy_err is not None:
                record_partial(context, "partial_fetch_errors")
                if first_policy_error is None:
                    first_policy_error = loc_policy_err
                _LOGGER.warning(
                    "Blocked sitemap <loc> for source=%s url=%s: %s",
                    source.source_id,
                    entry.loc,
                    loc_policy_err,
                )
                continue
            if valid_loc is None:
                continue
            existing = collected_entries.get(valid_loc)
            if existing is None or (
                entry.lastmod is not None
                and (existing.lastmod is None or entry.lastmod > existing.lastmod)
            ):
                collected_entries[valid_loc] = SitemapUrlEntry(
                    loc=valid_loc, lastmod=entry.lastmod
                )

    total_valid_candidates = len(collected_entries)
    if total_valid_candidates == 0:
        if first_policy_error is not None:
            raise first_policy_error
        return

    cutoff = _resolve_sitemap_cutoff(checkpoint) if spec.use_lastmod_checkpoint else None
    eligible: list[SitemapUrlEntry] = []
    filtered_by_lastmod = 0
    for entry in collected_entries.values():
        if cutoff is not None and entry.lastmod is not None and entry.lastmod < cutoff:
            filtered_by_lastmod += 1
            continue
        eligible.append(entry)

    if filtered_by_lastmod > 0:
        record_partial(context, "sitemap_lastmod_filtered")

    dated_entries = sorted(
        (e for e in eligible if e.lastmod is not None),
        key=lambda e: (e.lastmod or datetime.min.replace(tzinfo=UTC), e.loc),
    )
    undated_entries = [e for e in eligible if e.lastmod is None]
    ordered_entries = [*dated_entries, *undated_entries]

    to_fetch = ordered_entries
    if (
        spec.skip_known_urls
        and ordered_entries
        and context is not None
        and context.find_existing_urls is not None
    ):
        existing_urls = set(context.find_existing_urls([e.loc for e in ordered_entries]).keys())
        if existing_urls:
            to_fetch = [e for e in ordered_entries if e.loc not in existing_urls]

    total_docs_yielded = 0
    total_fetch_errors = 0
    total_policy_blocked = 0

    for idx, entry in enumerate(to_fetch):
        if total_docs_yielded >= spec.max_urls:
            record_partial(context, "sitemap_max_urls_reached")
            break
        check_cancel(context)
        try:
            page_doc = fetcher.fetch(entry.loc, headers=headers)
        except (JobCancelledError, NeedsPaidApiError, BrowserUnavailableError):
            raise
        except PolicyBlockedError as exc:
            total_policy_blocked += 1
            record_partial(context, "partial_fetch_errors")
            if first_policy_error is None:
                first_policy_error = exc
            _LOGGER.warning(
                "Skipping policy-blocked sitemap page for source=%s url=%s: %s",
                source.source_id,
                entry.loc,
                exc,
            )
            continue
        except FetchError as exc:
            total_fetch_errors += 1
            record_partial(context, "partial_fetch_errors")
            _LOGGER.warning(
                "Skipping failed sitemap page for source=%s url=%s: %s",
                source.source_id,
                entry.loc,
                exc,
            )
            continue

        # Advance contiguous watermark ONLY while no preceding fetch error/policy block occurred.
        cursor_stamp = (
            entry.lastmod.isoformat()
            if entry.lastmod is not None
            and total_fetch_errors == 0
            and total_policy_blocked == 0
            else None
        )
        total_docs_yielded += 1
        yield page_doc.model_copy(
            update={"crawl_stage": "detail", "next_cursor": cursor_stamp}
        )

        if total_docs_yielded >= spec.max_urls and idx + 1 < len(to_fetch):
            record_partial(context, "sitemap_max_urls_reached")
            break

    if total_docs_yielded == 0 and first_policy_error is not None:
        raise first_policy_error

    if (
        total_valid_candidates >= 1
        and total_docs_yielded == 0
        and total_fetch_errors == 0
        and total_policy_blocked == 0
    ):
        yield RawDocument(
            url=source.base_url,
            status_code=304,
            content_type="text/html",
            body="",
            fetched_at=now_fn(),
            not_modified=True,
        )
