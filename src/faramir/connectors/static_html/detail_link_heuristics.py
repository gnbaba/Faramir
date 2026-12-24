from __future__ import annotations

import re
import statistics
from collections import defaultdict
from dataclasses import dataclass
from urllib.parse import SplitResult, parse_qsl, urljoin, urlsplit

from parsel import Selector

from faramir.connectors.static_html.detail_crawler import strip_fragment
from faramir.connectors.static_html.parser import _normalized_origin
from faramir.domain.models import RawDocument, validate_http_url

_IGNORED_SCHEMES = ("javascript:", "mailto:", "tel:")
_CHROME_TAGS = frozenset({"header", "nav", "footer", "aside", "form"})
_CHROME_ROLES = frozenset({"navigation", "banner", "contentinfo", "dialog", "alertdialog"})
_CHROME_ATTR_TOKENS: tuple[str, ...] = (
    "announcement",
    "topbar",
    "promo-bar",
    "megamenu",
    "cookie",
    "drawer",
    "cart",
)
_COLLECTION_PREFIX_SEGMENTS = frozenset(
    {"collections", "collection", "category", "categories"}
)
_ITEM_LEVEL_SEGMENTS = frozenset(
    {
        "products",
        "product",
        "dp",
        "item",
        "items",
        "jobs",
        "job",
        "p",
        "app",
        "articles",
        "article",
        "post",
        "posts",
    }
)
_MAIN_TAGS = frozenset({"main", "article"})
_IGNORED_REL_TOKENS = frozenset({"next", "prev"})
_PAGINATION_QUERY_KEYS = frozenset({"page", "p", "sort", "order"})
_MAX_LINKS_SCANNED = 2_000
_MAX_ANCESTOR_DEPTH = 128
_NON_HTML_EXTENSIONS = (
    ".pdf",
    ".png",
    ".jpg",
    ".jpeg",
    ".gif",
    ".webp",
    ".svg",
    ".ico",
    ".css",
    ".js",
    ".xml",
    ".rss",
    ".atom",
    ".json",
    ".zip",
    ".gz",
    ".ics",
    ".mp4",
    ".mp3",
)
_UTILITY_SEGMENTS = frozenset(
    {
        "login",
        "signin",
        "signup",
        "register",
        "logout",
        "account",
        "cart",
        "checkout",
        "search",
        "tag",
        "tags",
        "category",
        "categories",
        "author",
        "authors",
        "page",
        "feed",
        "rss",
        "privacy",
        "terms",
        "about",
        "contact",
        "help",
        "faq",
    }
)
_INDEX_FILENAME_RE = re.compile(r"^index\.(?:html?|php|aspx?)$", re.IGNORECASE)


@dataclass(frozen=True)
class _CandidateLink:
    url: str
    parent_prefix: tuple[str, ...]
    trailing_segment: str
    segment_count: int
    in_main_or_article: bool
    text_len: int
    dom_index: int


def _normalize_path_segments(path: str) -> tuple[str, ...]:
    segments = [seg for seg in path.split("/") if seg]
    if segments and _INDEX_FILENAME_RE.match(segments[-1]):
        segments.pop()
    return tuple(segments)


def _is_utility_segment(segment: str) -> bool:
    lowered = segment.lower()
    stem = lowered.split(".", 1)[0]
    return lowered in _UTILITY_SEGMENTS or stem in _UTILITY_SEGMENTS


def _has_chrome_marker(cls: str, elem_id: str) -> bool:
    combined = f"{cls} {elem_id}".lower()
    if "pagination" in combined or "pager" in combined:
        return True
    return any(tok in combined for tok in _CHROME_ATTR_TOKENS)


def _inspect_link_context(link: Selector) -> tuple[bool, bool]:
    rel_tokens = set((link.attrib.get("rel") or "").lower().split())
    if rel_tokens & _IGNORED_REL_TOKENS:
        return True, False
    link_role = str(link.attrib.get("role") or "").strip().lower()
    if link_role in _CHROME_ROLES:
        return True, False
    if _has_chrome_marker(
        str(link.attrib.get("class") or ""),
        str(link.attrib.get("id") or ""),
    ):
        return True, False
    in_main_or_article = False
    getparent = getattr(link.root, "getparent", None)
    parent = getparent() if callable(getparent) else None
    depth = 0
    while parent is not None and depth < _MAX_ANCESTOR_DEPTH:
        depth += 1
        tag = str(getattr(parent, "tag", "")).lower()
        attrib = getattr(parent, "attrib", {})
        role = str(attrib.get("role") or "").strip().lower()
        cls = str(attrib.get("class") or "")
        elem_id = str(attrib.get("id") or "")
        if tag in _CHROME_TAGS or role in _CHROME_ROLES:
            return True, False
        if tag in _MAIN_TAGS or role == "main":
            in_main_or_article = True
        elif not in_main_or_article and tag not in {"body", "html"} and _has_chrome_marker(
            cls, elem_id
        ):
            return True, False
        next_parent = getattr(parent, "getparent", None)
        parent = next_parent() if callable(next_parent) else None
    return False, in_main_or_article


def _extract_effective_text_len(link: Selector) -> int | None:
    anchor_text = " ".join(" ".join(link.xpath(".//text()").getall()).split())
    if len(anchor_text) >= 4:
        return len(anchor_text)
    for attr_name in ("aria-label", "title"):
        attr_text = " ".join((link.attrib.get(attr_name) or "").split())
        if len(attr_text) >= 4:
            return len(attr_text)
    for img in link.css("img"):
        alt_text = " ".join((img.attrib.get("alt") or "").split())
        if alt_text:
            return len(alt_text)
        title_text = " ".join((img.attrib.get("title") or "").split())
        if title_text:
            return len(title_text)
    return None


def _resolve_clean_candidate(
    raw_href: str,
    *,
    listing_url: str,
    listing_origin: tuple[str, str, int],
    listing_stripped: str,
    listing_parsed: SplitResult,
) -> tuple[str, SplitResult] | None:
    cleaned = raw_href.strip()
    if not cleaned or cleaned.startswith("#") or cleaned.lower().startswith(_IGNORED_SCHEMES):
        return None
    try:
        resolved = urljoin(listing_url, cleaned)
        validate_http_url(resolved)
        parsed = urlsplit(resolved)
        _ = parsed.port
    except ValueError:
        return None
    if parsed.username is not None or parsed.password is not None:
        return None
    if _normalized_origin(resolved) != listing_origin:
        return None

    normalized = strip_fragment(resolved)
    listing_path = listing_parsed.path.rstrip("/")
    cand_path = parsed.path.rstrip("/")
    if normalized == listing_stripped or (
        cand_path == listing_path and parsed.query == listing_parsed.query
    ):
        return None

    raw_segments = [seg for seg in parsed.path.split("/") if seg]
    if raw_segments and raw_segments[-1].lower().endswith(_NON_HTML_EXTENSIONS):
        return None
    if cand_path == listing_path and parsed.query:
        query_keys = {k.lower() for k, _ in parse_qsl(parsed.query, keep_blank_values=True)}
        if query_keys & _PAGINATION_QUERY_KEYS:
            return None
    if any(_is_utility_segment(seg) for seg in raw_segments):
        return None
    return normalized, parsed


def _is_item_level_prefix(parent_prefix: tuple[str, ...]) -> bool:
    return any(seg.lower() in _ITEM_LEVEL_SEGMENTS for seg in parent_prefix)


def _is_sibling_collection_cluster(
    parent_prefix: tuple[str, ...],
    listing_segments: tuple[str, ...],
) -> bool:
    if not listing_segments or not parent_prefix:
        return False
    # Deeper item paths under a collection (e.g. /collections/<slug>/products/<item>)
    # are item detail links, never sibling collections.
    if _is_item_level_prefix(parent_prefix):
        return False
    listing_root = listing_segments[0].lower()
    if listing_root not in _COLLECTION_PREFIX_SEGMENTS:
        return False
    return parent_prefix[0].lower() == listing_root


def _cluster_sort_key(
    cluster: list[_CandidateLink],
    listing_segments: tuple[str, ...],
    *,
    has_item_level_cluster: bool = False,
) -> tuple[bool, bool, bool, bool, bool, int, float, int]:
    parent_prefix = cluster[0].parent_prefix
    segment_count = cluster[0].segment_count
    listing_count = len(listing_segments)
    under_listing_prefix = (
        bool(listing_segments)
        and len(parent_prefix) >= listing_count
        and parent_prefix[:listing_count] == listing_segments
    )
    in_main_majority = sum(1 for item in cluster if item.in_main_or_article) * 2 >= len(cluster)
    deeper_than_listing = segment_count >= listing_count + 1
    is_item_level = _is_item_level_prefix(parent_prefix)
    not_sibling_collection = not (
        has_item_level_cluster
        and _is_sibling_collection_cluster(parent_prefix, listing_segments)
    )
    median_text_len = float(statistics.median(item.text_len for item in cluster))
    return (
        not_sibling_collection,
        is_item_level if has_item_level_cluster else False,
        under_listing_prefix,
        in_main_majority,
        deeper_than_listing,
        len(cluster),
        median_text_len,
        -cluster[0].dom_index,
    )


def find_candidate_detail_urls(
    doc: RawDocument,
    *,
    max_candidates: int = 2,
) -> tuple[str, ...]:
    """Identify up to max_candidates repeating sibling detail-page URLs from a listing page."""
    if max_candidates <= 0 or doc.not_modified or not doc.body.strip() or "\x00" in doc.body:
        return ()
    try:
        root = Selector(text=doc.body)
    except Exception:
        return ()

    listing_origin = _normalized_origin(doc.url)
    if listing_origin is None:
        return ()
    listing_stripped = strip_fragment(doc.url)
    listing_parsed = urlsplit(listing_stripped)
    listing_segments = _normalize_path_segments(listing_parsed.path)
    listing_segment_count = len(listing_segments)

    dedup: dict[str, _CandidateLink] = {}
    for dom_index, link in enumerate(root.css("a[href]")[:_MAX_LINKS_SCANNED]):
        excluded, in_main = _inspect_link_context(link)
        if excluded:
            continue
        resolved = _resolve_clean_candidate(
            link.attrib.get("href") or "",
            listing_url=doc.url,
            listing_origin=listing_origin,
            listing_stripped=listing_stripped,
            listing_parsed=listing_parsed,
        )
        if resolved is None:
            continue
        normalized, parsed = resolved
        text_len = _extract_effective_text_len(link)
        if text_len is None:
            continue
        segments = _normalize_path_segments(parsed.path)
        segment_count = len(segments)
        is_item_path = segment_count >= 2 and _is_item_level_prefix(segments[:-1])
        if segment_count < 1 or (segment_count < listing_segment_count and not is_item_path):
            continue

        existing = dedup.get(normalized)
        if existing is None:
            dedup[normalized] = _CandidateLink(
                url=normalized,
                parent_prefix=segments[:-1],
                trailing_segment=segments[-1],
                segment_count=segment_count,
                in_main_or_article=in_main,
                text_len=text_len,
                dom_index=dom_index,
            )
        else:
            dedup[normalized] = _CandidateLink(
                url=existing.url,
                parent_prefix=existing.parent_prefix,
                trailing_segment=existing.trailing_segment,
                segment_count=existing.segment_count,
                in_main_or_article=existing.in_main_or_article or in_main,
                text_len=max(existing.text_len, text_len),
                dom_index=existing.dom_index,
            )

    grouped: dict[tuple[tuple[str, ...], int], list[_CandidateLink]] = defaultdict(list)
    for cand in dedup.values():
        grouped[(cand.parent_prefix, cand.segment_count)].append(cand)

    distinct_clusters = [
        sorted(items, key=lambda c: c.dom_index)
        for items in grouped.values()
        if len({c.trailing_segment for c in items}) >= 2
    ]
    strong_clusters = [cluster for cluster in distinct_clusters if len(cluster) >= 3]
    qualifying = strong_clusters or [
        cluster for cluster in distinct_clusters if len(cluster) >= 2
    ]
    if not qualifying:
        return ()

    has_item_level = any(
        _is_item_level_prefix(cluster[0].parent_prefix) for cluster in qualifying
    )
    top_cluster = max(
        qualifying,
        key=lambda cluster: _cluster_sort_key(
            cluster, listing_segments, has_item_level_cluster=has_item_level
        ),
    )
    return tuple(item.url for item in top_cluster[:max_candidates])
