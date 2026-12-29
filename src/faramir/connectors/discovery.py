from __future__ import annotations

import io
import json
import logging
import math
import re
from collections.abc import Callable, Collection, Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from typing import Any, Protocol, cast
from urllib.parse import unquote, urljoin, urlsplit

import feedparser
from parsel import Selector

from faramir.connectors.json_api.xhr_discovery import (
    draft_json_api_selector,
    is_promotable_xhr_url,
    rank_xhr_candidates,
    sanitize_url_for_note,
    serialize_json_api_selector_yaml,
)
from faramir.connectors.registry import ConnectorRegistry
from faramir.connectors.static_html.detail_crawler import strip_fragment
from faramir.connectors.static_html.detail_link_heuristics import find_candidate_detail_urls
from faramir.connectors.static_html.embedded_state import (
    discover_embedded_state_with_schema,
    serialize_embedded_state_selector_yaml,
)
from faramir.connectors.static_html.parser import extract_detail_urls
from faramir.connectors.static_html.schema_detector import detect_page_presets
from faramir.connectors.static_html.sitemap import SitemapUrlEntry, parse_sitemap_xml
from faramir.connectors.structural_healer import (
    serialize_selector_yaml,
    synthesize_detail_link_selectors,
    synthesize_repeating_dom_candidates,
)
from faramir.domain.cancellation import CancellationToken
from faramir.domain.contracts import (
    MAX_DOM_SNIPPET_BYTES,
    DataContract,
    VolumeBaseline,
    resolve_effective_contract,
)
from faramir.domain.enums import ConnectorTier, ConnectorType, ParserEngine
from faramir.domain.exceptions import (
    BrowserUnavailableError,
    FetchError,
    JobCancelledError,
    LlmPermanentError,
    LlmTransientError,
    NeedsPaidApiError,
    PolicyBlockedError,
)
from faramir.domain.field_coercion import coerce_extracted_field, parse_datetime_utc
from faramir.domain.html_cleaner import build_llm_dom_skeleton, detect_js_rendered_shell
from faramir.domain.interstitial import classify_interstitial, format_interstitial_violation
from faramir.domain.memory import SitePlaybook, format_playbook_for_llm, normalize_domain_key
from faramir.domain.models import (
    CapturedJsonResponse,
    RawDocument,
    RawMention,
    SourceConfig,
    validate_http_url,
)
from faramir.domain.schemas import (
    ExtractionFieldSpec,
    ExtractionFieldType,
    ExtractionPreset,
    ExtractionSchema,
    PresetSuggestion,
    resolve_core_field,
    resolve_extraction_schema,
)
from faramir.domain.selector_hygiene import assess_selector_hygiene
from faramir.domain.selectors import DetailPageSpec, FieldSelector, SelectorConfig, SitemapSpec
from faramir.ports.browser import BrowserRenderer
from faramir.ports.fetching import Fetcher, RobotsPolicy
from faramir.ports.memory import SiteMemoryStore
from faramir.ports.quality import ContractValidator

_LOGGER = logging.getLogger(__name__)

_NON_SLUG_RE = re.compile(r"[^a-z0-9]+")
_FEED_MIME_TYPES = frozenset({"application/rss+xml", "application/atom+xml"})
_GENERIC_FEED_ROOT_SEGMENTS = frozenset(
    {
        "feed",
        "feeds",
        "rss",
        "atom",
        "feed.xml",
        "rss.xml",
        "atom.xml",
        "index.xml",
        "index.rss",
    }
)
_FEED_FILE_EXTENSIONS = (".xml", ".rss", ".atom")
_STRIP_SLUG_EXTENSIONS: tuple[str, ...] = (
    ".json",
    ".html",
    ".htm",
    ".xml",
    ".rss",
    ".atom",
    ".php",
    ".aspx",
)
_GENERIC_SLUG_PATH_SEGMENTS: frozenset[str] = frozenset(
    {
        "collections",
        "collection",
        "categories",
        "category",
        "catalog",
        "catalogue",
        "shop",
        "store",
        "pages",
        "page",
        "en",
        "us",
        "en-us",
        "en-gb",
        "api",
        "v1",
        "v2",
        "v3",
        "index",
        "home",
        "www",
    }
)
_SITEMAP_ACCEPT_HEADERS: dict[str, str] = {
    "Accept": "application/xml,text/xml;q=0.9,application/gzip;q=0.8,*/*;q=0.5",
    "Cache-Control": "no-cache",
}
_SITEMAP_ITEM_PREFIXES: tuple[str, ...] = (
    "/products/",
    "/product/",
    "/dp/",
    "/item/",
    "/items/",
    "/jobs/",
    "/job/",
    "/careers/",
    "/posts/",
    "/post/",
    "/articles/",
    "/article/",
    "/blog/",
    "/news/",
)
_PRESET_SITEMAP_PREFIXES: dict[ExtractionPreset, tuple[str, ...]] = {
    ExtractionPreset.PRODUCT: ("/products/", "/product/", "/dp/", "/item/", "/items/"),
    ExtractionPreset.JOB: ("/jobs/", "/job/", "/careers/"),
    ExtractionPreset.ARTICLE: (
        "/articles/",
        "/article/",
        "/blog/",
        "/posts/",
        "/post/",
        "/news/",
    ),
    ExtractionPreset.MENTION: (
        "/posts/",
        "/post/",
        "/articles/",
        "/article/",
        "/blog/",
        "/news/",
    ),
    ExtractionPreset.CUSTOM: _SITEMAP_ITEM_PREFIXES,
}
_SITEMAP_CHILD_HINTS: dict[ExtractionPreset, frozenset[str]] = {
    ExtractionPreset.PRODUCT: frozenset(
        {"product", "products", "item", "items", "shop", "catalog"}
    ),
    ExtractionPreset.JOB: frozenset(
        {"job", "jobs", "career", "careers", "position", "positions", "role", "roles"}
    ),
    ExtractionPreset.ARTICLE: frozenset(
        {"article", "articles", "post", "posts", "blog", "news"}
    ),
    ExtractionPreset.MENTION: frozenset(
        {"post", "posts", "article", "articles", "blog", "news", "product", "products", "job"}
    ),
    ExtractionPreset.CUSTOM: frozenset(
        {
            "product",
            "products",
            "job",
            "jobs",
            "post",
            "posts",
            "article",
            "articles",
            "blog",
            "news",
            "item",
            "items",
        }
    ),
}
_MAX_SITEMAP_SAMPLE_ITEMS = 3
_MAX_PREVIEW_ITEMS = 3
_MAX_SLUG_LEN = 64
_LISTING_DOM_SNIPPET_BYTES = 6_144
_DETAIL_DOM_SNIPPET_BYTES = 10_240
_GENERIC_DETAIL_LINK_NOTE = (
    "Drafted detail_page.link_selector remained a generic anchor selector; "
    "customize or re-probe to target listing item links."
)
_MISSING_CUSTOM_URL_NOTE = (
    "Warning: custom preset has no 'url' or 'canonical_url' field; "
    "scraped items without a URL will be dropped during normalization."
)
_SAFE_CSS_CLASS_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_-]*$")
_DETAIL_CHROME_TAGS = frozenset({"nav", "header", "footer", "aside", "form", "script", "style"})
_DETAIL_STRUCTURED_SIGNAL_SELECTORS: tuple[str, ...] = (
    'meta[property="og:title"]::attr(content)',
    'meta[property="og:description"]::attr(content)',
    'meta[name="description"]::attr(content)',
    'meta[property="article:published_time"]::attr(content)',
    'meta[property="product:price:amount"]::attr(content)',
    'meta[property="og:price:amount"]::attr(content)',
    '[itemprop="price"]::attr(content)',
    '[itemprop="price"]::text',
    '[itemprop="name"]::text',
    "time[datetime]::attr(datetime)",
)


def _is_finite_number(value: Any) -> bool:
    return (
        isinstance(value, (int, float))
        and not isinstance(value, bool)
        and math.isfinite(float(value))
    )


def _first_css_text(root: Selector, css_query: str) -> str | None:
    try:
        values = root.css(css_query).getall()
    except Exception:
        return None
    for val in values:
        cleaned = " ".join(str(val).split()).strip()
        if cleaned:
            return cleaned
    return None


def _matching_detail_exprs(
    root: Selector,
    candidates: Sequence[str],
    *,
    predicate: Callable[[str], bool] | None = None,
    limit: int = 2,
) -> tuple[str, ...]:
    matched: list[str] = []
    for expr in candidates:
        if not expr.startswith("css:"):
            continue
        if assess_selector_hygiene(expr, role="field").is_fragile:
            continue
        val = _first_css_text(root, expr[4:])
        if val is None:
            continue
        if predicate is not None and not predicate(val):
            continue
        matched.append(expr)
        if len(matched) >= limit:
            break
    return tuple(matched)


def _node_in_detail_chrome(node: Selector) -> bool:
    el = node.root
    depth = 0
    while el is not None and depth < 64:
        depth += 1
        tag = str(getattr(el, "tag", "")).lower()
        if tag in _DETAIL_CHROME_TAGS:
            return True
        getparent = getattr(el, "getparent", None)
        el = getparent() if callable(getparent) else None
    return False


def _pick_detail_price_class_expr(root: Selector) -> str | None:
    """Find a clean non-fragile price-class selector yielding a numeric price on a detail page."""
    for el in root.css('[class*="price"]')[:80]:
        if _node_in_detail_chrome(el):
            continue
        raw_text = " ".join(el.xpath("./text()").getall()).strip()
        if not raw_text:
            raw_text = " ".join(el.xpath(".//text()").getall()).strip()
        if not raw_text or len(raw_text) > 40:
            continue
        if coerce_extracted_field(raw_text, ExtractionFieldType.PRICE) is None:
            continue
        tag = str(getattr(el.root, "tag", "")).lower()
        classes = [
            tok
            for tok in (el.attrib.get("class") or "").split()
            if _SAFE_CSS_CLASS_RE.fullmatch(tok) and "price" in tok.lower()
        ]
        for cls in classes:
            cand = (
                f"css:{tag}.{cls}::text"
                if tag and _SAFE_CSS_CLASS_RE.fullmatch(tag)
                else f"css:.{cls}::text"
            )
            if assess_selector_hygiene(cand, role="field").is_fragile:
                continue
            extracted = _first_css_text(root, cand[4:])
            if (
                extracted is not None
                and coerce_extracted_field(extracted, ExtractionFieldType.PRICE) is not None
            ):
                return cand
    fallback = 'css:[class*="price"]::text'
    val = _first_css_text(root, fallback[4:])
    if val is not None and coerce_extracted_field(val, ExtractionFieldType.PRICE) is not None:
        return fallback
    return None


def _synthesize_detail_metadata_spec(
    *,
    sample_detail_doc: RawDocument,
    link_selector: str | None,
    source_id: str,
    preset: ExtractionPreset,
    fields: tuple[ExtractionFieldSpec, ...],
    sitemap: SitemapSpec | None = None,
) -> tuple[SelectorConfig, str] | None:
    """Build a $0 deterministic detail-page SelectorConfig from structured metadata & DOM."""
    if not sample_detail_doc.body.strip():
        return None
    try:
        root = Selector(text=sample_detail_doc.body)
    except Exception:
        return None

    has_structured_signal = any(
        _first_css_text(root, css_q) is not None
        for css_q in _DETAIL_STRUCTURED_SIGNAL_SELECTORS
    )
    if not has_structured_signal:
        return None

    field_map: dict[str, FieldSelector] = {}
    extra_map: dict[str, FieldSelector] = {}

    title_exprs = _matching_detail_exprs(
        root,
        (
            'css:meta[property="og:title"]::attr(content)',
            "css:h1::text",
            'css:[itemprop="name"]::text',
        ),
    )
    if title_exprs:
        field_map["title"] = FieldSelector(expr=title_exprs, transform="strip")

    body_exprs = _matching_detail_exprs(
        root,
        (
            'css:meta[property="og:description"]::attr(content)',
            'css:meta[name="description"]::attr(content)',
            "css:main p::text",
        ),
    )
    if body_exprs:
        field_map["body"] = FieldSelector(expr=body_exprs, transform="strip")
    elif title_exprs and preset == ExtractionPreset.MENTION:
        field_map["body"] = FieldSelector(expr=title_exprs, transform="strip")

    date_exprs = _matching_detail_exprs(
        root,
        (
            'css:meta[property="article:published_time"]::attr(content)',
            "css:time[datetime]::attr(datetime)",
        ),
        predicate=lambda val: parse_datetime_utc(val) is not None,
    )
    if date_exprs:
        field_map["published_at"] = FieldSelector(
            expr=date_exprs, transform="parse_iso_or_fuzzy_utc"
        )

    author_exprs = _matching_detail_exprs(
        root,
        ('css:meta[name="author"]::attr(content)',),
        limit=1,
    )
    if author_exprs:
        field_map["author_handle"] = FieldSelector(expr=author_exprs, transform="strip")

    if preset == ExtractionPreset.MENTION:
        id_exprs = _matching_detail_exprs(
            root,
            (
                'css:link[rel="canonical"]::attr(href)',
                'css:meta[property="og:url"]::attr(content)',
            ),
            limit=1,
        )
        if id_exprs:
            field_map["external_id"] = FieldSelector(expr=id_exprs, transform="strip")

    source_cfg = SourceConfig(
        source_id=source_id,
        connector_type=ConnectorType.STATIC_HTML,
        base_url=sample_detail_doc.url,
        preset=preset,
        fields=fields,
    )
    schema = resolve_extraction_schema(source_cfg)
    schema_extra_names = {
        f.name for f in schema.fields if resolve_core_field(f.name) is None
    }

    if preset == ExtractionPreset.PRODUCT or "price" in schema_extra_names:
        price_exprs = _matching_detail_exprs(
            root,
            (
                'css:meta[property="product:price:amount"]::attr(content)',
                'css:meta[property="og:price:amount"]::attr(content)',
                'css:[itemprop="price"]::attr(content)',
                'css:[itemprop="price"]::text',
            ),
            predicate=lambda val: (
                coerce_extracted_field(val, ExtractionFieldType.PRICE) is not None
            ),
            limit=2,
        )
        if not price_exprs:
            cls_price = _pick_detail_price_class_expr(root)
            if cls_price is not None:
                price_exprs = (cls_price,)
        if price_exprs:
            extra_map["price"] = FieldSelector(expr=price_exprs, transform="strip")

        currency_exprs = _matching_detail_exprs(
            root,
            (
                'css:meta[property="product:price:currency"]::attr(content)',
                'css:meta[property="og:price:currency"]::attr(content)',
                'css:[itemprop="priceCurrency"]::attr(content)',
            ),
            limit=1,
        )
        if currency_exprs:
            extra_map["currency"] = FieldSelector(expr=currency_exprs, transform="strip")

        img_exprs = _matching_detail_exprs(
            root,
            ('css:meta[property="og:image"]::attr(content)',),
            limit=1,
        )
        if img_exprs:
            extra_map["image_url"] = FieldSelector(
                expr=img_exprs, transform="resolve_relative_url"
            )

    if preset == ExtractionPreset.JOB or "company" in schema_extra_names:
        company_exprs = _matching_detail_exprs(
            root,
            (
                'css:[itemprop="hiringOrganization"] [itemprop="name"]::text',
                'css:meta[property="og:site_name"]::attr(content)',
            ),
            limit=1,
        )
        if company_exprs:
            extra_map["company"] = FieldSelector(expr=company_exprs, transform="strip")

    if preset == ExtractionPreset.JOB or "location" in schema_extra_names:
        loc_exprs = _matching_detail_exprs(
            root,
            ('css:[itemprop="jobLocation"]::text',),
            limit=1,
        )
        if loc_exprs:
            extra_map["location"] = FieldSelector(expr=loc_exprs, transform="strip")

    if preset == ExtractionPreset.ARTICLE and body_exprs:
        extra_map["summary"] = FieldSelector(expr=body_exprs, transform="strip")

    if not field_map:
        return None

    detail_page_cfg = (
        DetailPageSpec(
            link_selector=link_selector,
            max_detail_pages=20,
            same_origin_only=True,
            skip_known_urls=True,
        )
        if sitemap is None and link_selector is not None
        else None
    )
    spec = SelectorConfig(
        version="1.0.0",
        connector_type=ConnectorType.STATIC_HTML,
        tier=ConnectorTier.STATIC_HTML,
        engine=ParserEngine.PARSEL_HTML,
        item_selector="css:html",
        fields=field_map,
        extra_fields=extra_map,
        detail_page=detail_page_cfg,
        sitemap=sitemap,
    )
    if score_selector_config_hygiene(spec)[0] > 0.0:
        return None
    return spec, serialize_selector_yaml(spec)


def score_selector_config_hygiene(spec: SelectorConfig) -> tuple[float, tuple[str, ...]]:
    """Compute aggregate fragility penalty and deduplicated reasons for a SelectorConfig."""
    penalty = 0.0
    reasons: list[str] = []

    item_res = assess_selector_hygiene(spec.item_selector, role="item")
    penalty += item_res.penalty
    reasons.extend(item_res.reasons)

    if spec.detail_page is not None:
        detail_res = assess_selector_hygiene(spec.detail_page.link_selector, role="detail_link")
        penalty += detail_res.penalty
        reasons.extend(detail_res.reasons)

    if spec.pagination.next_selector is not None:
        page_res = assess_selector_hygiene(spec.pagination.next_selector, role="pagination")
        penalty += page_res.penalty
        reasons.extend(page_res.reasons)

    for mapping in (spec.fields, spec.extra_fields):
        for field_sel in mapping.values():
            best_expr_penalty: float | None = None
            best_expr_reasons: tuple[str, ...] = ()
            for expr in field_sel.expr:
                expr_res = assess_selector_hygiene(expr, role="field")
                if best_expr_penalty is None or expr_res.penalty < best_expr_penalty:
                    best_expr_penalty = expr_res.penalty
                    best_expr_reasons = expr_res.reasons
            if best_expr_penalty:
                penalty += best_expr_penalty
                reasons.extend(best_expr_reasons)

    return round(penalty, 4), tuple(dict.fromkeys(reasons))


def rank_selector_candidates(
    candidates: Sequence[tuple[SelectorConfig, str]],
) -> tuple[tuple[SelectorConfig, str], ...]:
    """Order candidate selector drafts so cleaner, less fragile selectors rank first."""
    indexed = list(enumerate(candidates))
    indexed.sort(key=lambda pair: (score_selector_config_hygiene(pair[1][0])[0], pair[0]))
    return tuple(candidate for _, candidate in indexed)


def _with_custom_url_warning(preview: DiscoveryPreview) -> DiscoveryPreview:
    if (
        preview.preset != ExtractionPreset.CUSTOM
        or not preview.fields
        or any(resolve_core_field(spec.name) == "canonical_url" for spec in preview.fields)
        or _MISSING_CUSTOM_URL_NOTE in preview.notes
    ):
        return preview
    return replace(preview, notes=(*preview.notes, _MISSING_CUSTOM_URL_NOTE))

DefaultSpecLoader = Callable[[ConnectorType, str], tuple[SelectorConfig, DataContract]]


class _LegacySelectorDrafter(Protocol):
    def __call__(
        self,
        doc: RawDocument,
        template_spec: SelectorConfig,
        extraction_schema: ExtractionSchema | None = None,
        site_playbook: str | None = None,
    ) -> tuple[SelectorConfig, str] | None: ...


class SelectorDrafter(Protocol):
    """Callable drafting static_html selectors for a cleaned document and optional schema."""

    def __call__(
        self,
        doc: RawDocument,
        template_spec: SelectorConfig,
        extraction_schema: ExtractionSchema | None = None,
        site_playbook: str | None = None,
        *,
        detail_doc: RawDocument | None = None,
    ) -> tuple[SelectorConfig, str] | None: ...


@dataclass(frozen=True)
class DiscoveryPreview:
    """Result of auto-detecting and previewing a candidate public URL."""

    source_id: str
    connector_type: ConnectorType
    base_url: str
    sample_mentions: tuple[RawMention, ...]
    contract_passed: bool
    contract_violations: tuple[str, ...]
    custom_selector_yaml: str | None = None
    custom_selector_config: SelectorConfig | None = None
    needs_manual_selectors: bool = False
    notes: tuple[str, ...] = ()
    preset: ExtractionPreset = ExtractionPreset.MENTION
    fields: tuple[ExtractionFieldSpec, ...] = ()
    suggested_presets: tuple[PresetSuggestion, ...] = ()
    rendered_by_browser: bool = False


def _extract_meaningful_path_segments(url: str, *, max_segments: int = 2) -> tuple[str, ...]:
    raw_path = unquote(urlsplit(url).path or "")
    segments: list[str] = []
    for raw_seg in raw_path.split("/"):
        cleaned = raw_seg.strip().lower()
        if not cleaned:
            continue
        for ext in _STRIP_SLUG_EXTENSIONS:
            if cleaned.endswith(ext) and len(cleaned) > len(ext):
                cleaned = cleaned[: -len(ext)]
                break
        normalized = _NON_SLUG_RE.sub("-", cleaned).strip("-_")
        if not normalized or normalized in _GENERIC_SLUG_PATH_SEGMENTS:
            continue
        segments.append(normalized)
        if len(segments) >= max_segments:
            break
    return tuple(segments)


def slugify_source_id(url: str, existing_ids: Collection[str] | None = None) -> str:
    """Derive a valid SourceConfig.source_id slug from url, using path segments on collision."""
    hostname = (urlsplit(url).hostname or "").lower().strip(".")
    if hostname.startswith("www.") and len(hostname) > 4:
        hostname = hostname[4:]
    base = _NON_SLUG_RE.sub("-", hostname).strip("-_")
    if not base:
        base = "source"
    elif len(base) < 2:
        base = f"{base}-src"
    base = base[:_MAX_SLUG_LEN].rstrip("-_")
    if len(base) < 2:
        base = "source"

    taken = set(existing_ids) if existing_ids is not None else set()
    if base not in taken:
        return base

    collision_base = base
    path_segments = _extract_meaningful_path_segments(url, max_segments=2)
    if path_segments:
        path_suffix = "-".join(path_segments)
        max_host_len = _MAX_SLUG_LEN - len(path_suffix) - 1
        if max_host_len >= 2:
            trimmed_host = base[:max_host_len].rstrip("-_") or base[:2]
            path_slug = f"{trimmed_host}-{path_suffix}"[:_MAX_SLUG_LEN].rstrip("-_")
        else:
            trimmed_host = base[:20].rstrip("-_") or base[:2]
            path_slug = f"{trimmed_host}-{path_suffix}"[:_MAX_SLUG_LEN].rstrip("-_")
        if len(path_slug) >= 2:
            if path_slug not in taken:
                return path_slug
            collision_base = path_slug

    counter = 2
    while True:
        suffix = f"_{counter}"
        prefix = collision_base[: _MAX_SLUG_LEN - len(suffix)].rstrip("-_") or "s"
        candidate = f"{prefix}{suffix}"
        if candidate not in taken:
            return candidate
        counter += 1


def _validate_discovery_url(url: str) -> None:
    validate_http_url(url)
    parsed = urlsplit(url)
    _ = parsed.port
    if parsed.username is not None or parsed.password is not None:
        raise ValueError("URL must not contain embedded username or password")


def _normalized_origin(url: str) -> str:
    parsed = urlsplit(url)
    scheme = parsed.scheme.lower()
    host = (parsed.hostname or "").lower()
    port = parsed.port
    host_part = f"[{host}]" if ":" in host else host
    is_default = port is None or (scheme == "http" and port == 80) or (
        scheme == "https" and port == 443
    )
    return f"{scheme}://{host_part}" if is_default else f"{scheme}://{host_part}:{port}"


def _has_feed_entries(body: str) -> bool:
    if not body.strip():
        return False
    parsed_feed: Any = feedparser.parse(io.BytesIO(body.encode("utf-8")))
    entries = (
        parsed_feed.get("entries")
        if isinstance(parsed_feed, Mapping)
        else getattr(parsed_feed, "entries", None)
    )
    return isinstance(entries, Sequence) and len(entries) > 0


def _is_discourse_posts_json(body: str) -> bool:
    if not body.strip():
        return False
    try:
        payload: Any = json.loads(body)
    except json.JSONDecodeError:
        return False
    return isinstance(payload, dict) and isinstance(payload.get("latest_posts"), list)


def _is_json_content_type(content_type: str) -> bool:
    lowered = (content_type or "").lower()
    return "application/json" in lowered or "+json" in lowered


def _is_json_document(doc: RawDocument) -> bool:
    if _is_json_content_type(doc.content_type):
        return True
    stripped = doc.body.lstrip()
    if not stripped or stripped[0] not in "{[":
        return False
    try:
        parsed: Any = json.loads(stripped)
    except json.JSONDecodeError:
        return False
    return isinstance(parsed, (dict, list))


def _passes_xhr_quality_gate(parsed: Sequence[RawMention]) -> bool:
    """Reject empty/telemetry XHR payloads lacking content titles or distinct item URLs."""
    if len(parsed) < 2:
        return False
    total = len(parsed)
    missing_titles = sum(
        1 for m in parsed if not (isinstance(m.title, str) and m.title.strip())
    )
    substantial_bodies = sum(
        1 for m in parsed if isinstance(m.body, str) and len(m.body.strip()) >= 40
    )
    if missing_titles * 2 > total and substantial_bodies * 2 < total:
        return False

    url_counts: dict[str, int] = {}
    for m in parsed:
        if isinstance(m.canonical_url, str) and m.canonical_url.strip():
            key = strip_fragment(m.canonical_url.strip())
        else:
            key = ""
        url_counts[key] = url_counts.get(key, 0) + 1
    max_same_url = max(url_counts.values(), default=0)
    return max_same_url * 2 <= total


def _is_section_compatible_feed(page_url: str, feed_url: str) -> bool:
    page_segments = [seg.lower() for seg in urlsplit(page_url).path.split("/") if seg]
    feed_segments = [seg.lower() for seg in urlsplit(feed_url).path.split("/") if seg]
    if not page_segments or not feed_segments:
        return True
    if feed_segments[0] == page_segments[0]:
        return True
    if feed_segments[0] in _GENERIC_FEED_ROOT_SEGMENTS:
        return True
    return len(feed_segments) == 1 and feed_segments[0].endswith(_FEED_FILE_EXTENSIONS)


def _detail_schema_hint(sample_detail_doc: RawDocument, *, crawl_details: bool) -> str | None:
    if crawl_details:
        return None
    return (
        f"Detected page schemas on sample detail page ({sample_detail_doc.url}); "
        "enable --crawl-details (or 'Follow detail links') to scrape detail pages."
    )


def _resolve_static_html_presets(
    listing_body: str,
    sample_detail_doc: RawDocument | None,
    *,
    listing_structured: tuple[PresetSuggestion, ...],
    crawl_details: bool,
    requested_preset: ExtractionPreset = ExtractionPreset.MENTION,
) -> tuple[tuple[PresetSuggestion, ...], str | None]:
    def _filter_conflicting(
        suggestions: tuple[PresetSuggestion, ...],
    ) -> tuple[PresetSuggestion, ...]:
        if requested_preset == ExtractionPreset.JOB:
            return tuple(s for s in suggestions if s.preset != ExtractionPreset.ARTICLE)
        return suggestions

    filtered_listing = _filter_conflicting(listing_structured)
    if filtered_listing:
        return filtered_listing, None

    if sample_detail_doc is not None and (
        detail_structured := _filter_conflicting(
            detect_page_presets(sample_detail_doc.body, include_opengraph=False)
        )
    ):
        return detail_structured, _detail_schema_hint(
            sample_detail_doc, crawl_details=crawl_details
        )

    if listing_og := _filter_conflicting(
        detect_page_presets(listing_body, include_opengraph=True)
    ):
        return listing_og, None

    if sample_detail_doc is not None and (
        detail_og := _filter_conflicting(
            detect_page_presets(sample_detail_doc.body, include_opengraph=True)
        )
    ):
        return detail_og, _detail_schema_hint(
            sample_detail_doc, crawl_details=crawl_details
        )

    return (), None


def _extract_raw_alternate_feed_urls(doc: RawDocument) -> tuple[str, ...]:
    if not doc.body.strip() or "\x00" in doc.body or _is_json_document(doc):
        return ()
    try:
        root = Selector(text=doc.body)
        links = root.css('link[rel~="alternate"]')
    except Exception:
        return ()

    discovered: list[str] = []
    seen: set[str] = set()
    for link in links:
        mime = (link.attrib.get("type") or "").split(";", 1)[0].strip().lower()
        if mime not in _FEED_MIME_TYPES:
            continue
        href = (link.attrib.get("href") or "").strip()
        if not href:
            continue
        try:
            resolved = urljoin(doc.url, href)
            _validate_discovery_url(resolved)
        except ValueError:
            continue
        if resolved not in seen:
            seen.add(resolved)
            discovered.append(resolved)
    return tuple(discovered)


def _discover_alternate_feed_urls(doc: RawDocument) -> tuple[str, ...]:
    try:
        doc_origin = _normalized_origin(doc.url)
    except ValueError:
        return ()
    discovered: list[str] = []
    for resolved in _extract_raw_alternate_feed_urls(doc):
        try:
            resolved_origin = _normalized_origin(resolved)
        except ValueError:
            continue
        if resolved_origin != doc_origin:
            continue
        if not _is_section_compatible_feed(doc.url, resolved):
            continue
        discovered.append(resolved)
    return tuple(discovered)


class SourceDiscoveryService:
    """Reusable HTTP-only URL auto-detection and preview service."""

    def __init__(
        self,
        *,
        fetcher: Fetcher,
        registry: ConnectorRegistry,
        validator: ContractValidator,
        default_spec_loader: DefaultSpecLoader,
        selector_drafter: SelectorDrafter | _LegacySelectorDrafter | None = None,
        memory_store: SiteMemoryStore | None = None,
        robots_policy: RobotsPolicy | None = None,
        url_validator: Callable[[str], object] | None = None,
        direct_http_fetcher: Fetcher | None = None,
        user_agent: str = "FaramirBot/0.6 (+https://github.com/gnbaba/Faramir)",
        browser_renderer: BrowserRenderer | None = None,
        cancel_token: CancellationToken | None = None,
    ) -> None:
        self._fetcher = fetcher
        self._registry = registry
        self._validator = validator
        self._default_spec_loader = default_spec_loader
        self._selector_drafter = selector_drafter
        self._memory_store = memory_store
        self._robots_policy = robots_policy
        self._url_validator = url_validator
        self._direct_http_fetcher = direct_http_fetcher
        self._user_agent = user_agent
        self._browser_renderer = browser_renderer
        self._cancel_token = cancel_token

    def discover(
        self,
        url: str,
        *,
        source_id: str | None = None,
        existing_source_ids: Collection[str] = (),
        keywords: Sequence[str] = (),
        preset: ExtractionPreset = ExtractionPreset.MENTION,
        fields: Sequence[ExtractionFieldSpec] = (),
        allow_browser_fallback: bool = False,
        crawl_details: bool = False,
        max_sample_items: int | None = _MAX_PREVIEW_ITEMS,
    ) -> DiscoveryPreview:
        """Fetch url with compliance checks, detect connector type, and preview sample rows."""
        preview = self._discover_without_warnings(
            url,
            source_id=source_id,
            existing_source_ids=existing_source_ids,
            keywords=keywords,
            preset=preset,
            fields=fields,
            allow_browser_fallback=allow_browser_fallback,
            crawl_details=crawl_details,
            max_sample_items=max_sample_items,
        )
        robots_notes = self._collect_robots_notes(preview.base_url)
        if robots_notes:
            preview = replace(preview, notes=(*preview.notes, *robots_notes))
        return _with_custom_url_warning(preview)

    def _collect_robots_notes(self, url: str) -> tuple[str, ...]:
        if self._robots_policy is None:
            return ()
        notes: list[str] = []
        try:
            signals = self._robots_policy.content_signals(url)
        except JobCancelledError:
            raise
        except Exception:
            signals = {}
        if signals:
            formatted = ", ".join(f"{k}={v}" for k, v in sorted(signals.items()))
            notes.append(f"Advisory robots.txt Content-Signal: {formatted}")
        try:
            sitemaps = self._robots_policy.sitemaps(url)
        except JobCancelledError:
            raise
        except Exception:
            sitemaps = ()
        if sitemaps:
            shown = ", ".join(sitemaps[:3])
            suffix = f" (+{len(sitemaps) - 3} more)" if len(sitemaps) > 3 else ""
            notes.append(f"Discovered Sitemap: {shown}{suffix}")
        return tuple(notes)

    def _discover_without_warnings(
        self,
        url: str,
        *,
        source_id: str | None = None,
        existing_source_ids: Collection[str] = (),
        keywords: Sequence[str] = (),
        preset: ExtractionPreset = ExtractionPreset.MENTION,
        fields: Sequence[ExtractionFieldSpec] = (),
        allow_browser_fallback: bool = False,
        crawl_details: bool = False,
        max_sample_items: int | None = _MAX_PREVIEW_ITEMS,
    ) -> DiscoveryPreview:
        _validate_discovery_url(url)
        if self._url_validator is not None:
            self._url_validator(url)
        resolved_id = source_id or slugify_source_id(url, existing_source_ids)
        cleaned_keywords = tuple(kw.strip() for kw in keywords if kw.strip())
        cleaned_fields = tuple(fields)

        doc = self._fetcher.fetch(url)

        # 0. Pre-discovery interstitial / soft-block check (HTTP 200 HTML block pages)
        interstitial = classify_interstitial(
            doc.body, content_type=doc.content_type, url=doc.url
        )
        if interstitial is not None:
            return DiscoveryPreview(
                source_id=resolved_id,
                connector_type=ConnectorType.STATIC_HTML,
                base_url=doc.url,
                sample_mentions=(),
                contract_passed=False,
                contract_violations=(format_interstitial_violation(interstitial),),
                custom_selector_yaml=None,
                custom_selector_config=None,
                needs_manual_selectors=True,
                notes=(
                    f"Blocked by {interstitial.kind.value}: {interstitial.summary} "
                    "(not a selector failure)",
                ),
                preset=preset,
                fields=cleaned_fields,
            )

        # 1. Hacker News Algolia API
        doc_split = urlsplit(doc.url)
        if (doc_split.hostname or "").lower() == "hn.algolia.com" and doc_split.path.startswith(
            "/api/v1/search"
        ):
            preview, _ = self._evaluate(
                connector_type=ConnectorType.HACKER_NEWS,
                source_id=resolved_id,
                base_url=doc.url,
                keywords=cleaned_keywords,
                target_doc=doc,
                preset=preset,
                fields=cleaned_fields,
                max_sample_items=max_sample_items,
            )
            return preview

        # 2. Direct RSS / Atom Feed (strict BytesIO parsing)
        if _has_feed_entries(doc.body):
            preview, _ = self._evaluate(
                connector_type=ConnectorType.RSS_ATOM,
                source_id=resolved_id,
                base_url=doc.url,
                keywords=cleaned_keywords,
                target_doc=doc,
                preset=preset,
                fields=cleaned_fields,
                max_sample_items=max_sample_items,
            )
            return preview

        # 3. Discourse Forum Probe ({origin}/posts.json with strict JSON schema check)
        discourse_preview = self._probe_discourse(
            doc=doc,
            source_id=resolved_id,
            keywords=cleaned_keywords,
            preset=preset,
            fields=cleaned_fields,
            max_sample_items=max_sample_items,
        )
        if discourse_preview is not None:
            return discourse_preview

        # 3b. Direct public JSON API endpoint (never fall through to HTML/CSS probing on JSON)
        if _is_json_document(doc) and not doc.rendered_by_browser:
            direct_json_preview = self._probe_direct_json(
                doc=doc,
                source_id=resolved_id,
                keywords=cleaned_keywords,
                preset=preset,
                fields=cleaned_fields,
                max_sample_items=max_sample_items,
            )
            if direct_json_preview is not None:
                return direct_json_preview
            return DiscoveryPreview(
                source_id=resolved_id,
                connector_type=ConnectorType.JSON_API,
                base_url=doc.url,
                sample_mentions=(),
                contract_passed=False,
                contract_violations=(),
                custom_selector_yaml=None,
                custom_selector_config=None,
                needs_manual_selectors=True,
                notes=(
                    "Detected JSON API response but automatic field extraction did not "
                    f"satisfy the '{preset.value}' contract; customize "
                    f"selectors/{resolved_id}.yaml manually.",
                ),
                preset=preset,
                fields=cleaned_fields,
            )

        # 4. HTML <link rel="alternate"> RSS/Atom Feed Discovery
        alt_notes: tuple[str, ...] = ()
        if not crawl_details:
            alt_preview, alt_notes = self._probe_alternate_feeds(
                doc=doc,
                source_id=resolved_id,
                keywords=cleaned_keywords,
                preset=preset,
                fields=cleaned_fields,
                max_sample_items=max_sample_items,
            )
            if alt_preview is not None:
                return alt_preview

        # 4b. Browser XHR -> Cookie-Free JSON API Promotion
        xhr_notes: tuple[str, ...] = ()
        if doc.rendered_by_browser and doc.captured_json_responses and not crawl_details:
            promoted_preview, xhr_notes = self._probe_xhr_promotion(
                doc=doc,
                source_id=resolved_id,
                keywords=cleaned_keywords,
                preset=preset,
                fields=cleaned_fields,
                max_sample_items=max_sample_items,
            )
            if promoted_preview is not None:
                return (
                    replace(promoted_preview, notes=(*alt_notes, *promoted_preview.notes))
                    if alt_notes
                    else promoted_preview
                )

        # 5. Tier 2 static_html fallback (default selectors -> optional LLM drafter -> manual)
        fallback_preview = self._fallback_static_html(
            doc=doc,
            source_id=resolved_id,
            keywords=cleaned_keywords,
            preset=preset,
            fields=cleaned_fields,
            allow_browser_fallback=allow_browser_fallback,
            crawl_details=crawl_details,
            max_sample_items=max_sample_items,
        )

        # 6. Bounded robots.txt sitemap escape hatch (ONLY when every prior stage failed)
        sitemap_notes: tuple[str, ...] = ()
        if (
            not fallback_preview.contract_passed
            and self._robots_policy is not None
            and not (self._cancel_token is not None and self._cancel_token.is_cancelled)
        ):
            sitemap_preview, sitemap_notes = self._try_sitemap_fallback(
                doc=doc,
                source_id=resolved_id,
                keywords=cleaned_keywords,
                preset=preset,
                fields=cleaned_fields,
                max_sample_items=max_sample_items,
            )
            if sitemap_preview is not None:
                extra_success_notes = (*alt_notes, *xhr_notes)
                if extra_success_notes:
                    return replace(
                        sitemap_preview,
                        notes=(*sitemap_preview.notes, *extra_success_notes),
                    )
                return sitemap_preview

        extra_notes = (*alt_notes, *xhr_notes, *sitemap_notes)
        if extra_notes:
            return replace(fallback_preview, notes=(*fallback_preview.notes, *extra_notes))
        return fallback_preview

    def _evaluate(
        self,
        *,
        connector_type: ConnectorType,
        source_id: str,
        base_url: str,
        keywords: tuple[str, ...],
        target_doc: RawDocument,
        selector_override: SelectorConfig | None = None,
        custom_selector_yaml: str | None = None,
        notes: tuple[str, ...] = (),
        preset: ExtractionPreset = ExtractionPreset.MENTION,
        fields: tuple[ExtractionFieldSpec, ...] = (),
        max_sample_items: int | None = _MAX_PREVIEW_ITEMS,
    ) -> tuple[DiscoveryPreview, int]:
        default_spec, contract = self._default_spec_loader(connector_type, source_id)
        spec = selector_override if selector_override is not None else default_spec
        source_cfg = SourceConfig(
            source_id=source_id,
            connector_type=connector_type,
            base_url=base_url,
            keywords=keywords,
            preset=preset,
            fields=fields,
        )
        extraction_schema = resolve_extraction_schema(source_cfg)
        effective_contract = resolve_effective_contract(
            contract,
            source=source_cfg,
            selector_config=spec,
        )
        parser = self._registry.create(connector_type, self._fetcher).parser
        parsed = tuple(parser.parse(target_doc, source_cfg, spec))
        baseline = VolumeBaseline(
            source_id=source_id,
            window_days=effective_contract.volume_rule.window_days,
        )
        report = self._validator.validate(
            parsed,
            effective_contract,
            baseline,
            extraction_schema=extraction_schema,
        )
        contract_passed = report.passed
        violations = [v.message for v in report.violations]
        all_notes = list(notes)
        if len(parsed) >= 3:
            unique_urls = {
                strip_fragment(m.canonical_url)
                for m in parsed
                if isinstance(m.canonical_url, str) and m.canonical_url.strip()
            }
            if len(unique_urls) < max(2, int(len(parsed) * 0.5)):
                collapse_msg = (
                    f"URL collapse: {len(parsed)} items collapsed to "
                    f"{len(unique_urls)} unique URL(s)"
                )
                contract_passed = False
                violations.append(collapse_msg)
                all_notes.append(collapse_msg)
        if len(parsed) >= 4:
            title_counts: dict[str, int] = {}
            title_samples: dict[str, str] = {}
            for m in parsed:
                if isinstance(m.title, str):
                    cleaned_title = " ".join(m.title.split()).strip()
                    if cleaned_title:
                        norm_key = cleaned_title.lower()
                        title_counts[norm_key] = title_counts.get(norm_key, 0) + 1
                        title_samples.setdefault(norm_key, cleaned_title)
            if title_counts:
                top_key, top_count = max(title_counts.items(), key=lambda kv: kv[1])
                if top_count * 4 >= len(parsed) * 3:
                    sample_title = title_samples[top_key]
                    if len(sample_title) > 80:
                        sample_title = f"{sample_title[:77].rstrip()}..."
                    title_collapse_msg = (
                        f"Title collapse: {top_count}/{len(parsed)} items share "
                        f"identical title '{sample_title}'"
                    )
                    contract_passed = False
                    violations.append(title_collapse_msg)
                    all_notes.append(title_collapse_msg)
        sample_mentions = (
            parsed if max_sample_items is None else parsed[: max(0, max_sample_items)]
        )
        preview = DiscoveryPreview(
            source_id=source_id,
            connector_type=connector_type,
            base_url=base_url,
            sample_mentions=sample_mentions,
            contract_passed=contract_passed,
            contract_violations=tuple(violations),
            custom_selector_yaml=custom_selector_yaml,
            custom_selector_config=selector_override if custom_selector_yaml is not None else None,
            needs_manual_selectors=False,
            notes=tuple(all_notes),
            preset=preset,
            fields=fields,
            rendered_by_browser=target_doc.rendered_by_browser,
        )
        return preview, len(parsed)

    def _probe_discourse(
        self,
        *,
        doc: RawDocument,
        source_id: str,
        keywords: tuple[str, ...],
        preset: ExtractionPreset = ExtractionPreset.MENTION,
        fields: tuple[ExtractionFieldSpec, ...] = (),
        max_sample_items: int | None = _MAX_PREVIEW_ITEMS,
    ) -> DiscoveryPreview | None:
        origin = _normalized_origin(doc.url)
        posts_url = f"{origin}/posts.json"
        if doc.url.split("?", 1)[0].rstrip("/") == posts_url:
            probe_doc: RawDocument | None = doc
        else:
            if self._url_validator is not None:
                try:
                    self._url_validator(posts_url)
                except (PolicyBlockedError, FetchError, ValueError):
                    return None
            try:
                probe_doc = self._fetcher.fetch(posts_url, headers={"Accept": "application/json"})
            except (PolicyBlockedError, NeedsPaidApiError, FetchError):
                probe_doc = None

        if probe_doc is None or not _is_discourse_posts_json(probe_doc.body):
            return None

        preview, _ = self._evaluate(
            connector_type=ConnectorType.DISCOURSE,
            source_id=source_id,
            base_url=origin,
            keywords=keywords,
            target_doc=probe_doc,
            preset=preset,
            fields=fields,
            max_sample_items=max_sample_items,
        )
        return preview

    def _probe_direct_json(
        self,
        *,
        doc: RawDocument,
        source_id: str,
        keywords: tuple[str, ...],
        preset: ExtractionPreset = ExtractionPreset.MENTION,
        fields: tuple[ExtractionFieldSpec, ...] = (),
        max_sample_items: int | None = _MAX_PREVIEW_ITEMS,
    ) -> DiscoveryPreview | None:
        if not (200 <= doc.status_code <= 299) or not doc.body.strip():
            return None
        try:
            captured = CapturedJsonResponse(
                url=doc.url,
                status_code=doc.status_code,
                content_type=doc.content_type,
                body=doc.body,
            )
        except Exception:
            return None
        candidates = rank_xhr_candidates((captured,), page_url=doc.url, max_candidates=1)
        if not candidates:
            return None
        candidate = candidates[0]
        draft_spec, inferred_preset, inferred_fields = draft_json_api_selector(
            candidate,
            source_url=doc.url,
            requested_preset=preset,
        )
        use_inferred = preset == ExtractionPreset.MENTION and not fields
        effective_preset = inferred_preset if use_inferred else preset
        effective_fields = inferred_fields if use_inferred else fields
        draft_yaml = serialize_json_api_selector_yaml(draft_spec)
        preview, parsed_count = self._evaluate(
            connector_type=ConnectorType.JSON_API,
            source_id=source_id,
            base_url=doc.url,
            keywords=keywords,
            target_doc=doc,
            selector_override=draft_spec,
            custom_selector_yaml=draft_yaml,
            notes=(f"Detected public JSON API ({candidate.item_selector}).",),
            preset=effective_preset,
            fields=effective_fields,
            max_sample_items=max_sample_items,
        )
        if parsed_count >= 2 and preview.contract_passed:
            return preview
        return None

    def _probe_xhr_promotion(
        self,
        *,
        doc: RawDocument,
        source_id: str,
        keywords: tuple[str, ...],
        preset: ExtractionPreset = ExtractionPreset.MENTION,
        fields: tuple[ExtractionFieldSpec, ...] = (),
        max_sample_items: int | None = _MAX_PREVIEW_ITEMS,
    ) -> tuple[DiscoveryPreview | None, tuple[str, ...]]:
        notes: list[str] = []
        seen_tokenized: set[str] = set()
        for resp in doc.captured_json_responses:
            ok, reason = is_promotable_xhr_url(resp.url)
            if not ok and reason == "tokenized_query_params":
                safe = sanitize_url_for_note(resp.url)
                if safe not in seen_tokenized:
                    seen_tokenized.add(safe)
                    notes.append(
                        f"Skipped XHR endpoint with tokenized query parameters: {safe}"
                    )

        candidates = rank_xhr_candidates(
            doc.captured_json_responses,
            page_url=doc.url,
            max_candidates=3,
        )
        if not candidates or self._direct_http_fetcher is None:
            return None, tuple(notes)

        for candidate in candidates:
            safe_url = sanitize_url_for_note(candidate.url)
            if self._url_validator is not None:
                try:
                    self._url_validator(candidate.url)
                except (PolicyBlockedError, FetchError, ValueError):
                    notes.append(f"Skipped XHR endpoint blocked by URL policy: {safe_url}")
                    continue

            if self._robots_policy is not None:
                try:
                    allowed_by_robots = self._robots_policy.is_allowed(
                        candidate.url, self._user_agent
                    )
                except JobCancelledError:
                    raise
                except Exception:
                    allowed_by_robots = False
                if not allowed_by_robots:
                    notes.append(f"Skipped XHR endpoint blocked by robots.txt: {safe_url}")
                    continue

            try:
                probe_doc = self._direct_http_fetcher.fetch(
                    candidate.url,
                    headers={"Accept": "application/json"},
                )
            except JobCancelledError:
                raise
            except PolicyBlockedError as exc:
                status_label = f"HTTP {exc.status_code}" if exc.status_code else "policy"
                notes.append(
                    f"XHR endpoint requires auth or blocked ({status_label}): {safe_url}"
                )
                continue
            except (NeedsPaidApiError, FetchError, BrowserUnavailableError) as exc:
                notes.append(
                    f"XHR cookie-free probe failed ({type(exc).__name__}): {safe_url}"
                )
                continue

            safe_final_url = sanitize_url_for_note(probe_doc.url)
            if self._url_validator is not None:
                try:
                    self._url_validator(probe_doc.url)
                except (PolicyBlockedError, FetchError, ValueError):
                    notes.append(
                        f"Skipped XHR endpoint after unsafe redirect target: {safe_final_url}"
                    )
                    continue

            final_ok, final_reason = is_promotable_xhr_url(probe_doc.url)
            if not final_ok:
                notes.append(
                    f"Skipped XHR endpoint after non-promotable redirect "
                    f"({final_reason}): {safe_final_url}"
                )
                continue

            if probe_doc.status_code != 200 or not _is_json_content_type(probe_doc.content_type):
                notes.append(
                    f"XHR cookie-free probe returned non-JSON or HTTP "
                    f"{probe_doc.status_code}: {safe_final_url}"
                )
                continue

            try:
                json.loads(probe_doc.body)
            except json.JSONDecodeError:
                notes.append(f"XHR cookie-free probe returned invalid JSON: {safe_final_url}")
                continue

            draft_spec, inferred_preset, inferred_fields = draft_json_api_selector(
                candidate,
                source_url=probe_doc.url,
                requested_preset=preset,
            )
            use_inferred = preset == ExtractionPreset.MENTION and not fields
            if (
                use_inferred
                and inferred_preset == ExtractionPreset.CUSTOM
                and not any(f.name == "title" for f in inferred_fields)
            ):
                notes.append(
                    f"Skipped XHR endpoint without content titles: {safe_final_url}"
                )
                continue
            effective_preset = inferred_preset if use_inferred else preset
            effective_fields = inferred_fields if use_inferred else fields
            draft_yaml = serialize_json_api_selector_yaml(draft_spec)
            probe_source_cfg = SourceConfig(
                source_id=source_id,
                connector_type=ConnectorType.JSON_API,
                base_url=probe_doc.url,
                keywords=keywords,
                preset=effective_preset,
                fields=effective_fields,
            )
            json_parser = self._registry.create(ConnectorType.JSON_API, self._fetcher).parser
            parsed_items = tuple(json_parser.parse(probe_doc, probe_source_cfg, draft_spec))
            if not _passes_xhr_quality_gate(parsed_items):
                notes.append(
                    f"Skipped XHR endpoint failing content/URL uniqueness gate: {safe_final_url}"
                )
                continue
            preview, parsed_count = self._evaluate(
                connector_type=ConnectorType.JSON_API,
                source_id=source_id,
                base_url=probe_doc.url,
                keywords=keywords,
                target_doc=probe_doc,
                selector_override=draft_spec,
                custom_selector_yaml=draft_yaml,
                notes=(
                    *notes,
                    f"Promoted browser XHR endpoint to cookie-free json_api: {safe_final_url}",
                ),
                preset=effective_preset,
                fields=effective_fields,
                max_sample_items=max_sample_items,
            )
            if parsed_count >= 2 and preview.contract_passed:
                return preview, ()
            notes.append(
                f"XHR cookie-free probe failed contract validation: {safe_final_url}"
            )

        return None, tuple(notes)

    def _probe_alternate_feeds(
        self,
        *,
        doc: RawDocument,
        source_id: str,
        keywords: tuple[str, ...],
        preset: ExtractionPreset = ExtractionPreset.MENTION,
        fields: tuple[ExtractionFieldSpec, ...] = (),
        max_sample_items: int | None = _MAX_PREVIEW_ITEMS,
    ) -> tuple[DiscoveryPreview | None, tuple[str, ...]]:
        notes: list[str] = []
        try:
            doc_origin = _normalized_origin(doc.url)
        except ValueError:
            return None, ()

        for feed_url in _extract_raw_alternate_feed_urls(doc):
            if self._url_validator is not None:
                try:
                    self._url_validator(feed_url)
                except (PolicyBlockedError, FetchError, ValueError):
                    notes.append(
                        f"Skipped alternate feed blocked by URL policy: "
                        f"{sanitize_url_for_note(feed_url)}"
                    )
                    continue
            try:
                resolved_origin = _normalized_origin(feed_url)
            except ValueError:
                continue
            if resolved_origin != doc_origin:
                continue
            if not _is_section_compatible_feed(doc.url, feed_url):
                continue
            try:
                feed_doc = self._fetcher.fetch(feed_url)
            except (PolicyBlockedError, NeedsPaidApiError, FetchError):
                continue
            if not _has_feed_entries(feed_doc.body):
                continue
            preview, _ = self._evaluate(
                connector_type=ConnectorType.RSS_ATOM,
                source_id=source_id,
                base_url=feed_url,
                keywords=keywords,
                target_doc=feed_doc,
                notes=(*notes, f"Discovered RSS/Atom feed link: {feed_url}"),
                preset=preset,
                fields=fields,
                max_sample_items=max_sample_items,
            )
            if (
                not preview.contract_passed
                and preset in (ExtractionPreset.JOB, ExtractionPreset.PRODUCT)
            ):
                violations_txt = "; ".join(preview.contract_violations[:2]) or "contract failed"
                notes.append(
                    f"Skipped RSS/Atom feed {sanitize_url_for_note(feed_url)} "
                    f"(failed {preset.value} contract: {violations_txt}); "
                    "falling back to HTML discovery."
                )
                continue
            return preview, ()
        return None, tuple(notes)

    def _sample_detail_document(
        self, listing_doc: RawDocument
    ) -> tuple[RawDocument | None, tuple[str, ...]]:
        notes: list[str] = []
        for candidate_url in find_candidate_detail_urls(listing_doc, max_candidates=2):
            if self._url_validator is not None:
                try:
                    self._url_validator(candidate_url)
                except (PolicyBlockedError, FetchError, ValueError):
                    notes.append(
                        f"Skipped detail sample URL blocked by URL policy: "
                        f"{sanitize_url_for_note(candidate_url)}"
                    )
                    continue
            try:
                detail_doc = self._fetcher.fetch(candidate_url)
            except JobCancelledError:
                raise
            except (PolicyBlockedError, NeedsPaidApiError, FetchError, BrowserUnavailableError):
                continue
            if not detail_doc.not_modified and detail_doc.body.strip():
                return detail_doc, tuple(notes)
        return None, tuple(notes)

    def _evaluate_detail_draft(
        self,
        *,
        listing_doc: RawDocument,
        sample_detail_doc: RawDocument,
        source_id: str,
        keywords: tuple[str, ...],
        candidate_spec: SelectorConfig,
        candidate_yaml: str,
        js_shell_notes: tuple[str, ...],
        preset: ExtractionPreset,
        fields: tuple[ExtractionFieldSpec, ...],
        max_sample_items: int | None = _MAX_PREVIEW_ITEMS,
    ) -> DiscoveryPreview:
        if candidate_spec.detail_page is not None:
            link_hygiene = assess_selector_hygiene(
                candidate_spec.detail_page.link_selector, role="detail_link"
            )
            if "generic_detail_link_selector" in link_hygiene.reasons:
                return DiscoveryPreview(
                    source_id=source_id,
                    connector_type=ConnectorType.STATIC_HTML,
                    base_url=listing_doc.url,
                    sample_mentions=(),
                    contract_passed=False,
                    contract_violations=(),
                    custom_selector_yaml=None,
                    custom_selector_config=None,
                    needs_manual_selectors=True,
                    notes=(*js_shell_notes, _GENERIC_DETAIL_LINK_NOTE),
                    preset=preset,
                    fields=fields,
                )

        extracted_urls = extract_detail_urls(listing_doc, candidate_spec)
        if not extracted_urls:
            return DiscoveryPreview(
                source_id=source_id,
                connector_type=ConnectorType.STATIC_HTML,
                base_url=listing_doc.url,
                sample_mentions=(),
                contract_passed=False,
                contract_violations=(),
                custom_selector_yaml=None,
                custom_selector_config=None,
                needs_manual_selectors=True,
                notes=(
                    *js_shell_notes,
                    "Drafted detail_page.link_selector matched 0 links on the listing page.",
                ),
                preset=preset,
                fields=fields,
            )

        if strip_fragment(sample_detail_doc.url) in extracted_urls:
            eval_detail_doc = sample_detail_doc
        else:
            target_url = extracted_urls[0]
            if self._url_validator is not None:
                try:
                    self._url_validator(target_url)
                except (PolicyBlockedError, FetchError, ValueError):
                    return DiscoveryPreview(
                        source_id=source_id,
                        connector_type=ConnectorType.STATIC_HTML,
                        base_url=listing_doc.url,
                        sample_mentions=(),
                        contract_passed=False,
                        contract_violations=(),
                        custom_selector_yaml=None,
                        custom_selector_config=None,
                        needs_manual_selectors=True,
                        notes=(
                            *js_shell_notes,
                            f"Skipped drafted detail page blocked by URL policy: "
                            f"{sanitize_url_for_note(target_url)}",
                        ),
                        preset=preset,
                        fields=fields,
                    )
            try:
                eval_detail_doc = self._fetcher.fetch(target_url)
            except JobCancelledError:
                raise
            except (
                PolicyBlockedError,
                NeedsPaidApiError,
                FetchError,
                BrowserUnavailableError,
            ) as exc:
                return DiscoveryPreview(
                    source_id=source_id,
                    connector_type=ConnectorType.STATIC_HTML,
                    base_url=listing_doc.url,
                    sample_mentions=(),
                    contract_passed=False,
                    contract_violations=(),
                    custom_selector_yaml=None,
                    custom_selector_config=None,
                    needs_manual_selectors=True,
                    notes=(
                        *js_shell_notes,
                        f"Failed to fetch drafted detail page {target_url}: {exc}",
                    ),
                    preset=preset,
                    fields=fields,
                )

        detail_target = eval_detail_doc.model_copy(update={"crawl_stage": "detail"})
        draft_preview, _ = self._evaluate(
            connector_type=ConnectorType.STATIC_HTML,
            source_id=source_id,
            base_url=listing_doc.url,
            keywords=keywords,
            target_doc=detail_target,
            selector_override=candidate_spec,
            custom_selector_yaml=candidate_yaml,
            notes=(
                *js_shell_notes,
                f"Detail crawl preview: matched {len(extracted_urls)} detail link(s) on "
                f"listing page; parsed sample {eval_detail_doc.url}.",
            ),
            preset=preset,
            fields=fields,
            max_sample_items=max_sample_items,
        )
        return draft_preview

    def _fallback_static_html(
        self,
        *,
        doc: RawDocument,
        source_id: str,
        keywords: tuple[str, ...],
        preset: ExtractionPreset = ExtractionPreset.MENTION,
        fields: tuple[ExtractionFieldSpec, ...] = (),
        allow_browser_fallback: bool = False,
        crawl_details: bool = False,
        max_sample_items: int | None = _MAX_PREVIEW_ITEMS,
    ) -> DiscoveryPreview:
        listing_structured = detect_page_presets(doc.body, include_opengraph=False)
        is_js_shell = detect_js_rendered_shell(doc.body)
        sample_detail_doc: RawDocument | None = None
        detail_policy_notes: tuple[str, ...] = ()
        if (not is_js_shell or doc.rendered_by_browser) and (
            crawl_details or not listing_structured
        ):
            sample_detail_doc, detail_policy_notes = self._sample_detail_document(doc)

        suggested_presets, detail_hint_note = _resolve_static_html_presets(
            doc.body,
            sample_detail_doc,
            listing_structured=listing_structured,
            crawl_details=crawl_details,
            requested_preset=preset,
        )

        preview = self._fallback_static_html_inner(
            doc=doc,
            source_id=source_id,
            keywords=keywords,
            preset=preset,
            fields=fields,
            allow_browser_fallback=allow_browser_fallback,
            crawl_details=crawl_details,
            sample_detail_doc=sample_detail_doc,
            is_js_shell=is_js_shell,
            max_sample_items=max_sample_items,
        )
        post_render_notes: tuple[str, ...] = (
            (
                "Browser-rendered page still had minimal visible HTML; "
                "selectors or authentication may be required.",
            )
            if (
                doc.rendered_by_browser
                and is_js_shell
                and (preview.needs_manual_selectors or not preview.contract_passed)
            )
            else ()
        )
        notes = (
            (*post_render_notes, *detail_policy_notes, *preview.notes, detail_hint_note)
            if detail_hint_note is not None
            else (*post_render_notes, *detail_policy_notes, *preview.notes)
        )
        static_result = replace(preview, suggested_presets=suggested_presets, notes=notes)

        if (
            not static_result.contract_passed
            and allow_browser_fallback
            and self._browser_renderer is not None
            and not doc.rendered_by_browser
        ):
            return self._retry_hybrid_browser_discovery(
                doc=doc,
                static_result=static_result,
                source_id=source_id,
                keywords=keywords,
                preset=preset,
                fields=fields,
                crawl_details=crawl_details,
                max_sample_items=max_sample_items,
            )

        return static_result

    def _retry_hybrid_browser_discovery(
        self,
        *,
        doc: RawDocument,
        static_result: DiscoveryPreview,
        source_id: str,
        keywords: tuple[str, ...],
        preset: ExtractionPreset,
        fields: tuple[ExtractionFieldSpec, ...],
        crawl_details: bool,
        max_sample_items: int | None = _MAX_PREVIEW_ITEMS,
    ) -> DiscoveryPreview:
        """Retry once with headless Playwright when an SSR+CSR shell yields no passing cards."""
        if self._browser_renderer is None:
            return static_result
        if self._cancel_token is not None:
            self._cancel_token.raise_if_cancelled()

        target_url = doc.url
        if self._robots_policy is not None:
            try:
                allowed = self._robots_policy.is_allowed(target_url, self._user_agent)
            except JobCancelledError:
                raise
            except Exception:
                allowed = False
            if not allowed:
                return static_result

        robots_policy = self._robots_policy
        is_url_allowed = (
            (lambda candidate: robots_policy.is_allowed(candidate, self._user_agent))
            if robots_policy is not None
            else None
        )
        try:
            rendered_doc = self._browser_renderer.render(
                target_url,
                user_agent=self._user_agent,
                cancel_token=self._cancel_token,
                is_url_allowed=is_url_allowed,
                capture_json_responses=True,
            )
        except JobCancelledError:
            raise
        except (FetchError, PolicyBlockedError, BrowserUnavailableError, TimeoutError) as exc:
            _LOGGER.warning(
                "Hybrid browser retry failed for %s (%s); keeping static HTML result",
                target_url,
                type(exc).__name__,
            )
            return replace(
                static_result,
                rendered_by_browser=False,
                notes=(
                    *static_result.notes,
                    f"Browser fallback retry failed ({type(exc).__name__}); "
                    "kept static HTML result.",
                ),
            )

        if not rendered_doc.rendered_by_browser:
            rendered_doc = rendered_doc.model_copy(update={"rendered_by_browser": True})

        if (
            classify_interstitial(
                rendered_doc.body,
                content_type=rendered_doc.content_type,
                url=rendered_doc.url,
            )
            is not None
        ):
            return static_result

        xhr_notes: tuple[str, ...] = ()
        if rendered_doc.captured_json_responses and not crawl_details:
            promoted_preview, xhr_notes = self._probe_xhr_promotion(
                doc=rendered_doc,
                source_id=source_id,
                keywords=keywords,
                preset=preset,
                fields=fields,
                max_sample_items=max_sample_items,
            )
            if promoted_preview is not None and promoted_preview.contract_passed:
                return replace(promoted_preview, rendered_by_browser=False)

        rendered_preview = self._fallback_static_html(
            doc=rendered_doc,
            source_id=source_id,
            keywords=keywords,
            preset=preset,
            fields=fields,
            allow_browser_fallback=True,
            crawl_details=crawl_details,
            max_sample_items=max_sample_items,
        )
        if rendered_preview.contract_passed:
            merged_notes = (
                (*rendered_preview.notes, *xhr_notes) if xhr_notes else rendered_preview.notes
            )
            return replace(rendered_preview, rendered_by_browser=True, notes=merged_notes)
        return static_result

    def _fallback_static_html_inner(
        self,
        *,
        doc: RawDocument,
        source_id: str,
        keywords: tuple[str, ...],
        preset: ExtractionPreset = ExtractionPreset.MENTION,
        fields: tuple[ExtractionFieldSpec, ...] = (),
        allow_browser_fallback: bool = False,
        crawl_details: bool = False,
        sample_detail_doc: RawDocument | None = None,
        is_js_shell: bool = False,
        max_sample_items: int | None = _MAX_PREVIEW_ITEMS,
    ) -> DiscoveryPreview:
        default_spec, _ = self._default_spec_loader(ConnectorType.STATIC_HTML, source_id)
        if not crawl_details:
            default_preview, default_count = self._evaluate(
                connector_type=ConnectorType.STATIC_HTML,
                source_id=source_id,
                base_url=doc.url,
                keywords=keywords,
                target_doc=doc,
                preset=preset,
                fields=fields,
                max_sample_items=max_sample_items,
            )
            if default_count >= 1 and default_preview.contract_passed:
                return default_preview

            embedded_match = discover_embedded_state_with_schema(
                doc.body,
                source_id=source_id,
                base_url=doc.url,
                preset=preset,
                fields=fields,
            )
            if embedded_match is not None:
                emb_spec, emb_yaml, emb_kind, emb_preset, emb_fields = embedded_match
                emb_preview, emb_count = self._evaluate(
                    connector_type=ConnectorType.STATIC_HTML,
                    source_id=source_id,
                    base_url=doc.url,
                    keywords=keywords,
                    target_doc=doc,
                    selector_override=emb_spec,
                    custom_selector_yaml=emb_yaml,
                    notes=(
                        f"Extracted deterministically from embedded {emb_kind} state "
                        "($0 LLM, CSS-drift immune)",
                    ),
                    preset=emb_preset,
                    fields=emb_fields,
                    max_sample_items=max_sample_items,
                )
                if emb_count >= 1 and emb_preview.contract_passed:
                    return emb_preview

            dom_preview = self._try_deterministic_repeating_dom(
                doc=doc,
                default_spec=default_spec,
                source_id=source_id,
                keywords=keywords,
                preset=preset,
                fields=fields,
                max_sample_items=max_sample_items,
            )
            if dom_preview is not None:
                return dom_preview

        if doc.rendered_by_browser:
            self._record_js_fact(doc.url, last_status=None)
        elif is_js_shell:
            self._record_js_fact(doc.url, last_status="js_shell")
        js_shell_notes: tuple[str, ...]
        if doc.rendered_by_browser:
            js_shell_notes = ()
        elif is_js_shell and not allow_browser_fallback:
            js_shell_notes = (
                "Page appears to be a client-side JS shell. Re-run with --allow-browser "
                "(requires faramir-cli[browser]).",
            )
        elif is_js_shell:
            js_shell_notes = (
                "Page appears to be a client-side JS shell with minimal static HTML.",
            )
        else:
            js_shell_notes = ()

        if crawl_details and sample_detail_doc is None:
            listing_fallback = self._try_deterministic_repeating_dom(
                doc=doc,
                default_spec=default_spec,
                source_id=source_id,
                keywords=keywords,
                preset=preset,
                fields=fields,
                max_sample_items=max_sample_items,
            )
            if listing_fallback is not None and listing_fallback.contract_passed:
                return replace(
                    listing_fallback,
                    notes=(
                        *js_shell_notes,
                        *listing_fallback.notes,
                        "Detail crawl unavailable; extracted directly from listing cards ($0 LLM)",
                    ),
                )
            return DiscoveryPreview(
                source_id=source_id,
                connector_type=ConnectorType.STATIC_HTML,
                base_url=doc.url,
                sample_mentions=(),
                contract_passed=False,
                contract_violations=(),
                custom_selector_yaml=None,
                custom_selector_config=None,
                needs_manual_selectors=True,
                notes=(
                    *js_shell_notes,
                    "Could not sample any candidate detail links from the listing page; "
                    f"customize selectors/{source_id}.yaml manually or disable --crawl-details.",
                ),
                preset=preset,
                fields=fields,
            )

        if crawl_details and sample_detail_doc is not None:
            zero_cost_detail = self._try_deterministic_detail_discovery(
                listing_doc=doc,
                sample_detail_doc=sample_detail_doc,
                source_id=source_id,
                keywords=keywords,
                js_shell_notes=js_shell_notes,
                preset=preset,
                fields=fields,
                max_sample_items=max_sample_items,
            )
            if zero_cost_detail is not None:
                return zero_cost_detail
            if self._selector_drafter is None:
                listing_fallback = self._try_deterministic_repeating_dom(
                    doc=doc,
                    default_spec=default_spec,
                    source_id=source_id,
                    keywords=keywords,
                    preset=preset,
                    fields=fields,
                    max_sample_items=max_sample_items,
                )
                if listing_fallback is not None and listing_fallback.contract_passed:
                    return replace(
                        listing_fallback,
                        notes=(
                            *js_shell_notes,
                            *listing_fallback.notes,
                            "Detail crawl unavailable; extracted directly from listing cards "
                            "($0 LLM)",
                        ),
                    )

        if self._selector_drafter is not None:
            preview_source = SourceConfig(
                source_id=source_id,
                connector_type=ConnectorType.STATIC_HTML,
                base_url=doc.url,
                keywords=keywords,
                preset=preset,
                fields=fields,
            )
            extraction_schema = resolve_extraction_schema(preview_source)
            site_playbook = self._load_playbook_text(doc.url)
            draft_template_spec = (
                default_spec.model_copy(
                    update={
                        "fields": {
                            k: v
                            for k, v in default_spec.fields.items()
                            if k != "published_at"
                        }
                    }
                )
                if preset != ExtractionPreset.MENTION and "published_at" in default_spec.fields
                else default_spec
            )
            try:
                if crawl_details and sample_detail_doc is not None:
                    detail_template_spec = draft_template_spec.model_copy(
                        update={
                            "detail_page": DetailPageSpec(
                                link_selector="css:a::attr(href)",
                                max_detail_pages=20,
                                same_origin_only=True,
                                skip_known_urls=True,
                            )
                        }
                    )
                    cleaned_listing_doc = doc.model_copy(
                        update={
                            "body": build_llm_dom_skeleton(
                                doc.body, max_bytes=_LISTING_DOM_SNIPPET_BYTES
                            )
                        }
                    )
                    cleaned_detail_doc = sample_detail_doc.model_copy(
                        update={
                            "body": build_llm_dom_skeleton(
                                sample_detail_doc.body, max_bytes=_DETAIL_DOM_SNIPPET_BYTES
                            )
                        }
                    )
                    drafted = cast(SelectorDrafter, self._selector_drafter)(
                        cleaned_listing_doc,
                        detail_template_spec,
                        extraction_schema,
                        site_playbook,
                        detail_doc=cleaned_detail_doc,
                    )
                else:
                    cleaned_body = build_llm_dom_skeleton(
                        doc.body, max_bytes=MAX_DOM_SNIPPET_BYTES
                    )
                    cleaned_doc = doc.model_copy(update={"body": cleaned_body})
                    drafted = (
                        self._selector_drafter(
                            cleaned_doc, draft_template_spec, extraction_schema, site_playbook
                        )
                        if site_playbook is not None
                        else self._selector_drafter(
                            cleaned_doc, draft_template_spec, extraction_schema
                        )
                    )
            except JobCancelledError:
                raise
            except (LlmPermanentError, LlmTransientError) as exc:
                return DiscoveryPreview(
                    source_id=source_id,
                    connector_type=ConnectorType.STATIC_HTML,
                    base_url=doc.url,
                    sample_mentions=(),
                    contract_passed=False,
                    contract_violations=(),
                    custom_selector_yaml=None,
                    custom_selector_config=None,
                    needs_manual_selectors=True,
                    notes=(*js_shell_notes, exc.action_hint),
                    preset=preset,
                    fields=fields,
                )
            if drafted is not None:
                candidate_spec, candidate_yaml = drafted
                if crawl_details and sample_detail_doc is not None:
                    return self._evaluate_detail_draft(
                        listing_doc=doc,
                        sample_detail_doc=sample_detail_doc,
                        source_id=source_id,
                        keywords=keywords,
                        candidate_spec=candidate_spec,
                        candidate_yaml=candidate_yaml,
                        js_shell_notes=js_shell_notes,
                        preset=preset,
                        fields=fields,
                        max_sample_items=max_sample_items,
                    )
                draft_preview, _ = self._evaluate(
                    connector_type=ConnectorType.STATIC_HTML,
                    source_id=source_id,
                    base_url=doc.url,
                    keywords=keywords,
                    target_doc=doc,
                    selector_override=candidate_spec,
                    custom_selector_yaml=candidate_yaml,
                    notes=(*js_shell_notes, "Drafted static_html selectors using configured LLM."),
                    preset=preset,
                    fields=fields,
                    max_sample_items=max_sample_items,
                )
                return draft_preview

        note = (
            "No RSS/Discourse feed detected and no LLM key configured. "
            "Configure FARAMIR_LLM_BASE_URL + FARAMIR_LLM_MODEL or customize "
            f"selectors/{source_id}.yaml manually."
            if self._selector_drafter is None
            else "No RSS/Discourse feed detected and LLM selector drafting returned no valid "
            f"selectors. Customize selectors/{source_id}.yaml manually."
        )
        return DiscoveryPreview(
            source_id=source_id,
            connector_type=ConnectorType.STATIC_HTML,
            base_url=doc.url,
            sample_mentions=(),
            contract_passed=False,
            contract_violations=(),
            custom_selector_yaml=None,
            custom_selector_config=None,
            needs_manual_selectors=True,
            notes=(*js_shell_notes, note),
            preset=preset,
            fields=fields,
        )

    def _pick_detail_link_selector(
        self,
        listing_doc: RawDocument,
        sample_detail_doc: RawDocument,
    ) -> tuple[str, tuple[str, ...]] | None:
        playbook = self._load_playbook(listing_doc.url)
        seed_links: tuple[str, ...] = (
            (playbook.verified_detail_link_selector,)
            if (
                playbook is not None
                and playbook.strategy_health == "healthy"
                and playbook.verified_detail_link_selector is not None
            )
            else ()
        )
        ranked = synthesize_detail_link_selectors(
            listing_doc,
            seed_link_selectors=seed_links,
            max_candidates=5,
        )
        if not ranked:
            return None
        sample_clean = strip_fragment(sample_detail_doc.url)
        for cand_sel, urls in ranked:
            if assess_selector_hygiene(cand_sel, role="detail_link").is_fragile:
                continue
            if sample_clean in urls:
                return cand_sel, urls
        for cand_sel, urls in ranked:
            if not assess_selector_hygiene(cand_sel, role="detail_link").is_fragile and urls:
                return cand_sel, urls
        return None

    def _try_deterministic_detail_discovery(
        self,
        *,
        listing_doc: RawDocument,
        sample_detail_doc: RawDocument,
        source_id: str,
        keywords: tuple[str, ...],
        js_shell_notes: tuple[str, ...],
        preset: ExtractionPreset,
        fields: tuple[ExtractionFieldSpec, ...],
        max_sample_items: int | None = _MAX_PREVIEW_ITEMS,
    ) -> DiscoveryPreview | None:
        link_match = self._pick_detail_link_selector(listing_doc, sample_detail_doc)
        if link_match is None:
            return None
        link_selector, _ = link_match
        detail_spec_cfg = DetailPageSpec(
            link_selector=link_selector,
            max_detail_pages=20,
            same_origin_only=True,
            skip_known_urls=True,
        )
        detail_target = sample_detail_doc.model_copy(update={"crawl_stage": "detail"})

        # 1. Tier 0 embedded state on sampled detail page ($0, CSS-drift immune)
        embedded_match = discover_embedded_state_with_schema(
            sample_detail_doc.body,
            source_id=source_id,
            base_url=sample_detail_doc.url,
            preset=preset,
            fields=fields,
        )
        if embedded_match is not None:
            emb_spec, _, emb_kind, emb_preset, emb_fields = embedded_match
            combined_spec = emb_spec.model_copy(update={"detail_page": detail_spec_cfg})
            extracted_urls = extract_detail_urls(listing_doc, combined_spec)
            if (
                extracted_urls
                and not assess_selector_hygiene(
                    detail_spec_cfg.link_selector, role="detail_link"
                ).is_fragile
            ):
                combined_yaml = serialize_embedded_state_selector_yaml(combined_spec)
                preview, parsed_count = self._evaluate(
                    connector_type=ConnectorType.STATIC_HTML,
                    source_id=source_id,
                    base_url=listing_doc.url,
                    keywords=keywords,
                    target_doc=detail_target,
                    selector_override=combined_spec,
                    custom_selector_yaml=combined_yaml,
                    notes=(
                        *js_shell_notes,
                        f"2-level detail crawl: listing links + Tier 0 embedded {emb_kind} "
                        "on detail pages ($0 LLM)",
                    ),
                    preset=emb_preset,
                    fields=emb_fields,
                    max_sample_items=max_sample_items,
                )
                if parsed_count >= 1 and preview.contract_passed:
                    return preview

        # 2. Deterministic detail-page structured metadata/DOM extraction ($0)
        synthesized = _synthesize_detail_metadata_spec(
            sample_detail_doc=sample_detail_doc,
            link_selector=link_selector,
            source_id=source_id,
            preset=preset,
            fields=fields,
        )
        if synthesized is not None:
            meta_spec, meta_yaml = synthesized
            extracted_urls = extract_detail_urls(listing_doc, meta_spec)
            if extracted_urls:
                preview, parsed_count = self._evaluate(
                    connector_type=ConnectorType.STATIC_HTML,
                    source_id=source_id,
                    base_url=listing_doc.url,
                    keywords=keywords,
                    target_doc=detail_target,
                    selector_override=meta_spec,
                    custom_selector_yaml=meta_yaml,
                    notes=(
                        *js_shell_notes,
                        "2-level detail crawl: listing links + deterministic detail "
                        "metadata extraction ($0 LLM)",
                    ),
                    preset=preset,
                    fields=fields,
                    max_sample_items=max_sample_items,
                )
                product_ok = preset != ExtractionPreset.PRODUCT or (
                    bool(preview.sample_mentions)
                    and _is_finite_number(preview.sample_mentions[0].extra_fields.get("price"))
                )
                if parsed_count >= 1 and preview.contract_passed and product_ok:
                    return preview

        return None

    def _try_deterministic_repeating_dom(
        self,
        *,
        doc: RawDocument,
        default_spec: SelectorConfig,
        source_id: str,
        keywords: tuple[str, ...],
        preset: ExtractionPreset,
        fields: tuple[ExtractionFieldSpec, ...],
        max_sample_items: int | None = _MAX_PREVIEW_ITEMS,
    ) -> DiscoveryPreview | None:
        if not doc.body.strip():
            return None
        source_cfg = SourceConfig(
            source_id=source_id,
            connector_type=ConnectorType.STATIC_HTML,
            base_url=doc.url,
            keywords=keywords,
            preset=preset,
            fields=fields,
        )
        playbook = self._load_playbook(doc.url)
        seed_items: tuple[str, ...] = (
            (playbook.verified_item_selector,)
            if (
                playbook is not None
                and playbook.strategy_health == "healthy"
                and playbook.verified_item_selector is not None
            )
            else ()
        )
        candidates = synthesize_repeating_dom_candidates(
            doc.body,
            source=source_cfg,
            base_spec=default_spec,
            doc_url=doc.url,
            seed_item_selectors=seed_items,
            allow_single=False,
            max_candidates=3,
            bump_version=False,
        )
        if not candidates:
            return None

        parser = self._registry.create(ConnectorType.STATIC_HTML, self._fetcher).parser
        min_items = 3 if (preset == ExtractionPreset.MENTION and not fields) else 2
        doc_clean = strip_fragment(doc.url)

        for cand_score, _, cand_spec in candidates:
            if cand_score <= 0.0:
                continue
            if score_selector_config_hygiene(cand_spec)[0] > 0.0:
                continue
            parsed = tuple(parser.parse(doc, source_cfg, cand_spec))
            if len(parsed) < min_items:
                continue

            titles = [
                m.title.strip()
                for m in parsed
                if isinstance(m.title, str) and len(m.title.strip()) >= 2
            ]
            if len(titles) < min_items or len(set(titles)) < 2:
                continue

            valid_urls = [
                strip_fragment(m.canonical_url)
                for m in parsed
                if isinstance(m.canonical_url, str)
                and m.canonical_url.startswith(("http://", "https://"))
                and strip_fragment(m.canonical_url) != doc_clean
            ]
            if len(valid_urls) < min_items or len(set(valid_urls)) < 2:
                continue

            if preset == ExtractionPreset.PRODUCT:
                priced = sum(
                    1 for m in parsed if _is_finite_number(m.extra_fields.get("price"))
                )
                if priced * 2 < len(parsed):
                    continue
            elif preset == ExtractionPreset.JOB:
                job_signals = 0
                for m in parsed:
                    comp = m.extra_fields.get("company")
                    loc = m.extra_fields.get("location")
                    if (isinstance(comp, str) and comp.strip()) or (
                        isinstance(loc, str) and loc.strip()
                    ):
                        job_signals += 1
                if job_signals * 2 < len(parsed):
                    continue

            cand_yaml = serialize_selector_yaml(cand_spec)
            note = ("Extracted deterministically from repeating HTML structure ($0 LLM)",)
            preview, count = self._evaluate(
                connector_type=ConnectorType.STATIC_HTML,
                source_id=source_id,
                base_url=doc.url,
                keywords=keywords,
                target_doc=doc,
                selector_override=cand_spec,
                custom_selector_yaml=cand_yaml,
                notes=note,
                preset=preset,
                fields=fields,
                max_sample_items=max_sample_items,
            )
            if count >= min_items and preview.contract_passed:
                return preview

        return None

    def _validate_sitemap_candidate_url(
        self,
        raw_url: str,
        *,
        doc_origin: str,
        notes: list[str],
        label: str,
    ) -> str | None:
        cleaned = raw_url.strip()
        if not cleaned:
            return None
        try:
            _validate_discovery_url(cleaned)
            target_origin = _normalized_origin(cleaned)
        except ValueError:
            return None
        if self._url_validator is not None:
            try:
                self._url_validator(cleaned)
            except (PolicyBlockedError, FetchError, ValueError):
                notes.append(
                    f"Skipped {label} blocked by URL policy: {sanitize_url_for_note(cleaned)}"
                )
                return None
        if target_origin != doc_origin:
            return None
        if self._robots_policy is not None:
            try:
                allowed = self._robots_policy.is_allowed(cleaned, self._user_agent)
            except JobCancelledError:
                raise
            except Exception:
                allowed = False
            if not allowed:
                return None
        return strip_fragment(cleaned)

    @staticmethod
    def _match_sitemap_item_prefix(url: str) -> str | None:
        path = (urlsplit(url).path or "").lower()
        for prefix in _SITEMAP_ITEM_PREFIXES:
            idx = path.find(prefix)
            if idx == -1:
                continue
            tail = path[idx + len(prefix) :].strip("/")
            if tail:
                return prefix
        return None

    def _evaluate_sitemap_candidate(
        self,
        *,
        sampled_docs: Sequence[RawDocument],
        base_url: str,
        source_id: str,
        keywords: tuple[str, ...],
        candidate_spec: SelectorConfig,
        preset: ExtractionPreset,
        fields: tuple[ExtractionFieldSpec, ...],
        notes: Sequence[str],
        max_sample_items: int | None,
    ) -> DiscoveryPreview | None:
        try:
            validated_spec = SelectorConfig.model_validate(
                candidate_spec.model_dump(mode="python")
            )
        except Exception:
            return None
        _, contract = self._default_spec_loader(ConnectorType.STATIC_HTML, source_id)
        source_cfg = SourceConfig(
            source_id=source_id,
            connector_type=ConnectorType.STATIC_HTML,
            base_url=base_url,
            keywords=keywords,
            preset=preset,
            fields=fields,
        )
        extraction_schema = resolve_extraction_schema(source_cfg)
        effective_contract = resolve_effective_contract(
            contract,
            source=source_cfg,
            selector_config=validated_spec,
        )
        parser = self._registry.create(ConnectorType.STATIC_HTML, self._fetcher).parser
        parsed_all: list[RawMention] = []
        for sample_doc in sampled_docs:
            parsed_all.extend(parser.parse(sample_doc, source_cfg, validated_spec))
        if not parsed_all:
            return None

        baseline = VolumeBaseline(
            source_id=source_id,
            window_days=effective_contract.volume_rule.window_days,
        )
        report = self._validator.validate(
            parsed_all,
            effective_contract,
            baseline,
            extraction_schema=extraction_schema,
        )
        if not report.passed:
            return None

        if len(parsed_all) >= 2:
            unique_urls = {
                strip_fragment(m.canonical_url)
                for m in parsed_all
                if isinstance(m.canonical_url, str) and m.canonical_url.strip()
            }
            if len(unique_urls) < max(2, int(len(parsed_all) * 0.5)):
                return None

        if preset == ExtractionPreset.PRODUCT and validated_spec.embedded_state is None:
            priced = sum(
                1 for m in parsed_all if _is_finite_number(m.extra_fields.get("price"))
            )
            if priced * 2 < len(parsed_all):
                return None

        spec_yaml = serialize_selector_yaml(validated_spec)
        parsed_tuple = tuple(parsed_all)
        sample_mentions = (
            parsed_tuple
            if max_sample_items is None
            else parsed_tuple[: max(0, max_sample_items)]
        )
        return DiscoveryPreview(
            source_id=source_id,
            connector_type=ConnectorType.STATIC_HTML,
            base_url=base_url,
            sample_mentions=sample_mentions,
            contract_passed=True,
            contract_violations=(),
            custom_selector_yaml=spec_yaml,
            custom_selector_config=validated_spec,
            needs_manual_selectors=False,
            notes=(*notes, "Discovered via robots.txt sitemap fallback ($0 LLM)"),
            preset=preset,
            fields=fields,
            rendered_by_browser=any(d.rendered_by_browser for d in sampled_docs),
        )

    def _try_sitemap_fallback(
        self,
        *,
        doc: RawDocument,
        source_id: str,
        keywords: tuple[str, ...],
        preset: ExtractionPreset,
        fields: tuple[ExtractionFieldSpec, ...],
        max_sample_items: int | None = _MAX_PREVIEW_ITEMS,
    ) -> tuple[DiscoveryPreview | None, tuple[str, ...]]:
        if self._robots_policy is None:
            return None, ()
        if self._cancel_token is not None and self._cancel_token.is_cancelled:
            return None, ()

        notes: list[str] = []
        try:
            doc_origin = _normalized_origin(doc.url)
        except ValueError:
            return None, ()

        try:
            advertised = self._robots_policy.sitemaps(doc.url)
        except JobCancelledError:
            raise
        except Exception:
            return None, ()
        if not advertised:
            return None, ()

        # Fetch at most 1 top-level sitemap (skipping SSRF/cross-origin/disallowed entries)
        top_sitemap_url: str | None = None
        for raw_sm in advertised:
            valid_sm = self._validate_sitemap_candidate_url(
                raw_sm, doc_origin=doc_origin, notes=notes, label="sitemap"
            )
            if valid_sm is not None:
                top_sitemap_url = valid_sm
                break
        if top_sitemap_url is None:
            return None, tuple(notes)

        try:
            sm_doc = self._fetcher.fetch(top_sitemap_url, headers=_SITEMAP_ACCEPT_HEADERS)
        except JobCancelledError:
            raise
        except (PolicyBlockedError, NeedsPaidApiError, FetchError, BrowserUnavailableError):
            return None, tuple(notes)
        if sm_doc.not_modified or not sm_doc.body.strip():
            return None, tuple(notes)

        try:
            parsed = parse_sitemap_xml(sm_doc.body, source_url=sm_doc.url)
        except FetchError:
            return None, tuple(notes)

        effective_sitemap_url = strip_fragment(sm_doc.url)
        if parsed.kind == "sitemapindex":
            if self._cancel_token is not None and self._cancel_token.is_cancelled:
                return None, tuple(notes)
            hints = _SITEMAP_CHILD_HINTS.get(preset, frozenset())
            ranked_children = sorted(
                parsed.child_sitemaps,
                key=lambda child: (
                    0
                    if (set(re.findall(r"[a-z]+", (urlsplit(child).path or "").lower())) & hints)
                    else 1,
                    child,
                ),
            )
            child_url: str | None = None
            for cand_child in ranked_children:
                valid_child = self._validate_sitemap_candidate_url(
                    cand_child, doc_origin=doc_origin, notes=notes, label="child sitemap"
                )
                if valid_child is not None:
                    child_url = valid_child
                    break
            if child_url is None:
                return None, tuple(notes)
            try:
                child_doc = self._fetcher.fetch(child_url, headers=_SITEMAP_ACCEPT_HEADERS)
            except JobCancelledError:
                raise
            except (PolicyBlockedError, NeedsPaidApiError, FetchError, BrowserUnavailableError):
                return None, tuple(notes)
            if child_doc.not_modified or not child_doc.body.strip():
                return None, tuple(notes)
            try:
                parsed = parse_sitemap_xml(child_doc.body, source_url=child_doc.url)
            except FetchError:
                return None, tuple(notes)
            if parsed.kind != "urlset":
                return None, tuple(notes)
            effective_sitemap_url = strip_fragment(child_doc.url)

        clusters: dict[str, list[SitemapUrlEntry]] = {}
        seen_locs: set[str] = set()
        for entry in parsed.urls:
            cleaned_loc = strip_fragment(entry.loc.strip())
            if not cleaned_loc or cleaned_loc in seen_locs:
                continue
            try:
                _validate_discovery_url(cleaned_loc)
                entry_origin = _normalized_origin(cleaned_loc)
            except ValueError:
                continue
            if entry_origin != doc_origin:
                continue
            prefix = self._match_sitemap_item_prefix(cleaned_loc)
            if prefix is None:
                continue
            seen_locs.add(cleaned_loc)
            clusters.setdefault(prefix, []).append(
                SitemapUrlEntry(loc=cleaned_loc, lastmod=entry.lastmod)
            )

        if not clusters:
            return None, tuple(notes)

        preferred_prefixes = set(_PRESET_SITEMAP_PREFIXES.get(preset, ()))
        best_prefix = max(
            clusters,
            key=lambda pfx: (
                1 if pfx in preferred_prefixes else 0,
                len(clusters[pfx]),
                -_SITEMAP_ITEM_PREFIXES.index(pfx),
            ),
        )
        cluster_entries = clusters[best_prefix]
        epoch_min = datetime.min.replace(tzinfo=UTC)
        dated = sorted(
            (e for e in cluster_entries if e.lastmod is not None),
            key=lambda e: (e.lastmod if e.lastmod is not None else epoch_min, e.loc),
            reverse=True,
        )
        undated = [e for e in cluster_entries if e.lastmod is None]
        ordered_candidates = [*dated, *undated]

        sampled_docs: list[RawDocument] = []
        attempted = 0
        for entry in ordered_candidates:
            if len(sampled_docs) >= _MAX_SITEMAP_SAMPLE_ITEMS or attempted >= 6:
                break
            if self._cancel_token is not None and self._cancel_token.is_cancelled:
                return None, tuple(notes)
            valid_item = self._validate_sitemap_candidate_url(
                entry.loc, doc_origin=doc_origin, notes=notes, label="sitemap item"
            )
            if valid_item is None:
                continue
            attempted += 1
            try:
                item_doc = self._fetcher.fetch(valid_item)
            except JobCancelledError:
                raise
            except (PolicyBlockedError, NeedsPaidApiError, FetchError, BrowserUnavailableError):
                continue
            if item_doc.not_modified or not item_doc.body.strip():
                continue
            sampled_docs.append(item_doc.model_copy(update={"crawl_stage": "detail"}))

        if not sampled_docs:
            return None, tuple(notes)

        url_pattern = rf"{re.escape(best_prefix)}[^/?#]+"
        sitemap_spec = SitemapSpec(
            sitemap_url=effective_sitemap_url,
            url_pattern=url_pattern,
            max_urls=20,
            same_origin_only=True,
            skip_known_urls=True,
            use_lastmod_checkpoint=True,
        )

        # Strategy A: Tier 0 embedded state (JSON-LD / hydration state)
        embedded_match = discover_embedded_state_with_schema(
            sampled_docs[0].body,
            source_id=source_id,
            base_url=sampled_docs[0].url,
            preset=preset,
            fields=fields,
        )
        if embedded_match is not None:
            emb_spec, _, _, emb_preset, emb_fields = embedded_match
            sitemap_emb_spec = emb_spec.model_copy(
                update={
                    "detail_page": None,
                    "load_more": None,
                    "sitemap": sitemap_spec,
                }
            )
            emb_preview = self._evaluate_sitemap_candidate(
                sampled_docs=sampled_docs,
                base_url=doc.url,
                source_id=source_id,
                keywords=keywords,
                candidate_spec=sitemap_emb_spec,
                preset=emb_preset,
                fields=emb_fields,
                notes=notes,
                max_sample_items=max_sample_items,
            )
            if emb_preview is not None:
                return emb_preview, ()

        # Strategy B: Deterministic detail-page structured metadata extraction
        meta_match = _synthesize_detail_metadata_spec(
            sample_detail_doc=sampled_docs[0],
            link_selector=None,
            source_id=source_id,
            preset=preset,
            fields=fields,
            sitemap=sitemap_spec,
        )
        if meta_match is not None:
            meta_spec, _ = meta_match
            meta_preview = self._evaluate_sitemap_candidate(
                sampled_docs=sampled_docs,
                base_url=doc.url,
                source_id=source_id,
                keywords=keywords,
                candidate_spec=meta_spec,
                preset=preset,
                fields=fields,
                notes=notes,
                max_sample_items=max_sample_items,
            )
            if meta_preview is not None:
                return meta_preview, ()

        return None, tuple(notes)

    def _load_playbook(self, url: str) -> SitePlaybook | None:
        if self._memory_store is None:
            return None
        domain = normalize_domain_key(url)
        if domain is None:
            return None
        try:
            return self._memory_store.load(domain)
        except Exception as exc:
            _LOGGER.warning("Failed to load site memory for %s: %s", domain, exc)
            return None

    def _load_playbook_text(self, url: str) -> str | None:
        playbook = self._load_playbook(url)
        return format_playbook_for_llm(playbook) if playbook is not None else None

    def _record_js_fact(self, url: str, *, last_status: str | None) -> None:
        if self._memory_store is None:
            return
        domain = normalize_domain_key(url)
        if domain is None:
            return
        try:
            self._memory_store.record_facts(domain, requires_js=True, last_status=last_status)
        except Exception as exc:
            _LOGGER.warning("Failed to record js_shell site memory for %s: %s", domain, exc)
