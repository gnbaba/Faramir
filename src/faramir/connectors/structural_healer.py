from __future__ import annotations

import json
import re
from collections import defaultdict
from collections.abc import Mapping, Sequence
from typing import Any
from urllib.parse import urljoin, urlsplit

from parsel import Selector

from faramir.connectors.json_api.xhr_discovery import (
    XhrCandidate,
    _find_object_arrays,
    _score_candidate_array,
    _to_snake_name,
    draft_json_api_selector,
    serialize_json_api_selector_yaml,
)
from faramir.connectors.static_html.detail_crawler import strip_fragment
from faramir.connectors.static_html.detail_link_heuristics import find_candidate_detail_urls
from faramir.connectors.static_html.embedded_state import discover_embedded_state_candidate
from faramir.connectors.static_html.parser import extract_detail_urls
from faramir.domain.enums import ConnectorTier, ConnectorType, ParserEngine
from faramir.domain.field_coercion import (
    CURRENCY_PRICE_RE,
    coerce_extracted_field,
    parse_datetime_utc,
)
from faramir.domain.healing import QuarantinedBatch, StructuralCandidate
from faramir.domain.models import (
    CapturedJsonResponse,
    RawDocument,
    SourceConfig,
    validate_http_url,
)
from faramir.domain.schemas import (
    ExtractionFieldSpec,
    ExtractionFieldType,
    ExtractionPreset,
    ExtractionSchema,
    resolve_core_field,
    resolve_extraction_schema,
)
from faramir.domain.selector_hygiene import assess_selector_hygiene
from faramir.domain.selectors import DetailPageSpec, FieldSelector, SelectorConfig

_VERSION_HASH_SUFFIX_RE = re.compile(r"\+[0-9a-fA-F]{8}$")
_SAFE_CSS_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_-]*$")
_SAFE_JSON_KEY_RE = re.compile(r"^[A-Za-z0-9_-]+$")
_CURRENCY_RE = CURRENCY_PRICE_RE
_FREE_PRICE_RE = re.compile(
    r"^(?:free(?:\s+to\s+play)?|free\s+download|gratis)$", re.IGNORECASE
)
_WHITESPACE_RE = re.compile(r"\s+")
_SAFE_ATTR_VAL_RE = re.compile(r"^[A-Za-z0-9_.:/-]{2,80}$")

_CHROME_TAGS = frozenset(
    {
        "nav",
        "header",
        "footer",
        "aside",
        "form",
        "script",
        "style",
        "noscript",
        "svg",
        "template",
        "iframe",
    }
)
_BANNER_CHROME_TOKENS: tuple[str, ...] = (
    "announcement",
    "topbar",
    "promo-bar",
    "megamenu",
    "cookie",
    "drawer",
    "cart",
)
_DETAIL_CHROME_ROLES = frozenset({"navigation", "banner", "contentinfo", "dialog", "alertdialog"})
_HIDDEN_ACCESSIBILITY_CLASSES = frozenset(
    {
        "d-none",
        "sr-only",
        "visually-hidden",
        "screen-reader-text",
        "a-offscreen",
        "visuallyhidden",
        "u-sr-only",
    }
)
_GROUP_VALUE_ATTRS: tuple[str, ...] = ("data-component-type", "data-testid", "itemtype")
_GROUP_PRESENCE_ATTRS: tuple[str, ...] = (
    "data-product-id",
    "data-asin",
    "data-item-id",
    "data-job-id",
)
_GROUP_ALLOWED_ROLES = frozenset({"listitem", "row", "article"})
_SEMANTIC_ATTR_MARKERS: tuple[str, ...] = (
    "[data-component-type",
    "[data-asin",
    "[data-product-id",
    "[data-item-id",
    "[data-job-id",
    "[data-testid",
    "[itemtype",
    '[role="listitem"',
)
_FILTER_NAV_TOKENS: tuple[str, ...] = (
    "filter",
    "facet",
    "navigation",
    "nav_",
    "nav-",
    "sidebar",
    "breadcrumb",
    "menu",
    "checkbox",
    "refinement",
)
_SKIP_FILTER_SUBTREE_TOKENS: tuple[str, ...] = (
    "s-refinements",
    "tab_filter_control",
    "additional_search_options",
    "facet-sidebar",
)
_ATS_VENDOR_NAMES = frozenset(
    {
        "greenhouse",
        "lever",
        "ashby",
        "workday",
        "smartrecruiters",
        "breezy",
        "recruitee",
        "workable",
        "jobvite",
        "icims",
        "bamboohr",
        "taleo",
        "we work remotely",
        "weworkremotely",
        "indeed",
        "linkedin",
        "glassdoor",
        "jobs",
        "careers",
        "openings",
        "job board",
    }
)
_SINGLE_COMPANY_ATS_HOSTS = frozenset(
    {
        "jobs.lever.co",
        "boards.greenhouse.io",
        "job-boards.greenhouse.io",
        "boards.eu.greenhouse.io",
        "jobs.ashbyhq.com",
        "apply.workable.com",
        "jobs.smartrecruiters.com",
        "careers.smartrecruiters.com",
        "breezy.hr",
        "recruitee.com",
        "jobs.jobvite.com",
    }
)
_SINGLE_COMPANY_ATS_SUFFIXES: tuple[str, ...] = (".breezy.hr", ".recruitee.com")
_TITLE_AT_COMPANY_PATTERN = (
    r"(?i)(?:Jobs|Careers|Openings|Roles|Positions)\s+(?:at|@)\s+"
    r"([^|\-–—]+?)(?:\s*[|\-–—]|\s*$)"
)
_TITLE_PREFIX_COMPANY_PATTERN = (
    r"(?i)^\s*([^|\-–—]{2,60}?)\s*(?:[|\-–—:]\s*)?(?:Jobs|Careers|Openings)\b"
)
_TITLE_BARE_ATS_COMPANY_PATTERN = (
    r"(?i)^\s*(.+?)(?:\s+[|\-–—]\s*(?:Lever|Greenhouse|Ashby|Workable|"
    r"SmartRecruiters|Breezy|Recruitee|Jobvite|Jobs|Careers|Openings|"
    r"Roles|Positions)\b.*|\s*$)"
)
_EXPLICIT_PRICE_SELECTORS: tuple[str, ...] = (
    "css:.a-price .a-offscreen::text",
    "css:.discount_final_price::text",
    "css:.search_price::text",
    'css:[itemprop="price"]::attr(content)',
    'css:[itemprop="price"]::text',
    "css:.a-price .a-price-whole::text",
    "css:.a-price-whole::text",
    "css:.a-price::text",
)
_CSS_MODULE_HASH_SUBTOKEN_RE = re.compile(r"_-([A-Za-z0-9]{4,})(?:_|$)")
_CSS_MODULE_TRAILING_NUM_RE = re.compile(r"^_([A-Za-z][A-Za-z0-9-]{2,})_([A-Za-z0-9]{4,})_(\d+)$")
_CSS_MODULE_DOUBLE_UNDER_RE = re.compile(r"^([A-Za-z][A-Za-z0-9_-]{3,})__([A-Za-z0-9_-]{5,})$")
_CSS_MODULE_TRAILING_WORD_RE = re.compile(r"_([a-z]{3,20})$")
_UTILITY_CLASS_RE = re.compile(
    r"^(?:col|sg-col|row|g|gx|gy|gap|p|pt|pb|pl|pr|px|py|m|mt|mb|ml|mr|mx|my|d|w|h|min-w|max-w|"
    r"flex|grid|items|justify|self|text|font|leading|tracking|bg|border|rounded|shadow|"
    r"overflow|position|relative|absolute|fixed|sticky|z|opacity|cursor|sr-only|"
    r"lh|color-fg|color-bg|f\d|float)(?:-|$)",
    re.IGNORECASE,
)
_CHROME_ROLES = frozenset({"navigation", "banner", "contentinfo"})
_CONTAINER_TAGS = frozenset({"article", "li", "tr", "div", "section"})
_HEADING_TAGS = ("h1", "h2", "h3", "h4", "h5", "h6")
_ID_ATTR_CANDIDATES = (
    "data-id",
    "data-item-id",
    "data-product-id",
    "data-asin",
    "data-ds-appid",
    "data-job-id",
    "data-sku",
    "id",
)
_FIELD_CLASS_HINTS: dict[str, tuple[str, ...]] = {
    "title": ("title", "headline", "name", "heading", "subject"),
    "body": ("body", "desc", "description", "summary", "excerpt", "content", "snippet", "text"),
    "author_handle": ("author", "user", "username", "byline", "handle", "seller", "creator"),
    "published_at": ("date", "time", "posted", "published", "timestamp", "created"),
    "rating": ("rating", "stars", "score", "review"),
    "price": ("price", "cost", "amount", "currency", "discount"),
    "company": ("company", "employer", "org", "organization", "firm", "brand"),
    "location": ("location", "city", "place", "region", "remote", "country"),
    "salary": ("salary", "comp", "compensation", "pay", "wage"),
    "availability": ("avail", "stock", "status", "inventory"),
    "sku": ("sku", "code", "model"),
    "category": ("category", "cat", "section", "department", "tag"),
    "summary": ("summary", "excerpt", "dek", "subtitle", "lead", "description"),
}
_GENERIC_CLASS_TOKENS = frozenset(
    {
        "row",
        "col",
        "column",
        "container",
        "wrapper",
        "wrap",
        "inner",
        "outer",
        "content",
        "flex",
        "grid",
        "block",
        "inline",
        "hidden",
        "active",
        "selected",
        "first",
        "last",
        "odd",
        "even",
        "clearfix",
    }
)
_MAX_DOM_NODES_WALKED = 20_000
_MAX_CANDIDATES_PER_STRATEGY = 3
_PRESCAN_SEMANTIC_XPATH = (
    ".//*[@data-component-type or @data-testid or @data-product-id "
    "or @data-asin or @data-ds-appid or @data-item-id or @data-job-id "
    "or @itemtype or @role='listitem']"
)


def _bump_version(raw_version: str) -> str:
    base = _VERSION_HASH_SUFFIX_RE.sub("", raw_version.strip()) or "1.0.0"
    parts = base.split(".")
    if parts and parts[-1].isdigit():
        parts[-1] = str(int(parts[-1]) + 1)
        return ".".join(parts)
    return f"{base}.1"


def _collapse_ws(text: str) -> str:
    return _WHITESPACE_RE.sub(" ", text).strip()


def _has_hash_entropy(token: str) -> bool:
    has_digit = any(ch.isdigit() for ch in token)
    has_mixed_case = any(ch.islower() for ch in token) and any(ch.isupper() for ch in token)
    return has_digit or has_mixed_case


def _extract_stable_module_token(tok: str) -> str | None:
    """Return a clean semantic prefix when tok is a hashed React/CSS-module class name."""
    match_sub = _CSS_MODULE_HASH_SUBTOKEN_RE.search(tok)
    if match_sub is not None and _has_hash_entropy(match_sub.group(1)):
        prefix = tok[: match_sub.start()].strip("_-")
        if (
            len(prefix) >= 4
            and _SAFE_CSS_IDENT_RE.fullmatch(prefix)
            and prefix.lower() not in _GENERIC_CLASS_TOKENS
        ):
            return prefix

    match_num = _CSS_MODULE_TRAILING_NUM_RE.fullmatch(tok)
    if match_num is not None and _has_hash_entropy(match_num.group(2)):
        prefix = match_num.group(1).strip("_-")
        if (
            len(prefix) >= 4
            and _SAFE_CSS_IDENT_RE.fullmatch(prefix)
            and prefix.lower() not in _GENERIC_CLASS_TOKENS
        ):
            return prefix

    match_dbl = _CSS_MODULE_DOUBLE_UNDER_RE.fullmatch(tok)
    if match_dbl is not None and _has_hash_entropy(match_dbl.group(2)):
        prefix = match_dbl.group(1).strip("_-")
        if (
            len(prefix) >= 4
            and _SAFE_CSS_IDENT_RE.fullmatch(prefix)
            and prefix.lower() not in _GENERIC_CLASS_TOKENS
        ):
            return prefix

    return None


def _is_hashed_css_module_class(tok: str) -> bool:
    return (
        assess_selector_hygiene(f"css:.{tok}", role="item").is_fragile
        or _extract_stable_module_token(tok) is not None
    )


def _clean_semantic_classes(raw_class: str | None) -> tuple[str, ...]:
    if not raw_class:
        return ()
    cleaned: list[str] = []
    for tok in raw_class.split():
        if not _SAFE_CSS_IDENT_RE.fullmatch(tok):
            continue
        if _is_hashed_css_module_class(tok):
            continue
        cleaned.append(tok)
    return tuple(dict.fromkeys(cleaned))


def _preferred_class(classes: Sequence[str]) -> str | None:
    if not classes:
        return None
    non_generic = [
        c
        for c in classes
        if c.lower() not in _GENERIC_CLASS_TOKENS and _UTILITY_CLASS_RE.match(c) is None
    ]
    if non_generic:
        return non_generic[0]
    fallback = [c for c in classes if c.lower() not in _GENERIC_CLASS_TOKENS]
    pool = fallback or list(classes)
    return pool[0]


def _serialize_field_map(
    lines: list[str],
    header: str,
    mapping: Mapping[str, FieldSelector],
) -> None:
    if not mapping:
        return
    lines.append(f"{header}:")
    for field_name, field_sel in mapping.items():
        lines.append(f"  {field_name}:")
        lines.append("    expr:")
        for expr in field_sel.expr:
            lines.append(f"      - {json.dumps(expr)}")
        if field_sel.attr is not None:
            lines.append(f"    attr: {json.dumps(field_sel.attr)}")
        if field_sel.transform is not None:
            lines.append(f"    transform: {field_sel.transform}")
        if field_sel.pattern is not None:
            lines.append(f"    pattern: {json.dumps(field_sel.pattern)}")
        if field_sel.join_with != "\n":
            lines.append(f"    join_with: {json.dumps(field_sel.join_with)}")
        if field_sel.required:
            lines.append("    required: true")


def serialize_selector_yaml(spec: SelectorConfig) -> str:
    """Serialize any SelectorConfig to canonical YAML using only Python stdlib."""
    lines: list[str] = [
        f"version: {json.dumps(spec.version)}",
        f"connector_type: {spec.connector_type.value}",
        f"engine: {spec.engine.value}",
        f"item_selector: {json.dumps(spec.item_selector)}",
        f"tier: {int(spec.tier)}",
    ]
    if spec.embedded_state is not None:
        es = spec.embedded_state
        lines.append("embedded_state:")
        lines.append(f"  kind: {es.kind.value}")
        if es.script_id is not None:
            lines.append(f"  script_id: {json.dumps(es.script_id)}")
        if es.window_var is not None:
            lines.append(f"  window_var: {json.dumps(es.window_var)}")
        if es.schema_types:
            lines.append("  schema_types:")
            for st in es.schema_types:
                lines.append(f"    - {json.dumps(st)}")

    lines.extend(
        [
            "pagination:",
            f"  mode: {spec.pagination.mode.value}",
            f"  max_pages: {spec.pagination.max_pages}",
        ]
    )
    if spec.pagination.param_name is not None:
        lines.append(f"  param_name: {json.dumps(spec.pagination.param_name)}")
    if spec.pagination.next_selector is not None:
        lines.append(f"  next_selector: {json.dumps(spec.pagination.next_selector)}")

    if spec.detail_page is not None:
        dp = spec.detail_page
        lines.extend(
            [
                "detail_page:",
                f"  link_selector: {json.dumps(dp.link_selector)}",
                f"  max_detail_pages: {dp.max_detail_pages}",
                f"  same_origin_only: {'true' if dp.same_origin_only else 'false'}",
                f"  skip_known_urls: {'true' if dp.skip_known_urls else 'false'}",
            ]
        )
        if dp.url_pattern is not None:
            lines.append(f"  url_pattern: {json.dumps(dp.url_pattern)}")

    if spec.sitemap is not None:
        sm = spec.sitemap
        lines.extend(
            [
                "sitemap:",
                f"  max_urls: {sm.max_urls}",
                f"  max_index_depth: {sm.max_index_depth}",
                f"  max_child_sitemaps: {sm.max_child_sitemaps}",
                f"  same_origin_only: {'true' if sm.same_origin_only else 'false'}",
                f"  skip_known_urls: {'true' if sm.skip_known_urls else 'false'}",
                f"  use_lastmod_checkpoint: {'true' if sm.use_lastmod_checkpoint else 'false'}",
            ]
        )
        if sm.sitemap_url is not None:
            lines.append(f"  sitemap_url: {json.dumps(sm.sitemap_url)}")
        if sm.url_pattern is not None:
            lines.append(f"  url_pattern: {json.dumps(sm.url_pattern)}")

    if spec.load_more is not None:
        lm = spec.load_more
        lines.extend(
            [
                "load_more:",
                f"  mode: {lm.mode}",
                f"  max_steps: {lm.max_steps}",
                f"  wait_ms: {lm.wait_ms}",
            ]
        )
        if lm.button_selector is not None:
            lines.append(f"  button_selector: {json.dumps(lm.button_selector)}")

    _serialize_field_map(lines, "fields", spec.fields)
    _serialize_field_map(lines, "extra_fields", spec.extra_fields)
    return "\n".join(lines) + "\n"


def _anchor_url_prefixes(anchor_urls: Sequence[str]) -> set[tuple[str, str]]:
    prefixes: set[tuple[str, str]] = set()
    for url in anchor_urls:
        try:
            parsed = urlsplit(url)
        except ValueError:
            continue
        host = (parsed.hostname or "").lower()
        segs = [s for s in parsed.path.split("/") if s]
        if host and len(segs) >= 2:
            prefixes.add((host, f"/{segs[0]}/"))
        elif host and segs:
            prefixes.add((host, "/"))
    return prefixes


def _normalized_tokens(text: str) -> set[str]:
    return {tok for tok in re.findall(r"[a-z0-9]{3,}", text.lower())}


def _anchor_title_overlap(values: Sequence[str], anchor_titles: Sequence[str]) -> float:
    if not values or not anchor_titles:
        return 0.0
    anchor_norm = [_collapse_ws(t).lower() for t in anchor_titles if t.strip()]
    anchor_token_sets = [_normalized_tokens(t) for t in anchor_norm]
    hits = 0
    for val in values:
        v_norm = _collapse_ws(val).lower()
        if not v_norm:
            continue
        if v_norm in anchor_norm:
            hits += 1
            continue
        v_tokens = _normalized_tokens(v_norm)
        if not v_tokens:
            continue
        if any(
            a_toks and (len(v_tokens & a_toks) / max(len(v_tokens), len(a_toks))) >= 0.5
            for a_toks in anchor_token_sets
        ):
            hits += 1
    return hits / len(values)


def _anchor_url_overlap(
    urls: Sequence[str],
    anchor_urls: Sequence[str],
    anchor_prefixes: set[tuple[str, str]],
) -> float:
    if not urls or not anchor_urls:
        return 0.0
    exact_set = {strip_fragment(u) for u in anchor_urls if u}
    hits = 0
    for url in urls:
        clean = strip_fragment(url)
        if clean in exact_set:
            hits += 1
            continue
        try:
            parsed = urlsplit(clean)
        except ValueError:
            continue
        host = (parsed.hostname or "").lower()
        segs = [s for s in parsed.path.split("/") if s]
        prefix = f"/{segs[0]}/" if len(segs) >= 2 else "/"
        if (host, prefix) in anchor_prefixes:
            hits += 1
    return hits / len(urls)


def _synthesize_json_api(
    *,
    batch: QuarantinedBatch,
    source: SourceConfig,
    current_spec: SelectorConfig,
    doc_url: str,
    anchor_titles: Sequence[str],
    anchor_urls: Sequence[str],
) -> list[StructuralCandidate]:
    if not batch.raw_payload:
        return []
    try:
        payload: Any = json.loads(batch.raw_payload)
    except json.JSONDecodeError:
        return []
    if not isinstance(payload, (dict, list)):
        return []

    arrays = _find_object_arrays(payload)
    if not arrays:
        return []

    anchor_prefixes = _anchor_url_prefixes(anchor_urls)

    def _rank_key(pair: tuple[str, tuple[dict[str, Any], ...]]) -> tuple[float, str]:
        item_sel, items = pair
        base_score = _score_candidate_array(
            response_url=doc_url,
            page_url=doc_url,
            items=items,
        )
        # Boost arrays whose string values overlap prior healthy anchor titles/URLs
        sample_strs: list[str] = []
        sample_urls: list[str] = []
        for item in items[:15]:
            for v in item.values():
                if isinstance(v, str) and v.strip():
                    if v.strip().startswith(("http://", "https://", "/")):
                        sample_urls.append(urljoin(doc_url, v.strip()))
                    else:
                        sample_strs.append(v.strip())
        boost = 25.0 * _anchor_title_overlap(sample_strs, anchor_titles)
        boost += 20.0 * _anchor_url_overlap(sample_urls, anchor_urls, anchor_prefixes)
        return (-(base_score + boost), item_sel)

    ranked = sorted(arrays, key=_rank_key)
    schema = resolve_extraction_schema(source)
    bumped = _bump_version(current_spec.version)
    out: list[StructuralCandidate] = []

    for item_selector, dict_items in ranked[:_MAX_CANDIDATES_PER_STRATEGY]:
        synthetic_resp = CapturedJsonResponse(
            url=doc_url,
            status_code=200,
            content_type=batch.content_type or "application/json",
            body="{}",
        )
        xhr_cand = XhrCandidate(
            url=doc_url,
            item_selector=item_selector,
            items=dict_items,
            score=0.0,
            source_response=synthetic_resp,
        )
        drafted, _, _ = draft_json_api_selector(xhr_cand, source_url=doc_url)
        extra_fields = dict(drafted.extra_fields)

        # Ensure any schema-required or previously tracked extra_fields are mapped if present
        key_map: dict[str, str] = {}
        for item in dict_items[:20]:
            for orig_k in item:
                if isinstance(orig_k, str) and _SAFE_JSON_KEY_RE.match(orig_k):
                    snake = _to_snake_name(orig_k)
                    if snake and snake not in key_map:
                        key_map[snake] = orig_k

        wanted_extras = {
            *(f.name for f in schema.fields if resolve_core_field(f.name) is None),
            *current_spec.extra_fields.keys(),
        }
        for extra_name in sorted(wanted_extras):
            if extra_name in extra_fields:
                continue
            mapped_key = key_map.get(extra_name)
            if mapped_key is not None:
                extra_fields[extra_name] = FieldSelector(expr=(f"json:$.{mapped_key}",))

        spec = SelectorConfig(
            version=bumped,
            connector_type=current_spec.connector_type,
            tier=current_spec.tier,
            engine=current_spec.engine,
            item_selector=drafted.item_selector,
            fields=dict(drafted.fields),
            extra_fields=extra_fields,
            pagination=current_spec.pagination,
        )
        out.append(
            StructuralCandidate(
                spec_yaml=serialize_json_api_selector_yaml(spec),
                strategy="json_api_rediscovery",
                notes=(f"inferred item_selector={spec.item_selector}",),
            )
        )
    return out


def _synthesize_embedded_state(
    *,
    batch: QuarantinedBatch,
    source: SourceConfig,
    current_spec: SelectorConfig,
    doc_url: str,
) -> list[StructuralCandidate]:
    if not batch.raw_payload:
        return []
    found = discover_embedded_state_candidate(
        batch.raw_payload,
        source_id=source.source_id,
        base_url=doc_url,
        preset=source.preset,
        fields=source.fields,
    )
    if found is None:
        return []
    discovered_spec, _, kind_label = found
    try:
        spec = SelectorConfig.model_validate(
            {
                **discovered_spec.model_dump(mode="python"),
                "version": _bump_version(current_spec.version),
                "tier": current_spec.tier,
                "pagination": current_spec.pagination,
                "detail_page": current_spec.detail_page,
                "sitemap": current_spec.sitemap,
                "load_more": current_spec.load_more,
            }
        )
    except Exception:
        return []
    return [
        StructuralCandidate(
            spec_yaml=serialize_selector_yaml(spec),
            strategy=f"embedded_state:{kind_label}",
            notes=(f"promoted to Tier 0 embedded_state ({kind_label})",),
        )
    ]


def _is_in_chrome(node: Selector) -> bool:
    el = node.root
    depth = 0
    while el is not None and depth < 64:
        depth += 1
        tag = str(getattr(el, "tag", "")).lower()
        attrib = getattr(el, "attrib", {})
        role = str(attrib.get("role") or "").strip().lower()
        if tag in _CHROME_TAGS or role in _CHROME_ROLES:
            return True
        getparent = getattr(el, "getparent", None)
        el = getparent() if callable(getparent) else None
    return False


def _is_in_detail_link_chrome(node: Selector) -> bool:
    el = node.root
    depth = 0
    in_main = False
    while el is not None and depth < 64:
        depth += 1
        tag = str(getattr(el, "tag", "")).lower()
        attrib = getattr(el, "attrib", {})
        role = str(attrib.get("role") or "").strip().lower()
        if tag in _CHROME_TAGS or role in _DETAIL_CHROME_ROLES:
            return True
        if tag in {"main", "article"} or role == "main":
            in_main = True
        elif not in_main and tag not in {"body", "html"}:
            marker_blob = f"{attrib.get('class') or ''} {attrib.get('id') or ''}".lower()
            if any(tok in marker_blob for tok in _BANNER_CHROME_TOKENS):
                return True
        getparent = getattr(el, "getparent", None)
        el = getparent() if callable(getparent) else None
    return False


def _derive_link_selectors_for_anchor(link: Selector) -> list[str]:
    selectors: list[str] = []
    a_classes = _clean_semantic_classes(link.attrib.get("class"))
    best_a_cls = _preferred_class(a_classes)
    if best_a_cls is not None:
        selectors.append(f"css:a.{best_a_cls}::attr(href)")

    el = link.root
    getparent = getattr(el, "getparent", None)
    parent = getparent() if callable(getparent) else None
    ancestors: list[tuple[str, tuple[str, ...]]] = []
    depth = 0
    while parent is not None and depth < 4:
        depth += 1
        tag = str(getattr(parent, "tag", "")).lower()
        if tag in {"html", "body", ""}:
            break
        attrib = getattr(parent, "attrib", {})
        classes = _clean_semantic_classes(str(attrib.get("class") or ""))
        ancestors.append((tag, classes))
        nxt = getattr(parent, "getparent", None)
        parent = nxt() if callable(nxt) else None

    for idx, (tag, classes) in enumerate(ancestors):
        cls = _preferred_class(classes)
        if cls is not None:
            if best_a_cls is not None:
                selectors.append(f"css:{tag}.{cls} a.{best_a_cls}::attr(href)")
            if idx == 1 and ancestors[0][0] in _HEADING_TAGS:
                selectors.append(f"css:{tag}.{cls} {ancestors[0][0]} a::attr(href)")
            selectors.append(f"css:{tag}.{cls} a::attr(href)")
        elif tag in {"article", "li", "tr", "h1", "h2", "h3", "h4", "main"}:
            if best_a_cls is not None:
                selectors.append(f"css:{tag} a.{best_a_cls}::attr(href)")
            else:
                selectors.append(f"css:{tag} a::attr(href)")
    return selectors


def synthesize_detail_link_selectors(
    listing_doc: RawDocument,
    *,
    anchor_urls: Sequence[str] = (),
    detail_page_template: DetailPageSpec | None = None,
    seed_link_selectors: Sequence[str] = (),
    max_candidates: int = _MAX_CANDIDATES_PER_STRATEGY,
) -> list[tuple[str, tuple[str, ...]]]:
    """Synthesize ranked non-fragile detail_page.link_selector candidates for a listing doc."""
    if not listing_doc.body.strip():
        return []
    heuristic_urls = find_candidate_detail_urls(listing_doc, max_candidates=25)
    if not heuristic_urls:
        return []
    target_set = set(heuristic_urls)

    try:
        root = Selector(text=listing_doc.body)
    except Exception:
        return []

    selector_hits: dict[str, int] = defaultdict(int)
    seed_set: set[str] = set()
    for raw_seed in seed_link_selectors:
        cleaned_seed = raw_seed.strip()
        if (
            cleaned_seed
            and cleaned_seed.startswith(("css:", "xpath:"))
            and not assess_selector_hygiene(cleaned_seed, role="detail_link").is_fragile
        ):
            seed_set.add(cleaned_seed)
            selector_hits[cleaned_seed] = max(selector_hits[cleaned_seed], len(heuristic_urls))

    for link in root.css("a[href]")[:1_500]:
        if _is_in_detail_link_chrome(link):
            continue
        href = (link.attrib.get("href") or "").strip()
        if not href:
            continue
        resolved = strip_fragment(urljoin(listing_doc.url, href))
        if resolved not in target_set:
            continue
        for cand_sel in dict.fromkeys(_derive_link_selectors_for_anchor(link)):
            if assess_selector_hygiene(cand_sel, role="detail_link").is_fragile:
                continue
            selector_hits[cand_sel] += 1

    # Synthesize path-prefix anchor selectors (e.g. a[href*="/products/"]) for utility themes
    prefix_counts: dict[str, int] = defaultdict(int)
    for t_url in heuristic_urls:
        segs = [s for s in urlsplit(t_url).path.split("/") if s]
        if len(segs) >= 2:
            parent_seg = segs[-2]
            if _SAFE_ATTR_VAL_RE.fullmatch(parent_seg):
                prefix_counts[f"/{parent_seg}/"] += 1
    for prefix, count in prefix_counts.items():
        if count * 5 >= len(heuristic_urls) * 3:
            for cand_sel in (
                f'css:main a[href*="{prefix}"]::attr(href)',
                f'css:a[href*="{prefix}"]::attr(href)',
            ):
                if not assess_selector_hygiene(cand_sel, role="detail_link").is_fragile:
                    selector_hits[cand_sel] = max(selector_hits[cand_sel], count)

    if not selector_hits:
        return []

    anchor_prefixes = _anchor_url_prefixes(anchor_urls)
    base_dp = detail_page_template or DetailPageSpec(
        link_selector="css:a::attr(href)",
        max_detail_pages=20,
        same_origin_only=True,
        skip_known_urls=True,
    )
    scored: list[tuple[float, str, tuple[str, ...]]] = []

    for cand_sel in sorted(selector_hits, key=lambda s: (-selector_hits[s], len(s))):
        cand_dp = base_dp.model_copy(update={"link_selector": cand_sel})
        probe_spec = SelectorConfig(
            version="1.0.0",
            connector_type=ConnectorType.STATIC_HTML,
            tier=ConnectorTier.STATIC_HTML,
            engine=ParserEngine.PARSEL_HTML,
            item_selector="css:body",
            detail_page=cand_dp,
        )
        extracted = extract_detail_urls(listing_doc, probe_spec)
        if not extracted:
            continue
        extracted_set = set(extracted)
        if len(extracted_set) < 2:
            continue
        overlap = len(extracted_set & target_set)
        if overlap == 0:
            continue
        recall = overlap / len(target_set)
        precision = overlap / len(extracted_set)
        anchor_bonus = 0.25 * _anchor_url_overlap(extracted, anchor_urls, anchor_prefixes)
        seed_bonus = 1.0 if cand_sel in seed_set else 0.0
        simplicity = max(0.0, 0.1 - len(cand_sel) * 0.001)
        score = recall * 2.0 + precision * 2.5 + anchor_bonus + seed_bonus + simplicity
        scored.append((score, cand_sel, extracted))

    scored.sort(key=lambda row: (-row[0], len(row[1]), row[1]))
    return [(sel, urls) for _, sel, urls in scored[:max_candidates]]


def _synthesize_detail_link_repair(
    *,
    batch: QuarantinedBatch,
    current_spec: SelectorConfig,
    doc_url: str,
    anchor_urls: Sequence[str],
) -> list[StructuralCandidate]:
    if current_spec.detail_page is None or not batch.raw_payload:
        return []
    doc = RawDocument(
        url=doc_url,
        status_code=200,
        content_type=batch.content_type or "text/html",
        body=batch.raw_payload,
        fetched_at=batch.created_at,
        crawl_stage="listing_no_links",
        rendered_by_browser=batch.rendered_by_browser,
    )
    ranked = synthesize_detail_link_selectors(
        doc,
        anchor_urls=anchor_urls,
        detail_page_template=current_spec.detail_page,
        max_candidates=_MAX_CANDIDATES_PER_STRATEGY,
    )
    if not ranked:
        return []
    bumped = _bump_version(current_spec.version)
    candidates: list[StructuralCandidate] = []
    for cand_sel, extracted in ranked:
        cand_dp = current_spec.detail_page.model_copy(update={"link_selector": cand_sel})
        cand_spec = current_spec.model_copy(
            update={"version": bumped, "detail_page": cand_dp}
        )
        candidates.append(
            StructuralCandidate(
                spec_yaml=serialize_selector_yaml(cand_spec),
                strategy="detail_link_repair",
                notes=(f"repaired detail_page.link_selector={cand_sel} ({len(extracted)} URLs)",),
            )
        )
    return candidates


def _relative_css_for_element(
    node: Selector,
    item_root: Any,
    *,
    role: str = "field",
) -> str | None:
    el = node.root
    tag = str(getattr(el, "tag", "")).lower()
    if not tag or not _SAFE_CSS_IDENT_RE.fullmatch(tag):
        return None
    classes = _clean_semantic_classes(node.attrib.get("class"))
    best_cls = _preferred_class(classes)
    if best_cls is not None:
        cand = f"css:{tag}.{best_cls}"
        if not assess_selector_hygiene(cand, role="field").is_fragile:
            return f"{tag}.{best_cls}"

    # Stable semantic suffix fallback for hashed CSS-module field classes (e.g. ..._-nKmNq_price)
    raw_class = node.attrib.get("class") or ""
    for tok in raw_class.split():
        if _extract_stable_module_token(tok) is None:
            continue
        tail = _CSS_MODULE_TRAILING_WORD_RE.search(tok)
        if tail is not None:
            word = tail.group(1)
            if word not in _GENERIC_CLASS_TOKENS:
                cand_attr = f'{tag}[class*="_{word}"]'
                if not assess_selector_hygiene(f"css:{cand_attr}", role="field").is_fragile:
                    return cand_attr

    # Check immediate parent heading or clean classed parent inside item_root
    getparent = getattr(el, "getparent", None)
    parent = getparent() if callable(getparent) else None
    if parent is not None and parent is not item_root:
        p_tag = str(getattr(parent, "tag", "")).lower()
        p_attrib = getattr(parent, "attrib", {})
        p_cls = _preferred_class(_clean_semantic_classes(str(p_attrib.get("class") or "")))
        if p_cls is not None and _SAFE_CSS_IDENT_RE.fullmatch(p_tag):
            return f"{p_tag}.{p_cls} {tag}"
        if p_tag in _HEADING_TAGS:
            return f"{p_tag} {tag}"
        if p_tag == "a":
            gp_fn = getattr(parent, "getparent", None)
            grandparent = gp_fn() if callable(gp_fn) else None
            if grandparent is not None and grandparent is not item_root:
                gp_tag = str(getattr(grandparent, "tag", "")).lower()
                if gp_tag in _HEADING_TAGS:
                    return f"{gp_tag} a {tag}"

    _ = role
    return tag


def _node_direct_text(node: Selector) -> str:
    return _collapse_ws(" ".join(node.xpath(".//text()").getall()))


def _is_valid_field_selector(expr: str) -> bool:
    return not assess_selector_hygiene(expr, role="field").is_fragile


def _pick_best_link_selector(
    sample_nodes: Sequence[Selector],
    *,
    doc_url: str,
    anchor_urls: Sequence[str],
    anchor_prefixes: set[tuple[str, str]],
) -> tuple[str | None, str | None]:
    """Return (link_css, title_attr_or_text_expr) for the primary content link inside items."""
    candidates: dict[str, list[tuple[str, str, str, bool]]] = defaultdict(list)
    for item in sample_nodes:
        seen_in_item: set[str] = set()
        for link in item.css("a[href]"):
            href = (link.attrib.get("href") or "").strip()
            if not href or href.startswith(("#", "javascript:", "mailto:", "tel:")):
                continue
            rel_css = _relative_css_for_element(link, item.root)
            if rel_css is None or rel_css in seen_in_item:
                continue
            seen_in_item.add(rel_css)
            resolved = urljoin(doc_url, href)
            try:
                validate_http_url(resolved)
            except ValueError:
                continue
            text = _node_direct_text(link)
            direct_only = _collapse_ws(" ".join(link.xpath("./text()").getall()))
            title_attr = _collapse_ws(link.attrib.get("title") or "")
            candidates[rel_css].append((resolved, text, title_attr, bool(direct_only)))

    if not candidates:
        return None, None

    best_css: str | None = None
    best_score = -1.0
    best_title_expr: str | None = None
    sample_len = len(sample_nodes)

    for rel_css, rows in candidates.items():
        href_expr = f"css:{rel_css}::attr(href)"
        if not _is_valid_field_selector(href_expr):
            continue
        coverage = len(rows) / sample_len
        urls = [r[0] for r in rows]
        unique_ratio = len(set(urls)) / max(1, len(urls))
        avg_text = sum(len(r[1]) for r in rows) / len(rows)
        has_heading = any(rel_css.startswith(f"{h} ") for h in _HEADING_TAGS)
        anchor_boost = _anchor_url_overlap(urls, anchor_urls, anchor_prefixes)

        score = (
            coverage * 3.0
            + unique_ratio * 2.0
            + (1.2 if has_heading else 0.0)
            + min(avg_text, 60.0) * 0.02
            + anchor_boost * 3.0
        )
        if score > best_score:
            best_score = score
            best_css = rel_css
            # Prefer ::attr(title) if majority carry a longer descriptive title attribute
            title_attr_hits = sum(1 for _, txt, tattr, _ in rows if len(tattr) > len(txt))
            direct_hits = sum(1 for _, _, _, has_direct in rows if has_direct)
            if title_attr_hits * 2 >= len(rows):
                best_title_expr = f"css:{rel_css}::attr(title)"
            elif direct_hits * 2 >= len(rows):
                best_title_expr = f"css:{rel_css}::text"
            else:
                best_title_expr = f"css:{rel_css} ::text"

    return best_css, best_title_expr


def _is_visually_hidden_within_item(node: Selector, item_root: Any) -> bool:
    el = node.root
    depth = 0
    while el is not None and el is not item_root and depth < 16:
        depth += 1
        attrib = getattr(el, "attrib", {})
        class_tokens = {tok.lower() for tok in str(attrib.get("class") or "").split()}
        if class_tokens & _HIDDEN_ACCESSIBILITY_CLASSES:
            return True
        getparent = getattr(el, "getparent", None)
        el = getparent() if callable(getparent) else None
    return False


def _collect_text_candidates(
    sample_nodes: Sequence[Selector],
) -> dict[str, list[tuple[str, str]]]:
    """Map relative CSS selector -> list of (extracted_text, attr_hint_blob) across sample."""
    by_sel: dict[str, list[tuple[str, str]]] = defaultdict(list)
    for item in sample_nodes:
        seen_in_item: set[str] = set()
        for el in item.css(
            "h1, h2, h3, h4, h5, h6, p, span, div, time, dd, td, a, strong, em, small"
        ):
            if _is_visually_hidden_within_item(el, item.root):
                continue
            direct_text = _collapse_ws(" ".join(el.xpath("./text()").getall()))
            if not direct_text:
                continue
            text = _node_direct_text(el)
            if not text or len(text) > 2000:
                continue
            # Avoid wrapper divs that aggregate all child texts when a leaf child exists
            tag = str(getattr(el.root, "tag", "")).lower()
            if tag == "div" and el.css("p, h1, h2, h3, h4, h5, h6, span, a"):
                continue
            rel_css = _relative_css_for_element(el, item.root)
            if rel_css is None or rel_css in seen_in_item:
                continue
            expr = f"css:{rel_css}::text"
            if not _is_valid_field_selector(expr):
                continue
            seen_in_item.add(rel_css)
            hint_blob = " ".join(
                str(el.attrib.get(k) or "")
                for k in ("class", "id", "itemprop", "data-testid", "data-qa", "rel", "aria-label")
            ).lower()
            by_sel[rel_css].append((text, hint_blob))
    return by_sel


def _hint_score(rel_css: str, hint_blobs: Sequence[str], hints: Sequence[str]) -> float:
    combined = f"{rel_css.lower()} {' '.join(hint_blobs[:3])}"
    return 1.5 if any(h in combined for h in hints) else 0.0


def _pick_title_selector(
    text_cands: Mapping[str, list[tuple[str, str]]],
    *,
    link_title_expr: str | None,
    sample_len: int,
    anchor_titles: Sequence[str],
) -> FieldSelector | None:
    best_expr: str | None = None
    best_score = -1.0

    for rel_css, rows in text_cands.items():
        cov = len(rows) / sample_len
        if cov < 0.5:
            continue
        texts = [r[0] for r in rows]
        if all(_CURRENCY_RE.search(t) and len(t) < 20 for t in texts):
            continue
        avg_len = sum(len(t) for t in texts) / len(texts)
        if avg_len < 3 or avg_len > 220:
            continue
        is_heading = rel_css.split(".", 1)[0].split(" ", 1)[0] in _HEADING_TAGS
        h_bonus = 2.0 if is_heading else 0.0
        cls_bonus = _hint_score(rel_css, [r[1] for r in rows], _FIELD_CLASS_HINTS["title"])
        anchor_bonus = 5.0 * _anchor_title_overlap(texts, anchor_titles)
        score = cov * 2.5 + h_bonus + cls_bonus + anchor_bonus
        if score > best_score:
            best_score = score
            best_expr = f"css:{rel_css}::text"

    exprs: list[str] = []
    if link_title_expr is not None and "::attr(title)" in link_title_expr:
        exprs.append(link_title_expr)
    if best_expr is not None and best_expr not in exprs:
        exprs.append(best_expr)
    if link_title_expr is not None and link_title_expr not in exprs:
        exprs.append(link_title_expr)
    if not exprs:
        return None
    return FieldSelector(expr=tuple(exprs[:2]), transform="strip")


def _pick_body_selector(
    text_cands: Mapping[str, list[tuple[str, str]]],
    *,
    used_css: set[str],
    sample_len: int,
) -> FieldSelector | None:
    best_css: str | None = None
    best_score = -1.0
    for rel_css, rows in text_cands.items():
        if rel_css in used_css:
            continue
        cov = len(rows) / sample_len
        if cov < 0.5:
            continue
        texts = [r[0] for r in rows]
        if all(_CURRENCY_RE.search(t) and len(t) < 20 for t in texts):
            continue
        if all(parse_datetime_utc(t) is not None and len(t) < 35 for t in texts):
            continue
        avg_len = sum(len(t) for t in texts) / len(texts)
        if avg_len < 8:
            continue
        cls_bonus = _hint_score(rel_css, [r[1] for r in rows], _FIELD_CLASS_HINTS["body"])
        tag_bonus = 1.0 if rel_css == "p" or rel_css.startswith("p.") else 0.0
        score = cov * 2.0 + cls_bonus + tag_bonus + min(avg_len, 240.0) * 0.015
        if score > best_score:
            best_score = score
            best_css = rel_css
    if best_css is None:
        return None
    return FieldSelector(expr=(f"css:{best_css}::text",), transform="strip")


def _pick_date_selector(
    sample_nodes: Sequence[Selector],
    text_cands: Mapping[str, list[tuple[str, str]]],
    *,
    sample_len: int,
) -> FieldSelector | None:
    dt_hits = sum(
        1
        for item in sample_nodes
        if any(
            parse_datetime_utc(val) is not None
            for val in item.css("time::attr(datetime)").getall()
        )
    )
    if dt_hits * 2 >= sample_len:
        return FieldSelector(
            expr=("css:time::attr(datetime)", "css:time::text"),
            transform="parse_iso_or_fuzzy_utc",
        )

    best_css: str | None = None
    best_score = -1.0
    for rel_css, rows in text_cands.items():
        texts = [r[0] for r in rows]
        valid = sum(1 for t in texts if len(t) <= 64 and parse_datetime_utc(t) is not None)
        if valid == 0 or valid / sample_len < 0.5:
            continue
        cls_bonus = _hint_score(rel_css, [r[1] for r in rows], _FIELD_CLASS_HINTS["published_at"])
        score = (valid / sample_len) * 3.0 + cls_bonus
        if score > best_score:
            best_score = score
            best_css = rel_css
    if best_css is None:
        return None
    return FieldSelector(expr=(f"css:{best_css}::text",), transform="parse_iso_or_fuzzy_utc")


def _is_price_token(text: str) -> tuple[bool, bool]:
    """Return (is_valid_price_token, is_numeric_price)."""
    if not text or len(text) > 40:
        return False, False
    if coerce_extracted_field(text, ExtractionFieldType.PRICE) is not None:
        return True, True
    if _FREE_PRICE_RE.fullmatch(text) is not None:
        return True, False
    return False, False


def _pick_price_selector(
    sample_nodes: Sequence[Selector],
    text_cands: Mapping[str, list[tuple[str, str]]],
    *,
    sample_len: int,
) -> FieldSelector | None:
    best_expr: str | None = None
    best_score = -1.0

    # 1. Explicit production price patterns (Amazon .a-price .a-offscreen / split, Steam, microdata)
    for expr in _EXPLICIT_PRICE_SELECTORS:
        if not _is_valid_field_selector(expr):
            continue
        css_query = expr[4:]
        extracted: list[str] = []
        for item in sample_nodes:
            vals = item.css(css_query).getall()
            first = next((_collapse_ws(v) for v in vals if _collapse_ws(v)), None)
            if first is not None:
                extracted.append(first)
        if not extracted:
            continue
        valid = 0
        numeric_hits = 0
        currency_hits = 0
        free_hits = 0
        for txt in extracted:
            is_valid, is_num = _is_price_token(txt)
            if is_valid:
                valid += 1
            if is_num:
                numeric_hits += 1
            elif is_valid:
                free_hits += 1
            if _CURRENCY_RE.search(txt) is not None:
                currency_hits += 1
        has_sufficient_evidence = numeric_hits >= 1 or (valid >= 3 and free_hits > 0)
        if not has_sufficient_evidence or valid / sample_len < 0.5:
            continue
        offscreen_bonus = 0.6 if ".a-offscreen" in expr else 0.0
        score = (
            (valid / sample_len) * 4.0
            + (currency_hits / len(extracted)) * 2.5
            + offscreen_bonus
            + 2.0
        )
        if score > best_score:
            best_score = score
            best_expr = expr

    # 2. General text candidates inside item cards
    for rel_css, rows in text_cands.items():
        texts = [r[0] for r in rows]
        cls_bonus = _hint_score(rel_css, [r[1] for r in rows], _FIELD_CLASS_HINTS["price"])
        has_price_signal = cls_bonus > 0.0
        valid = 0
        numeric_hits = 0
        free_hits = 0
        for txt in texts:
            is_valid, is_num = _is_price_token(txt)
            if is_num:
                valid += 1
                numeric_hits += 1
            elif is_valid and has_price_signal:
                # Only treat "Free" / "Free to Play" as price evidence on price-named nodes
                valid += 1
                free_hits += 1
        currency_hits = sum(1 for t in texts if _CURRENCY_RE.search(t) is not None)
        if has_price_signal:
            has_sufficient_evidence = numeric_hits >= 1 or (valid >= 3 and free_hits > 0)
        else:
            has_sufficient_evidence = currency_hits >= 1 and numeric_hits >= 1
        if not has_sufficient_evidence or valid / sample_len < 0.5:
            continue
        score = (valid / sample_len) * 3.0 + (currency_hits / len(texts)) * 2.5 + cls_bonus
        if score > best_score:
            best_score = score
            best_expr = f"css:{rel_css}::text"

    if best_expr is None:
        return None
    return FieldSelector(expr=(best_expr,), transform="parse_price")


def _is_single_company_ats_url(doc_url: str) -> bool:
    host = (urlsplit(doc_url).hostname or "").lower().rstrip(".")
    if not host:
        return False
    if host in _SINGLE_COMPANY_ATS_HOSTS:
        return True
    return any(host.endswith(suffix) for suffix in _SINGLE_COMPANY_ATS_SUFFIXES)


def _pick_document_company_selector(root: Selector, *, doc_url: str) -> FieldSelector | None:
    """Derive a clean document-level company selector for single-company ATS job boards."""
    og_site = _collapse_ws(
        str(root.xpath('//meta[@property="og:site_name"]/@content').get() or "")
    )
    if 2 <= len(og_site) <= 60 and og_site.lower() not in _ATS_VENDOR_NAMES:
        expr = 'xpath://meta[@property="og:site_name"]/@content'
        if _is_valid_field_selector(expr):
            return FieldSelector(expr=(expr,), transform="strip")

    title_text = _collapse_ws(" ".join(root.xpath("//title/text()").getall()))
    if title_text:
        patterns: list[str] = [_TITLE_AT_COMPANY_PATTERN, _TITLE_PREFIX_COMPANY_PATTERN]
        if _is_single_company_ats_url(doc_url):
            patterns.append(_TITLE_BARE_ATS_COMPANY_PATTERN)
        for pattern in patterns:
            match = re.search(pattern, title_text)
            if match is None:
                continue
            company = _collapse_ws(match.group(1))
            if 2 <= len(company) <= 60 and company.lower() not in _ATS_VENDOR_NAMES:
                expr = "xpath://title/text()"
                if _is_valid_field_selector(expr):
                    return FieldSelector(
                        expr=(expr,),
                        transform="regex_group",
                        pattern=pattern,
                    )
    return None


def _pick_hinted_extra_selector(
    field_name: str,
    field_type: ExtractionFieldType,
    sample_nodes: Sequence[Selector],
    text_cands: Mapping[str, list[tuple[str, str]]],
    *,
    used_css: set[str],
    sample_len: int,
) -> FieldSelector | None:
    if field_type == ExtractionFieldType.PRICE or field_name == "price":
        return _pick_price_selector(sample_nodes, text_cands, sample_len=sample_len)

    if field_name in {"image_url", "image", "thumbnail"}:
        img_hits = sum(1 for item in sample_nodes if item.css("img::attr(src)").get())
        if img_hits * 2 >= sample_len:
            return FieldSelector(
                expr=("css:img::attr(src)",), transform="resolve_relative_url"
            )
        return None

    hints = _FIELD_CLASS_HINTS.get(field_name, (field_name.replace("_", "-"), field_name))
    best_css: str | None = None
    best_score = -1.0
    for rel_css, rows in text_cands.items():
        if rel_css in used_css:
            continue
        cls_bonus = _hint_score(rel_css, [r[1] for r in rows], hints)
        if cls_bonus <= 0.0:
            continue
        texts = [r[0] for r in rows]
        if field_type == ExtractionFieldType.NUMBER:
            valid = sum(
                1
                for t in texts
                if coerce_extracted_field(t, ExtractionFieldType.NUMBER) is not None
            )
            cov = valid / sample_len
        elif field_type == ExtractionFieldType.DATE:
            valid = sum(1 for t in texts if parse_datetime_utc(t) is not None)
            cov = valid / sample_len
        else:
            cov = len(rows) / sample_len
        if cov < 0.5:
            continue
        score = cov * 2.5 + cls_bonus
        if score > best_score:
            best_score = score
            best_css = rel_css
    if best_css is None:
        return None
    return FieldSelector(expr=(f"css:{best_css}::text",), transform="strip")


def _pick_external_id_selector(
    sample_nodes: Sequence[Selector],
    *,
    link_css: str | None,
    use_self_href: bool = False,
) -> FieldSelector | None:
    sample_len = len(sample_nodes)
    for attr_name in _ID_ATTR_CANDIDATES:
        vals = [
            (item.attrib.get(attr_name) or "").strip()
            for item in sample_nodes
            if (item.attrib.get(attr_name) or "").strip()
        ]
        if len(vals) == sample_len and len(set(vals)) >= max(1, sample_len // 2):
            return FieldSelector(expr=(f"xpath:@{attr_name}",), required=True)
    if link_css is not None:
        return FieldSelector(expr=(f"css:{link_css}::attr(href)",), required=True)
    if use_self_href:
        return FieldSelector(expr=("xpath:./@href",), required=True)
    return None


def _has_structured_children(el: Any) -> bool:
    for child in el:
        tag = str(getattr(child, "tag", "")).lower()
        if tag and tag not in _CHROME_TAGS:
            return True
    return False


def _stride_sample(
    nodes: Sequence[Selector],
    *,
    max_items: int = 20,
    head_count: int = 8,
) -> list[Selector]:
    """Sample up to max_items nodes (first head_count + evenly spaced across remainder)."""
    total = len(nodes)
    if total <= max_items:
        return list(nodes)
    sampled = list(nodes[:head_count])
    remaining = max_items - head_count
    tail_len = total - head_count
    if remaining > 0 and tail_len > 0:
        if tail_len <= remaining:
            sampled.extend(nodes[head_count:])
        else:
            step = (tail_len - 1) / max(1, remaining - 1) if remaining > 1 else 0.0
            seen = set(range(head_count))
            for idx_pos in range(remaining):
                idx = head_count + int(round(idx_pos * step))
                if idx < total and idx not in seen:
                    seen.add(idx)
                    sampled.append(nodes[idx])
    return sampled


def _is_semantic_attr_selector(item_selector: str) -> bool:
    lowered = item_selector.lower()
    return any(marker in lowered for marker in _SEMANTIC_ATTR_MARKERS)


def _is_filter_or_nav_container(item_selector: str, sample_nodes: Sequence[Selector]) -> bool:
    if any(tok in item_selector.lower() for tok in _FILTER_NAV_TOKENS):
        return True
    if not sample_nodes:
        return False
    probe = sample_nodes[:8]
    filter_marker_hits = 0
    checkbox_or_short_label_hits = 0
    for node in probe:
        el = node.root
        attrib = getattr(el, "attrib", {})
        parts = [
            str(attrib.get("class") or ""),
            str(attrib.get("id") or ""),
            str(attrib.get("role") or ""),
            str(attrib.get("data-testid") or ""),
        ]
        getparent = getattr(el, "getparent", None)
        parent = getparent() if callable(getparent) else None
        if parent is not None:
            p_attrib = getattr(parent, "attrib", {})
            parts.append(str(p_attrib.get("class") or ""))
            parts.append(str(p_attrib.get("id") or ""))
        blob = " ".join(parts).lower()
        if any(tok in blob for tok in _FILTER_NAV_TOKENS):
            filter_marker_hits += 1
        else:
            first_link = node.css("a[href]")[:1]
            if first_link:
                link_cls = str(first_link[0].attrib.get("class") or "").lower()
                if any(tok in link_cls for tok in _FILTER_NAV_TOKENS):
                    filter_marker_hits += 1

        if node.css('input[type="checkbox"], input[type="radio"]'):
            checkbox_or_short_label_hits += 1
        elif node.css("label") and not node.css("h1, h2, h3, h4"):
            node_words = _node_direct_text(node).split()
            if len(node_words) <= 3:
                checkbox_or_short_label_hits += 1

    half = max(1, len(probe) // 2)
    return filter_marker_hits >= half or checkbox_or_short_label_hits >= half


def _prescan_semantic_containers(
    scope_roots: Sequence[Selector],
    root: Selector,
    register_candidate: Any,
) -> None:
    """Fast C-level XPath pre-scan for high-signal repeating cards regardless of DOM size."""
    value_counts: dict[tuple[str, str, str], int] = defaultdict(int)
    presence_counts: dict[tuple[str, str], int] = defaultdict(int)
    class_counts: dict[tuple[str, str], int] = defaultdict(int)

    for scope_node in scope_roots:
        for node in scope_node.xpath(_PRESCAN_SEMANTIC_XPATH)[:600]:
            if _is_in_chrome(node):
                continue
            tag = str(getattr(node.root, "tag", "")).lower()
            is_anchor_card = tag == "a" and _has_structured_children(node.root)
            if tag not in _CONTAINER_TAGS and not is_anchor_card:
                continue
            attrib = getattr(node.root, "attrib", {})
            role = str(attrib.get("role") or "").strip().lower()
            if role in _CHROME_ROLES:
                continue
            for attr_name in _GROUP_VALUE_ATTRS:
                attr_val = str(attrib.get(attr_name) or "").strip()
                if attr_val and _SAFE_ATTR_VAL_RE.fullmatch(attr_val):
                    value_counts[(tag, attr_name, attr_val)] += 1
            if role == "listitem":
                value_counts[(tag, "role", role)] += 1
            for attr_name in _GROUP_PRESENCE_ATTRS:
                attr_val = str(attrib.get(attr_name) or "").strip()
                if attr_val:
                    presence_counts[(tag, attr_name)] += 1
            best_cls = _preferred_class(_clean_semantic_classes(str(attrib.get("class") or "")))
            if best_cls is not None:
                class_counts[(tag, best_cls)] += 1

    _ = root
    for (c_tag, attr_name, attr_val), count in value_counts.items():
        min_children = 3 if c_tag == "a" else 2
        if count >= min_children:
            register_candidate(
                f'css:{c_tag}[{attr_name}="{attr_val}"]',
                c_tag,
                min_count=min_children,
            )
    for (c_tag, attr_name), count in presence_counts.items():
        min_children = 3 if c_tag == "a" else 2
        if count >= min_children:
            register_candidate(
                f"css:{c_tag}[{attr_name}]",
                c_tag,
                min_count=min_children,
            )
    for (c_tag, best_cls), count in class_counts.items():
        min_children = 3 if c_tag == "a" else 2
        if count >= min_children:
            register_candidate(
                f"css:{c_tag}.{best_cls}",
                c_tag,
                min_count=min_children,
            )


def _discover_repeating_groups(
    root: Selector,
    *,
    allow_single: bool,
    scope_roots: Sequence[Selector] | None = None,
) -> list[tuple[str, list[Selector], str]]:
    """Find non-fragile semantic repeating sibling container groups in HTML."""
    groups_by_selector: dict[str, tuple[list[Selector], str]] = {}
    walked = 0

    def _register_candidate(item_sel: str, c_tag: str, *, min_count: int = 2) -> None:
        if item_sel in groups_by_selector:
            return
        if assess_selector_hygiene(item_sel, role="item").is_fragile:
            return
        try:
            matched = list(root.css(item_sel[4:]))
        except Exception:
            return
        if not (min_count <= len(matched) <= 300):
            return
        if c_tag == "a":
            structured = sum(1 for node in matched[:15] if _has_structured_children(node.root))
            if structured * 2 < min(len(matched), 15):
                return
        groups_by_selector[item_sel] = (matched, c_tag)

    effective_scopes = (
        list(scope_roots)
        if scope_roots is not None
        else (list(root.css("body")[:1]) or [root])
    )
    _prescan_semantic_containers(effective_scopes, root, _register_candidate)

    stack: list[Any] = [node.root for node in reversed(effective_scopes)]

    while stack and walked < _MAX_DOM_NODES_WALKED:
        parent = stack.pop()
        p_tag = str(getattr(parent, "tag", "")).lower()
        p_attrib = getattr(parent, "attrib", {})
        p_role = str(p_attrib.get("role") or "").strip().lower()
        if p_tag in _CHROME_TAGS or p_role in _CHROME_ROLES:
            continue
        p_marker_blob = f"{p_attrib.get('class') or ''} {p_attrib.get('id') or ''}".lower()
        if p_tag not in {"body", "html", "main"} and any(
            tok in p_marker_blob for tok in _SKIP_FILTER_SUBTREE_TOKENS
        ):
            continue
        walked += 1

        buckets: dict[tuple[str, tuple[str, ...]], list[Any]] = defaultdict(list)
        hashed_module_buckets: dict[tuple[str, str], list[Any]] = defaultdict(list)
        attr_value_buckets: dict[tuple[str, str, str], list[Any]] = defaultdict(list)
        attr_presence_buckets: dict[tuple[str, str], list[Any]] = defaultdict(list)

        for child in parent:
            c_tag = str(getattr(child, "tag", "")).lower()
            if not c_tag or c_tag in _CHROME_TAGS:
                continue
            c_attrib = getattr(child, "attrib", {})
            c_role = str(c_attrib.get("role") or "").strip().lower()
            if c_role in _CHROME_ROLES:
                continue
            stack.append(child)
            is_anchor_card = c_tag == "a" and _has_structured_children(child)
            if c_tag not in _CONTAINER_TAGS and not is_anchor_card:
                continue
            raw_cls_str = str(c_attrib.get("class") or "")
            classes = _clean_semantic_classes(raw_cls_str)
            buckets[(c_tag, classes)].append(child)

            if not classes and raw_cls_str:
                seen_prefixes: set[str] = set()
                for tok in raw_cls_str.split():
                    stable = _extract_stable_module_token(tok)
                    if stable is not None and stable not in seen_prefixes:
                        seen_prefixes.add(stable)
                        hashed_module_buckets[(c_tag, stable)].append(child)

            for attr_name in _GROUP_VALUE_ATTRS:
                attr_val = str(c_attrib.get(attr_name) or "").strip()
                if attr_val and _SAFE_ATTR_VAL_RE.fullmatch(attr_val):
                    attr_value_buckets[(c_tag, attr_name, attr_val)].append(child)
            if c_role in _GROUP_ALLOWED_ROLES:
                attr_value_buckets[(c_tag, "role", c_role)].append(child)
            for attr_name in _GROUP_PRESENCE_ATTRS:
                attr_val = str(c_attrib.get(attr_name) or "").strip()
                if attr_val:
                    attr_presence_buckets[(c_tag, attr_name)].append(child)

        p_cls = _preferred_class(_clean_semantic_classes(str(p_attrib.get("class") or "")))
        for (c_tag, classes), children in buckets.items():
            min_children = 3 if c_tag == "a" else 2
            if len(children) < min_children:
                continue
            cand_selectors: list[str] = []
            best_cls = _preferred_class(classes)
            if best_cls is not None:
                cand_selectors.append(f"css:{c_tag}.{best_cls}")
            elif p_cls is not None and _SAFE_CSS_IDENT_RE.fullmatch(p_tag):
                cand_selectors.append(f"css:{p_tag}.{p_cls} > {c_tag}")
            elif c_tag in {"article", "tr"}:
                cand_selectors.append(f"css:{c_tag}")

            for item_sel in cand_selectors:
                _register_candidate(item_sel, c_tag, min_count=min_children)

        for (c_tag, stable_prefix), children in hashed_module_buckets.items():
            min_children = 3 if c_tag == "a" else 2
            if len(children) < min_children:
                continue
            item_sel = f'css:{c_tag}[class*="{stable_prefix}"]'
            if assess_selector_hygiene(item_sel, role="item").is_fragile:
                continue
            try:
                matched = list(root.css(item_sel[4:]))
            except Exception:
                continue
            if min_children <= len(matched) <= max(len(children) * 2, len(children) + 4):
                _register_candidate(item_sel, c_tag, min_count=min_children)

        for (c_tag, attr_name, attr_val), children in attr_value_buckets.items():
            min_children = 3 if c_tag == "a" else 2
            if len(children) >= min_children:
                _register_candidate(
                    f'css:{c_tag}[{attr_name}="{attr_val}"]',
                    c_tag,
                    min_count=min_children,
                )

        for (c_tag, attr_name), children in attr_presence_buckets.items():
            min_children = 3 if c_tag == "a" else 2
            if len(children) >= min_children:
                _register_candidate(
                    f"css:{c_tag}[{attr_name}]",
                    c_tag,
                    min_count=min_children,
                )

    if allow_single and not groups_by_selector:
        for sel in ("css:main", "css:article"):
            matched = list(root.css(sel[4:]))
            if matched:
                groups_by_selector[sel] = (matched[:1], sel[4:])

    return [(sel, nodes, tag) for sel, (nodes, tag) in groups_by_selector.items()]


def _build_dom_candidate(
    *,
    root: Selector,
    item_selector: str,
    item_tag: str,
    nodes: Sequence[Selector],
    source: SourceConfig,
    schema: ExtractionSchema,
    current_spec: SelectorConfig,
    doc_url: str,
    anchor_titles: Sequence[str],
    anchor_urls: Sequence[str],
    anchor_prefixes: set[tuple[str, str]],
    bump_version: bool = True,
) -> tuple[float, SelectorConfig] | None:
    sample_nodes = _stride_sample(nodes, max_items=20, head_count=8)
    sample_len = len(sample_nodes)
    if sample_len == 0:
        return None

    use_self_href = False
    link_css: str | None = None
    link_title_expr: str | None = None
    if item_tag == "a":
        valid_self_hrefs = [
            (item.attrib.get("href") or "").strip()
            for item in sample_nodes
            if (item.attrib.get("href") or "").strip()
            and not (item.attrib.get("href") or "")
            .strip()
            .startswith(("#", "javascript:", "mailto:", "tel:"))
        ]
        if valid_self_hrefs and len(valid_self_hrefs) * 2 >= sample_len:
            use_self_href = True
    if not use_self_href:
        link_css, link_title_expr = _pick_best_link_selector(
            sample_nodes,
            doc_url=doc_url,
            anchor_urls=anchor_urls,
            anchor_prefixes=anchor_prefixes,
        )
    text_cands = _collect_text_candidates(sample_nodes)
    fields: dict[str, FieldSelector] = {}
    extra_fields: dict[str, FieldSelector] = {}
    used_css: set[str] = set()

    if use_self_href:
        fields["canonical_url"] = FieldSelector(
            expr=("xpath:./@href",),
            transform="resolve_relative_url",
            required=True,
        )
    elif link_css is not None:
        fields["canonical_url"] = FieldSelector(
            expr=(f"css:{link_css}::attr(href)",),
            transform="resolve_relative_url",
            required=True,
        )

    title_sel = _pick_title_selector(
        text_cands,
        link_title_expr=link_title_expr,
        sample_len=sample_len,
        anchor_titles=anchor_titles,
    )
    if title_sel is not None:
        fields["title"] = title_sel
        first_title_css = title_sel.expr[0].removeprefix("css:").split("::", 1)[0]
        used_css.add(first_title_css)

    schema_by_name: dict[str, ExtractionFieldSpec] = {f.name: f for f in schema.fields}
    needs_ext_id = (
        source.preset == ExtractionPreset.MENTION or "external_id" in current_spec.fields
    )
    if needs_ext_id:
        ext_sel = _pick_external_id_selector(
            sample_nodes, link_css=link_css, use_self_href=use_self_href
        )
        if ext_sel is not None:
            fields["external_id"] = ext_sel

    date_sel = _pick_date_selector(sample_nodes, text_cands, sample_len=sample_len)
    if date_sel is not None:
        fields["published_at"] = date_sel
        date_css = date_sel.expr[0].removeprefix("css:").split("::", 1)[0]
        used_css.add(date_css)

    # Extract preset and custom extra_fields before body so body never steals hinted fields
    extra_targets: list[tuple[str, ExtractionFieldType]] = []
    seen_extras: set[str] = set()
    for spec in schema.fields:
        if resolve_core_field(spec.name) is None and spec.name not in seen_extras:
            extra_targets.append((spec.name, spec.field_type))
            seen_extras.add(spec.name)
    for existing_extra in current_spec.extra_fields:
        if resolve_core_field(existing_extra) is None and existing_extra not in seen_extras:
            extra_targets.append((existing_extra, ExtractionFieldType.STRING))
            seen_extras.add(existing_extra)

    for extra_name, extra_type in extra_targets:
        sel = _pick_hinted_extra_selector(
            extra_name,
            extra_type,
            sample_nodes,
            text_cands,
            used_css=used_css,
            sample_len=sample_len,
        )
        if sel is not None:
            extra_fields[extra_name] = sel
            used_css.add(sel.expr[0].removeprefix("css:").split("::", 1)[0])
        elif extra_name == "company" and (
            source.preset == ExtractionPreset.JOB
            or (
                extra_name in schema_by_name
                and schema_by_name[extra_name].required
            )
        ):
            doc_company = _pick_document_company_selector(root, doc_url=doc_url)
            if doc_company is not None:
                extra_fields["company"] = doc_company

    body_sel = _pick_body_selector(text_cands, used_css=used_css, sample_len=sample_len)
    if body_sel is not None:
        fields["body"] = body_sel
        used_css.add(body_sel.expr[0].removeprefix("css:").split("::", 1)[0])
    elif (
        source.preset == ExtractionPreset.MENTION or "body" in current_spec.fields
    ) and title_sel is not None:
        fields["body"] = title_sel

    if "author_handle" in current_spec.fields or "author" in schema_by_name:
        auth_sel = _pick_hinted_extra_selector(
            "author_handle",
            ExtractionFieldType.STRING,
            sample_nodes,
            text_cands,
            used_css=used_css,
            sample_len=sample_len,
        )
        if auth_sel is not None:
            fields["author_handle"] = auth_sel
            used_css.add(auth_sel.expr[0].removeprefix("css:").split("::", 1)[0])

    if not fields and not extra_fields:
        return None

    # Score container candidate by card richness, schema coverage, and filter/nav resistance
    has_link = use_self_href or (link_css is not None)
    extracted_signal_count = (
        len([k for k in fields if k != "external_id"]) + len(extra_fields)
    )
    has_heading_or_price = ("price" in extra_fields) or any(
        rel.split(".", 1)[0].split(" ", 1)[0] in _HEADING_TAGS for rel in text_cands
    )
    is_filter_nav = _is_filter_or_nav_container(item_selector, sample_nodes)

    score = min(len(nodes), 20) * 0.3
    if item_tag in {"article", "tr"}:
        score += 6.0
    elif item_tag == "li" and not is_filter_nav and extracted_signal_count >= 2:
        score += 4.0

    if _is_semantic_attr_selector(item_selector):
        score += 18.0 if "=" in item_selector else 14.0
    elif '[class*="' in item_selector:
        score += 8.0
    elif "." in item_selector:
        score += 4.0

    if has_link and extracted_signal_count >= 2:
        score += 14.0
    if has_link and len(text_cands) >= 2:
        score += 8.0
    if has_heading_or_price:
        score += 6.0
    if is_filter_nav:
        score -= 60.0

    for fspec in schema.fields:
        core_name = resolve_core_field(fspec.name)
        covered = (core_name in fields) if core_name is not None else (fspec.name in extra_fields)
        if fspec.required:
            score += 30.0 if covered else -40.0
        elif covered:
            score += 6.0

    # Anchor title & URL overlap boosts
    extracted_titles: list[str] = []
    if "title" in fields:
        t_expr = fields["title"].expr[0]
        if t_expr.startswith("css:"):
            for item in sample_nodes:
                val = item.css(t_expr[4:]).get()
                if val and val.strip():
                    extracted_titles.append(_collapse_ws(val))
    extracted_urls: list[str] = []
    if "canonical_url" in fields:
        u_expr = fields["canonical_url"].expr[0]
        if u_expr.startswith("css:"):
            for item in sample_nodes:
                href = item.css(u_expr[4:]).get()
                if href and href.strip():
                    extracted_urls.append(urljoin(doc_url, href.strip()))
        elif u_expr.startswith("xpath:"):
            for item in sample_nodes:
                href = item.xpath(u_expr[6:]).get()
                if href and href.strip():
                    extracted_urls.append(urljoin(doc_url, href.strip()))

    score += 40.0 * _anchor_title_overlap(extracted_titles, anchor_titles)
    score += 30.0 * _anchor_url_overlap(extracted_urls, anchor_urls, anchor_prefixes)

    candidate_spec = SelectorConfig(
        version=_bump_version(current_spec.version) if bump_version else current_spec.version,
        connector_type=current_spec.connector_type,
        tier=current_spec.tier,
        engine=current_spec.engine,
        item_selector=item_selector,
        fields=fields,
        extra_fields=extra_fields,
        pagination=current_spec.pagination,
        detail_page=current_spec.detail_page,
        sitemap=current_spec.sitemap,
        load_more=current_spec.load_more,
    )
    return score, candidate_spec


def _eval_seed_item_selectors(
    root: Selector,
    seed_item_selectors: Sequence[str],
    *,
    allow_single: bool,
) -> list[tuple[str, list[Selector], str]]:
    min_count = 1 if allow_single else 2
    seeded: list[tuple[str, list[Selector], str]] = []
    seen: set[str] = set()
    for raw_sel in seed_item_selectors:
        cleaned = raw_sel.strip()
        if not cleaned or cleaned in seen:
            continue
        prefix, sep, query = cleaned.partition(":")
        query = query.strip()
        if sep != ":" or not query or prefix not in {"css", "xpath"}:
            continue
        if assess_selector_hygiene(cleaned, role="item").is_fragile:
            continue
        try:
            matched = list(root.css(query) if prefix == "css" else root.xpath(query))
        except Exception:
            continue
        if not (min_count <= len(matched) <= 300):
            continue
        item_tag = str(getattr(matched[0].root, "tag", "")).lower() or "div"
        seen.add(cleaned)
        seeded.append((cleaned, matched, item_tag))
    return seeded


def synthesize_repeating_dom_candidates(
    html: str,
    *,
    source: SourceConfig,
    base_spec: SelectorConfig,
    doc_url: str,
    anchor_titles: Sequence[str] = (),
    anchor_urls: Sequence[str] = (),
    seed_item_selectors: Sequence[str] = (),
    allow_single: bool = False,
    max_candidates: int = _MAX_CANDIDATES_PER_STRATEGY,
    bump_version: bool = True,
) -> list[tuple[float, str, SelectorConfig]]:
    """Synthesize ranked repeating-DOM SelectorConfigs deterministically ($0 LLM)."""
    if not html or not html.strip():
        return []
    try:
        root = Selector(text=html)
    except Exception:
        return []

    schema = resolve_extraction_schema(source)
    anchor_prefixes = _anchor_url_prefixes(anchor_urls)
    scored_by_sel: dict[str, tuple[float, SelectorConfig]] = {}

    def _score_groups(
        groups: Sequence[tuple[str, list[Selector], str]],
        *,
        seed_bonus: float = 0.0,
    ) -> None:
        for item_selector, nodes, item_tag in groups:
            if item_selector in scored_by_sel:
                continue
            built = _build_dom_candidate(
                root=root,
                item_selector=item_selector,
                item_tag=item_tag,
                nodes=nodes,
                source=source,
                schema=schema,
                current_spec=base_spec,
                doc_url=doc_url,
                anchor_titles=anchor_titles,
                anchor_urls=anchor_urls,
                anchor_prefixes=anchor_prefixes,
                bump_version=bump_version,
            )
            if built is not None:
                score, cand_spec = built
                scored_by_sel[item_selector] = (score + seed_bonus, cand_spec)

    # 1. Priority SitePlaybook verified_item_selector seeds (if any)
    if seed_item_selectors:
        seed_groups = _eval_seed_item_selectors(
            root, seed_item_selectors, allow_single=allow_single
        )
        _score_groups(seed_groups, seed_bonus=25.0)

    # 2. Scope priority: walk <main> or [role="main"] first; fall back to pruned <body>
    main_scopes = list(root.css('main, [role="main"]'))
    if main_scopes:
        main_groups = _discover_repeating_groups(
            root, allow_single=False, scope_roots=main_scopes
        )
        _score_groups(main_groups)

    if not scored_by_sel:
        body_groups = _discover_repeating_groups(root, allow_single=allow_single)
        _score_groups(body_groups)

    if not scored_by_sel:
        return []

    scored = [(score, sel, spec) for sel, (score, spec) in scored_by_sel.items()]
    scored.sort(key=lambda row: (-row[0], row[1]))
    top = scored[:max_candidates]
    if len(scored) > max_candidates and not any(
        _is_semantic_attr_selector(sel) for _, sel, _ in top
    ):
        top_semantic = next(
            (row for row in scored[max_candidates:] if _is_semantic_attr_selector(row[1])),
            None,
        )
        if top_semantic is not None:
            top = [*top[: max(0, max_candidates - 1)], top_semantic]
    return top


def _synthesize_dom_repeating(
    *,
    batch: QuarantinedBatch,
    source: SourceConfig,
    current_spec: SelectorConfig,
    doc_url: str,
    anchor_titles: Sequence[str],
    anchor_urls: Sequence[str],
) -> list[StructuralCandidate]:
    if not batch.raw_payload:
        return []
    allow_single = batch.crawl_stage == "detail" or current_spec.detail_page is not None
    scored = synthesize_repeating_dom_candidates(
        batch.raw_payload,
        source=source,
        base_spec=current_spec,
        doc_url=doc_url,
        anchor_titles=anchor_titles,
        anchor_urls=anchor_urls,
        allow_single=allow_single,
        max_candidates=_MAX_CANDIDATES_PER_STRATEGY,
        bump_version=True,
    )
    return [
        StructuralCandidate(
            spec_yaml=serialize_selector_yaml(spec),
            strategy="dom_repeating_container",
            notes=(f"synthesized item_selector={item_sel} (score={score:.1f})",),
        )
        for score, item_sel, spec in scored
    ]


class DeterministicStructuralSynthesizer:
    """Tier 1 ($0) deterministic structural selector synthesizer (zero LLM, zero YAML lib)."""

    def synthesize(
        self,
        *,
        batch: QuarantinedBatch,
        source: SourceConfig,
        current_spec: SelectorConfig,
        anchor_titles: Sequence[str] = (),
        anchor_urls: Sequence[str] = (),
    ) -> tuple[StructuralCandidate, ...]:
        """Synthesize ranked candidate selectors in highest-resilience order."""
        if batch.raw_payload is None or not batch.raw_payload.strip():
            return ()
        raw_url = batch.source_url or source.base_url
        try:
            doc_url = validate_http_url(raw_url)
        except ValueError:
            return ()

        candidates: list[StructuralCandidate] = []

        if source.connector_type == ConnectorType.JSON_API:
            candidates.extend(
                _synthesize_json_api(
                    batch=batch,
                    source=source,
                    current_spec=current_spec,
                    doc_url=doc_url,
                    anchor_titles=anchor_titles,
                    anchor_urls=anchor_urls,
                )
            )
        elif source.connector_type == ConnectorType.STATIC_HTML:
            is_listing_stage = batch.crawl_stage in {"listing", "listing_no_links"}
            if is_listing_stage and current_spec.detail_page is not None:
                candidates.extend(
                    _synthesize_detail_link_repair(
                        batch=batch,
                        current_spec=current_spec,
                        doc_url=doc_url,
                        anchor_urls=anchor_urls,
                    )
                )
            else:
                candidates.extend(
                    _synthesize_embedded_state(
                        batch=batch,
                        source=source,
                        current_spec=current_spec,
                        doc_url=doc_url,
                    )
                )
                candidates.extend(
                    _synthesize_dom_repeating(
                        batch=batch,
                        source=source,
                        current_spec=current_spec,
                        doc_url=doc_url,
                        anchor_titles=anchor_titles,
                        anchor_urls=anchor_urls,
                    )
                )

        # Deduplicate identical YAML candidates while preserving ranked order
        deduped: list[StructuralCandidate] = []
        seen_yaml: set[str] = set()
        for cand in candidates:
            if cand.spec_yaml not in seen_yaml:
                seen_yaml.add(cand.spec_yaml)
                deduped.append(cand)
        return tuple(deduped)
