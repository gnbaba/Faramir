from __future__ import annotations

import json
import math
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any
from urllib.parse import parse_qsl, urlsplit

from faramir.domain.enums import ConnectorTier, ConnectorType, ParserEngine
from faramir.domain.field_coercion import coerce_extracted_field, parse_datetime_utc
from faramir.domain.models import CapturedJsonResponse
from faramir.domain.schemas import (
    ExtractionFieldSpec,
    ExtractionFieldType,
    ExtractionPreset,
    resolve_core_field,
)
from faramir.domain.selectors import FieldSelector, SelectorConfig

_MAX_WALK_DEPTH = 6
_SAMPLE_ITEM_LIMIT = 20
_MAX_EXTRA_FIELDS = 8

_NOISE_HOST_TOKENS: tuple[str, ...] = (
    "google-analytics",
    "googletagmanager",
    "sentry",
    "segment",
    "datadog",
    "mixpanel",
    "amplitude",
    "launchdarkly",
    "hotjar",
    "intercom",
    "clarity",
)
_NOISE_PATH_TOKENS: tuple[str, ...] = (
    "/i18n/",
    "/locales/",
    "manifest.json",
    "/health",
    "/metrics",
)
_TOKENIZED_QUERY_KEYS: frozenset[str] = frozenset(
    {
        "token",
        "access_token",
        "id_token",
        "auth",
        "authorization",
        "sig",
        "signature",
        "jwt",
        "session",
        "session_id",
        "sid",
        "nonce",
        "csrf",
        "xsrf",
        "key",
        "api_key",
        "apikey",
        "secret",
    }
)

_SAFE_JSON_KEY_RE = re.compile(r"^[A-Za-z0-9_-]+$")
_CAMEL_BOUNDARY_RE = re.compile(r"([a-z0-9])([A-Z])")
_NON_SNAKE_RE = re.compile(r"[^a-z0-9]+")
_VALID_FIELD_NAME_RE = re.compile(r"^[a-z][a-z0-9_]*$")

_TITLE_KEYS = ("title", "name", "headline", "subject", "product_name", "job_title", "label")
_ID_KEYS = (
    "id",
    "external_id",
    "sku",
    "uuid",
    "objectid",
    "slug",
    "code",
    "product_id",
    "job_id",
    "item_id",
)
_URL_KEYS = (
    "canonical_url",
    "url",
    "permalink",
    "html_url",
    "web_url",
    "link",
    "href",
    "product_url",
    "apply_url",
    "detail_url",
)
_BODY_KEYS = (
    "body",
    "description",
    "summary",
    "content",
    "excerpt",
    "text",
    "snippet",
    "overview",
    "details",
)
_AUTHOR_KEYS = ("author_handle", "author", "username", "creator", "seller")
_DATE_KEYS = (
    "published_at",
    "created_at",
    "posted_at",
    "date",
    "published",
    "updated_at",
    "timestamp",
    "created",
)
_RATING_KEYS = ("rating", "score", "stars", "average_rating", "review_score")
_TAG_KEYS = ("tags", "labels", "keywords", "topics")

_SIGNAL_EXTRA_KEYS: tuple[str, ...] = (
    "price",
    "currency",
    "availability",
    "in_stock",
    "stock",
    "sku",
    "image_url",
    "image",
    "thumbnail",
    "company",
    "employer",
    "location",
    "salary",
    "compensation",
    "employment_type",
    "status",
    "category",
    "brand",
    "department",
    "remote",
    "discount",
    "version",
)
_STRUCTURED_SIGNAL_SET: frozenset[str] = frozenset(
    {*_SIGNAL_EXTRA_KEYS, *_DATE_KEYS, *_RATING_KEYS, *_TAG_KEYS}
)
_CONFIG_NOISE_KEYS: frozenset[str] = frozenset({"key", "value", "enabled", "flag", "locale"})


@dataclass(frozen=True, slots=True)
class XhrCandidate:
    """Ranked JSON object array candidate discovered from an API or XHR response."""

    url: str
    item_selector: str
    items: tuple[dict[str, Any], ...]
    score: float
    source_response: CapturedJsonResponse


def sanitize_url_for_note(url: str) -> str:
    """Strip query string, fragment, and credentials from url for safe user-facing notes."""
    try:
        parts = urlsplit(url)
    except ValueError:
        return url.split("?", 1)[0].split("#", 1)[0]
    if not parts.scheme or not parts.hostname:
        return url.split("?", 1)[0].split("#", 1)[0]
    host = f"[{parts.hostname}]" if ":" in parts.hostname else parts.hostname
    try:
        port = parts.port
    except ValueError:
        port = None
    is_default = (parts.scheme.lower() == "http" and port == 80) or (
        parts.scheme.lower() == "https" and port == 443
    )
    netloc = host if (port is None or is_default) else f"{host}:{port}"
    return f"{parts.scheme}://{netloc}{parts.path}"


def is_promotable_xhr_url(url: str) -> tuple[bool, str | None]:
    """Validate whether an XHR/JSON URL is safe and public enough to promote."""
    try:
        parsed = urlsplit(url)
        _ = parsed.port
    except ValueError:
        return False, "invalid_url"

    if parsed.scheme.lower() not in {"http", "https"} or not parsed.hostname:
        return False, "invalid_url"
    if parsed.username is not None or parsed.password is not None:
        return False, "embedded_credentials"

    host = parsed.hostname.lower()
    path = parsed.path.lower()
    if any(token in host for token in _NOISE_HOST_TOKENS):
        return False, "telemetry_or_noise"
    if any(token in path for token in _NOISE_PATH_TOKENS):
        return False, "telemetry_or_noise"

    for key, _ in parse_qsl(parsed.query, keep_blank_values=True):
        if key.strip().lower() in _TOKENIZED_QUERY_KEYS:
            return False, "tokenized_query_params"

    return True, None


def _normalized_origin(url: str) -> tuple[str, str, int] | None:
    try:
        parsed = urlsplit(url)
        port = parsed.port
    except ValueError:
        return None
    scheme = parsed.scheme.lower()
    host = (parsed.hostname or "").lower()
    if scheme not in {"http", "https"} or not host:
        return None
    effective_port = port if port is not None else (443 if scheme == "https" else 80)
    return (scheme, host, effective_port)


def _registrable_domain(url: str) -> str | None:
    try:
        host = (urlsplit(url).hostname or "").lower().strip(".")
    except ValueError:
        return None
    if not host:
        return None
    labels = [part for part in host.split(".") if part]
    if len(labels) < 2:
        return host
    return ".".join(labels[-2:])


def _find_object_arrays(
    node: Any,
    path: str = "json:$",
    depth: int = 0,
) -> list[tuple[str, tuple[dict[str, Any], ...]]]:
    if depth > _MAX_WALK_DEPTH:
        return []
    found: list[tuple[str, tuple[dict[str, Any], ...]]] = []
    if isinstance(node, list):
        dict_items = tuple(item for item in node if isinstance(item, dict))
        if len(dict_items) >= 2:
            found.append((path, dict_items))
        return found
    if isinstance(node, dict):
        for key, value in node.items():
            if not isinstance(key, str) or not _SAFE_JSON_KEY_RE.match(key):
                continue
            found.extend(_find_object_arrays(value, f"{path}.{key}", depth + 1))
    return found


def _to_snake_name(raw_key: str) -> str:
    step1 = _CAMEL_BOUNDARY_RE.sub(r"\1_\2", raw_key.strip())
    return _NON_SNAKE_RE.sub("_", step1.lower()).strip("_")


def _score_candidate_array(
    *,
    response_url: str,
    page_url: str,
    items: Sequence[dict[str, Any]],
) -> float:
    sample = items[:_SAMPLE_ITEM_LIMIT]
    sample_len = len(sample)
    key_counts: dict[str, int] = {}
    for item in sample:
        for key in item:
            if isinstance(key, str):
                key_counts[key] = key_counts.get(key, 0) + 1

    if not key_counts:
        return -100.0

    common_keys = {
        _to_snake_name(k) for k, count in key_counts.items() if count / sample_len >= 0.6
    }
    homogeneity = len(common_keys) / len(key_counts)

    score = min(len(items), 50) * 1.5
    score += homogeneity * 20.0
    if len(common_keys) >= 3:
        score += 10.0

    has_title = bool(common_keys & set(_TITLE_KEYS))
    has_id = bool(common_keys & set(_ID_KEYS))
    has_url = bool(common_keys & set(_URL_KEYS))
    has_body = bool(common_keys & set(_BODY_KEYS))
    structured_hits = len(common_keys & _STRUCTURED_SIGNAL_SET)

    if has_title:
        score += 15.0
    if has_id:
        score += 10.0
    if has_url:
        score += 10.0
    if has_body:
        score += 12.0
    score += min(structured_hits, 5) * 5.0

    if (
        len(common_keys) <= 2
        and not (has_title or has_url or has_body or structured_hits)
        and bool(common_keys & _CONFIG_NOISE_KEYS)
    ):
        score -= 25.0

    resp_origin = _normalized_origin(response_url)
    page_origin = _normalized_origin(page_url)
    if resp_origin is not None and page_origin is not None and resp_origin == page_origin:
        score += 12.0
    else:
        resp_dom = _registrable_domain(response_url)
        page_dom = _registrable_domain(page_url)
        if resp_dom is not None and page_dom is not None and resp_dom == page_dom:
            score += 6.0

    return round(score, 4)


def rank_xhr_candidates(
    responses: Sequence[CapturedJsonResponse],
    *,
    page_url: str,
    max_candidates: int = 3,
) -> tuple[XhrCandidate, ...]:
    """Parse captured JSON responses, filter noise/secrets, and rank top object arrays."""
    candidates: list[XhrCandidate] = []
    seen_keys: set[tuple[str, str]] = set()

    for resp in responses:
        allowed, _ = is_promotable_xhr_url(resp.url)
        if not allowed:
            continue
        try:
            payload: Any = json.loads(resp.body)
        except json.JSONDecodeError:
            continue
        if not isinstance(payload, (dict, list)):
            continue
        arrays = _find_object_arrays(payload)
        for item_selector, dict_items in arrays:
            dedupe_key = (resp.url, item_selector)
            if dedupe_key in seen_keys:
                continue
            seen_keys.add(dedupe_key)
            score = _score_candidate_array(
                response_url=resp.url,
                page_url=page_url,
                items=dict_items,
            )
            candidates.append(
                XhrCandidate(
                    url=resp.url,
                    item_selector=item_selector,
                    items=dict_items,
                    score=score,
                    source_response=resp,
                )
            )

    candidates.sort(key=lambda c: (-c.score, c.url, c.item_selector))
    return tuple(candidates[:max_candidates])


def _sample_values(items: Sequence[Mapping[str, Any]], key: str) -> list[Any]:
    return [item[key] for item in items if key in item and item[key] is not None]


def _pick_matching_key(
    key_map: Mapping[str, str],
    candidates: Sequence[str],
    used_keys: set[str],
    items: Sequence[Mapping[str, Any]],
    *,
    predicate: Any | None = None,
) -> str | None:
    for normalized in candidates:
        orig_key = key_map.get(normalized)
        if orig_key is None or orig_key in used_keys:
            continue
        values = _sample_values(items, orig_key)
        if not values:
            continue
        if predicate is not None and not predicate(values):
            continue
        return orig_key
    return None


def _is_scalar_non_bool(value: Any) -> bool:
    if isinstance(value, bool):
        return False
    if isinstance(value, (int, float)):
        return math.isfinite(value)
    return isinstance(value, str) and bool(value.strip())


def _is_url_like_values(values: Sequence[Any]) -> bool:
    return any(
        isinstance(v, str) and (v.strip().startswith(("http://", "https://", "/")))
        for v in values
    )


def _is_date_values(values: Sequence[Any]) -> bool:
    parsed = sum(1 for v in values if parse_datetime_utc(v) is not None)
    return parsed > 0 and parsed / len(values) >= 0.5


def _is_rating_values(values: Sequence[Any]) -> bool:
    valid = 0
    for val in values:
        num = coerce_extracted_field(val, ExtractionFieldType.NUMBER)
        if isinstance(num, (int, float)) and 0.0 <= float(num) <= 100.0:
            valid += 1
    return valid > 0 and valid / len(values) >= 0.5


def _is_tag_values(values: Sequence[Any]) -> bool:
    for val in values:
        if isinstance(val, list) and any(isinstance(x, str) and x.strip() for x in val):
            return True
        if isinstance(val, str) and val.strip():
            return True
    return False


def _infer_extra_field_type(name: str, values: Sequence[Any]) -> ExtractionFieldType:
    if ("price" in name or name in {"cost", "amount"}) and all(
        coerce_extracted_field(v, ExtractionFieldType.PRICE) is not None for v in values
    ):
        return ExtractionFieldType.PRICE
    if (name.endswith("_url") or name in {"image", "thumbnail", "avatar"}) and all(
        coerce_extracted_field(v, ExtractionFieldType.URL, base_url="https://example.invalid/")
        is not None
        for v in values
    ):
        return ExtractionFieldType.URL
    if all(isinstance(v, bool) for v in values):
        return ExtractionFieldType.BOOLEAN
    if all(
        isinstance(v, (int, float)) and not isinstance(v, bool) and math.isfinite(v)
        for v in values
    ):
        return ExtractionFieldType.NUMBER
    if all(isinstance(v, list) for v in values):
        return ExtractionFieldType.LIST
    if name.endswith(("_at", "_date")) and _is_date_values(values):
        return ExtractionFieldType.DATE
    return ExtractionFieldType.STRING


def _all_items_satisfy_price(items: Sequence[Mapping[str, Any]], orig_key: str) -> bool:
    return all(
        coerce_extracted_field(item.get(orig_key), ExtractionFieldType.PRICE) is not None
        for item in items
    )


def _all_items_non_blank_str(items: Sequence[Mapping[str, Any]], orig_key: str) -> bool:
    return all(
        isinstance(coerce_extracted_field(item.get(orig_key), ExtractionFieldType.STRING), str)
        for item in items
    )


def draft_json_api_selector(
    candidate: XhrCandidate,
    *,
    source_url: str,
) -> tuple[SelectorConfig, ExtractionPreset, tuple[ExtractionFieldSpec, ...]]:
    """Synthesize a declarative JSON_API SelectorConfig, preset, and field specs."""
    _ = source_url
    sample = candidate.items[:_SAMPLE_ITEM_LIMIT]
    key_counts: dict[str, int] = {}
    for item in sample:
        for key in item:
            if isinstance(key, str) and _SAFE_JSON_KEY_RE.match(key):
                key_counts[key] = key_counts.get(key, 0) + 1

    # Map normalized snake_case name -> highest-frequency original JSON key.
    sorted_orig_keys = sorted(key_counts.keys(), key=lambda k: (-key_counts[k], k))
    key_map: dict[str, str] = {}
    for orig_key in sorted_orig_keys:
        snake = _to_snake_name(orig_key)
        if snake and snake not in key_map:
            key_map[snake] = orig_key

    used_keys: set[str] = set()
    fields: dict[str, FieldSelector] = {}

    id_key = _pick_matching_key(
        key_map,
        _ID_KEYS,
        used_keys,
        sample,
        predicate=lambda vals: any(_is_scalar_non_bool(v) for v in vals),
    )
    if id_key is not None:
        used_keys.add(id_key)
        fields["external_id"] = FieldSelector(
            expr=(f"json:$.{id_key}",), transform="to_str", required=True
        )

    title_key = _pick_matching_key(
        key_map,
        _TITLE_KEYS,
        used_keys,
        sample,
        predicate=lambda vals: any(isinstance(v, str) and v.strip() for v in vals),
    )
    if title_key is not None:
        used_keys.add(title_key)
        fields["title"] = FieldSelector(expr=(f"json:$.{title_key}",), transform="strip")

    body_key = _pick_matching_key(
        key_map,
        _BODY_KEYS,
        used_keys,
        sample,
        predicate=lambda vals: any(isinstance(v, str) and v.strip() for v in vals),
    )
    if body_key is not None:
        used_keys.add(body_key)
        body_vals = _sample_values(sample, body_key)
        has_html = any(isinstance(v, str) and "<" in v and ">" in v for v in body_vals)
        fields["body"] = FieldSelector(
            expr=(f"json:$.{body_key}",),
            transform="strip_html" if has_html else "strip",
            required=True,
        )
    elif title_key is not None:
        fields["body"] = FieldSelector(
            expr=(f"json:$.{title_key}",),
            transform="strip",
            required=True,
        )

    url_key = _pick_matching_key(
        key_map,
        _URL_KEYS,
        used_keys,
        sample,
        predicate=_is_url_like_values,
    )
    if url_key is not None:
        used_keys.add(url_key)
        fields["canonical_url"] = FieldSelector(
            expr=(f"json:$.{url_key}",),
            transform="resolve_relative_url",
        )

    author_key = _pick_matching_key(
        key_map,
        _AUTHOR_KEYS,
        used_keys,
        sample,
        predicate=lambda vals: any(isinstance(v, str) and v.strip() for v in vals),
    )
    if author_key is not None:
        used_keys.add(author_key)
        fields["author_handle"] = FieldSelector(expr=(f"json:$.{author_key}",), transform="strip")

    date_key = _pick_matching_key(
        key_map,
        _DATE_KEYS,
        used_keys,
        sample,
        predicate=_is_date_values,
    )
    if date_key is not None:
        used_keys.add(date_key)
        fields["published_at"] = FieldSelector(
            expr=(f"json:$.{date_key}",),
            transform="parse_iso_or_fuzzy_utc",
        )

    rating_key = _pick_matching_key(
        key_map,
        _RATING_KEYS,
        used_keys,
        sample,
        predicate=_is_rating_values,
    )
    if rating_key is not None:
        used_keys.add(rating_key)
        fields["rating"] = FieldSelector(expr=(f"json:$.{rating_key}",), transform="to_float")

    tags_key = _pick_matching_key(
        key_map,
        _TAG_KEYS,
        used_keys,
        sample,
        predicate=_is_tag_values,
    )
    if tags_key is not None:
        used_keys.add(tags_key)
        fields["tags"] = FieldSelector(expr=(f"json:$.{tags_key}",))

    # Draft up to 8 high-signal extra_fields (prioritizing known domain attributes).
    extra_fields: dict[str, FieldSelector] = {}
    extra_orig_keys: dict[str, str] = {}

    def _try_add_extra(orig_key: str) -> None:
        if len(extra_fields) >= _MAX_EXTRA_FIELDS or orig_key in used_keys:
            return
        snake = _to_snake_name(orig_key)
        if (
            not snake
            or not _VALID_FIELD_NAME_RE.match(snake)
            or resolve_core_field(snake) is not None
            or snake in extra_fields
        ):
            return
        vals = _sample_values(sample, orig_key)
        if not vals:
            return
        if not all(isinstance(v, (str, int, float, bool)) for v in vals):
            return
        used_keys.add(orig_key)
        extra_fields[snake] = FieldSelector(expr=(f"json:$.{orig_key}",))
        extra_orig_keys[snake] = orig_key

    for signal_name in _SIGNAL_EXTRA_KEYS:
        if (orig := key_map.get(signal_name)) is not None:
            _try_add_extra(orig)

    for orig_key in sorted_orig_keys:
        if key_counts[orig_key] / len(sample) >= 0.5:
            _try_add_extra(orig_key)

    selector_config = SelectorConfig(
        version="1.0.0",
        connector_type=ConnectorType.JSON_API,
        tier=ConnectorTier.API_FEED,
        engine=ParserEngine.JSON_PATH,
        item_selector=candidate.item_selector,
        fields=fields,
        extra_fields=extra_fields,
    )

    # Infer ExtractionPreset & ExtractionFieldSpec tuple safely so contract passes.
    if (
        title_key is not None
        and _all_items_non_blank_str(sample, title_key)
        and "price" in extra_orig_keys
        and _all_items_satisfy_price(sample, extra_orig_keys["price"])
    ):
        return selector_config, ExtractionPreset.PRODUCT, ()

    if (
        title_key is not None
        and _all_items_non_blank_str(sample, title_key)
        and "company" in extra_orig_keys
        and _all_items_non_blank_str(sample, extra_orig_keys["company"])
    ):
        return selector_config, ExtractionPreset.JOB, ()

    if (
        title_key is not None
        and _all_items_non_blank_str(sample, title_key)
        and date_key is not None
    ):
        return selector_config, ExtractionPreset.ARTICLE, ()

    if date_key is not None:
        return selector_config, ExtractionPreset.MENTION, ()

    custom_specs: list[ExtractionFieldSpec] = [
        ExtractionFieldSpec(
            name="url",
            field_type=ExtractionFieldType.URL,
            required=True,
            description="Canonical item URL",
        )
    ]
    if title_key is not None:
        custom_specs.append(
            ExtractionFieldSpec(
                name="title",
                field_type=ExtractionFieldType.STRING,
                required=_all_items_non_blank_str(sample, title_key),
                description="Item title",
            )
        )
    for extra_name, orig_key in extra_orig_keys.items():
        if len(custom_specs) >= 16:
            break
        vals = _sample_values(sample, orig_key)
        inferred_type = _infer_extra_field_type(extra_name, vals)
        custom_specs.append(
            ExtractionFieldSpec(
                name=extra_name,
                field_type=inferred_type,
                required=False,
            )
        )
    return selector_config, ExtractionPreset.CUSTOM, tuple(custom_specs)


def serialize_json_api_selector_yaml(spec: SelectorConfig) -> str:
    """Serialize a JSON_API SelectorConfig to canonical YAML using only Python stdlib."""
    lines: list[str] = [
        f"version: {json.dumps(spec.version)}",
        f"connector_type: {spec.connector_type.value}",
        f"engine: {spec.engine.value}",
        f"item_selector: {json.dumps(spec.item_selector)}",
        f"tier: {int(spec.tier)}",
        "pagination:",
        f"  mode: {spec.pagination.mode.value}",
        f"  max_pages: {spec.pagination.max_pages}",
    ]
    if spec.pagination.param_name is not None:
        lines.append(f"  param_name: {json.dumps(spec.pagination.param_name)}")
    if spec.pagination.next_selector is not None:
        lines.append(f"  next_selector: {json.dumps(spec.pagination.next_selector)}")

    def _emit_field_map(header: str, mapping: Mapping[str, FieldSelector]) -> None:
        if not mapping:
            return
        lines.append(f"{header}:")
        for field_name, field_sel in mapping.items():
            lines.append(f"  {field_name}:")
            lines.append("    expr:")
            for expr in field_sel.expr:
                lines.append(f"      - {json.dumps(expr)}")
            if field_sel.transform is not None:
                lines.append(f"    transform: {field_sel.transform}")
            if field_sel.pattern is not None:
                lines.append(f"    pattern: {json.dumps(field_sel.pattern)}")
            if field_sel.required:
                lines.append("    required: true")

    _emit_field_map("fields", spec.fields)
    _emit_field_map("extra_fields", spec.extra_fields)
    return "\n".join(lines) + "\n"

