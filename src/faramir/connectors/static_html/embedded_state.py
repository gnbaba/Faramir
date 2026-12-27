from __future__ import annotations

import json
import re
from collections.abc import Iterable, Mapping, Sequence
from datetime import UTC, datetime
from html.parser import HTMLParser
from typing import Any, Literal

from faramir.connectors.json_api.xhr_discovery import (
    XhrCandidate,
    _find_object_arrays,
    _score_candidate_array,
    _to_snake_name,
    draft_json_api_selector,
)
from faramir.connectors.transforms import extract_json_path
from faramir.domain.contracts import DataContract, FieldRule, VolumeBaseline, VolumeRule
from faramir.domain.enums import (
    ConnectorTier,
    ConnectorType,
    ExpectedFieldType,
    ParserEngine,
)
from faramir.domain.field_coercion import coerce_extracted_field, parse_datetime_utc
from faramir.domain.models import CapturedJsonResponse, RawDocument, SourceConfig
from faramir.domain.schemas import (
    ExtractionFieldSpec,
    ExtractionFieldType,
    ExtractionPreset,
    resolve_core_field,
    resolve_extraction_schema,
)
from faramir.domain.selectors import (
    EmbeddedStateConfig,
    EmbeddedStateKind,
    FieldSelector,
    SelectorConfig,
)
from faramir.harness.validator import DataContractValidator

_MAX_JSONLD_BLOCKS = 25
_MAX_ID_SCRIPT_BLOCKS = 25
_MAX_INLINE_SCAN_BLOCKS = 250
_MAX_SCRIPT_CHARS = 2_000_000
_MAX_TOTAL_RETAINED_CHARS = 8_000_000
_MAX_JSON_DEPTH = 16
_MAX_JSON_NODES = 1_000
_SAMPLE_LIMIT = 20
_MAX_EXTRA_FIELDS = 8
_STATE_ASSIGN_MARKERS: tuple[str, ...] = ("window.", "window[", "self.", "self[")

_COMMENT_OPEN_RE = re.compile(r"^\s*(?://\s*)?<!--\s*")
_COMMENT_CLOSE_RE = re.compile(r"\s*(?://\s*)?-->\s*$")
_CDATA_OPEN_RE = re.compile(r"^\s*(?://\s*)?<!\[CDATA\[\s*")
_CDATA_CLOSE_RE = re.compile(r"\s*(?://\s*)?\]\]>\s*$")
_VALID_FIELD_NAME_RE = re.compile(r"^[a-z][a-z0-9_]*$")
_SAFE_JSON_KEY_RE = re.compile(r"^[A-Za-z0-9_-]+$")
_SAFE_SCRIPT_ID_RE = re.compile(r"^[A-Za-z0-9_.:-]{1,120}$")

_METADATA_BLOCKLIST: frozenset[str] = frozenset(
    {
        "organization",
        "website",
        "webpage",
        "collectionpage",
        "searchresultspage",
        "itempage",
        "breadcrumblist",
        "searchaction",
        "person",
        "imageobject",
        "itemlist",
        "listitem",
        "offer",
        "aggregateoffer",
        "postaladdress",
        "rating",
        "aggregaterating",
        "entrypoint",
        "readaction",
    }
)

_PRESET_JSONLD_TYPES: dict[ExtractionPreset, tuple[str, ...]] = {
    ExtractionPreset.PRODUCT: ("product", "productgroup"),
    ExtractionPreset.JOB: ("jobposting",),
    ExtractionPreset.ARTICLE: (
        "article",
        "newsarticle",
        "blogposting",
        "techarticle",
        "report",
    ),
    ExtractionPreset.MENTION: (
        "article",
        "newsarticle",
        "blogposting",
        "discussionforumposting",
        "socialmediaposting",
        "review",
    ),
    ExtractionPreset.CUSTOM: (),
}

_WINDOW_STATE_VARS: tuple[str, ...] = (
    "__INITIAL_STATE__",
    "__PRELOADED_STATE__",
    "__APOLLO_STATE__",
)


class _ScriptCollector(HTMLParser):
    """Collect inline <script> blocks with targeted buckets and strict DoS caps."""

    def __init__(
        self,
        *,
        mode: Literal["all", "json_ld", "script_id", "json_script_id", "window_var"] = "all",
        target_script_id: str | None = None,
        target_var_name: str | None = None,
    ) -> None:
        super().__init__(convert_charrefs=False)
        self._mode = mode
        self._target_script_id = target_script_id
        self._target_var_name = target_var_name
        self._in_script = False
        self._cur_bucket: Literal["json_ld", "script_id", "inline"] = "inline"
        self._cur_attrs: dict[str, str] = {}
        self._cur_chunks: list[str] = []
        self._cur_len = 0
        self._cur_oversized = False
        self._jsonld_collected = 0
        self._id_collected = 0
        self._inline_scanned = 0
        self._total_retained_chars = 0
        self.scripts: list[tuple[dict[str, str], str]] = []

    def _classify_script(
        self, attrs_map: dict[str, str]
    ) -> Literal["json_ld", "script_id", "inline"] | None:
        if attrs_map.get("src", "").strip():
            return None
        script_type = attrs_map.get("type", "").split(";", 1)[0].strip().lower()
        script_id = attrs_map.get("id", "").strip()

        if self._mode == "json_ld":
            if script_type != "application/ld+json" or self._jsonld_collected >= _MAX_JSONLD_BLOCKS:
                return None
            return "json_ld"

        if self._mode == "script_id":
            if not script_id or self._id_collected >= _MAX_ID_SCRIPT_BLOCKS:
                return None
            if self._target_script_id is not None and script_id != self._target_script_id:
                return None
            return "script_id"

        if self._mode == "json_script_id":
            if (
                not script_id
                or script_id == "__NEXT_DATA__"
                or script_type != "application/json"
                or self._id_collected >= _MAX_ID_SCRIPT_BLOCKS
            ):
                return None
            return "script_id"

        if self._mode == "window_var":
            if script_type in {"application/ld+json", "application/json"}:
                return None
            if self._inline_scanned >= _MAX_INLINE_SCAN_BLOCKS:
                return None
            return "inline"

        if script_type == "application/ld+json":
            return "json_ld" if self._jsonld_collected < _MAX_JSONLD_BLOCKS else None
        if script_id:
            return "script_id" if self._id_collected < _MAX_ID_SCRIPT_BLOCKS else None
        return "inline" if self._inline_scanned < _MAX_INLINE_SCAN_BLOCKS else None

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if tag.lower() != "script":
            return
        attrs_map = {k.lower(): (v or "") for k, v in attrs}
        bucket = self._classify_script(attrs_map)
        if bucket is None:
            self._in_script = False
            return
        self._in_script = True
        self._cur_bucket = bucket
        self._cur_attrs = attrs_map
        self._cur_chunks = []
        self._cur_len = 0
        self._cur_oversized = False

    def handle_data(self, data: str) -> None:
        if not self._in_script or self._cur_oversized:
            return
        self._cur_len += len(data)
        if self._cur_len > _MAX_SCRIPT_CHARS:
            self._cur_oversized = True
            self._cur_chunks.clear()
            return
        self._cur_chunks.append(data)

    def handle_endtag(self, tag: str) -> None:
        if tag.lower() != "script" or not self._in_script:
            return
        self._in_script = False
        if self._cur_oversized:
            return
        text = "".join(self._cur_chunks).strip()
        self._cur_chunks.clear()
        if not text:
            return

        if self._cur_bucket == "inline":
            self._inline_scanned += 1
            if not any(marker in text for marker in _STATE_ASSIGN_MARKERS):
                return
            if self._target_var_name is not None and self._target_var_name not in text:
                return
        elif (
            self._cur_bucket == "json_ld"
            and self._jsonld_collected >= _MAX_JSONLD_BLOCKS
        ) or (
            self._cur_bucket == "script_id"
            and self._id_collected >= _MAX_ID_SCRIPT_BLOCKS
        ):
            return

        if self._total_retained_chars + len(text) > _MAX_TOTAL_RETAINED_CHARS:
            return

        if self._cur_bucket == "json_ld":
            self._jsonld_collected += 1
        elif self._cur_bucket == "script_id":
            self._id_collected += 1
        self._total_retained_chars += len(text)
        self.scripts.append((self._cur_attrs, text))


def _collect_inline_scripts(
    html: str,
    *,
    mode: Literal["all", "json_ld", "script_id", "json_script_id", "window_var"] = "all",
    target_script_id: str | None = None,
    target_var_name: str | None = None,
) -> list[tuple[dict[str, str], str]]:
    if not html or not html.strip() or "\x00" in html:
        return []
    collector = _ScriptCollector(
        mode=mode,
        target_script_id=target_script_id,
        target_var_name=target_var_name,
    )
    collector.feed(html)
    collector.close()
    return collector.scripts


def _clean_jsonld_text(raw_text: str) -> str:
    cleaned = raw_text.strip()
    cleaned = _COMMENT_OPEN_RE.sub("", cleaned)
    cleaned = _COMMENT_CLOSE_RE.sub("", cleaned)
    cleaned = _CDATA_OPEN_RE.sub("", cleaned)
    cleaned = _CDATA_CLOSE_RE.sub("", cleaned)
    return cleaned.strip()


def _normalize_schema_type(raw: str) -> tuple[str, str] | None:
    cleaned = raw.strip().rstrip("/#")
    if not cleaned:
        return None
    segment = cleaned.rsplit("#", 1)[-1] if "#" in cleaned else cleaned.rsplit("/", 1)[-1]
    if ":" in segment:
        segment = segment.rsplit(":", 1)[-1]
    segment = segment.strip()
    if not segment:
        return None
    return segment, segment.lower()


def _extract_raw_and_norm_types(raw_type: Any) -> list[tuple[str, str]]:
    if isinstance(raw_type, str):
        parsed = _normalize_schema_type(raw_type)
        return [parsed] if parsed is not None else []
    if isinstance(raw_type, list):
        found: list[tuple[str, str]] = []
        for entry in raw_type:
            if isinstance(entry, str):
                parsed = _normalize_schema_type(entry)
                if parsed is not None:
                    found.append(parsed)
        return found
    return []


def _strip_schema_org_uri(value: Any) -> str | None:
    if not isinstance(value, str):
        return None
    cleaned = value.strip()
    if not cleaned:
        return None
    if cleaned.startswith(("http://schema.org/", "https://schema.org/")):
        return cleaned.rsplit("/", 1)[-1] or cleaned
    return cleaned


def _extract_first_dict(value: Any) -> dict[str, Any] | None:
    if isinstance(value, dict):
        return value
    if isinstance(value, list):
        for entry in value:
            if isinstance(entry, dict):
                return entry
    return None


def _is_instock_availability(value: Any) -> bool:
    return isinstance(value, str) and "instock" in value.lower()


def _offer_has_price(offer: Mapping[str, Any]) -> bool:
    return offer.get("price") is not None or offer.get("lowPrice") is not None


def _select_best_offer(raw_offers: Any) -> dict[str, Any] | None:
    """Pick the best Offer/AggregateOffer dict, preferring in-stock priced offers."""
    if isinstance(raw_offers, dict):
        return raw_offers
    if not isinstance(raw_offers, list):
        return None
    offer_dicts = [entry for entry in raw_offers if isinstance(entry, dict)]
    if not offer_dicts:
        return None
    for offer in offer_dicts:
        if _is_instock_availability(offer.get("availability")) and _offer_has_price(offer):
            return offer
    for offer in offer_dicts:
        if _is_instock_availability(offer.get("availability")):
            return offer
    for offer in offer_dicts:
        if _offer_has_price(offer):
            return offer
    return offer_dicts[0]


def _variant_is_instock(variant: Mapping[str, Any]) -> bool:
    if _is_instock_availability(variant.get("availability")):
        return True
    raw_offers = variant.get("offers")
    if isinstance(raw_offers, dict):
        return _is_instock_availability(raw_offers.get("availability"))
    if isinstance(raw_offers, list):
        return any(
            isinstance(offer, dict) and _is_instock_availability(offer.get("availability"))
            for offer in raw_offers
        )
    return False


def _is_missing_field(value: Any) -> bool:
    if value is None:
        return True
    if isinstance(value, str):
        return not value.strip()
    if isinstance(value, (list, dict)):
        return len(value) == 0
    return False


def _unwrap_product_group(node: dict[str, Any]) -> dict[str, Any]:
    """Build 1 Product-compatible dict from a Schema.org ProductGroup + hasVariant list."""
    raw_variants = node.get("hasVariant")
    if not isinstance(raw_variants, list):
        return dict(node)
    variants = [entry for entry in raw_variants if isinstance(entry, dict)]
    if not variants:
        return dict(node)

    representative = next(
        (variant for variant in variants if _variant_is_instock(variant)),
        variants[0],
    )
    merged: dict[str, Any] = dict(node)
    for key in ("offers", "sku", "mpn", "gtin", "gtin13", "gtin14", "gtin8", "image", "url"):
        if _is_missing_field(merged.get(key)) and not _is_missing_field(representative.get(key)):
            merged[key] = representative[key]
    if _is_missing_field(merged.get("name")) and not _is_missing_field(representative.get("name")):
        merged["name"] = representative["name"]
    return merged


def _flatten_jsonld_entity(node: dict[str, Any]) -> dict[str, Any]:
    """Non-destructively attach common Schema.org convenience keys while preserving nested data."""
    norm_types = {norm for _, norm in _extract_raw_and_norm_types(node.get("@type"))}
    base = _unwrap_product_group(node) if "productgroup" in norm_types else node
    entity: dict[str, Any] = dict(base)

    offer = _select_best_offer(base.get("offers"))
    if offer is not None:
        if "price" not in entity or entity["price"] is None:
            raw_price = offer.get("price")
            if raw_price is None:
                raw_price = offer.get("lowPrice")
            if raw_price is not None:
                entity["price"] = raw_price
        if offer.get("priceCurrency") is not None:
            if "currency" not in entity:
                entity["currency"] = offer["priceCurrency"]
            if "priceCurrency" not in entity:
                entity["priceCurrency"] = offer["priceCurrency"]
        if "availability" not in entity:
            avail = _strip_schema_org_uri(offer.get("availability"))
            if avail is not None:
                entity["availability"] = avail

    brand_obj = _extract_first_dict(base.get("brand"))
    if (
        brand_obj is not None
        and "brand_name" not in entity
        and isinstance(brand_obj.get("name"), str)
        and brand_obj["name"].strip()
    ):
        entity["brand_name"] = brand_obj["name"].strip()

    org = _extract_first_dict(base.get("hiringOrganization"))
    if org is not None and "company" not in entity and isinstance(org.get("name"), str):
        entity["company"] = org["name"]

    job_loc = _extract_first_dict(base.get("jobLocation"))
    if job_loc is not None and "location" not in entity:
        addr = _extract_first_dict(job_loc.get("address"))
        if addr is not None:
            parts = [
                str(addr[k]).strip()
                for k in ("addressLocality", "addressRegion", "addressCountry")
                if isinstance(addr.get(k), str) and str(addr[k]).strip()
            ]
            if parts:
                entity["location"] = ", ".join(parts)
        elif isinstance(job_loc.get("name"), str) and job_loc["name"].strip():
            entity["location"] = job_loc["name"].strip()

    base_salary = _extract_first_dict(base.get("baseSalary"))
    if base_salary is not None and "salary" not in entity:
        currency = str(base_salary.get("currency") or "").strip()
        val_obj = _extract_first_dict(base_salary.get("value"))
        if val_obj is not None:
            if val_obj.get("value") is not None:
                entity["salary"] = f"{currency} {val_obj['value']}".strip()
            elif val_obj.get("minValue") is not None and val_obj.get("maxValue") is not None:
                entity["salary"] = (
                    f"{currency} {val_obj['minValue']}-{val_obj['maxValue']}".strip()
                )

    agg_rating = _extract_first_dict(base.get("aggregateRating"))
    if (
        agg_rating is not None
        and "rating" not in entity
        and agg_rating.get("ratingValue") is not None
    ):
        entity["rating"] = agg_rating["ratingValue"]

    if "image_url" not in entity and "image" in base:
        raw_img = base["image"]
        if isinstance(raw_img, str) and raw_img.strip():
            entity["image_url"] = raw_img.strip()
        elif isinstance(raw_img, dict) and isinstance(raw_img.get("url"), str):
            entity["image_url"] = raw_img["url"]
        elif isinstance(raw_img, list) and raw_img:
            first_img = raw_img[0]
            if isinstance(first_img, str) and first_img.strip():
                entity["image_url"] = first_img.strip()
            elif isinstance(first_img, dict) and isinstance(first_img.get("url"), str):
                entity["image_url"] = first_img["url"]

    return entity


def _walk_jsonld_entities(
    node: Any,
    *,
    requested_types: frozenset[str],
    depth: int,
    budget: list[int],
    out: list[dict[str, Any]],
) -> None:
    if depth > _MAX_JSON_DEPTH or budget[0] >= _MAX_JSON_NODES:
        return
    budget[0] += 1

    if isinstance(node, list):
        for item in node:
            _walk_jsonld_entities(
                item,
                requested_types=requested_types,
                depth=depth + 1,
                budget=budget,
                out=out,
            )
        return

    if not isinstance(node, dict):
        return

    graph = node.get("@graph")
    if isinstance(graph, (list, dict)):
        _walk_jsonld_entities(
            graph,
            requested_types=requested_types,
            depth=depth + 1,
            budget=budget,
            out=out,
        )

    raw_and_norm = _extract_raw_and_norm_types(node.get("@type"))
    norm_types = {norm for _, norm in raw_and_norm}

    if "itemlist" in norm_types or (
        "itemListElement" in node and isinstance(node.get("itemListElement"), (list, dict))
    ):
        elements = node.get("itemListElement")
        iter_elems: Iterable[Any]
        if isinstance(elements, list):
            iter_elems = elements
        elif isinstance(elements, dict):
            iter_elems = (elements,)
        else:
            iter_elems = ()
        for elem in iter_elems:
            if not isinstance(elem, dict):
                continue
            inner = elem.get("item")
            if isinstance(inner, dict):
                merged = dict(inner)
                for fallback_key in ("url", "name", "position"):
                    if fallback_key not in merged and elem.get(fallback_key) is not None:
                        merged[fallback_key] = elem[fallback_key]
                _walk_jsonld_entities(
                    merged,
                    requested_types=requested_types,
                    depth=depth + 1,
                    budget=budget,
                    out=out,
                )
            else:
                _walk_jsonld_entities(
                    elem,
                    requested_types=requested_types,
                    depth=depth + 1,
                    budget=budget,
                    out=out,
                )

    main_entity = node.get("mainEntity")
    if isinstance(main_entity, (list, dict)):
        _walk_jsonld_entities(
            main_entity,
            requested_types=requested_types,
            depth=depth + 1,
            budget=budget,
            out=out,
        )

    if requested_types:
        effective_types = norm_types | ({"product"} if "productgroup" in norm_types else set())
        if effective_types & requested_types:
            out.append(_flatten_jsonld_entity(node))
        return

    if not norm_types:
        return
    if norm_types.issubset(_METADATA_BLOCKLIST):
        return
    out.append(_flatten_jsonld_entity(node))


def extract_json_ld_entities(
    html: str,
    *,
    schema_types: Sequence[str] = (),
) -> list[dict[str, Any]]:
    """Extract content entities from <script type='application/ld+json'> blocks."""
    requested = frozenset(
        norm
        for raw in schema_types
        if (parsed := _normalize_schema_type(raw)) is not None
        for _, norm in (parsed,)
    )
    entities: list[dict[str, Any]] = []
    budget = [0]
    for attrs, raw_text in _collect_inline_scripts(html, mode="json_ld"):
        script_type = attrs.get("type", "").split(";", 1)[0].strip().lower()
        if script_type != "application/ld+json":
            continue
        cleaned = _clean_jsonld_text(raw_text)
        if not cleaned:
            continue
        try:
            payload: Any = json.loads(cleaned)
        except (json.JSONDecodeError, RecursionError, ValueError):
            continue
        _walk_jsonld_entities(
            payload,
            requested_types=requested,
            depth=0,
            budget=budget,
            out=entities,
        )
        if budget[0] >= _MAX_JSON_NODES:
            break
    return entities


def _is_nuxt_devalue_array(payload: Any) -> bool:
    """Detect Nuxt 3 flat devalue arrays (non-dict elements or indexed ref tables)."""
    if not isinstance(payload, list):
        return False
    if not payload:
        return True
    return any(not isinstance(elem, dict) for elem in payload)


def extract_script_id_json(html: str, script_id: str) -> Any | None:
    """Parse JSON from <script id='{script_id}'>, skipping Nuxt 3 devalue arrays."""
    if not script_id:
        return None
    for _, raw_text in _collect_inline_scripts(
        html, mode="script_id", target_script_id=script_id
    ):
        try:
            payload: Any = json.loads(raw_text)
        except (json.JSONDecodeError, RecursionError, ValueError):
            return None
        if not isinstance(payload, (dict, list)) or _is_nuxt_devalue_array(payload):
            return None
        return payload
    return None


def _extract_balanced_json_literal(text: str, start: int) -> str | None:
    """Scan a balanced {...} or [...] JSON literal while respecting strings and escapes."""
    if start >= len(text):
        return None
    opening = text[start]
    if opening == "{":
        closing = "}"
    elif opening == "[":
        closing = "]"
    else:
        return None

    depth = 0
    in_string = False
    escaped = False

    for idx in range(start, len(text)):
        ch = text[idx]
        if in_string:
            if escaped:
                escaped = False
            elif ch == "\\":
                escaped = True
            elif ch == '"':
                in_string = False
            continue

        if ch == '"':
            in_string = True
        elif ch == opening:
            depth += 1
        elif ch == closing:
            depth -= 1
            if depth == 0:
                return text[start : idx + 1]
    return None


def extract_window_var_json(html: str, var_name: str) -> Any | None:
    """Locate window/self.<var_name> = <JSON literal> via balanced-brace scanning."""
    if not var_name:
        return None
    escaped = re.escape(var_name)
    assign_re = re.compile(
        rf"(?<![A-Za-z0-9_$])(?:window|self)"
        rf"(?:\.{escaped}|\[\s*['\"]{escaped}['\"]\s*\])\s*=(?!=)"
    )
    for _, raw_text in _collect_inline_scripts(
        html, mode="window_var", target_var_name=var_name
    ):
        for match in assign_re.finditer(raw_text):
            pos = match.end()
            while pos < len(raw_text) and raw_text[pos].isspace():
                pos += 1
            literal = _extract_balanced_json_literal(raw_text, pos)
            if literal is None:
                continue
            try:
                payload: Any = json.loads(literal)
            except (json.JSONDecodeError, RecursionError, ValueError):
                continue
            if isinstance(payload, (dict, list)) and not _is_nuxt_devalue_array(payload):
                return payload
    return None


def extract_embedded_state_payload(html: str, config: EmbeddedStateConfig) -> Any | None:
    """Extract structured JSON payload from HTML according to EmbeddedStateConfig."""
    if config.kind == EmbeddedStateKind.JSON_LD:
        entities = extract_json_ld_entities(html, schema_types=config.schema_types)
        return entities if entities else None
    if config.kind == EmbeddedStateKind.SCRIPT_ID and config.script_id:
        return extract_script_id_json(html, config.script_id)
    if config.kind == EmbeddedStateKind.WINDOW_VAR and config.window_var:
        return extract_window_var_json(html, config.window_var)
    return None


def serialize_embedded_state_selector_yaml(spec: SelectorConfig) -> str:
    """Serialize a static_html embedded_state SelectorConfig to canonical YAML via stdlib."""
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


def _matching_paths(
    items: Sequence[Mapping[str, Any]],
    candidate_paths: Sequence[str],
    *,
    validator: Any | None = None,
) -> tuple[str, ...]:
    matched: list[str] = []
    for path in candidate_paths:
        values = [
            val
            for item in items
            if (val := extract_json_path(item, path)) is not None
        ]
        if not values:
            continue
        if validator is not None and not validator(values):
            continue
        matched.append(path)
    return tuple(matched)


def _has_non_blank_str(values: Sequence[Any]) -> bool:
    return any(isinstance(v, str) and bool(v.strip()) for v in values)


def _has_url_value(values: Sequence[Any]) -> bool:
    return any(
        isinstance(v, str) and v.strip().startswith(("http://", "https://", "/"))
        for v in values
    )


def _has_date_value(values: Sequence[Any]) -> bool:
    return any(parse_datetime_utc(v) is not None for v in values)


def _has_price_value(values: Sequence[Any]) -> bool:
    return any(coerce_extracted_field(v, ExtractionFieldType.PRICE) is not None for v in values)


def _has_number_value(values: Sequence[Any]) -> bool:
    return any(coerce_extracted_field(v, ExtractionFieldType.NUMBER) is not None for v in values)


def _draft_jsonld_selector(
    items: Sequence[dict[str, Any]],
    *,
    embedded_state: EmbeddedStateConfig,
    preset: ExtractionPreset,
    fields_spec: Sequence[ExtractionFieldSpec],
) -> tuple[SelectorConfig, ExtractionPreset, tuple[ExtractionFieldSpec, ...]]:
    sample = items[:_SAMPLE_LIMIT]
    fields: dict[str, FieldSelector] = {}
    extra_fields: dict[str, FieldSelector] = {}

    id_paths = _matching_paths(
        sample,
        (
            "json:$.sku",
            "json:$.productID",
            "json:$.productGroupID",
            "json:$.identifier.value",
            "json:$.identifier",
            "json:$.id",
            "json:$.@id",
        ),
        validator=lambda vals: any(
            isinstance(v, (str, int)) and not isinstance(v, bool) and str(v).strip()
            for v in vals
        ),
    )
    if id_paths:
        fields["external_id"] = FieldSelector(expr=id_paths, transform="to_str")

    title_paths = _matching_paths(
        sample,
        ("json:$.title", "json:$.headline", "json:$.name"),
        validator=_has_non_blank_str,
    )
    if title_paths:
        fields["title"] = FieldSelector(expr=title_paths, transform="strip")

    body_paths = _matching_paths(
        sample,
        ("json:$.articleBody", "json:$.description", "json:$.body", "json:$.summary"),
        validator=_has_non_blank_str,
    )
    if body_paths:
        sample_bodies = [
            extract_json_path(item, body_paths[0])
            for item in sample
        ]
        has_html = any(isinstance(v, str) and "<" in v and ">" in v for v in sample_bodies)
        fields["body"] = FieldSelector(
            expr=body_paths,
            transform="strip_html" if has_html else "strip",
        )
    elif title_paths:
        fields["body"] = FieldSelector(expr=title_paths, transform="strip")

    url_paths = _matching_paths(
        sample,
        ("json:$.url", "json:$.mainEntityOfPage.@id", "json:$.mainEntityOfPage"),
        validator=_has_url_value,
    )
    if url_paths:
        fields["canonical_url"] = FieldSelector(
            expr=url_paths, transform="resolve_relative_url"
        )

    date_paths = _matching_paths(
        sample,
        ("json:$.datePublished", "json:$.datePosted", "json:$.dateCreated", "json:$.published_at"),
        validator=_has_date_value,
    )
    if date_paths:
        fields["published_at"] = FieldSelector(
            expr=date_paths, transform="parse_iso_or_fuzzy_utc"
        )

    author_paths = _matching_paths(
        sample,
        ("json:$.author.name", "json:$.author[0].name", "json:$.author"),
        validator=_has_non_blank_str,
    )
    if author_paths:
        fields["author_handle"] = FieldSelector(expr=author_paths, transform="strip")

    rating_paths = _matching_paths(
        sample,
        ("json:$.aggregateRating.ratingValue", "json:$.rating"),
        validator=_has_number_value,
    )
    if rating_paths:
        fields["rating"] = FieldSelector(expr=rating_paths, transform="to_float")

    extra_candidates: tuple[tuple[str, tuple[str, ...], Any], ...] = (
        (
            "price",
            (
                "json:$.price",
                "json:$.offers.price",
                "json:$.offers.lowPrice",
                "json:$.offers[0].price",
                "json:$.offers[0].lowPrice",
            ),
            _has_price_value,
        ),
        (
            "currency",
            (
                "json:$.currency",
                "json:$.priceCurrency",
                "json:$.offers.priceCurrency",
                "json:$.offers[0].priceCurrency",
            ),
            _has_non_blank_str,
        ),
        ("availability", ("json:$.availability", "json:$.offers.availability"), _has_non_blank_str),
        ("sku", ("json:$.sku",), _has_non_blank_str),
        ("brand", ("json:$.brand.name", "json:$.brand_name", "json:$.brand"), _has_non_blank_str),
        ("image_url", ("json:$.image_url", "json:$.image"), _has_url_value),
        ("company", ("json:$.hiringOrganization.name", "json:$.company"), _has_non_blank_str),
        ("location", ("json:$.location",), _has_non_blank_str),
        ("salary", ("json:$.salary",), _has_non_blank_str),
        (
            "employment_type",
            ("json:$.employmentType", "json:$.employment_type"),
            _has_non_blank_str,
        ),
        ("category", ("json:$.articleSection", "json:$.category"), _has_non_blank_str),
    )
    for extra_name, paths, predicate in extra_candidates:
        if len(extra_fields) >= _MAX_EXTRA_FIELDS:
            break
        matched = _matching_paths(sample, paths, validator=predicate)
        if matched:
            extra_fields[extra_name] = FieldSelector(expr=matched)

    if preset == ExtractionPreset.ARTICLE and "summary" not in extra_fields:
        summary_paths = _matching_paths(
            sample, ("json:$.description", "json:$.summary"), validator=_has_non_blank_str
        )
        if summary_paths:
            extra_fields["summary"] = FieldSelector(expr=summary_paths, transform="strip")

    _wire_requested_extra_fields(sample, fields_spec, extra_fields)

    spec = SelectorConfig(
        version="1.0.0",
        connector_type=ConnectorType.STATIC_HTML,
        tier=ConnectorTier.STATIC_HTML,
        engine=ParserEngine.PARSEL_HTML,
        item_selector="json:$",
        embedded_state=embedded_state,
        fields=fields,
        extra_fields=extra_fields,
    )

    inferred_preset, inferred_fields = _infer_effective_schema(
        sample=sample,
        fields=fields,
        extra_fields=extra_fields,
        requested_preset=preset,
        requested_fields=fields_spec,
        schema_types=embedded_state.schema_types,
    )
    return spec, inferred_preset, inferred_fields


def _wire_requested_extra_fields(
    sample: Sequence[Mapping[str, Any]],
    requested_fields: Sequence[ExtractionFieldSpec],
    extra_fields: dict[str, FieldSelector],
) -> None:
    if not requested_fields:
        return
    key_map: dict[str, str] = {}
    for item in sample:
        for key in item:
            if isinstance(key, str) and _SAFE_JSON_KEY_RE.match(key):
                snake = _to_snake_name(key)
                if snake and snake not in key_map:
                    key_map[snake] = key

    for spec in requested_fields:
        if resolve_core_field(spec.name) is not None or spec.name in extra_fields:
            continue
        orig_key = key_map.get(spec.name)
        if orig_key is not None:
            extra_fields[spec.name] = FieldSelector(expr=(f"json:$.{orig_key}",))


def _infer_effective_schema(
    *,
    sample: Sequence[Mapping[str, Any]],
    fields: Mapping[str, FieldSelector],
    extra_fields: Mapping[str, FieldSelector],
    requested_preset: ExtractionPreset,
    requested_fields: Sequence[ExtractionFieldSpec],
    schema_types: Sequence[str] = (),
) -> tuple[ExtractionPreset, tuple[ExtractionFieldSpec, ...]]:
    if requested_preset != ExtractionPreset.MENTION or requested_fields:
        return requested_preset, tuple(requested_fields)

    norm_types = {t.lower() for t in schema_types}
    if (norm_types & {"product", "productgroup"}) or (
        "title" in fields and "price" in extra_fields
    ):
        return ExtractionPreset.PRODUCT, ()
    if "jobposting" in norm_types or ("title" in fields and "company" in extra_fields):
        return ExtractionPreset.JOB, ()
    if norm_types & {"article", "newsarticle", "blogposting", "techarticle", "report"}:
        return ExtractionPreset.ARTICLE, ()

    if "published_at" in fields:
        date_expr = fields["published_at"].expr[0]
        dated = sum(
            1
            for item in sample
            if parse_datetime_utc(extract_json_path(item, date_expr)) is not None
        )
        if sample and (len(sample) - dated) / len(sample) <= 0.15:
            return ExtractionPreset.MENTION, ()
        if "title" in fields:
            return ExtractionPreset.ARTICLE, ()

    custom_specs: list[ExtractionFieldSpec] = [
        ExtractionFieldSpec(
            name="url",
            field_type=ExtractionFieldType.URL,
            required=True,
            description="Canonical item URL",
        )
    ]
    if "title" in fields:
        custom_specs.append(
            ExtractionFieldSpec(
                name="title",
                field_type=ExtractionFieldType.STRING,
                required=True,
                description="Item title",
            )
        )
    for extra_name in extra_fields:
        if len(custom_specs) >= 16 or not _VALID_FIELD_NAME_RE.match(extra_name):
            break
        custom_specs.append(
            ExtractionFieldSpec(
                name=extra_name,
                field_type=ExtractionFieldType.STRING,
                required=False,
            )
        )
    return ExtractionPreset.CUSTOM, tuple(custom_specs)


def _draft_hydration_selector(
    *,
    item_selector: str,
    items: tuple[dict[str, Any], ...],
    base_url: str,
    embedded_state: EmbeddedStateConfig,
    preset: ExtractionPreset,
    fields_spec: Sequence[ExtractionFieldSpec],
) -> tuple[SelectorConfig, ExtractionPreset, tuple[ExtractionFieldSpec, ...]]:
    synthetic_resp = CapturedJsonResponse(
        url=base_url,
        status_code=200,
        content_type="application/json",
        body="{}",
    )
    xhr_candidate = XhrCandidate(
        url=base_url,
        item_selector=item_selector,
        items=items,
        score=0.0,
        source_response=synthetic_resp,
    )
    json_spec, inferred_preset, inferred_fields = draft_json_api_selector(
        xhr_candidate,
        source_url=base_url,
        requested_preset=preset,
    )
    extra_fields = dict(json_spec.extra_fields)
    _wire_requested_extra_fields(items[:_SAMPLE_LIMIT], fields_spec, extra_fields)

    spec = SelectorConfig(
        version="1.0.0",
        connector_type=ConnectorType.STATIC_HTML,
        tier=ConnectorTier.STATIC_HTML,
        engine=ParserEngine.PARSEL_HTML,
        item_selector=item_selector,
        embedded_state=embedded_state,
        fields=dict(json_spec.fields),
        extra_fields=extra_fields,
    )
    if preset != ExtractionPreset.MENTION or fields_spec:
        return spec, preset, tuple(fields_spec)
    return spec, inferred_preset, inferred_fields


def _default_embedded_contract(source_id: str) -> DataContract:
    return DataContract(
        source_id=source_id,
        field_rules=(
            FieldRule(
                field_name="external_id",
                expected_type=ExpectedFieldType.STR,
                required=True,
                max_null_rate=0.0,
            ),
            FieldRule(
                field_name="canonical_url",
                expected_type=ExpectedFieldType.URL,
                required=True,
                max_null_rate=0.0,
            ),
            FieldRule(
                field_name="published_at",
                expected_type=ExpectedFieldType.DATETIME_UTC,
                required=False,
                max_null_rate=0.15,
            ),
            FieldRule(
                field_name="body",
                expected_type=ExpectedFieldType.STR,
                required=True,
                max_null_rate=0.0,
                min_value=1,
            ),
        ),
        volume_rule=VolumeRule(allow_zero_items=False),
    )


def _verify_embedded_candidate(
    *,
    html: str,
    source_id: str,
    base_url: str,
    spec: SelectorConfig,
    effective_preset: ExtractionPreset,
    effective_fields: tuple[ExtractionFieldSpec, ...],
    allow_single_entity: bool,
) -> bool:
    from faramir.connectors.static_html.parser import StaticHtmlParser

    now = datetime.now(UTC)
    doc = RawDocument(
        url=base_url,
        status_code=200,
        content_type="text/html",
        body=html,
        fetched_at=now,
    )
    source = SourceConfig(
        source_id=source_id,
        connector_type=ConnectorType.STATIC_HTML,
        base_url=base_url,
        preset=effective_preset,
        fields=effective_fields,
    )
    parsed = tuple(StaticHtmlParser().parse(doc, source, spec))
    min_required = 1 if allow_single_entity else 2
    if len(parsed) < min_required:
        return False
    if len(parsed) >= 3:
        unique_urls = {
            m.canonical_url.split("#", 1)[0]
            for m in parsed
            if isinstance(m.canonical_url, str) and m.canonical_url.strip()
        }
        if len(unique_urls) < max(2, int(len(parsed) * 0.5)):
            return False

    contract = _default_embedded_contract(source_id)
    baseline = VolumeBaseline(
        source_id=source_id,
        window_days=contract.volume_rule.window_days,
    )
    report = DataContractValidator(clock=lambda: now).validate(
        parsed,
        contract,
        baseline,
        extraction_schema=resolve_extraction_schema(source),
    )
    return report.passed


def _group_jsonld_entities(
    entities: Sequence[dict[str, Any]],
    preset: ExtractionPreset,
) -> list[tuple[tuple[str, ...], list[dict[str, Any]]]]:
    by_type: dict[str, tuple[str, list[dict[str, Any]]]] = {}
    for entity in entities:
        raw_and_norm = _extract_raw_and_norm_types(entity.get("@type"))
        non_meta = [(raw, norm) for raw, norm in raw_and_norm if norm not in _METADATA_BLOCKLIST]
        if not non_meta:
            continue
        display_name, norm_name = non_meta[0]
        if norm_name not in by_type:
            by_type[norm_name] = (display_name, [])
        by_type[norm_name][1].append(entity)

    preferred = _PRESET_JSONLD_TYPES.get(preset, ())
    ordered_keys: list[str] = []
    for pref in preferred:
        if pref in by_type and pref not in ordered_keys:
            ordered_keys.append(pref)
    remaining = sorted(
        (k for k in by_type if k not in ordered_keys),
        key=lambda k: (-len(by_type[k][1]), k),
    )
    ordered_keys.extend(remaining)
    result: list[tuple[tuple[str, ...], list[dict[str, Any]]]] = []
    for key in ordered_keys:
        display_name, group = by_type[key]
        schema_tuple: tuple[str, ...] = (
            ("ProductGroup", "Product") if key == "productgroup" else (display_name,)
        )
        result.append((schema_tuple, group))
    return result


def discover_embedded_state_with_schema(
    html: str,
    *,
    source_id: str,
    base_url: str,
    preset: ExtractionPreset,
    fields: Sequence[ExtractionFieldSpec] = (),
) -> tuple[SelectorConfig, str, str, ExtractionPreset, tuple[ExtractionFieldSpec, ...]] | None:
    """Discover and verify a Tier 0 embedded-state candidate along with effective schema."""
    if not html or not html.strip():
        return None

    # 1. JSON-LD content entities
    jsonld_entities = extract_json_ld_entities(html)
    for schema_types, group_items in _group_jsonld_entities(jsonld_entities, preset):
        embedded_cfg = EmbeddedStateConfig(
            kind=EmbeddedStateKind.JSON_LD,
            schema_types=schema_types,
        )
        spec, eff_preset, eff_fields = _draft_jsonld_selector(
            group_items,
            embedded_state=embedded_cfg,
            preset=preset,
            fields_spec=fields,
        )
        allow_single = (
            len(group_items) == 1
            and eff_preset in (ExtractionPreset.PRODUCT, ExtractionPreset.JOB)
        )
        if len(group_items) < 2 and not allow_single:
            continue
        if _verify_embedded_candidate(
            html=html,
            source_id=source_id,
            base_url=base_url,
            spec=spec,
            effective_preset=eff_preset,
            effective_fields=eff_fields,
            allow_single_entity=allow_single,
        ):
            spec_yaml = serialize_embedded_state_selector_yaml(spec)
            return spec, spec_yaml, EmbeddedStateKind.JSON_LD.value, eff_preset, eff_fields

    # 2. #__NEXT_DATA__ script JSON
    next_payload = extract_script_id_json(html, "__NEXT_DATA__")
    if next_payload is not None:
        result = _try_hydration_payload(
            html=html,
            payload=next_payload,
            source_id=source_id,
            base_url=base_url,
            embedded_cfg=EmbeddedStateConfig(
                kind=EmbeddedStateKind.SCRIPT_ID,
                script_id="__NEXT_DATA__",
            ),
            kind_label="script_id:__NEXT_DATA__",
            preset=preset,
            fields=fields,
        )
        if result is not None:
            return result

    # 2b. Generic <script id="..." type="application/json"> catalog/state blocks
    ranked_json_scripts: list[tuple[float, str, str, tuple[dict[str, Any], ...]]] = []
    for attrs, raw_text in _collect_inline_scripts(html, mode="json_script_id"):
        sid = attrs.get("id", "").strip()
        if not sid or _SAFE_SCRIPT_ID_RE.fullmatch(sid) is None:
            continue
        try:
            payload: Any = json.loads(raw_text)
        except (json.JSONDecodeError, RecursionError, ValueError):
            continue
        if not isinstance(payload, (dict, list)) or _is_nuxt_devalue_array(payload):
            continue
        arrays = _find_object_arrays(payload)
        for item_selector, dict_items in arrays:
            if len(dict_items) < 2:
                continue
            arr_score = _score_candidate_array(
                response_url=base_url,
                page_url=base_url,
                items=dict_items,
            )
            if arr_score > 0.0:
                ranked_json_scripts.append((arr_score, sid, item_selector, dict_items))

    ranked_json_scripts.sort(key=lambda entry: (-entry[0], entry[1], entry[2]))
    for _, sid, item_selector, dict_items in ranked_json_scripts[:6]:
        embedded_cfg = EmbeddedStateConfig(
            kind=EmbeddedStateKind.SCRIPT_ID,
            script_id=sid,
        )
        spec, eff_preset, eff_fields = _draft_hydration_selector(
            item_selector=item_selector,
            items=dict_items,
            base_url=base_url,
            embedded_state=embedded_cfg,
            preset=preset,
            fields_spec=fields,
        )
        if _verify_embedded_candidate(
            html=html,
            source_id=source_id,
            base_url=base_url,
            spec=spec,
            effective_preset=eff_preset,
            effective_fields=eff_fields,
            allow_single_entity=False,
        ):
            spec_yaml = serialize_embedded_state_selector_yaml(spec)
            return spec, spec_yaml, f"script_id:{sid}", eff_preset, eff_fields

    # 3. window.__INITIAL_STATE__ / __PRELOADED_STATE__ / __APOLLO_STATE__
    for var_name in _WINDOW_STATE_VARS:
        win_payload = extract_window_var_json(html, var_name)
        if win_payload is None:
            continue
        result = _try_hydration_payload(
            html=html,
            payload=win_payload,
            source_id=source_id,
            base_url=base_url,
            embedded_cfg=EmbeddedStateConfig(
                kind=EmbeddedStateKind.WINDOW_VAR,
                window_var=var_name,
            ),
            kind_label=f"window_var:{var_name}",
            preset=preset,
            fields=fields,
        )
        if result is not None:
            return result

    return None


def _try_hydration_payload(
    *,
    html: str,
    payload: Any,
    source_id: str,
    base_url: str,
    embedded_cfg: EmbeddedStateConfig,
    kind_label: str,
    preset: ExtractionPreset,
    fields: Sequence[ExtractionFieldSpec],
) -> tuple[SelectorConfig, str, str, ExtractionPreset, tuple[ExtractionFieldSpec, ...]] | None:
    arrays = _find_object_arrays(payload)
    if not arrays:
        return None
    ranked = sorted(
        arrays,
        key=lambda pair: (
            -_score_candidate_array(
                response_url=base_url,
                page_url=base_url,
                items=pair[1],
            ),
            pair[0],
        ),
    )
    for item_selector, dict_items in ranked[:3]:
        if len(dict_items) < 2:
            continue
        spec, eff_preset, eff_fields = _draft_hydration_selector(
            item_selector=item_selector,
            items=dict_items,
            base_url=base_url,
            embedded_state=embedded_cfg,
            preset=preset,
            fields_spec=fields,
        )
        if _verify_embedded_candidate(
            html=html,
            source_id=source_id,
            base_url=base_url,
            spec=spec,
            effective_preset=eff_preset,
            effective_fields=eff_fields,
            allow_single_entity=False,
        ):
            spec_yaml = serialize_embedded_state_selector_yaml(spec)
            return spec, spec_yaml, kind_label, eff_preset, eff_fields
    return None


def discover_embedded_state_candidate(
    html: str,
    *,
    source_id: str,
    base_url: str,
    preset: ExtractionPreset,
    fields: Sequence[ExtractionFieldSpec] = (),
) -> tuple[SelectorConfig, str, str] | None:
    """Discover and verify a Tier 0 embedded JSON-LD or hydration state SelectorConfig."""
    found = discover_embedded_state_with_schema(
        html,
        source_id=source_id,
        base_url=base_url,
        preset=preset,
        fields=fields,
    )
    if found is None:
        return None
    spec, spec_yaml, kind_label, _, _ = found
    return spec, spec_yaml, kind_label
