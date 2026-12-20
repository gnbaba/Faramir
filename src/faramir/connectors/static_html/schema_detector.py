from __future__ import annotations

import json
import re
from collections.abc import Iterable
from typing import Any

from parsel import Selector

from faramir.domain.schemas import (
    ExtractionFieldSpec,
    ExtractionFieldType,
    ExtractionPreset,
    PresetSuggestion,
)

_MAX_SCRIPT_TAGS = 32
_MAX_SCRIPT_BYTES = 256 * 1024
_MAX_JSON_DEPTH = 16
_MAX_JSON_NODES = 500
_MAX_MICRODATA_ITEMS = 100

_PAGE_CONTAINER_TYPES: frozenset[str] = frozenset(
    {
        "webpage",
        "collectionpage",
        "searchresultspage",
        "itempage",
    }
)

_IGNORED_CHROME_TYPES: frozenset[str] = frozenset(
    {
        "website",
        "webpage",
        "collectionpage",
        "searchresultspage",
        "itempage",
        "organization",
        "person",
        "breadcrumblist",
        "searchaction",
        "imageobject",
        "listitem",
        "itemlist",
        "offer",
        "aggregateoffer",
    }
)

_OPENGRAPH_TYPE_MAP: dict[str, str] = {
    "product": "Product",
    "product.item": "Product",
    "article": "Article",
    "news": "Article",
}

_COMMENT_OPEN_RE = re.compile(r"^\s*(?://\s*)?<!--\s*")
_COMMENT_CLOSE_RE = re.compile(r"\s*(?://\s*)?-->\s*$")
_CDATA_OPEN_RE = re.compile(r"^\s*(?://\s*)?<!\[CDATA\[\s*")
_CDATA_CLOSE_RE = re.compile(r"\s*(?://\s*)?\]\]>\s*$")

_EVENT_FIELDS: tuple[ExtractionFieldSpec, ...] = (
    ExtractionFieldSpec(name="title", field_type=ExtractionFieldType.STRING, required=True),
    ExtractionFieldSpec(name="url", field_type=ExtractionFieldType.URL, required=True),
    ExtractionFieldSpec(name="start_date", field_type=ExtractionFieldType.DATE),
    ExtractionFieldSpec(name="end_date", field_type=ExtractionFieldType.DATE),
    ExtractionFieldSpec(name="location", field_type=ExtractionFieldType.STRING),
    ExtractionFieldSpec(name="organizer", field_type=ExtractionFieldType.STRING),
    ExtractionFieldSpec(name="price", field_type=ExtractionFieldType.PRICE),
)

_RECIPE_FIELDS: tuple[ExtractionFieldSpec, ...] = (
    ExtractionFieldSpec(name="title", field_type=ExtractionFieldType.STRING, required=True),
    ExtractionFieldSpec(name="url", field_type=ExtractionFieldType.URL, required=True),
    ExtractionFieldSpec(name="prep_time", field_type=ExtractionFieldType.STRING),
    ExtractionFieldSpec(name="cook_time", field_type=ExtractionFieldType.STRING),
    ExtractionFieldSpec(name="servings", field_type=ExtractionFieldType.STRING),
    ExtractionFieldSpec(name="rating", field_type=ExtractionFieldType.NUMBER),
    ExtractionFieldSpec(name="ingredients", field_type=ExtractionFieldType.LIST),
)

_REAL_ESTATE_FIELDS: tuple[ExtractionFieldSpec, ...] = (
    ExtractionFieldSpec(name="title", field_type=ExtractionFieldType.STRING, required=True),
    ExtractionFieldSpec(name="url", field_type=ExtractionFieldType.URL, required=True),
    ExtractionFieldSpec(name="price", field_type=ExtractionFieldType.PRICE),
    ExtractionFieldSpec(name="address", field_type=ExtractionFieldType.STRING),
    ExtractionFieldSpec(name="floor_size", field_type=ExtractionFieldType.STRING),
    ExtractionFieldSpec(name="rooms", field_type=ExtractionFieldType.NUMBER),
)

_COURSE_FIELDS: tuple[ExtractionFieldSpec, ...] = (
    ExtractionFieldSpec(name="title", field_type=ExtractionFieldType.STRING, required=True),
    ExtractionFieldSpec(name="url", field_type=ExtractionFieldType.URL, required=True),
    ExtractionFieldSpec(name="provider", field_type=ExtractionFieldType.STRING),
    ExtractionFieldSpec(name="description", field_type=ExtractionFieldType.STRING),
    ExtractionFieldSpec(name="price", field_type=ExtractionFieldType.PRICE),
)

_SCHEMA_TYPE_MAP: dict[str, PresetSuggestion] = {
    "product": PresetSuggestion(
        label="Product Catalog",
        preset=ExtractionPreset.PRODUCT,
        detected_type="Product",
    ),
    "productcollection": PresetSuggestion(
        label="Product Catalog",
        preset=ExtractionPreset.PRODUCT,
        detected_type="ProductCollection",
    ),
    "jobposting": PresetSuggestion(
        label="Job Board",
        preset=ExtractionPreset.JOB,
        detected_type="JobPosting",
    ),
    "article": PresetSuggestion(
        label="Article / Changelog",
        preset=ExtractionPreset.ARTICLE,
        detected_type="Article",
    ),
    "newsarticle": PresetSuggestion(
        label="Article / Changelog",
        preset=ExtractionPreset.ARTICLE,
        detected_type="NewsArticle",
    ),
    "blogposting": PresetSuggestion(
        label="Article / Changelog",
        preset=ExtractionPreset.ARTICLE,
        detected_type="BlogPosting",
    ),
    "techarticle": PresetSuggestion(
        label="Article / Changelog",
        preset=ExtractionPreset.ARTICLE,
        detected_type="TechArticle",
    ),
    "report": PresetSuggestion(
        label="Article / Changelog",
        preset=ExtractionPreset.ARTICLE,
        detected_type="Report",
    ),
    "event": PresetSuggestion(
        label="Event",
        preset=ExtractionPreset.CUSTOM,
        fields=_EVENT_FIELDS,
        detected_type="Event",
    ),
    "musicevent": PresetSuggestion(
        label="Event",
        preset=ExtractionPreset.CUSTOM,
        fields=_EVENT_FIELDS,
        detected_type="MusicEvent",
    ),
    "businessevent": PresetSuggestion(
        label="Event",
        preset=ExtractionPreset.CUSTOM,
        fields=_EVENT_FIELDS,
        detected_type="BusinessEvent",
    ),
    "educationevent": PresetSuggestion(
        label="Event",
        preset=ExtractionPreset.CUSTOM,
        fields=_EVENT_FIELDS,
        detected_type="EducationEvent",
    ),
    "recipe": PresetSuggestion(
        label="Recipe",
        preset=ExtractionPreset.CUSTOM,
        fields=_RECIPE_FIELDS,
        detected_type="Recipe",
    ),
    "realestatelisting": PresetSuggestion(
        label="Real Estate Listing",
        preset=ExtractionPreset.CUSTOM,
        fields=_REAL_ESTATE_FIELDS,
        detected_type="RealEstateListing",
    ),
    "apartment": PresetSuggestion(
        label="Real Estate Listing",
        preset=ExtractionPreset.CUSTOM,
        fields=_REAL_ESTATE_FIELDS,
        detected_type="Apartment",
    ),
    "house": PresetSuggestion(
        label="Real Estate Listing",
        preset=ExtractionPreset.CUSTOM,
        fields=_REAL_ESTATE_FIELDS,
        detected_type="House",
    ),
    "residence": PresetSuggestion(
        label="Real Estate Listing",
        preset=ExtractionPreset.CUSTOM,
        fields=_REAL_ESTATE_FIELDS,
        detected_type="Residence",
    ),
    "course": PresetSuggestion(
        label="Course",
        preset=ExtractionPreset.CUSTOM,
        fields=_COURSE_FIELDS,
        detected_type="Course",
    ),
}


def _normalize_schema_type(raw: str) -> str | None:
    cleaned = raw.strip().rstrip("/#")
    if not cleaned:
        return None
    segment = cleaned.rsplit("#", 1)[-1] if "#" in cleaned else cleaned.rsplit("/", 1)[-1]
    if ":" in segment:
        segment = segment.rsplit(":", 1)[-1]
    segment = segment.strip()
    return segment.lower() if segment else None


def _extract_node_types(raw_type: Any) -> tuple[str, ...]:
    if isinstance(raw_type, str):
        norm = _normalize_schema_type(raw_type)
        return (norm,) if norm is not None else ()
    if isinstance(raw_type, list):
        found: list[str] = []
        for entry in raw_type:
            if isinstance(entry, str):
                norm = _normalize_schema_type(entry)
                if norm is not None:
                    found.append(norm)
        return tuple(found)
    return ()


def _clean_jsonld_text(raw_text: str) -> str:
    cleaned = raw_text.strip()
    cleaned = _COMMENT_OPEN_RE.sub("", cleaned)
    cleaned = _COMMENT_CLOSE_RE.sub("", cleaned)
    cleaned = _CDATA_OPEN_RE.sub("", cleaned)
    cleaned = _CDATA_CLOSE_RE.sub("", cleaned)
    return cleaned.strip()


def _walk_jsonld(
    node: Any,
    *,
    depth: int,
    budget: list[int],
    out_types: list[str],
) -> None:
    if depth > _MAX_JSON_DEPTH or budget[0] >= _MAX_JSON_NODES:
        return
    budget[0] += 1

    if isinstance(node, list):
        for item in node:
            _walk_jsonld(item, depth=depth + 1, budget=budget, out_types=out_types)
        return

    if not isinstance(node, dict):
        return

    node_types = _extract_node_types(node.get("@type"))
    out_types.extend(node_types)

    graph = node.get("@graph")
    if isinstance(graph, (list, dict)):
        _walk_jsonld(graph, depth=depth + 1, budget=budget, out_types=out_types)

    type_set = set(node_types)
    if "itemlist" in type_set:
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
            if "item" in elem:
                inner = elem.get("item")
                if isinstance(inner, dict):
                    _walk_jsonld(inner, depth=depth + 1, budget=budget, out_types=out_types)
            else:
                _walk_jsonld(elem, depth=depth + 1, budget=budget, out_types=out_types)

    if type_set & _PAGE_CONTAINER_TYPES:
        main_entity = node.get("mainEntity")
        if isinstance(main_entity, (list, dict)):
            _walk_jsonld(main_entity, depth=depth + 1, budget=budget, out_types=out_types)


def _extract_jsonld_types(root: Selector) -> list[str]:
    types: list[str] = []
    budget = [0]
    scanned = 0
    for script in root.css("script[type]"):
        raw_type = script.attrib.get("type") or ""
        if raw_type.split(";", 1)[0].strip().lower() != "application/ld+json":
            continue
        scanned += 1
        if scanned > _MAX_SCRIPT_TAGS:
            break
        raw_text = script.xpath("string(.)").get() or ""
        if len(raw_text) > _MAX_SCRIPT_BYTES or len(raw_text.encode("utf-8")) > _MAX_SCRIPT_BYTES:
            continue
        cleaned = _clean_jsonld_text(raw_text)
        if not cleaned:
            continue
        try:
            payload: Any = json.loads(cleaned)
        except (json.JSONDecodeError, RecursionError, ValueError):
            continue
        _walk_jsonld(payload, depth=0, budget=budget, out_types=types)
        if budget[0] >= _MAX_JSON_NODES:
            break
    return types


def _extract_microdata_types(root: Selector) -> list[str]:
    types: list[str] = []
    for raw_itemtype in root.css("[itemtype]::attr(itemtype)").getall()[:_MAX_MICRODATA_ITEMS]:
        for token in raw_itemtype.split():
            norm = _normalize_schema_type(token)
            if norm is not None:
                types.append(norm)
    return types


def _extract_opengraph_types(root: Selector) -> list[str]:
    types: list[str] = []
    for meta in root.css("meta[property]"):
        prop = (meta.attrib.get("property") or "").strip().lower()
        if prop != "og:type":
            continue
        content = (meta.attrib.get("content") or "").strip().lower()
        mapped = _OPENGRAPH_TYPE_MAP.get(content)
        if mapped is not None:
            norm = _normalize_schema_type(mapped)
            if norm is not None:
                types.append(norm)
    return types


def _map_candidates(
    raw_types: Iterable[str],
    *,
    max_suggestions: int,
) -> tuple[PresetSuggestion, ...]:
    suggestions: list[PresetSuggestion] = []
    seen_keys: set[tuple[ExtractionPreset, tuple[ExtractionFieldSpec, ...]]] = set()
    for schema_type in raw_types:
        if schema_type in _IGNORED_CHROME_TYPES:
            continue
        suggestion = _SCHEMA_TYPE_MAP.get(schema_type)
        if suggestion is None:
            continue
        dedupe_key = (suggestion.preset, suggestion.fields)
        if dedupe_key in seen_keys:
            continue
        seen_keys.add(dedupe_key)
        suggestions.append(suggestion)
        if len(suggestions) >= max_suggestions:
            break
    return tuple(suggestions)


def detect_page_presets(
    raw_html: str,
    *,
    max_suggestions: int = 5,
    include_opengraph: bool = True,
) -> tuple[PresetSuggestion, ...]:
    """Infer ephemeral preset suggestions from JSON-LD, Microdata, and OpenGraph at zero cost."""
    if max_suggestions <= 0 or not raw_html or not raw_html.strip() or "\x00" in raw_html:
        return ()
    try:
        root = Selector(text=raw_html)
    except Exception:
        return ()

    structured = _map_candidates(
        (*_extract_jsonld_types(root), *_extract_microdata_types(root)),
        max_suggestions=max_suggestions,
    )
    if structured or not include_opengraph:
        return structured

    return _map_candidates(_extract_opengraph_types(root), max_suggestions=max_suggestions)
