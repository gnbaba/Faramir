from __future__ import annotations

import math
import re
from collections.abc import Callable, Mapping, Sequence
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from html.parser import HTMLParser
from typing import Any
from urllib.parse import urljoin

from faramir.domain.field_coercion import coerce_extracted_field
from faramir.domain.schemas import ExtractionFieldType
from faramir.domain.selectors import FieldSelector

_SEGMENT_RE = re.compile(r"([^.\[\]]*)((?:\[[0-9]+\])*)")
_INDEX_VALUE_RE = re.compile(r"\[([0-9]+)\]")
_SKIP_TAGS = frozenset({"script", "style"})
_FREE_PRICE_RE = re.compile(
    r"^(?:free(?:\s+to\s+play)?|free\s+download|gratis)$", re.IGNORECASE
)
_TransformFn = Callable[[Any, str | None, str | None], Any]


class _TextExtractor(HTMLParser):
    """HTML text extractor skipping script/style blocks and preserving word boundaries."""

    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self._chunks: list[str] = []
        self._skip_depth = 0

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        self._step_tag(tag, 1)

    def handle_endtag(self, tag: str) -> None:
        self._step_tag(tag, -1)

    def _step_tag(self, tag: str, delta: int) -> None:
        if tag.lower() in _SKIP_TAGS:
            self._skip_depth = max(0, self._skip_depth + delta)
        else:
            self._chunks.append(" ")

    def handle_startendtag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if tag.lower() not in _SKIP_TAGS:
            self._chunks.append(" ")

    def handle_data(self, data: str) -> None:
        if self._skip_depth == 0:
            self._chunks.append(data)

def _tokenize_json_path(expr: str) -> list[str | int] | None:
    path = expr.strip()
    path = path[5:].strip() if path.startswith("json:") else path
    if path == "$":
        return []
    if path.startswith("$"):
        path = path[2:] if path.startswith("$.") else (path[1:] if path.startswith("$[") else "")
    if not path:
        return None
    tokens: list[str | int] = []
    for part in path.split("."):
        if not part or (match := _SEGMENT_RE.fullmatch(part)) is None:
            return None
        if match.group(1):
            tokens.append(match.group(1))
        tokens.extend(int(idx.group(1)) for idx in _INDEX_VALUE_RE.finditer(match.group(2)))
    return tokens

def _step_json_token(current: Any, token: str | int) -> Any:
    if isinstance(token, int):
        is_seq = isinstance(current, Sequence) and not isinstance(current, (str, bytes, bytearray))
        return current[token] if is_seq and 0 <= token < len(current) else None
    return current.get(token) if isinstance(current, Mapping) else None

def extract_json_path(data: Any, expr: str) -> Any:
    """Safely traverse nested mappings and sequences via a simple JSONPath expression."""
    if (tokens := _tokenize_json_path(expr)) is None:
        return None
    current: Any = data
    for token in tokens:
        if (current := _step_json_token(current, token)) is None:
            return None
    return current

def strip_html(value: str) -> str | None:
    """Strip HTML tags and script/style blocks without double-unescaping entities."""
    extractor = _TextExtractor()
    extractor.feed(value)
    extractor.close()
    return " ".join("".join(extractor._chunks).split()) or None

def _normalize_utc(dt: datetime) -> datetime | None:
    try:
        is_naive = dt.tzinfo is None or dt.utcoffset() is None
        return dt.replace(tzinfo=UTC) if is_naive else dt.astimezone(UTC)
    except OverflowError:
        return None

def _parse_epoch_utc(value: int | float) -> datetime | None:
    try:
        return datetime.fromtimestamp(value, tz=UTC) if math.isfinite(value) else None
    except (ValueError, OverflowError, OSError):
        return None

def _parse_str_datetime_utc(value: str) -> datetime | None:
    if not (raw := value.strip()):
        return None
    for parser in (datetime.fromisoformat, parsedate_to_datetime):
        try:
            return _normalize_utc(parser(raw))
        except (ValueError, TypeError, IndexError):
            continue
    return None

def parse_datetime_utc(value: Any) -> datetime | None:
    """Parse an ISO-8601 string, RFC-2822 string, epoch seconds, or datetime into UTC."""
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, datetime):
        return _normalize_utc(value)
    if isinstance(value, (int, float)):
        return _parse_epoch_utc(value)
    return _parse_str_datetime_utc(value) if isinstance(value, str) else None

def coerce_float(value: Any) -> float | None:
    """Coerce a numeric or numeric-string value to a finite float, or None."""
    if value is None or isinstance(value, bool) or not isinstance(value, (int, float, str)):
        return None
    try:
        parsed = float(value)
    except (ValueError, TypeError, OverflowError):
        return None
    return parsed if math.isfinite(parsed) else None

def _transform_join_whitespace(value: Any, _p: str | None, _b: str | None) -> str | None:
    is_seq = isinstance(value, Sequence) and not isinstance(value, (str, bytes, bytearray))
    raw = " ".join(str(x) for x in value if x is not None) if is_seq else str(value)
    return " ".join(raw.split()) or None

def _transform_resolve_relative_url(value: Any, _p: str | None, base_url: str | None) -> str | None:
    if (raw := as_optional_str(value)) is None:
        return None
    try:
        return urljoin(base_url, raw) if base_url else raw
    except ValueError:
        return None

def _transform_regex_group(value: Any, pattern: str | None, _b: str | None) -> str | None:
    if not pattern or (text := as_optional_str(value)) is None:
        return None
    try:
        match = re.search(pattern, text)
    except re.error:
        return None
    extracted = (match.group(1) if match.lastindex else match.group(0)) if match else None
    return extracted if extracted and extracted.strip() else None

def _transform_parse_price(value: Any, _p: str | None, _b: str | None) -> float | None:
    if isinstance(value, str) and _FREE_PRICE_RE.fullmatch(" ".join(value.split())) is not None:
        return 0.0
    coerced = coerce_extracted_field(value, ExtractionFieldType.PRICE)
    if isinstance(coerced, (int, float)) and not isinstance(coerced, bool):
        return float(coerced)
    return None


_TRANSFORMS: dict[str, _TransformFn] = {
    "strip": lambda v, _p, _b: as_optional_str(v),
    "to_str": lambda v, _p, _b: as_optional_str(v),
    "join_whitespace": _transform_join_whitespace,
    "strip_html": lambda v, _p, _b: strip_html(s) if (s := as_optional_str(v)) else None,
    "resolve_relative_url": _transform_resolve_relative_url,
    "regex_group": _transform_regex_group,
    "parse_iso_or_fuzzy_utc": lambda v, _p, _b: parse_datetime_utc(v),
    "to_float": lambda v, _p, _b: coerce_float(v),
    "parse_price": _transform_parse_price,
}

def apply_transform(
    value: Any, transform: str | None, *, pattern: str | None = None, base_url: str | None = None
) -> Any:
    """Apply a named stateless transform to value, coercing unparseable inputs to None."""
    if value is None or transform is None:
        return value
    return h(value, pattern, base_url) if (h := _TRANSFORMS.get(transform)) is not None else None

def extract_field_from_mapping(
    item: Mapping[str, Any], field_selector: FieldSelector, *, base_url: str | None = None
) -> Any:
    """Extract and transform the first valid non-blank value across fallback expressions."""
    for expr in field_selector.expr:
        if (raw := extract_json_path(item, expr)) is None:
            continue
        out = apply_transform(
            raw, field_selector.transform, pattern=field_selector.pattern, base_url=base_url
        )
        if (
            out is not None
            and not (isinstance(out, str) and not out.strip())
            and not (isinstance(out, list) and len(out) == 0)
        ):
            return out
    return None

def as_optional_str(value: Any) -> str | None:
    """Coerce a scalar value to a non-empty stripped string or None."""
    is_non_str_seq = isinstance(value, Sequence) and not isinstance(value, str)
    if value is None or isinstance(value, (bool, Mapping)) or is_non_str_seq:
        return None
    return str(value).strip() or None

as_optional_datetime = parse_datetime_utc
as_optional_float = coerce_float
