from __future__ import annotations

import math
import re
from collections.abc import Mapping
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from typing import Any
from urllib.parse import urljoin, urlsplit

from faramir.domain.models import validate_http_url
from faramir.domain.schemas import ExtractionFieldType

_NON_NUMERIC_TOKENS = frozenset(
    {
        "free",
        "n/a",
        "na",
        "tbd",
        "none",
        "null",
        "nan",
        "inf",
        "-inf",
        "+inf",
        "infinity",
        "-infinity",
        "+infinity",
    }
)
_NON_NUMERIC_WORD_RE = re.compile(r"\b(?:nan|inf|infinity|free|n/a|tbd)\b", re.IGNORECASE)
_NUMERIC_TOKEN_RE = re.compile(r"([+-]?)\s*(\d(?:[\d.,\u00a0\u202f ]*\d)?|\.\d+)")
_LIST_SPLIT_RE = re.compile(r"[,;|\n]+")
_UNSAFE_URL_SCHEMES = ("javascript:", "data:", "vbscript:")

ISO_4217_CURRENCY_CODES: frozenset[str] = frozenset(
    {
        "USD",
        "EUR",
        "GBP",
        "JPY",
        "CNY",
        "PHP",
        "SGD",
        "MYR",
        "THB",
        "IDR",
        "VND",
        "KRW",
        "INR",
        "AUD",
        "CAD",
        "NZD",
        "CHF",
        "HKD",
        "TWD",
        "BRL",
        "MXN",
        "SEK",
        "NOK",
        "DKK",
        "PLN",
        "ZAR",
        "AED",
        "SAR",
        "TRY",
        "ILS",
        "CZK",
        "HUF",
        "RON",
        "CLP",
        "COP",
        "PEN",
        "ARS",
        "PKR",
        "BDT",
        "LKR",
        "NGN",
        "EGP",
        "KES",
    }
)
CURRENCY_SYMBOLS: tuple[str, ...] = (
    "HK$",
    "NT$",
    "NZ$",
    "R$",
    "S$",
    "A$",
    "C$",
    "Rp",
    "RM",
    "zł",
    "kr",
    "$",
    "€",
    "£",
    "¥",
    "₱",
    "₹",
    "₩",
    "₫",
    "฿",
)
_WORD_CURRENCY_TOKENS: tuple[str, ...] = tuple(
    sorted(
        (*ISO_4217_CURRENCY_CODES, "Rp", "RM", "zł", "kr"),
        key=lambda tok: (-len(tok), tok),
    )
)
_DOLLAR_PREFIX_SYMBOLS: tuple[str, ...] = ("HK$", "NT$", "NZ$", "R$", "S$", "A$", "C$")
_UNICODE_CURRENCY_SYMBOLS: tuple[str, ...] = ("$", "€", "£", "¥", "₱", "₹", "₩", "₫", "฿")

_WORD_CURRENCY_ALT = "|".join(re.escape(tok) for tok in _WORD_CURRENCY_TOKENS)
_DOLLAR_PREFIX_ALT = "|".join(re.escape(tok) for tok in _DOLLAR_PREFIX_SYMBOLS)
_UNICODE_CURRENCY_ALT = "|".join(re.escape(tok) for tok in _UNICODE_CURRENCY_SYMBOLS)
_CURRENCY_TOKEN_PATTERN = (
    rf"(?:(?<![A-Za-z0-9])(?:{_WORD_CURRENCY_ALT})(?![A-Za-z])"
    rf"|(?<![A-Za-z0-9])(?:{_DOLLAR_PREFIX_ALT})"
    rf"|(?:{_UNICODE_CURRENCY_ALT}))"
)
CURRENCY_PRICE_RE: re.Pattern[str] = re.compile(
    rf"(?:{_CURRENCY_TOKEN_PATTERN}\s*[+-]?\d"
    rf"|\d(?:[\d.,\u00a0\u202f ]*\d)?\s*{_CURRENCY_TOKEN_PATTERN})"
)
_BARE_NUMBER_RE = re.compile(r"([+-]?)\s*(\d(?:[\d.,\u00a0\u202f ]*\d)?|\.\d+)")
_PRICE_LEAD_IN_RE_PART = (
    r"(?:(?:starting\s+at|starting\s+from|as\s+low\s+as|from|now|only|sale|price|was)"
    r"(?:\s*:)?\s+)"
)
_STRICT_CURRENCY_PRICE_RE = re.compile(
    rf"^(?:(?i:{_PRICE_LEAD_IN_RE_PART}))?(?P<sign1>[+-])?\s*"
    rf"(?P<prefix>{_CURRENCY_TOKEN_PATTERN})?\s*"
    rf"(?P<sign2>[+-])?\s*"
    rf"(?P<num>\d(?:[\d.,\u00a0\u202f ]*\d)?|\.\d+)\s*"
    rf"(?P<suffix>{_CURRENCY_TOKEN_PATTERN})?$"
)
_SINGLE_CURRENCY_EXPR = (
    rf"(?:[+-]?\s*{_CURRENCY_TOKEN_PATTERN}\s*[+-]?\s*(?:\d(?:[\d.,\u00a0\u202f ]*\d)?|\.\d+)"
    rf"|[+-]?\s*(?:\d(?:[\d.,\u00a0\u202f ]*\d)?|\.\d+)\s*{_CURRENCY_TOKEN_PATTERN})"
)
_DUAL_CURRENCY_PRICE_RE = re.compile(
    rf"^(?:(?i:{_PRICE_LEAD_IN_RE_PART}))?(?P<first>{_SINGLE_CURRENCY_EXPR})"
    rf"[\s,|/]+(?:(?i:{_PRICE_LEAD_IN_RE_PART}))?(?P<second>{_SINGLE_CURRENCY_EXPR})$"
)

_TRUTHY_STRINGS = frozenset({"true", "yes", "y", "1", "in stock", "available", "on"})
_FALSY_STRINGS = frozenset(
    {"false", "no", "n", "0", "out of stock", "unavailable", "sold out", "off"}
)


def _normalize_utc(dt: datetime) -> datetime | None:
    try:
        is_naive = dt.tzinfo is None or dt.utcoffset() is None
        return dt.replace(tzinfo=UTC) if is_naive else dt.astimezone(UTC)
    except OverflowError:
        return None


def _parse_epoch_utc(value: int | float) -> datetime | None:
    if not math.isfinite(value):
        return None
    try:
        return datetime.fromtimestamp(value, tz=UTC)
    except (ValueError, OverflowError, OSError):
        return None


def parse_datetime_utc(value: Any) -> datetime | None:
    """Parse ISO-8601, RFC-2822, YYYY-MM-DD, finite Unix epoch, or datetime into UTC."""
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, datetime):
        return _normalize_utc(value)
    if isinstance(value, (int, float)):
        return _parse_epoch_utc(value)
    if not isinstance(value, str):
        return None
    raw = value.replace("\x00", "").strip()
    if not raw:
        return None
    for parser in (datetime.fromisoformat, parsedate_to_datetime):
        try:
            return _normalize_utc(parser(raw))
        except (ValueError, TypeError, IndexError):
            continue
    return None


def _coerce_string(raw_value: Any) -> str | None:
    if raw_value is None or isinstance(raw_value, (bool, Mapping)):
        return None
    if isinstance(raw_value, str):
        cleaned = " ".join(raw_value.replace("\x00", "").split())
        return cleaned or None
    if isinstance(raw_value, (int, float)):
        if not math.isfinite(raw_value):
            return None
        return str(raw_value)
    return None


def _normalize_number_groups(sign: str, raw_num: str) -> float | None:
    num_str = re.sub(r"[\u00a0\u202f ]+", "", raw_num)
    if not num_str:
        return None

    has_comma = "," in num_str
    has_dot = "." in num_str

    if has_comma and has_dot:
        if num_str.rfind(".") > num_str.rfind(","):
            normalized = num_str.replace(",", "")
            if normalized.count(".") > 1:
                return None
        else:
            normalized = num_str.replace(".", "").replace(",", ".")
            if normalized.count(".") > 1:
                return None
    elif has_comma:
        parts = num_str.split(",")
        if len(parts) == 2 and 1 <= len(parts[1]) <= 2:
            normalized = f"{parts[0]}.{parts[1]}"
        elif all(len(part) == 3 for part in parts[1:]):
            normalized = "".join(parts)
        else:
            return None
    elif has_dot:
        dot_count = num_str.count(".")
        if dot_count == 1:
            normalized = num_str
        else:
            parts = num_str.split(".")
            if all(len(part) == 3 for part in parts[1:]):
                normalized = "".join(parts)
            else:
                return None
    else:
        normalized = num_str

    try:
        parsed = float(f"{sign}{normalized}")
    except (ValueError, OverflowError):
        return None
    return parsed if math.isfinite(parsed) else None


def _parse_number_string(text: str) -> float | None:
    cleaned = text.replace("\x00", "").strip()
    if not cleaned:
        return None
    lowered = cleaned.lower()
    if lowered in _NON_NUMERIC_TOKENS or _NON_NUMERIC_WORD_RE.search(cleaned) is not None:
        return None

    match = _NUMERIC_TOKEN_RE.search(cleaned)
    if match is None:
        return None
    return _normalize_number_groups(match.group(1), match.group(2))


def _parse_single_currency_price(cleaned: str) -> float | None:
    price_match = _STRICT_CURRENCY_PRICE_RE.fullmatch(cleaned)
    if price_match is None:
        return None
    if price_match.group("prefix") is None and price_match.group("suffix") is None:
        return None
    sign1 = price_match.group("sign1") or ""
    sign2 = price_match.group("sign2") or ""
    if sign1 and sign2:
        return None
    return _normalize_number_groups(sign1 or sign2, price_match.group("num"))


def _parse_price_string(text: str) -> float | None:
    cleaned = " ".join(text.replace("\x00", "").split())
    if not cleaned:
        return None
    lowered = cleaned.lower()
    if lowered in _NON_NUMERIC_TOKENS or _NON_NUMERIC_WORD_RE.search(cleaned) is not None:
        return None

    bare_match = _BARE_NUMBER_RE.fullmatch(cleaned)
    if bare_match is not None:
        return _normalize_number_groups(bare_match.group(1), bare_match.group(2))

    single = _parse_single_currency_price(cleaned)
    if single is not None:
        return single

    dual_match = _DUAL_CURRENCY_PRICE_RE.fullmatch(cleaned)
    if dual_match is not None:
        # Prefer the final/sale currency amount on dual-price nodes (e.g. "$95 $76")
        sale_val = _parse_single_currency_price(dual_match.group("second"))
        if sale_val is not None:
            return sale_val
        return _parse_single_currency_price(dual_match.group("first"))
    return None


def _coerce_number(raw_value: Any) -> float | None:
    if raw_value is None or isinstance(raw_value, bool):
        return None
    if isinstance(raw_value, (int, float)):
        val = float(raw_value)
        return val if math.isfinite(val) else None
    if isinstance(raw_value, str):
        return _parse_number_string(raw_value)
    return None


def _coerce_price(raw_value: Any) -> float | None:
    if raw_value is None or isinstance(raw_value, bool):
        return None
    if isinstance(raw_value, (int, float)):
        val = float(raw_value)
        return val if math.isfinite(val) else None
    if isinstance(raw_value, str):
        return _parse_price_string(raw_value)
    return None


def _coerce_url(raw_value: Any, *, base_url: str | None = None) -> str | None:
    if not isinstance(raw_value, str):
        return None
    cleaned = raw_value.strip()
    if not cleaned or "\x00" in cleaned:
        return None
    if cleaned.lower().startswith(_UNSAFE_URL_SCHEMES):
        return None
    try:
        candidate = urljoin(base_url, cleaned) if base_url else cleaned
        validated = validate_http_url(candidate)
        parsed = urlsplit(validated)
    except ValueError:
        return None
    if parsed.username is not None or parsed.password is not None:
        return None
    return validated


def _coerce_date(raw_value: Any) -> str | None:
    parsed = parse_datetime_utc(raw_value)
    return parsed.isoformat() if parsed is not None else None


def _coerce_boolean(raw_value: Any) -> bool | None:
    if raw_value is None:
        return None
    if isinstance(raw_value, bool):
        return raw_value
    if isinstance(raw_value, int):
        if raw_value == 1:
            return True
        if raw_value == 0:
            return False
        return None
    if isinstance(raw_value, str):
        normalized = " ".join(raw_value.replace("\x00", "").strip().lower().split())
        if normalized in _TRUTHY_STRINGS:
            return True
        if normalized in _FALSY_STRINGS:
            return False
    return None


def _coerce_list(raw_value: Any) -> list[str] | None:
    if raw_value is None or isinstance(raw_value, (bool, Mapping)):
        return None
    items: list[str] = []
    if isinstance(raw_value, (list, tuple)):
        for entry in raw_value:
            if entry is None or isinstance(entry, (bool, Mapping)):
                continue
            cleaned = " ".join(str(entry).replace("\x00", "").split())
            if cleaned:
                items.append(cleaned)
    elif isinstance(raw_value, str):
        for chunk in _LIST_SPLIT_RE.split(raw_value.replace("\x00", "")):
            cleaned = " ".join(chunk.split())
            if cleaned:
                items.append(cleaned)
    else:
        return None

    deduped = list(dict.fromkeys(items))
    return deduped or None


def coerce_extracted_field(
    raw_value: Any,
    field_type: ExtractionFieldType,
    *,
    base_url: str | None = None,
) -> str | float | bool | list[str] | None:
    """Deterministically coerce a raw extracted value according to field_type without raising."""
    if field_type == ExtractionFieldType.STRING:
        return _coerce_string(raw_value)
    if field_type == ExtractionFieldType.NUMBER:
        return _coerce_number(raw_value)
    if field_type == ExtractionFieldType.PRICE:
        return _coerce_price(raw_value)
    if field_type == ExtractionFieldType.URL:
        return _coerce_url(raw_value, base_url=base_url)
    if field_type == ExtractionFieldType.DATE:
        return _coerce_date(raw_value)
    if field_type == ExtractionFieldType.BOOLEAN:
        return _coerce_boolean(raw_value)
    if field_type == ExtractionFieldType.LIST:
        return _coerce_list(raw_value)
    return None
