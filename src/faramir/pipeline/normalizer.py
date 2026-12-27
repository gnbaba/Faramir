from __future__ import annotations

import hashlib
import json
import math
import re
from collections.abc import Mapping, Sequence
from typing import Any
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

from faramir.domain.models import (
    Mention,
    NormalizeResult,
    RawMention,
    SourceConfig,
    validate_http_url,
)
from faramir.domain.schemas import ExtractionPreset

_TRACKING_PARAMS = frozenset(
    {
        "fbclid",
        "gclid",
        "mc_cid",
        "mc_eid",
        "ref",
        "ref_",
        "ref_src",
        "igshid",
        "yclid",
        "mkt_tok",
        "si",
        "dib",
        "dib_tag",
        "qid",
        "crid",
        "sprefix",
        "pf_rd_p",
        "pf_rd_r",
        "pf_rd_s",
        "pf_rd_t",
        "pf_rd_i",
        "pf_rd_m",
        "pd_rd_w",
        "pd_rd_wg",
        "pd_rd_r",
    }
)
_TRACKING_PARAM_PREFIXES: tuple[str, ...] = ("utm_", "pf_rd_", "pd_rd_")
_TRAILING_REF_PATH_RE = re.compile(r"^(/.+)/ref=[A-Za-z0-9_.-]+$")
_SEARCH_RANK_VALUE_RE = re.compile(r"^\d+-\d+(?:-[a-z]+)?$", re.IGNORECASE)
_SIMHASH_TOKEN_RE = re.compile(r"[a-z0-9]+")
_U64_BITS = 64


def _is_tracking_param(key: str, value: str = "") -> bool:
    lowered = key.lower()
    if lowered.startswith(_TRACKING_PARAM_PREFIXES) or lowered in _TRACKING_PARAMS:
        return True
    return lowered == "sr" and _SEARCH_RANK_VALUE_RE.fullmatch(value.strip()) is not None


def _clean_optional(value: str | None) -> str | None:
    if value is None:
        return None
    cleaned = value.replace("\x00", "").strip()
    return cleaned or None


def _strip_nul_json_value(value: Any) -> Any:
    if isinstance(value, str):
        return value.replace("\x00", "")
    if isinstance(value, Mapping):
        result: dict[Any, Any] = {}
        for key, item in value.items():
            if not isinstance(key, str) or "\x00" not in key:
                result[key] = _strip_nul_json_value(item)
        for key, item in value.items():
            if isinstance(key, str) and "\x00" in key:
                clean_key = key.replace("\x00", "")
                if clean_key not in result:
                    result[clean_key] = _strip_nul_json_value(item)
        return result
    if isinstance(value, (list, tuple)):
        return [_strip_nul_json_value(item) for item in value]
    return value


def _sanitize_raw_meta(raw_meta: Mapping[str, Any]) -> dict[str, Any]:
    cleaned: dict[str, Any] = _strip_nul_json_value(raw_meta)
    return cleaned


def _sanitize_extra_fields(extra_fields: Mapping[str, Any]) -> dict[str, Any]:
    cleaned: dict[str, Any] = _strip_nul_json_value(extra_fields)
    return {key: val for key, val in cleaned.items() if val is not None}


def _synthesize_non_mention_body(
    *,
    title: str | None,
    extra_fields: Mapping[str, Any],
    canonical_url: str,
) -> str:
    raw_summary = extra_fields.get("summary")
    if isinstance(raw_summary, str):
        summary = normalize_text(raw_summary)
        if summary:
            return summary
    if title:
        return title
    if extra_fields:
        formatted = " | ".join(
            f"{key}: {', '.join(val) if isinstance(val, list) else val}"
            for key, val in sorted(extra_fields.items())
        )
        cleaned = normalize_text(formatted)
        if cleaned:
            return cleaned
    return canonical_url


def _is_valid_rating(rating: float | None) -> bool:
    if rating is None:
        return True
    if isinstance(rating, bool) or not isinstance(rating, (int, float)):
        return False
    return math.isfinite(rating) and 0.0 <= rating <= 100.0


def canonicalize_url(raw_url: str) -> str | None:
    """Normalize an HTTP/HTTPS URL or return None when invalid."""
    cleaned = raw_url.strip()
    if not cleaned:
        return None
    if any(ch.isspace() or ord(ch) < 32 for ch in cleaned):
        return None

    try:
        parsed = urlsplit(cleaned)
        port = parsed.port
    except ValueError:
        return None

    scheme = parsed.scheme.lower()
    if scheme not in {"http", "https"} or not parsed.hostname:
        return None

    host = parsed.hostname.lower()
    netloc_host = f"[{host}]" if ":" in host else host
    is_default_port = (scheme == "http" and port == 80) or (scheme == "https" and port == 443)
    netloc = netloc_host if (port is None or is_default_port) else f"{netloc_host}:{port}"

    path = parsed.path
    if path and path != "/":
        path = path.rstrip("/") or "/"
        ref_match = _TRAILING_REF_PATH_RE.fullmatch(path)
        if ref_match is not None:
            path = ref_match.group(1)

    query_pairs = [
        (key, value)
        for key, value in parse_qsl(parsed.query, keep_blank_values=True)
        if not _is_tracking_param(key, value)
    ]
    query = urlencode(sorted(query_pairs))
    candidate = urlunsplit((scheme, netloc, path, query, ""))

    try:
        return validate_http_url(candidate)
    except ValueError:
        return None


def normalize_text(text: str) -> str:
    """Strip NUL bytes, collapse internal whitespace runs, and strip outer whitespace."""
    return " ".join(text.replace("\x00", "").split())


def compute_content_hash(
    title: str | None,
    body: str,
    extra_fields: Mapping[str, Any] | None = None,
) -> str:
    """Compute SHA-256 hex digest for canonical title, body, and non-empty extra_fields."""
    payload = f"{(title or '').strip()}\n{body.strip()}"
    if extra_fields:
        canonical_extra = json.dumps(extra_fields, sort_keys=True, separators=(",", ":"))
        payload = f"{payload}\n{canonical_extra}"
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def compute_simhash(text: str) -> int:
    """Compute a deterministic unsigned 64-bit SimHash fingerprint."""
    tokens = _SIMHASH_TOKEN_RE.findall(text.lower())
    if not tokens:
        return 0

    weights = [0] * _U64_BITS
    for token in tokens:
        digest = hashlib.blake2b(token.encode("utf-8"), digest_size=8).digest()
        token_hash = int.from_bytes(digest, "big")
        for bit in range(_U64_BITS):
            weights[bit] += 1 if (token_hash >> bit) & 1 else -1

    fingerprint = 0
    for bit, weight in enumerate(weights):
        if weight > 0:
            fingerprint |= 1 << bit
    return fingerprint


def hamming_distance(a: int, b: int) -> int:
    """Return Hamming distance between two integer fingerprints."""
    return (a ^ b).bit_count()


def _normalize_single(raw: RawMention, source: SourceConfig) -> tuple[Mention | None, str | None]:
    effective_preset = (
        source.preset.value
        if source.preset != ExtractionPreset.MENTION
        else raw.schema_preset
    )
    is_mention_preset = effective_preset == ExtractionPreset.MENTION.value

    external_id = raw.external_id.replace("\x00", "").strip() if raw.external_id is not None else ""
    if is_mention_preset and not external_id:
        return None, "missing_external_id"
    if raw.canonical_url is None or not raw.canonical_url.strip():
        return None, "missing_canonical_url"

    canonical_url = canonicalize_url(raw.canonical_url)
    if canonical_url is None:
        return None, "invalid_canonical_url"

    if not external_id:
        external_id = hashlib.sha256(canonical_url.encode("utf-8")).hexdigest()[:16]

    extra_fields = _sanitize_extra_fields(raw.extra_fields)
    cleaned_title = normalize_text(raw.title) if raw.title is not None else ""
    title = cleaned_title or None

    body = normalize_text(raw.body) if raw.body is not None else ""
    if not body:
        if is_mention_preset:
            return None, "missing_body"
        body = _synthesize_non_mention_body(
            title=title,
            extra_fields=extra_fields,
            canonical_url=canonical_url,
        )

    if not _is_valid_rating(raw.rating):
        return None, "invalid_rating"

    cleaned_tags = tuple(
        dict.fromkeys(cleaned for tag in raw.tags if (cleaned := normalize_text(tag)))
    )

    mention = Mention(
        source_id=source.source_id,
        external_id=external_id,
        canonical_url=canonical_url,
        thread_id=_clean_optional(raw.thread_id),
        author_handle=_clean_optional(raw.author_handle),
        published_at=raw.published_at,
        fetched_at=raw.fetched_at,
        title=title,
        body=body,
        rating=raw.rating,
        tags=cleaned_tags,
        content_hash=compute_content_hash(title, body, extra_fields),
        simhash=compute_simhash(f"{title or ''} {body}"),
        selector_version=raw.selector_version,
        schema_preset=effective_preset,
        extra_fields=extra_fields,
        raw_meta=_sanitize_raw_meta(raw.raw_meta),
    )
    return mention, None


class MentionNormalizer:
    """Validates and normalizes RawMention batches into strict Mention models."""

    def normalize(
        self,
        raw_mentions: Sequence[RawMention],
        source: SourceConfig,
    ) -> NormalizeResult:
        """Normalize raw_mentions for source, safely dropping invalid rows."""
        mentions: list[Mention] = []
        dropped_reasons: dict[str, int] = {}
        dropped_count = 0

        for raw in raw_mentions:
            mention, reason = _normalize_single(raw, source)
            if reason is not None:
                dropped_count += 1
                dropped_reasons[reason] = dropped_reasons.get(reason, 0) + 1
                continue
            if mention is not None:
                mentions.append(mention)

        return NormalizeResult(
            mentions=tuple(mentions),
            dropped_count=dropped_count,
            dropped_reasons=dropped_reasons,
        )
