from __future__ import annotations

import re
from typing import Literal

from pydantic import BaseModel, ConfigDict

SelectorRole = Literal["item", "field", "detail_link", "pagination"]

_WHITESPACE_RE = re.compile(r"\s+")
_CSS_PSEUDO_SPACE_RE = re.compile(r"\s*::\s*")
_PAREN_OPEN_SPACE_RE = re.compile(r"\s*\(\s*")
_PAREN_CLOSE_SPACE_RE = re.compile(r"\s*\)\s*")
_SLASH_SPACE_RE = re.compile(r"\s*/\s*")

_GENERIC_CSS_LINKS = frozenset({"a", "a::attr(href)"})
_GENERIC_XPATH_LINKS = frozenset({"//a", "//a/@href", ".//a", ".//a/@href"})

_HASHED_CLASS_PATTERNS: tuple[re.Pattern[str], ...] = (
    re.compile(r"\.css-[a-z0-9]{5,}(?![A-Za-z0-9_-])"),
    re.compile(r"\.sc-[A-Za-z0-9]{5,}(?![A-Za-z0-9_-])"),
    re.compile(r"\.jsx-[0-9]{6,}(?![A-Za-z0-9_-])"),
    re.compile(r"\.svelte-[a-z0-9]{5,}(?![A-Za-z0-9_-])"),
    re.compile(r"\._[a-f0-9]{6,}(?![A-Za-z0-9_-])"),
)
_CSS_MODULE_CLASS_RE = re.compile(
    r"\.[A-Za-z][A-Za-z0-9_-]*__([A-Za-z0-9_-]{5,})(?![A-Za-z0-9_-])"
)
_POSITIONAL_PSEUDO_RE = re.compile(
    r":nth-(?:child|of-type)\(\s*([0-9]+)\s*\)", re.IGNORECASE
)
_ABS_XPATH_PREFIX_RE = re.compile(r"^/html/body/", re.IGNORECASE)
_XPATH_INDEX_RE = re.compile(r"\[\s*[0-9]+\s*\]")


class SelectorHygieneResult(BaseModel):
    """Deterministic fragility assessment for a selector expression."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    is_fragile: bool
    reasons: tuple[str, ...] = ()
    penalty: float = 0.0


def _normalize_detail_link_body(prefix: str, body: str) -> str:
    collapsed = _WHITESPACE_RE.sub(" ", body).strip().lower()
    if prefix == "css":
        collapsed = _CSS_PSEUDO_SPACE_RE.sub("::", collapsed)
        collapsed = _PAREN_OPEN_SPACE_RE.sub("(", collapsed)
        collapsed = _PAREN_CLOSE_SPACE_RE.sub(")", collapsed)
        return collapsed.replace(" ", "")
    if prefix == "xpath":
        return _SLASH_SPACE_RE.sub("/", collapsed).replace(" ", "")
    return collapsed


def _has_entropy_hash_suffix(suffix: str) -> bool:
    has_digit = any(ch.isdigit() for ch in suffix)
    has_mixed_case = any(ch.islower() for ch in suffix) and any(ch.isupper() for ch in suffix)
    return has_digit or has_mixed_case


def _has_hashed_css_class(body: str) -> bool:
    if any(pattern.search(body) is not None for pattern in _HASHED_CLASS_PATTERNS):
        return True
    for match in _CSS_MODULE_CLASS_RE.finditer(body):
        if _has_entropy_hash_suffix(match.group(1)):
            return True
    return False


def assess_selector_hygiene(
    selector: str,
    *,
    role: SelectorRole = "field",
) -> SelectorHygieneResult:
    """Detect genuinely fragile selector patterns without penalizing clean semantic selectors."""
    prefix_raw, sep, body_raw = selector.strip().partition(":")
    prefix = prefix_raw.strip().lower() if sep == ":" else "css"
    body = body_raw.strip() if sep == ":" else selector.strip()

    if not body or prefix == "json":
        return SelectorHygieneResult(is_fragile=False)

    reasons: list[str] = []
    penalty = 0.0

    # 1. Generic detail-link selectors
    if role == "detail_link":
        norm_link = _normalize_detail_link_body(prefix, body)
        if (prefix == "css" and norm_link in _GENERIC_CSS_LINKS) or (
            prefix == "xpath" and norm_link in _GENERIC_XPATH_LINKS
        ):
            reasons.append("generic_detail_link_selector")
            penalty += 1.0

    # 2. Hashed CSS-in-JS / CSS-module classes
    if prefix == "css" and _has_hashed_css_class(body):
        reasons.append("hashed_css_class")
        penalty += 0.6

    # 3. Deep positional CSS chains or high nth-child/nth-of-type index (> 3)
    if prefix == "css":
        pos_matches = _POSITIONAL_PSEUDO_RE.findall(body)
        if len(pos_matches) >= 2:
            reasons.append("deep_positional_css_chain")
            penalty += 0.5
        elif any(int(idx) > 3 for idx in pos_matches):
            reasons.append("high_index_positional_css")
            penalty += 0.4

    # 4. Absolute structural XPaths (/html/body/... with 3+ positional brackets)
    if (
        prefix == "xpath"
        and _ABS_XPATH_PREFIX_RE.match(body) is not None
        and len(_XPATH_INDEX_RE.findall(body)) >= 3
    ):
        reasons.append("absolute_structural_xpath")
        penalty += 0.8

    return SelectorHygieneResult(
        is_fragile=bool(reasons),
        reasons=tuple(reasons),
        penalty=round(min(1.0, penalty), 4),
    )
