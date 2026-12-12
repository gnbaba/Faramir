from __future__ import annotations

import re
from collections.abc import Sequence
from dataclasses import dataclass

from faramir.domain.models import Mention, SourceConfig


@dataclass(frozen=True, slots=True)
class TagRule:
    """Declarative rule mapping keyword or regex matches to a deterministic tag."""

    tag: str
    keywords: tuple[str, ...] = ()
    patterns: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class _CompiledRule:
    tag: str
    keywords: tuple[str, ...]
    patterns: tuple[re.Pattern[str], ...]


def matches_keyword(text: str, keyword: str) -> bool:
    """Match keyword case-insensitively on non-word boundaries."""
    cleaned = keyword.strip()
    if not cleaned:
        return False
    pattern = rf"(?<!\w){re.escape(cleaned)}(?!\w)"
    return re.search(pattern, text, flags=re.IGNORECASE) is not None


def matches_source_keywords(mention: Mention, source: SourceConfig) -> bool:
    """Return True if mention satisfies source.require_keyword_match."""
    if not source.require_keyword_match:
        return True
    keywords = [kw.strip() for kw in source.keywords if kw.strip()]
    if not keywords:
        return True
    text = f"{mention.title or ''}\n{mention.body}"
    return any(matches_keyword(text, kw) for kw in keywords)


def _compile_rule(rule: TagRule) -> _CompiledRule | None:
    tag = rule.tag.strip()
    if not tag:
        return None
    keywords = tuple(kw.strip() for kw in rule.keywords if kw.strip())
    patterns = tuple(re.compile(pat, re.IGNORECASE) for pat in rule.patterns if pat.strip())
    return _CompiledRule(tag=tag, keywords=keywords, patterns=patterns)


def _rule_matches(text: str, rule: _CompiledRule) -> bool:
    if any(matches_keyword(text, kw) for kw in rule.keywords):
        return True
    return any(pattern.search(text) is not None for pattern in rule.patterns)


class RuleBasedTagger:
    """Applies deterministic source-keyword and regex/keyword TagRule tags."""

    def __init__(self, rules: Sequence[TagRule] = ()) -> None:
        compiled: list[_CompiledRule] = []
        for rule in rules:
            item = _compile_rule(rule)
            if item is not None:
                compiled.append(item)
        self._rules = tuple(compiled)

    def tag(self, mention: Mention, source: SourceConfig) -> Mention:
        """Return a Mention enriched with matched source keyword and rule tags."""
        text = f"{mention.title or ''}\n{mention.body}"
        tags: set[str] = {
            cleaned for existing in mention.tags if (cleaned := existing.strip())
        }

        for raw_keyword in source.keywords:
            cleaned = raw_keyword.strip()
            if cleaned and matches_keyword(text, cleaned):
                tags.add(cleaned.lower())

        for rule in self._rules:
            if _rule_matches(text, rule):
                tags.add(rule.tag)

        return mention.model_copy(update={"tags": tuple(sorted(tags))})
