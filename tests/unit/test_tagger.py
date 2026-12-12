from __future__ import annotations

from datetime import UTC, datetime

from faramir.domain.enums import ConnectorType
from faramir.domain.models import Mention, SourceConfig
from faramir.pipeline.tagger import (
    RuleBasedTagger,
    TagRule,
    matches_keyword,
    matches_source_keywords,
)
from faramir.ports.processing import Tagger


def _make_source(
    *,
    keywords: tuple[str, ...] = (),
    require_keyword_match: bool = False,
) -> SourceConfig:
    return SourceConfig(
        source_id="hn-main",
        connector_type=ConnectorType.HACKER_NEWS,
        base_url="https://news.ycombinator.com",
        keywords=keywords,
        require_keyword_match=require_keyword_match,
    )


def _make_mention(
    *,
    title: str | None = None,
    body: str = "General engineering post",
    tags: tuple[str, ...] = (),
) -> Mention:
    return Mention(
        source_id="hn-main",
        external_id="item-1",
        canonical_url="https://news.ycombinator.com/item?id=1",
        fetched_at=datetime(2026, 3, 10, 12, 0, tzinfo=UTC),
        title=title,
        body=body,
        tags=tags,
        content_hash="a" * 64,
        simhash=1,
        selector_version="1.0.0",
    )


def test_matches_keyword_respects_boundaries_and_empty_inputs() -> None:
    assert matches_keyword("AI tools are fast", "ai") is True
    assert matches_keyword("Send an email today", "ai") is False
    assert matches_keyword("Migrating to C++20", "C++") is False
    assert matches_keyword("We write C++ services", "C++") is True
    assert matches_keyword("Anything", "") is False
    assert matches_keyword("Anything", "   ") is False


def test_matches_source_keywords_behavior() -> None:
    mention = _make_mention(title="Postgres Tuning", body="Vacuum tips")

    assert matches_source_keywords(
        mention, _make_source(keywords=("python",), require_keyword_match=False)
    )
    assert matches_source_keywords(
        mention, _make_source(keywords=("", "   "), require_keyword_match=True)
    )
    assert matches_source_keywords(
        mention, _make_source(keywords=("python", "postgres"), require_keyword_match=True)
    )
    assert not matches_source_keywords(
        mention, _make_source(keywords=("python", "rust"), require_keyword_match=True)
    )


def test_rule_based_tagger_applies_source_keywords_rules_and_preserves_existing_tags() -> None:
    rules = (
        TagRule(tag="systems", keywords=("C++", "  ")),
        TagRule(tag="incident", patterns=(r"\boutage\b", r"sev-[01]")),
        TagRule(tag="   ", keywords=("ignored",)),
    )
    tagger = RuleBasedTagger(rules=rules)
    assert isinstance(tagger, Tagger)

    source = _make_source(keywords=("  Faramir ", "", "   ", "Email"))
    mention = _make_mention(
        title="Faramir Outage Note",
        body="Our C++ worker had a SEV-1 incident, no ai involved.",
        tags=("  existing ", "", "   ", "faramir"),
    )

    tagged = tagger.tag(mention, source)
    assert tagged.tags == ("existing", "faramir", "incident", "systems")
