from __future__ import annotations

import io
import json
import time
from collections.abc import Mapping
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlsplit

import feedparser
import pytest

from faramir.connectors import (
    DiscourseConnector,
    DiscourseParser,
    HackerNewsConnector,
    HackerNewsParser,
    RssAtomConnector,
    RssAtomParser,
)
from faramir.domain.contracts import VolumeBaseline
from faramir.domain.enums import ConnectorTier, ConnectorType
from faramir.domain.models import RawDocument, RawMention, SourceCheckpoint, SourceConfig
from faramir.domain.selectors import SelectorConfig
from faramir.harness.validator import DataContractValidator
from faramir.infrastructure.config import load_data_contract, load_selector_config
from faramir.ports.connectors import Connector, Parser

_REPO_ROOT = Path(__file__).resolve().parents[2]
_CONNECTORS_DIR = _REPO_ROOT / "src" / "faramir" / "connectors"
_FIXTURES_DIR = _REPO_ROOT / "tests" / "fixtures"
_FIXED_NOW = datetime(2025, 1, 16, 12, 0, tzinfo=UTC)


class _FakeFetcher:
    def __init__(self, responses: dict[str, RawDocument] | list[RawDocument]) -> None:
        self._responses = responses
        self.calls: list[tuple[str, Mapping[str, str] | None]] = []

    def fetch(self, url: str, *, headers: Mapping[str, str] | None = None) -> RawDocument:
        self.calls.append((url, headers))
        if isinstance(self._responses, list):
            return self._responses[len(self.calls) - 1]
        if url in self._responses:
            return self._responses[url]
        raise AssertionError(f"Unexpected fetch URL: {url}")


def _doc(
    url: str,
    body: str,
    *,
    content_type: str = "application/json",
    status_code: int = 200,
    not_modified: bool = False,
    next_cursor: str | None = None,
) -> RawDocument:
    return RawDocument(
        url=url,
        status_code=status_code,
        content_type=content_type,
        body=body,
        fetched_at=_FIXED_NOW,
        not_modified=not_modified,
        next_cursor=next_cursor,
    )


def _assert_matches_expected(
    mentions: tuple[RawMention, ...] | list[RawMention], expected_path: Path
) -> None:
    expected = json.loads(expected_path.read_text(encoding="utf-8"))
    assert len(mentions) >= expected["min_expected_items"]
    assert len(mentions) == len(expected["expected_items"])
    fields: list[str] = expected["semantic_fields"]
    for mention, exp_item in zip(mentions, expected["expected_items"], strict=True):
        for field in fields:
            actual = getattr(mention, field)
            exp_val = exp_item[field]
            if field == "published_at":
                assert actual == datetime.fromisoformat(exp_val.replace("Z", "+00:00"))
            else:
                assert actual == exp_val


@pytest.mark.parametrize(
    ("pkg_name", "conn_cls", "parser_cls", "conn_type"),
    [
        ("discourse", DiscourseConnector, DiscourseParser, ConnectorType.DISCOURSE),
        ("hacker_news", HackerNewsConnector, HackerNewsParser, ConnectorType.HACKER_NEWS),
        ("rss_atom", RssAtomConnector, RssAtomParser, ConnectorType.RSS_ATOM),
    ],
)
def test_protocol_compliance_and_yaml_configs_valid(
    pkg_name: str,
    conn_cls: type[DiscourseConnector | HackerNewsConnector | RssAtomConnector],
    parser_cls: type[DiscourseParser | HackerNewsParser | RssAtomParser],
    conn_type: ConnectorType,
) -> None:
    fetcher = _FakeFetcher([])
    connector = conn_cls(fetcher)
    parser = parser_cls()

    assert isinstance(connector, Connector)
    assert isinstance(parser, Parser)
    assert isinstance(connector.parser, Parser)
    assert connector.connector_type == conn_type
    assert connector.tier == ConnectorTier.API_FEED

    selector_cfg, _ = load_selector_config(_CONNECTORS_DIR / pkg_name / "selectors.yaml")
    assert selector_cfg.connector_type == conn_type
    assert selector_cfg.tier == ConnectorTier.API_FEED

    contract = load_data_contract(_CONNECTORS_DIR / pkg_name / "contract.yaml")
    assert contract.field_rules


def test_discourse_parses_golden_fixture_and_derives_fallback_url() -> None:
    posts_json = (_FIXTURES_DIR / "discourse" / "posts.json").read_text(encoding="utf-8")
    expected_path = _FIXTURES_DIR / "discourse" / "expected.json"
    selector_cfg, _ = load_selector_config(_CONNECTORS_DIR / "discourse" / "selectors.yaml")
    source = SourceConfig(
        source_id="discourse-main",
        connector_type=ConnectorType.DISCOURSE,
        base_url="https://forum.example.org/",
    )
    parser = DiscourseParser()
    doc = _doc("https://forum.example.org/posts.json", posts_json)

    mentions = list(parser.parse(doc, source, selector_cfg))
    _assert_matches_expected(mentions, expected_path)
    assert all(m.source_id == "discourse-main" for m in mentions)
    bad_doc = _doc("https://forum.example.org/posts.json", "{bad")
    assert parser.parse(bad_doc, source, selector_cfg) == ()
    assert (
        parser.parse(
            _doc("https://forum.example.org/posts.json", "", status_code=304, not_modified=True),
            source,
            selector_cfg,
        )
        == ()
    )


def test_discourse_pagination_cursors_and_stop_conditions() -> None:
    selector_cfg, _ = load_selector_config(_CONNECTORS_DIR / "discourse" / "selectors.yaml")
    source = SourceConfig(
        source_id="discourse-main",
        connector_type=ConnectorType.DISCOURSE,
        base_url="https://forum.example.org",
    )

    page1_body = json.dumps({"latest_posts": [{"id": 120}, {"id": 110}]})
    page2_body = json.dumps({"latest_posts": [{"id": 109}, {"id": 95}]})
    page3_body = json.dumps({"latest_posts": [{"id": 94}, {"id": 90}]})

    fetcher = _FakeFetcher(
        {
            "https://forum.example.org/posts.json": _doc(
                "https://forum.example.org/posts.json", page1_body
            ),
            "https://forum.example.org/posts.json?before=110": _doc(
                "https://forum.example.org/posts.json?before=110", page2_body, next_cursor="stale"
            ),
            "https://forum.example.org/posts.json?before=95": _doc(
                "https://forum.example.org/posts.json?before=95", page3_body
            ),
        }
    )
    checkpoint = SourceCheckpoint(
        source_id="discourse-main", cursor="95", updated_at=_FIXED_NOW
    )
    docs = list(DiscourseConnector(fetcher).collect(source, selector_cfg, checkpoint=checkpoint))
    assert len(docs) == 2
    assert docs[0].next_cursor == "120"
    assert docs[1].next_cursor is None
    assert [url for url, _ in fetcher.calls] == [
        "https://forum.example.org/posts.json",
        "https://forum.example.org/posts.json?before=110",
    ]

    # Page 1 still yielded unfiltered even when checkpoint cursor is already >= min_post_id
    fetcher_unfiltered = _FakeFetcher(
        {
            "https://forum.example.org/posts.json": _doc(
                "https://forum.example.org/posts.json", page1_body
            )
        }
    )
    high_cp = SourceCheckpoint(source_id="discourse-main", cursor="115", updated_at=_FIXED_NOW)
    docs_unfiltered = list(
        DiscourseConnector(fetcher_unfiltered).collect(source, selector_cfg, checkpoint=high_cp)
    )
    assert len(docs_unfiltered) == 1
    assert docs_unfiltered[0].next_cursor == "120"

    # Non-decreasing min_post_id stops duplicate-page loop
    dup_fetcher = _FakeFetcher(
        [
            _doc("https://forum.example.org/posts.json", page1_body),
            _doc("https://forum.example.org/posts.json?before=110", page1_body),
        ]
    )
    dup_docs = list(DiscourseConnector(dup_fetcher).collect(source, selector_cfg))
    assert len(dup_docs) == 2

    # max_pages caps pagination
    capped_cfg = SelectorConfig.model_validate(
        {
            **selector_cfg.model_dump(),
            "pagination": {"mode": "cursor", "param_name": "before", "max_pages": 1},
        }
    )
    capped_fetcher = _FakeFetcher(
        [_doc("https://forum.example.org/posts.json", page1_body)]
    )
    assert len(list(DiscourseConnector(capped_fetcher).collect(source, capped_cfg))) == 1


def test_hacker_news_parses_golden_fixture_with_distinct_item_urls() -> None:
    hn_json = (_FIXTURES_DIR / "hacker_news" / "algolia_search.json").read_text(encoding="utf-8")
    expected_path = _FIXTURES_DIR / "hacker_news" / "expected.json"
    selector_cfg, _ = load_selector_config(_CONNECTORS_DIR / "hacker_news" / "selectors.yaml")
    source = SourceConfig(
        source_id="hn-main",
        connector_type=ConnectorType.HACKER_NEWS,
        base_url="https://hn.algolia.com/api/v1/search_by_date",
    )
    parser = HackerNewsParser()
    doc = _doc("https://hn.algolia.com/api/v1/search_by_date", hn_json)

    mentions = list(parser.parse(doc, source, selector_cfg))
    _assert_matches_expected(mentions, expected_path)
    assert len({m.canonical_url for m in mentions}) == 3
    assert parser.parse(_doc(doc.url, "not-json"), source, selector_cfg) == ()


def test_hacker_news_multi_keyword_url_merging_and_pagination_stops() -> None:
    selector_cfg, _ = load_selector_config(_CONNECTORS_DIR / "hacker_news" / "selectors.yaml")
    source = SourceConfig(
        source_id="hn-main",
        connector_type=ConnectorType.HACKER_NEWS,
        base_url="https://hn.algolia.com/api/v1/search_by_date?numericFilters=points>10",
        keywords=("faramir", "postgres"),
    )
    older_page0 = json.dumps(
        {
            "nbPages": 3,
            "hits": [{"objectID": "1", "created_at": "2025-01-14T00:00:00Z"}],
        }
    )
    kw2_page0 = json.dumps(
        {
            "nbPages": 2,
            "hits": [{"objectID": "2", "created_at": "2025-01-16T00:00:00Z"}],
        }
    )
    kw2_page1 = json.dumps(
        {
            "nbPages": 2,
            "hits": [{"objectID": "3", "created_at": "2025-01-15T23:00:00Z"}],
        }
    )

    fetcher = _FakeFetcher(
        [
            _doc("https://hn.algolia.com/api/v1/search_by_date?page=0", older_page0),
            _doc("https://hn.algolia.com/api/v1/search_by_date?page=0", kw2_page0),
            _doc("https://hn.algolia.com/api/v1/search_by_date?page=1", kw2_page1),
        ]
    )
    checkpoint = SourceCheckpoint(
        source_id="hn-main",
        last_published_at=datetime(2025, 1, 15, 0, 0, tzinfo=UTC),
        updated_at=_FIXED_NOW,
    )
    docs = list(HackerNewsConnector(fetcher).collect(source, selector_cfg, checkpoint=checkpoint))
    assert len(docs) == 3

    called_urls = [url for url, _ in fetcher.calls]
    assert all(url.count("?") == 1 for url in called_urls)
    first_qs = parse_qs(urlsplit(called_urls[0]).query)
    assert first_qs["numericFilters"] == ["points>10"]
    assert first_qs["query"] == ["faramir"]
    assert first_qs["page"] == ["0"]
    assert first_qs["tags"] == ["(story,comment)"]

    second_qs = parse_qs(urlsplit(called_urls[1]).query)
    third_qs = parse_qs(urlsplit(called_urls[2]).query)
    assert second_qs["query"] == ["postgres"]
    assert second_qs["page"] == ["0"]
    assert third_qs["query"] == ["postgres"]
    assert third_qs["page"] == ["1"]

    # When keywords/extra_params.query are empty (query is None), preserve base_url ?query=
    preserved_source = SourceConfig(
        source_id="hn-main",
        connector_type=ConnectorType.HACKER_NEWS,
        base_url="https://hn.algolia.com/api/v1/search_by_date?query=rust&numericFilters=points>10",
    )
    preserved_body = json.dumps({"nbPages": 1, "hits": []})
    preserved_fetcher = _FakeFetcher(
        [_doc("https://hn.algolia.com/api/v1/search_by_date", preserved_body)]
    )
    list(HackerNewsConnector(preserved_fetcher).collect(preserved_source, selector_cfg))
    preserved_qs = parse_qs(urlsplit(preserved_fetcher.calls[0][0]).query)
    assert preserved_qs["query"] == ["rust"]
    assert preserved_qs["numericFilters"] == ["points>10"]
    assert preserved_qs["page"] == ["0"]


def test_rss_atom_parses_in_memory_tolerates_bozo_and_fallbacks(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    feed_xml = (_FIXTURES_DIR / "rss_atom" / "sample_feed.xml").read_text(encoding="utf-8")
    expected_path = _FIXTURES_DIR / "rss_atom" / "expected.json"
    selector_cfg, _ = load_selector_config(_CONNECTORS_DIR / "rss_atom" / "selectors.yaml")
    source = SourceConfig(
        source_id="rss-main",
        connector_type=ConnectorType.RSS_ATOM,
        base_url="https://blog.example.com/feed.xml",
    )

    observed_inputs: list[tuple[type[Any], bytes]] = []
    real_parse = feedparser.parse

    def _spy_parse(source_arg: Any, *args: Any, **kwargs: Any) -> Any:
        payload_bytes = source_arg.getvalue() if isinstance(source_arg, io.BytesIO) else b""
        observed_inputs.append((type(source_arg), payload_bytes))
        return real_parse(source_arg, *args, **kwargs)

    monkeypatch.setattr(feedparser, "parse", _spy_parse)

    doc = _doc(
        "https://blog.example.com/feed.xml",
        feed_xml,
        content_type="application/rss+xml",
    )
    fetcher = _FakeFetcher({source.base_url: doc})
    collected = list(RssAtomConnector(fetcher).collect(source, selector_cfg))
    assert collected == [doc]

    parser = RssAtomParser()
    mentions = list(parser.parse(collected[0], source, selector_cfg))
    _assert_matches_expected(mentions, expected_path)
    assert observed_inputs == [(io.BytesIO, feed_xml.encode("utf-8"))]

    # 304 Not Modified returns empty
    not_mod = _doc(source.base_url, "", status_code=304, not_modified=True)
    assert parser.parse(not_mod, source, selector_cfg) == ()

    # Bozo=1 feed with entries and published_parsed fallback still succeeds
    monkeypatch.setattr(
        feedparser,
        "parse",
        lambda _body: {
            "bozo": 1,
            "entries": [
                {
                    "link": "/entry-1",
                    "published": "quirky-unparseable-date",
                    "published_parsed": time.gmtime(1736938800),
                    "title": "Bozo Entry",
                    "summary": "<p>Still parsed</p>",
                }
            ],
        },
    )
    bozo_mentions = list(parser.parse(doc, source, selector_cfg))
    assert len(bozo_mentions) == 1
    assert bozo_mentions[0].external_id == "/entry-1"
    assert bozo_mentions[0].canonical_url == "https://blog.example.com/entry-1"
    assert bozo_mentions[0].published_at == datetime(2025, 1, 15, 11, 0, tzinfo=UTC)

    # SSRF/stdin-like doc.body values must stay strictly in-memory and return ()
    monkeypatch.undo()
    for risky_body in ("http://169.254.169.254/latest/meta-data/", "-"):
        risky_doc = _doc(source.base_url, risky_body, content_type="application/rss+xml")
        assert parser.parse(risky_doc, source, selector_cfg) == ()


@pytest.mark.parametrize(
    ("pkg_name", "parser_cls", "fixture_subpath", "base_url", "doc_url", "content_type"),
    [
        (
            "discourse",
            DiscourseParser,
            "discourse/posts.json",
            "https://forum.example.org",
            "https://forum.example.org/posts.json",
            "application/json",
        ),
        (
            "hacker_news",
            HackerNewsParser,
            "hacker_news/algolia_search.json",
            "https://hn.algolia.com/api/v1/search_by_date",
            "https://hn.algolia.com/api/v1/search_by_date",
            "application/json",
        ),
        (
            "rss_atom",
            RssAtomParser,
            "rss_atom/sample_feed.xml",
            "https://blog.example.com/feed.xml",
            "https://blog.example.com/feed.xml",
            "application/rss+xml",
        ),
    ],
)
def test_tier1_fixture_batches_pass_data_contract_validator(
    pkg_name: str,
    parser_cls: type[DiscourseParser | HackerNewsParser | RssAtomParser],
    fixture_subpath: str,
    base_url: str,
    doc_url: str,
    content_type: str,
) -> None:
    selector_cfg, _ = load_selector_config(_CONNECTORS_DIR / pkg_name / "selectors.yaml")
    contract = load_data_contract(_CONNECTORS_DIR / pkg_name / "contract.yaml")
    source = SourceConfig(
        source_id=contract.source_id,
        connector_type=selector_cfg.connector_type,
        base_url=base_url,
    )
    body = (_FIXTURES_DIR / fixture_subpath).read_text(encoding="utf-8")
    doc = _doc(doc_url, body, content_type=content_type)
    mentions = parser_cls().parse(doc, source, selector_cfg)
    baseline = VolumeBaseline(source_id=contract.source_id, run_count=0, median_items=0.0)
    validator = DataContractValidator(clock=lambda: _FIXED_NOW)

    report = validator.validate(mentions, contract, baseline)
    assert report.passed is True, f"Contract failed for {pkg_name}: {report.violations}"
