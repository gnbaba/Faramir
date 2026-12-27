from __future__ import annotations

import ast
import io
import json
import os
import subprocess
import sys
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path
from types import TracebackType
from typing import Any
from uuid import uuid4

import httpx
import pytest
import yaml
from rich.console import Console
from typer.testing import CliRunner

from faramir.connectors.discovery import (
    DiscoveryPreview,
    SourceDiscoveryService,
    slugify_source_id,
)
from faramir.connectors.registry import build_default_registry
from faramir.domain import (
    ConnectorType,
    DataContract,
    FetchError,
    PolicyBlockedError,
    RawDocument,
    RawMention,
    RunStatus,
    ScrapeRun,
    SelectorConfig,
    SourceConfig,
)
from faramir.domain.enums import LlmErrorCategory
from faramir.domain.exceptions import JobCancelledError, LlmPermanentError, LlmTransientError
from faramir.domain.schemas import (
    ExtractionFieldSpec,
    ExtractionFieldType,
    ExtractionPreset,
    ExtractionSchema,
)
from faramir.harness.validator import DataContractValidator
from faramir.healing.loop import validate_repair_boundaries
from faramir.infrastructure.config import (
    AppConfig,
    load_app_config,
    load_data_contract,
    load_selector_config,
    parse_selector_yaml,
)
from faramir.infrastructure.llm import OpenAICompatibleRepairer
from faramir.interfaces import cli as cli_mod
from faramir.interfaces.bootstrap import (
    DbReadContainer,
    DiscoveryContainer,
    append_source_to_config,
    build_discovery_service,
    resolve_default_migrations_dir,
)
from faramir.interfaces.console import render_discovery_preview

_REPO_ROOT = Path(__file__).resolve().parents[2]
_RUNNER = CliRunner()
_NOW = datetime(2026, 12, 13, 10, 0, tzinfo=UTC)

_SAMPLE_RSS_XML = """<?xml version="1.0" encoding="UTF-8"?>
<rss version="2.0">
  <channel>
    <title>Engineering Feed</title>
    <link>https://blog.example.com</link>
    <item>
      <guid>post-1</guid>
      <title>Post One</title>
      <link>https://blog.example.com/posts/1</link>
      <author>alice</author>
      <pubDate>Sun, 13 Dec 2026 09:00:00 GMT</pubDate>
      <description>Postgres indexing improvements for signal ingestion.</description>
    </item>
    <item>
      <guid>post-2</guid>
      <title>Post Two</title>
      <link>https://blog.example.com/posts/2</link>
      <author>bob</author>
      <pubDate>Sun, 13 Dec 2026 08:00:00 GMT</pubDate>
      <description>Deterministic selectors reduce scraping drift.</description>
    </item>
    <item>
      <guid>post-3</guid>
      <title>Post Three</title>
      <link>https://blog.example.com/posts/3</link>
      <author>carol</author>
      <pubDate>Sun, 13 Dec 2026 07:00:00 GMT</pubDate>
      <description>Zero LLM default path keeps cron jobs predictable.</description>
    </item>
    <item>
      <guid>post-4</guid>
      <title>Post Four</title>
      <link>https://blog.example.com/posts/4</link>
      <author>dave</author>
      <pubDate>Sun, 13 Dec 2026 06:00:00 GMT</pubDate>
      <description>Fourth item should be capped at 3 preview rows.</description>
    </item>
  </channel>
</rss>
"""

_SAMPLE_DISCOURSE_JSON = json.dumps(
    {
        "latest_posts": [
            {
                "id": 101,
                "topic_id": 55,
                "topic_slug": "postgres-upgrade",
                "topic_title": "Postgres upgrade tips",
                "post_number": 1,
                "username": "alice",
                "created_at": "2026-12-13T09:00:00Z",
                "cooked": "<p>Upgraded cleanly with zero downtime.</p>",
            },
            {
                "id": 102,
                "topic_id": 55,
                "topic_slug": "postgres-upgrade",
                "topic_title": "Postgres upgrade tips",
                "post_number": 2,
                "username": "bob",
                "created_at": "2026-12-13T09:05:00Z",
                "cooked": "<p>Confirmed advisory locks worked well.</p>",
            },
        ]
    }
)

_SAMPLE_HN_JSON = json.dumps(
    {
        "hits": [
            {
                "objectID": "42001",
                "story_id": 42001,
                "author": "pg_fan",
                "created_at": "2026-12-13T09:00:00Z",
                "title": "Show HN: Faramir ingestion engine",
                "story_text": "PostgreSQL-native public signal engine.",
                "url": "https://example.org/faramir",
            }
        ],
        "nbPages": 1,
    }
)

_CUSTOM_HTML = """<!doctype html>
<html>
  <body>
    <section class="feedback-item" data-id="fb-1">
      <a class="item-link" href="/items/fb-1">Item 1</a>
      <time class="item-date" datetime="2026-12-13T09:00:00Z">Dec 13</time>
      <p class="item-text">Great telemetry and deterministic contracts.</p>
    </section>
    <section class="feedback-item" data-id="fb-2">
      <a class="item-link" href="/items/fb-2">Item 2</a>
      <time class="item-date" datetime="2026-12-13T08:00:00Z">Dec 13</time>
      <p class="item-text">Works smoothly on Windows 11.</p>
    </section>
  </body>
</html>
"""

_VALID_DRAFT_YAML = """version: "1.0.0"
connector_type: static_html
tier: 2
engine: parsel_html
item_selector: "css:section.feedback-item"
pagination:
  mode: next_link
  next_selector: "css:a.next::attr(href)"
  max_pages: 5
fields:
  external_id:
    expr:
      - "xpath:./@data-id"
    transform: strip
    required: true
  canonical_url:
    expr:
      - "css:a.item-link::attr(href)"
    transform: resolve_relative_url
    required: true
  published_at:
    expr:
      - "css:time.item-date::attr(datetime)"
    transform: parse_iso_or_fuzzy_utc
    required: false
  title:
    expr:
      - "css:a.item-link::text"
    transform: strip
    required: false
  body:
    expr:
      - "css:p.item-text::text"
    transform: join_whitespace
    required: true
"""


class _FakeFetcher:
    def __init__(self, responses: Mapping[str, RawDocument | Exception]) -> None:
        self._responses = dict(responses)
        self.requested_urls: list[str] = []

    def fetch(self, url: str, *, headers: Mapping[str, str] | None = None) -> RawDocument:
        self.requested_urls.append(url)
        outcome = self._responses.get(url)
        if outcome is None:
            raise FetchError(url, "Not found", status_code=404)
        if isinstance(outcome, Exception):
            raise outcome
        return outcome


def _doc(url: str, body: str, content_type: str = "text/html") -> RawDocument:
    return RawDocument(
        url=url,
        status_code=200,
        content_type=content_type,
        body=body,
        fetched_at=_NOW,
    )


def _default_spec_loader(
    connector_type: ConnectorType,
    source_id: str,
) -> tuple[SelectorConfig, DataContract]:
    registry = build_default_registry()
    spec, _ = load_selector_config(registry.get_default_selector_path(connector_type))
    contract = load_data_contract(
        registry.get_default_contract_path(connector_type),
        source_id=source_id,
    )
    return spec, contract


def _build_service(
    responses: Mapping[str, RawDocument | Exception],
    *,
    selector_drafter: Any = None,
) -> tuple[SourceDiscoveryService, _FakeFetcher]:
    fetcher = _FakeFetcher(responses)
    service = SourceDiscoveryService(
        fetcher=fetcher,
        registry=build_default_registry(),
        validator=DataContractValidator(),
        default_spec_loader=_default_spec_loader,
        selector_drafter=selector_drafter,
    )
    return service, fetcher


def test_slugify_source_id_valid_and_collision_safe() -> None:
    slug = slugify_source_id("https://www.Meta.Discourse.org/latest")
    assert slug == "meta-discourse-org"
    assert slugify_source_id("https://www.Meta.Discourse.org/", existing_ids={slug}) == (
        "meta-discourse-org_2"
    )
    assert (
        slugify_source_id(
            "https://www.Meta.Discourse.org/",
            existing_ids={slug, "meta-discourse-org_2"},
        )
        == "meta-discourse-org_3"
    )
    # Very short host pads safely to valid SourceConfig slug
    short_slug = slugify_source_id("https://x/feed")
    SourceConfig(
        source_id=short_slug,
        connector_type=ConnectorType.RSS_ATOM,
        base_url="https://x/feed",
    )


def test_discovery_container_closes_both_clients_on_normal_and_error_exit() -> None:
    env = {
        "FARAMIR_LLM_BASE_URL": "https://api.example.test/v1",
        "FARAMIR_LLM_MODEL": "gpt-4o-mini",
        "FARAMIR_LLM_API_KEY": "sk-secret",
    }
    with build_discovery_service(enable_llm=True, environ=env) as container:
        assert isinstance(container, DiscoveryContainer)
        assert container.llm_enabled is True
        assert container.llm_client is not None
        assert not container.http_client.is_closed
        assert not container.llm_client.is_closed
    assert container.http_client.is_closed is True
    assert container.llm_client.is_closed is True
    container.close()  # idempotent

    # Error inside context still closes both clients deterministically
    errored_container: DiscoveryContainer | None = None
    with pytest.raises(RuntimeError, match="boom"), build_discovery_service(
        enable_llm=True, environ=env
    ) as c_err:
        errored_container = c_err
        raise RuntimeError("boom")
    assert errored_container is not None
    assert errored_container.http_client.is_closed is True
    assert errored_container.llm_client is not None
    assert errored_container.llm_client.is_closed is True


def test_discovery_robots_blocked_and_userinfo_rejected() -> None:
    service, _ = _build_service(
        {
            "https://blocked.example.com/forum": PolicyBlockedError(
                "https://blocked.example.com/forum", "Blocked by robots.txt"
            )
        }
    )
    with pytest.raises(PolicyBlockedError):
        service.discover("https://blocked.example.com/forum")

    with pytest.raises(ValueError, match="embedded username or password"):
        service.discover("https://user:pass@blocked.example.com/forum")


def test_discovery_direct_rss_and_alternate_link_feed_detection() -> None:
    # 1. Direct RSS feed (capped at 3 sample rows)
    direct_url = "https://blog.example.com/feed.xml"
    service, _ = _build_service(
        {direct_url: _doc(direct_url, _SAMPLE_RSS_XML, content_type="application/rss+xml")}
    )
    preview = service.discover(direct_url)
    assert preview.connector_type == ConnectorType.RSS_ATOM
    assert preview.base_url == direct_url
    assert preview.contract_passed is True
    assert len(preview.sample_mentions) == 3

    # 2. HTML <link rel="alternate"> resolves relative href and fetches through Fetcher
    home_url = "https://news.example.com/articles"
    resolved_feed = "https://news.example.com/rss/latest.xml"
    html_with_link = (
        '<html><head>'
        '<link rel="alternate" type="application/rss+xml; charset=utf-8" href="/rss/latest.xml">'
        "</head><body><h1>News</h1></body></html>"
    )
    alt_service, alt_fetcher = _build_service(
        {
            home_url: _doc(home_url, html_with_link),
            resolved_feed: _doc(
                resolved_feed, _SAMPLE_RSS_XML, content_type="application/rss+xml"
            ),
        }
    )
    alt_preview = alt_service.discover(home_url)
    assert alt_preview.connector_type == ConnectorType.RSS_ATOM
    assert alt_preview.base_url == resolved_feed
    assert resolved_feed in alt_fetcher.requested_urls
    assert alt_preview.contract_passed is True
    assert len(alt_preview.sample_mentions) == 3


def test_discovery_discourse_requires_strict_latest_posts_json_and_ignores_spa_html() -> None:
    # Real Discourse forum
    forum_url = "https://community.example.org/latest"
    posts_url = "https://community.example.org/posts.json"
    service, _ = _build_service(
        {
            forum_url: _doc(forum_url, "<html><body>Discourse</body></html>"),
            posts_url: _doc(posts_url, _SAMPLE_DISCOURSE_JSON, content_type="application/json"),
        }
    )
    preview = service.discover(forum_url)
    assert preview.connector_type == ConnectorType.DISCOURSE
    assert preview.base_url == "https://community.example.org"
    assert preview.contract_passed is True
    assert len(preview.sample_mentions) == 2

    # SPA catch-all returning 200 OK HTML at /posts.json MUST NOT false-positive as Discourse
    spa_url = "https://spa.example.app/discussions"
    spa_posts = "https://spa.example.app/posts.json"
    spa_html = "<html><body><div id='root'>SPA Shell</div></body></html>"
    spa_service, _ = _build_service(
        {
            spa_url: _doc(spa_url, spa_html),
            spa_posts: _doc(spa_posts, spa_html, content_type="text/html"),
        }
    )
    spa_preview = spa_service.discover(spa_url)
    assert spa_preview.connector_type == ConnectorType.STATIC_HTML
    assert spa_preview.needs_manual_selectors is True


def test_discovery_hacker_news_algolia_detected_directly() -> None:
    hn_url = "https://hn.algolia.com/api/v1/search_by_date?tags=story"
    service, _ = _build_service(
        {hn_url: _doc(hn_url, _SAMPLE_HN_JSON, content_type="application/json")}
    )
    preview = service.discover(hn_url)
    assert preview.connector_type == ConnectorType.HACKER_NEWS
    assert preview.base_url == hn_url
    assert preview.contract_passed is True
    assert len(preview.sample_mentions) == 1


def test_discovery_static_html_llm_drafter_boundaries_and_no_llm_fallback() -> None:
    target_url = "https://custom.example.com/feedback"
    html_doc = _doc(target_url, _CUSTOM_HTML)

    # 1. No LLM configured -> clean needs_manual_selectors fallback
    no_llm_service, _ = _build_service({target_url: html_doc}, selector_drafter=None)
    no_llm_preview = no_llm_service.discover(target_url)
    assert no_llm_preview.connector_type == ConnectorType.STATIC_HTML
    assert no_llm_preview.needs_manual_selectors is True
    assert no_llm_preview.sample_mentions == ()
    assert any("FARAMIR_LLM_BASE_URL" in note for note in no_llm_preview.notes)

    # 2. LLM drafter with tampered max_pages or ReDoS pattern rejected by boundary guard
    tampered_max_pages = _VALID_DRAFT_YAML.replace("max_pages: 5", "max_pages: 99")
    redos_yaml = _VALID_DRAFT_YAML.replace(
        "transform: strip\n    required: true",
        'transform: regex_group\n    pattern: "(a+)+$"\n    required: true',
    )

    def _make_mock_llm_transport(proposed_yaml: str) -> httpx.MockTransport:
        def _handler(request: httpx.Request) -> httpx.Response:
            body = json.loads(request.content.decode("utf-8"))
            assert "<untrusted_dom_snippet>" in body["messages"][1]["content"]
            content = json.dumps({"proposed_yaml": proposed_yaml, "rationale": "drafted"})
            return httpx.Response(200, json={"choices": [{"message": {"content": content}}]})

        return httpx.MockTransport(_handler)

    template_spec, _ = _default_spec_loader(ConnectorType.STATIC_HTML, "custom-example-com")
    for bad_yaml in (tampered_max_pages, redos_yaml):
        with httpx.Client(transport=_make_mock_llm_transport(bad_yaml)) as client:
            repairer = OpenAICompatibleRepairer(
                base_url="https://llm.example.test/v1",
                model="test-model",
                client=client,
                api_key="sk-secret",
            )
            proposal = repairer.draft_static_html_selectors(html_doc, template_spec)
            assert proposal is not None
            candidate = parse_selector_yaml(proposal.proposed_yaml)
            assert validate_repair_boundaries(template_spec, candidate) is not None

    # 3. Valid LLM draft passes boundary checks and extracts preview mentions
    with httpx.Client(transport=_make_mock_llm_transport(_VALID_DRAFT_YAML)) as client:
        repairer = OpenAICompatibleRepairer(
            base_url="https://llm.example.test/v1",
            model="test-model",
            client=client,
            api_key="sk-secret",
        )

        def _guarded(
            doc: RawDocument,
            tmpl: SelectorConfig,
            extraction_schema: ExtractionSchema | None = None,
        ) -> tuple[SelectorConfig, str] | None:
            proposal = repairer.draft_static_html_selectors(
                doc, tmpl, extraction_schema=extraction_schema
            )
            if proposal is None:
                return None
            cand = parse_selector_yaml(proposal.proposed_yaml)
            if validate_repair_boundaries(tmpl, cand) is not None:
                return None
            return cand, proposal.proposed_yaml

        llm_service, _ = _build_service({target_url: html_doc}, selector_drafter=_guarded)
        llm_preview = llm_service.discover(target_url)

    assert llm_preview.connector_type == ConnectorType.STATIC_HTML
    assert llm_preview.needs_manual_selectors is False
    assert llm_preview.contract_passed is True
    assert llm_preview.custom_selector_yaml is not None
    assert llm_preview.custom_selector_config is not None
    assert len(llm_preview.sample_mentions) == 2


def test_append_source_to_config_preserves_comments_splices_escapes_and_mirrors_selectors(
    tmp_path: Path,
) -> None:
    cfg_path = tmp_path / "config.yaml"
    cfg_path.write_text(
        (
            "# Top header comment MUST survive\n"
            'database_url: "${DATABASE_URL}"\n'
            "schedule_interval_minutes: 60\n"
            "\n"
            "# Sources comment\n"
            "sources:\n"
            "  - source_id: existing-src\n"
            "    connector_type: rss_atom\n"
            '    base_url: "https://existing.example.com/feed.xml"\n'
            "\n"
            "# Trailing section comment MUST stay before tag_rules\n"
            "tag_rules:\n"
            "  - tag: bug_report\n"
            '    keywords: ["bug"]\n'
        ),
        encoding="utf-8",
    )

    first_src = SourceConfig(
        source_id="special-site",
        connector_type=ConnectorType.STATIC_HTML,
        base_url="https://example.com/feed?a=1&b=2#frag",
        keywords=("price: $10", "tag #1 & more"),
        selector_path="selectors/special-site.yaml",
    )
    append_source_to_config(
        config_path=cfg_path,
        source=first_src,
        custom_selector_yaml=_VALID_DRAFT_YAML,
    )

    updated_text = cfg_path.read_text(encoding="utf-8")
    assert "# Top header comment MUST survive" in updated_text
    assert 'database_url: "${DATABASE_URL}"' in updated_text
    assert "# Trailing section comment MUST stay before tag_rules" in updated_text
    assert updated_text.index("special-site") < updated_text.index("tag_rules:")
    assert (tmp_path / "selectors" / "special-site.yaml").is_file()

    loaded = load_app_config(
        cfg_path,
        environ={"DATABASE_URL": "postgresql://u:p@localhost:5432/faramir"},
    )
    assert [s.source_id for s in loaded.sources] == ["existing-src", "special-site"]
    assert loaded.sources[1].keywords == ("price: $10", "tag #1 & more")
    assert loaded.sources[1].base_url == "https://example.com/feed?a=1&b=2#frag"
    assert [r.tag for r in loaded.tag_rules] == ["bug_report"]

    # Second append mirrors existing selectors/special-site.yaml cleanly
    second_src = SourceConfig(
        source_id="second-site",
        connector_type=ConnectorType.RSS_ATOM,
        base_url="https://second.example.com/rss.xml",
    )
    append_source_to_config(config_path=cfg_path, source=second_src)
    loaded2 = load_app_config(
        cfg_path,
        environ={"DATABASE_URL": "postgresql://u:p@localhost:5432/faramir"},
    )
    assert [s.source_id for s in loaded2.sources] == [
        "existing-src",
        "special-site",
        "second-site",
    ]

    # Duplicate source_id rejected without modifying file
    with pytest.raises(ValueError, match="Duplicate source_id"):
        append_source_to_config(config_path=cfg_path, source=second_src)

    # Empty `sources: []` inline list handled cleanly
    empty_cfg = tmp_path / "empty_sources.yaml"
    empty_cfg.write_text(
        '# Keep me\ndatabase_url: "${DATABASE_URL}"\nsources: []\n',
        encoding="utf-8",
    )
    append_source_to_config(config_path=empty_cfg, source=second_src)
    empty_loaded = load_app_config(
        empty_cfg,
        environ={"DATABASE_URL": "postgresql://u:p@localhost:5432/faramir"},
    )
    assert [s.source_id for s in empty_loaded.sources] == ["second-site"]
    assert "# Keep me" in empty_cfg.read_text(encoding="utf-8")


def test_cli_add_missing_config_yes_autosuffix_and_manual_fallback(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # 1. Missing config exits 1 with 'faramir init' hint BEFORE fetching
    def _forbid_discovery(**kwargs: Any) -> Any:
        raise AssertionError("Discovery must not run when config.yaml is missing")

    monkeypatch.setattr(cli_mod, "build_discovery_service", _forbid_discovery)
    missing_res = _RUNNER.invoke(
        cli_mod.app,
        ["add", "https://blog.example.com/feed.xml", "--config", str(tmp_path / "missing.yaml")],
    )
    assert missing_res.exit_code == 1
    assert "faramir init" in missing_res.output

    # 2. Valid config + RSS discovery + second URL on same domain auto-suffixes _2
    cfg_path = tmp_path / "config.yaml"
    cfg_path.write_text(
        'database_url: "${DATABASE_URL}"\nsources: []\n',
        encoding="utf-8",
    )
    rss_url_1 = "https://blog.example.com/feed.xml"
    rss_url_2 = "https://blog.example.com/changelog.xml"
    manual_url = "https://manual.example.com/posts"

    service, _ = _build_service(
        {
            rss_url_1: _doc(rss_url_1, _SAMPLE_RSS_XML, content_type="application/rss+xml"),
            rss_url_2: _doc(rss_url_2, _SAMPLE_RSS_XML, content_type="application/rss+xml"),
            manual_url: _doc(manual_url, "<html><body><p>Plain page</p></body></html>"),
        }
    )
    monkeypatch.setattr(
        cli_mod,
        "build_discovery_service",
        lambda **kwargs: DiscoveryContainer(
            service=service,
            http_client=httpx.Client(),
            llm_client=None,
            llm_enabled=False,
        ),
    )

    add1 = _RUNNER.invoke(
        cli_mod.app,
        ["add", rss_url_1, "--config", str(cfg_path), "--keywords", "postgres,ci", "--yes"],
    )
    assert add1.exit_code == 0, add1.output
    assert "blog-example-com" in add1.output

    add2 = _RUNNER.invoke(
        cli_mod.app,
        ["add", rss_url_2, "--config", str(cfg_path), "--yes"],
    )
    assert add2.exit_code == 0, add2.output
    assert "blog-example-com-changelog" in add2.output

    # Duplicate path collision falls back cleanly to _2
    add2_dup = _RUNNER.invoke(
        cli_mod.app,
        ["add", rss_url_2, "--config", str(cfg_path), "--yes"],
    )
    assert add2_dup.exit_code == 0, add2_dup.output
    assert "blog-example-com-changelog_2" in add2_dup.output

    # 3. No-LLM static_html fallback: decline exits 0 without modifying config
    before_decline = cfg_path.read_text(encoding="utf-8")
    add_decline = _RUNNER.invoke(
        cli_mod.app,
        ["add", manual_url, "--config", str(cfg_path)],
        input="n\n",
    )
    assert add_decline.exit_code == 0, add_decline.output
    assert cfg_path.read_text(encoding="utf-8") == before_decline

    # Confirming with --yes writes starter selectors/<source_id>.yaml and appends source
    add_manual = _RUNNER.invoke(
        cli_mod.app,
        ["add", manual_url, "--config", str(cfg_path), "--yes"],
    )
    assert add_manual.exit_code == 0, add_manual.output
    assert (tmp_path / "selectors" / "manual-example-com.yaml").is_file()
    raw_cfg = yaml.safe_load(cfg_path.read_text(encoding="utf-8"))
    assert [s["source_id"] for s in raw_cfg["sources"]] == [
        "blog-example-com",
        "blog-example-com-changelog",
        "blog-example-com-changelog_2",
        "manual-example-com",
    ]


def test_render_discovery_preview_cp1252_safe() -> None:
    raw_buffer = io.BytesIO()
    cp1252_stream = io.TextIOWrapper(raw_buffer, encoding="cp1252", errors="strict")
    console = Console(file=cp1252_stream, safe_box=True, force_terminal=True)
    preview = DiscoveryPreview(
        source_id="blog-example-com",
        connector_type=ConnectorType.RSS_ATOM,
        base_url="https://blog.example.com/feed.xml",
        sample_mentions=(
            RawMention(
                source_id="blog-example-com",
                selector_version="1.0.0",
                fetched_at=_NOW,
                author_handle="alice",
                published_at=_NOW,
                title="[bold]Title[/bold]",
                body="Signal excerpt",
                canonical_url="https://blog.example.com/1",
            ),
        ),
        contract_passed=True,
        contract_violations=(),
        notes=("Discovered RSS feed",),
    )
    render_discovery_preview(preview, rich_enabled=True, console=console)
    cp1252_stream.flush()
    rendered = raw_buffer.getvalue().decode("cp1252")
    rendered.encode("cp1252", errors="strict")
    assert "blog-example-com" in rendered
    assert "Signal excerpt" in rendered


class _FakePool:
    def __init__(self) -> None:
        self.closed = False

    def __enter__(self) -> _FakePool:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        self.close()

    @contextmanager
    def connection(self) -> Iterator[Any]:
        yield object()

    def close(self) -> None:
        self.closed = True


def test_migrations_dir_resolution_default_migrate_and_write_only_auto_migrate(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    custom_mig = tmp_path / "custom_migrations"
    custom_mig.mkdir()
    assert resolve_default_migrations_dir(custom_mig) == custom_mig
    assert (
        resolve_default_migrations_dir(environ={"FARAMIR_MIGRATIONS_DIR": str(custom_mig)})
        == custom_mig
    )

    # Plain `faramir migrate` works with default --migrations-dir=None
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("DATABASE_URL", "postgresql://u:p@localhost:5432/faramir")
    monkeypatch.setenv("FARAMIR_MIGRATIONS_DIR", str(custom_mig))
    monkeypatch.setattr(cli_mod, "create_pool", lambda _url, **kw: _FakePool())
    seen_dirs: list[Path] = []

    def _fake_run_migrations(_pool: Any, mdir: Path) -> tuple[str, ...]:
        seen_dirs.append(mdir)
        return ("001_initial_schema.sql",)

    monkeypatch.setattr(cli_mod, "run_migrations", _fake_run_migrations)
    mig_res = _RUNNER.invoke(cli_mod.app, ["migrate"])
    assert mig_res.exit_code == 0, mig_res.output
    assert seen_dirs == [custom_mig]

    # Write-only auto-migration invariant: run/schedule call ensure_migrations_applied
    cfg_path = tmp_path / "config.yaml"
    cfg_path.write_text(
        (
            'database_url: "postgresql://u:p@localhost:5432/faramir"\n'
            "sources:\n"
            "  - source_id: rss-one\n"
            "    connector_type: rss_atom\n"
            '    base_url: "https://example.com/feed.xml"\n'
        ),
        encoding="utf-8",
    )

    migrate_calls: list[Any] = []

    def _spy_ensure_migrations(pool: Any) -> tuple[str, ...]:
        migrate_calls.append(pool)
        return ()

    monkeypatch.setattr(cli_mod, "ensure_migrations_applied", _spy_ensure_migrations)

    class _StubRepo:
        def list_mentions(self, **kwargs: Any) -> tuple[Any, ...]:
            return ()

        def list_extra_field_keys(self, **kwargs: Any) -> tuple[str, ...]:
            return ()

        def count_by_source(self, source_id: str | None = None) -> Mapping[str, int]:
            return {}

        def get_latest_runs_by_source(self, source_id: str | None = None) -> Mapping[str, Any]:
            return {}

        def get_active(self, source_id: str) -> None:
            return None

        def count_pending_by_source(self, source_id: str | None = None) -> Mapping[str, int]:
            return {}

    class _StubContainer:
        def __init__(self, app_cfg: AppConfig) -> None:
            self.config = app_cfg
            self.pool = _FakePool()
            self.mention_repo = _StubRepo()

        def __enter__(self) -> _StubContainer:
            return self

        def __exit__(self, *args: Any) -> None:
            self.pool.close()

    class _StubScheduler:
        def __init__(self, container: Any, **kwargs: Any) -> None:
            self.container = container

        def start(self) -> None:
            return None

    monkeypatch.setattr(cli_mod, "build_container", lambda cfg, **kw: _StubContainer(cfg))
    monkeypatch.setattr(cli_mod, "SourceScheduler", _StubScheduler)
    stub_repo = _StubRepo()
    monkeypatch.setattr(
        cli_mod,
        "build_db_container",
        lambda cfg: DbReadContainer(
            config=cfg,
            pool=_FakePool(),
            mention_repo=stub_repo,  # type: ignore[arg-type]
            run_repo=stub_repo,  # type: ignore[arg-type]
            selector_repo=stub_repo,  # type: ignore[arg-type]
            quarantine_repo=stub_repo,  # type: ignore[arg-type]
        ),
    )
    monkeypatch.setattr(
        cli_mod,
        "run_configured_sources",
        lambda _c, source_id=None: (
            ScrapeRun(
                run_id=uuid4(),
                source_id="rss-one",
                connector_type=ConnectorType.RSS_ATOM,
                selector_version="1.0.0+12345678",
                status=RunStatus.SUCCEEDED,
                started_at=_NOW,
                finished_at=_NOW,
            ),
        ),
    )

    run_default = _RUNNER.invoke(cli_mod.app, ["run", "--config", str(cfg_path)])
    assert run_default.exit_code == 0, run_default.output
    assert len(migrate_calls) == 1

    run_skip = _RUNNER.invoke(
        cli_mod.app, ["run", "--config", str(cfg_path), "--no-auto-migrate"]
    )
    assert run_skip.exit_code == 0, run_skip.output
    assert len(migrate_calls) == 1

    sched_default = _RUNNER.invoke(cli_mod.app, ["schedule", "--config", str(cfg_path)])
    assert sched_default.exit_code == 0, sched_default.output
    assert len(migrate_calls) == 2

    sched_skip = _RUNNER.invoke(
        cli_mod.app, ["schedule", "--config", str(cfg_path), "--no-auto-migrate"]
    )
    assert sched_skip.exit_code == 0, sched_skip.output
    assert len(migrate_calls) == 2

    # Read-only commands MUST NEVER call ensure_migrations_applied
    status_res = _RUNNER.invoke(cli_mod.app, ["status", "--config", str(cfg_path)])
    assert status_res.exit_code == 0, status_res.output
    inspect_res = _RUNNER.invoke(cli_mod.app, ["inspect", "--config", str(cfg_path)])
    assert inspect_res.exit_code == 0, inspect_res.output
    export_res = _RUNNER.invoke(
        cli_mod.app,
        ["export", "--config", str(cfg_path), "--output", str(tmp_path / "out.jsonl")],
    )
    assert export_res.exit_code == 0, export_res.output
    mcp_print = _RUNNER.invoke(
        cli_mod.app,
        ["mcp", "--print-config", "--config", str(cfg_path)],
    )
    assert mcp_print.exit_code == 0
    assert len(migrate_calls) == 2


def test_cli_init_offers_dotenv_template_without_overwriting_existing(tmp_path: Path) -> None:
    cfg_1 = tmp_path / "dir1" / "config.yaml"
    res = _RUNNER.invoke(
        cli_mod.app,
        ["init", "--output", str(cfg_1)],
        input="rss_atom\npostgres\n60\ny\ny\n",
    )
    assert res.exit_code == 0, res.output
    dotenv_1 = cfg_1.parent / ".env"
    assert dotenv_1.is_file()
    assert "DATABASE_URL=" in dotenv_1.read_text(encoding="utf-8")

    # Never overwrites an existing .env
    dir_2 = tmp_path / "dir2"
    dir_2.mkdir()
    existing_dotenv = dir_2 / ".env"
    existing_dotenv.write_text("DATABASE_URL=custom_keep_me\n", encoding="utf-8")
    cfg_2 = dir_2 / "config.yaml"
    res2 = _RUNNER.invoke(
        cli_mod.app,
        ["init", "--output", str(cfg_2)],
        input="rss_atom\npostgres\n60\ny\n",
    )
    assert res2.exit_code == 0, res2.output
    assert existing_dotenv.read_text(encoding="utf-8") == "DATABASE_URL=custom_keep_me\n"


def test_dip_discovery_module_has_zero_forbidden_imports() -> None:
    discovery_path = _REPO_ROOT / "src" / "faramir" / "connectors" / "discovery.py"
    tree = ast.parse(discovery_path.read_text(encoding="utf-8"), filename=str(discovery_path))
    forbidden_roots = {"yaml", "httpx", "psycopg", "rich"}
    forbidden_prefixes = ("faramir.infrastructure", "faramir.interfaces")
    violations: list[str] = []

    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                name = alias.name
                root = name.split(".")[0]
                if root in forbidden_roots or name.startswith(forbidden_prefixes):
                    violations.append(f"import {name}")
        elif isinstance(node, ast.ImportFrom) and node.module:
            mod = node.module
            root = mod.split(".")[0]
            if root in forbidden_roots or mod.startswith(forbidden_prefixes):
                violations.append(f"from {mod} import ...")

    assert violations == []

    # Isolated subprocess check
    src_parent = str(_REPO_ROOT / "src")
    script = (
        "import sys; import faramir.connectors.discovery; "
        "bad = [m for m in sys.modules if m in {'yaml','httpx','psycopg','rich'} "
        "or m.startswith(('yaml.','httpx.','psycopg.','rich.',"
        "'faramir.infrastructure','faramir.interfaces'))]; "
        "assert not bad, f'Forbidden imports loaded: {bad}'"
    )
    proc = subprocess.run(
        [sys.executable, "-c", script],
        capture_output=True,
        text=True,
        check=False,
        env={**os.environ, "PYTHONPATH": src_parent},
    )
    assert proc.returncode == 0, f"stderr={proc.stderr} stdout={proc.stdout}"


def test_append_source_with_sqlite_default_placeholder_and_zero_docker_cli_round_trip(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("DATABASE_URL", raising=False)
    monkeypatch.setenv("FARAMIR_NO_DOTENV", "1")
    monkeypatch.chdir(tmp_path)

    cfg_path = tmp_path / "config.yaml"

    # 1. Zero-config `faramir init --non-interactive` emits SQLite default placeholder
    init_res = _RUNNER.invoke(
        cli_mod.app,
        ["init", "--non-interactive", "--sources", "rss_atom", "--output", str(cfg_path)],
    )
    assert init_res.exit_code == 0, init_res.output
    raw_cfg_text = cfg_path.read_text(encoding="utf-8")
    assert 'database_url: "${DATABASE_URL:-sqlite:///faramir.db}"' in raw_cfg_text
    assert "SQLite" in init_res.output
    assert "DATABASE_URL=postgresql://" in init_res.output

    # 2. append_source_to_config handles ${DATABASE_URL:-sqlite:///faramir.db} cleanly
    extra_src = SourceConfig(
        source_id="extra-feed",
        connector_type=ConnectorType.RSS_ATOM,
        base_url="https://extra.example.com/feed.xml",
    )
    append_source_to_config(config_path=cfg_path, source=extra_src)
    loaded = load_app_config(cfg_path, environ={})
    assert [s.source_id for s in loaded.sources] == ["engineering-rss", "extra-feed"]
    assert loaded.database_url == f"sqlite:///{(tmp_path / 'faramir.db').resolve().as_posix()}"

    # 3. `faramir migrate` creates and migrates local SQLite DB idempotently
    mig_1 = _RUNNER.invoke(cli_mod.app, ["migrate", "--config", str(cfg_path)])
    assert mig_1.exit_code == 0, mig_1.output
    assert "001_initial_schema.sql" in mig_1.output
    assert (tmp_path / "faramir.db").is_file()

    mig_2 = _RUNNER.invoke(cli_mod.app, ["migrate", "--config", str(cfg_path)])
    assert mig_2.exit_code == 0, mig_2.output
    assert "0 migrations applied" in mig_2.output

    # 4. `faramir run` executes full ingestion pipeline against real SQLite with offline HTTP mock
    def _mock_transport_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/robots.txt":
            return httpx.Response(200, text="User-agent: *\nAllow: /\n")
        return httpx.Response(
            200,
            text=_SAMPLE_RSS_XML,
            headers={"content-type": "application/rss+xml"},
        )

    mock_transport = httpx.MockTransport(_mock_transport_handler)
    real_httpx_client = httpx.Client

    def _patched_client(*args: Any, **kwargs: Any) -> httpx.Client:
        kwargs.setdefault("transport", mock_transport)
        return real_httpx_client(*args, **kwargs)

    import socket

    monkeypatch.setattr(
        socket,
        "getaddrinfo",
        lambda host, port, type=0: [
            (socket.AF_INET, socket.SOCK_STREAM, 6, "", ("93.184.216.34", int(port or 443)))
        ],
    )
    monkeypatch.setattr(httpx, "Client", _patched_client)
    run_res = _RUNNER.invoke(
        cli_mod.app,
        ["--plain", "run", "--config", str(cfg_path), "--source", "engineering-rss"],
    )
    assert run_res.exit_code == 0, run_res.output
    assert "engineering-rss" in run_res.output
    assert "succeeded" in run_res.output

    # 5. `faramir status` and `faramir inspect` read persisted SQLite data cleanly
    status_res = _RUNNER.invoke(
        cli_mod.app,
        ["--plain", "status", "--config", str(cfg_path), "--source", "engineering-rss"],
    )
    assert status_res.exit_code == 0, status_res.output
    assert "engineering-rss" in status_res.output
    assert "last_status=succeeded" in status_res.output
    assert "mentions=4" in status_res.output

    inspect_res = _RUNNER.invoke(
        cli_mod.app,
        ["--plain", "inspect", "--config", str(cfg_path), "--source", "engineering-rss"],
    )
    assert inspect_res.exit_code == 0, inspect_res.output
    assert "alice" in inspect_res.output
    assert "Postgres indexing improvements" in inspect_res.output
    assert "https://blog.example.com/posts/1" in inspect_res.output


@pytest.mark.parametrize(
    ("exc", "expected_hint"),
    [
        (
            LlmPermanentError(
                LlmErrorCategory.AUTH_FAILED,
                status_code=401,
                action_hint=(
                    "API key rejected (HTTP 401/403). Press 'k' to check your BYOK API key."
                ),
            ),
            "HTTP 401/403",
        ),
        (
            LlmPermanentError(
                LlmErrorCategory.MODEL_GONE,
                status_code=410,
                action_hint=(
                    "Model retired/gone (HTTP 410). Press 'k' to switch to an active model."
                ),
            ),
            "HTTP 410",
        ),
        (
            LlmTransientError(
                LlmErrorCategory.TIMEOUT,
                action_hint="LLM request timed out. Try a faster non-reasoning model ('k').",
            ),
            "timed out",
        ),
    ],
)
def test_discovery_catches_llm_errors_into_manual_preview_and_reraises_cancel(
    exc: Exception,
    expected_hint: str,
) -> None:
    target_url = "https://custom.example.com/changelog"
    noisy_html = (
        f"<!DOCTYPE html><html><head><style>{'a' * 40_000}</style></head>"
        f"<body>{_CUSTOM_HTML}</body></html>"
    )
    seen_bodies: list[str] = []

    def _failing_drafter(
        doc: RawDocument,
        _tmpl: SelectorConfig,
        _schema: ExtractionSchema | None = None,
    ) -> None:
        seen_bodies.append(doc.body)
        raise exc

    service, _ = _build_service(
        {target_url: _doc(target_url, noisy_html)},
        selector_drafter=_failing_drafter,
    )
    preview = service.discover(target_url)

    assert preview.needs_manual_selectors is True
    assert any(expected_hint in note for note in preview.notes)
    assert seen_bodies and "<style>" not in seen_bodies[0]

    def _cancelling_drafter(
        _doc: RawDocument,
        _tmpl: SelectorConfig,
        _schema: ExtractionSchema | None = None,
    ) -> None:
        raise JobCancelledError("Cancelled by operator")

    cancel_service, _ = _build_service(
        {target_url: _doc(target_url, noisy_html)},
        selector_drafter=_cancelling_drafter,
    )
    with pytest.raises(JobCancelledError):
        cancel_service.discover(target_url)


def test_discovery_stamps_preset_and_cli_add_writes_plain_yaml_primitives(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    target_url = "https://books.toscrape.com/index.html"
    product_html = (
        "<!doctype html><html><body>"
        '<article class="product_pod">'
        '<h3><a href="catalogue/book-1/index.html" title="A Light in the Attic">Book 1</a></h3>'
        '<p class="price_color">£51.77</p>'
        "</article>"
        "</body></html>"
    )
    draft_yaml = (
        "version: '1.0.0'\n"
        "connector_type: static_html\n"
        "tier: 2\n"
        "engine: parsel_html\n"
        "item_selector: 'css:article.product_pod'\n"
        "fields:\n"
        "  title:\n"
        "    expr:\n"
        "      - 'css:h3 a::attr(title)'\n"
        "  canonical_url:\n"
        "    expr:\n"
        "      - 'css:h3 a::attr(href)'\n"
        "extra_fields:\n"
        "  price: 'css:.price_color::text'\n"
    )
    seen_schemas: list[ExtractionSchema | None] = []

    def _product_drafter(
        _doc: RawDocument,
        _tmpl: SelectorConfig,
        schema: ExtractionSchema | None = None,
    ) -> tuple[SelectorConfig, str]:
        seen_schemas.append(schema)
        return parse_selector_yaml(draft_yaml), draft_yaml

    service, _ = _build_service(
        {target_url: _doc(target_url, product_html)},
        selector_drafter=_product_drafter,
    )
    preview = service.discover(
        target_url,
        preset=ExtractionPreset.PRODUCT,
        fields=(ExtractionFieldSpec(name="sku", field_type=ExtractionFieldType.STRING),),
    )
    assert seen_schemas and seen_schemas[0] is not None
    assert seen_schemas[0].preset == ExtractionPreset.PRODUCT
    assert preview.contract_passed is True
    assert preview.sample_mentions[0].schema_preset == "product"
    assert preview.sample_mentions[0].extra_fields["price"] == pytest.approx(51.77)

    # Verify CLI `faramir add --preset product --field sku:string:required` persists plain YAML
    cfg_path = tmp_path / "config.yaml"
    cfg_path.write_text('database_url: "sqlite:///faramir.db"\nsources: []\n', encoding="utf-8")

    @contextmanager
    def _fake_discovery_ctx(
        *,
        enable_llm: bool = True,
        memory_dir: Path | None = None,
        allow_browser_fallback: bool = False,
    ) -> Iterator[Any]:
        class _Holder:
            def __init__(self, svc: SourceDiscoveryService) -> None:
                self.service = svc

        yield _Holder(service)

    monkeypatch.setattr(cli_mod, "build_discovery_service", _fake_discovery_ctx)

    result = _RUNNER.invoke(
        cli_mod.app,
        [
            "add",
            target_url,
            "--config",
            str(cfg_path),
            "--preset",
            "product",
            "--field",
            "sku:string",
            "--yes",
        ],
    )
    assert result.exit_code == 0, result.output
    raw_yaml = cfg_path.read_text(encoding="utf-8")
    assert "!!python" not in raw_yaml
    assert "ExtractionPreset" not in raw_yaml
    reloaded = load_app_config(cfg_path, environ={})
    assert len(reloaded.sources) == 1
    assert reloaded.sources[0].preset == ExtractionPreset.PRODUCT
    assert reloaded.sources[0].fields[0].name == "sku"


def test_discovery_js_shell_hint_and_cli_add_allow_browser_persistence(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from faramir.infrastructure.memory_store import FileSiteMemoryStore

    spa_url = "https://quotes.toscrape.com/js/"
    spa_html = (
        f"<!DOCTYPE html><html><head><script>{'x' * 5000}</script></head>"
        '<body><div id="__next"></div></body></html>'
    )
    store = FileSiteMemoryStore(tmp_path / "memory")

    # 1. Without allow_browser_fallback -> actionable --allow-browser hint + requires_js=True
    service = SourceDiscoveryService(
        fetcher=_FakeFetcher({spa_url: _doc(spa_url, spa_html)}),
        registry=build_default_registry(),
        validator=DataContractValidator(),
        default_spec_loader=_default_spec_loader,
        memory_store=store,
    )
    shell_preview = service.discover(spa_url, allow_browser_fallback=False)
    assert any("--allow-browser" in note for note in shell_preview.notes)
    pb_shell = store.load("quotes.toscrape.com")
    assert pb_shell is not None
    assert pb_shell.requires_js is True

    # 2. Browser-rendered doc with allow_browser_fallback=True records requires_js=True
    rendered_doc = RawDocument(
        url=spa_url,
        status_code=200,
        content_type="text/html; charset=utf-8",
        body=_CUSTOM_HTML,
        fetched_at=_NOW,
        rendered_by_browser=True,
    )
    store2 = FileSiteMemoryStore(tmp_path / "memory2")
    rendered_service = SourceDiscoveryService(
        fetcher=_FakeFetcher({spa_url: rendered_doc}),
        registry=build_default_registry(),
        validator=DataContractValidator(),
        default_spec_loader=_default_spec_loader,
        memory_store=store2,
    )
    rendered_preview = rendered_service.discover(spa_url, allow_browser_fallback=True)
    assert not any("--allow-browser" in note for note in rendered_preview.notes)
    pb_rendered = store2.load("quotes.toscrape.com")
    assert pb_rendered is not None
    assert pb_rendered.requires_js is True

    # 3. CLI `faramir add --allow-browser` persists allow_browser_fallback: true; default omits it
    cfg_path = tmp_path / "config.yaml"
    cfg_path.write_text('database_url: "sqlite:///faramir.db"\nsources: []\n', encoding="utf-8")
    seen_flags: list[bool] = []

    @contextmanager
    def _spy_discovery_ctx(
        *,
        enable_llm: bool = True,
        memory_dir: Path | None = None,
        allow_browser_fallback: bool = False,
    ) -> Iterator[Any]:
        seen_flags.append(allow_browser_fallback)

        class _Holder:
            def __init__(self, svc: SourceDiscoveryService) -> None:
                self.service = svc

        yield _Holder(rendered_service if allow_browser_fallback else service)

    monkeypatch.setattr(cli_mod, "build_discovery_service", _spy_discovery_ctx)

    res_plain = _RUNNER.invoke(
        cli_mod.app,
        ["add", spa_url, "--source-id", "spa-plain", "--config", str(cfg_path), "--yes"],
    )
    assert res_plain.exit_code == 0, res_plain.output
    assert "--allow-browser" in res_plain.output

    res_browser = _RUNNER.invoke(
        cli_mod.app,
        [
            "add",
            spa_url,
            "--source-id",
            "spa-browser",
            "--config",
            str(cfg_path),
            "--allow-browser",
            "--yes",
        ],
    )
    assert res_browser.exit_code == 0, res_browser.output
    assert seen_flags == [False, True]

    raw_entries = yaml.safe_load(cfg_path.read_text(encoding="utf-8"))["sources"]
    by_id = {entry["source_id"]: entry for entry in raw_entries}
    assert "allow_browser_fallback" not in by_id["spa-plain"]
    assert by_id["spa-browser"]["allow_browser_fallback"] is True

    reloaded_cfg = load_app_config(cfg_path, environ={})
    loaded_by_id = {src.source_id: src for src in reloaded_cfg.sources}
    assert loaded_by_id["spa-plain"].allow_browser_fallback is False
    assert loaded_by_id["spa-browser"].allow_browser_fallback is True


def test_discovery_warns_when_custom_preset_lacks_url_and_config_roundtrips_custom_fields(
    tmp_path: Path,
) -> None:
    rss_url = "https://blog.example.com/feed.xml"
    service, _ = _build_service(
        {rss_url: _doc(rss_url, _SAMPLE_RSS_XML, content_type="application/rss+xml")}
    )

    missing_url_preview = service.discover(
        rss_url,
        preset=ExtractionPreset.CUSTOM,
        fields=(
            ExtractionFieldSpec(name="rent", field_type=ExtractionFieldType.PRICE),
            ExtractionFieldSpec(name="location", field_type=ExtractionFieldType.STRING),
        ),
    )
    assert any(
        "no 'url' or 'canonical_url' field" in note for note in missing_url_preview.notes
    )

    with_url_preview = service.discover(
        rss_url,
        preset=ExtractionPreset.CUSTOM,
        fields=(
            ExtractionFieldSpec(name="url", field_type=ExtractionFieldType.URL, required=True),
            ExtractionFieldSpec(name="rent", field_type=ExtractionFieldType.PRICE),
        ),
    )
    assert not any(
        "no 'url' or 'canonical_url' field" in note for note in with_url_preview.notes
    )

    # append_source_to_config round-trips SourceConfig(preset=CUSTOM, fields=...)
    cfg_path = tmp_path / "config.yaml"
    cfg_path.write_text('database_url: "sqlite:///faramir.db"\nsources: []\n', encoding="utf-8")
    custom_src = SourceConfig(
        source_id="custom-listings",
        connector_type=ConnectorType.STATIC_HTML,
        base_url="https://listings.example.com",
        preset=ExtractionPreset.CUSTOM,
        fields=(
            ExtractionFieldSpec(name="url", field_type=ExtractionFieldType.URL, required=True),
            ExtractionFieldSpec(name="rent", field_type=ExtractionFieldType.PRICE),
            ExtractionFieldSpec(name="location", field_type=ExtractionFieldType.STRING),
        ),
    )
    append_source_to_config(config_path=cfg_path, source=custom_src)
    reloaded = load_app_config(cfg_path, environ={})
    assert len(reloaded.sources) == 1
    assert reloaded.sources[0].preset == ExtractionPreset.CUSTOM
    assert [(f.name, f.field_type, f.required) for f in reloaded.sources[0].fields] == [
        ("url", ExtractionFieldType.URL, True),
        ("rent", ExtractionFieldType.PRICE, False),
        ("location", ExtractionFieldType.STRING, False),
    ]


def test_discovery_populates_suggested_presets_for_static_html_only() -> None:
    # 1. Static HTML with selector_drafter=None and JSON-LD Product populates suggested_presets
    shop_url = "https://shop.example.com/catalog"
    shop_html = (
        "<!doctype html><html><head>"
        '<script type="application/ld+json">{"@type": "Product", "name": "Widget"}</script>'
        "</head><body><p>Catalog</p></body></html>"
    )
    shop_service, _ = _build_service({shop_url: _doc(shop_url, shop_html)}, selector_drafter=None)
    shop_preview = shop_service.discover(shop_url)
    assert shop_preview.connector_type == ConnectorType.STATIC_HTML
    assert shop_preview.needs_manual_selectors is True
    assert len(shop_preview.suggested_presets) == 1
    assert shop_preview.suggested_presets[0].preset == ExtractionPreset.PRODUCT
    assert shop_preview.suggested_presets[0].detected_type == "Product"

    # 2. JS shell static HTML still picks up <head> JSON-LD (gating out boilerplate og:type)
    spa_url = "https://spa-events.example.com/upcoming"
    spa_html = (
        "<!doctype html><html><head>"
        f"<script>{'x' * 5000}</script>"
        '<script type="application/ld+json">{"@type": "Event", "name": "Summit"}</script>'
        '<meta property="og:type" content="article">'
        '</head><body><div id="__next"></div></body></html>'
    )
    spa_service, _ = _build_service({spa_url: _doc(spa_url, spa_html)}, selector_drafter=None)
    spa_preview = spa_service.discover(spa_url, allow_browser_fallback=False)
    assert any("--allow-browser" in note for note in spa_preview.notes)
    assert [s.detected_type for s in spa_preview.suggested_presets] == ["Event"]

    # 3. Direct RSS/Atom and alternate-link RSS discovery omit suggested_presets
    rss_url = "https://blog.example.com/feed.xml"
    home_url = "https://blog.example.com/"
    home_html = (
        "<!doctype html><html><head>"
        '<link rel="alternate" type="application/rss+xml" href="/feed.xml">'
        '<script type="application/ld+json">{"@type": "Article", "headline": "Hi"}</script>'
        "</head><body><h1>Blog</h1></body></html>"
    )
    rss_service, _ = _build_service(
        {
            rss_url: _doc(rss_url, _SAMPLE_RSS_XML, content_type="application/rss+xml"),
            home_url: _doc(home_url, home_html),
        }
    )
    assert rss_service.discover(rss_url).suggested_presets == ()
    alt_preview = rss_service.discover(home_url)
    assert alt_preview.connector_type == ConnectorType.RSS_ATOM
    assert alt_preview.suggested_presets == ()


def test_discovery_ignores_cross_origin_alternate_feed_and_crawl_details_bypasses_stage4() -> None:
    # 1. Cross-origin <link rel="alternate"> must not hijack discovery
    events_url = "https://www.python.org/events/"
    events_html = (
        "<!doctype html><html><head>"
        '<link rel="alternate" type="application/rss+xml" href="https://peps.python.org/peps.rss">'
        "</head><body><main><p>Upcoming events</p></main></body></html>"
    )
    service, fetcher = _build_service(
        {
            events_url: _doc(events_url, events_html),
            "https://peps.python.org/peps.rss": _doc(
                "https://peps.python.org/peps.rss",
                _SAMPLE_RSS_XML,
                content_type="application/rss+xml",
            ),
        }
    )
    preview = service.discover(events_url)
    assert preview.connector_type == ConnectorType.STATIC_HTML
    assert "https://peps.python.org/peps.rss" not in fetcher.requested_urls

    # 2. crawl_details=True bypasses Stage 4 same-origin alternate feed
    catalog_url = "https://shop.example.com/books"
    detail_url = "https://shop.example.com/books/item-1"
    catalog_html = (
        "<!doctype html><html><head>"
        '<link rel="alternate" type="application/rss+xml" href="/feed.xml">'
        "</head><body><main>"
        '<a href="/books/item-1">Book One Detail</a>'
        '<a href="/books/item-2">Book Two Detail</a>'
        '<a href="/books/item-3">Book Three Detail</a>'
        "</main></body></html>"
    )
    feed_url = "https://shop.example.com/feed.xml"
    detail_service, detail_fetcher = _build_service(
        {
            catalog_url: _doc(catalog_url, catalog_html),
            feed_url: _doc(feed_url, _SAMPLE_RSS_XML, content_type="application/rss+xml"),
            detail_url: _doc(detail_url, "<html><body><h1>Book One</h1></body></html>"),
        }
    )
    detail_preview = detail_service.discover(catalog_url, crawl_details=True)
    assert detail_preview.connector_type == ConnectorType.STATIC_HTML
    assert feed_url not in detail_fetcher.requested_urls


def test_discovery_passive_detail_schema_sampling_and_error_degradation() -> None:
    listing_url = "https://books.example.com/index.html"
    detail_1 = "https://books.example.com/catalogue/book-1/index.html"
    detail_2 = "https://books.example.com/catalogue/book-2/index.html"
    listing_html = (
        "<!doctype html><html><body><main>"
        '<a href="catalogue/book-1/index.html">Book One Title</a>'
        '<a href="catalogue/book-2/index.html">Book Two Title</a>'
        '<a href="catalogue/book-3/index.html">Book Three Title</a>'
        "</main></body></html>"
    )
    detail_html = (
        "<!doctype html><html><head>"
        '<script type="application/ld+json">{"@type": "Product", "name": "Book One"}</script>'
        "</head><body><h1>Book One</h1></body></html>"
    )

    # 1. Listing without JSON-LD samples 1 detail page and populates Product Catalog + hint
    service, fetcher = _build_service(
        {
            listing_url: _doc(listing_url, listing_html),
            detail_1: _doc(detail_1, detail_html),
        },
        selector_drafter=None,
    )
    preview = service.discover(listing_url, crawl_details=False)
    assert preview.connector_type == ConnectorType.STATIC_HTML
    assert [s.label for s in preview.suggested_presets] == ["Product Catalog"]
    assert any("--crawl-details" in note and detail_1 in note for note in preview.notes)
    assert fetcher.requested_urls.count(detail_1) == 1

    # 2. Sample fetch PolicyBlockedError / FetchError degrades gracefully; JobCancelledError bubbles
    degraded_service, _ = _build_service(
        {
            listing_url: _doc(listing_url, listing_html),
            detail_1: PolicyBlockedError(detail_1, "Blocked"),
            detail_2: FetchError(detail_2, "Server error", status_code=500),
        },
        selector_drafter=None,
    )
    degraded_preview = degraded_service.discover(listing_url, crawl_details=False)
    assert degraded_preview.connector_type == ConnectorType.STATIC_HTML
    assert degraded_preview.suggested_presets == ()

    cancel_service, _ = _build_service(
        {
            listing_url: _doc(listing_url, listing_html),
            detail_1: JobCancelledError("cancelled"),
        },
        selector_drafter=None,
    )
    with pytest.raises(JobCancelledError):
        cancel_service.discover(listing_url, crawl_details=False)


def test_discovery_active_crawl_details_dual_dom_drafting_and_validation() -> None:
    listing_url = "https://books.example.com/index.html"
    detail_1 = "https://books.example.com/catalogue/book-1/index.html"
    listing_html = (
        "<!doctype html><html><body><main>"
        '<article class="pod"><a href="catalogue/book-1/index.html">Book One Title</a></article>'
        '<article class="pod"><a href="catalogue/book-2/index.html">Book Two Title</a></article>'
        '<article class="pod"><a href="catalogue/book-3/index.html">Book Three Title</a></article>'
        "</main></body></html>"
    )
    detail_html = (
        "<!doctype html><html><body>"
        '<div class="product_main"><h1>Book One</h1>'
        '<p class="price_color">£19.99</p>'
        '<p class="desc">Full book description on detail page.</p>'
        "</div></body></html>"
    )
    valid_detail_yaml = (
        "version: '1.0.0'\n"
        "connector_type: static_html\n"
        "tier: 2\n"
        "engine: parsel_html\n"
        "item_selector: 'css:div.product_main'\n"
        "detail_page:\n"
        "  link_selector: 'css:article.pod a::attr(href)'\n"
        "  max_detail_pages: 20\n"
        "  same_origin_only: true\n"
        "  skip_known_urls: true\n"
        "fields:\n"
        "  title:\n"
        "    expr:\n"
        "      - 'css:h1::text'\n"
        "  body:\n"
        "    expr:\n"
        "      - 'css:p.desc::text'\n"
        "extra_fields:\n"
        "  price: 'css:p.price_color::text'\n"
    )

    seen_calls: list[tuple[SelectorConfig, RawDocument | None]] = []

    def _detail_drafter(
        doc: RawDocument,
        template_spec: SelectorConfig,
        extraction_schema: ExtractionSchema | None = None,
        site_playbook: str | None = None,
        *,
        detail_doc: RawDocument | None = None,
    ) -> tuple[SelectorConfig, str]:
        seen_calls.append((template_spec, detail_doc))
        return parse_selector_yaml(valid_detail_yaml), valid_detail_yaml

    service, fetcher = _build_service(
        {
            listing_url: _doc(listing_url, listing_html),
            detail_1: _doc(detail_1, detail_html),
        },
        selector_drafter=_detail_drafter,
    )
    preview = service.discover(
        listing_url,
        preset=ExtractionPreset.PRODUCT,
        crawl_details=True,
    )
    assert len(seen_calls) == 1
    assert seen_calls[0][0].detail_page is not None
    assert seen_calls[0][1] is not None
    assert seen_calls[0][1].url == detail_1
    # Reused sample_detail_doc with 0 extra HTTP fetches
    assert fetcher.requested_urls.count(detail_1) == 1
    assert preview.base_url == listing_url
    assert preview.contract_passed is True
    assert preview.needs_manual_selectors is False
    assert len(preview.sample_mentions) == 1
    assert preview.sample_mentions[0].canonical_url == detail_1
    assert preview.sample_mentions[0].extra_fields["price"] == pytest.approx(19.99)
    assert any("Detail crawl preview: matched 3 detail link(s)" in n for n in preview.notes)

    # Zero-match link_selector fails honestly
    zero_match_yaml = valid_detail_yaml.replace("article.pod a", "article.nonexistent a")

    def _zero_match_drafter(
        doc: RawDocument,
        template_spec: SelectorConfig,
        extraction_schema: ExtractionSchema | None = None,
        site_playbook: str | None = None,
        *,
        detail_doc: RawDocument | None = None,
    ) -> tuple[SelectorConfig, str]:
        return parse_selector_yaml(zero_match_yaml), zero_match_yaml

    bad_service, _ = _build_service(
        {
            listing_url: _doc(listing_url, listing_html),
            detail_1: _doc(detail_1, detail_html),
        },
        selector_drafter=_zero_match_drafter,
    )
    bad_preview = bad_service.discover(
        listing_url,
        preset=ExtractionPreset.PRODUCT,
        crawl_details=True,
    )
    assert bad_preview.contract_passed is False
    assert bad_preview.needs_manual_selectors is True
    assert bad_preview.custom_selector_yaml is None
    assert any("matched 0 links" in note for note in bad_preview.notes)


def test_discovery_skips_malformed_alternate_feed_urls_without_crashing() -> None:
    page_url = "https://example.com/articles"
    valid_feed = "https://example.com/feed.xml"

    malformed_only_html = (
        "<!doctype html><html><head>"
        '<link rel="alternate" type="application/rss+xml" href="https://example.com:99999/feed.xml">'
        '<link rel="alternate" type="application/rss+xml" href="http://[bad/feed.xml">'
        "</head><body><main><p>Static fallback body</p></main></body></html>"
    )
    malformed_service, malformed_fetcher = _build_service(
        {page_url: _doc(page_url, malformed_only_html)}
    )
    malformed_preview = malformed_service.discover(page_url)
    assert malformed_preview.connector_type == ConnectorType.STATIC_HTML
    assert malformed_fetcher.requested_urls == [page_url, "https://example.com/posts.json"]

    mixed_html = (
        "<!doctype html><html><head>"
        '<link rel="alternate" type="application/rss+xml" href="https://example.com:99999/feed.xml">'
        '<link rel="alternate" type="application/rss+xml" href="http://[bad/feed.xml">'
        '<link rel="alternate" type="application/rss+xml" href="/feed.xml">'
        "</head><body><main><p>Articles</p></main></body></html>"
    )
    mixed_service, mixed_fetcher = _build_service(
        {
            page_url: _doc(page_url, mixed_html),
            valid_feed: _doc(valid_feed, _SAMPLE_RSS_XML, content_type="application/rss+xml"),
        }
    )
    mixed_preview = mixed_service.discover(page_url)
    assert mixed_preview.connector_type == ConnectorType.RSS_ATOM
    assert mixed_preview.base_url == valid_feed
    assert mixed_fetcher.requested_urls == [page_url, "https://example.com/posts.json", valid_feed]


def test_discovery_prefers_detail_structured_schema_over_listing_og_and_guards_sibling_feeds() -> (
    None
):
    # 1. Listing boilerplate og:type=article must NOT mask JSON-LD Product on sample detail page
    listing_url = "https://books.example.com/catalog"
    detail_1 = "https://books.example.com/catalog/item-1"
    listing_html = (
        "<!doctype html><html><head>"
        '<meta property="og:type" content="article">'
        "</head><body><main>"
        '<a href="/catalog/item-1">Book One Detail</a>'
        '<a href="/catalog/item-2">Book Two Detail</a>'
        '<a href="/catalog/item-3">Book Three Detail</a>'
        "</main></body></html>"
    )
    detail_html = (
        "<!doctype html><html><head>"
        '<script type="application/ld+json">{"@type": "Product", "name": "Book One"}</script>'
        "</head><body><h1>Book One</h1></body></html>"
    )
    service, fetcher = _build_service(
        {
            listing_url: _doc(listing_url, listing_html),
            detail_1: _doc(detail_1, detail_html),
        },
        selector_drafter=None,
    )
    preview = service.discover(listing_url, crawl_details=False)
    assert preview.connector_type == ConnectorType.STATIC_HTML
    assert [(s.label, s.detected_type) for s in preview.suggested_presets] == [
        ("Product Catalog", "Product")
    ]
    assert any("--crawl-details" in note and detail_1 in note for note in preview.notes)
    assert detail_1 in fetcher.requested_urls

    # 2. Sibling-section alternate feed (/events/ -> /jobs/feed/rss/) is skipped,
    #    whereas /jobs/ -> /jobs/feed/rss/ is accepted.
    events_url = "https://www.python.org/events/"
    jobs_url = "https://www.python.org/jobs/"
    jobs_feed_url = "https://www.python.org/jobs/feed/rss/"
    shared_html = (
        "<!doctype html><html><head>"
        '<link rel="alternate" type="application/rss+xml" href="/jobs/feed/rss/">'
        "</head><body><main><p>Python section</p></main></body></html>"
    )
    section_service, section_fetcher = _build_service(
        {
            events_url: _doc(events_url, shared_html),
            jobs_url: _doc(jobs_url, shared_html),
            jobs_feed_url: _doc(
                jobs_feed_url, _SAMPLE_RSS_XML, content_type="application/rss+xml"
            ),
        }
    )
    events_preview = section_service.discover(events_url)
    assert events_preview.connector_type == ConnectorType.STATIC_HTML
    assert jobs_feed_url not in section_fetcher.requested_urls

    jobs_preview = section_service.discover(jobs_url)
    assert jobs_preview.connector_type == ConnectorType.RSS_ATOM
    assert jobs_preview.base_url == jobs_feed_url
    assert jobs_feed_url in section_fetcher.requested_urls


@pytest.mark.parametrize(
    "generic_selector",
    [
        "css:a::attr(href)",
        "css: A::attr(HREF) ",
        "css:a",
        "xpath://a/@href",
        "xpath://a",
    ],
)
def test_evaluate_detail_draft_rejects_unmodified_generic_link_selector(
    generic_selector: str,
) -> None:
    listing_url = "https://books.example.com/index.html"
    detail_1 = "https://books.example.com/catalogue/book-1/index.html"
    listing_html = (
        "<!doctype html><html><body><nav><a href='/about'>About</a></nav><main>"
        '<article class="pod"><a href="catalogue/book-1/index.html">Book One Title</a></article>'
        '<article class="pod"><a href="catalogue/book-2/index.html">Book Two Title</a></article>'
        '<article class="pod"><a href="catalogue/book-3/index.html">Book Three Title</a></article>'
        "</main></body></html>"
    )
    detail_html = (
        "<!doctype html><html><body>"
        '<div class="product_main"><h1>Book One</h1>'
        '<p class="price_color">£19.99</p>'
        "</div></body></html>"
    )
    generic_detail_yaml = (
        "version: '1.0.0'\n"
        "connector_type: static_html\n"
        "tier: 2\n"
        "engine: parsel_html\n"
        "item_selector: 'css:div.product_main'\n"
        "detail_page:\n"
        f"  link_selector: '{generic_selector}'\n"
        "  max_detail_pages: 20\n"
        "  same_origin_only: true\n"
        "  skip_known_urls: true\n"
        "fields:\n"
        "  title:\n"
        "    expr:\n"
        "      - 'css:h1::text'\n"
        "extra_fields:\n"
        "  price: 'css:p.price_color::text'\n"
    )
    candidate_spec = parse_selector_yaml(generic_detail_yaml)

    service, _ = _build_service(
        {
            listing_url: _doc(listing_url, listing_html),
            detail_1: _doc(detail_1, detail_html),
        }
    )
    preview = service._evaluate_detail_draft(
        listing_doc=_doc(listing_url, listing_html),
        sample_detail_doc=_doc(detail_1, detail_html),
        source_id="books-example-com",
        keywords=(),
        candidate_spec=candidate_spec,
        candidate_yaml=generic_detail_yaml,
        js_shell_notes=(),
        preset=ExtractionPreset.PRODUCT,
        fields=(),
    )

    assert preview.contract_passed is False
    assert preview.needs_manual_selectors is True
    assert preview.custom_selector_yaml is None
    assert preview.sample_mentions == ()
    assert (
        "Drafted detail_page.link_selector remained a generic anchor selector; "
        "customize or re-probe to target listing item links."
    ) in preview.notes


def test_discovery_surfaces_advisory_content_signal_and_sitemap_notes() -> None:
    page_url = "https://blog.example.com/posts"

    class _RobotsStub:
        def is_allowed(self, url: str, user_agent: str) -> bool:
            return True

        def crawl_delay(self, url: str, user_agent: str) -> float | None:
            return None

        def sitemaps(self, url: str) -> tuple[str, ...]:
            return ("https://blog.example.com/sitemap.xml",)

        def content_signals(self, url: str) -> Mapping[str, str]:
            return {"ai-train": "no", "search": "yes"}

    service = SourceDiscoveryService(
        fetcher=_FakeFetcher({page_url: _doc(page_url, _CUSTOM_HTML)}),
        registry=build_default_registry(),
        validator=DataContractValidator(),
        default_spec_loader=_default_spec_loader,
        robots_policy=_RobotsStub(),
    )
    preview = service.discover(page_url)
    assert any(
        "Content-Signal" in note and "ai-train=no" in note and "search=yes" in note
        for note in preview.notes
    )
    assert any(
        "Sitemap:" in note and "https://blog.example.com/sitemap.xml" in note
        for note in preview.notes
    )


def test_discovery_post_render_notes_only_on_failed_minimal_rendered_page() -> None:
    from faramir.domain.html_cleaner import detect_js_rendered_shell

    # 1. Browser-rendered page that still looks like an empty SPA shell -> needs_manual_selectors
    spa_url = "https://spa.example.com/app"
    empty_rendered_html = (
        "<!DOCTYPE html><html><head>"
        '<script type="module" src="/assets/index.js"></script>'
        '</head><body><div id="root"></div></body></html>'
    )
    assert detect_js_rendered_shell(empty_rendered_html) is True

    empty_rendered_doc = RawDocument(
        url=spa_url,
        status_code=200,
        content_type="text/html; charset=utf-8",
        body=empty_rendered_html,
        fetched_at=_NOW,
        rendered_by_browser=True,
    )
    service_fail, _ = _build_service({spa_url: empty_rendered_doc}, selector_drafter=None)
    for allow_flag in (False, True):
        failed_preview = service_fail.discover(spa_url, allow_browser_fallback=allow_flag)
        assert failed_preview.needs_manual_selectors is True
        assert any(
            "Browser-rendered page still had minimal visible HTML" in note
            for note in failed_preview.notes
        )
        assert not any("minimal static HTML" in note for note in failed_preview.notes)
        assert not any("--allow-browser" in note for note in failed_preview.notes)

    # 2. Browser-rendered short page where extraction succeeds cleanly -> NO post-render warning
    short_rendered_url = "https://spa.example.com/feedback"
    short_rendered_html = (
        "<!doctype html><html><head>"
        '<script type="module" src="/assets/index.js"></script>'
        '</head><body><div id="root">'
        '<section class="feedback-item" data-id="fb-1">'
        '<a class="item-link" href="/items/fb-1">One</a>'
        '<time class="item-date" datetime="2026-12-13T09:00:00Z">Dec 13</time>'
        '<p class="item-text">Short item one.</p>'
        "</section>"
        '<section class="feedback-item" data-id="fb-2">'
        '<a class="item-link" href="/items/fb-2">Two</a>'
        '<time class="item-date" datetime="2026-12-13T08:00:00Z">Dec 13</time>'
        '<p class="item-text">Short item two.</p>'
        "</section>"
        "</div></body></html>"
    )
    assert detect_js_rendered_shell(short_rendered_html) is True

    short_rendered_doc = RawDocument(
        url=short_rendered_url,
        status_code=200,
        content_type="text/html; charset=utf-8",
        body=short_rendered_html,
        fetched_at=_NOW,
        rendered_by_browser=True,
    )
    valid_spec = parse_selector_yaml(_VALID_DRAFT_YAML)

    def _drafter(
        doc: RawDocument,
        tmpl: SelectorConfig,
        extraction_schema: ExtractionSchema | None = None,
    ) -> tuple[SelectorConfig, str]:
        return valid_spec, _VALID_DRAFT_YAML

    service_ok, _ = _build_service(
        {short_rendered_url: short_rendered_doc},
        selector_drafter=_drafter,
    )
    ok_preview = service_ok.discover(short_rendered_url, allow_browser_fallback=True)
    assert ok_preview.contract_passed is True
    assert ok_preview.needs_manual_selectors is False
    assert len(ok_preview.sample_mentions) == 2
    assert not any("selectors or authentication may be required" in n for n in ok_preview.notes)
    assert not any("minimal static HTML" in n for n in ok_preview.notes)
    assert not any("--allow-browser" in n for n in ok_preview.notes)








