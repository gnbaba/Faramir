from __future__ import annotations

import gzip
import socket
from collections.abc import Mapping
from datetime import UTC, datetime
from pathlib import Path

import httpx
import pytest

from faramir.connectors.static_html import (
    StaticHtmlConnector,
    StaticHtmlParser,
    collect_sitemap_pages,
    parse_sitemap_xml,
)
from faramir.domain.contracts import DataContract, FieldRule, VolumeRule
from faramir.domain.enums import (
    ConnectorTier,
    ConnectorType,
    ExpectedFieldType,
    ParserEngine,
    RunStatus,
)
from faramir.domain.exceptions import FetchError, PolicyBlockedError
from faramir.domain.models import (
    CrawlContext,
    RawDocument,
    SourceCheckpoint,
    SourceConfig,
)
from faramir.domain.selectors import FieldSelector, SelectorConfig, SitemapSpec
from faramir.harness.validator import DataContractValidator
from faramir.infrastructure.alerts import LoggingAlertSink
from faramir.infrastructure.db.sqlite import (
    SqliteChangeEventRepository,
    SqliteCheckpointRepository,
    SqliteDatabase,
    SqliteMentionRepository,
    SqliteQuarantineRepository,
    SqliteRunRepository,
    run_sqlite_migrations,
)
from faramir.infrastructure.http import (
    CompliantHttpFetcher,
    DomainRateLimiter,
    ProtegoRobotsPolicy,
    is_unsafe_ip,
    validate_public_http_url,
)
from faramir.interfaces.bootstrap import resolve_default_migrations_dir
from faramir.pipeline.deduplicator import TwoStageDeduplicator
from faramir.pipeline.normalizer import MentionNormalizer
from faramir.pipeline.orchestrator import PipelineOrchestrator
from faramir.pipeline.tagger import RuleBasedTagger

NOW = datetime(2026, 12, 22, 12, 0, tzinfo=UTC)


def _make_client(handler: httpx.MockTransport | object) -> httpx.Client:
    if isinstance(handler, httpx.MockTransport):
        return httpx.Client(transport=handler)
    return httpx.Client(transport=httpx.MockTransport(handler))  # type: ignore[arg-type]


class _DictFetcher:
    def __init__(self, responses: Mapping[str, RawDocument | Exception]) -> None:
        self._responses = dict(responses)
        self.calls: list[str] = []

    def fetch(self, url: str, *, headers: Mapping[str, str] | None = None) -> RawDocument:
        self.calls.append(url)
        item = self._responses.get(url)
        if item is None:
            raise FetchError(url, "404 Not Found", status_code=404, retryable=False)
        if isinstance(item, Exception):
            raise item
        return item


def _page_html(item_id: str, title: str, body: str = "Detailed page body text.") -> str:
    return (
        "<!DOCTYPE html><html><body>"
        f'<article class="item" data-id="{item_id}">'
        f"<h1>{title}</h1>"
        f"<p>{body}</p>"
        "</article></body></html>"
    )


def _sitemap_selector(
    *,
    sitemap_url: str | None = None,
    max_urls: int = 20,
    max_index_depth: int = 2,
    max_child_sitemaps: int = 5,
    url_pattern: str | None = None,
    same_origin_only: bool = True,
    skip_known_urls: bool = True,
    use_lastmod_checkpoint: bool = True,
) -> SelectorConfig:
    return SelectorConfig(
        version="1.0.0",
        connector_type=ConnectorType.STATIC_HTML,
        tier=ConnectorTier.STATIC_HTML,
        engine=ParserEngine.PARSEL_HTML,
        item_selector="css:article.item",
        sitemap=SitemapSpec(
            sitemap_url=sitemap_url,
            max_urls=max_urls,
            max_index_depth=max_index_depth,
            max_child_sitemaps=max_child_sitemaps,
            url_pattern=url_pattern,
            same_origin_only=same_origin_only,
            skip_known_urls=skip_known_urls,
            use_lastmod_checkpoint=use_lastmod_checkpoint,
        ),
        fields={
            "external_id": FieldSelector(expr=("css:article.item::attr(data-id)",)),
            "title": FieldSelector(expr=("css:h1::text",), transform="strip"),
            "body": FieldSelector(expr=("css:p::text",), transform="strip"),
        },
    )


def _make_orchestrator(
    tmp_path: Path,
    *,
    url_validator: object = None,
    sitemaps_lookup: object = None,
) -> tuple[
    PipelineOrchestrator,
    SqliteDatabase,
    SqliteCheckpointRepository,
    SqliteMentionRepository,
]:
    db = SqliteDatabase(f"sqlite:///{(tmp_path / 'test.db').as_posix()}")
    run_sqlite_migrations(db, resolve_default_migrations_dir(dialect="sqlite"))
    mention_repo = SqliteMentionRepository(db)
    checkpoint_repo = SqliteCheckpointRepository(db)
    orch = PipelineOrchestrator(
        run_repo=SqliteRunRepository(db),
        mention_repo=mention_repo,
        checkpoint_repo=checkpoint_repo,
        quarantine_repo=SqliteQuarantineRepository(db),
        contract_validator=DataContractValidator(),
        normalizer=MentionNormalizer(),
        deduplicator=TwoStageDeduplicator(mention_repo),
        tagger=RuleBasedTagger(()),
        alert_sink=LoggingAlertSink(),
        clock=lambda: NOW,
        change_repo=SqliteChangeEventRepository(db),
        url_validator=url_validator,  # type: ignore[arg-type]
        sitemaps_lookup=sitemaps_lookup,  # type: ignore[arg-type]
    )
    return orch, db, checkpoint_repo, mention_repo


def _simple_contract(source_id: str) -> DataContract:
    return DataContract(
        source_id=source_id,
        field_rules=(
            FieldRule(
                field_name="title",
                expected_type=ExpectedFieldType.STR,
                required=True,
                max_null_rate=0.0,
            ),
        ),
        volume_rule=VolumeRule(allow_zero_items=False),
    )


def test_shared_ssrf_guard_blocks_private_ips_and_allows_public_or_opt_in(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    for unsafe_ip in ("127.0.0.1", "10.0.0.1", "169.254.169.254", "::ffff:127.0.0.1"):
        assert is_unsafe_ip(unsafe_ip) is True

    for bad_url in (
        "http://127.0.0.1/secret",
        "http://10.0.0.1/internal",
        "http://169.254.169.254/latest/meta-data/",
        "http://[::ffff:127.0.0.1]/admin",
        "file:///etc/passwd",
        "https://user:pass@example.com/sitemap.xml",
    ):
        with pytest.raises(PolicyBlockedError):
            validate_public_http_url(bad_url)

    monkeypatch.setattr(
        socket,
        "getaddrinfo",
        lambda host, port, type=0: [
            (socket.AF_INET, socket.SOCK_STREAM, 6, "", ("93.184.216.34", int(port or 80)))
        ],
    )
    assert validate_public_http_url("https://example.com/sitemap.xml") == (
        "https://example.com/sitemap.xml"
    )
    assert (
        validate_public_http_url("http://127.0.0.1:8080/sitemap.xml", allow_private_hosts=True)
        == "http://127.0.0.1:8080/sitemap.xml"
    )


def test_httpx_fetcher_decompresses_xml_gz_caps_bombs_and_wraps_corrupt_gzip() -> None:
    valid_xml = (
        '<?xml version="1.0" encoding="UTF-8"?>'
        '<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">'
        "<url><loc>https://example.com/p/1</loc></url></urlset>"
    )
    valid_gz = gzip.compress(valid_xml.encode("utf-8"))
    bomb_gz = gzip.compress(b"A" * 2_048)
    corrupt_gz = valid_gz[:14]  # Starts with \x1f\x8b magic but truncated mid-stream

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/robots.txt":
            return httpx.Response(200, text="User-agent: *\nAllow: /\n")
        if request.url.path == "/sitemap.xml.gz":
            return httpx.Response(
                200,
                content=valid_gz,
                headers={"Content-Type": "application/gzip"},
            )
        if request.url.path == "/bomb.xml.gz":
            return httpx.Response(
                200,
                content=bomb_gz,
                headers={"Content-Type": "application/gzip"},
            )
        if request.url.path == "/corrupt.xml.gz":
            return httpx.Response(
                200,
                content=corrupt_gz,
                headers={"Content-Type": "application/x-gzip"},
            )
        return httpx.Response(404)

    with _make_client(handler) as client:
        fetcher = CompliantHttpFetcher(
            client,
            ProtegoRobotsPolicy(client),
            DomainRateLimiter(default_interval_seconds=0.0),
            max_response_bytes=512,
            url_validator=lambda url: url,
        )
        doc = fetcher.fetch("https://example.com/sitemap.xml.gz")
        assert "<urlset" in doc.body
        assert "https://example.com/p/1" in doc.body

        with pytest.raises(FetchError, match="size limit") as bomb_exc:
            fetcher.fetch("https://example.com/bomb.xml.gz")
        assert bomb_exc.value.retryable is False

        with pytest.raises(FetchError, match="Invalid gzip payload") as corrupt_exc:
            fetcher.fetch("https://example.com/corrupt.xml.gz")
        assert corrupt_exc.value.retryable is False


def test_protego_robots_policy_exposes_sitemaps_and_advisory_content_signals() -> None:
    robots_body = (
        "User-agent: *\n"
        "Disallow: /private/\n"
        "Content-Signal: ai-train=no, search=yes # policy comment\n"
        "Sitemap: https://example.com/sitemap.xml\n"
        "Sitemap: https://example.com/sitemap.xml\n"
        "Sitemap: https://example.com/sitemap-news.xml.gz\n"
        "Sitemap: https://user:secret@example.com/bad.xml\n"
    )

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.host == "example.com" and request.url.path == "/robots.txt":
            return httpx.Response(200, text=robots_body)
        return httpx.Response(404)

    with _make_client(handler) as client:
        policy = ProtegoRobotsPolicy(client)
        assert policy.sitemaps("https://example.com/blog") == (
            "https://example.com/sitemap.xml",
            "https://example.com/sitemap-news.xml.gz",
        )
        assert policy.content_signals("https://example.com/blog") == {
            "ai-train": "no",
            "search": "yes",
        }
        # Advisory Content-Signal never alters is_allowed()
        assert policy.is_allowed("https://example.com/blog", "FaramirBot/0.1") is True
        assert policy.is_allowed("https://example.com/private/x", "FaramirBot/0.1") is False
        # Missing robots.txt returns empty collections cleanly
        assert policy.sitemaps("https://missing.example/page") == ()
        assert policy.content_signals("https://missing.example/page") == {}


def test_parse_sitemap_xml_urlset_index_gzip_bombs_and_dtd_rejection() -> None:
    urlset_xml = (
        '<?xml version="1.0" encoding="UTF-8"?>'
        '<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">'
        "<url><loc>https://example.com/a</loc><lastmod>2026-12-01T10:00:00Z</lastmod></url>"
        "<url><loc>https://example.com/b</loc></url>"
        "</urlset>"
    )
    res = parse_sitemap_xml(urlset_xml)
    assert res.kind == "urlset"
    assert len(res.urls) == 2
    assert res.urls[0].loc == "https://example.com/a"
    assert res.urls[0].lastmod == datetime(2026, 12, 1, 10, 0, tzinfo=UTC)
    assert res.urls[1].loc == "https://example.com/b"
    assert res.urls[1].lastmod is None

    # Gzipped bytes directly
    gz_res = parse_sitemap_xml(gzip.compress(urlset_xml.encode("utf-8")))
    assert gz_res == res

    # Sitemapindex
    idx_xml = (
        '<sitemapindex xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">'
        "<sitemap><loc>https://example.com/s1.xml</loc></sitemap>"
        "<sitemap><loc>https://example.com/s2.xml.gz</loc></sitemap>"
        "</sitemapindex>"
    )
    idx_res = parse_sitemap_xml(idx_xml)
    assert idx_res.kind == "sitemapindex"
    assert idx_res.child_sitemaps == (
        "https://example.com/s1.xml",
        "https://example.com/s2.xml.gz",
    )

    # Gzip bomb rejected
    with pytest.raises(FetchError, match="max_uncompressed_bytes") as bomb_exc:
        parse_sitemap_xml(gzip.compress(b"x" * 1024), max_uncompressed_bytes=256)
    assert bomb_exc.value.retryable is False

    # Truncated/corrupt gzip rejected as FetchError(retryable=False)
    with pytest.raises(FetchError, match="Invalid gzip") as corrupt_exc:
        parse_sitemap_xml(gzip.compress(urlset_xml.encode("utf-8"))[:12])
    assert corrupt_exc.value.retryable is False

    # Malformed XML rejected as FetchError(retryable=False)
    with pytest.raises(FetchError, match="Malformed sitemap XML") as malformed_exc:
        parse_sitemap_xml("<urlset><url><loc>unclosed")
    assert malformed_exc.value.retryable is False

    # DTD and ENTITY attacks rejected before ElementTree parsing
    for attack in (
        '<!DOCTYPE foo [<!ENTITY xxe SYSTEM "file:///etc/passwd">]><urlset/>',
        "<!entity lol 'boom'><urlset/>",
    ):
        with pytest.raises(FetchError, match="DTD/ENTITY") as dtd_exc:
            parse_sitemap_xml(attack)
        assert dtd_exc.value.retryable is False


def test_sitemap_lastmod_asc_incremental_backfill_across_two_runs(tmp_path: Path) -> None:
    sitemap_url = "https://example.com/sitemap.xml"
    # Newest-first in XML: p5 (Dec 5) down to p1 (Dec 1)
    sitemap_xml = (
        '<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">'
        "<url><loc>https://example.com/p/5</loc><lastmod>2026-12-05T00:00:00Z</lastmod></url>"
        "<url><loc>https://example.com/p/4</loc><lastmod>2026-12-04T00:00:00Z</lastmod></url>"
        "<url><loc>https://example.com/p/3</loc><lastmod>2026-12-03T00:00:00Z</lastmod></url>"
        "<url><loc>https://example.com/p/2</loc><lastmod>2026-12-02T00:00:00Z</lastmod></url>"
        "<url><loc>https://example.com/p/1</loc><lastmod>2026-12-01T00:00:00Z</lastmod></url>"
        "</urlset>"
    )
    docs: dict[str, RawDocument] = {
        sitemap_url: RawDocument(
            url=sitemap_url,
            status_code=200,
            content_type="application/xml",
            body=sitemap_xml,
            fetched_at=NOW,
        ),
        **{
            f"https://example.com/p/{i}": RawDocument(
                url=f"https://example.com/p/{i}",
                status_code=200,
                content_type="text/html",
                body=_page_html(f"item-{i}", f"Post {i}"),
                fetched_at=NOW,
            )
            for i in range(1, 6)
        },
    }
    source = SourceConfig(
        source_id="sitemap-src",
        connector_type=ConnectorType.STATIC_HTML,
        base_url="https://example.com/",
        detect_removals=True,
    )
    orch, db, checkpoint_repo, mention_repo = _make_orchestrator(tmp_path)
    try:
        # Run 1: max_urls=2 fetches oldest 2 (p/1, p/2) and advances cursor to Dec 2
        fetcher1 = _DictFetcher(docs)
        spec1 = _sitemap_selector(sitemap_url=sitemap_url, max_urls=2)
        run1 = orch.run_source(
            source=source,
            connector=StaticHtmlConnector(fetcher1),
            selector_config=spec1,
            selector_version="1.0.0",
            contract=_simple_contract("sitemap-src"),
        )
        assert run1.status == RunStatus.SUCCEEDED
        assert fetcher1.calls == [
            sitemap_url,
            "https://example.com/p/1",
            "https://example.com/p/2",
        ]
        cp1 = checkpoint_repo.get("sitemap-src")
        assert cp1 is not None
        assert cp1.cursor == "2026-12-02T00:00:00+00:00"
        # canonical_url fell back to doc.url
        m1 = mention_repo.get_by_key("sitemap-src", "item-1")
        assert m1 is not None
        assert m1.canonical_url == "https://example.com/p/1"

        # Run 2: max_urls=5 skips p/1 (< Dec 2) and p/2 (known), fetches p/3, p/4, p/5
        fetcher2 = _DictFetcher(docs)
        spec2 = _sitemap_selector(sitemap_url=sitemap_url, max_urls=5)
        run2 = orch.run_source(
            source=source,
            connector=StaticHtmlConnector(fetcher2),
            selector_config=spec2,
            selector_version="1.0.0",
            contract=_simple_contract("sitemap-src"),
        )
        assert run2.status == RunStatus.SUCCEEDED
        assert fetcher2.calls == [
            sitemap_url,
            "https://example.com/p/3",
            "https://example.com/p/4",
            "https://example.com/p/5",
        ]
        assert run2.run_meta["removal_check_skipped_reason"] in {
            "skip_known_urls_enabled",
            "sitemap_lastmod_filtered",
        }
        cp2 = checkpoint_repo.get("sitemap-src")
        assert cp2 is not None
        assert cp2.cursor == "2026-12-05T00:00:00+00:00"
        assert mention_repo.count_by_source("sitemap-src")["sitemap-src"] == 5

        # Run 3: quiet run where all 5 URLs are skipped emits synthetic 304 (no quarantine!)
        fetcher3 = _DictFetcher(docs)
        run3 = orch.run_source(
            source=source,
            connector=StaticHtmlConnector(fetcher3),
            selector_config=spec2,
            selector_version="1.0.0",
            contract=_simple_contract("sitemap-src"),
        )
        assert run3.status == RunStatus.SUCCEEDED
        assert run3.http_not_modified == 1
        assert fetcher3.calls == [sitemap_url]
    finally:
        db.close()


def test_sitemap_contiguous_failure_watermark_never_skips_failed_urls(tmp_path: Path) -> None:
    sitemap_url = "https://example.com/sitemap.xml"
    sitemap_xml = (
        '<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">'
        "<url><loc>https://example.com/p/1</loc><lastmod>2026-12-01T00:00:00Z</lastmod></url>"
        "<url><loc>https://example.com/p/2</loc><lastmod>2026-12-02T00:00:00Z</lastmod></url>"
        "<url><loc>https://example.com/p/3</loc><lastmod>2026-12-03T00:00:00Z</lastmod></url>"
        "</urlset>"
    )
    orch, db, checkpoint_repo, _ = _make_orchestrator(tmp_path)
    try:
        # Case A: URL #1 (t1) succeeds, URL #2 (t2) fails, URL #3 (t3) succeeds -> cursor == t1
        src_a = SourceConfig(
            source_id="src-mid-fail",
            connector_type=ConnectorType.STATIC_HTML,
            base_url="https://example.com/",
        )
        fetcher_a = _DictFetcher(
            {
                sitemap_url: RawDocument(
                    url=sitemap_url,
                    status_code=200,
                    content_type="application/xml",
                    body=sitemap_xml,
                    fetched_at=NOW,
                ),
                "https://example.com/p/1": RawDocument(
                    url="https://example.com/p/1",
                    status_code=200,
                    content_type="text/html",
                    body=_page_html("p1", "Title 1"),
                    fetched_at=NOW,
                ),
                "https://example.com/p/2": FetchError(
                    "https://example.com/p/2", "HTTP 503", status_code=503, retryable=True
                ),
                "https://example.com/p/3": RawDocument(
                    url="https://example.com/p/3",
                    status_code=200,
                    content_type="text/html",
                    body=_page_html("p3", "Title 3"),
                    fetched_at=NOW,
                ),
            }
        )
        run_a = orch.run_source(
            source=src_a,
            connector=StaticHtmlConnector(fetcher_a),
            selector_config=_sitemap_selector(sitemap_url=sitemap_url, skip_known_urls=False),
            selector_version="1.0.0",
            contract=_simple_contract("src-mid-fail"),
        )
        assert run_a.status == RunStatus.SUCCEEDED
        cp_a = checkpoint_repo.get("src-mid-fail")
        assert cp_a is not None
        assert cp_a.cursor == "2026-12-01T00:00:00+00:00"

        # Case B: URL #1 (t1) fails, URL #2 (t2) succeeds -> cursor does NOT advance at all
        src_b = SourceConfig(
            source_id="src-first-fail",
            connector_type=ConnectorType.STATIC_HTML,
            base_url="https://example.com/",
        )
        fetcher_b = _DictFetcher(
            {
                sitemap_url: RawDocument(
                    url=sitemap_url,
                    status_code=200,
                    content_type="application/xml",
                    body=sitemap_xml,
                    fetched_at=NOW,
                ),
                "https://example.com/p/1": FetchError(
                    "https://example.com/p/1", "HTTP 500", status_code=500, retryable=True
                ),
                "https://example.com/p/2": RawDocument(
                    url="https://example.com/p/2",
                    status_code=200,
                    content_type="text/html",
                    body=_page_html("p2", "Title 2"),
                    fetched_at=NOW,
                ),
                "https://example.com/p/3": RawDocument(
                    url="https://example.com/p/3",
                    status_code=200,
                    content_type="text/html",
                    body=_page_html("p3", "Title 3"),
                    fetched_at=NOW,
                ),
            }
        )
        run_b = orch.run_source(
            source=src_b,
            connector=StaticHtmlConnector(fetcher_b),
            selector_config=_sitemap_selector(sitemap_url=sitemap_url, skip_known_urls=False),
            selector_version="1.0.0",
            contract=_simple_contract("src-first-fail"),
        )
        assert run_b.status == RunStatus.SUCCEEDED
        assert checkpoint_repo.get("src-first-fail") is None
    finally:
        db.close()


def test_sitemap_undated_entries_kept_and_ssrf_blocks_private_loc(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        socket,
        "getaddrinfo",
        lambda host, port, type=0: [
            (socket.AF_INET, socket.SOCK_STREAM, 6, "", ("93.184.216.34", int(port or 80)))
        ],
    )
    sitemap_url = "https://example.com/sitemap.xml"
    sitemap_xml = (
        '<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">'
        "<url><loc>http://127.0.0.1/admin</loc></url>"
        "<url><loc>https://example.com/undated</loc></url>"
        "</urlset>"
    )
    fetcher = _DictFetcher(
        {
            sitemap_url: RawDocument(
                url=sitemap_url,
                status_code=200,
                content_type="application/xml",
                body=sitemap_xml,
                fetched_at=NOW,
            ),
            "https://example.com/undated": RawDocument(
                url="https://example.com/undated",
                status_code=200,
                content_type="text/html",
                body=_page_html("u1", "Undated Item"),
                fetched_at=NOW,
            ),
        }
    )
    partials: list[str] = []
    source = SourceConfig(
        source_id="ssrf-sitemap",
        connector_type=ConnectorType.STATIC_HTML,
        base_url="https://example.com/",
    )
    spec = _sitemap_selector(
        sitemap_url=sitemap_url,
        same_origin_only=False,
        skip_known_urls=False,
    )
    cp = SourceCheckpoint(
        source_id="ssrf-sitemap",
        cursor="2026-12-20T00:00:00+00:00",
        updated_at=NOW,
    )
    ctx = CrawlContext(
        record_partial_crawl=partials.append,
        url_validator=validate_public_http_url,
    )
    docs = list(
        collect_sitemap_pages(fetcher, source, spec, cp, ctx, {}, clock=lambda: NOW)
    )
    assert [d.url for d in docs] == ["https://example.com/undated"]
    assert "http://127.0.0.1/admin" not in fetcher.calls
    assert "partial_fetch_errors" in partials

    # Verify StaticHtmlParser falls back canonical_url to doc.url when crawl_stage == "detail"
    parsed = StaticHtmlParser().parse(docs[0], source, spec)
    assert len(parsed) == 1
    assert docs[0].crawl_stage == "detail"
    assert parsed[0].canonical_url == "https://example.com/undated"
