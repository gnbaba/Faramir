from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from uuid import UUID

import pytest

from faramir.connectors.discovery import rank_selector_candidates, score_selector_config_hygiene
from faramir.connectors.static_html.connector import StaticHtmlConnector
from faramir.domain.contracts import (
    DataContract,
    FieldRule,
    HealthAlert,
    VolumeBaseline,
    VolumeRule,
)
from faramir.domain.enums import (
    ConnectorTier,
    ConnectorType,
    ExpectedFieldType,
    ParserEngine,
    QuarantineStatus,
    RunStatus,
)
from faramir.domain.healing import QuarantinedBatch
from faramir.domain.interstitial import (
    InterstitialKind,
    classify_interstitial,
    format_interstitial_violation,
    is_interstitial_violation,
)
from faramir.domain.models import (
    Mention,
    RawDocument,
    ScrapeRun,
    SimHashCandidate,
    SourceCheckpoint,
    SourceConfig,
)
from faramir.domain.selector_hygiene import assess_selector_hygiene
from faramir.domain.selectors import FieldSelector, SelectorConfig
from faramir.harness.validator import DataContractValidator
from faramir.pipeline.deduplicator import TwoStageDeduplicator
from faramir.pipeline.normalizer import MentionNormalizer
from faramir.pipeline.orchestrator import PipelineOrchestrator
from faramir.pipeline.tagger import RuleBasedTagger

NOW = datetime(2026, 12, 24, 12, 0, tzinfo=UTC)


@pytest.mark.parametrize(
    ("html", "expected_kind"),
    [
        (
            "<html><head><title>Just a moment...</title>"
            '<script src="/cdn-cgi/challenge-platform/h/b/orchestrate/chl_page/v1"></script>'
            "</head><body><p>Checking your browser before accessing example.com.</p></body></html>",
            InterstitialKind.CLOUDFLARE_CHALLENGE,
        ),
        (
            "<html><head><title>Verification</title>"
            '<script src="https://challenges.cloudflare.com/turnstile/v0/api.js"></script>'
            '</head><body><div class="cf-turnstile" data-sitekey="abc"></div></body></html>',
            InterstitialKind.CLOUDFLARE_CHALLENGE,
        ),
        (
            "<html><head><title>Security Check</title>"
            '<script src="https://www.google.com/recaptcha/api.js"></script>'
            '</head><body><div class="g-recaptcha" data-sitekey="xyz"></div></body></html>',
            InterstitialKind.CAPTCHA_WALL,
        ),
        (
            "<html><head><title>Human Verification</title>"
            '<script src="https://js.hcaptcha.com/1/api.js"></script>'
            '</head><body><div class="h-captcha" data-sitekey="xyz"></div></body></html>',
            InterstitialKind.CAPTCHA_WALL,
        ),
        (
            "<html><head><title>Blocked</title></head><body>"
            '<iframe src="https://geo.captcha-delivery.com/captcha/?initialCid=abc"></iframe>'
            "</body></html>",
            InterstitialKind.CAPTCHA_WALL,
        ),
        (
            "<html><head><title>Access to this page has been denied</title></head><body>"
            '<div id="_pxCaptcha"></div>'
            "<script>window._pxAppId = 'PX123';</script>"
            "</body></html>",
            InterstitialKind.CAPTCHA_WALL,
        ),
        (
            "<html><head><title>Access Denied</title></head>"
            "<body><h1>Verify you are human</h1><p>Please enable cookies and try again.</p>"
            "</body></html>",
            InterstitialKind.BOT_PROTECTION,
        ),
        (
            "<html><head><title>Sign in to Example</title></head>"
            '<body><h1>Sign in</h1><form action="/login" method="post">'
            '<input type="email" name="email"><input type="password" name="password">'
            '<button type="submit">Log in</button></form></body></html>',
            InterstitialKind.LOGIN_WALL,
        ),
        (
            "<html><head><title>Before you continue to Example</title></head>"
            '<body><h1>We value your privacy</h1><form action="/consent">'
            "<p>We use cookies to deliver and maintain our services.</p>"
            '<button type="submit">Accept all</button></form></body></html>',
            InterstitialKind.CONSENT_WALL,
        ),
    ],
)
def test_classify_interstitial_detects_soft_blocks(
    html: str,
    expected_kind: InterstitialKind,
) -> None:
    detection = classify_interstitial(html, content_type="text/html; charset=utf-8")
    assert detection is not None
    assert detection.kind == expected_kind
    tag = format_interstitial_violation(detection)
    assert tag.startswith(f"interstitial_block:{expected_kind.value}:")
    assert is_interstitial_violation(tag) is True
    assert is_interstitial_violation("zero_items") is False


def test_classify_interstitial_accepts_bytes_and_bypasses_non_html() -> None:
    cf_bytes = (
        b"<html><head><title>Just a moment...</title></head>"
        b'<body><div class="cf-browser-verification">Cloudflare</div></body></html>'
    )
    detected = classify_interstitial(cf_bytes, content_type="text/html")
    assert detected is not None
    assert detected.kind == InterstitialKind.CLOUDFLARE_CHALLENGE

    json_payload = (
        '{"vendor": "cloudflare", "captcha": "g-recaptcha", "title": "Just a moment..."}'
    )
    assert classify_interstitial(json_payload, content_type="application/json") is None
    assert classify_interstitial(json_payload) is None

    xml_payload = (
        '<?xml version="1.0"?><rss><channel><item>'
        "<title>How Cloudflare Turnstile and reCAPTCHA work</title>"
        "</item></channel></rss>"
    )
    assert classify_interstitial(xml_payload, content_type="application/rss+xml") is None
    assert classify_interstitial(xml_payload) is None
    assert classify_interstitial("Access Denied plain text", content_type="text/plain") is None


def test_classify_interstitial_negative_guards_for_real_articles() -> None:
    tech_blog_html = """<!doctype html>
    <html><head><title>How Cloudflare Turnstile compares to reCAPTCHA in 2026</title></head>
    <body>
      <article>
        <h1>How Cloudflare Turnstile compares to reCAPTCHA</h1>
        <p>Cloudflare Turnstile and Google reCAPTCHA both defend public websites against
        automated credential stuffing and volumetric bot traffic without hurting real visitors.</p>
        <p>When engineers inspect a challenge page, they might see phrases like Just a moment,
        Checking your browser, or Verify you are human alongside scripts hosted under
        cdn-cgi challenge paths.</p>
        <p>In contrast, DataDome and PerimeterX rely heavily on behavioral telemetry and
        TLS fingerprinting before issuing a CAPTCHA wall to suspicious clients.</p>
        <p>For ethical public data ingestion pipelines, returning explicit policy statuses
        rather than attempting WAF evasion keeps operations compliant and predictable.</p>
        <p>Finally, monitoring null rates and quarantine reasons lets operators distinguish
        real CSS layout drift from transient anti-bot interstitial responses.</p>
      </article>
    </body></html>"""
    assert classify_interstitial(tech_blog_html, content_type="text/html") is None

    article_with_login_and_cookie_banner = """<!doctype html>
    <html><head><title>PostgreSQL Indexing Deep Dive</title></head>
    <body>
      <main>
        <article>
          <h1>PostgreSQL Indexing Deep Dive</h1>
          <p>B-tree indexes remain the default workhorse for equality and range predicates
          across production relational workloads with high read concurrency.</p>
          <p>GIN indexes accelerate JSONB containment queries and full-text search vectors,
          though write amplification should be measured carefully on heavy ingestion tables.</p>
          <p>BRIN indexes shine on append-only time-series tables where physical tuple order
          correlates strongly with timestamps such as fetched_at or published_at.</p>
          <p>Always verify query plans with EXPLAIN ANALYZE after adding composite indexes so
          selective leading columns minimize heap page fetches.</p>
        </article>
      </main>
      <aside>
        <form action="/login">
          <input type="text" name="user"><input type="password" name="pw">
        </form>
      </aside>
      <footer class="cookie-banner">
        <p>We use cookies. Accept all or manage privacy choices.</p>
      </footer>
    </body></html>"""
    assert (
        classify_interstitial(article_with_login_and_cookie_banner, content_type="text/html")
        is None
    )


@pytest.mark.parametrize(
    ("selector", "role", "expected_reason"),
    [
        ("css:.css-1k9xjs3", "item", "hashed_css_class"),
        ("css:div.sc-dkzDqf > a", "field", "hashed_css_class"),
        ("css:section.jsx-12345678", "item", "hashed_css_class"),
        ("css:article.svelte-1ab23c", "item", "hashed_css_class"),
        ("css:div._a1b2c3d4", "item", "hashed_css_class"),
        ("css:div.Card__x8K2m", "item", "hashed_css_class"),
        ("css:div:nth-child(4) > div:nth-child(2)", "field", "deep_positional_css_chain"),
        ("css:ul > li:nth-of-type(5) > span", "field", "high_index_positional_css"),
        ("xpath:/html/body/div[3]/div[2]/a[1]", "field", "absolute_structural_xpath"),
        ("css:a::attr(href)", "detail_link", "generic_detail_link_selector"),
        ("css: A::attr(HREF) ", "detail_link", "generic_detail_link_selector"),
        ("css:a", "detail_link", "generic_detail_link_selector"),
        ("xpath://a/@href", "detail_link", "generic_detail_link_selector"),
        ("xpath://a", "detail_link", "generic_detail_link_selector"),
    ],
)
def test_selector_hygiene_rejects_fragile_patterns(
    selector: str,
    role: str,
    expected_reason: str,
) -> None:
    result = assess_selector_hygiene(selector, role=role)  # type: ignore[arg-type]
    assert result.is_fragile is True
    assert expected_reason in result.reasons
    assert result.penalty > 0.0


@pytest.mark.parametrize(
    ("selector", "role"),
    [
        ("css:.product-card", "item"),
        ("css:.card", "item"),
        ("css:.post-1", "item"),
        ("css:.col-md-6", "item"),
        ("css:.v2-header", "field"),
        ("css:.product-title", "field"),
        ("css:.card__title", "field"),
        ("css:article > h2 a::attr(href)", "detail_link"),
        ("css:ul > li:nth-child(2) > a::attr(href)", "detail_link"),
        ("json:$.props.pageProps.items", "item"),
    ],
)
def test_selector_hygiene_allows_clean_semantic_selectors(selector: str, role: str) -> None:
    result = assess_selector_hygiene(selector, role=role)  # type: ignore[arg-type]
    assert result.is_fragile is False
    assert result.reasons == ()
    assert result.penalty == 0.0


def test_rank_selector_candidates_prefers_clean_over_fragile() -> None:
    fragile = SelectorConfig(
        version="1.0.0",
        connector_type=ConnectorType.STATIC_HTML,
        tier=ConnectorTier.STATIC_HTML,
        engine=ParserEngine.PARSEL_HTML,
        item_selector="css:div.css-1k9xjs3",
        fields={"title": FieldSelector(expr=("css:div:nth-child(4) > span:nth-child(2)::text",))},
    )
    clean = SelectorConfig(
        version="1.0.0",
        connector_type=ConnectorType.STATIC_HTML,
        tier=ConnectorTier.STATIC_HTML,
        engine=ParserEngine.PARSEL_HTML,
        item_selector="css:article.product-card",
        fields={"title": FieldSelector(expr=("css:h2.product-title::text",))},
    )
    fragile_penalty, fragile_reasons = score_selector_config_hygiene(fragile)
    clean_penalty, clean_reasons = score_selector_config_hygiene(clean)
    assert fragile_penalty > clean_penalty == 0.0
    assert "hashed_css_class" in fragile_reasons
    assert clean_reasons == ()

    ranked = rank_selector_candidates([(fragile, "fragile"), (clean, "clean")])
    assert [label for _, label in ranked] == ["clean", "fragile"]


class _StaticFetcher:
    def __init__(self, doc: RawDocument) -> None:
        self._doc = doc

    def fetch(self, url: str, *, headers: Mapping[str, str] | None = None) -> RawDocument:
        return self._doc


class _InMemoryRunRepo:
    def __init__(self) -> None:
        self.runs: list[ScrapeRun] = []

    def create_run(self, run: ScrapeRun) -> ScrapeRun:
        self.runs.append(run)
        return run

    def finish_run(self, run: ScrapeRun) -> None:
        self.runs[-1] = run

    def get_volume_baseline(self, source_id: str, window_days: int) -> VolumeBaseline:
        return VolumeBaseline(source_id=source_id, window_days=window_days)

    def get_latest_runs_by_source(self, source_id: str | None = None) -> Mapping[str, ScrapeRun]:
        return {}


class _InMemoryMentionRepo:
    def upsert_batch(self, mentions: Sequence[Mention], run_id: UUID) -> int:
        return len(mentions)

    def find_existing_urls(self, urls: Sequence[str]) -> Mapping[str, tuple[str, str]]:
        return {}

    def find_recent_simhashes(self, since: datetime) -> Sequence[SimHashCandidate]:
        return ()

    def list_mentions(self, **kwargs: object) -> Sequence[Mention]:
        return ()

    def list_extra_field_keys(
        self, *, source_ids: Sequence[str] | None = None
    ) -> tuple[str, ...]:
        return ()

    def get_by_key(self, source_id: str, external_id: str) -> Mention | None:
        return None

    def find_by_keys(
        self, source_id: str, external_ids: Sequence[str]
    ) -> Mapping[str, Mention]:
        return {}

    def count_by_source(self, source_id: str | None = None) -> Mapping[str, int]:
        return {}


class _InMemoryCheckpointRepo:
    def get(self, source_id: str) -> SourceCheckpoint | None:
        return None

    def save(self, checkpoint: SourceCheckpoint) -> None:
        return None


class _InMemoryQuarantineRepo:
    def __init__(self) -> None:
        self.batches: list[QuarantinedBatch] = []

    def save_batch(self, batch: QuarantinedBatch) -> None:
        self.batches.append(batch)

    def list_pending(self, source_id: str | None = None) -> Sequence[QuarantinedBatch]:
        return tuple(self.batches)

    def list_by_status(
        self,
        status: QuarantineStatus,
        source_id: str | None = None,
        limit: int = 100,
    ) -> Sequence[QuarantinedBatch]:
        return tuple(self.batches)

    def mark_resolved(self, batch_id: UUID, status: QuarantineStatus) -> None:
        return None

    def count_pending_by_source(self, source_id: str | None = None) -> Mapping[str, int]:
        return {}


class _InMemoryAlertSink:
    def __init__(self) -> None:
        self.alerts: list[HealthAlert] = []

    def send(self, alert: HealthAlert) -> None:
        self.alerts.append(alert)


def _orchestrator_fixtures() -> tuple[
    PipelineOrchestrator,
    _InMemoryQuarantineRepo,
    SourceConfig,
    SelectorConfig,
    DataContract,
]:
    q_repo = _InMemoryQuarantineRepo()
    orch = PipelineOrchestrator(
        run_repo=_InMemoryRunRepo(),
        mention_repo=_InMemoryMentionRepo(),
        checkpoint_repo=_InMemoryCheckpointRepo(),
        quarantine_repo=q_repo,
        contract_validator=DataContractValidator(clock=lambda: NOW),
        normalizer=MentionNormalizer(),
        deduplicator=TwoStageDeduplicator(),
        tagger=RuleBasedTagger(),
        alert_sink=_InMemoryAlertSink(),
        clock=lambda: NOW,
    )
    source = SourceConfig(
        source_id="cf-test-board",
        connector_type=ConnectorType.STATIC_HTML,
        base_url="https://example.com/board",
    )
    selector_config = SelectorConfig(
        version="1.0.0",
        connector_type=ConnectorType.STATIC_HTML,
        tier=ConnectorTier.STATIC_HTML,
        engine=ParserEngine.PARSEL_HTML,
        item_selector="css:article.card",
        fields={
            "external_id": FieldSelector(expr=("xpath:./@data-id",), required=True),
            "canonical_url": FieldSelector(
                expr=("css:a::attr(href)",),
                transform="resolve_relative_url",
                required=True,
            ),
            "body": FieldSelector(expr=("css:p::text",), required=True),
        },
    )
    contract = DataContract(
        source_id="cf-test-board",
        field_rules=(
            FieldRule(
                field_name="external_id",
                expected_type=ExpectedFieldType.STR,
                required=True,
                max_null_rate=0.0,
            ),
            FieldRule(
                field_name="canonical_url",
                expected_type=ExpectedFieldType.URL,
                required=True,
                max_null_rate=0.0,
            ),
            FieldRule(
                field_name="body",
                expected_type=ExpectedFieldType.STR,
                required=True,
                max_null_rate=0.0,
            ),
        ),
        volume_rule=VolumeRule(allow_zero_items=False),
    )
    return orch, q_repo, source, selector_config, contract


def test_orchestrator_quarantines_http_200_cloudflare_with_interstitial_tag() -> None:
    orch, q_repo, source, selector_config, contract = _orchestrator_fixtures()
    cf_doc = RawDocument(
        url="https://example.com/board",
        status_code=200,
        content_type="text/html; charset=utf-8",
        body=(
            "<html><head><title>Just a moment...</title>"
            '<script src="/cdn-cgi/challenge-platform/h/b/orchestrate"></script>'
            "</head><body><p>Checking your browser...</p></body></html>"
        ),
        fetched_at=NOW,
    )
    connector = StaticHtmlConnector(_StaticFetcher(cf_doc))
    run = orch.run_source(
        source=source,
        connector=connector,
        selector_config=selector_config,
        selector_version="1.0.0+12345678",
        contract=contract,
    )
    assert run.status == RunStatus.QUARANTINED
    assert run.run_meta["interstitial_block"] == "cloudflare_challenge"
    assert run.run_meta["interstitial_evidence"] == "cdn_cgi_challenge_platform"
    assert len(q_repo.batches) == 1
    batch = q_repo.batches[0]
    assert batch.violations[0].rule_name == "interstitial_block"
    assert (
        batch.violations[0].message
        == "interstitial_block:cloudflare_challenge:cdn_cgi_challenge_platform"
    )
    assert is_interstitial_violation(batch.violations[0].message) is True


def test_orchestrator_healthy_scrape_never_triggers_interstitial_tagging() -> None:
    orch, q_repo, source, selector_config, contract = _orchestrator_fixtures()
    healthy_doc = RawDocument(
        url="https://example.com/board",
        status_code=200,
        content_type="text/html",
        body=(
            "<html><head><title>Just a moment...</title></head><body>"
            '<article class="card" data-id="1"><a href="/p/1">One</a>'
            "<p>Healthy signal payload discussing Cloudflare Turnstile.</p></article>"
            '<article class="card" data-id="2"><a href="/p/2">Two</a>'
            "<p>Second healthy signal payload.</p></article>"
            "</body></html>"
        ),
        fetched_at=NOW,
    )
    connector = StaticHtmlConnector(_StaticFetcher(healthy_doc))
    run = orch.run_source(
        source=source,
        connector=connector,
        selector_config=selector_config,
        selector_version="1.0.0+12345678",
        contract=contract,
    )
    assert run.status == RunStatus.SUCCEEDED
    assert "interstitial_block" not in run.run_meta
    assert q_repo.batches == []
