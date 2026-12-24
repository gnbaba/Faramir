from __future__ import annotations

import socket
import sys
import types
from collections.abc import Mapping
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from uuid import uuid4

import httpx
import pytest
import yaml

from faramir.connectors.discovery import SourceDiscoveryService
from faramir.connectors.registry import build_default_registry
from faramir.domain import (
    AlertSeverity,
    AutoHealMode,
    ConnectorType,
    DataContract,
    HealthAlert,
    PolicyBlockedError,
    RawDocument,
    RunStatus,
    SelectorConfig,
    SourceConfig,
)
from faramir.domain.cancellation import CancellationToken
from faramir.harness.validator import DataContractValidator
from faramir.infrastructure.alerts import AppriseAlertSink, WebhookAlertSink
from faramir.infrastructure.config import (
    AppConfig,
    load_app_config,
    load_data_contract,
    load_selector_config,
)
from faramir.infrastructure.http import (
    CompliantHttpFetcher,
    DomainRateLimiter,
    ProtegoRobotsPolicy,
    validate_public_http_url,
)
from faramir.interfaces.bootstrap import (
    build_container,
    ensure_migrations_applied,
    run_single_source,
    seed_source_selectors,
)
from faramir.interfaces.scheduler import SourceScheduler

_NOW = datetime(2026, 12, 24, 10, 0, tzinfo=UTC)

_BROKEN_SHOP_SELECTOR = """
version: "1.0.0"
connector_type: static_html
tier: 2
engine: parsel_html
item_selector: "css:article.old-broken-card"
fields:
  external_id:
    expr:
      - "css:a::attr(href)"
    required: true
  canonical_url:
    expr:
      - "css:a::attr(href)"
    transform: resolve_relative_url
    required: true
  title:
    expr:
      - "css:h2 a::text"
  published_at:
    expr:
      - "css:time::attr(datetime)"
    transform: parse_iso_or_fuzzy_utc
  body:
    expr:
      - "css:p.summary::text"
    required: true
""".strip()

_DRIFTED_SHOP_HTML = """
<!doctype html>
<html><body><main>
  <section class="product-tile">
    <h2><a href="/items/alpha-1">Alpha Widget Pro</a></h2>
    <time datetime="2026-12-20T10:00:00Z">Dec 20</time>
    <p class="summary">Compact anodized desktop monitor light bar.</p>
  </section>
  <section class="product-tile">
    <h2><a href="/items/beta-2">Beta Keyboard Kit</a></h2>
    <time datetime="2026-12-21T10:00:00Z">Dec 21</time>
    <p class="summary">Hot-swappable mechanical keyboard chassis with gasket mount.</p>
  </section>
  <section class="product-tile">
    <h2><a href="/items/gamma-3">Gamma USB Dock</a></h2>
    <time datetime="2026-12-22T10:00:00Z">Dec 22</time>
    <p class="summary">Ten-port Thunderbolt workstation hub with 100W charging.</p>
  </section>
</main></body></html>
""".strip()

_CLOUDFLARE_INTERSTITIAL_HTML = """
<!doctype html>
<html>
  <head><title>Just a moment...</title></head>
  <body>
    <div id="cf-wrapper">
      <h1>Checking if the site connection is secure</h1>
      <p>Enable JavaScript and cookies to continue</p>
      <script src="/cdn-cgi/challenge-platform/h/b/orchestrate/chl_page/v1"></script>
    </div>
  </body>
</html>
""".strip()

_UNFIXABLE_HTML = "<html><body><div>Empty maintenance banner only.</div></body></html>"


class _RecordingAlertSink:
    def __init__(self) -> None:
        self.alerts: list[HealthAlert] = []

    def send(self, alert: HealthAlert) -> None:
        self.alerts.append(alert)


class _StaticHtmlFetcher:
    def __init__(self, body: str, *, content_type: str = "text/html; charset=utf-8") -> None:
        self._body = body
        self._content_type = content_type

    def fetch(self, url: str, *, headers: Mapping[str, str] | None = None) -> RawDocument:
        _ = headers
        return RawDocument(
            url=url,
            status_code=200,
            content_type=self._content_type,
            body=self._body,
            fetched_at=_NOW,
        )


def _sample_alert() -> HealthAlert:
    return HealthAlert(
        source_id="shop-catalog",
        severity=AlertSeverity.CRITICAL,
        title="Quarantined: shop-catalog",
        message="Zero items parsed",
        created_at=_NOW,
        run_id=uuid4(),
        details={"batch_id": str(uuid4())},
    )


def _write_sqlite_workspace(
    tmp_path: Path,
    *,
    auto_heal: AutoHealMode,
) -> tuple[Path, AppConfig]:
    selectors_dir = tmp_path / "selectors"
    selectors_dir.mkdir(parents=True, exist_ok=True)
    selector_path = selectors_dir / "shop-catalog.yaml"
    selector_path.write_text(_BROKEN_SHOP_SELECTOR, encoding="utf-8")

    db_path = tmp_path / "slice0.db"
    source_entry: dict[str, Any] = {
        "source_id": "shop-catalog",
        "connector_type": "static_html",
        "base_url": "https://shop.example.com/catalog",
        "selector_path": "selectors/shop-catalog.yaml",
    }
    if auto_heal != AutoHealMode.OFF:
        source_entry["auto_heal"] = auto_heal.value

    cfg_path = tmp_path / "config.yaml"
    cfg_path.write_text(
        yaml.safe_dump(
            {
                "database_url": f"sqlite:///{db_path.as_posix()}",
                "sources": [source_entry],
            },
            sort_keys=False,
        ),
        encoding="utf-8",
    )
    return cfg_path, load_app_config(cfg_path, environ={})


def _mock_public_dns(monkeypatch: pytest.MonkeyPatch, ip: str = "93.184.216.34") -> None:
    monkeypatch.setattr(
        socket,
        "getaddrinfo",
        lambda host, port, type=0: [
            (socket.AF_INET, socket.SOCK_STREAM, 6, "", (ip, int(port or 80)))
        ],
    )


# ---------------------------------------------------------------------------
# 1. CompliantHttpFetcher SSRF hardening
# ---------------------------------------------------------------------------


def test_compliant_http_fetcher_blocks_private_targets_with_zero_retries(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("FARAMIR_ALLOW_PRIVATE_HOSTS", raising=False)
    hits: list[str] = []
    sleeps: list[float] = []

    def _handler(req: httpx.Request) -> httpx.Response:
        hits.append(str(req.url))
        return httpx.Response(200, text="should never execute")

    with httpx.Client(transport=httpx.MockTransport(_handler)) as client:
        fetcher = CompliantHttpFetcher(
            client,
            ProtegoRobotsPolicy(client),
            DomainRateLimiter(default_interval_seconds=0.0),
            max_retries=3,
            sleep=sleeps.append,
        )
        for bad_url in (
            "http://127.0.0.1/secret",
            "http://169.254.169.254/latest/meta-data/",
        ):
            with pytest.raises(PolicyBlockedError, match="FARAMIR_ALLOW_PRIVATE_HOSTS=1"):
                fetcher.fetch(bad_url)

    assert hits == []
    assert sleeps == []


def test_compliant_http_fetcher_blocks_redirect_to_private_host(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("FARAMIR_ALLOW_PRIVATE_HOSTS", raising=False)
    _mock_public_dns(monkeypatch, "93.184.216.34")
    hits: list[str] = []

    def _handler(req: httpx.Request) -> httpx.Response:
        hits.append(str(req.url))
        if req.url.path == "/robots.txt":
            return httpx.Response(200, text="User-agent: *\nAllow: /\n")
        if req.url.host == "public.example" and req.url.path == "/start":
            return httpx.Response(302, headers={"Location": "http://127.0.0.1/admin"})
        return httpx.Response(200, text="private secret")

    with httpx.Client(transport=httpx.MockTransport(_handler)) as client:
        fetcher = CompliantHttpFetcher(
            client,
            ProtegoRobotsPolicy(client),
            DomainRateLimiter(default_interval_seconds=0.0),
        )
        with pytest.raises(PolicyBlockedError, match="FARAMIR_ALLOW_PRIVATE_HOSTS=1"):
            fetcher.fetch("https://public.example/start")

    assert all("127.0.0.1" not in url for url in hits)


def test_compliant_http_fetcher_allows_private_host_when_env_opt_out_enabled(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("FARAMIR_ALLOW_PRIVATE_HOSTS", "1")
    hits: list[str] = []

    def _handler(req: httpx.Request) -> httpx.Response:
        hits.append(str(req.url))
        if req.url.path == "/robots.txt":
            return httpx.Response(404)
        return httpx.Response(200, text="local-ok", headers={"content-type": "text/plain"})

    with httpx.Client(transport=httpx.MockTransport(_handler)) as client:
        fetcher = CompliantHttpFetcher(
            client,
            ProtegoRobotsPolicy(client),
            DomainRateLimiter(default_interval_seconds=0.0),
        )
        doc = fetcher.fetch("http://127.0.0.1/local")

    assert doc.status_code == 200
    assert doc.body == "local-ok"
    assert "http://127.0.0.1/local" in hits


# ---------------------------------------------------------------------------
# 2. SourceDiscoveryService SSRF hardening
# ---------------------------------------------------------------------------


def test_source_discovery_blocks_private_initial_url_and_skips_private_alternate_feed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("FARAMIR_ALLOW_PRIVATE_HOSTS", raising=False)
    _mock_public_dns(monkeypatch, "93.184.216.34")
    fetched_urls: list[str] = []

    html_with_private_feed = (
        "<!doctype html><html><head>"
        '<link rel="alternate" type="application/rss+xml" href="http://127.0.0.1/feed.xml">'
        "</head><body><main><p>Public site body</p></main></body></html>"
    )

    class _SpyFetcher:
        def fetch(self, url: str, *, headers: Mapping[str, str] | None = None) -> RawDocument:
            _ = headers
            fetched_urls.append(url)
            if url == "https://public.example/":
                return RawDocument(
                    url=url,
                    status_code=200,
                    content_type="text/html",
                    body=html_with_private_feed,
                    fetched_at=_NOW,
                )
            return RawDocument(
                url=url,
                status_code=404,
                content_type="text/plain",
                body="",
                fetched_at=_NOW,
            )

    registry = build_default_registry()

    def _default_spec_loader(
        connector_type: ConnectorType, source_id: str
    ) -> tuple[SelectorConfig, DataContract]:
        spec, _ = load_selector_config(registry.get_default_selector_path(connector_type))
        contract = load_data_contract(
            registry.get_default_contract_path(connector_type),
            source_id=source_id,
        )
        return spec, contract

    service = SourceDiscoveryService(
        fetcher=_SpyFetcher(),
        registry=registry,
        validator=DataContractValidator(),
        default_spec_loader=_default_spec_loader,
        url_validator=validate_public_http_url,
    )

    # 1. Private initial URL fails closed with zero HTTP fetches
    with pytest.raises(PolicyBlockedError):
        service.discover("http://127.0.0.1/secret")
    assert fetched_urls == []

    # 2. Private alternate RSS link is skipped without fetching and noted
    preview = service.discover("https://public.example/")
    assert "http://127.0.0.1/feed.xml" not in fetched_urls
    assert any("Skipped alternate feed blocked by URL policy" in note for note in preview.notes)


# ---------------------------------------------------------------------------
# 3. WebhookAlertSink & AppriseAlertSink SSRF + CancellationToken
# ---------------------------------------------------------------------------


def test_webhook_sink_blocks_private_init_dns_rebind_and_disables_redirects(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("FARAMIR_ALLOW_PRIVATE_HOSTS", raising=False)
    requests_seen: list[httpx.Request] = []

    def _handler(req: httpx.Request) -> httpx.Response:
        requests_seen.append(req)
        if req.url.host == "rebind.example":
            return httpx.Response(302, headers={"Location": "http://127.0.0.1/admin"})
        return httpx.Response(200, text="private-target")

    with httpx.Client(transport=httpx.MockTransport(_handler)) as client:
        # 1. Reject private IP at init
        with pytest.raises(PolicyBlockedError):
            WebhookAlertSink("http://127.0.0.1/hook", client=client)
        with pytest.raises(PolicyBlockedError):
            WebhookAlertSink("http://169.254.169.254/latest/meta-data/", client=client)

        # 2. Public at init -> DNS rebinding to 127.0.0.1 at send() is blocked before POST
        resolved_ip = {"ip": "93.184.216.34"}
        monkeypatch.setattr(
            socket,
            "getaddrinfo",
            lambda host, port, type=0: [
                (socket.AF_INET, socket.SOCK_STREAM, 6, "", (resolved_ip["ip"], int(port or 443)))
            ],
        )
        sink = WebhookAlertSink("https://rebind.example/hook", client=client)
        resolved_ip["ip"] = "127.0.0.1"
        with pytest.raises(PolicyBlockedError):
            sink.send(_sample_alert())
        assert requests_seen == []

        # 3. Public at send() uses follow_redirects=False (never follows 302 to 127.0.0.1)
        resolved_ip["ip"] = "93.184.216.34"
        with pytest.raises(httpx.HTTPStatusError):
            sink.send(_sample_alert())
        assert len(requests_seen) == 1
        assert str(requests_seen[0].url) == "https://rebind.example/hook"


def test_apprise_sink_ssrf_allowlist_blocklist_and_env_opt_out(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("FARAMIR_ALLOW_PRIVATE_HOSTS", raising=False)

    # Blocked schemes and private hosts fail closed at __init__
    for bad_url in (
        "file:///etc/passwd",
        "syslog://localhost",
        "json://127.0.0.1/hook",
        "http://169.254.169.254/hook",
        "ntfy://127.0.0.1/topic",
    ):
        with pytest.raises(PolicyBlockedError):
            AppriseAlertSink([bad_url])

    # Native cloud token schemes & bare public ntfy.sh topic are allowed without DNS
    safe_urls = (
        "slack://TokenA/TokenB/TokenC",
        "discord://123456/abcdef",
        "ntfy://my-public-topic",
    )
    sink = AppriseAlertSink(safe_urls)
    assert "slack" in repr(sink)
    assert "discord" in repr(sink)
    assert "ntfy" in repr(sink)

    # DNS rebinding check on send() blocks host-addressable Apprise URLs before notify()
    resolved_ip = {"ip": "93.184.216.34"}
    monkeypatch.setattr(
        socket,
        "getaddrinfo",
        lambda host, port, type=0: [
            (socket.AF_INET, socket.SOCK_STREAM, 6, "", (resolved_ip["ip"], int(port or 443)))
        ],
    )
    notify_called = {"count": 0}

    class _FakeNotifyType:
        INFO = "info"
        WARNING = "warning"
        FAILURE = "failure"

    class _FakeApprise:
        def add(self, url: str) -> bool:
            return True

        def notify(self, *, title: str, body: str, notify_type: Any) -> bool:
            notify_called["count"] += 1
            return True

    fake_mod = types.ModuleType("apprise")
    fake_mod.Apprise = _FakeApprise  # type: ignore[attr-defined]
    fake_mod.NotifyType = _FakeNotifyType  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "apprise", fake_mod)

    rebind_sink = AppriseAlertSink(["jsons://hooks.example.com/secret-token"])
    resolved_ip["ip"] = "127.0.0.1"
    with pytest.raises(PolicyBlockedError) as exc_info:
        rebind_sink.send(_sample_alert())
    assert notify_called["count"] == 0
    assert "secret-token" not in str(exc_info.value)

    # FARAMIR_ALLOW_PRIVATE_HOSTS=1 allows private HTTP/ntfy hosts, but NEVER file://
    monkeypatch.setenv("FARAMIR_ALLOW_PRIVATE_HOSTS", "1")
    local_sink = AppriseAlertSink(["json://127.0.0.1/hook", "ntfy://127.0.0.1/topic"])
    local_sink.send(_sample_alert())
    assert notify_called["count"] == 1
    with pytest.raises(PolicyBlockedError):
        AppriseAlertSink(["file:///etc/passwd"])


def test_build_container_registers_webhook_client_on_cancel_token(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _mock_public_dns(monkeypatch, "93.184.216.34")
    token = CancellationToken()
    cfg = AppConfig(
        database_url="sqlite:///:memory:",
        alert_webhook_url="https://hooks.example.com/alert",
        sources=(
            SourceConfig(
                source_id="shop-catalog",
                connector_type=ConnectorType.STATIC_HTML,
                base_url="https://shop.example.com/catalog",
            ),
        ),
    )

    with build_container(cfg, cancel_token=token) as container:
        assert container.webhook_client is not None
        assert isinstance(container.alert_sink, WebhookAlertSink)
        assert container.webhook_client.is_closed is False

        token.cancel()
        assert container.webhook_client.is_closed is True

        # Subsequent send handles closed client cleanly without raising
        container.alert_sink.send(_sample_alert())

    # Idempotent close after cancellation
    container.close()
    assert container.webhook_client.is_closed is True


# ---------------------------------------------------------------------------
# 4. Deferred Quarantine & Recovery Alerts
# ---------------------------------------------------------------------------


def test_deferred_alert_emits_info_only_when_inline_auto_heal_recovers(
    tmp_path: Path,
) -> None:
    _, app_cfg = _write_sqlite_workspace(tmp_path, auto_heal=AutoHealMode.DETERMINISTIC)
    sink = _RecordingAlertSink()

    with build_container(
        app_cfg,
        memory_dir=tmp_path / "memory",
        config_dir=tmp_path,
    ) as container:
        ensure_migrations_applied(container.pool)
        seed_source_selectors(container)
        container.fetcher = _StaticHtmlFetcher(_DRIFTED_SHOP_HTML)
        container.alert_sink = sink
        container.orchestrator._alert_sink = sink

        run = run_single_source(container, app_cfg.sources[0])

    assert run.status == RunStatus.SUCCEEDED
    assert run.run_meta["auto_heal_activated"] is True
    assert run.run_meta["auto_heal_replayed"] is True
    assert [a.severity for a in sink.alerts] == [AlertSeverity.INFO]
    alert = sink.alerts[0]
    assert alert.title == "Auto-healed source 'shop-catalog'"
    assert alert.details["batch_id"] is not None
    assert alert.details["auto_heal_status"] == "healed_by_structural"
    assert alert.details["selector_version"] == run.selector_version
    assert alert.details["items_recovered"] == 3


def test_deferred_alert_emits_warning_only_on_cloudflare_interstitial(
    tmp_path: Path,
) -> None:
    _, app_cfg = _write_sqlite_workspace(tmp_path, auto_heal=AutoHealMode.DETERMINISTIC)
    sink = _RecordingAlertSink()

    with build_container(
        app_cfg,
        memory_dir=tmp_path / "memory",
        config_dir=tmp_path,
    ) as container:
        ensure_migrations_applied(container.pool)
        seed_source_selectors(container)
        container.fetcher = _StaticHtmlFetcher(_CLOUDFLARE_INTERSTITIAL_HTML)
        container.alert_sink = sink
        container.orchestrator._alert_sink = sink

        run = run_single_source(container, app_cfg.sources[0])

    assert run.status == RunStatus.QUARANTINED
    assert run.run_meta["auto_heal_status"] == "skipped_interstitial"
    assert [a.severity for a in sink.alerts] == [AlertSeverity.WARNING]
    alert = sink.alerts[0]
    assert alert.title == "Source 'shop-catalog' soft-blocked (interstitial)"
    assert alert.details["batch_id"] is not None
    assert alert.details["interstitial_block"] is not None
    assert "interstitial_evidence" in alert.details


def test_deferred_alert_emits_single_critical_when_unfixable(
    tmp_path: Path,
) -> None:
    _, app_cfg = _write_sqlite_workspace(tmp_path, auto_heal=AutoHealMode.DETERMINISTIC)
    sink = _RecordingAlertSink()

    with build_container(
        app_cfg,
        memory_dir=tmp_path / "memory",
        config_dir=tmp_path,
    ) as container:
        ensure_migrations_applied(container.pool)
        seed_source_selectors(container)
        container.fetcher = _StaticHtmlFetcher(_UNFIXABLE_HTML)
        container.alert_sink = sink
        container.orchestrator._alert_sink = sink

        run = run_single_source(container, app_cfg.sources[0])

    assert run.status == RunStatus.QUARANTINED
    assert run.run_meta["auto_heal_activated"] is False
    assert [a.severity for a in sink.alerts] == [AlertSeverity.CRITICAL]
    alert = sink.alerts[0]
    assert alert.details["batch_id"] is not None
    assert alert.details["auto_heal_status"] == "unhealed"


def test_auto_heal_off_emits_immediate_critical_alert_unchanged(
    tmp_path: Path,
) -> None:
    _, app_cfg = _write_sqlite_workspace(tmp_path, auto_heal=AutoHealMode.OFF)
    sink = _RecordingAlertSink()

    with build_container(
        app_cfg,
        memory_dir=tmp_path / "memory",
        config_dir=tmp_path,
    ) as container:
        ensure_migrations_applied(container.pool)
        seed_source_selectors(container)
        container.fetcher = _StaticHtmlFetcher(_DRIFTED_SHOP_HTML)
        container.alert_sink = sink
        container.orchestrator._alert_sink = sink

        run = run_single_source(container, app_cfg.sources[0])

    assert run.status == RunStatus.QUARANTINED
    assert run.run_meta.get("quarantine_alert_deferred") is None
    assert [a.severity for a in sink.alerts] == [AlertSeverity.CRITICAL]
    assert sink.alerts[0].title == "Quarantined: shop-catalog"
    assert "batch_id" in sink.alerts[0].details


# ---------------------------------------------------------------------------
# 5. Unified Scheduler Status Promotion
# ---------------------------------------------------------------------------


def test_scheduler_cli_auto_heal_promotes_persisted_scrape_run_to_succeeded_and_emits_info(
    tmp_path: Path,
) -> None:
    _, app_cfg = _write_sqlite_workspace(tmp_path, auto_heal=AutoHealMode.OFF)
    sink = _RecordingAlertSink()

    with build_container(
        app_cfg,
        include_healing=True,
        enable_llm=False,
        memory_dir=tmp_path / "memory",
        config_dir=tmp_path,
    ) as container:
        ensure_migrations_applied(container.pool)
        seed_source_selectors(container)
        container.fetcher = _StaticHtmlFetcher(_DRIFTED_SHOP_HTML)
        container.alert_sink = sink
        container.orchestrator._alert_sink = sink

        scheduler = SourceScheduler(container, auto_heal=True)
        scheduler._run_job(app_cfg.sources[0])

        latest = container.run_repo.get_latest_runs_by_source("shop-catalog").get("shop-catalog")
        mentions = container.mention_repo.list_mentions(source_id="shop-catalog")

    assert latest is not None
    assert latest.status == RunStatus.SUCCEEDED
    assert latest.contract_passed is True
    assert latest.error_message is None
    assert latest.items_upserted == 3
    assert latest.run_meta["auto_heal_mode"] == "scheduler"
    assert latest.run_meta["auto_heal_activated"] is True
    assert latest.run_meta["auto_heal_replayed"] is True
    assert latest.run_meta["auto_heal_items_recovered"] == 3
    assert len(mentions) == 3
    assert [a.severity for a in sink.alerts] == [AlertSeverity.INFO]
    assert sink.alerts[0].title == "Auto-healed source 'shop-catalog'"


# ---------------------------------------------------------------------------
# 6. Slice R3.1 Audit Security & Parity Regression Tests
# ---------------------------------------------------------------------------


def test_r31_robots_txt_redirect_to_private_ip_fails_closed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("FARAMIR_ALLOW_PRIVATE_HOSTS", raising=False)
    hits: list[str] = []

    def _handler(req: httpx.Request) -> httpx.Response:
        hits.append(str(req.url))
        if req.url.host == "public.example" and req.url.path == "/robots.txt":
            return httpx.Response(
                302, headers={"Location": "http://127.0.0.1/robots.txt"}
            )
        return httpx.Response(200, text="User-agent: *\nAllow: /\n")

    with httpx.Client(transport=httpx.MockTransport(_handler)) as client:
        policy = ProtegoRobotsPolicy(client)
        assert policy.is_allowed("https://public.example/page", "FaramirBot/0.1") is False

    assert hits == ["https://public.example/robots.txt"]
    assert all("127.0.0.1" not in hit for hit in hits)


def test_r31_quarantine_replayer_resolves_effective_contract_and_records_changes(
    tmp_path: Path,
) -> None:
    from faramir.connectors.static_html.parser import StaticHtmlParser
    from faramir.domain.changes import ChangeEventType
    from faramir.domain.enums import QuarantineStatus
    from faramir.domain.healing import QuarantinedBatch
    from faramir.healing.replay import QuarantineReplayer
    from faramir.infrastructure.db.sqlite import (
        SqliteChangeEventRepository,
        SqliteDatabase,
        SqliteMentionRepository,
        SqliteQuarantineRepository,
        SqliteRunRepository,
    )
    from faramir.pipeline.deduplicator import TwoStageDeduplicator
    from faramir.pipeline.normalizer import MentionNormalizer
    from faramir.pipeline.tagger import RuleBasedTagger

    db = SqliteDatabase(f"sqlite:///{(tmp_path / 'replay_parity.db').as_posix()}")
    try:
        ensure_migrations_applied(db)
        mention_repo = SqliteMentionRepository(db)
        quarantine_repo = SqliteQuarantineRepository(db)
        change_repo = SqliteChangeEventRepository(db)
        run_repo = SqliteRunRepository(db)

        source = SourceConfig(
            source_id="dateless-board",
            connector_type=ConnectorType.STATIC_HTML,
            base_url="https://board.example.com/list",
        )
        # Dateless static_html MENTION spec (no published_at field)
        spec = SelectorConfig.model_validate(
            {
                "version": "1.0.0",
                "connector_type": "static_html",
                "tier": 2,
                "engine": "parsel_html",
                "item_selector": "css:article.row",
                "fields": {
                    "external_id": {"expr": ["css:a::attr(href)"], "required": True},
                    "canonical_url": {
                        "expr": ["css:a::attr(href)"],
                        "transform": "resolve_relative_url",
                        "required": True,
                    },
                    "title": {"expr": ["css:a::text"], "transform": "strip"},
                    "body": {"expr": ["css:p::text"], "transform": "strip", "required": True},
                },
            }
        )
        registry = build_default_registry()
        default_contract = load_data_contract(
            registry.get_default_contract_path(ConnectorType.STATIC_HTML),
            source_id=source.source_id,
        )

        # Seed baseline run + 1 existing mention so replay records ADDED + CHANGED events
        baseline_run_id = uuid4()
        from faramir.domain.models import Mention, ScrapeRun

        run_repo.create_run(
            ScrapeRun(
                run_id=baseline_run_id,
                source_id=source.source_id,
                connector_type=ConnectorType.STATIC_HTML,
                selector_version="1.0.0",
                status=RunStatus.SUCCEEDED,
                started_at=_NOW,
                finished_at=_NOW,
            )
        )
        mention_repo.upsert_batch(
            (
                Mention(
                    source_id=source.source_id,
                    external_id="/items/1",
                    canonical_url="https://board.example.com/items/1",
                    title="Original Title 1",
                    body="Original body one.",
                    published_at=_NOW,
                    fetched_at=_NOW,
                    content_hash="a" * 64,
                    simhash=1,
                    selector_version="1.0.0",
                ),
            ),
            baseline_run_id,
        )

        replay_run_id = uuid4()
        run_repo.create_run(
            ScrapeRun(
                run_id=replay_run_id,
                source_id=source.source_id,
                connector_type=ConnectorType.STATIC_HTML,
                selector_version="1.0.0",
                status=RunStatus.QUARANTINED,
                started_at=_NOW,
                finished_at=_NOW,
            )
        )
        html_v2 = (
            "<!doctype html><html><body><main>"
            '<article class="row"><a href="/items/1">Updated Title 1</a>'
            "<p>Original body one.</p></article>"
            '<article class="row"><a href="/items/2">Brand New Item 2</a>'
            "<p>Second item body text.</p></article>"
            "</main></body></html>"
        )
        batch = QuarantinedBatch(
            batch_id=uuid4(),
            run_id=replay_run_id,
            source_id=source.source_id,
            selector_version="1.0.0",
            status=QuarantineStatus.HEALED,
            item_count=0,
            violations=(),
            raw_payload=html_v2,
            source_url=source.base_url,
            content_type="text/html; charset=utf-8",
            created_at=_NOW,
        )
        quarantine_repo.save_batch(batch)

        replayer = QuarantineReplayer(
            mention_repo=mention_repo,
            quarantine_repo=quarantine_repo,
            validator=DataContractValidator(clock=lambda: _NOW),
            normalizer=MentionNormalizer(),
            deduplicator=TwoStageDeduplicator(),
            tagger=RuleBasedTagger(),
            change_repo=change_repo,
            clock=lambda: _NOW,
        )
        outcome = replayer.replay_batch(
            batch=batch,
            parser=StaticHtmlParser(),
            source=source,
            selector_config=spec,
            contract=default_contract,
        )
        assert outcome.replayed is True
        assert outcome.items_parsed == 2
        assert outcome.items_upserted == 2

        events = change_repo.list_changes(source_id=source.source_id)
        event_types = {(e.external_id, e.event_type, e.field_name) for e in events}
        assert ("/items/1", ChangeEventType.CHANGED, "title") in event_types
        assert ("/items/2", ChangeEventType.ADDED, None) in event_types
    finally:
        db.close()
