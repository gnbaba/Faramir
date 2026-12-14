from __future__ import annotations

import json
import signal
import threading
import urllib.error
import urllib.request
import warnings
from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager
from datetime import UTC, datetime
from typing import Any
from uuid import UUID, uuid4

import httpx

from faramir.connectors.registry import build_default_registry
from faramir.domain import (
    ConnectorType,
    HealthAlert,
    HttpCacheEntry,
    Mention,
    QuarantinedBatch,
    QuarantineStatus,
    RawDocument,
    RunStatus,
    ScrapeRun,
    SelectorConfig,
    SelectorOrigin,
    SelectorVersionRecord,
    SimHashCandidate,
    SourceCheckpoint,
    SourceConfig,
    VolumeBaseline,
)
from faramir.harness.fixture_runner import GoldenFixtureRunner
from faramir.harness.validator import DataContractValidator
from faramir.infrastructure.config import AppConfig, load_selector_config
from faramir.interfaces.bootstrap import AppContainer, run_single_source
from faramir.interfaces.health import HealthServer, HealthStatus, check_db_health
from faramir.interfaces.scheduler import SourceScheduler
from faramir.pipeline.deduplicator import TwoStageDeduplicator
from faramir.pipeline.normalizer import MentionNormalizer
from faramir.pipeline.orchestrator import PipelineOrchestrator
from faramir.pipeline.tagger import RuleBasedTagger

_NOW = datetime(2026, 12, 13, 12, 0, tzinfo=UTC)


class _StrictCursor:
    def __init__(self, *, fail: bool = False) -> None:
        self._fail = fail

    def __enter__(self) -> _StrictCursor:
        return self

    def __exit__(self, *args: object) -> None:
        return None

    def execute(self, sql: str) -> None:
        if self._fail:
            raise RuntimeError("postgresql://admin:supersecret@db:5432/faramir connection refused")
        assert sql == "SELECT 1"

    def fetchone(self) -> tuple[int]:
        return (1,)


class _StrictConn:
    def __init__(self, *, fail: bool = False) -> None:
        self._fail = fail

    def cursor(self) -> _StrictCursor:
        return _StrictCursor(fail=self._fail)


class _StrictNoKwargsPool:
    def __init__(self, *, fail: bool = False) -> None:
        self._fail = fail
        self.closed = False

    @contextmanager
    def connection(self) -> Iterator[_StrictConn]:
        yield _StrictConn(fail=self._fail)

    def close(self) -> None:
        self.closed = True


class _MutableSelectorRepo:
    def __init__(self) -> None:
        self.active: dict[str, SelectorVersionRecord] = {}

    def get_active(self, source_id: str) -> SelectorVersionRecord | None:
        return self.active.get(source_id)

    def list_history(self, source_id: str, limit: int = 10) -> Sequence[SelectorVersionRecord]:
        rec = self.active.get(source_id)
        return (rec,) if rec is not None else ()

    def seed_from_yaml(
        self,
        record: SelectorVersionRecord,
        *,
        force_activate: bool = False,
    ) -> SelectorVersionRecord:
        if force_activate or record.source_id not in self.active:
            active_rec = record.model_copy(update={"is_active": True})
            self.active[record.source_id] = active_rec
            return active_rec
        return self.active[record.source_id]

    def save_version(
        self,
        record: SelectorVersionRecord,
        *,
        activate: bool = False,
    ) -> SelectorVersionRecord:
        saved = record.model_copy(update={"is_active": activate})
        if activate:
            self.active[record.source_id] = saved
        return saved


def _http_get(url: str) -> tuple[int, dict[str, Any]]:
    try:
        with urllib.request.urlopen(url, timeout=3) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as err:
        return err.code, json.loads(err.read().decode("utf-8"))


def test_check_db_health_success_and_sanitized_failure() -> None:
    ok_status = check_db_health(_StrictNoKwargsPool(fail=False), clock=lambda: _NOW)
    assert ok_status == HealthStatus(healthy=True, db_ok=True, checked_at=_NOW, detail="ok")

    bad_status = check_db_health(_StrictNoKwargsPool(fail=True), clock=lambda: _NOW)
    assert bad_status.healthy is False
    assert bad_status.db_ok is False
    assert bad_status.detail == "database_unavailable"
    assert "supersecret" not in bad_status.detail


def test_health_server_ok_degraded_404_and_zero_resource_warnings() -> None:
    healthy_flag = {"ok": True}

    def _probe() -> HealthStatus:
        if healthy_flag["ok"]:
            return HealthStatus(healthy=True, db_ok=True, checked_at=_NOW)
        return HealthStatus(
            healthy=False,
            db_ok=False,
            checked_at=_NOW,
            detail="database_unavailable",
        )

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always", ResourceWarning)
        with HealthServer("127.0.0.1", 0, _probe) as server:
            host, port = server.server_address
            base = f"http://{host}:{port}"

            code_ok, body_ok = _http_get(f"{base}/health")
            assert code_ok == 200
            assert body_ok == {
                "status": "ok",
                "db": "ok",
                "checked_at": _NOW.isoformat(),
            }

            healthy_flag["ok"] = False
            code_bad, body_bad = _http_get(f"{base}/health")
            assert code_bad == 503
            assert body_bad["status"] == "degraded"
            assert body_bad["db"] == "error"
            assert "supersecret" not in json.dumps(body_bad)

            code_404, body_404 = _http_get(f"{base}/metrics")
            assert code_404 == 404
            assert body_404 == {"status": "not_found"}

    resource_warnings = [w for w in caught if issubclass(w.category, ResourceWarning)]
    assert resource_warnings == []


class _NoopMentionRepo:
    def upsert_batch(self, mentions: Sequence[Mention], run_id: UUID) -> int:
        return len(mentions)

    def find_existing_urls(self, urls: Sequence[str]) -> Mapping[str, tuple[str, str]]:
        return {}

    def find_recent_simhashes(self, since: datetime) -> Sequence[SimHashCandidate]:
        return ()

    def list_mentions(
        self,
        *,
        source_id: str | None = None,
        source_ids: Sequence[str] | None = None,
        presets: Sequence[str] | None = None,
        since: datetime | None = None,
        until: datetime | None = None,
        tag: str | None = None,
        tags: Sequence[str] | None = None,
        search: str | None = None,
        limit: int = 10_000,
        offset: int = 0,
    ) -> Sequence[Mention]:
        return ()

    def list_extra_field_keys(
        self, *, source_ids: Sequence[str] | None = None
    ) -> tuple[str, ...]:
        return ()

    def get_by_key(self, source_id: str, external_id: str) -> Mention | None:
        return None

    def count_by_source(self, source_id: str | None = None) -> Mapping[str, int]:
        return {}


class _NoopRunRepo:
    def create_run(self, run: ScrapeRun) -> ScrapeRun:
        return run

    def finish_run(self, run: ScrapeRun) -> None:
        return None

    def get_volume_baseline(self, source_id: str, window_days: int) -> VolumeBaseline:
        return VolumeBaseline(source_id=source_id, window_days=window_days)

    def get_latest_runs_by_source(self, source_id: str | None = None) -> Mapping[str, ScrapeRun]:
        return {}


class _NoopCheckpointRepo:
    def get(self, source_id: str) -> SourceCheckpoint | None:
        return None

    def save(self, checkpoint: SourceCheckpoint) -> None:
        return None


class _NoopQuarantineRepo:
    def save_batch(self, batch: QuarantinedBatch) -> None:
        return None

    def list_pending(self, source_id: str | None = None) -> Sequence[QuarantinedBatch]:
        return ()

    def list_by_status(
        self,
        status: QuarantineStatus,
        source_id: str | None = None,
        limit: int = 100,
    ) -> Sequence[QuarantinedBatch]:
        return ()

    def mark_resolved(self, batch_id: UUID, status: QuarantineStatus) -> None:
        return None

    def count_pending_by_source(self, source_id: str | None = None) -> Mapping[str, int]:
        return {}


class _NoopHttpCache:
    def get(self, url: str) -> HttpCacheEntry | None:
        return None

    def put(self, entry: HttpCacheEntry) -> None:
        return None


class _NoopFetcher:
    def fetch(self, url: str, *, headers: Mapping[str, str] | None = None) -> RawDocument:
        raise AssertionError(f"Unexpected HTTP fetch: {url}")


class _NoopAlertSink:
    def send(self, alert: HealthAlert) -> None:
        return None


def _make_scheduler_container(
    sources: tuple[SourceConfig, ...],
    *,
    selector_repo: _MutableSelectorRepo | None = None,
    orchestrator: Any = None,
) -> AppContainer:
    cfg = AppConfig(
        database_url="postgresql://user:pass@localhost:5432/faramir",
        schedule_interval_minutes=60,
        health_host="127.0.0.1",
        health_port=8080,
        sources=sources,
    )
    m_repo = _NoopMentionRepo()
    r_repo = _NoopRunRepo()
    c_repo = _NoopCheckpointRepo()
    q_repo = _NoopQuarantineRepo()
    validator = DataContractValidator()
    fixture_runner = GoldenFixtureRunner(validator=validator)
    alert_sink = _NoopAlertSink()
    default_orch = PipelineOrchestrator(
        run_repo=r_repo,
        mention_repo=m_repo,
        checkpoint_repo=c_repo,
        quarantine_repo=q_repo,
        contract_validator=validator,
        normalizer=MentionNormalizer(),
        deduplicator=TwoStageDeduplicator(m_repo),
        tagger=RuleBasedTagger(),
        alert_sink=alert_sink,
    )
    return AppContainer(
        config=cfg,
        pool=_StrictNoKwargsPool(fail=False),
        http_client=httpx.Client(),
        webhook_client=None,
        llm_client=None,
        registry=build_default_registry(),
        mention_repo=m_repo,
        run_repo=r_repo,
        checkpoint_repo=c_repo,
        selector_repo=selector_repo or _MutableSelectorRepo(),
        quarantine_repo=q_repo,
        http_cache=_NoopHttpCache(),
        fetcher=_NoopFetcher(),
        alert_sink=alert_sink,
        validator=validator,
        fixture_runner=fixture_runner,
        orchestrator=orchestrator or default_orch,
    )


def _ok_run(source: SourceConfig) -> ScrapeRun:
    return ScrapeRun(
        run_id=uuid4(),
        source_id=source.source_id,
        connector_type=source.connector_type,
        selector_version="1.0.0+12345678",
        status=RunStatus.SUCCEEDED,
        started_at=_NOW,
        finished_at=_NOW,
    )


def test_scheduler_starts_health_before_run_on_start_checks_stop_and_restores_signals() -> None:
    src_a = SourceConfig(
        source_id="src-alpha",
        connector_type=ConnectorType.STATIC_HTML,
        base_url="https://reviews.example.com/a",
    )
    src_b = SourceConfig(
        source_id="src-beta",
        connector_type=ConnectorType.RSS_ATOM,
        base_url="https://blog.example.com/feed.xml",
    )
    container = _make_scheduler_container((src_a, src_b))
    seen_sources: list[str] = []
    health_code_during_start: list[int] = []
    job_snapshot: list[tuple[str, int]] = []

    orig_sigint = signal.getsignal(signal.SIGINT)
    sigterm = getattr(signal, "SIGTERM", None)
    orig_sigterm = signal.getsignal(sigterm) if sigterm is not None else None

    sched_holder: list[SourceScheduler] = []

    def _runner(_c: AppContainer, source: SourceConfig) -> ScrapeRun:
        seen_sources.append(source.source_id)
        sched = sched_holder[0]
        assert sched.health_address is not None
        host, port = sched.health_address
        code, _ = _http_get(f"http://{host}:{port}/health")
        health_code_during_start.append(code)
        assert sched.scheduler is not None
        for job in sched.scheduler.get_jobs():
            job_snapshot.append((job.id, job.max_instances))
        sched.stop()
        return _ok_run(source)

    scheduler = SourceScheduler(
        container,
        health_host="127.0.0.1",
        health_port=0,
        run_on_start=True,
        source_runner=_runner,
    )
    sched_holder.append(scheduler)
    try:
        scheduler.start()
    finally:
        container.close()

    assert health_code_during_start == [200]
    assert seen_sources == ["src-alpha"]  # stopped before src-beta ran
    assert sorted(job_snapshot) == [("source:src-alpha", 1), ("source:src-beta", 1)]
    assert signal.getsignal(signal.SIGINT) == orig_sigint
    if sigterm is not None:
        assert signal.getsignal(sigterm) == orig_sigterm


def test_scheduler_survives_raising_source_and_stops_cleanly_from_background_thread() -> None:
    src_a = SourceConfig(
        source_id="src-boom",
        connector_type=ConnectorType.STATIC_HTML,
        base_url="https://reviews.example.com/a",
    )
    src_b = SourceConfig(
        source_id="src-ok",
        connector_type=ConnectorType.RSS_ATOM,
        base_url="https://blog.example.com/feed.xml",
    )
    container = _make_scheduler_container((src_a, src_b))
    called: list[str] = []
    second_done = threading.Event()

    def _runner(_c: AppContainer, source: SourceConfig) -> ScrapeRun:
        called.append(source.source_id)
        if source.source_id == "src-boom":
            raise RuntimeError("transient boom")
        second_done.set()
        return _ok_run(source)

    scheduler = SourceScheduler(
        container,
        health_host="127.0.0.1",
        health_port=0,
        run_on_start=True,
        source_runner=_runner,
    )
    thread = threading.Thread(target=scheduler.start, daemon=True)
    thread.start()
    try:
        assert second_done.wait(timeout=5.0)
        assert called == ["src-boom", "src-ok"]
    finally:
        scheduler.stop()
        thread.join(timeout=5.0)
        container.close()

    assert not thread.is_alive()
    assert scheduler.health_address is None


def test_run_single_source_reads_fresh_active_selector_each_tick() -> None:
    src = SourceConfig(
        source_id="src-fresh",
        connector_type=ConnectorType.STATIC_HTML,
        base_url="https://reviews.example.com/directory",
    )
    registry = build_default_registry()
    spec_v1, yaml_v1 = load_selector_config(
        registry.get_default_selector_path(ConnectorType.STATIC_HTML)
    )
    yaml_v2 = yaml_v1.replace('version: "1.0.0"', 'version: "1.1.0"')
    spec_v2 = spec_v1.model_copy(update={"version": "1.1.0"})

    rec_v1 = SelectorVersionRecord.from_spec(
        source_id=src.source_id,
        spec=spec_v1,
        spec_yaml=yaml_v1,
        created_by=SelectorOrigin.GIT_SEED,
        is_active=True,
    )
    rec_v2 = SelectorVersionRecord.from_spec(
        source_id=src.source_id,
        spec=spec_v2,
        spec_yaml=yaml_v2,
        created_by=SelectorOrigin.SELF_HEAL_MEMORY,
        is_active=True,
    )

    selector_repo = _MutableSelectorRepo()
    selector_repo.active[src.source_id] = rec_v1

    recorded_versions: list[str] = []

    class _SpyOrchestrator:
        def run_source(
            self,
            *,
            source: SourceConfig,
            selector_config: SelectorConfig,
            selector_version: str,
            **kwargs: Any,
        ) -> ScrapeRun:
            recorded_versions.append(selector_version)
            assert selector_config.version == selector_version
            return _ok_run(source)

    container = _make_scheduler_container(
        (src,),
        selector_repo=selector_repo,
        orchestrator=_SpyOrchestrator(),
    )
    try:
        run_single_source(container, src)
        selector_repo.save_version(rec_v2, activate=True)
        run_single_source(container, src)
    finally:
        container.close()

    assert recorded_versions == [rec_v1.version, rec_v2.version]
