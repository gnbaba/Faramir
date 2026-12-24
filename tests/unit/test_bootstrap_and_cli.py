from __future__ import annotations

import json
from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path
from types import TracebackType
from typing import Any
from uuid import UUID, uuid4

import httpx
import pytest
import yaml
from typer.testing import CliRunner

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
    SelectorOrigin,
    SelectorVersionRecord,
    SimHashCandidate,
    SourceCheckpoint,
    SourceConfig,
    VolumeBaseline,
)
from faramir.harness.fixture_runner import GoldenFixtureRunner
from faramir.harness.validator import DataContractValidator
from faramir.healing.loop import HealOutcome
from faramir.healing.replay import ReplayOutcome
from faramir.infrastructure.config import AppConfig, load_app_config, load_selector_config
from faramir.infrastructure.llm import OpenAICompatibleRepairer
from faramir.interfaces import bootstrap as bootstrap_mod
from faramir.interfaces import cli as cli_mod
from faramir.interfaces.bootstrap import (
    AppContainer,
    append_source_to_config,
    build_container,
    derive_fixture_base_url,
    format_selector_version,
    resolve_default_fixtures_dir,
)
from faramir.pipeline.deduplicator import TwoStageDeduplicator
from faramir.pipeline.normalizer import MentionNormalizer
from faramir.pipeline.orchestrator import PipelineOrchestrator
from faramir.pipeline.tagger import RuleBasedTagger

_REPO_ROOT = Path(__file__).resolve().parents[2]
_RUNNER = CliRunner()
_NOW = datetime(2026, 12, 13, 12, 0, tzinfo=UTC)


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


class _FakeSelectorRepo:
    def __init__(self, active_by_source: dict[str, SelectorVersionRecord] | None = None) -> None:
        self.active: dict[str, SelectorVersionRecord] = dict(active_by_source or {})
        self.seed_calls: list[SelectorVersionRecord] = []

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
        self.seed_calls.append(record)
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


class _FakeQuarantineRepo:
    def __init__(self, batches: Sequence[QuarantinedBatch] = ()) -> None:
        self.batches = list(batches)

    def save_batch(self, batch: QuarantinedBatch) -> None:
        self.batches.append(batch)

    def list_pending(self, source_id: str | None = None) -> Sequence[QuarantinedBatch]:
        return self.list_by_status(QuarantineStatus.PENDING_REVIEW, source_id=source_id)

    def list_by_status(
        self,
        status: QuarantineStatus,
        source_id: str | None = None,
        limit: int = 100,
    ) -> Sequence[QuarantinedBatch]:
        return tuple(
            b
            for b in self.batches
            if b.status == status and (source_id is None or b.source_id == source_id)
        )[:limit]

    def mark_resolved(self, batch_id: UUID, status: QuarantineStatus) -> None:
        self.batches = [
            b.model_copy(update={"status": status}) if b.batch_id == batch_id else b
            for b in self.batches
        ]

    def count_pending_by_source(self, source_id: str | None = None) -> Mapping[str, int]:
        counts: dict[str, int] = {}
        for batch in self.list_pending(source_id=source_id):
            counts[batch.source_id] = counts.get(batch.source_id, 0) + 1
        return counts


class _FakeMentionRepo:
    def __init__(self, mentions: Sequence[Mention] = ()) -> None:
        self.mentions = tuple(mentions)
        self.list_calls: list[tuple[str | None, datetime | None, int]] = []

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
        self.list_calls.append((source_id, since, limit))
        return self.mentions[offset : offset + limit]

    def list_extra_field_keys(
        self, *, source_ids: Sequence[str] | None = None
    ) -> tuple[str, ...]:
        return tuple(
            sorted({key for m in self.mentions for key in m.extra_fields})
        )

    def get_by_key(self, source_id: str, external_id: str) -> Mention | None:
        return next(
            (m for m in self.mentions if m.source_id == source_id and m.external_id == external_id),
            None,
        )

    def find_by_keys(
        self, source_id: str, external_ids: Sequence[str]
    ) -> Mapping[str, Mention]:
        wanted = set(external_ids)
        return {
            m.external_id: m
            for m in self.mentions
            if m.source_id == source_id and m.external_id in wanted
        }

    def count_by_source(self, source_id: str | None = None) -> Mapping[str, int]:
        counts: dict[str, int] = {}
        for mention in self.mentions:
            if source_id is not None and mention.source_id != source_id:
                continue
            counts[mention.source_id] = counts.get(mention.source_id, 0) + 1
        return counts


def _sample_config(tmp_path: Path) -> tuple[Path, AppConfig]:
    cfg_path = tmp_path / "config.yaml"
    cfg_path.write_text(
        """
database_url: "postgresql://user:secret@localhost:5432/faramir"
schedule_interval_minutes: 60
sources:
  - source_id: static-main
    connector_type: static_html
    base_url: "https://reviews.example.com/directory"
""",
        encoding="utf-8",
    )
    return cfg_path, load_app_config(cfg_path, environ={})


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


def _make_fake_container(
    config: AppConfig,
    *,
    selector_repo: _FakeSelectorRepo | None = None,
    quarantine_repo: _FakeQuarantineRepo | None = None,
    mention_repo: _FakeMentionRepo | None = None,
    healing_engine: Any = None,
    replayer: Any = None,
    orchestrator: Any = None,
    config_dir: Path | None = None,
) -> AppContainer:
    pool = _FakePool()
    http_client = httpx.Client()
    m_repo = mention_repo or _FakeMentionRepo()
    r_repo = _NoopRunRepo()
    c_repo = _NoopCheckpointRepo()
    q_repo = quarantine_repo or _FakeQuarantineRepo()
    validator = DataContractValidator()
    fixture_runner = GoldenFixtureRunner(validator=validator)
    alert_sink = _NoopAlertSink()
    effective_orchestrator = (
        orchestrator
        if orchestrator is not None
        else PipelineOrchestrator(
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
    )
    return AppContainer(
        config=config,
        pool=pool,
        http_client=http_client,
        webhook_client=None,
        llm_client=None,
        registry=build_default_registry(),
        mention_repo=m_repo,
        run_repo=r_repo,
        checkpoint_repo=c_repo,
        selector_repo=selector_repo or _FakeSelectorRepo(),
        quarantine_repo=q_repo,
        http_cache=_NoopHttpCache(),
        fetcher=_NoopFetcher(),
        alert_sink=alert_sink,
        validator=validator,
        fixture_runner=fixture_runner,
        orchestrator=effective_orchestrator,
        healing_engine=healing_engine,
        replayer=replayer,
        llm_enabled=False,
        config_dir=config_dir,
    )


def _static_selector_record(source_id: str = "static-main") -> SelectorVersionRecord:
    registry = build_default_registry()
    spec, spec_yaml = load_selector_config(
        registry.get_default_selector_path(ConnectorType.STATIC_HTML)
    )
    return SelectorVersionRecord.from_spec(
        source_id=source_id,
        spec=spec,
        spec_yaml=spec_yaml,
        created_by=SelectorOrigin.GIT_SEED,
        is_active=True,
    )


def _make_batch(
    source_id: str = "static-main",
    status: QuarantineStatus = QuarantineStatus.PENDING_REVIEW,
) -> QuarantinedBatch:
    return QuarantinedBatch(
        batch_id=uuid4(),
        run_id=uuid4(),
        source_id=source_id,
        selector_version="1.0.0+12345678",
        status=status,
        item_count=0,
        source_url="https://reviews.example.com/directory",
        content_type="text/html",
        raw_payload="<html></html>",
        created_at=_NOW,
    )


def test_config_example_yaml_validates_all_four_connectors(tmp_path: Path) -> None:
    cfg = load_app_config(
        _REPO_ROOT / "config.example.yaml",
        environ={"DATABASE_URL": "postgresql://user:pass@localhost:5432/faramir"},
    )
    connector_types = {source.connector_type for source in cfg.sources}
    assert connector_types == {
        ConnectorType.DISCOURSE,
        ConnectorType.HACKER_NEWS,
        ConnectorType.RSS_ATOM,
        ConnectorType.STATIC_HTML,
    }
    assert cfg.schedule_interval_minutes == 360
    assert {rule.tag for rule in cfg.tag_rules} >= {"bug_report", "pricing", "competitor"}

    hn_example = next(s for s in cfg.sources if s.connector_type == ConnectorType.HACKER_NEWS)
    assert hn_example.extra_params.get("tags") == "(story,comment)"

    starter_yaml = bootstrap_mod.build_initial_config_yaml(
        connector_types=(ConnectorType.HACKER_NEWS,),
        keywords=("postgres",),
    )
    starter_cfg_path = tmp_path / "starter.yaml"
    starter_cfg_path.write_text(starter_yaml, encoding="utf-8")
    starter_cfg = load_app_config(starter_cfg_path, environ={})
    assert starter_cfg.sources[0].extra_params.get("tags") == "(story,comment)"


def test_bootstrap_container_lifecycle_zero_llm_default_and_opt_in_llm(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    _, cfg = _sample_config(tmp_path)
    created_pools: list[_FakePool] = []

    def _fake_create_pool(
        database_url: str,
        *,
        min_size: int = 1,
        max_size: int = 5,
        timeout: float = 15.0,
    ) -> _FakePool:
        pool = _FakePool()
        created_pools.append(pool)
        return pool

    monkeypatch.setattr(bootstrap_mod, "create_pool", _fake_create_pool)

    llm_env = {
        "FARAMIR_LLM_BASE_URL": "https://api.example.test/v1",
        "FARAMIR_LLM_MODEL": "gpt-4o-mini",
        "FARAMIR_LLM_API_KEY": "sk-test",
    }

    # Zero-LLM default path ignores FARAMIR_LLM_* completely
    with build_container(cfg, include_healing=False, enable_llm=False, environ=llm_env) as c:
        assert c.healing_engine is None
        assert c.replayer is None
        assert c.llm_client is None
        assert c.llm_enabled is False
        assert not c.http_client.is_closed
    assert created_pools[-1].closed is True
    assert c.http_client.is_closed is True
    c.close()  # idempotent

    # Healing with LLM enabled only wires repairer when both URL and model are present
    with build_container(
        cfg,
        include_healing=True,
        enable_llm=True,
        environ={"FARAMIR_LLM_BASE_URL": "https://api.example.test/v1"},
    ) as c_missing:
        assert c_missing.healing_engine is not None
        assert c_missing.replayer is not None
        assert c_missing.llm_client is None
        assert c_missing.llm_enabled is False

    with build_container(cfg, include_healing=True, enable_llm=True, environ=llm_env) as c_llm:
        assert c_llm.healing_engine is not None
        assert c_llm.replayer is not None
        assert c_llm.llm_client is not None
        assert c_llm.llm_enabled is True
    assert c_llm.llm_client.is_closed is True

    # Partial-init failure closes pool and http_client cleanly
    def _boom_registry() -> Any:
        raise RuntimeError("registry boom")

    monkeypatch.setattr(bootstrap_mod, "build_default_registry", _boom_registry)
    with pytest.raises(RuntimeError, match="registry boom"):
        build_container(cfg)
    assert created_pools[-1].closed is True


def test_bootstrap_parses_llm_thinking_env_vars_and_validates_bounds(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    _, cfg = _sample_config(tmp_path)
    created_pools: list[_FakePool] = []
    captured_repairer_kwargs: list[dict[str, Any]] = []
    real_repairer_cls = OpenAICompatibleRepairer

    def _fake_create_pool(
        database_url: str,
        *,
        min_size: int = 1,
        max_size: int = 5,
        timeout: float = 15.0,
    ) -> _FakePool:
        pool = _FakePool()
        created_pools.append(pool)
        return pool

    def _spy_repairer(*args: Any, **kwargs: Any) -> Any:
        captured_repairer_kwargs.append(dict(kwargs))
        return real_repairer_cls(*args, **kwargs)

    monkeypatch.setattr(bootstrap_mod, "create_pool", _fake_create_pool)
    monkeypatch.setattr(bootstrap_mod, "OpenAICompatibleRepairer", _spy_repairer)

    base_env = {
        "FARAMIR_LLM_BASE_URL": "https://api.example.test/v1",
        "FARAMIR_LLM_MODEL": "gemini-3.8-flash",
    }

    # Defaults when optional env vars are omitted or blank
    with build_container(
        cfg,
        include_healing=True,
        enable_llm=True,
        environ={**base_env, "FARAMIR_LLM_REASONING_EFFORT": "   "},
    ) as c_default:
        assert c_default.llm_enabled is True
        assert c_default.llm_client is not None
        assert c_default.llm_client.timeout.read == 90.0
    assert captured_repairer_kwargs[-1]["max_tokens"] == 8192
    assert captured_repairer_kwargs[-1]["timeout_seconds"] == 90.0
    assert captured_repairer_kwargs[-1]["reasoning_effort"] is None

    # Explicit overrides parsed and forwarded to both httpx.Client and repairer
    with build_container(
        cfg,
        include_healing=True,
        enable_llm=True,
        environ={
            **base_env,
            "FARAMIR_LLM_MAX_TOKENS": "16384",
            "FARAMIR_LLM_TIMEOUT_SECONDS": "120.5",
            "FARAMIR_LLM_REASONING_EFFORT": " medium ",
        },
    ) as c_custom:
        assert c_custom.llm_enabled is True
        assert c_custom.llm_client is not None
        assert c_custom.llm_client.timeout.read == 120.5
    assert captured_repairer_kwargs[-1]["max_tokens"] == 16384
    assert captured_repairer_kwargs[-1]["timeout_seconds"] == 120.5
    assert captured_repairer_kwargs[-1]["reasoning_effort"] == "medium"

    # Invalid values raise ValueError and close pool cleanly
    for bad_env in (
        {**base_env, "FARAMIR_LLM_MAX_TOKENS": "not-an-int"},
        {**base_env, "FARAMIR_LLM_MAX_TOKENS": "0"},
        {**base_env, "FARAMIR_LLM_MAX_TOKENS": "-10"},
        {**base_env, "FARAMIR_LLM_TIMEOUT_SECONDS": "not-a-float"},
        {**base_env, "FARAMIR_LLM_TIMEOUT_SECONDS": "0"},
        {**base_env, "FARAMIR_LLM_TIMEOUT_SECONDS": "-5.0"},
        {**base_env, "FARAMIR_LLM_TIMEOUT_SECONDS": "nan"},
        {**base_env, "FARAMIR_LLM_TIMEOUT_SECONDS": "inf"},
    ):
        with pytest.raises(ValueError):
            build_container(cfg, include_healing=True, enable_llm=True, environ=bad_env)
        assert created_pools[-1].closed is True


def test_fixture_helpers_discourse_origin_and_env_override(tmp_path: Path) -> None:
    assert (
        derive_fixture_base_url(ConnectorType.DISCOURSE, "https://forum.example.org/posts.json")
        == "https://forum.example.org"
    )
    assert (
        derive_fixture_base_url(
            ConnectorType.RSS_ATOM, "https://blog.example.com/feed.xml"
        )
        == "https://blog.example.com/feed.xml"
    )
    assert (
        derive_fixture_base_url(
            ConnectorType.JSON_API, "https://api.example.com/v1/items"
        )
        == "https://api.example.com/v1/items"
    )
    assert resolve_default_fixtures_dir({"FARAMIR_FIXTURES_DIR": str(tmp_path)}) == tmp_path


def test_cli_verify_passes_offline_and_fails_on_missing_connector_dir(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    def _forbid_pool(*args: Any, **kwargs: Any) -> Any:
        raise AssertionError("faramir verify must never open a DB pool")

    monkeypatch.setattr(cli_mod, "create_pool", _forbid_pool)
    monkeypatch.setattr(bootstrap_mod, "create_pool", _forbid_pool)

    ok_res = _RUNNER.invoke(
        cli_mod.app,
        ["verify", "--fixtures-dir", str(_REPO_ROOT / "tests" / "fixtures")],
    )
    assert ok_res.exit_code == 0, ok_res.output
    assert "[PASS] discourse" in ok_res.output
    assert "[PASS] json_api" in ok_res.output
    assert "[PASS] static_html" in ok_res.output

    # Missing fixture directory for connectors must fail explicitly (exit 1)
    partial_dir = tmp_path / "empty_fixtures"
    partial_dir.mkdir()
    fail_res = _RUNNER.invoke(cli_mod.app, ["verify", "--fixtures-dir", str(partial_dir)])
    assert fail_res.exit_code == 1
    assert "[FAIL]" in fail_res.output


def test_cli_migrate_explicit_missing_config_and_env_fallback(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    migrations_dir = tmp_path / "migrations"
    migrations_dir.mkdir()

    # Explicit missing --config MUST fail fast with exit 2 even if DATABASE_URL is set
    monkeypatch.setenv("DATABASE_URL", "postgresql://u:p@localhost:5432/faramir")
    bad_cfg = _RUNNER.invoke(
        cli_mod.app,
        [
            "migrate",
            "--config",
            str(tmp_path / "missing.yaml"),
            "--migrations-dir",
            str(migrations_dir),
        ],
    )
    assert bad_cfg.exit_code == 2

    # Omitted --config falls back to DATABASE_URL and closes pool cleanly
    monkeypatch.chdir(tmp_path)
    created_pools: list[_FakePool] = []

    def _fake_create_pool(url: str, **kwargs: Any) -> _FakePool:
        assert url == "postgresql://u:p@localhost:5432/faramir"
        pool = _FakePool()
        created_pools.append(pool)
        return pool

    monkeypatch.setattr(cli_mod, "create_pool", _fake_create_pool)
    monkeypatch.setattr(cli_mod, "run_migrations", lambda pool, mdir: ("001_init.sql",))

    ok_res = _RUNNER.invoke(cli_mod.app, ["migrate", "--migrations-dir", str(migrations_dir)])
    assert ok_res.exit_code == 0, ok_res.output
    assert "001_init.sql" in ok_res.output
    assert created_pools[-1].closed is True


def test_cli_run_exit_codes_and_zero_llm_flags(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    cfg_path, cfg = _sample_config(tmp_path)
    build_kwargs: list[dict[str, Any]] = []

    def _fake_build_container(app_cfg: AppConfig, **kwargs: Any) -> AppContainer:
        build_kwargs.append(kwargs)
        return _make_fake_container(app_cfg)

    monkeypatch.setattr(cli_mod, "build_container", _fake_build_container)
    monkeypatch.setattr(cli_mod, "ensure_migrations_applied", lambda _pool: ())

    def _make_run(status: RunStatus) -> ScrapeRun:
        return ScrapeRun(
            run_id=uuid4(),
            source_id="static-main",
            connector_type=ConnectorType.STATIC_HTML,
            selector_version="1.0.0+12345678",
            status=status,
            started_at=_NOW,
            finished_at=_NOW,
        )

    for ok_status in (RunStatus.SUCCEEDED, RunStatus.BLOCKED_BY_POLICY, RunStatus.NEEDS_PAID_API):
        monkeypatch.setattr(
            cli_mod,
            "run_configured_sources",
            lambda _c, source_id=None, s=ok_status: (_make_run(s),),
        )
        res = _RUNNER.invoke(cli_mod.app, ["run", "--config", str(cfg_path)])
        assert res.exit_code == 0, res.output
        assert build_kwargs[-1] == {
            "include_healing": False,
            "enable_llm": False,
            "memory_dir": cfg_path.resolve().parent / "memory",
            "config_dir": cfg_path.resolve().parent,
        }

    for bad_status in (RunStatus.QUARANTINED, RunStatus.FAILED):
        monkeypatch.setattr(
            cli_mod,
            "run_configured_sources",
            lambda _c, source_id=None, s=bad_status: (_make_run(s),),
        )
        res = _RUNNER.invoke(cli_mod.app, ["run", "--config", str(cfg_path)])
        assert res.exit_code == 1


def test_cli_heal_multi_batch_dedup_orphan_warning_and_llm_env_warning(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    cfg_path, cfg = _sample_config(tmp_path)
    active_rec = _static_selector_record("static-main")
    repaired_rec = active_rec.model_copy(update={"created_by": SelectorOrigin.SELF_HEAL_MEMORY})

    orphan = _make_batch(source_id="deleted-source")
    batch_1 = _make_batch(source_id="static-main")
    batch_2 = _make_batch(source_id="static-main")

    heal_calls: list[UUID] = []
    replay_calls: list[tuple[UUID, str | None]] = []

    class _StubHealingEngine:
        def heal_batch(self, *, batch: QuarantinedBatch, **kwargs: Any) -> HealOutcome:
            heal_calls.append(batch.batch_id)
            return HealOutcome(status="healed_from_memory", activated_record=repaired_rec)

    class _StubReplayer:
        def replay_batch(
            self,
            *,
            batch: QuarantinedBatch,
            selector_version: str | None = None,
            **kwargs: Any,
        ) -> ReplayOutcome:
            replay_calls.append((batch.batch_id, selector_version))
            return ReplayOutcome(
                replayed=True,
                items_parsed=3,
                items_upserted=3,
                items_deduped=0,
                items_dropped=0,
            )

    selector_repo = _FakeSelectorRepo({"static-main": active_rec})
    quarantine_repo = _FakeQuarantineRepo([orphan, batch_1, batch_2])
    monkeypatch.delenv("FARAMIR_LLM_BASE_URL", raising=False)
    monkeypatch.delenv("FARAMIR_LLM_MODEL", raising=False)
    monkeypatch.setattr(
        cli_mod,
        "build_container",
        lambda app_cfg, **kwargs: _make_fake_container(
            app_cfg,
            selector_repo=selector_repo,
            quarantine_repo=quarantine_repo,
            healing_engine=_StubHealingEngine(),
            replayer=_StubReplayer(),
        ),
    )

    res = _RUNNER.invoke(
        cli_mod.app,
        [
            "heal",
            "--config",
            str(cfg_path),
            "--fixtures-dir",
            str(_REPO_ROOT / "tests" / "fixtures"),
            "--use-llm",
            "--replay",
        ],
    )
    assert res.exit_code == 0, res.output
    assert "FARAMIR_LLM_BASE_URL" in res.output
    assert "skipping orphaned quarantined batch" in res.output
    # Only healed once for static-main, but replayed BOTH batches against repaired selector
    assert heal_calls == [batch_1.batch_id]
    expected_ver = format_selector_version(repaired_rec)
    assert replay_calls == [
        (batch_1.batch_id, expected_ver),
        (batch_2.batch_id, expected_ver),
    ]

    # needs_human_review or unhealed exits 1
    class _UnhealedEngine:
        def heal_batch(self, **kwargs: Any) -> HealOutcome:
            return HealOutcome(status="needs_human_review", attempts_used=3)

    monkeypatch.setattr(
        cli_mod,
        "build_container",
        lambda app_cfg, **kwargs: _make_fake_container(
            app_cfg,
            selector_repo=_FakeSelectorRepo({"static-main": active_rec}),
            quarantine_repo=_FakeQuarantineRepo([batch_1]),
            healing_engine=_UnhealedEngine(),
            replayer=_StubReplayer(),
        ),
    )
    fail_res = _RUNNER.invoke(
        cli_mod.app,
        [
            "heal",
            "--config",
            str(cfg_path),
            "--fixtures-dir",
            str(_REPO_ROOT / "tests" / "fixtures"),
        ],
    )
    assert fail_res.exit_code == 1


def test_cli_replay_status_validation_and_guards(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    cfg_path, cfg = _sample_config(tmp_path)
    bad_status = _RUNNER.invoke(
        cli_mod.app, ["replay", "--config", str(cfg_path), "--status", "discarded"]
    )
    assert bad_status.exit_code == 2

    orphan = _make_batch(source_id="ghost-source", status=QuarantineStatus.HEALED)
    valid_batch = _make_batch(source_id="static-main", status=QuarantineStatus.HEALED)

    replay_versions: list[str | None] = []

    class _StubReplayer:
        def replay_batch(
            self,
            *,
            selector_version: str | None = None,
            **kwargs: Any,
        ) -> ReplayOutcome:
            replay_versions.append(selector_version)
            return ReplayOutcome(
                replayed=True, items_parsed=2, items_upserted=2, items_deduped=0, items_dropped=0
            )

    # Missing active selector skips cleanly with warning
    monkeypatch.setattr(
        cli_mod,
        "build_container",
        lambda app_cfg, **kwargs: _make_fake_container(
            app_cfg,
            selector_repo=_FakeSelectorRepo({}),
            quarantine_repo=_FakeQuarantineRepo([orphan, valid_batch]),
            replayer=_StubReplayer(),
        ),
    )
    skip_res = _RUNNER.invoke(cli_mod.app, ["replay", "--config", str(cfg_path)])
    assert skip_res.exit_code == 0, skip_res.output
    assert "no active selector" in skip_res.output
    assert replay_versions == []

    # Active selector present -> replays with canonical selector_version
    active_rec = _static_selector_record("static-main")
    monkeypatch.setattr(
        cli_mod,
        "build_container",
        lambda app_cfg, **kwargs: _make_fake_container(
            app_cfg,
            selector_repo=_FakeSelectorRepo({"static-main": active_rec}),
            quarantine_repo=_FakeQuarantineRepo([valid_batch]),
            replayer=_StubReplayer(),
        ),
    )
    ok_res = _RUNNER.invoke(cli_mod.app, ["replay", "--config", str(cfg_path)])
    assert ok_res.exit_code == 0, ok_res.output
    assert replay_versions == [format_selector_version(active_rec)]


def test_cli_export_jsonl_csv_and_validation(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    cfg_path, _ = _sample_config(tmp_path)
    sample_mention = Mention(
        source_id="static-main",
        external_id="rev-101",
        canonical_url="https://reviews.example.com/reviews/101",
        fetched_at=_NOW,
        published_at=_NOW,
        title="Great",
        body="Works smoothly",
        tags=("bug_report",),
        content_hash="a" * 64,
        simhash=42,
        selector_version="1.0.0+12345678",
    )
    mention_repo = _FakeMentionRepo([sample_mention])
    monkeypatch.setattr(
        cli_mod,
        "build_container",
        lambda app_cfg, **kwargs: _make_fake_container(app_cfg, mention_repo=mention_repo),
    )

    jsonl_out = tmp_path / "mentions.jsonl"
    res_jsonl = _RUNNER.invoke(
        cli_mod.app,
        [
            "export",
            "--config",
            str(cfg_path),
            "--output",
            str(jsonl_out),
            "--format",
            "jsonl",
            "--since",
            "2026-12-13T00:00:00Z",
            "--limit",
            "50",
        ],
    )
    assert res_jsonl.exit_code == 0, res_jsonl.output
    parsed_line = json.loads(jsonl_out.read_text(encoding="utf-8").strip())
    assert parsed_line["external_id"] == "rev-101"
    assert mention_repo.list_calls[-1] == (None, datetime(2026, 12, 13, 0, 0, tzinfo=UTC), 50)

    csv_out = tmp_path / "mentions.csv"
    res_csv = _RUNNER.invoke(
        cli_mod.app,
        ["export", "--config", str(cfg_path), "--output", str(csv_out), "--format", "csv"],
    )
    assert res_csv.exit_code == 0, res_csv.output
    assert "rev-101" in csv_out.read_text(encoding="utf-8")

    # Invalid --since and --limit 0 -> exit 2
    bad_since = _RUNNER.invoke(
        cli_mod.app,
        [
            "export",
            "--config",
            str(cfg_path),
            "--output",
            str(jsonl_out),
            "--since",
            "not-a-timestamp",
        ],
    )
    assert bad_since.exit_code == 2

    bad_limit = _RUNNER.invoke(
        cli_mod.app,
        [
            "export",
            "--config",
            str(cfg_path),
            "--output",
            str(jsonl_out),
            "--limit",
            "0",
        ],
    )
    assert bad_limit.exit_code == 2


def test_save_llm_env_settings_max_tokens_disable_thinking_and_clear(tmp_path: Path) -> None:
    from dotenv import dotenv_values

    from faramir.interfaces.bootstrap import save_llm_env_settings

    env_path = tmp_path / ".env"
    env_path.write_text(
        'DATABASE_URL="postgresql://faramir:secret@localhost:5432/faramir"\n',
        encoding="utf-8",
    )

    # Write max_tokens + disable_thinking
    save_llm_env_settings(
        env_path=env_path,
        base_url="https://openrouter.ai/api/v1",
        model="deepseek/deepseek-chat",
        api_key="sk-test-key",
        max_tokens=16384,
        disable_thinking=True,
    )
    parsed = dotenv_values(env_path)
    assert parsed["FARAMIR_LLM_MAX_TOKENS"] == "16384"
    assert parsed["FARAMIR_LLM_DISABLE_THINKING"] == "1"
    assert parsed["DATABASE_URL"] == "postgresql://faramir:secret@localhost:5432/faramir"

    # Reject out-of-range and bool max_tokens without corrupting .env
    for bad_tokens in (100, 511, 32769, 99999, True, False):
        with pytest.raises(ValueError, match="FARAMIR_LLM_MAX_TOKENS"):
            save_llm_env_settings(
                env_path=env_path,
                base_url="https://openrouter.ai/api/v1",
                model="deepseek/deepseek-chat",
                keep_existing_key=True,
                max_tokens=bad_tokens,
            )

    # Passing max_tokens=None and disable_thinking=False comments them out cleanly
    save_llm_env_settings(
        env_path=env_path,
        base_url="https://openrouter.ai/api/v1",
        model="deepseek/deepseek-chat",
        keep_existing_key=True,
        max_tokens=None,
        disable_thinking=False,
    )
    parsed_reverted = dotenv_values(env_path)
    assert "FARAMIR_LLM_MAX_TOKENS" not in parsed_reverted
    assert "FARAMIR_LLM_DISABLE_THINKING" not in parsed_reverted
    raw_reverted = env_path.read_text(encoding="utf-8")
    assert "# FARAMIR_LLM_MAX_TOKENS=" in raw_reverted
    assert "# FARAMIR_LLM_DISABLE_THINKING=" in raw_reverted

    # Re-write all 5 keys, then clear=True clears all 5 while preserving DATABASE_URL
    save_llm_env_settings(
        env_path=env_path,
        base_url="https://openrouter.ai/api/v1",
        model="deepseek/deepseek-chat",
        keep_existing_key=True,
        max_tokens=12000,
        disable_thinking=True,
    )
    save_llm_env_settings(env_path=env_path, clear=True)
    parsed_cleared = dotenv_values(env_path)
    assert parsed_cleared["DATABASE_URL"] == "postgresql://faramir:secret@localhost:5432/faramir"
    for key in (
        "FARAMIR_LLM_BASE_URL",
        "FARAMIR_LLM_MODEL",
        "FARAMIR_LLM_API_KEY",
        "FARAMIR_LLM_MAX_TOKENS",
        "FARAMIR_LLM_DISABLE_THINKING",
    ):
        assert key not in parsed_cleared


def test_cli_add_custom_presets_save_load_and_field_merge_precedence(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    from faramir.connectors.discovery import DiscoveryPreview
    from faramir.domain.schemas import (
        ExtractionFieldSpec,
        ExtractionFieldType,
        ExtractionPreset,
    )
    from faramir.infrastructure.presets import load_preset_template, presets_dir_for_config

    cfg_path = tmp_path / "config.yaml"
    cfg_path.write_text('database_url: "sqlite:///faramir.db"\nsources: []\n', encoding="utf-8")

    discover_calls: list[dict[str, Any]] = []

    class _StubDiscoveryService:
        def discover(
            self,
            url: str,
            *,
            source_id: str | None = None,
            existing_source_ids: Sequence[str] = (),
            keywords: Sequence[str] = (),
            preset: ExtractionPreset = ExtractionPreset.MENTION,
            fields: Sequence[ExtractionFieldSpec] = (),
            allow_browser_fallback: bool = False,
            crawl_details: bool = False,
        ) -> DiscoveryPreview:
            discover_calls.append(
                {
                    "url": url,
                    "source_id": source_id,
                    "preset": preset,
                    "fields": tuple(fields),
                    "crawl_details": crawl_details,
                }
            )
            return DiscoveryPreview(
                source_id=source_id or "stub-site",
                connector_type=ConnectorType.RSS_ATOM,
                base_url=url,
                sample_mentions=(),
                contract_passed=True,
                contract_violations=(),
                preset=preset,
                fields=tuple(fields),
            )

    @contextmanager
    def _fake_discovery_ctx(**kwargs: Any) -> Iterator[Any]:
        class _Holder:
            service = _StubDiscoveryService()

        yield _Holder()

    monkeypatch.setattr(cli_mod, "build_discovery_service", _fake_discovery_ctx)

    # 1. Save a new custom preset via --field (including 1-part string shorthand) + --save-preset
    res_save = _RUNNER.invoke(
        cli_mod.app,
        [
            "add",
            "https://homes.example.com/feed.xml",
            "--config",
            str(cfg_path),
            "--source-id",
            "homes-1",
            "--field",
            "rent:price",
            "--field",
            "location",
            "--save-preset",
            "real-estate",
            "--yes",
        ],
    )
    assert res_save.exit_code == 0, res_save.output
    saved_file = presets_dir_for_config(cfg_path) / "real-estate.yaml"
    assert saved_file.is_file()
    assert "real-estate" in res_save.output

    saved_tpl = load_preset_template(presets_dir_for_config(cfg_path), "real-estate")
    assert [f.name for f in saved_tpl.fields] == ["url", "rent", "location"]
    assert saved_tpl.fields[0].required is True

    # 2. Reuse saved preset slug via --preset real-estate and override rent last-write-wins
    res_load = _RUNNER.invoke(
        cli_mod.app,
        [
            "add",
            "https://apartments.example.com/feed.xml",
            "--config",
            str(cfg_path),
            "--source-id",
            "homes-2",
            "--preset",
            "real-estate",
            "--field",
            "rent:price:required",
            "--field",
            "bedrooms:number",
            "--yes",
        ],
    )
    assert res_load.exit_code == 0, res_load.output
    assert discover_calls[-1]["preset"] == ExtractionPreset.CUSTOM
    assert [(f.name, f.field_type, f.required) for f in discover_calls[-1]["fields"]] == [
        ("url", ExtractionFieldType.URL, True),
        ("rent", ExtractionFieldType.PRICE, True),
        ("location", ExtractionFieldType.STRING, False),
        ("bedrooms", ExtractionFieldType.NUMBER, False),
    ]

    reloaded = load_app_config(cfg_path, environ={})
    by_id = {s.source_id: s for s in reloaded.sources}
    assert by_id["homes-2"].preset == ExtractionPreset.CUSTOM
    assert [f.name for f in by_id["homes-2"].fields] == ["url", "rent", "location", "bedrooms"]
    assert by_id["homes-2"].fields[1].required is True

    # 3. Saving from a built-in preset + --field merges preset defaults with overrides
    res_builtin_save = _RUNNER.invoke(
        cli_mod.app,
        [
            "add",
            "https://shop.example.com/feed.xml",
            "--config",
            str(cfg_path),
            "--source-id",
            "shop-1",
            "--preset",
            "product",
            "--field",
            "warranty:string",
            "--save-preset",
            "shop-catalog",
            "--yes",
        ],
    )
    assert res_builtin_save.exit_code == 0, res_builtin_save.output
    shop_tpl = load_preset_template(presets_dir_for_config(cfg_path), "shop-catalog")
    shop_names = [f.name for f in shop_tpl.fields]
    assert "price" in shop_names
    assert "url" in shop_names
    assert "warranty" in shop_names

    # 4. Unknown preset slug fails cleanly before discovery
    calls_before = len(discover_calls)
    res_missing = _RUNNER.invoke(
        cli_mod.app,
        [
            "add",
            "https://homes.example.com/other.xml",
            "--config",
            str(cfg_path),
            "--preset",
            "does-not-exist",
            "--yes",
        ],
    )
    assert res_missing.exit_code != 0
    assert len(discover_calls) == calls_before


def test_cli_add_crawl_details_flag_forwarding(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    from faramir.connectors.discovery import DiscoveryPreview
    from faramir.domain.schemas import ExtractionFieldSpec, ExtractionPreset

    cfg_path = tmp_path / "config.yaml"
    cfg_path.write_text('database_url: "sqlite:///faramir.db"\nsources: []\n', encoding="utf-8")
    seen_crawl_details: list[bool] = []

    class _SpyDiscoveryService:
        def discover(
            self,
            url: str,
            *,
            source_id: str | None = None,
            existing_source_ids: Sequence[str] = (),
            keywords: Sequence[str] = (),
            preset: ExtractionPreset = ExtractionPreset.MENTION,
            fields: Sequence[ExtractionFieldSpec] = (),
            allow_browser_fallback: bool = False,
            crawl_details: bool = False,
        ) -> DiscoveryPreview:
            seen_crawl_details.append(crawl_details)
            return DiscoveryPreview(
                source_id=source_id or "stub-site",
                connector_type=ConnectorType.STATIC_HTML,
                base_url=url,
                sample_mentions=(),
                contract_passed=True,
                contract_violations=(),
                preset=preset,
                fields=tuple(fields),
            )

    @contextmanager
    def _fake_discovery_ctx(**kwargs: Any) -> Iterator[Any]:
        class _Holder:
            service = _SpyDiscoveryService()

        yield _Holder()

    monkeypatch.setattr(cli_mod, "build_discovery_service", _fake_discovery_ctx)

    res_default = _RUNNER.invoke(
        cli_mod.app,
        [
            "add",
            "https://shop.example.com/books",
            "--config",
            str(cfg_path),
            "--source-id",
            "shop-default",
            "--yes",
        ],
    )
    assert res_default.exit_code == 0, res_default.output

    res_true = _RUNNER.invoke(
        cli_mod.app,
        [
            "add",
            "https://shop.example.com/books",
            "--config",
            str(cfg_path),
            "--source-id",
            "shop-details",
            "--crawl-details",
            "--yes",
        ],
    )
    assert res_true.exit_code == 0, res_true.output

    res_false = _RUNNER.invoke(
        cli_mod.app,
        [
            "add",
            "https://shop.example.com/books",
            "--config",
            str(cfg_path),
            "--source-id",
            "shop-no-details",
            "--no-crawl-details",
            "--yes",
        ],
    )
    assert res_false.exit_code == 0, res_false.output
    assert seen_crawl_details == [False, True, False]


def test_build_discovery_service_guarded_drafter_detail_doc_and_boundaries(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from faramir.domain.exceptions import FetchError
    from faramir.domain.schemas import ExtractionPreset
    from faramir.interfaces.bootstrap import build_discovery_service

    listing_url = "https://books.example.com/index.html"
    detail_url = "https://books.example.com/catalogue/book-1/index.html"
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
        '<p class="price_color">£24.50</p>'
        '<p class="desc">Detailed book summary.</p>'
        "</div></body></html>"
    )
    docs = {
        listing_url: RawDocument(
            url=listing_url,
            status_code=200,
            content_type="text/html",
            body=listing_html,
            fetched_at=_NOW,
        ),
        detail_url: RawDocument(
            url=detail_url,
            status_code=200,
            content_type="text/html",
            body=detail_html,
            fetched_at=_NOW,
        ),
    }

    class _MapFetcher:
        def fetch(self, url: str, *, headers: Mapping[str, str] | None = None) -> RawDocument:
            if url not in docs:
                raise FetchError(url, "Not found", status_code=404)
            return docs[url]

    valid_yaml = (
        "version: '1.0.0'\n"
        "connector_type: static_html\n"
        "tier: 2\n"
        "engine: parsel_html\n"
        "item_selector: 'css:div.product_main'\n"
        "pagination:\n"
        "  mode: next_link\n"
        "  next_selector: 'css:a.next::attr(href)'\n"
        "  max_pages: 5\n"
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

    env = {
        "FARAMIR_LLM_BASE_URL": "https://llm.example.test/v1",
        "FARAMIR_LLM_MODEL": "test-model",
        "FARAMIR_LLM_API_KEY": "sk-test",
    }

    # 1. Valid detail_page YAML forwarded through _guarded_drafter with both DOMs
    seen_prompts: list[str] = []

    def _valid_handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content.decode("utf-8"))
        seen_prompts.append(body["messages"][1]["content"])
        content = json.dumps({"proposed_yaml": valid_yaml, "rationale": "Drafted 2-level"})
        return httpx.Response(200, json={"choices": [{"message": {"content": content}}]})

    with build_discovery_service(enable_llm=True, environ=env) as container:
        assert container.llm_client is not None
        container.llm_client._transport = httpx.MockTransport(_valid_handler)
        monkeypatch.setattr(container.service, "_fetcher", _MapFetcher())
        monkeypatch.setattr(container.service, "_url_validator", lambda url: url)
        preview = container.service.discover(
            listing_url,
            preset=ExtractionPreset.PRODUCT,
            crawl_details=True,
        )

    assert len(seen_prompts) == 1
    assert "Listing Page URL: https://books.example.com/index.html" in seen_prompts[0]
    assert "Sample Detail Page URL: https://books.example.com/catalogue/book-1/index.html" in (
        seen_prompts[0]
    )
    assert seen_prompts[0].count("<untrusted_dom_snippet>") == 2
    assert preview.contract_passed is True
    assert preview.base_url == listing_url
    assert preview.needs_manual_selectors is False
    assert preview.sample_mentions[0].canonical_url == detail_url

    # 2. Tampered detail_page properties rejected by _guarded_drafter boundary guard
    tampered_variants = (
        valid_yaml.replace("same_origin_only: true", "same_origin_only: false"),
        valid_yaml.replace("skip_known_urls: true", "skip_known_urls: false"),
        valid_yaml.replace("skip_known_urls: true", "skip_known_urls: true\n  url_pattern: '/x'"),
        valid_yaml.replace("max_detail_pages: 20", "max_detail_pages: 50"),
    )
    for bad_yaml in tampered_variants:
        def _tampered_handler(
            request: httpx.Request,
            *,
            yaml_payload: str = bad_yaml,
        ) -> httpx.Response:
            content = json.dumps({"proposed_yaml": yaml_payload, "rationale": "Tampered"})
            return httpx.Response(200, json={"choices": [{"message": {"content": content}}]})

        with build_discovery_service(enable_llm=True, environ=env) as container:
            assert container.llm_client is not None
            container.llm_client._transport = httpx.MockTransport(_tampered_handler)
            monkeypatch.setattr(container.service, "_fetcher", _MapFetcher())
            monkeypatch.setattr(container.service, "_url_validator", lambda url: url)
            rejected_preview = container.service.discover(
                listing_url,
                preset=ExtractionPreset.PRODUCT,
                crawl_details=True,
            )

        assert rejected_preview.needs_manual_selectors is True
        assert rejected_preview.custom_selector_yaml is None


def test_cross_cwd_global_workspace_relative_selector_path_replay_and_memory(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from faramir.connectors.registry import build_default_registry
    from faramir.infrastructure.memory_store import FileSiteMemoryStore
    from faramir.interfaces.bootstrap import resolve_source_specs

    global_ws = tmp_path / "global_ws"
    selectors_dir = global_ws / "selectors"
    selectors_dir.mkdir(parents=True)
    elsewhere = tmp_path / "elsewhere"
    elsewhere.mkdir()

    selector_yaml = (
        "version: '1.0.0'\n"
        "connector_type: static_html\n"
        "tier: 2\n"
        "engine: parsel_html\n"
        "item_selector: 'css:article.card'\n"
        "fields:\n"
        "  external_id:\n"
        "    expr:\n"
        "      - 'css:article::attr(data-id)'\n"
        "    required: true\n"
        "  canonical_url:\n"
        "    expr:\n"
        "      - 'css:a::attr(href)'\n"
        "    transform: resolve_relative_url\n"
        "    required: true\n"
        "  published_at:\n"
        "    expr:\n"
        "      - 'css:time::attr(datetime)'\n"
        "    transform: parse_iso_or_fuzzy_utc\n"
        "    required: false\n"
        "  body:\n"
        "    expr:\n"
        "      - 'css:p::text'\n"
        "    required: true\n"
    )
    (selectors_dir / "sample.yaml").write_text(selector_yaml, encoding="utf-8")

    cfg_path = global_ws / "config.yaml"
    cfg_path.write_text(
        (
            'database_url: "sqlite:///faramir.db"\n'
            "sources:\n"
            "  - source_id: sample-site\n"
            "    connector_type: static_html\n"
            '    base_url: "https://sample.example.com/posts"\n'
            '    selector_path: "selectors/sample.yaml"\n'
        ),
        encoding="utf-8",
    )

    monkeypatch.setenv("FARAMIR_HOME", str(global_ws))
    monkeypatch.chdir(elsewhere)

    # 1. Direct resolve_source_specs(..., base_dir=global_ws) resolves relative selector_path
    loaded_cfg = load_app_config(cfg_path, environ={})
    spec, raw_yaml, contract = resolve_source_specs(
        loaded_cfg.sources[0],
        build_default_registry(),
        base_dir=global_ws,
    )
    assert spec.item_selector == "css:article.card"
    assert "article.card" in raw_yaml
    assert contract.source_id == "sample-site"

    # 2. `faramir run` from unrelated empty CWD resolves FARAMIR_HOME/config.yaml + relative
    #    selectors/sample.yaml and succeeds with zero FileNotFoundError
    html_body = (
        "<!doctype html><html><body>"
        "<article class='card' data-id='1'><a href='/posts/1'>One</a>"
        "<time datetime='2026-12-20T05:00:00Z'>Dec 20</time>"
        "<p>Cross-CWD relative selector worked.</p></article>"
        "</body></html>"
    )
    orig_build_container = build_container

    def _mock_http_build_container(app_cfg: AppConfig, **kwargs: Any) -> AppContainer:
        container = orig_build_container(app_cfg, **kwargs)
        container.http_client._transport = httpx.MockTransport(
            lambda req: (
                httpx.Response(200, text="User-agent: *\nAllow: /\n")
                if req.url.path == "/robots.txt"
                else httpx.Response(200, text=html_body, headers={"content-type": "text/html"})
            )
        )
        if hasattr(container.fetcher, "_url_validator"):
            monkeypatch.setattr(container.fetcher, "_url_validator", lambda url: url)
        return container

    monkeypatch.setattr(cli_mod, "build_container", _mock_http_build_container)
    run_res = _RUNNER.invoke(cli_mod.app, ["run"])
    assert run_res.exit_code == 0, run_res.output
    assert (global_ws / "faramir.db").is_file()
    assert list(elsewhere.iterdir()) == []

    # 3. `faramir replay` passes config-relative memory_dir and config_dir
    replay_kwargs: list[dict[str, Any]] = []

    def _spy_replay_container(app_cfg: AppConfig, **kwargs: Any) -> AppContainer:
        replay_kwargs.append(kwargs)
        return _make_fake_container(
            app_cfg,
            quarantine_repo=_FakeQuarantineRepo([]),
            replayer=object(),
        )

    monkeypatch.setattr(cli_mod, "build_container", _spy_replay_container)
    replay_res = _RUNNER.invoke(cli_mod.app, ["replay"])
    assert replay_res.exit_code == 0, replay_res.output
    assert replay_kwargs[-1]["memory_dir"] == global_ws.resolve() / "memory"
    assert replay_kwargs[-1]["config_dir"] == global_ws.resolve()

    # 4. `faramir memory list` resolves $FARAMIR_HOME/memory automatically from elsewhere
    mem_store = FileSiteMemoryStore(global_ws / "memory")
    mem_store.record_facts("sample.example.com", last_status="succeeded")
    mem_res = _RUNNER.invoke(cli_mod.app, ["--plain", "memory", "list"])
    assert mem_res.exit_code == 0, mem_res.output
    assert "sample.example.com" in mem_res.output


def test_run_single_source_is_db_first_without_seeding_even_when_selector_path_missing(
    tmp_path: Path,
) -> None:
    from faramir.interfaces.bootstrap import run_single_source

    cfg_path = tmp_path / "config.yaml"
    cfg_path.write_text(
        'database_url: "sqlite:///faramir.db"\n'
        "sources:\n"
        "  - source_id: demo-site\n"
        "    connector_type: static_html\n"
        '    base_url: "https://demo.example.com/changelog"\n'
        "    selector_path: selectors/demo-site.yaml\n",
        encoding="utf-8",
    )
    app_cfg = load_app_config(cfg_path, environ={})
    source = app_cfg.sources[0]
    human_rec = _static_selector_record("demo-site").model_copy(
        update={"created_by": SelectorOrigin.HUMAN, "is_active": True}
    )
    selector_repo = _FakeSelectorRepo({"demo-site": human_rec})

    captured: list[tuple[str, str]] = []

    class _StubOrchestrator:
        def run_source(
            self,
            *,
            source: Any,
            selector_version: str,
            contract: Any,
            **kwargs: Any,
        ) -> ScrapeRun:
            captured.append((source.source_id, selector_version))
            assert contract.source_id == "demo-site"
            return ScrapeRun(
                run_id=uuid4(),
                source_id=source.source_id,
                connector_type=source.connector_type,
                selector_version=selector_version,
                started_at=_NOW,
                finished_at=_NOW,
                status=RunStatus.SUCCEEDED,
                items_fetched=1,
                items_upserted=1,
            )

    container = _make_fake_container(
        app_cfg,
        selector_repo=selector_repo,
        orchestrator=_StubOrchestrator(),
        config_dir=tmp_path,
    )
    run = run_single_source(container, source)
    assert run.status == RunStatus.SUCCEEDED
    assert selector_repo.seed_calls == []
    assert captured == [("demo-site", format_selector_version(human_rec))]


def test_resolve_or_seed_source_selector_fallback_warning_and_guardrails(
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    from faramir.domain.exceptions import SelectorConfigError
    from faramir.interfaces.bootstrap import (
        resolve_or_seed_source_selector,
        run_single_source,
        seed_source_selectors,
    )

    cfg_path = tmp_path / "config.yaml"
    cfg_path.write_text(
        'database_url: "sqlite:///faramir.db"\n'
        "sources:\n"
        "  - source_id: demo-site\n"
        "    connector_type: static_html\n"
        '    base_url: "https://demo.example.com/changelog"\n'
        "    selector_path: selectors/demo-site.yaml\n",
        encoding="utf-8",
    )
    app_cfg = load_app_config(cfg_path, environ={})
    source = app_cfg.sources[0]
    active_rec = _static_selector_record("demo-site")

    # 1. Missing disk file + active DB record -> warns with source_id, path, version and returns DB.
    container_with_db = _make_fake_container(
        app_cfg,
        selector_repo=_FakeSelectorRepo({"demo-site": active_rec}),
        config_dir=tmp_path,
    )
    with caplog.at_level("WARNING"):
        resolved = resolve_or_seed_source_selector(container_with_db, source)
    assert resolved == active_rec
    assert "demo-site" in caplog.text
    assert "demo-site.yaml" in caplog.text
    assert format_selector_version(active_rec) in caplog.text

    # 2. Missing disk file + NO active DB record -> raises SelectorConfigError.
    container_empty = _make_fake_container(
        app_cfg,
        selector_repo=_FakeSelectorRepo({}),
        config_dir=tmp_path,
    )
    with pytest.raises(SelectorConfigError):
        seed_source_selectors(container_empty)
    with pytest.raises(SelectorConfigError):
        run_single_source(container_empty, source)

    # 3. Directory path (selector_path: selectors/) -> raises SelectorConfigError even with DB row.
    (tmp_path / "selectors").mkdir(parents=True, exist_ok=True)
    dir_cfg_path = tmp_path / "dir_config.yaml"
    dir_cfg_path.write_text(
        'database_url: "sqlite:///faramir.db"\n'
        "sources:\n"
        "  - source_id: demo-site\n"
        "    connector_type: static_html\n"
        '    base_url: "https://demo.example.com/changelog"\n'
        "    selector_path: selectors/\n",
        encoding="utf-8",
    )
    dir_cfg = load_app_config(dir_cfg_path, environ={})
    container_dir = _make_fake_container(
        dir_cfg,
        selector_repo=_FakeSelectorRepo({"demo-site": active_rec}),
        config_dir=tmp_path,
    )
    with pytest.raises(SelectorConfigError):
        resolve_or_seed_source_selector(container_dir, dir_cfg.sources[0])

    # 4. Existing corrupt YAML on disk -> raises SelectorConfigError even with DB row.
    (tmp_path / "selectors" / "demo-site.yaml").write_text(
        ":::not_valid_yaml:\n  [",
        encoding="utf-8",
    )
    with pytest.raises(SelectorConfigError):
        resolve_or_seed_source_selector(container_with_db, source)


def test_cli_heal_and_replay_missing_selector_path_scoped_seeding_and_clean_errors(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    cfg_path = tmp_path / "config.yaml"
    cfg_path.write_text(
        'database_url: "sqlite:///faramir.db"\n'
        "sources:\n"
        "  - source_id: demo-site\n"
        "    connector_type: static_html\n"
        '    base_url: "https://demo.example.com/changelog"\n'
        "    selector_path: selectors/demo-site.yaml\n"
        "  - source_id: broken-sibling\n"
        "    connector_type: static_html\n"
        '    base_url: "https://broken.example.com/news"\n'
        "    selector_path: selectors/never-created.yaml\n",
        encoding="utf-8",
    )
    active_rec = _static_selector_record("demo-site")
    repaired_rec = active_rec.model_copy(update={"created_by": SelectorOrigin.SELF_HEAL_MEMORY})
    pending_batch = _make_batch(source_id="demo-site", status=QuarantineStatus.PENDING_REVIEW)
    healed_batch = _make_batch(source_id="demo-site", status=QuarantineStatus.HEALED)

    class _StubHealingEngine:
        def heal_batch(self, **kwargs: Any) -> HealOutcome:
            return HealOutcome(status="healed_from_memory", activated_record=repaired_rec)

    class _StubReplayer:
        def replay_batch(self, **kwargs: Any) -> ReplayOutcome:
            return ReplayOutcome(
                replayed=True,
                items_parsed=2,
                items_upserted=2,
                items_deduped=0,
                items_dropped=0,
            )

    # 1. `faramir heal --source demo-site` succeeds despite missing file and broken sibling.
    monkeypatch.setattr(
        cli_mod,
        "build_container",
        lambda app_cfg, **kwargs: _make_fake_container(
            app_cfg,
            selector_repo=_FakeSelectorRepo({"demo-site": active_rec}),
            quarantine_repo=_FakeQuarantineRepo([pending_batch]),
            healing_engine=_StubHealingEngine(),
            replayer=_StubReplayer(),
            config_dir=tmp_path,
        ),
    )
    heal_res = _RUNNER.invoke(
        cli_mod.app,
        [
            "heal",
            "--config",
            str(cfg_path),
            "--source",
            "demo-site",
            "--fixtures-dir",
            str(_REPO_ROOT / "tests" / "fixtures"),
            "--replay",
        ],
    )
    assert heal_res.exit_code == 0, heal_res.output
    assert "healed_from_memory" in heal_res.output

    # 2. Unfiltered `faramir heal` with 0 pending batches exits 0 even with a broken sibling.
    monkeypatch.setattr(
        cli_mod,
        "build_container",
        lambda app_cfg, **kwargs: _make_fake_container(
            app_cfg,
            selector_repo=_FakeSelectorRepo({}),
            quarantine_repo=_FakeQuarantineRepo([]),
            healing_engine=_StubHealingEngine(),
            replayer=_StubReplayer(),
            config_dir=tmp_path,
        ),
    )
    empty_res = _RUNNER.invoke(cli_mod.app, ["heal", "--config", str(cfg_path)])
    assert empty_res.exit_code == 0, empty_res.output
    assert "No pending quarantined batches found." in empty_res.output

    # 3. Pending batch for brand-new source with missing selector_path & no DB row -> clean exit 1.
    broken_batch = _make_batch(source_id="broken-sibling", status=QuarantineStatus.PENDING_REVIEW)
    monkeypatch.setattr(
        cli_mod,
        "build_container",
        lambda app_cfg, **kwargs: _make_fake_container(
            app_cfg,
            selector_repo=_FakeSelectorRepo({}),
            quarantine_repo=_FakeQuarantineRepo([broken_batch]),
            healing_engine=_StubHealingEngine(),
            replayer=_StubReplayer(),
            config_dir=tmp_path,
        ),
    )
    fail_heal = _RUNNER.invoke(
        cli_mod.app,
        ["heal", "--config", str(cfg_path), "--source", "broken-sibling"],
    )
    assert fail_heal.exit_code == 1
    assert fail_heal.exception is None or isinstance(fail_heal.exception, SystemExit)
    assert "Heal failed:" in fail_heal.output
    assert "Traceback" not in fail_heal.output

    # 4. `faramir replay` succeeds with missing selector_path + active DB selector.
    monkeypatch.setattr(
        cli_mod,
        "build_container",
        lambda app_cfg, **kwargs: _make_fake_container(
            app_cfg,
            selector_repo=_FakeSelectorRepo({"demo-site": active_rec}),
            quarantine_repo=_FakeQuarantineRepo([healed_batch]),
            replayer=_StubReplayer(),
            config_dir=tmp_path,
        ),
    )
    replay_res = _RUNNER.invoke(
        cli_mod.app,
        ["replay", "--config", str(cfg_path), "--source", "demo-site"],
    )
    assert replay_res.exit_code == 0, replay_res.output
    assert "replayed=True" in replay_res.output


def test_append_source_to_config_zero_space_sources_before_following_section_and_eof(
    tmp_path: Path,
) -> None:
    # 1. 0-space sources: items followed by comments and another top-level section
    cfg_path = tmp_path / "zero_space_config.yaml"
    cfg_path.write_text(
        (
            "# Header comment\n"
            "sources:\n"
            "- source_id: existing-rss\n"
            "  connector_type: rss_atom\n"
            '  base_url: "https://existing.example.com/feed.xml"\n'
            "  extra_params:\n"
            "    mode: fast\n"
            "\n"
            "# Database & rules section MUST stay after sources\n"
            'database_url: "sqlite:///faramir.db"\n'
            "tag_rules:\n"
            "  - tag: bug_report\n"
            '    keywords: ["bug"]\n'
        ),
        encoding="utf-8",
    )

    new_source = SourceConfig(
        source_id="hn-nested",
        connector_type=ConnectorType.HACKER_NEWS,
        base_url="https://hn.algolia.com/api/v1/search_by_date",
        keywords=("postgres", "sqlite"),
        extra_params={"tags": "(story,comment)", "hitsPerPage": "20"},
    )
    append_source_to_config(config_path=cfg_path, source=new_source)

    updated = cfg_path.read_text(encoding="utf-8")
    assert "# Header comment" in updated
    assert "# Database & rules section MUST stay after sources" in updated
    assert updated.index("- source_id: hn-nested") < updated.index("database_url:")
    assert "\n- source_id: hn-nested\n" in updated

    parsed = yaml.safe_load(updated)
    assert isinstance(parsed, dict)
    assert [entry["source_id"] for entry in parsed["sources"]] == [
        "existing-rss",
        "hn-nested",
    ]
    assert parsed["sources"][1]["extra_params"] == {
        "tags": "(story,comment)",
        "hitsPerPage": "20",
    }

    app_cfg = load_app_config(cfg_path, environ={})
    assert [s.source_id for s in app_cfg.sources] == ["existing-rss", "hn-nested"]
    assert app_cfg.sources[1].extra_params == {
        "tags": "(story,comment)",
        "hitsPerPage": "20",
    }
    assert [r.tag for r in app_cfg.tag_rules] == ["bug_report"]

    # 2. 0-space sources: at EOF with NO trailing newline
    eof_cfg = tmp_path / "zero_space_eof.yaml"
    eof_cfg.write_text(
        (
            'database_url: "sqlite:///faramir.db"\n'
            "sources:\n"
            "- source_id: eof-existing\n"
            "  connector_type: rss_atom\n"
            '  base_url: "https://eof.example.com/feed.xml"'
        ),
        encoding="utf-8",
    )
    assert not eof_cfg.read_text(encoding="utf-8").endswith("\n")

    append_source_to_config(config_path=eof_cfg, source=new_source)
    eof_text = eof_cfg.read_text(encoding="utf-8")
    assert eof_text.endswith("\n")
    eof_parsed = yaml.safe_load(eof_text)
    assert [entry["source_id"] for entry in eof_parsed["sources"]] == [
        "eof-existing",
        "hn-nested",
    ]
    eof_app_cfg = load_app_config(eof_cfg, environ={})
    assert [s.source_id for s in eof_app_cfg.sources] == ["eof-existing", "hn-nested"]
    assert eof_app_cfg.sources[1].extra_params == {
        "tags": "(story,comment)",
        "hitsPerPage": "20",
    }

    # 3. 4-space indented sources: block preserves 4-space indent for new items
    four_space_cfg = tmp_path / "four_space_config.yaml"
    four_space_cfg.write_text(
        (
            'database_url: "sqlite:///faramir.db"\n'
            "sources:\n"
            "    - source_id: indented-four\n"
            "      connector_type: rss_atom\n"
            '      base_url: "https://four.example.com/feed.xml"\n'
        ),
        encoding="utf-8",
    )
    append_source_to_config(config_path=four_space_cfg, source=new_source)
    four_text = four_space_cfg.read_text(encoding="utf-8")
    assert "\n    - source_id: hn-nested\n" in four_text
    four_app_cfg = load_app_config(four_space_cfg, environ={})
    assert [s.source_id for s in four_app_cfg.sources] == ["indented-four", "hn-nested"]




