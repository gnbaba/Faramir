from __future__ import annotations

import asyncio
import io
import json
import socket
import xml.etree.ElementTree as ET
from collections.abc import Iterator, Mapping, Sequence
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import uuid4

import anyio
import httpx
import openpyxl
import pytest
from mcp import Client
from pydantic import ValidationError
from rich.console import Console
from textual.widgets import Button, Checkbox, DataTable, Static
from typer.testing import CliRunner

from faramir.connectors.registry import build_default_registry
from faramir.domain import (
    AlertRule,
    AlertSeverity,
    AutoHealMode,
    ChangeEvent,
    ChangeEventType,
    CompileFilter,
    CompileFormat,
    CompileRecipe,
    ConnectorTier,
    ConnectorType,
    DataContract,
    ExpectedFieldType,
    FieldRule,
    FieldSelector,
    HealthAlert,
    Mention,
    PaginationMode,
    PaginationSpec,
    ParserEngine,
    PolicyBlockedError,
    RawDocument,
    RawMention,
    RunStatus,
    ScrapeRun,
    SelectorConfig,
    SelectorOrigin,
    SelectorVersionRecord,
    SourceCheckpoint,
    SourceConfig,
    VolumeRule,
    filter_alertable_changes,
)
from faramir.harness.fixture_runner import GoldenFixtureRunner
from faramir.harness.validator import DataContractValidator
from faramir.infrastructure.alerts.webhook_sink import post_json_webhook
from faramir.infrastructure.config import AppConfig, load_app_config, load_selector_config
from faramir.infrastructure.db.sqlite import (
    SqliteChangeEventRepository,
    SqliteCheckpointRepository,
    SqliteDatabase,
    SqliteHttpCache,
    SqliteMentionRepository,
    SqliteQuarantineRepository,
    SqliteRunRepository,
    SqliteSelectorRepository,
    run_sqlite_migrations,
)
from faramir.infrastructure.exports.compile_writers import write_compiled_dataset
from faramir.infrastructure.recipes import load_recipe, recipes_dir_for_config, save_recipe
from faramir.interfaces import cli as cli_mod
from faramir.interfaces.bootstrap import (
    AppContainer,
    build_db_container,
    collect_source_trust_snapshots,
    dispatch_post_run_deliveries,
    ensure_migrations_applied,
    run_single_source,
)
from faramir.interfaces.console import SourceStatusRow, render_status_dashboard
from faramir.interfaces.doctor import run_doctor
from faramir.interfaces.mcp_server import FaramirMcpService, create_mcp_server
from faramir.interfaces.scheduler import SourceScheduler
from faramir.interfaces.tui.app import FaramirTuiApp
from faramir.interfaces.tui.compile_modal import CompileStudioModal
from faramir.interfaces.tui.modals import ChangesModal
from faramir.pipeline.compiler import MentionCompiler
from faramir.pipeline.deduplicator import TwoStageDeduplicator
from faramir.pipeline.normalizer import MentionNormalizer
from faramir.pipeline.orchestrator import PipelineOrchestrator
from faramir.pipeline.tagger import RuleBasedTagger

_REPO_ROOT = Path(__file__).resolve().parents[2]
_SQLITE_MIGRATIONS = _REPO_ROOT / "migrations" / "sqlite"
_RUNNER = CliRunner()
_NOW = datetime(2026, 12, 27, 12, 0, tzinfo=UTC)


class _SpyAlertSink:
    def __init__(self) -> None:
        self.alerts: list[HealthAlert] = []

    def send(self, alert: HealthAlert) -> None:
        self.alerts.append(alert)


class _ScriptedParser:
    def __init__(self, batches: Mapping[str, Sequence[RawMention]]) -> None:
        self._batches = dict(batches)

    def parse(
        self, doc: RawDocument, source: SourceConfig, selector_config: SelectorConfig
    ) -> Sequence[RawMention]:
        return self._batches.get(doc.body, ())


class _ScriptedConnector:
    def __init__(
        self,
        docs: Sequence[RawDocument],
        batches: Mapping[str, Sequence[RawMention]],
        *,
        connector_type: ConnectorType = ConnectorType.STATIC_HTML,
    ) -> None:
        self._docs = tuple(docs)
        self._parser = _ScriptedParser(batches)
        self._connector_type = connector_type

    @property
    def connector_type(self) -> ConnectorType:
        return self._connector_type

    @property
    def tier(self) -> ConnectorTier:
        return ConnectorTier.STATIC_HTML

    @property
    def parser(self) -> _ScriptedParser:
        return self._parser

    def collect(
        self,
        source: SourceConfig,
        selector_config: SelectorConfig,
        checkpoint: SourceCheckpoint | None = None,
    ) -> Iterator[RawDocument]:
        yield from self._docs


class _MutableClock:
    def __init__(self, start: datetime = _NOW) -> None:
        self.now = start

    def __call__(self) -> datetime:
        return self.now

    def advance(self, *, minutes: int = 0, hours: int = 0) -> None:
        self.now = self.now + timedelta(minutes=minutes, hours=hours)


def _selector() -> SelectorConfig:
    return SelectorConfig(
        version="1.0.0",
        connector_type=ConnectorType.STATIC_HTML,
        engine=ParserEngine.PARSEL_HTML,
        item_selector="css:.item",
        pagination=PaginationSpec(mode=PaginationMode.NONE, max_pages=1),
        fields={
            "external_id": FieldSelector(expr=("css:.id::text",)),
            "canonical_url": FieldSelector(expr=("css:a::attr(href)",)),
            "title": FieldSelector(expr=("css:.title::text",)),
            "body": FieldSelector(expr=("css:.body::text",)),
        },
        extra_fields={"price": FieldSelector(expr=("css:.price::text",), transform="to_float")},
    )


def _contract(source_id: str = "shop-watch") -> DataContract:
    return DataContract(
        source_id=source_id,
        volume_rule=VolumeRule(window_days=7, allow_zero_items=False),
        field_rules=(
            FieldRule(
                field_name="body",
                expected_type=ExpectedFieldType.STR,
                max_null_rate=0.5,
            ),
        ),
    )


def _raw(
    ext_id: str,
    *,
    source_id: str = "shop-watch",
    title: str = "Keychron Q1 Pro",
    body: str = "Mechanical keyboard wireless aluminum build with hot-swap switches",
    price: float = 200.0,
    url: str | None = None,
    fetched_at: datetime = _NOW,
) -> RawMention:
    return RawMention(
        source_id=source_id,
        selector_version="1.0.0+11111111",
        fetched_at=fetched_at,
        external_id=ext_id,
        canonical_url=url if url is not None else f"https://shop.example.com/p/{ext_id}",
        title=title,
        body=body,
        schema_preset="product",
        extra_fields={"price": price},
    )


def _write_sqlite_workspace(
    tmp_path: Path,
    *,
    extra_top_yaml: str = "",
    sources_yaml: str | None = None,
) -> tuple[Path, AppConfig, Path]:
    db_path = tmp_path / "faramir.db"
    db_url = f"sqlite:///{db_path.as_posix()}"
    cfg_path = tmp_path / "config.yaml"
    default_sources = (
        "  - source_id: shop-watch\n"
        "    connector_type: json_api\n"
        '    base_url: "https://shop.example.com/products.json"\n'
        "    preset: product\n"
    )
    cfg_path.write_text(
        "# Workspace header comment\n"
        f'database_url: "{db_url}"\n'
        "schedule_interval_minutes: 60\n"
        f"{extra_top_yaml}"
        "sources:\n"
        f"{default_sources if sources_yaml is None else sources_yaml}",
        encoding="utf-8",
    )
    return cfg_path, load_app_config(cfg_path, environ={}), db_path


def _seed_sqlite_for_trust(tmp_path: Path) -> tuple[Path, AppConfig, Path]:
    cfg_path, app_cfg, db_path = _write_sqlite_workspace(tmp_path)
    with SqliteDatabase(app_cfg.database_url) as db:
        run_sqlite_migrations(db, _SQLITE_MIGRATIONS)
        run_repo = SqliteRunRepository(db)
        mention_repo = SqliteMentionRepository(db)
        sel_repo = SqliteSelectorRepository(db)
        change_repo = SqliteChangeEventRepository(db)

        registry = build_default_registry()
        spec, spec_yaml = load_selector_config(
            registry.get_default_selector_path(ConnectorType.JSON_API)
        )
        sel_v1 = sel_repo.seed_from_yaml(
            SelectorVersionRecord.from_spec(
                source_id="shop-watch",
                spec=spec,
                spec_yaml=spec_yaml,
                created_by=SelectorOrigin.GIT_SEED,
            )
        )
        sel_v2 = sel_repo.save_version(
            SelectorVersionRecord.from_spec(
                source_id="shop-watch",
                spec=spec.model_copy(update={"version": "1.1.0"}),
                spec_yaml=spec_yaml.replace('version: "1.0.0"', 'version: "1.1.0"'),
                created_by=SelectorOrigin.SELF_HEAL_STRUCTURAL,
                verified_at=_NOW,
            ),
            activate=True,
        )
        assert sel_v1.spec_hash != sel_v2.spec_hash

        # Seed 3 healthy runs so 7-day baseline median is active (median=16.0, latest=16 -> 1.0x)
        run_ids = [uuid4(), uuid4(), uuid4()]
        for idx, (rid, count) in enumerate(zip(run_ids, (16, 16, 16), strict=True)):
            ts = _NOW - timedelta(hours=3 - idx)
            run_repo.create_run(
                ScrapeRun(
                    run_id=rid,
                    source_id="shop-watch",
                    connector_type=ConnectorType.JSON_API,
                    selector_version=f"{sel_v2.version}+{sel_v2.spec_hash[:8]}",
                    status=RunStatus.SUCCEEDED,
                    started_at=ts,
                    finished_at=ts,
                    items_fetched=count,
                    items_upserted=count,
                    items_deduped=0,
                    items_dropped=1,
                    null_rates={"price": 0.05, "title": 0.0},
                    contract_passed=True,
                    run_meta={
                        "dropped_reasons": {"missing_canonical_url": 1},
                        "near_duplicates_clustered": 2,
                    },
                )
            )

        mention_repo.upsert_batch(
            [
                Mention(
                    source_id="shop-watch",
                    external_id="k1",
                    canonical_url="https://shop.example.com/p/k1",
                    published_at=_NOW,
                    fetched_at=_NOW,
                    title="Keychron Q1 Pro",
                    body="Mechanical keyboard",
                    tags=("keyboard",),
                    content_hash="a" * 64,
                    simhash=111,
                    selector_version=f"{sel_v2.version}+{sel_v2.spec_hash[:8]}",
                    schema_preset="product",
                    extra_fields={"price": 160.0},
                ),
                Mention(
                    source_id="shop-watch",
                    external_id="k2",
                    canonical_url="https://shop.example.com/p/k2",
                    published_at=_NOW - timedelta(hours=1),
                    fetched_at=_NOW - timedelta(hours=1),
                    title="Keychron V1",
                    body="Compact keyboard",
                    tags=("keyboard",),
                    content_hash="b" * 64,
                    simhash=222,
                    selector_version=f"{sel_v2.version}+{sel_v2.spec_hash[:8]}",
                    schema_preset="product",
                    extra_fields={"price": 99.0},
                ),
            ],
            run_ids[-1],
        )

        # Recent change (<24h) + old change (>48h)
        change_repo.record_batch(
            [
                ChangeEvent(
                    event_id=uuid4(),
                    source_id="shop-watch",
                    external_id="k1",
                    canonical_url="https://shop.example.com/p/k1",
                    title="Keychron Q1 Pro",
                    event_type=ChangeEventType.CHANGED,
                    field_name="extra_fields.price",
                    old_value="200.0",
                    new_value="160.0",
                    delta_pct=-20.0,
                    run_id=run_ids[-1],
                    detected_at=_NOW - timedelta(minutes=30),
                ),
                ChangeEvent(
                    event_id=uuid4(),
                    source_id="shop-watch",
                    external_id="k2",
                    canonical_url="https://shop.example.com/p/k2",
                    title="Keychron V1",
                    event_type=ChangeEventType.ADDED,
                    field_name=None,
                    old_value=None,
                    new_value="Keychron V1",
                    delta_pct=None,
                    run_id=run_ids[0],
                    detected_at=_NOW - timedelta(hours=48),
                ),
            ]
        )
    return cfg_path, app_cfg, db_path


# ---------------------------------------------------------------------------
# 1. Trust Signals, run_meta diagnostics, CLI status, MCP health, Doctor tier
# ---------------------------------------------------------------------------


def test_orchestrator_persists_dropped_reasons_and_near_duplicates_clustered(
    tmp_path: Path,
) -> None:
    clock = _MutableClock(_NOW)
    db = SqliteDatabase(f"sqlite:///{(tmp_path / 'diag.db').as_posix()}")
    run_sqlite_migrations(db, _SQLITE_MIGRATIONS)
    try:
        mention_repo = SqliteMentionRepository(db)
        run_repo = SqliteRunRepository(db)
        orch = PipelineOrchestrator(
            run_repo=run_repo,
            mention_repo=mention_repo,
            checkpoint_repo=SqliteCheckpointRepository(db),
            quarantine_repo=SqliteQuarantineRepository(db),
            contract_validator=DataContractValidator(),
            normalizer=MentionNormalizer(),
            deduplicator=TwoStageDeduplicator(mention_repo),
            tagger=RuleBasedTagger(),
            alert_sink=_SpyAlertSink(),
            clock=clock,
            change_repo=SqliteChangeEventRepository(db),
        )
        src = SourceConfig(
            source_id="shop-watch",
            connector_type=ConnectorType.STATIC_HTML,
            base_url="https://shop.example.com/catalog",
        )
        doc = RawDocument(
            url=src.base_url,
            status_code=200,
            content_type="text/html",
            body="batch1",
            fetched_at=clock.now,
        )
        # Item 1 & Item 2 share identical text (near-dup); Item 3 has invalid URL (dropped)
        shared_body = (
            "The Keychron Q1 Pro wireless custom mechanical keyboard features CNC machined "
            "aluminum body with QMK VIA programmable layout and double gasket design."
        )
        raw_items = [
            _raw("p1", title="Keychron Q1 Pro", body=shared_body, price=199.0),
            _raw("p2", title="Keychron Q1 Pro", body=shared_body, price=199.0),
            RawMention(
                source_id="shop-watch",
                selector_version="1.0.0+11111111",
                fetched_at=clock.now,
                external_id="p3",
                canonical_url="not-a-valid-url",
                title="Broken Link Item",
                body="Has a broken canonical_url so normalizer drops it.",
            ),
        ]
        run = orch.run_source(
            source=src,
            connector=_ScriptedConnector([doc], {"batch1": raw_items}),
            selector_config=_selector(),
            selector_version="1.0.0+11111111",
            contract=_contract(),
        )
        assert run.status == RunStatus.SUCCEEDED
        assert run.run_meta["near_duplicates_clustered"] == 1
        dropped_reasons = run.run_meta.get("dropped_reasons")
        assert isinstance(dropped_reasons, dict)
        assert sum(v for v in dropped_reasons.values() if isinstance(v, int)) == 1

        persisted = run_repo.get_latest_runs_by_source("shop-watch")["shop-watch"]
        assert persisted.run_meta["near_duplicates_clustered"] == 1
        assert persisted.run_meta["dropped_reasons"] == dropped_reasons
    finally:
        db.close()


def test_trust_snapshots_status_rich_plain_and_mcp_health_9_tools(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cfg_path, app_cfg, _ = _seed_sqlite_for_trust(tmp_path)

    with build_db_container(app_cfg) as db:
        snapshots = collect_source_trust_snapshots(db, app_cfg.sources, now=_NOW)
        assert len(snapshots) == 1
        snap = snapshots[0]
        assert snap.baseline_run_count == 3
        assert snap.baseline_median == pytest.approx(16.0)
        assert snap.baseline_ratio == pytest.approx(1.0)
        assert snap.field_fill_rates == {"price": 0.95, "title": 1.0}
        assert snap.selector_origin == "self_heal_structural"
        assert snap.dropped_reasons == {"missing_canonical_url": 1}
        assert snap.near_duplicates_clustered == 2
        assert snap.recent_changes_24h == 1

        # Verify MCP get_source_health + exact 9 tools (5 read-only + 4 write)
        service = FaramirMcpService(db, config_path=cfg_path, allow_writes=True, clock=lambda: _NOW)
        health = service.get_source_health(source_id="shop-watch")
        entry = health["sources"][0]
        assert entry["baseline_median"] == pytest.approx(16.0)
        assert entry["baseline_ratio"] == pytest.approx(1.0)
        assert entry["field_fill_rates"] == {"price": 0.95, "title": 1.0}
        assert entry["selector_origin"] == "self_heal_structural"
        assert entry["selector_version"] == entry["active_selector_version"]
        assert entry["dropped_reasons"] == {"missing_canonical_url": 1}
        assert entry["near_duplicates_clustered"] == 2
        assert entry["recent_changes_24h"] == 1

        server_rw = create_mcp_server(
            db, config_path=cfg_path, allow_writes=True, clock=lambda: _NOW
        )

        async def _check_tools() -> None:
            async with Client(server_rw) as client:
                tools = await client.list_tools()
                assert len(tools.tools) == 9
                names = {t.name for t in tools.tools}
                assert names == {
                    "search_mentions",
                    "get_mention",
                    "get_source_health",
                    "list_quarantined_batches",
                    "list_changes",
                    "propose_source",
                    "save_source",
                    "run_source",
                    "compile_export",
                }

        anyio.run(_check_tools, backend="asyncio")

    # Plain `faramir status` renders all trust signals cleanly
    monkeypatch.setenv("FARAMIR_NO_DOTENV", "1")
    monkeypatch.setattr(
        cli_mod,
        "collect_source_trust_snapshots",
        lambda db, targets, source_id=None: collect_source_trust_snapshots(
            db, targets, source_id=source_id, now=_NOW
        ),
    )
    res_plain = _RUNNER.invoke(cli_mod.app, ["--plain", "status", "--config", str(cfg_path)])
    assert res_plain.exit_code == 0, res_plain.output
    assert "shop-watch" in res_plain.output
    assert "16 (1.0x)" in res_plain.output
    assert "price 95%" in res_plain.output
    assert "origin=self_heal_structural" in res_plain.output
    assert "changes_24h=1" in res_plain.output
    assert "clustered=2" in res_plain.output

    # Rich `render_status_dashboard` is CP1252-safe on both 80-col and 120-col terminals
    row = SourceStatusRow(
        source_id="shop-watch",
        connector="json_api",
        last_status="succeeded",
        last_run="2026-12-27 12:00 UTC",
        mentions=2,
        active_selector="1.1.0+deadbeef",
        pending_quarantine=0,
        items_fetched=16,
        baseline_ratio=1.0,
        baseline_run_count=3,
        field_fill_rates={"price": 0.95, "title": 1.0},
        selector_origin="self_heal_structural",
        recent_changes_24h=1,
        dropped_reasons={"missing_canonical_url": 1},
        near_duplicates_clustered=2,
    )
    raw_buf_80 = io.BytesIO()
    cp_stream_80 = io.TextIOWrapper(raw_buf_80, encoding="cp1252", errors="strict")
    render_status_dashboard(
        [row],
        rich_enabled=True,
        console=Console(file=cp_stream_80, safe_box=True, force_terminal=True),
    )
    cp_stream_80.flush()
    rendered_80 = raw_buf_80.getvalue().decode("cp1252")
    rendered_80.encode("cp1252", errors="strict")
    assert "(1.0x)" in rendered_80
    assert "chg24h:1" in rendered_80
    assert "clust:2" in rendered_80

    raw_buf = io.BytesIO()
    cp_stream = io.TextIOWrapper(raw_buf, encoding="cp1252", errors="strict")
    console = Console(
        file=cp_stream,
        safe_box=True,
        force_terminal=False,
        no_color=True,
        width=140,
    )
    render_status_dashboard([row], rich_enabled=True, console=console)
    cp_stream.flush()
    rendered = raw_buf.getvalue().decode("cp1252")
    rendered.encode("cp1252", errors="strict")
    assert "16 (1.0x)" in rendered
    assert "price 95%" in rendered
    assert "self_heal_structural" in rendered


def test_doctor_surfaces_llm_catalog_tier_without_network(tmp_path: Path) -> None:
    cfg_path, _, _ = _write_sqlite_workspace(tmp_path)

    for model_id, expected_tier in (
        ("gpt-4o-mini", "tier=suggested"),
        ("deepseek/deepseek-r1", "tier=caution"),
        ("text-embedding-3-small", "tier=avoid"),
    ):
        report = run_doctor(
            config=cfg_path,
            offline=True,
            environ={
                "FARAMIR_NO_DOTENV": "1",
                "FARAMIR_LLM_BASE_URL": "https://api.openai.com/v1",
                "FARAMIR_LLM_MODEL": model_id,
                "FARAMIR_LLM_API_KEY": "sk-dummy",
            },
        )
        llm_check = next(c for c in report.checks if c.name == "llm_byok")
        assert llm_check.status == "skip"
        assert expected_tier in llm_check.summary
        assert "sk-dummy" not in llm_check.summary


# ---------------------------------------------------------------------------
# 2. Control-Plane CLI & TUI Parity
# ---------------------------------------------------------------------------


def test_cli_auto_heal_and_remove_preserve_comments_and_db_history(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("FARAMIR_NO_DOTENV", "1")
    cfg_path, app_cfg, _ = _seed_sqlite_for_trust(tmp_path)

    res_ah = _RUNNER.invoke(
        cli_mod.app,
        ["auto-heal", "shop-watch", "deterministic", "--config", str(cfg_path)],
    )
    assert res_ah.exit_code == 0, res_ah.output
    reloaded = load_app_config(cfg_path, environ={})
    assert reloaded.sources[0].auto_heal == AutoHealMode.DETERMINISTIC
    assert "# Workspace header comment" in cfg_path.read_text(encoding="utf-8")

    # Unknown source exits non-zero cleanly
    res_unknown_ah = _RUNNER.invoke(
        cli_mod.app,
        ["auto-heal", "missing-src", "deterministic", "--config", str(cfg_path)],
    )
    assert res_unknown_ah.exit_code != 0

    res_unknown_rm = _RUNNER.invoke(
        cli_mod.app,
        ["remove", "missing-src", "--yes", "--config", str(cfg_path)],
    )
    assert res_unknown_rm.exit_code != 0

    # `faramir remove shop-watch --yes` removes from config.yaml while keeping DB mentions
    res_rm = _RUNNER.invoke(
        cli_mod.app,
        ["remove", "shop-watch", "--yes", "--config", str(cfg_path)],
    )
    assert res_rm.exit_code == 0, res_rm.output
    reloaded_after = load_app_config(cfg_path, environ={})
    assert reloaded_after.sources == ()
    assert "# Workspace header comment" in cfg_path.read_text(encoding="utf-8")

    with build_db_container(app_cfg) as db:
        assert db.mention_repo.count_by_source("shop-watch")["shop-watch"] == 2

    # Regression test: indent-0 PyYAML-dumped sources with nested alert_rules/post_run_recipes
    zero_indent_cfg = tmp_path / "zero_indent.yaml"
    zero_indent_cfg.write_text(
        "database_url: sqlite:///faramir.db\n"
        "sources:\n"
        "- source_id: keychron-com\n"
        "  connector_type: json_api\n"
        "  base_url: https://www.keychron.com/collections/all-keyboards/products.json\n"
        "  alert_rules:\n"
        "  - name: big-drop\n"
        "    event_types:\n"
        "    - changed\n"
        "    watch_fields:\n"
        "    - price\n"
        "    direction: decrease\n"
        "    min_delta_pct: 10.0\n"
        "  post_run_recipes:\n"
        "  - price-drops\n"
        "  auto_heal: deterministic\n",
        encoding="utf-8",
    )
    res_rm_zero = _RUNNER.invoke(
        cli_mod.app,
        ["remove", "keychron-com", "--yes", "--config", str(zero_indent_cfg)],
    )
    assert res_rm_zero.exit_code == 0, res_rm_zero.output
    assert load_app_config(zero_indent_cfg, environ={}).sources == ()


def test_tui_trust_signals_changes_modal_rollback_and_80x24_layout(tmp_path: Path) -> None:
    cfg_path, app_cfg, _ = _seed_sqlite_for_trust(tmp_path)

    async def _run() -> None:
        app = FaramirTuiApp(config_path=cfg_path, config=app_cfg, environ={})
        async with app.run_test(size=(120, 36), notifications=True) as pilot:
            await pilot.pause()
            # json_api badge parity in Sources table
            sources_table = app.query_one("#sources-table", DataTable)
            assert str(sources_table.get_row_at(0)[1]) == "json"

            # Trust signals rendered inside #pane-inspector
            inspector_text = str(app.query_one("#inspector-content", Static).content)
            assert "Trust Signals" in inspector_text
            assert "1.00x" in inspector_text
            assert "price 95%" in inspector_text
            assert "self_heal_structural" in inspector_text
            assert "missing_canonical_url=1" in inspector_text

            # Press `v` -> ChangesModal displays ChangeEvents
            await pilot.press("v")
            await pilot.pause()
            assert isinstance(app.screen, ChangesModal)
            changes_table = app.screen.query_one("#changes-table", DataTable)
            assert changes_table.row_count == 2
            await pilot.press("escape")
            await pilot.pause()
            assert not isinstance(app.screen, ChangesModal)

            # Press `u` -> Rollback Selector reverts 1.1.0 -> 1.0.0 (git_seed)
            await pilot.press("u")
            await pilot.pause()
            for worker in list(app.workers):
                await worker.wait()
            await pilot.pause()
            updated_inspector = str(app.query_one("#inspector-content", Static).content)
            assert "git_seed" in updated_inspector
            assert any("Rolled back selector" in msg for msg in app.recent_notifications)

        # Verify 80x24 layout with ChangesModal & CompileStudioModal changed_only checkbox
        compact_app = FaramirTuiApp(config_path=cfg_path, config=app_cfg, environ={})
        async with compact_app.run_test(size=(80, 24), notifications=True) as pilot:
            await pilot.pause()
            await pilot.press("v")
            await pilot.pause()
            assert isinstance(compact_app.screen, ChangesModal)
            close_btn = compact_app.screen.query_one("#btn-changes-close", Button)
            assert close_btn.region.bottom <= 24
            await pilot.press("escape")
            await pilot.pause()

            await pilot.press("C")
            await pilot.pause()
            for worker in list(compact_app.workers):
                await worker.wait()
            await pilot.pause()
            assert isinstance(compact_app.screen, CompileStudioModal)
            cb = compact_app.screen.query_one("#compile-changed-only", Checkbox)
            assert cb.value is False
            cb.value = True
            await pilot.pause()
            for worker in list(compact_app.workers):
                await worker.wait()
            await pilot.pause()
            status_text = str(
                compact_app.screen.query_one("#compile-preview-status", Static).content
            )
            assert "1 row(s) ready" in status_text
            for btn_id in ("#btn-compile-run", "#btn-compile-save", "#btn-compile-cancel"):
                assert compact_app.screen.query_one(btn_id, Button).region.bottom <= 24

    asyncio.run(_run())


# ---------------------------------------------------------------------------
# 3. Declarative AlertRules (pure + orchestrator)
# ---------------------------------------------------------------------------


def test_alert_rules_price_drop_keywords_and_legacy_fallback(tmp_path: Path) -> None:
    def _ev(
        ext_id: str,
        *,
        event_type: ChangeEventType = ChangeEventType.CHANGED,
        field_name: str | None = "extra_fields.price",
        title: str | None = "Keychron Q1 Pro",
        old_value: str | None = "200.0",
        new_value: str | None = "170.0",
        delta_pct: float | None = -15.0,
    ) -> ChangeEvent:
        return ChangeEvent(
            event_id=uuid4(),
            source_id="shop-watch",
            external_id=ext_id,
            canonical_url=f"https://shop.example.com/p/{ext_id}",
            title=title,
            event_type=event_type,
            field_name=field_name,
            old_value=old_value,
            new_value=new_value,
            delta_pct=delta_pct,
            detected_at=_NOW,
        )

    drop_15 = _ev("p1", delta_pct=-15.0, new_value="170.0")
    drop_5 = _ev("p2", delta_pct=-5.0, new_value="190.0")
    inc_20 = _ev("p3", delta_pct=20.0, new_value="240.0")
    title_edit = _ev(
        "p4", field_name="title", old_value="Old", new_value="New Title", delta_pct=None
    )
    added_item = _ev(
        "p5",
        event_type=ChangeEventType.ADDED,
        field_name=None,
        title="HHKB Studio",
        old_value=None,
        new_value="HHKB Studio",
        delta_pct=None,
    )

    price_drop_rule = AlertRule(
        name="big-drop",
        event_types=(ChangeEventType.CHANGED,),
        watch_fields=("price",),
        direction="decrease",
        min_delta_pct=10.0,
    )
    matched = filter_alertable_changes(
        [drop_15, drop_5, inc_20, title_edit, added_item],
        [price_drop_rule],
    )
    assert matched == [(drop_15, "big-drop")]

    # Keyword rule matches only Keychron items
    kw_rule = AlertRule(name="keychron-watch", keywords=("keychron",))
    kw_matched = filter_alertable_changes([drop_15, added_item], [kw_rule])
    assert kw_matched == [(drop_15, "keychron-watch")]

    # Empty rules preserves legacy all-changes behavior
    legacy = filter_alertable_changes([drop_15, added_item], ())
    assert legacy == [(drop_15, ""), (added_item, "")]

    # Orchestrator integration: silent on -5% drop, fires on -15% drop with rule name
    clock = _MutableClock(_NOW)
    db = SqliteDatabase(f"sqlite:///{(tmp_path / 'rules.db').as_posix()}")
    run_sqlite_migrations(db, _SQLITE_MIGRATIONS)
    sink = _SpyAlertSink()
    try:
        mention_repo = SqliteMentionRepository(db)
        orch = PipelineOrchestrator(
            run_repo=SqliteRunRepository(db),
            mention_repo=mention_repo,
            checkpoint_repo=SqliteCheckpointRepository(db),
            quarantine_repo=SqliteQuarantineRepository(db),
            contract_validator=DataContractValidator(),
            normalizer=MentionNormalizer(),
            deduplicator=TwoStageDeduplicator(mention_repo),
            tagger=RuleBasedTagger(),
            alert_sink=sink,
            clock=clock,
            change_repo=SqliteChangeEventRepository(db),
        )
        src = SourceConfig(
            source_id="shop-watch",
            connector_type=ConnectorType.STATIC_HTML,
            base_url="https://shop.example.com/catalog",
            alert_rules=(price_drop_rule,),
        )
        doc = RawDocument(
            url=src.base_url,
            status_code=200,
            content_type="text/html",
            body="page",
            fetched_at=clock.now,
        )
        # Run 1: baseline (200.0) -> 0 alerts
        orch.run_source(
            source=src,
            connector=_ScriptedConnector([doc], {"page": [_raw("p1", price=200.0)]}),
            selector_config=_selector(),
            selector_version="1.0.0+11111111",
            contract=_contract(),
        )
        assert sink.alerts == []

        # Run 2: -5% drop (190.0) + title noise -> 0 alerts!
        clock.advance(minutes=10)
        orch.run_source(
            source=src,
            connector=_ScriptedConnector(
                [doc], {"page": [_raw("p1", title="Keychron Q1 Pro v2", price=190.0)]}
            ),
            selector_config=_selector(),
            selector_version="1.0.0+11111111",
            contract=_contract(),
        )
        assert sink.alerts == []

        # Run 3: -15.8% drop (190 -> 160) -> 1 alert citing big-drop!
        clock.advance(minutes=10)
        orch.run_source(
            source=src,
            connector=_ScriptedConnector(
                [doc], {"page": [_raw("p1", title="Keychron Q1 Pro v2", price=160.0)]}
            ),
            selector_config=_selector(),
            selector_version="1.0.0+11111111",
            contract=_contract(),
        )
        assert len(sink.alerts) == 1
        assert "big-drop" in sink.alerts[0].title
        assert sink.alerts[0].details["matched_rules"] == ["big-drop"]
    finally:
        db.close()


# ---------------------------------------------------------------------------
# 4. Delta Compiles (--changed-only): Compiler, Formats, Recipes, CLI & MCP
# ---------------------------------------------------------------------------


def test_delta_compiler_formats_cli_recipes_and_mcp(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("FARAMIR_NO_DOTENV", "1")
    cfg_path, app_cfg, _ = _seed_sqlite_for_trust(tmp_path)

    with build_db_container(app_cfg) as db:
        # Missing change_repo raises clean ValueError (never silently dumps unchanged rows)
        no_change_compiler = MentionCompiler(db.mention_repo)
        delta_recipe = CompileRecipe(
            name="price-drops",
            format=CompileFormat.RSS,
            filters=CompileFilter(
                source_ids=("shop-watch",),
                changed_only=True,
                change_event_types=(ChangeEventType.CHANGED,),
            ),
            output_filename="price-drops.rss",
        )
        with pytest.raises(ValueError, match="ChangeEventRepository"):
            no_change_compiler.preview(delta_recipe)

        # Latest run only changed k1 (not k2) -> delta dataset has ONLY k1
        compiler = MentionCompiler(
            db.mention_repo,
            change_repo=db.change_repo,
            run_repo=db.run_repo,
        )
        dataset = compiler.preview(delta_recipe)
        assert len(dataset.rows) == 1
        assert dataset.rows[0]["title"] == "Keychron Q1 Pro"

        # Export clean .rss, .json, and .xlsx delta artifacts
        rss_path = tmp_path / "delta.rss"
        write_compiled_dataset(dataset, delta_recipe, rss_path)
        rss_root = ET.fromstring(rss_path.read_text(encoding="utf-8"))
        assert len(rss_root.findall("./channel/item")) == 1

        json_recipe = delta_recipe.model_copy(update={"format": CompileFormat.JSON})
        json_path = tmp_path / "delta.json"
        write_compiled_dataset(dataset, json_recipe, json_path)
        parsed_json = json.loads(json_path.read_text(encoding="utf-8"))
        assert len(parsed_json) == 1
        assert parsed_json[0]["title"] == "Keychron Q1 Pro"

        xlsx_recipe = delta_recipe.model_copy(update={"format": CompileFormat.XLSX})
        xlsx_path = tmp_path / "delta.xlsx"
        write_compiled_dataset(dataset, xlsx_recipe, xlsx_path)
        wb = openpyxl.load_workbook(xlsx_path)
        ws = wb.active
        assert ws is not None
        assert ws.max_row == 2  # 1 header + 1 changed row
        wb.close()

        # Recipe YAML round-trip preserves changed_only and change_event_types
        save_recipe(recipes_dir_for_config(cfg_path), delta_recipe)
        loaded = load_recipe(recipes_dir_for_config(cfg_path), "price-drops")
        assert loaded.filters.changed_only is True
        assert loaded.filters.change_event_types == (ChangeEventType.CHANGED,)

        # MCP compile_export(changed_only=True) writes delta export cleanly
        service = FaramirMcpService(
            db, config_path=cfg_path, allow_writes=True, clock=lambda: _NOW
        )
        mcp_out = service.compile_export(
            source_id="shop-watch",
            format="json",
            changed_only=True,
        )
        assert mcp_out["item_count"] == 1
        assert Path(mcp_out["output_path"]).is_file()

    # CLI `faramir compile --changed-only --format rss`
    cli_rss = tmp_path / "cli_delta.rss"
    res_cli = _RUNNER.invoke(
        cli_mod.app,
        [
            "compile",
            "--config",
            str(cfg_path),
            "--sources",
            "shop-watch",
            "--changed-only",
            "--change-type",
            "changed",
            "--format",
            "rss",
            "--output",
            str(cli_rss),
            "--save-recipe",
            "cli-delta",
        ],
    )
    assert res_cli.exit_code == 0, res_cli.output
    assert "Compiled 1 row(s)" in res_cli.output
    assert len(ET.fromstring(cli_rss.read_text(encoding="utf-8")).findall("./channel/item")) == 1
    saved_cli = load_recipe(recipes_dir_for_config(cfg_path), "cli-delta")
    assert saved_cli.filters.changed_only is True
    assert saved_cli.filters.change_event_types == (ChangeEventType.CHANGED,)


# ---------------------------------------------------------------------------
# 5. Post-Run Auto-Delivery & Scheduler Cycle Digests
# ---------------------------------------------------------------------------


def test_source_config_validates_post_run_recipes_and_webhooks() -> None:
    with pytest.raises(ValidationError):
        SourceConfig(
            source_id="shop-watch",
            connector_type=ConnectorType.JSON_API,
            base_url="https://shop.example.com/api",
            post_run_recipes=("../escape",),
        )
    with pytest.raises(ValidationError):
        SourceConfig(
            source_id="shop-watch",
            connector_type=ConnectorType.JSON_API,
            base_url="https://shop.example.com/api",
            post_run_webhooks=("ftp://not-http.example.com/hook",),
        )


def test_post_run_recipes_webhooks_skip_gates_ssrf_and_fault_isolation(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cfg_path, app_cfg, _ = _seed_sqlite_for_trust(tmp_path)
    recipe = CompileRecipe(
        name="price-drops",
        format=CompileFormat.RSS,
        filters=CompileFilter(source_ids=("shop-watch",), changed_only=True),
        output_filename="price-drops.rss",
    )
    save_recipe(recipes_dir_for_config(cfg_path), recipe)

    with SqliteDatabase(app_cfg.database_url) as db:
        ensure_migrations_applied(db)
        mention_repo = SqliteMentionRepository(db)
        run_repo = SqliteRunRepository(db)
        sel_repo = SqliteSelectorRepository(db)
        q_repo = SqliteQuarantineRepository(db)
        change_repo = SqliteChangeEventRepository(db)
        latest_run = run_repo.get_latest_runs_by_source("shop-watch")["shop-watch"]

        def _make_container(
            *,
            webhook_client: httpx.Client | None = None,
            url_validator: Any = None,
        ) -> AppContainer:
            validator = DataContractValidator()
            sink = _SpyAlertSink()
            return AppContainer(
                config=app_cfg,
                pool=db,
                http_client=httpx.Client(),
                webhook_client=webhook_client,
                llm_client=None,
                registry=build_default_registry(),
                mention_repo=mention_repo,
                run_repo=run_repo,
                checkpoint_repo=SqliteCheckpointRepository(db),
                selector_repo=sel_repo,
                quarantine_repo=q_repo,
                http_cache=SqliteHttpCache(db),
                fetcher=None,  # type: ignore[arg-type]
                alert_sink=sink,
                validator=validator,
                fixture_runner=GoldenFixtureRunner(validator=validator),
                orchestrator=PipelineOrchestrator(
                    run_repo=run_repo,
                    mention_repo=mention_repo,
                    checkpoint_repo=SqliteCheckpointRepository(db),
                    quarantine_repo=q_repo,
                    contract_validator=validator,
                    normalizer=MentionNormalizer(),
                    deduplicator=TwoStageDeduplicator(mention_repo),
                    tagger=RuleBasedTagger(),
                    alert_sink=sink,
                    change_repo=change_repo,
                ),
                config_dir=tmp_path,
                change_repo=change_repo,
                url_validator=url_validator,
            )

        # 1) SSRF guard blocks 127.0.0.1 right before POSTing
        with pytest.raises(PolicyBlockedError, match="Blocked private"):
            post_json_webhook("http://127.0.0.1/internal-hook", {"event": "test"})

        # 2) Public webhook POSTs JSON with follow_redirects=False + recipe exports into exports/
        monkeypatch.setattr(
            socket,
            "getaddrinfo",
            lambda host, port, type=0: [
                (socket.AF_INET, socket.SOCK_STREAM, 6, "", ("93.184.216.34", int(port or 80)))
            ],
        )
        received_requests: list[tuple[httpx.Request, dict[str, Any]]] = []

        def _webhook_handler(req: httpx.Request) -> httpx.Response:
            received_requests.append((req, json.loads(req.content.decode("utf-8"))))
            return httpx.Response(200, text="ok")

        mock_webhook_client = httpx.Client(transport=httpx.MockTransport(_webhook_handler))
        src_with_delivery = SourceConfig(
            source_id="shop-watch",
            connector_type=ConnectorType.JSON_API,
            base_url="https://shop.example.com/products.json",
            post_run_recipes=("price-drops",),
            post_run_webhooks=("https://hooks.example.com/faramir",),
        )
        container = _make_container(webhook_client=mock_webhook_client)
        try:
            summary = dispatch_post_run_deliveries(
                cfg_path,
                app_cfg,
                src_with_delivery,
                latest_run,
                container,
                now=_NOW,
            )
            assert summary.skipped_reason is None
            assert summary.exported_files == ("price-drops.rss",)
            assert summary.webhooks_sent == 1
            assert summary.errors == ()

            exported_rss = tmp_path / "exports" / "price-drops.rss"
            assert exported_rss.is_file()
            assert (
                len(ET.fromstring(exported_rss.read_text(encoding="utf-8")).findall("./channel/item"))
                == 1
            )

            assert len(received_requests) == 1
            req, payload = received_requests[0]
            assert req.method == "POST"
            assert payload["event"] == "faramir.run.succeeded"
            assert payload["source_id"] == "shop-watch"
            assert payload["exported_files"] == ["price-drops.rss"]
            assert len(payload["changed_items"]) == 1
            assert payload["changed_items"][0]["delta_pct"] == -20.0

            # 3) Skip gate: QUARANTINED run -> skipped, 0 exports, 0 webhooks
            received_requests.clear()
            exported_rss.unlink()
            quar_run = latest_run.model_copy(update={"status": RunStatus.QUARANTINED})
            sum_quar = dispatch_post_run_deliveries(
                cfg_path, app_cfg, src_with_delivery, quar_run, container, now=_NOW
            )
            assert sum_quar.skipped_reason == "run_status_quarantined"
            assert not exported_rss.exists()
            assert received_requests == []

            # 4) Skip gate: HTTP 304 Not Modified no-op -> skipped
            noop_304 = latest_run.model_copy(
                update={"http_not_modified": 1, "items_upserted": 0}
            )
            sum_304 = dispatch_post_run_deliveries(
                cfg_path, app_cfg, src_with_delivery, noop_304, container, now=_NOW
            )
            assert sum_304.skipped_reason == "http_not_modified"
            assert not exported_rss.exists()
            assert received_requests == []

            # 5) Skip empty changed_only export when run had 0 changes
            empty_run = latest_run.model_copy(update={"run_id": uuid4()})
            sum_empty = dispatch_post_run_deliveries(
                cfg_path, app_cfg, src_with_delivery, empty_run, container, now=_NOW
            )
            assert sum_empty.exported_files == ()
            assert not exported_rss.exists()
            assert sum_empty.webhooks_sent == 1

            # 6) Fault isolation + credential redaction: broken recipe + 500 webhook
            bad_client = httpx.Client(
                transport=httpx.MockTransport(lambda req: httpx.Response(500, text="boom"))
            )
            src_bad = SourceConfig(
                source_id="shop-watch",
                connector_type=ConnectorType.JSON_API,
                base_url="https://shop.example.com/products.json",
                post_run_recipes=("nonexistent-recipe",),
                post_run_webhooks=(
                    "http://127.0.0.1/blocked",
                    "https://user:supersecret@hooks.example.com/fail?token=tok123",
                ),
            )
            sum_err = dispatch_post_run_deliveries(
                cfg_path,
                app_cfg,
                src_bad,
                latest_run,
                container,
                webhook_client=bad_client,
                now=_NOW,
            )
            assert sum_err.webhooks_sent == 0
            assert len(sum_err.errors) == 3
            joined_errs = " ".join(sum_err.errors)
            assert "supersecret" not in joined_errs
            assert "tok123" not in joined_errs
            bad_client.close()

            # Verify run_single_source preserves SUCCEEDED status despite delivery error
            class _OkOrch:
                def run_source(self, **kwargs: Any) -> ScrapeRun:
                    return latest_run

            container.orchestrator = _OkOrch()  # type: ignore[assignment]
            container.webhook_client = httpx.Client(
                transport=httpx.MockTransport(lambda req: httpx.Response(503, text="down"))
            )
            run_out = run_single_source(container, src_bad)
            assert run_out.status == RunStatus.SUCCEEDED
            assert run_out.run_meta.get("post_run_errors")
        finally:
            container.http_client.close()
            if container.webhook_client is not None:
                container.webhook_client.close()
            mock_webhook_client.close()


def test_scheduler_cycle_digest_toggle_and_aggregation(tmp_path: Path) -> None:
    src_a = SourceConfig(
        source_id="src-alpha",
        connector_type=ConnectorType.JSON_API,
        base_url="https://alpha.example.com/api",
    )
    src_b = SourceConfig(
        source_id="src-beta",
        connector_type=ConnectorType.RSS_ATOM,
        base_url="https://beta.example.com/feed.xml",
    )
    db_path = tmp_path / "sched.db"
    db_url = f"sqlite:///{db_path.as_posix()}"

    def _run_with_digest(cycle_digest: bool) -> list[HealthAlert]:
        cfg = AppConfig(
            database_url=db_url,
            schedule_interval_minutes=60,
            cycle_digest=cycle_digest,
            sources=(src_a, src_b),
        )
        sink = _SpyAlertSink()
        with SqliteDatabase(db_url) as db:
            run_sqlite_migrations(db, _SQLITE_MIGRATIONS)
            m_repo = SqliteMentionRepository(db)
            r_repo = SqliteRunRepository(db)
            c_repo = SqliteCheckpointRepository(db)
            q_repo = SqliteQuarantineRepository(db)
            s_repo = SqliteSelectorRepository(db)
            validator = DataContractValidator()
            container = AppContainer(
                config=cfg,
                pool=db,
                http_client=httpx.Client(),
                webhook_client=None,
                llm_client=None,
                registry=build_default_registry(),
                mention_repo=m_repo,
                run_repo=r_repo,
                checkpoint_repo=c_repo,
                selector_repo=s_repo,
                quarantine_repo=q_repo,
                http_cache=SqliteHttpCache(db),
                fetcher=None,  # type: ignore[arg-type]
                alert_sink=sink,
                validator=validator,
                fixture_runner=GoldenFixtureRunner(validator=validator),
                orchestrator=PipelineOrchestrator(
                    run_repo=r_repo,
                    mention_repo=m_repo,
                    checkpoint_repo=c_repo,
                    quarantine_repo=q_repo,
                    contract_validator=validator,
                    normalizer=MentionNormalizer(),
                    deduplicator=TwoStageDeduplicator(m_repo),
                    tagger=RuleBasedTagger(),
                    alert_sink=sink,
                ),
            )
            try:

                def _fake_runner(_c: AppContainer, src: SourceConfig) -> ScrapeRun:
                    if src.source_id == "src-alpha":
                        return ScrapeRun(
                            run_id=uuid4(),
                            source_id=src.source_id,
                            connector_type=src.connector_type,
                            selector_version="1.0.0+11111111",
                            status=RunStatus.SUCCEEDED,
                            started_at=_NOW,
                            finished_at=_NOW,
                            items_fetched=10,
                            items_upserted=4,
                            run_meta={
                                "changes_added": 2,
                                "changes_changed": 1,
                                "changes_removed": 0,
                            },
                        )
                    return ScrapeRun(
                        run_id=uuid4(),
                        source_id=src.source_id,
                        connector_type=src.connector_type,
                        selector_version="1.0.0+11111111",
                        status=RunStatus.SUCCEEDED,
                        started_at=_NOW,
                        finished_at=_NOW,
                        items_fetched=0,
                        items_upserted=0,
                        http_not_modified=1,
                    )

                sched = SourceScheduler(container, source_runner=_fake_runner)
                sched.run_cycle()
                # Empty cycle never spams
                sched.run_cycle(sources=())
            finally:
                container.http_client.close()
        return sink.alerts

    # Legacy behavior (cycle_digest=False): 0 digest alerts
    assert _run_with_digest(False) == []

    # Enabled (cycle_digest=True): ONE concise aggregated alert
    alerts = _run_with_digest(True)
    assert len(alerts) == 1
    digest = alerts[0]
    assert digest.source_id == "faramir-cycle"
    assert digest.severity == AlertSeverity.INFO
    assert digest.details["sources_run"] == 2
    assert digest.details["succeeded"] == 1
    assert digest.details["not_modified"] == 1
    assert digest.details["items_upserted"] == 4
    assert digest.details["changes_added"] == 2
    assert digest.details["changes_changed"] == 1


# ---------------------------------------------------------------------------
# 6. v0.5.0 Polish: Populated-First Fill Rates, Empty Tag Filter, Command Center & Config
# ---------------------------------------------------------------------------


def test_v050_fill_rate_ordering_populated_first_in_console_and_tui(tmp_path: Path) -> None:
    from faramir.interfaces.console import _format_fill_rates as console_format_fill_rates
    from faramir.interfaces.tui.app import _format_fill_rates as tui_format_fill_rates

    rates = {
        "availability": 0.0,
        "currency": 0.0,
        "image_url": 0.0,
        "sku": 0.0,
        "price": 1.0,
        "title": 1.0,
        "url": 1.0,
        "brand": 0.5,
    }
    assert console_format_fill_rates(rates, max_fields=3) == "price 100%, title 100%, url 100%, +5"
    assert (
        console_format_fill_rates(rates, max_fields=6)
        == "price 100%, title 100%, url 100%, brand 50%, availability 0%, currency 0%, +2"
    )
    assert (
        tui_format_fill_rates(rates, max_fields=6)
        == "price 100%, title 100%, url 100%, brand 50%, availability 0%, currency 0%, +2"
    )

    # Verify rendered CLI status output and TUI Inspector both put populated fields first
    row = SourceStatusRow(
        source_id="shop-watch",
        connector="json_api",
        last_status="succeeded",
        last_run="2026-12-27 12:00 UTC",
        mentions=5,
        active_selector="1.0.0+11111111",
        pending_quarantine=0,
        items_fetched=5,
        field_fill_rates=rates,
    )
    buf = io.StringIO()
    render_status_dashboard(
        [row],
        rich_enabled=True,
        console=Console(file=buf, safe_box=True, no_color=True, width=160),
    )
    rendered_cli = buf.getvalue()
    assert "price 100%, title 100%, url 100%" in rendered_cli
    assert "availability 0%" not in rendered_cli

    cfg_path, app_cfg, db_path = _write_sqlite_workspace(tmp_path)
    with SqliteDatabase(app_cfg.database_url) as db:
        run_sqlite_migrations(db, _SQLITE_MIGRATIONS)
        SqliteRunRepository(db).create_run(
            ScrapeRun(
                run_id=uuid4(),
                source_id="shop-watch",
                connector_type=ConnectorType.JSON_API,
                selector_version="1.0.0+11111111",
                status=RunStatus.SUCCEEDED,
                started_at=_NOW,
                finished_at=_NOW,
                items_fetched=5,
                items_upserted=5,
                null_rates={k: round(1.0 - v, 4) for k, v in rates.items()},
                contract_passed=True,
            )
        )
    assert db_path.is_file()

    async def _check_tui() -> None:
        app = FaramirTuiApp(config_path=cfg_path, config=app_cfg, environ={})
        async with app.run_test(size=(120, 36), notifications=True) as pilot:
            await pilot.pause()
            inspector_text = str(app.query_one("#inspector-content", Static).content)
            assert "Fill Rate:" in inspector_text
            price_pos = inspector_text.index("price 100%")
            title_pos = inspector_text.index("title 100%")
            avail_pos = inspector_text.index("availability 0%")
            assert price_pos < title_pos < avail_pos

    asyncio.run(_check_tui())


def test_v050_tui_empty_tag_select_disabled_and_reenables_when_tags_exist(
    tmp_path: Path,
) -> None:
    from textual.widgets import Select

    cfg_path, app_cfg, _ = _write_sqlite_workspace(tmp_path)
    run_id = uuid4()
    with SqliteDatabase(app_cfg.database_url) as db:
        run_sqlite_migrations(db, _SQLITE_MIGRATIONS)
        SqliteRunRepository(db).create_run(
            ScrapeRun(
                run_id=run_id,
                source_id="shop-watch",
                connector_type=ConnectorType.JSON_API,
                selector_version="1.0.0+11111111",
                status=RunStatus.SUCCEEDED,
                started_at=_NOW,
                finished_at=_NOW,
                items_fetched=1,
                items_upserted=1,
                contract_passed=True,
            )
        )
        SqliteMentionRepository(db).upsert_batch(
            [
                Mention(
                    source_id="shop-watch",
                    external_id="untagged-1",
                    canonical_url="https://shop.example.com/p/untagged-1",
                    published_at=_NOW,
                    fetched_at=_NOW,
                    title="Untagged Keyboard",
                    body="No tags assigned yet.",
                    tags=(),
                    content_hash="c" * 64,
                    simhash=333,
                    selector_version="1.0.0+11111111",
                )
            ],
            run_id,
        )

    async def _run() -> None:
        app = FaramirTuiApp(config_path=cfg_path, config=app_cfg, environ={})
        async with app.run_test(size=(120, 36), notifications=True) as pilot:
            await pilot.pause()
            tag_select = app.query_one("#mentions-tag-select", Select)
            assert tag_select.disabled is True
            assert tag_select.value == ""
            labels = [str(label) for label, _ in tag_select._options]
            assert labels == ["#All (0 tags)"]

            # Clearing filters with 0 tags must never raise InvalidSelectValueError
            app.action_clear_filters()
            await pilot.pause()
            assert tag_select.disabled is True
            assert tag_select.value == ""

            # Insert a tagged mention into SQLite and refresh -> Select auto re-enables
            assert app._db is not None
            app._db.mention_repo.upsert_batch(
                [
                    Mention(
                        source_id="shop-watch",
                        external_id="tagged-2",
                        canonical_url="https://shop.example.com/p/tagged-2",
                        published_at=_NOW + timedelta(minutes=1),
                        fetched_at=_NOW + timedelta(minutes=1),
                        title="Discounted Keyboard",
                        body="Price drop alert",
                        tags=("pricing",),
                        content_hash="d" * 64,
                        simhash=444,
                        selector_version="1.0.0+11111111",
                    )
                ],
                run_id,
            )
            app._refresh_all_panels()
            await pilot.pause()

            assert tag_select.disabled is False
            reloaded_labels = [str(label) for label, _ in tag_select._options]
            assert reloaded_labels == ["#All", "#pricing"]
            tag_select.value = "pricing"
            await pilot.pause()
            assert app.query_one("#mentions-table", DataTable).row_count == 1

    asyncio.run(_run())


def test_v050_command_center_complete_self_documenting_and_valid_callbacks(
    tmp_path: Path,
) -> None:
    from faramir.interfaces.tui.commands import FaramirCommandProvider, _TuiCommandHost

    cfg_path, app_cfg, _ = _write_sqlite_workspace(tmp_path)

    async def _run() -> None:
        app = FaramirTuiApp(config_path=cfg_path, config=app_cfg, environ={})
        async with app.run_test(size=(120, 36), notifications=True) as pilot:
            await pilot.pause()
            assert isinstance(app, _TuiCommandHost)

            provider = FaramirCommandProvider(app.screen)
            entries = provider._entries()
            labels = {label for label, _, _ in entries}

            expected_labels = {
                "Panel 1: Status",
                "Panel 2: Sources",
                "Panel 3: Mentions",
                "Panel 4: Quarantine",
                "Add site URL",
                "Run selected source",
                "Run all sources",
                "Remove selected source",
                "Cycle Auto-Heal mode",
                "View Changes history",
                "Rollback active selector",
                "Filter mentions to selected source",
                "Compile Studio",
                "Export filtered mentions",
                "Search mentions",
                "Clear mention filters",
                "Heal selected batch",
                "Cancel active job",
                "Configure BYOK LLM / API Key",
                "Edit config.yaml",
                "Reload workspace & config",
                "Quit Faramir",
            }
            assert labels == expected_labels

            for label, help_text, callback in entries:
                assert len(help_text) >= 45, f"Help text too terse for {label!r}: {help_text!r}"
                assert "(" in help_text and help_text.endswith(")"), (
                    f"Missing shortcut hint in help text for {label!r}: {help_text!r}"
                )
                assert callable(callback), f"Non-callable callback for {label!r}"
                owner = getattr(callback, "__self__", None)
                method_name = getattr(callback, "__name__", "")
                if owner is not None:
                    assert owner is app
                    assert callable(getattr(FaramirTuiApp, method_name))

            # Verify every method declared on _TuiCommandHost exists on FaramirTuiApp
            for proto_attr in (
                "action_focus_pane",
                "action_add_source",
                "action_run_selected",
                "action_run_all",
                "action_remove_selected",
                "action_cycle_auto_heal",
                "action_view_changes",
                "action_rollback_selector",
                "action_filter_selected_source",
                "action_compile_studio",
                "action_export_mentions",
                "action_focus_search",
                "action_clear_filters",
                "action_heal_selected",
                "action_cancel_active_job",
                "action_configure_llm",
                "action_edit_config",
                "action_reload_config",
                "exit",
            ):
                assert callable(getattr(FaramirTuiApp, proto_attr))

            # Verify discover() and help-text fuzzy search both yield helpful hits
            discovered = [hit async for hit in provider.discover()]
            assert len(discovered) == len(expected_labels)
            price_hits = [hit async for hit in provider.search("price drops")]
            assert any(
                "View Changes history" in str(hit.text or hit.prompt) for hit in price_hits
            )

    asyncio.run(_run())


def test_v050_config_example_yaml_loads_cleanly() -> None:
    from faramir.domain.enums import HttpProfile
    from faramir.domain.schemas import ExtractionPreset

    example_path = _REPO_ROOT / "config.example.yaml"
    cfg = load_app_config(example_path, environ={})
    assert cfg.cycle_digest is False
    assert len(cfg.sources) == 4
    connectors = {src.connector_type for src in cfg.sources}
    assert connectors == {
        ConnectorType.DISCOURSE,
        ConnectorType.HACKER_NEWS,
        ConnectorType.RSS_ATOM,
        ConnectorType.STATIC_HTML,
    }
    by_id = {src.source_id: src for src in cfg.sources}
    prod = by_id["product-directory"]
    assert prod.preset == ExtractionPreset.PRODUCT
    assert prod.http_profile == HttpProfile.BROWSER
    assert prod.allow_browser_fallback is False
    assert prod.auto_heal == AutoHealMode.DETERMINISTIC
    assert len(prod.alert_rules) == 1

    raw_text = example_path.read_text(encoding="utf-8")
    for documented_opt in (
        "alert_apprise_urls",
        "post_run_recipes",
        "post_run_webhooks",
        "json_api",
    ):
        assert documented_opt in raw_text

