from __future__ import annotations

import ast
import asyncio
import builtins
import logging
import os
import subprocess
import sys
import threading
from collections.abc import Collection, Mapping, Sequence
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import TracebackType
from typing import Any
from uuid import uuid4

import pytest
from dotenv import dotenv_values
from textual.command import CommandPalette
from textual.containers import Vertical
from textual.content import Content
from textual.pilot import Pilot
from textual.widgets import (
    Button,
    Checkbox,
    DataTable,
    Footer,
    Input,
    OptionList,
    Select,
    SelectionList,
    Static,
)
from textual.worker import WorkerCancelled
from typer.testing import CliRunner

from faramir.connectors.discovery import DiscoveryPreview
from faramir.domain import (
    AlertSeverity,
    ConnectorType,
    ContractViolation,
    Mention,
    QuarantinedBatch,
    QuarantineStatus,
    RawMention,
    RunStatus,
    ScrapeRun,
)
from faramir.domain.cancellation import CancellationToken
from faramir.domain.enums import LlmErrorCategory
from faramir.domain.healing import LlmDiagnostic, LlmProbeResult
from faramir.domain.schemas import (
    ExtractionFieldSpec,
    ExtractionFieldType,
    ExtractionPreset,
    PresetSuggestion,
)
from faramir.healing.loop import HealOutcome
from faramir.infrastructure.config import AppConfig, load_app_config
from faramir.infrastructure.db.sqlite import (
    SqliteDatabase,
    SqliteMentionRepository,
    SqliteQuarantineRepository,
    SqliteRunRepository,
)
from faramir.infrastructure.llm import LlmModelListResult
from faramir.interfaces import cli as cli_mod
from faramir.interfaces.bootstrap import (
    ensure_migrations_applied,
    remove_source_from_config,
    save_llm_env_settings,
)
from faramir.interfaces.tui.app import FaramirTuiApp
from faramir.interfaces.tui.compile_modal import CompileStudioModal
from faramir.interfaces.tui.modals import (
    AddSourceModal,
    ConfirmRemoveModal,
    DiscoveryServiceLike,
    ExportMentionsModal,
    LlmSettingsModal,
    ModelPickerModal,
)

_REPO_ROOT = Path(__file__).resolve().parents[2]
_RUNNER = CliRunner()
_NOW = datetime(2026, 12, 14, 10, 0, tzinfo=UTC)


async def _settle_workers(
    pilot: Pilot[Any],
    app: FaramirTuiApp,
    *,
    allow_cancelled: bool = False,
) -> None:
    """Drain queued UI messages so workers launch, then await all active workers.

    When ``allow_cancelled=True``, ``WorkerCancelled`` from intentionally superseded
    ``exclusive=True`` workers or dismissed modals is ignored while continuing to wait
    for every remaining replacement worker to finish. ``WorkerFailed`` and all other
    exceptions always propagate immediately.
    """
    while True:
        await pilot.pause()
        active_workers = list(app.workers)
        if not active_workers:
            await pilot.pause()
            await pilot.pause()
            if not list(app.workers):
                return
            continue
        for worker in active_workers:
            try:
                await worker.wait()
            except WorkerCancelled:
                if not allow_cancelled:
                    raise


def _write_sqlite_config(tmp_path: Path) -> tuple[Path, AppConfig, Path]:
    db_path = tmp_path / "faramir.db"
    db_url = f"sqlite:///{db_path.as_posix()}"
    config_path = tmp_path / "config.yaml"
    config_path.write_text(
        "# Faramir test config header comment\n"
        f'database_url: "${{DATABASE_URL:-{db_url}}}"\n'
        "schedule_interval_minutes: 360\n"
        'user_agent: "FaramirTest/0.1"\n'
        "default_rate_limit_seconds: 0.1\n"
        "# Configured public sources\n"
        "sources:\n"
        "  - source_id: eng-feed\n"
        "    connector_type: rss_atom\n"
        '    base_url: "https://blog.example.com/feed.xml"\n'
        "    keywords: []\n"
        "    require_keyword_match: false\n",
        encoding="utf-8",
    )
    app_config = load_app_config(config_path, environ={})
    return config_path, app_config, db_path


def _seed_sample_data(db_path: Path) -> None:
    db_url = f"sqlite:///{db_path.as_posix()}"
    with SqliteDatabase(db_url) as db:
        ensure_migrations_applied(db)
        run_repo = SqliteRunRepository(db)
        mention_repo = SqliteMentionRepository(db)
        quarantine_repo = SqliteQuarantineRepository(db)

        run_id = uuid4()
        run_repo.create_run(
            ScrapeRun(
                run_id=run_id,
                source_id="eng-feed",
                connector_type=ConnectorType.RSS_ATOM,
                selector_version="1.0.0+deadbeef",
                started_at=_NOW,
                finished_at=_NOW,
                status=RunStatus.SUCCEEDED,
                items_fetched=2,
                items_upserted=2,
            )
        )

        mentions = (
            Mention(
                source_id="eng-feed",
                external_id="m-1",
                canonical_url="https://blog.example.com/posts/postgres-17",
                author_handle="alice",
                published_at=_NOW + timedelta(minutes=5),
                fetched_at=_NOW + timedelta(minutes=5),
                title="[RFC] Postgres 17 indexing notes [/url] [bold]",
                body="Deep dive on Postgres 17 vacuuming and [bracketed] benchmarks.",
                tags=("bug_report", "postgres"),
                rating=4.5,
                content_hash="a" * 64,
                simhash=123456,
                selector_version="1.0.0+deadbeef",
            ),
            Mention(
                source_id="eng-feed",
                external_id="m-2",
                canonical_url="https://blog.example.com/posts/sqlite-wal",
                author_handle="bob",
                published_at=_NOW,
                fetched_at=_NOW,
                title="SQLite WAL mode tips",
                body="Local-first storage with WAL keeps reads fast.",
                tags=(),
                content_hash="b" * 64,
                simhash=654321,
                selector_version="1.0.0+deadbeef",
            ),
        )
        mention_repo.upsert_batch(mentions, run_id)

        quarantine_repo.save_batch(
            QuarantinedBatch(
                batch_id=uuid4(),
                run_id=run_id,
                source_id="eng-feed",
                selector_version="1.0.0+deadbeef",
                status=QuarantineStatus.PENDING_REVIEW,
                item_count=0,
                violations=(
                    ContractViolation(
                        rule_name="min_items",
                        message="Expected >= 1 item [strict] but parsed 0 [/tag]",
                        severity=AlertSeverity.CRITICAL,
                    ),
                ),
                source_url="https://blog.example.com/feed.xml",
                content_type="application/rss+xml",
                raw_payload="<rss><secret-raw-payload-sentinel>NEVER_RENDER</secret-raw-payload-sentinel></rss>",
                raw_payload_truncated=False,
                dom_snippet="<div>DOM_SNIPPET_NEVER_RENDER</div>",
                created_at=_NOW,
            )
        )


class _FakeDiscoveryService:
    def __init__(self, preview: DiscoveryPreview) -> None:
        self._preview = preview
        self.calls: list[dict[str, Any]] = []

    def discover(
        self,
        url: str,
        *,
        source_id: str | None = None,
        existing_source_ids: Collection[str] = (),
        keywords: Sequence[str] = (),
        preset: ExtractionPreset = ExtractionPreset.MENTION,
        fields: Sequence[ExtractionFieldSpec] = (),
        allow_browser_fallback: bool = False,
        crawl_details: bool = False,
    ) -> DiscoveryPreview:
        self.calls.append(
            {
                "url": url,
                "source_id": source_id,
                "existing_source_ids": tuple(existing_source_ids),
                "keywords": tuple(keywords),
                "preset": preset,
                "fields": tuple(fields),
                "allow_browser_fallback": allow_browser_fallback,
                "crawl_details": crawl_details,
            }
        )
        return self._preview


class _FakeDiscoveryContext:
    def __init__(self, service: DiscoveryServiceLike) -> None:
        self.service = service
        self.closed = False

    def __enter__(self) -> _FakeDiscoveryContext:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        self.closed = True


def test_tui_mount_multipane_inspector_search_export_and_quarantine(tmp_path: Path) -> None:
    config_path, app_config, db_path = _write_sqlite_config(tmp_path)

    async def _run() -> None:
        # 1) Fresh DB startup auto-migration works with zero missing-table crashes.
        fresh_app = FaramirTuiApp(config_path=config_path, config=app_config, environ={})
        async with fresh_app.run_test(size=(130, 40), notifications=True) as pilot:
            await pilot.pause()
            sources_table = fresh_app.query_one("#sources-table", DataTable)
            assert sources_table.row_count == 1
            assert fresh_app.query_one("#quarantine-empty", Static).display is True
        assert db_path.is_file()

        # 2) Seed runs, mentions (with markup-like brackets), and quarantined batch.
        _seed_sample_data(db_path)

        app = FaramirTuiApp(config_path=config_path, config=app_config, environ={})
        async with app.run_test(size=(130, 40), notifications=True) as pilot:
            await pilot.pause()

            # Status strip, border counters, Activity Log, and visible docked Footer
            status_text = str(app.query_one("#status-line", Static).content)
            assert "faramir" in status_text
            assert "sqlite" in status_text
            assert "1 src" in status_text
            assert "2 items" in status_text
            assert "1 quar" in status_text

            assert app.query_one("#pane-sources", Vertical).border_subtitle == "1 of 1"
            assert app.query_one("#pane-mentions", Vertical).border_subtitle == "1 of 2"
            assert app.query_one("#pane-quarantine", Vertical).border_subtitle == "1 of 1"

            log_text = str(app.query_one("#activity-log", Static).content)
            assert "loaded config.yaml" in log_text

            footer = app.query_one(Footer)
            assert footer.display is True
            assert footer.region.height >= 1

            # Initially focused on [2] Sources -> Inspector shows Source Detail
            inspector = app.query_one("#inspector-content", Static)
            assert isinstance(inspector.content, Content)
            assert "https://blog.example.com/feed.xml" in str(inspector.content)
            assert "eng-feed" in str(app.query_one("#pane-inspector", Vertical).border_title)

            # Press `1` -> [1] Status Overview
            await pilot.press("1")
            await pilot.pause()
            assert "Faramir Workspace Overview" in str(inspector.content)

            # Press `3` -> [3] Mentions Reader renders Content safely with bracket literals
            await pilot.press("3")
            await pilot.pause()
            mentions_table = app.query_one("#mentions-table", DataTable)
            assert mentions_table.row_count == 2
            assert isinstance(inspector.content, Content)
            reading_text = str(inspector.content)
            assert "[RFC] Postgres 17 indexing notes [/url] [bold]" in reading_text
            assert "https://blog.example.com/posts/postgres-17" in reading_text
            assert "Deep dive on Postgres 17 vacuuming" in reading_text

            # Press `/` to focus search input, type query without triggering `q` or `1`
            await pilot.press("slash")
            await pilot.pause()
            assert isinstance(app.focused, Input)
            await pilot.press("s", "q", "l", "i", "t", "e")
            await pilot.pause(0.25)
            await _settle_workers(pilot, app)
            assert app.is_running
            assert mentions_table.row_count == 1
            assert app.query_one("#pane-mentions", Vertical).border_subtitle == "1 of 1"
            assert "SQLite WAL mode tips" in str(inspector.content)

            # Escape returns focus to mentions table; `x` opens Export modal
            await pilot.press("escape")
            await pilot.pause()
            assert mentions_table.has_focus
            await pilot.press("x")
            await pilot.pause()
            assert isinstance(app.screen, ExportMentionsModal)
            export_path = tmp_path / "filtered_out.jsonl"
            app.screen.query_one("#export-path-input", Input).value = str(export_path)
            await pilot.click("#btn-export")
            await _settle_workers(pilot, app)
            assert export_path.is_file()
            assert "SQLite WAL mode tips" in export_path.read_text(encoding="utf-8")

            # Press `4` -> [4] Quarantine Inspector displays violations, NEVER raw_payload/dom
            await pilot.press("4")
            await pilot.pause()
            quarantine_table = app.query_one("#quarantine-table", DataTable)
            assert quarantine_table.row_count == 1
            assert isinstance(inspector.content, Content)
            violations_text = str(inspector.content)
            assert "min_items" in violations_text
            assert "Expected >= 1 item [strict]" in violations_text
            assert "NEVER_RENDER" not in violations_text
            assert "DOM_SNIPPET_NEVER_RENDER" not in violations_text

    asyncio.run(_run())


def test_tui_mouse_navigation_focus_escape_and_command_palette(tmp_path: Path) -> None:
    config_path, app_config, db_path = _write_sqlite_config(tmp_path)
    _seed_sample_data(db_path)

    async def _run() -> None:
        app = FaramirTuiApp(config_path=config_path, config=app_config, environ={})
        async with app.run_test(size=(130, 40), notifications=True) as pilot:
            await pilot.pause()

            # 1) Click panels directly to switch active focus & green highlight
            await pilot.click("#pane-mentions")
            await pilot.pause()
            assert app.query_one("#pane-mentions", Vertical).has_class("active-pane")

            await pilot.click("#pane-quarantine")
            await pilot.pause()
            assert app.query_one("#pane-quarantine", Vertical).has_class("active-pane")

            await pilot.click("#pane-sources")
            await pilot.pause()
            assert app.query_one("#pane-sources", Vertical).has_class("active-pane")

            # 2) Press `?` to open floating Command Palette, then Esc closes it cleanly
            await pilot.press("question_mark")
            await pilot.pause()
            assert len(app.screen_stack) > 1
            assert isinstance(app.screen, CommandPalette)
            await pilot.press("escape")
            await pilot.pause()
            assert len(app.screen_stack) == 1

            # 3) Zero focus trap: focus `#mentions-search`, press Esc -> focus returns to table
            await pilot.press("3")
            await pilot.pause()
            search_input = app.query_one("#mentions-search", Input)
            search_input.focus()
            await pilot.pause()
            assert isinstance(app.focused, Input)

            await pilot.press("escape")
            await pilot.pause()
            assert app.query_one("#mentions-table", DataTable).has_focus

            # Single-digit shortcut `4` works immediately after Esc
            await pilot.press("4")
            await pilot.pause()
            assert app.query_one("#pane-quarantine", Vertical).has_class("active-pane")

            # 4) Re-focus search input and click `#pane-quarantine` directly
            search_input.focus()
            await pilot.pause()
            assert isinstance(app.focused, Input)
            await pilot.click("#pane-quarantine")
            await pilot.pause()
            assert app.query_one("#pane-quarantine", Vertical).has_class("active-pane")

            # 5) Command Palette works from inside `#mentions-search` via Ctrl+P and Ctrl+K
            search_input.focus()
            await pilot.pause()
            await pilot.press("ctrl+p")
            await pilot.pause()
            assert len(app.screen_stack) > 1
            assert isinstance(app.screen, CommandPalette)
            await pilot.press("escape")
            await pilot.pause()
            assert len(app.screen_stack) == 1

            search_input.focus()
            await pilot.pause()
            await pilot.press("ctrl+k")
            await pilot.pause()
            assert len(app.screen_stack) > 1
            assert isinstance(app.screen, CommandPalette)

    asyncio.run(_run())


def test_tui_dropdown_filters_source_enter_and_clear_button(tmp_path: Path) -> None:
    config_path, app_config, db_path = _write_sqlite_config(tmp_path)
    _seed_sample_data(db_path)

    async def _run() -> None:
        app = FaramirTuiApp(config_path=config_path, config=app_config, environ={})
        async with app.run_test(size=(130, 40), notifications=True) as pilot:
            await pilot.pause()

            # Press Enter on [2] Sources -> filters [3] Mentions to that source and focuses it
            await pilot.press("enter")
            await pilot.pause()
            source_select = app.query_one("#mentions-source-select", Select)
            assert source_select.value == "eng-feed"
            assert app.query_one("#pane-mentions", Vertical).has_class("active-pane")

            mentions_table = app.query_one("#mentions-table", DataTable)
            tag_select = app.query_one("#mentions-tag-select", Select)

            assert mentions_table.row_count == 2
            tag_values = [val for _, val in tag_select._options]
            source_values = [val for _, val in source_select._options]
            assert "bug_report" in tag_values
            assert "eng-feed" in source_values

            # Select `bug_report` from dropdown without typing
            tag_select.value = "bug_report"
            await pilot.pause()
            await pilot.pause()
            assert mentions_table.row_count == 1
            reading_text = str(app.query_one("#inspector-content", Static).content)
            assert "Postgres 17" in reading_text

            # Click `#btn-clear-filters` resets dropdowns and restores all mentions
            await pilot.click("#btn-clear-filters")
            await pilot.pause()
            assert tag_select.value == ""
            assert source_select.value == ""
            assert mentions_table.row_count == 2

    asyncio.run(_run())


def test_tui_remove_source_modal_and_config_helper(tmp_path: Path) -> None:
    db_path = tmp_path / "faramir.db"
    db_url = f"sqlite:///{db_path.as_posix()}"
    config_path = tmp_path / "config.yaml"
    config_path.write_text(
        "# Keep this top comment verbatim\n"
        f'database_url: "${{DATABASE_URL:-{db_url}}}"\n'
        "schedule_interval_minutes: 360\n"
        'user_agent: "FaramirTest/0.1"\n'
        "default_rate_limit_seconds: 0.1\n"
        "# Sources section comment\n"
        "sources:\n"
        "  - source_id: first-feed\n"
        "    connector_type: rss_atom\n"
        '    base_url: "https://first.example.com/feed.xml"\n'
        "    keywords: []\n"
        "    require_keyword_match: false\n"
        "\n"
        "  - source_id: second-feed\n"
        "    connector_type: rss_atom\n"
        '    base_url: "https://second.example.com/feed.xml"\n'
        "    keywords: []\n"
        "    require_keyword_match: false\n",
        encoding="utf-8",
    )
    app_config = load_app_config(config_path, environ={})

    async def _run() -> None:
        app = FaramirTuiApp(config_path=config_path, config=app_config, environ={})
        async with app.run_test(size=(130, 40), notifications=True) as pilot:
            await pilot.pause()
            sources_table = app.query_one("#sources-table", DataTable)
            assert sources_table.row_count == 2
            assert app.query_one("#pane-sources", Vertical).border_subtitle == "1 of 2"

            # Press `d` on Sources -> opens ConfirmRemoveModal
            await pilot.press("d")
            await pilot.pause()
            assert isinstance(app.screen, ConfirmRemoveModal)

            # Confirm removal -> worker edits config.yaml atomically and refreshes table
            await pilot.click("#btn-confirm-remove")
            await _settle_workers(pilot, app)

            assert not isinstance(app.screen, ConfirmRemoveModal)
            assert sources_table.row_count == 1
            assert "second-feed" in str(sources_table.get_row_at(0)[0])
            assert app.query_one("#pane-sources", Vertical).border_subtitle == "1 of 1"

            # Verify comments & env placeholder preserved verbatim on disk
            disk_text = config_path.read_text(encoding="utf-8")
            assert "# Keep this top comment verbatim" in disk_text
            assert f'database_url: "${{DATABASE_URL:-{db_url}}}"' in disk_text
            assert "first-feed" not in disk_text
            assert "second-feed" in disk_text

            # Remove the final remaining source -> normalizes cleanly to `sources: []`
            await pilot.press("d")
            await pilot.pause()
            assert isinstance(app.screen, ConfirmRemoveModal)
            await pilot.click("#btn-confirm-remove")
            await _settle_workers(pilot, app)

            assert sources_table.row_count == 0
            assert app.query_one("#pane-sources", Vertical).border_subtitle == "0 of 0"
            final_text = config_path.read_text(encoding="utf-8")
            assert "# Keep this top comment verbatim" in final_text
            assert "sources: []" in final_text
            assert load_app_config(config_path, environ={}).sources == ()

    asyncio.run(_run())

    with pytest.raises(ValueError, match="Unknown source_id"):
        remove_source_from_config(config_path=config_path, source_id="nonexistent")


def test_tui_add_source_modal_probes_and_saves_to_config(tmp_path: Path) -> None:
    config_path, app_config, _ = _write_sqlite_config(tmp_path)

    sample_mentions = tuple(
        RawMention(
            source_id="news-example-org",
            external_id=f"rss-{idx}",
            canonical_url=f"https://news.example.org/item-{idx}",
            author_handle=f"author{idx}",
            published_at=_NOW,
            fetched_at=_NOW,
            title=f"[News] Story {idx} [/raw]",
            body=f"Summary body {idx}",
            selector_version="1.0.0",
        )
        for idx in range(1, 4)
    )
    preview = DiscoveryPreview(
        source_id="news-example-org",
        connector_type=ConnectorType.RSS_ATOM,
        base_url="https://news.example.org/rss.xml",
        sample_mentions=sample_mentions,
        contract_passed=True,
        contract_violations=(),
    )
    fake_service = _FakeDiscoveryService(preview)
    contexts: list[_FakeDiscoveryContext] = []

    def _fake_discovery_factory(
        *,
        user_agent: str = "FaramirBot/0.1",
        default_rate_limit_seconds: float = 1.0,
        enable_llm: bool = True,
        environ: Mapping[str, str] | None = None,
        memory_dir: Path | None = None,
        allow_browser_fallback: bool = False,
    ) -> _FakeDiscoveryContext:
        ctx = _FakeDiscoveryContext(fake_service)
        contexts.append(ctx)
        return ctx

    async def _run() -> None:
        app = FaramirTuiApp(
            config_path=config_path,
            config=app_config,
            discovery_factory=_fake_discovery_factory,
            environ={},
        )
        async with app.run_test(size=(130, 40), notifications=True) as pilot:
            await pilot.pause()
            await pilot.press("a")
            await pilot.pause()
            assert isinstance(app.screen, AddSourceModal)

            url_input = app.screen.query_one("#add-url-input", Input)
            url_input.value = "https://news.example.org/rss.xml"
            app.screen.query_one("#add-keywords-input", Input).value = "postgres, rust"

            await pilot.click("#btn-probe")
            await _settle_workers(pilot, app)

            assert len(fake_service.calls) == 1
            assert fake_service.calls[0]["existing_source_ids"] == ("eng-feed",)
            assert fake_service.calls[0]["keywords"] == ("postgres", "rust")
            assert contexts and contexts[0].closed is True

            preview_table = app.screen.query_one("#add-preview-table", DataTable)
            assert preview_table.row_count == 3
            assert app.screen.query_one("#btn-save", Button).disabled is False

            await pilot.click("#btn-save")
            await _settle_workers(pilot, app)

            # Modal dismissed, config reloaded, and Sources table updated
            assert not isinstance(app.screen, AddSourceModal)
            sources_table = app.query_one("#sources-table", DataTable)
            assert sources_table.row_count == 2
            assert app.query_one("#pane-sources", Vertical).border_subtitle == "1 of 2"

        reloaded = load_app_config(config_path, environ={})
        source_ids = [s.source_id for s in reloaded.sources]
        assert source_ids == ["eng-feed", "news-example-org"]

    asyncio.run(_run())


def test_tui_quarantine_heal_without_llm_notifies_byok_env_vars(tmp_path: Path) -> None:
    config_path, app_config, db_path = _write_sqlite_config(tmp_path)
    _seed_sample_data(db_path)

    async def _run() -> None:
        app = FaramirTuiApp(
            config_path=config_path,
            config=app_config,
            environ={},
        )
        async with app.run_test(size=(130, 40), notifications=True) as pilot:
            await pilot.pause()
            await pilot.press("4")
            await pilot.pause()
            await pilot.press("h")
            await _settle_workers(pilot, app)

            joined = " ".join(app.recent_notifications)
            assert "FARAMIR_LLM_BASE_URL" in joined
            assert "FARAMIR_LLM_MODEL" in joined
            activity = str(app.query_one("#activity-log", Static).content)
            assert "FARAMIR_LLM_BASE_URL" in activity

    asyncio.run(_run())


def test_save_llm_env_settings_preserves_unrelated_entries_and_validates(tmp_path: Path) -> None:
    env_path = tmp_path / ".env"
    env_path.write_text(
        "# Keep this comment\n"
        'DATABASE_URL="postgresql://faramir:secret@db.internal:5432/faramir"\n'
        "# FARAMIR_LLM_BASE_URL=\n"
        "# FARAMIR_LLM_MODEL=\n"
        "# FARAMIR_LLM_API_KEY=\n",
        encoding="utf-8",
    )

    secret_key = "sk-live#test$VAR'quoted\\tail"
    save_llm_env_settings(
        env_path=env_path,
        base_url="https://openrouter.ai/api/v1",
        model="deepseek/deepseek-chat",
        api_key=secret_key,
    )

    raw_text = env_path.read_text(encoding="utf-8")
    assert "# Keep this comment" in raw_text
    assert 'DATABASE_URL="postgresql://faramir:secret@db.internal:5432/faramir"' in raw_text
    parsed = dotenv_values(env_path)
    assert parsed["FARAMIR_LLM_BASE_URL"] == "https://openrouter.ai/api/v1"
    assert parsed["FARAMIR_LLM_MODEL"] == "deepseek/deepseek-chat"
    assert parsed["FARAMIR_LLM_API_KEY"] == secret_key

    # Keep existing key when keep_existing_key=True
    save_llm_env_settings(
        env_path=env_path,
        base_url="https://api.openai.com/v1",
        model="gpt-4o-mini",
        api_key=None,
        keep_existing_key=True,
    )
    parsed_kept = dotenv_values(env_path)
    assert parsed_kept["FARAMIR_LLM_BASE_URL"] == "https://api.openai.com/v1"
    assert parsed_kept["FARAMIR_LLM_MODEL"] == "gpt-4o-mini"
    assert parsed_kept["FARAMIR_LLM_API_KEY"] == secret_key

    # Validation rejects non-http URLs, embedded credentials, and newline injection
    with pytest.raises(ValueError, match="http://"):
        save_llm_env_settings(env_path=env_path, base_url="ftp://bad.example", model="m")
    with pytest.raises(ValueError, match="username or password"):
        save_llm_env_settings(
            env_path=env_path, base_url="https://user:pass@api.example/v1", model="m"
        )
    with pytest.raises(ValueError, match="control characters"):
        save_llm_env_settings(
            env_path=env_path,
            base_url="https://api.openai.com/v1",
            model="gpt-4o-mini",
            api_key="sk-bad\nINJECTED=1",
        )

    # Clear unsets only FARAMIR_LLM_* keys while keeping DATABASE_URL intact
    save_llm_env_settings(env_path=env_path, clear=True)
    parsed_cleared = dotenv_values(env_path)
    assert parsed_cleared["DATABASE_URL"] == "postgresql://faramir:secret@db.internal:5432/faramir"
    assert "FARAMIR_LLM_BASE_URL" not in parsed_cleared
    assert "FARAMIR_LLM_MODEL" not in parsed_cleared
    assert "FARAMIR_LLM_API_KEY" not in parsed_cleared


def test_tui_llm_settings_modal_saves_masks_secret_and_clears(tmp_path: Path) -> None:
    config_path, app_config, _ = _write_sqlite_config(tmp_path)
    secret_key = "sk-super-secret-do-not-leak-999"

    async def _run() -> None:
        app = FaramirTuiApp(config_path=config_path, config=app_config, environ={})
        async with app.run_test(size=(130, 40), notifications=True) as pilot:
            await pilot.pause()
            await pilot.press("k")
            await pilot.pause()
            assert isinstance(app.screen, LlmSettingsModal)

            key_input = app.screen.query_one("#llm-api-key-input", Input)
            assert key_input.password is True

            app.screen.query_one("#llm-base-url-input", Input).value = "https://api.openai.com/v1"
            app.screen.query_one("#llm-model-input", Input).value = "gpt-4o-mini"
            key_input.value = secret_key

            await pilot.click("#btn-llm-save")
            await _settle_workers(pilot, app)

            assert not isinstance(app.screen, LlmSettingsModal)
            assert app._environ["FARAMIR_LLM_BASE_URL"] == "https://api.openai.com/v1"
            assert app._environ["FARAMIR_LLM_MODEL"] == "gpt-4o-mini"
            assert app._environ["FARAMIR_LLM_API_KEY"] == secret_key

            # Secret key must NEVER leak into Activity Log, notifications, or Overview
            activity_text = str(app.query_one("#activity-log", Static).content)
            notifications_text = " ".join(app.recent_notifications)
            assert secret_key not in activity_text
            assert secret_key not in notifications_text
            assert "gpt-4o-mini" in activity_text

            await pilot.press("1")
            await pilot.pause()
            overview_text = str(app.query_one("#inspector-content", Static).content)
            assert "gpt-4o-mini" in overview_text
            assert secret_key not in overview_text

            # Verify persisted to sibling .env
            env_path = tmp_path / ".env"
            assert env_path.is_file()
            assert dotenv_values(env_path)["FARAMIR_LLM_API_KEY"] == secret_key

            # Re-open modal and clear settings (requires 2nd-click confirmation when key exists)
            await pilot.press("k")
            await pilot.pause()
            assert isinstance(app.screen, LlmSettingsModal)
            await pilot.click("#btn-llm-clear")
            await pilot.pause(0.25)
            assert isinstance(app.screen, LlmSettingsModal)
            confirm_status = str(app.screen.query_one("#llm-status", Static).content)
            assert "Confirm: click Clear again" in confirm_status
            assert secret_key not in confirm_status
            await pilot.click("#btn-llm-clear")
            await _settle_workers(pilot, app)

            assert "FARAMIR_LLM_BASE_URL" not in app._environ
            assert "FARAMIR_LLM_MODEL" not in app._environ
            assert "FARAMIR_LLM_API_KEY" not in app._environ
            assert "FARAMIR_LLM_API_KEY" not in dotenv_values(env_path)

    asyncio.run(_run())


def test_tui_ctrl_v_pastes_system_clipboard_into_modal_and_search_inputs(tmp_path: Path) -> None:
    config_path, app_config, _ = _write_sqlite_config(tmp_path)
    clipboard_value = "https://blog.rust-lang.org/feed.xml\nextra-line-ignored"

    async def _run() -> None:
        app = FaramirTuiApp(
            config_path=config_path,
            config=app_config,
            environ={},
            clipboard_reader=lambda: clipboard_value,
        )
        async with app.run_test(size=(130, 40), notifications=True) as pilot:
            await pilot.pause()

            # 1) Paste into AddSourceModal URL input via Ctrl+V
            await pilot.press("a")
            await pilot.pause()
            assert isinstance(app.screen, AddSourceModal)
            await pilot.press("ctrl+v")
            await pilot.pause()
            url_input = app.screen.query_one("#add-url-input", Input)
            assert url_input.value == "https://blog.rust-lang.org/feed.xml"
            await pilot.press("escape")
            await pilot.pause()

            # 2) Paste into LlmSettingsModal masked API key input via Ctrl+V
            await pilot.press("k")
            await pilot.pause()
            assert isinstance(app.screen, LlmSettingsModal)
            key_input = app.screen.query_one("#llm-api-key-input", Input)
            key_input.focus()
            await pilot.pause()
            await pilot.press("ctrl+v")
            await pilot.pause()
            assert key_input.value == "https://blog.rust-lang.org/feed.xml"
            await pilot.press("escape")
            await pilot.pause()

            # 3) Paste into Mentions inline search input via Ctrl+V
            await pilot.press("3")
            await pilot.pause()
            await pilot.press("slash")
            await pilot.pause()
            await pilot.press("ctrl+v")
            await pilot.pause()
            assert (
                app.query_one("#mentions-search", Input).value
                == "https://blog.rust-lang.org/feed.xml"
            )

    asyncio.run(_run())


def test_tui_resize_from_narrow_to_wide_restores_two_column_layout(tmp_path: Path) -> None:
    config_path, app_config, _ = _write_sqlite_config(tmp_path)

    async def _run() -> None:
        app = FaramirTuiApp(config_path=config_path, config=app_config, environ={})
        async with app.run_test(size=(80, 30), notifications=True) as pilot:
            await pilot.pause()
            grid = app.query_one("#main-grid")
            left_col = app.query_one("#left-col")
            right_col = app.query_one("#right-col")

            assert grid.has_class("narrow")
            assert left_col.region.y < right_col.region.y

            # Enlarge terminal past breakpoint -> restores side-by-side 2-column layout
            await pilot.resize_terminal(140, 40)
            await pilot.pause()
            assert not grid.has_class("narrow")
            assert left_col.region.x < right_col.region.x
            assert left_col.region.y == right_col.region.y

            # Shrink back below breakpoint -> returns cleanly to stacked narrow layout
            await pilot.resize_terminal(80, 30)
            await pilot.pause()
            assert grid.has_class("narrow")
            assert left_col.region.y < right_col.region.y

    asyncio.run(_run())


def test_tui_edit_config_without_editor_shows_path_notification(tmp_path: Path) -> None:
    config_path, app_config, _ = _write_sqlite_config(tmp_path)

    async def _run() -> None:
        app = FaramirTuiApp(config_path=config_path, config=app_config, environ={})
        async with app.run_test(size=(130, 40), notifications=True) as pilot:
            await pilot.pause()
            await pilot.press("e")
            await pilot.pause()

            joined = " ".join(app.recent_notifications)
            assert str(config_path.resolve()) in joined
            assert "$EDITOR" in joined

    asyncio.run(_run())


def test_tui_logging_silencer_detaches_and_restores_stream_handlers(tmp_path: Path) -> None:
    config_path, app_config, _ = _write_sqlite_config(tmp_path)
    faramir_logger = logging.getLogger("faramir")
    sentinel_handler = logging.StreamHandler(sys.stderr)
    faramir_logger.addHandler(sentinel_handler)

    async def _run() -> None:
        app = FaramirTuiApp(config_path=config_path, config=app_config, environ={})
        async with app.run_test(size=(130, 40), notifications=True) as pilot:
            await pilot.pause()
            assert sentinel_handler not in faramir_logger.handlers
            logging.getLogger("faramir.test").warning("Background warning [test]")
            await pilot.pause()
            assert any("Background warning [test]" in msg for _, msg in app.log_buffer)
            assert any("Background warning [test]" in msg for msg in app.recent_notifications)
            assert "Background warning [test]" in str(
                app.query_one("#activity-log", Static).content
            )

        assert sentinel_handler in faramir_logger.handlers

    try:
        asyncio.run(_run())
    finally:
        if sentinel_handler in faramir_logger.handlers:
            faramir_logger.removeHandler(sentinel_handler)


def test_cli_ui_missing_textual_extra_prints_install_hint(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    config_path, _, _ = _write_sqlite_config(tmp_path)
    real_import = builtins.__import__

    def _blocking_import(
        name: str,
        globals: Mapping[str, object] | None = None,
        locals: Mapping[str, object] | None = None,
        fromlist: Sequence[str] = (),
        level: int = 0,
    ) -> Any:
        if name == "faramir.interfaces.tui.app" or name.startswith("textual"):
            raise ImportError("No module named 'textual'")
        return real_import(name, globals, locals, fromlist, level)

    monkeypatch.setattr(builtins, "__import__", _blocking_import)
    result = _RUNNER.invoke(cli_mod.app, ["ui", "--config", str(config_path)])
    assert result.exit_code == 1
    assert 'pip install "faramir-cli[tui]"' in result.stderr


def test_cli_ui_missing_config_prints_init_hint(tmp_path: Path) -> None:
    missing_cfg = tmp_path / "does-not-exist.yaml"
    result = _RUNNER.invoke(cli_mod.app, ["ui", "--config", str(missing_cfg)])
    assert result.exit_code == 1
    assert "faramir init" in result.stderr


def test_cli_bare_non_tty_prints_help_without_launching_tui(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    launched: list[Path] = []
    monkeypatch.setattr(cli_mod, "_is_interactive_terminal", lambda: False)
    monkeypatch.setattr(
        cli_mod,
        "_load_tui_runner",
        lambda: lambda *, config_path, config: launched.append(config_path),
    )

    result = _RUNNER.invoke(cli_mod.app, [])
    assert result.exit_code == 0
    assert "Usage:" in result.stdout
    assert "Public Signal Ingestion Engine" in result.stdout
    assert launched == []


def test_cli_bare_plain_flag_prints_help_even_in_tty(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    launched: list[Path] = []
    monkeypatch.setattr(cli_mod, "_is_interactive_terminal", lambda: True)
    monkeypatch.setattr(
        cli_mod,
        "_load_tui_runner",
        lambda: lambda *, config_path, config: launched.append(config_path),
    )

    result = _RUNNER.invoke(cli_mod.app, ["--plain"])
    assert result.exit_code == 0
    assert "Usage:" in result.stdout
    assert launched == []


def test_cli_bare_tty_missing_textual_prints_help_and_install_tip(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(cli_mod, "_is_interactive_terminal", lambda: True)
    real_import = builtins.__import__

    def _blocking_import(
        name: str,
        globals: Mapping[str, object] | None = None,
        locals: Mapping[str, object] | None = None,
        fromlist: Sequence[str] = (),
        level: int = 0,
    ) -> Any:
        if name == "faramir.interfaces.tui.app" or name.startswith("textual"):
            raise ImportError("No module named 'textual'")
        return real_import(name, globals, locals, fromlist, level)

    monkeypatch.setattr(builtins, "__import__", _blocking_import)

    result = _RUNNER.invoke(cli_mod.app, [])
    assert result.exit_code == 0
    assert "Usage:" in result.stdout
    assert 'pip install "faramir-cli[tui]"' in result.stderr


def test_cli_bare_tty_existing_config_loads_dotenv_and_launches_tui(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    config_path, _, _ = _write_sqlite_config(tmp_path)
    dotenv_calls: list[Path | None] = []
    launched: list[tuple[Path, AppConfig]] = []

    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(cli_mod, "_is_interactive_terminal", lambda: True)
    monkeypatch.setattr(
        cli_mod,
        "load_dotenv_if_present",
        lambda path=None: dotenv_calls.append(path),
    )
    monkeypatch.setattr(
        cli_mod,
        "_load_tui_runner",
        lambda: lambda *, config_path, config: launched.append((config_path, config)),
    )

    result = _RUNNER.invoke(cli_mod.app, [])
    assert result.exit_code == 0, result.output
    assert dotenv_calls == [Path("config.yaml")]
    assert len(launched) == 1
    assert launched[0][0].resolve() == config_path.resolve()
    assert launched[0][1].sources[0].source_id == "eng-feed"


def test_cli_bare_tty_missing_config_confirm_creates_sqlite_config_and_launches(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    launched: list[tuple[Path, AppConfig]] = []
    cwd_dir = tmp_path / "empty_cwd"
    cwd_dir.mkdir()
    global_home = tmp_path / "global_home"
    monkeypatch.setenv("FARAMIR_HOME", str(global_home))
    monkeypatch.chdir(cwd_dir)
    monkeypatch.delenv("DATABASE_URL", raising=False)
    monkeypatch.setattr(cli_mod, "_is_interactive_terminal", lambda: True)
    monkeypatch.setattr(
        cli_mod,
        "_load_tui_runner",
        lambda: lambda *, config_path, config: launched.append((config_path, config)),
    )

    result = _RUNNER.invoke(cli_mod.app, [], input="y\n")
    assert result.exit_code == 0, result.output
    created_cfg = global_home / "config.yaml"
    assert created_cfg.is_file()
    assert list(cwd_dir.iterdir()) == []
    assert len(launched) == 1
    assert launched[0][0].resolve() == created_cfg.resolve()
    assert launched[0][1].database_url.startswith("sqlite:///")


def test_cli_bare_tty_existing_global_config_launches_from_unrelated_cwd(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    global_home = tmp_path / "global_home"
    global_home.mkdir()
    global_cfg, _, _ = _write_sqlite_config(global_home)
    (global_home / ".env").write_text("FARAMIR_GLOBAL_ENV_CHECK=loaded_global\n", encoding="utf-8")

    empty_cwd = tmp_path / "unrelated_cwd"
    empty_cwd.mkdir()
    dotenv_calls: list[Path | None] = []
    launched: list[tuple[Path, AppConfig]] = []

    monkeypatch.setenv("FARAMIR_HOME", str(global_home))
    monkeypatch.delenv("FARAMIR_NO_DOTENV", raising=False)
    monkeypatch.chdir(empty_cwd)
    monkeypatch.delenv("FARAMIR_GLOBAL_ENV_CHECK", raising=False)
    monkeypatch.setattr(cli_mod, "_is_interactive_terminal", lambda: True)
    from faramir.infrastructure.config import load_dotenv_if_present as real_load_dotenv

    def _spy_load_dotenv(path: Path | None = None) -> Path | None:
        dotenv_calls.append(path)
        return real_load_dotenv(path)

    monkeypatch.setattr(cli_mod, "load_dotenv_if_present", _spy_load_dotenv)
    monkeypatch.setattr(
        cli_mod,
        "_load_tui_runner",
        lambda: lambda *, config_path, config: launched.append((config_path, config)),
    )

    result = _RUNNER.invoke(cli_mod.app, [])
    assert result.exit_code == 0, result.output
    assert dotenv_calls == [global_cfg]
    assert os.environ.get("FARAMIR_GLOBAL_ENV_CHECK") == "loaded_global"
    assert len(launched) == 1
    assert launched[0][0].resolve() == global_cfg.resolve()
    assert list(empty_cwd.iterdir()) == []


def test_cli_bare_tty_missing_config_decline_leaves_disk_untouched(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    launched: list[Path] = []
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(cli_mod, "_is_interactive_terminal", lambda: True)
    monkeypatch.setattr(
        cli_mod,
        "_load_tui_runner",
        lambda: lambda *, config_path, config: launched.append(config_path),
    )

    result = _RUNNER.invoke(cli_mod.app, [], input="n\n")
    assert result.exit_code == 0, result.output
    assert not (tmp_path / "config.yaml").exists()
    assert list(tmp_path.iterdir()) == []
    assert "faramir init" in result.stdout
    assert launched == []


def test_dip_textual_isolated_to_tui_package_and_lazy_in_cli() -> None:
    src_root = _REPO_ROOT / "src" / "faramir"
    tui_dir = src_root / "interfaces" / "tui"

    offenders: list[str] = []
    for py_file in src_root.rglob("*.py"):
        if tui_dir in py_file.parents:
            continue
        tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=str(py_file))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    if alias.name == "textual" or alias.name.startswith("textual."):
                        offenders.append(f"{py_file}: import {alias.name}")
            elif isinstance(node, ast.ImportFrom):
                module = node.module or ""
                if module == "textual" or module.startswith("textual."):
                    offenders.append(f"{py_file}: from {module} import ...")

    assert offenders == [], f"Unexpected textual imports outside interfaces/tui: {offenders}"

    probe = subprocess.run(
        [
            sys.executable,
            "-c",
            (
                "import sys; "
                "import faramir.interfaces.cli; "
                "assert not any(m == 'textual' or m.startswith('textual.') for m in sys.modules)"
            ),
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert probe.returncode == 0, f"cli eagerly imported textual: {probe.stderr}"


def test_tui_byok_modal_test_button_success_failure_and_secret_hygiene(tmp_path: Path) -> None:
    config_path, app_config, _ = _write_sqlite_config(tmp_path)
    secret_key = "sk-test-probe-secret-7777"
    probe_calls: list[tuple[str, str, str | None]] = []
    probe_results = iter(
        [
            LlmProbeResult(
                ok=True,
                message="Connected ✓ (model found in catalog)",
                model_found=True,
                status_code=200,
            ),
            LlmProbeResult(
                ok=False,
                message="API key rejected (HTTP 401). Check your BYOK API key.",
                status_code=401,
                category=LlmErrorCategory.AUTH_FAILED,
            ),
        ]
    )

    def _fake_probe(base_url: str, model: str, api_key: str | None) -> LlmProbeResult:
        probe_calls.append((base_url, model, api_key))
        return next(probe_results)

    async def _run() -> None:
        app = FaramirTuiApp(
            config_path=config_path,
            config=app_config,
            environ={
                "FARAMIR_LLM_BASE_URL": "https://api.openai.com/v1",
                "FARAMIR_LLM_MODEL": "gpt-4o-mini",
                "FARAMIR_LLM_API_KEY": secret_key,
            },
            probe_fn=_fake_probe,
        )
        async with app.run_test(size=(130, 40), notifications=True) as pilot:
            await pilot.pause()
            await pilot.press("k")
            await pilot.pause()
            assert isinstance(app.screen, LlmSettingsModal)

            # 1) Blank password box falls back to saved key and shows inline success
            await pilot.click("#btn-byok-test")
            await _settle_workers(pilot, app)
            assert probe_calls[-1] == ("https://api.openai.com/v1", "gpt-4o-mini", secret_key)
            status_text = str(app.screen.query_one("#llm-status", Static).content)
            assert "Connected ✓" in status_text
            assert secret_key not in status_text

            # 2) Typed bad key returns 401 error inline without leaking key
            bad_key = "sk-wrong-key-9999"
            app.screen.query_one("#llm-api-key-input", Input).value = bad_key
            await pilot.pause(0.25)
            await pilot.click("#btn-byok-test")
            await _settle_workers(pilot, app)
            assert probe_calls[-1] == ("https://api.openai.com/v1", "gpt-4o-mini", bad_key)
            err_text = str(app.screen.query_one("#llm-status", Static).content)
            assert "401" in err_text
            assert bad_key not in err_text
            assert secret_key not in err_text
            assert bad_key not in str(app.query_one("#activity-log", Static).content)

    asyncio.run(_run())


def test_tui_activity_log_surfaces_permanent_410_heal_action_hint(tmp_path: Path) -> None:
    config_path, app_config, db_path = _write_sqlite_config(tmp_path)
    _seed_sample_data(db_path)
    hint = "Model retired/gone (HTTP 410). Press 'k' to switch to an active model."

    class _FakeHealingEngine:
        def heal_batch(self, **kwargs: Any) -> HealOutcome:
            return HealOutcome(
                status="unhealed",
                attempts_used=1,
                errors=(hint,),
                diagnostic=LlmDiagnostic(
                    category=LlmErrorCategory.MODEL_GONE,
                    action_hint=hint,
                    status_code=410,
                    permanent=True,
                ),
            )

    def _fake_container_factory(cfg: AppConfig, **kwargs: Any) -> Any:
        from faramir.interfaces.bootstrap import build_container

        container = build_container(cfg, include_healing=False, enable_llm=False)
        container.healing_engine = _FakeHealingEngine()  # type: ignore[assignment]
        return container

    async def _run() -> None:
        app = FaramirTuiApp(
            config_path=config_path,
            config=app_config,
            container_factory=_fake_container_factory,
            environ={
                "FARAMIR_LLM_BASE_URL": "https://integrate.api.nvidia.com/v1",
                "FARAMIR_LLM_MODEL": "retired-model",
            },
        )
        async with app.run_test(size=(130, 40), notifications=True) as pilot:
            await pilot.pause()
            await pilot.press("4")
            await pilot.pause()
            await pilot.press("h")
            await _settle_workers(pilot, app)

            activity = str(app.query_one("#activity-log", Static).content)
            assert "[err]" in activity
            assert "HTTP 410" in activity
            assert "Press 'k'" in activity

    asyncio.run(_run())


def test_tui_active_job_cancellation_clears_progress_and_logs_cleanly(tmp_path: Path) -> None:
    config_path, app_config, db_path = _write_sqlite_config(tmp_path)
    _seed_sample_data(db_path)
    worker_started = threading.Event()

    class _BlockingHealingEngine:
        def heal_batch(
            self,
            *,
            cancel_token: CancellationToken | None = None,
            **kwargs: Any,
        ) -> Any:
            worker_started.set()
            assert cancel_token is not None
            for _ in range(100):
                cancel_token.raise_if_cancelled()
                threading.Event().wait(0.02)
            raise AssertionError("Expected cancellation")

    def _fake_container_factory(cfg: AppConfig, **kwargs: Any) -> Any:
        from faramir.interfaces.bootstrap import build_container

        container = build_container(cfg, include_healing=False, enable_llm=False)
        container.healing_engine = _BlockingHealingEngine()  # type: ignore[assignment]
        return container

    async def _run() -> None:
        app = FaramirTuiApp(
            config_path=config_path,
            config=app_config,
            container_factory=_fake_container_factory,
            environ={},
        )
        async with app.run_test(size=(130, 40), notifications=True) as pilot:
            await pilot.pause()
            await pilot.press("4")
            await pilot.pause()
            await pilot.press("h")

            # Wait until worker thread is running
            for _ in range(50):
                if worker_started.is_set():
                    break
                await asyncio.sleep(0.02)
            assert worker_started.is_set()

            tip_while_working = str(app.query_one("#activity-tip", Static).content)
            assert "Working: healing eng-feed" in tip_while_working
            assert "Ctrl+X" in tip_while_working

            await pilot.press("ctrl+x")
            await _settle_workers(pilot, app)

            tip_after = str(app.query_one("#activity-tip", Static).content)
            assert "Working:" not in tip_after
            assert app._active_cancel_token is None
            activity = str(app.query_one("#activity-log", Static).content)
            assert "[warn]" in activity
            assert "Cancelled active job." in activity

    asyncio.run(_run())


def test_tui_add_source_modal_preset_selector_and_extra_fields_safe_reader(
    tmp_path: Path,
) -> None:
    config_path, app_config, db_path = _write_sqlite_config(tmp_path)
    db_url = f"sqlite:///{db_path.as_posix()}"
    with SqliteDatabase(db_url) as db:
        ensure_migrations_applied(db)
        run_repo = SqliteRunRepository(db)
        mention_repo = SqliteMentionRepository(db)
        run_id = uuid4()
        run_repo.create_run(
            ScrapeRun(
                run_id=run_id,
                source_id="eng-feed",
                connector_type=ConnectorType.STATIC_HTML,
                selector_version="1.0.0+deadbeef",
                started_at=_NOW,
                finished_at=_NOW,
                status=RunStatus.SUCCEEDED,
                items_fetched=1,
                items_upserted=1,
            )
        )
        mention_repo.upsert_batch(
            (
                Mention(
                    source_id="eng-feed",
                    external_id="prod-markup",
                    canonical_url="https://books.toscrape.com/catalogue/book-1/index.html",
                    fetched_at=_NOW,
                    published_at=_NOW,
                    title="A Light in the Attic",
                    body="Book description",
                    content_hash="e" * 64,
                    simhash=111,
                    selector_version="1.0.0+deadbeef",
                    schema_preset="product",
                    extra_fields={
                        "price": 51.77,
                        "availability": "[bold]In Stock[/bold] [red]",
                        "tags": ["poetry", "[classic]"],
                    },
                ),
            ),
            run_id,
        )

    preview = DiscoveryPreview(
        source_id="books-shop",
        connector_type=ConnectorType.STATIC_HTML,
        base_url="https://books.toscrape.com",
        sample_mentions=(
            RawMention(
                source_id="books-shop",
                external_id="b-1",
                canonical_url="https://books.toscrape.com/book-1",
                fetched_at=_NOW,
                title="A Light in the Attic",
                selector_version="1.0.0",
                schema_preset="product",
                extra_fields={"price": 51.77},
            ),
        ),
        contract_passed=True,
        contract_violations=(),
        preset=ExtractionPreset.PRODUCT,
    )
    fake_service = _FakeDiscoveryService(preview)

    factory_browser_flags: list[bool] = []

    def _fake_discovery_factory(
        *,
        user_agent: str = "FaramirBot/0.1",
        default_rate_limit_seconds: float = 1.0,
        enable_llm: bool = True,
        environ: Mapping[str, str] | None = None,
        memory_dir: Path | None = None,
        allow_browser_fallback: bool = False,
    ) -> _FakeDiscoveryContext:
        factory_browser_flags.append(allow_browser_fallback)
        return _FakeDiscoveryContext(fake_service)

    async def _run() -> None:
        app = FaramirTuiApp(
            config_path=config_path,
            config=app_config,
            discovery_factory=_fake_discovery_factory,
            environ={},
        )
        async with app.run_test(size=(130, 40), notifications=True) as pilot:
            await pilot.pause()

            # 1. Mention detail pane renders Extracted Fields safely with [bold] brackets
            await pilot.press("3")
            await pilot.pause()
            inspector = app.query_one("#inspector-content", Static)
            assert isinstance(inspector.content, Content)
            reader_text = str(inspector.content)
            assert "Extracted Fields" in reader_text
            assert "51.77" in reader_text
            assert "[bold]In Stock[/bold] [red]" in reader_text
            assert "poetry, [classic]" in reader_text

            # 2. AddSourceModal preset dropdown passes selected preset and saves it
            await pilot.press("a")
            await pilot.pause()
            assert isinstance(app.screen, AddSourceModal)
            app.screen.query_one("#add-url-input", Input).value = "https://books.toscrape.com"
            preset_select: Select[str] = app.screen.query_one("#add-preset-select", Select)
            preset_select.value = ExtractionPreset.PRODUCT.value
            browser_checkbox = app.screen.query_one("#add-allow-browser", Checkbox)
            assert browser_checkbox.value is False
            browser_checkbox.value = True
            await pilot.click("#btn-probe")
            await _settle_workers(pilot, app)

            assert len(fake_service.calls) == 1
            assert fake_service.calls[0]["preset"] == ExtractionPreset.PRODUCT
            assert fake_service.calls[0]["allow_browser_fallback"] is True
            assert factory_browser_flags == [True]

            await pilot.click("#btn-save")
            await _settle_workers(pilot, app)
            assert not isinstance(app.screen, AddSourceModal)

        reloaded = load_app_config(config_path, environ={})
        by_id = {src.source_id: src for src in reloaded.sources}
        assert by_id["books-shop"].preset == ExtractionPreset.PRODUCT
        assert by_id["books-shop"].allow_browser_fallback is True

    asyncio.run(_run())


def test_tui_compile_studio_modal_compile_save_and_80x24_visibility(tmp_path: Path) -> None:
    config_path, app_config, db_path = _write_sqlite_config(tmp_path)
    _seed_sample_data(db_path)

    # Seed an extra mention with dynamic extra_fields so column picker discovers them
    db_url = f"sqlite:///{db_path.as_posix()}"
    with SqliteDatabase(db_url) as db:
        run_id = uuid4()
        SqliteRunRepository(db).create_run(
            ScrapeRun(
                run_id=run_id,
                source_id="books-feed",
                connector_type=ConnectorType.STATIC_HTML,
                selector_version="1.0.0+deadbeef",
                started_at=_NOW,
                finished_at=_NOW,
                status=RunStatus.SUCCEEDED,
            )
        )
        SqliteMentionRepository(db).upsert_batch(
            [
                Mention(
                    source_id="books-feed",
                    external_id="bk-1",
                    canonical_url="https://books.example.com/1",
                    published_at=_NOW,
                    fetched_at=_NOW + timedelta(minutes=1),
                    title="Dune",
                    body="Arrakis",
                    tags=("sci-fi",),
                    content_hash="c" * 64,
                    simhash=98765,
                    selector_version="1.0.0+deadbeef",
                    schema_preset="product",
                    extra_fields={"price": 19.99, "availability": "in_stock"},
                )
            ],
            run_id,
        )

    async def _run() -> None:
        app = FaramirTuiApp(config_path=config_path, config=app_config, environ={})
        async with app.run_test(size=(120, 36), notifications=True) as pilot:
            await pilot.pause()

            # Verify lowercase `c` in Mentions still triggers clear_filters (not Compile)
            await pilot.press("3")
            await pilot.pause()
            search_input = app.query_one("#mentions-search", Input)
            search_input.value = "sqlite"
            await pilot.pause()
            await pilot.press("c")
            await pilot.pause()
            assert not isinstance(app.screen, CompileStudioModal)
            assert search_input.value == ""

            # Press uppercase `C` -> opens CompileStudioModal
            await pilot.press("C")
            await _settle_workers(pilot, app)
            assert isinstance(app.screen, CompileStudioModal)

            sources_list: SelectionList[str] = app.screen.query_one(
                "#compile-sources-list", SelectionList
            )
            columns_list: SelectionList[str] = app.screen.query_one(
                "#compile-columns-list", SelectionList
            )
            source_values = set(sources_list.selected)
            column_values = set(columns_list.selected)
            assert {"eng-feed", "books-feed"}.issubset(source_values)
            assert "extra.price" in column_values
            assert "extra.availability" in column_values

            # Save a recipe from the modal, then compile
            app.screen.query_one("#compile-recipe-name", Input).value = "tui-digest"
            app.screen.query_one("#compile-output-filename", Input).value = "tui-digest.csv"
            await pilot.pause()
            await pilot.click("#btn-compile-save")
            await _settle_workers(pilot, app)
            assert (tmp_path / "recipes" / "tui-digest.yaml").is_file()

            await pilot.click("#btn-compile-run")
            await _settle_workers(pilot, app)

            assert not isinstance(app.screen, CompileStudioModal)
            out_file = tmp_path / "exports" / "tui-digest.csv"
            assert out_file.is_file()
            csv_text = out_file.read_text(encoding="utf-8")
            assert "Dune" in csv_text
            assert "19.99" in csv_text

            activity_text = str(app.query_one("#activity-log", Static).content)
            assert "compiled" in activity_text
            assert "tui-digest.csv" in activity_text

            # Compile Obsidian Vault bundle from CompileStudioModal
            app.clear_notifications()
            await pilot.pause()
            await pilot.press("C")
            await _settle_workers(pilot, app)
            assert isinstance(app.screen, CompileStudioModal)
            fmt_select: Select[str] = app.screen.query_one("#compile-format-select", Select)
            filename_input = app.screen.query_one("#compile-output-filename", Input)
            filename_input.value = "report.csv"
            fmt_select.value = "xlsx"
            await _settle_workers(pilot, app)
            assert filename_input.value == "report.xlsx"
            fmt_select.value = "rss"
            await _settle_workers(pilot, app)
            assert filename_input.value == "report.xml"

            fmt_select.value = "obsidian_vault"
            app.screen.query_one("#compile-recipe-name", Input).value = "tui-vault"
            app.screen.query_one("#compile-output-filename", Input).value = ""
            await _settle_workers(pilot, app)
            await pilot.click("#btn-compile-run")
            await _settle_workers(pilot, app)

            assert not isinstance(app.screen, CompileStudioModal)
            vault_dir = tmp_path / "exports" / "tui-vault-vault"
            assert (vault_dir / "_index.md").is_file()
            assert len(list((vault_dir / "notes").glob("*.md"))) >= 1
            vault_log = str(app.query_one("#activity-log", Static).content)
            assert "obsidian_vault" in vault_log
            assert "written=" in vault_log
            assert "unchanged=" in vault_log
            assert "skipped=" in vault_log

        # Verify pinned footer buttons remain completely visible at 80x24 size
        compact_app = FaramirTuiApp(config_path=config_path, config=app_config, environ={})
        async with compact_app.run_test(size=(80, 24), notifications=True) as pilot:
            await pilot.pause()
            await pilot.press("C")
            await _settle_workers(pilot, compact_app)
            assert isinstance(compact_app.screen, CompileStudioModal)
            for btn_id in ("#btn-compile-run", "#btn-compile-save", "#btn-compile-cancel"):
                btn = compact_app.screen.query_one(btn_id, Button)
                assert btn.region.width > 0
                assert btn.region.height > 0
                assert btn.region.y >= 0
                assert btn.region.bottom <= 24

    asyncio.run(_run())


def test_tui_add_source_modal_80x24_pinned_footer_and_browser_checkbox(tmp_path: Path) -> None:
    config_path, app_config, _ = _write_sqlite_config(tmp_path)

    async def _run() -> None:
        compact_app = FaramirTuiApp(config_path=config_path, config=app_config, environ={})
        async with compact_app.run_test(size=(80, 24), notifications=True) as pilot:
            await pilot.pause()
            await pilot.press("a")
            await pilot.pause()
            assert isinstance(compact_app.screen, AddSourceModal)
            checkbox = compact_app.screen.query_one("#add-allow-browser", Checkbox)
            assert checkbox.value is False
            await pilot.click("#add-allow-browser")
            await pilot.pause()
            assert checkbox.value is True
            for btn_id in ("#btn-probe", "#btn-save", "#btn-cancel"):
                btn = compact_app.screen.query_one(btn_id, Button)
                assert btn.region.width > 0
                assert btn.region.height > 0
                assert btn.region.y >= 0
                assert btn.region.bottom <= 24

    asyncio.run(_run())


def test_tui_add_source_modal_custom_preset_save_reload_and_80x24_layout(tmp_path: Path) -> None:
    from faramir.infrastructure.presets import load_preset_template, presets_dir_for_config

    config_path, app_config, _ = _write_sqlite_config(tmp_path)
    preview = DiscoveryPreview(
        source_id="rentals-example-com",
        connector_type=ConnectorType.STATIC_HTML,
        base_url="https://rentals.example.com/listings",
        sample_mentions=(
            RawMention(
                source_id="rentals-example-com",
                external_id="r-1",
                canonical_url="https://rentals.example.com/listings/1",
                fetched_at=_NOW,
                title="Sunny 2BR",
                selector_version="1.0.0",
                schema_preset="custom",
                extra_fields={"rent": 2400.0, "location": "Austin"},
            ),
        ),
        contract_passed=True,
        contract_violations=(),
        preset=ExtractionPreset.CUSTOM,
    )
    fake_service = _FakeDiscoveryService(preview)

    def _fake_discovery_factory(**kwargs: Any) -> _FakeDiscoveryContext:
        return _FakeDiscoveryContext(fake_service)

    async def _run() -> None:
        app = FaramirTuiApp(
            config_path=config_path,
            config=app_config,
            discovery_factory=_fake_discovery_factory,
            environ={},
        )
        async with app.run_test(size=(130, 40), notifications=True) as pilot:
            await pilot.pause()
            await pilot.press("a")
            await pilot.pause()
            assert isinstance(app.screen, AddSourceModal)

            fields_input = app.screen.query_one("#add-custom-fields-input", Input)
            slug_input = app.screen.query_one("#add-save-preset-input", Input)
            preset_select: Select[str] = app.screen.query_one("#add-preset-select", Select)
            assert fields_input.display is False
            assert slug_input.display is False

            # 1) Select "custom" -> reveals both inputs
            preset_select.value = ExtractionPreset.CUSTOM.value
            await pilot.pause()
            assert fields_input.display is True
            assert slug_input.display is True

            # 2) Invalid shorthand shows inline #add-status error without calling discovery
            app.screen.query_one("#add-url-input", Input).value = (
                "https://rentals.example.com/listings"
            )
            fields_input.value = "rent:not_a_type"
            await pilot.click("#btn-probe")
            await pilot.pause()
            assert fake_service.calls == []
            status_err = str(app.screen.query_one("#add-status", Static).content)
            assert "Invalid custom preset" in status_err

            # 3) Valid shorthand auto-includes url:url:required, forwards preset+fields, and saves
            fields_input.value = "rent:price, location"
            slug_input.value = "real-estate"
            await pilot.pause(0.25)
            await pilot.click("#btn-probe")
            await _settle_workers(pilot, app)

            assert len(fake_service.calls) == 1
            assert fake_service.calls[0]["preset"] == ExtractionPreset.CUSTOM
            probed_fields = fake_service.calls[0]["fields"]
            assert [(f.name, f.field_type, f.required) for f in probed_fields] == [
                ("url", ExtractionFieldType.URL, True),
                ("rent", ExtractionFieldType.PRICE, False),
                ("location", ExtractionFieldType.STRING, False),
            ]
            status_ok = str(app.screen.query_one("#add-status", Static).content)
            assert "url:url:required" in status_ok

            await pilot.click("#btn-save")
            await _settle_workers(pilot, app)
            assert not isinstance(app.screen, AddSourceModal)

            # Verify persisted config.yaml and presets/real-estate.yaml
            reloaded = load_app_config(config_path, environ={})
            by_id = {src.source_id: src for src in reloaded.sources}
            assert by_id["rentals-example-com"].preset == ExtractionPreset.CUSTOM
            assert [f.name for f in by_id["rentals-example-com"].fields] == [
                "url",
                "rent",
                "location",
            ]
            saved_tpl = load_preset_template(presets_dir_for_config(config_path), "real-estate")
            assert saved_tpl.label == "Real Estate"
            assert [f.name for f in saved_tpl.fields] == ["url", "rent", "location"]

            # 4) Re-opening AddSourceModal lists "Saved: Real Estate (real-estate)" and pre-fills
            await pilot.press("a")
            await pilot.pause()
            assert isinstance(app.screen, AddSourceModal)
            preset_select_2: Select[str] = app.screen.query_one("#add-preset-select", Select)
            option_labels = [str(label) for label, _val in preset_select_2._options]
            assert "Saved: Real Estate (real-estate)" in option_labels

            preset_select_2.value = "preset:real-estate"
            await pilot.pause()
            fields_input_2 = app.screen.query_one("#add-custom-fields-input", Input)
            slug_input_2 = app.screen.query_one("#add-save-preset-input", Input)
            assert fields_input_2.display is True
            assert slug_input_2.display is True
            assert fields_input_2.value == "url:url:required, rent:price, location"
            assert slug_input_2.value == ""

            await pilot.press("escape")
            await pilot.pause()

        # 5) 80x24 layout regression test with "custom" selected and both inputs visible
        compact_app = FaramirTuiApp(config_path=config_path, config=app_config, environ={})
        async with compact_app.run_test(size=(80, 24), notifications=True) as pilot:
            await pilot.pause()
            await pilot.press("a")
            await pilot.pause()
            assert isinstance(compact_app.screen, AddSourceModal)
            compact_select: Select[str] = compact_app.screen.query_one("#add-preset-select", Select)
            compact_select.value = ExtractionPreset.CUSTOM.value
            await pilot.pause()
            assert compact_app.screen.query_one("#add-custom-fields-input", Input).display is True
            assert compact_app.screen.query_one("#add-save-preset-input", Input).display is True
            for btn_id in ("#btn-probe", "#btn-save", "#btn-cancel"):
                btn = compact_app.screen.query_one(btn_id, Button)
                assert btn.region.width > 0
                assert btn.region.height > 0
                assert btn.region.y >= 0
                assert btn.region.bottom <= 24

    asyncio.run(_run())


def test_tui_llm_presets_model_picker_tuning_and_validation(tmp_path: Path) -> None:
    config_path, app_config, _ = _write_sqlite_config(tmp_path)
    list_calls: list[tuple[str, str | None]] = []

    def _fake_list_models(base_url: str, api_key: str | None) -> LlmModelListResult:
        list_calls.append((base_url, api_key))
        return LlmModelListResult(
            ok=True,
            models=(
                "vendor/fast-model-[preview]",
                "gpt-4o-mini",
                "qwen/qwen3-235b-a22b-thinking",
                "openai/whisper-large-v3",
            ),
            message="Found 4 model(s).",
            status_code=200,
        )

    async def _run() -> None:
        app = FaramirTuiApp(
            config_path=config_path,
            config=app_config,
            environ={},
            list_models_fn=_fake_list_models,
        )
        async with app.run_test(size=(130, 40), notifications=True) as pilot:
            await pilot.pause()
            await pilot.press("k")
            await pilot.pause()
            assert isinstance(app.screen, LlmSettingsModal)

            provider_select: Select[str] = app.screen.query_one("#llm-provider-select", Select)
            url_input = app.screen.query_one("#llm-base-url-input", Input)
            key_input = app.screen.query_one("#llm-api-key-input", Input)
            model_input = app.screen.query_one("#llm-model-input", Input)
            max_tokens_input = app.screen.query_one("#llm-max-tokens-input", Input)
            disable_thinking_cb = app.screen.query_one("#llm-disable-thinking", Checkbox)

            # 1. Choosing OpenRouter sets URL and default model without wiping key
            key_input.value = "sk-openrouter-test"
            model_input.value = "existing-model"
            provider_select.value = "openrouter"
            await pilot.pause()
            assert url_input.value == "https://openrouter.ai/api/v1"
            assert key_input.value == "sk-openrouter-test"
            assert model_input.value == "openai/gpt-4o-mini"

            # 2. Editing URL to custom flips Select to "custom" without wiping key/model
            url_input.value = "https://custom-gateway.example/v1"
            await pilot.pause()
            assert provider_select.value == "custom"
            assert key_input.value == "sk-openrouter-test"
            assert model_input.value == "openai/gpt-4o-mini"

            # 3. Switch back to OpenRouter and open stacked ModelPickerModal via Browse
            provider_select.value = "openrouter"
            await pilot.pause()
            await pilot.click("#btn-llm-browse")
            await _settle_workers(pilot, app)
            assert list_calls == [("https://openrouter.ai/api/v1", "sk-openrouter-test")]
            assert isinstance(app.screen, ModelPickerModal)

            option_list = app.screen.query_one("#model-picker-list", OptionList)
            show_avoid = app.screen.query_one("#model-picker-show-avoid", Checkbox)
            search_input = app.screen.query_one("#model-picker-search", Input)

            # AVOID model hidden by default (3 of 4 shown)
            assert show_avoid.value is False
            assert option_list.option_count == 3

            # Toggling Show Avoid reveals all 4
            show_avoid.value = True
            await pilot.pause()
            assert option_list.option_count == 4

            # Filter for untrusted bracketed model ID and select it safely
            search_input.value = "[preview]"
            await pilot.pause()
            assert option_list.option_count == 1
            await pilot.click("#btn-picker-select")
            await pilot.pause()

            assert isinstance(app.screen, LlmSettingsModal)
            assert model_input.value == "vendor/fast-model-[preview]"

            # 4. Invalid Max Tokens shows inline error and does NOT touch .env
            env_path = tmp_path / ".env"
            for bad_tokens in ("abc", "100"):
                max_tokens_input.value = bad_tokens
                await pilot.pause(0.25)
                await pilot.click("#btn-llm-save")
                await pilot.pause()
                assert isinstance(app.screen, LlmSettingsModal)
                status = str(app.screen.query_one("#llm-status", Static).content)
                assert "512" in status and "32768" in status
                assert not env_path.exists()

            # 5. Valid Max Tokens + Disable Thinking saves cleanly to .env & app._environ
            max_tokens_input.value = "16384"
            disable_thinking_cb.value = True
            await pilot.pause(0.25)
            await pilot.click("#btn-llm-save")
            await _settle_workers(pilot, app)

            assert not isinstance(app.screen, LlmSettingsModal)
            assert app._environ["FARAMIR_LLM_BASE_URL"] == "https://openrouter.ai/api/v1"
            assert app._environ["FARAMIR_LLM_MODEL"] == "vendor/fast-model-[preview]"
            assert app._environ["FARAMIR_LLM_MAX_TOKENS"] == "16384"
            assert app._environ["FARAMIR_LLM_DISABLE_THINKING"] == "1"
            parsed_env = dotenv_values(env_path)
            assert parsed_env["FARAMIR_LLM_MAX_TOKENS"] == "16384"
            assert parsed_env["FARAMIR_LLM_DISABLE_THINKING"] == "1"

    asyncio.run(_run())


def test_tui_llm_settings_and_model_picker_80x24_pinned_footers(tmp_path: Path) -> None:
    config_path, app_config, _ = _write_sqlite_config(tmp_path)

    def _fake_list_models(_base_url: str, _api_key: str | None) -> LlmModelListResult:
        return LlmModelListResult(
            ok=True,
            models=("gpt-4o-mini", "deepseek/deepseek-chat", "vendor/model-[free]"),
            message="Found 3 model(s).",
            status_code=200,
        )

    async def _run() -> None:
        compact_app = FaramirTuiApp(
            config_path=config_path,
            config=app_config,
            environ={"FARAMIR_LLM_BASE_URL": "https://api.openai.com/v1"},
            list_models_fn=_fake_list_models,
        )
        async with compact_app.run_test(size=(80, 24), notifications=True) as pilot:
            await pilot.pause()
            await pilot.press("k")
            await pilot.pause()
            assert isinstance(compact_app.screen, LlmSettingsModal)
            for btn_id in ("#btn-byok-test", "#btn-llm-save", "#btn-llm-clear", "#btn-llm-cancel"):
                btn = compact_app.screen.query_one(btn_id, Button)
                assert btn.region.width > 0
                assert btn.region.height > 0
                assert btn.region.y >= 0
                assert btn.region.bottom <= 24

            await pilot.click("#btn-llm-browse")
            await _settle_workers(pilot, compact_app)
            assert isinstance(compact_app.screen, ModelPickerModal)
            for btn_id in ("#btn-picker-select", "#btn-picker-cancel"):
                btn = compact_app.screen.query_one(btn_id, Button)
                assert btn.region.width > 0
                assert btn.region.height > 0
                assert btn.region.y >= 0
                assert btn.region.bottom <= 24

    asyncio.run(_run())


def test_tui_toast_handles_pydantic_and_css_brackets_without_markup_error(tmp_path: Path) -> None:
    from textual.widgets._toast import Toast

    config_path, app_config, _ = _write_sqlite_config(tmp_path)
    pydantic_warning = (
        "LLM repair proposed invalid selector: 1 validation error "
        "[type=too_short, input_value=[], input_type=list]\n"
        + ("x" * 300)
    )
    css_warning = 'Selector failed: css:a[href*="/gp/goldbox"]'

    async def _run() -> None:
        app = FaramirTuiApp(config_path=config_path, config=app_config, environ={})
        async with app.run_test(size=(130, 40), notifications=True) as pilot:
            await pilot.pause()
            await pilot.press("a")
            await pilot.pause()
            assert isinstance(app.screen, AddSourceModal)

            logging.getLogger("faramir.infrastructure.llm.openai_repairer").warning(
                "%s", pydantic_warning
            )
            app._notify_safe(css_warning, severity="warning")
            await pilot.pause()

            # Modal remains active and responsive with zero MarkupError crashes
            assert isinstance(app.screen, AddSourceModal)
            url_input = app.screen.query_one("#add-url-input", Input)
            url_input.value = "https://example.com/feed.xml"
            assert url_input.value == "https://example.com/feed.xml"

            # Full untruncated details preserved in Activity Log
            activity = str(app.query_one("#activity-log", Static).content)
            assert "[type=too_short, input_value=[], input_type=list]" in activity
            assert ("x" * 300) in activity
            assert css_warning in activity
            assert r"\[" not in activity

            # Emitted toast notifications are markup-disabled, concise (<= 220), and not escaped
            notifications = list(app._notifications)
            assert len(notifications) >= 2
            for notif in notifications:
                assert notif.markup is False
                assert len(notif.message) <= 220
                assert r"\[" not in notif.message

            toast_messages = [notif.message for notif in notifications]
            assert any(
                "[type=too_short, input_value=[], input_type=list]" in msg and msg.endswith("...")
                for msg in toast_messages
            )
            assert any(css_warning in msg for msg in toast_messages)

            rendered_toasts = [str(toast.render()) for toast in app.screen.query(Toast)]
            assert rendered_toasts
            for rendered in rendered_toasts:
                assert r"\[" not in rendered

            await pilot.press("escape")
            await pilot.pause()
            assert not isinstance(app.screen, AddSourceModal)

    asyncio.run(_run())


def test_tui_all_notify_calls_use_markup_false_and_no_escape() -> None:
    def _contains_escape_call(node: ast.AST) -> bool:
        for child in ast.walk(node):
            if isinstance(child, ast.Call):
                func = child.func
                if isinstance(func, ast.Name) and func.id == "escape":
                    return True
                if isinstance(func, ast.Attribute) and func.attr == "escape":
                    return True
        return False

    tui_dir = _REPO_ROOT / "src" / "faramir" / "interfaces" / "tui"
    py_files = sorted(tui_dir.rglob("*.py"))
    assert py_files

    notify_calls = 0
    for py_file in py_files:
        tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=str(py_file))
        for node in ast.walk(tree):
            if not (
                isinstance(node, ast.Call)
                and isinstance(node.func, ast.Attribute)
                and node.func.attr == "notify"
            ):
                continue
            notify_calls += 1
            loc = f"{py_file.relative_to(_REPO_ROOT)}:{node.lineno}"

            markup_kw = next((kw for kw in node.keywords if kw.arg == "markup"), None)
            assert markup_kw is not None, f"{loc} missing explicit markup=False on .notify()"
            assert (
                isinstance(markup_kw.value, ast.Constant) and markup_kw.value.value is False
            ), f"{loc} must pass literal markup=False to .notify()"

            for arg in node.args:
                assert not _contains_escape_call(arg), (
                    f"{loc} must not wrap .notify() positional arg in escape()"
                )
            for kw in node.keywords:
                if kw.arg in {"message", "title"}:
                    assert not _contains_escape_call(kw.value), (
                        f"{loc} must not wrap .notify() {kw.arg}= in escape()"
                    )

    assert notify_calls >= 18


def test_tui_add_source_modal_ephemeral_preset_suggestions_reset_and_80x24(tmp_path: Path) -> None:
    from faramir.infrastructure.presets import presets_dir_for_config

    config_path, app_config, _ = _write_sqlite_config(tmp_path)
    event_fields = (
        ExtractionFieldSpec(name="title", field_type=ExtractionFieldType.STRING, required=True),
        ExtractionFieldSpec(name="url", field_type=ExtractionFieldType.URL, required=True),
        ExtractionFieldSpec(name="start_date", field_type=ExtractionFieldType.DATE),
        ExtractionFieldSpec(name="price", field_type=ExtractionFieldType.PRICE),
    )
    suggestions = (
        PresetSuggestion(
            label="Product Catalog",
            preset=ExtractionPreset.PRODUCT,
            detected_type="Product",
        ),
        PresetSuggestion(
            label="Event",
            preset=ExtractionPreset.CUSTOM,
            fields=event_fields,
            detected_type="Event",
        ),
    )
    preview_with_suggestions = DiscoveryPreview(
        source_id="events-example-com",
        connector_type=ConnectorType.STATIC_HTML,
        base_url="https://events.example.com/upcoming",
        sample_mentions=(),
        contract_passed=False,
        contract_violations=(),
        needs_manual_selectors=True,
        suggested_presets=suggestions,
    )
    preview_empty = DiscoveryPreview(
        source_id="plain-example-com",
        connector_type=ConnectorType.STATIC_HTML,
        base_url="https://plain.example.com/",
        sample_mentions=(),
        contract_passed=False,
        contract_violations=(),
        needs_manual_selectors=True,
        suggested_presets=(),
    )

    outcomes: list[DiscoveryPreview | Exception] = [
        preview_with_suggestions,
        RuntimeError("connection reset"),
        preview_with_suggestions,
        preview_empty,
        preview_with_suggestions,
    ]

    class _SequenceDiscoveryService:
        def __init__(self, items: list[DiscoveryPreview | Exception]) -> None:
            self._items = items
            self.calls: list[dict[str, Any]] = []

        def discover(
            self,
            url: str,
            *,
            source_id: str | None = None,
            existing_source_ids: Collection[str] = (),
            keywords: Sequence[str] = (),
            preset: ExtractionPreset = ExtractionPreset.MENTION,
            fields: Sequence[ExtractionFieldSpec] = (),
            allow_browser_fallback: bool = False,
            crawl_details: bool = False,
        ) -> DiscoveryPreview:
            self.calls.append(
                {
                    "url": url,
                    "preset": preset,
                    "fields": tuple(fields),
                    "crawl_details": crawl_details,
                }
            )
            outcome = self._items.pop(0)
            if isinstance(outcome, Exception):
                raise outcome
            return outcome

    seq_service = _SequenceDiscoveryService(outcomes)

    def _seq_factory(**kwargs: Any) -> _FakeDiscoveryContext:
        return _FakeDiscoveryContext(seq_service)

    async def _run() -> None:
        app = FaramirTuiApp(
            config_path=config_path,
            config=app_config,
            discovery_factory=_seq_factory,
            environ={},
        )
        async with app.run_test(size=(130, 40), notifications=True) as pilot:
            await pilot.pause()
            await pilot.press("a")
            await pilot.pause()
            assert isinstance(app.screen, AddSourceModal)

            suggestion_select: Select[str] = app.screen.query_one("#add-suggestion-select", Select)
            preset_select: Select[str] = app.screen.query_one("#add-preset-select", Select)
            fields_input = app.screen.query_one("#add-custom-fields-input", Input)
            slug_input = app.screen.query_one("#add-save-preset-input", Input)
            assert suggestion_select.display is False
            assert suggestion_select.is_blank() is True

            # 1) Probe with detected suggestions -> reveals picker
            app.screen.query_one("#add-url-input", Input).value = (
                "https://events.example.com/upcoming"
            )
            await pilot.click("#btn-probe")
            await _settle_workers(pilot, app)

            assert suggestion_select.display is True
            assert suggestion_select.is_blank() is True

            # 2) Apply built-in Product suggestion without circular loop
            suggestion_select.value = "0"
            await pilot.pause()
            assert preset_select.value == ExtractionPreset.PRODUCT.value
            assert fields_input.display is False
            assert slug_input.display is False
            status_product = str(app.screen.query_one("#add-status", Static).content)
            assert "Applied 'Product Catalog'" in status_product
            assert "Press Probe to re-preview or Save." in status_product

            # Manual preset change clears suggestion selection cleanly
            preset_select.value = ExtractionPreset.JOB.value
            await pilot.pause()
            assert suggestion_select.is_blank() is True

            # 3) Apply custom Event suggestion -> reveals fields, leaves save slug empty
            suggestion_select.value = "1"
            await pilot.pause()
            assert preset_select.value == ExtractionPreset.CUSTOM.value
            assert fields_input.display is True
            assert slug_input.display is True
            assert "url:url:required" in fields_input.value
            assert "start_date:date" in fields_input.value
            assert slug_input.value == ""
            status_event = str(app.screen.query_one("#add-status", Static).content)
            assert "Applied 'Event'" in status_event
            assert "Press Probe to re-preview or Save." in status_event

            # 4) Stale reset on probe error hides picker & clears stored suggestions
            await pilot.pause(0.25)
            await pilot.click("#btn-probe")
            await _settle_workers(pilot, app)
            assert len(seq_service.calls) == 2
            assert suggestion_select.display is False
            assert app.screen._suggested_presets == ()

            # 5) Re-probe with suggestions, then probe empty URL -> hides picker cleanly
            preset_select.value = ExtractionPreset.MENTION.value
            await pilot.pause(0.25)
            await pilot.click("#btn-probe")
            await _settle_workers(pilot, app)
            assert len(seq_service.calls) == 3
            assert suggestion_select.display is True

            app.screen.query_one("#add-url-input", Input).value = "https://plain.example.com/"
            await pilot.pause(0.25)
            await pilot.click("#btn-probe")
            await _settle_workers(pilot, app)
            assert len(seq_service.calls) == 4
            assert suggestion_select.display is False
            assert app.screen._suggested_presets == ()

            # 6) Re-probe with suggestions, apply Event, and Save -> zero presets/*.yaml written
            app.screen.query_one("#add-url-input", Input).value = (
                "https://events.example.com/upcoming"
            )
            await pilot.pause(0.25)
            await pilot.click("#btn-probe")
            await _settle_workers(pilot, app)
            assert len(seq_service.calls) == 5
            suggestion_select.value = "1"
            await pilot.pause()
            await pilot.click("#btn-save")
            await _settle_workers(pilot, app)
            assert not isinstance(app.screen, AddSourceModal)

            presets_dir = presets_dir_for_config(config_path)
            assert not presets_dir.exists() or list(presets_dir.glob("*.yaml")) == []
            reloaded = load_app_config(config_path, environ={})
            by_id = {src.source_id: src for src in reloaded.sources}
            assert by_id["events-example-com"].preset == ExtractionPreset.CUSTOM
            assert [f.name for f in by_id["events-example-com"].fields] == [
                "title",
                "url",
                "start_date",
                "price",
            ]

        # 7) 80x24 layout regression test with suggestion picker + custom inputs all visible
        compact_service = _FakeDiscoveryService(preview_with_suggestions)
        compact_app = FaramirTuiApp(
            config_path=config_path,
            config=app_config,
            discovery_factory=lambda **kwargs: _FakeDiscoveryContext(compact_service),
            environ={},
        )
        async with compact_app.run_test(size=(80, 24), notifications=True) as pilot:
            await pilot.pause()
            await pilot.press("a")
            await pilot.pause()
            assert isinstance(compact_app.screen, AddSourceModal)
            compact_app.screen.query_one("#add-url-input", Input).value = (
                "https://events.example.com/upcoming"
            )
            await pilot.click("#btn-probe")
            await _settle_workers(pilot, compact_app)
            compact_sugg: Select[str] = compact_app.screen.query_one(
                "#add-suggestion-select", Select
            )
            assert compact_sugg.display is True
            compact_sugg.value = "1"
            await pilot.pause()
            assert compact_app.screen.query_one("#add-custom-fields-input", Input).display is True
            assert compact_app.screen.query_one("#add-save-preset-input", Input).display is True
            for btn_id in ("#btn-probe", "#btn-save", "#btn-cancel"):
                btn = compact_app.screen.query_one(btn_id, Button)
                assert btn.region.width > 0
                assert btn.region.height > 0
                assert btn.region.y >= 0
                assert btn.region.bottom <= 24

    asyncio.run(_run())


def test_tui_add_source_modal_blocks_stale_drafted_selector_drift(tmp_path: Path) -> None:
    config_path, app_config, _ = _write_sqlite_config(tmp_path)
    product_suggestion = PresetSuggestion(
        label="Product Catalog",
        preset=ExtractionPreset.PRODUCT,
        detected_type="Product",
    )
    drafted_mention_yaml = (
        'version: "1.0.0"\nconnector_type: static_html\ntier: 2\nengine: parsel_html\n'
        'item_selector: "css:article"\nfields:\n  canonical_url:\n'
        '    expr: ["css:a::attr(href)"]\n    required: true\n'
    )
    drafted_product_yaml = (
        drafted_mention_yaml + 'extra_fields:\n  price: "css:.price::text"\n'
    )
    drafted_custom_yaml = (
        drafted_mention_yaml + 'extra_fields:\n  rent: "css:.rent::text"\n'
    )

    preview_mention_draft = DiscoveryPreview(
        source_id="shop-drift",
        connector_type=ConnectorType.STATIC_HTML,
        base_url="https://shop.example.com/items",
        sample_mentions=(),
        contract_passed=True,
        contract_violations=(),
        custom_selector_yaml=drafted_mention_yaml,
        needs_manual_selectors=False,
        preset=ExtractionPreset.MENTION,
        suggested_presets=(product_suggestion,),
    )
    preview_product_draft = DiscoveryPreview(
        source_id="shop-drift",
        connector_type=ConnectorType.STATIC_HTML,
        base_url="https://shop.example.com/items",
        sample_mentions=(),
        contract_passed=True,
        contract_violations=(),
        custom_selector_yaml=drafted_product_yaml,
        needs_manual_selectors=False,
        preset=ExtractionPreset.PRODUCT,
        suggested_presets=(product_suggestion,),
    )
    preview_custom_draft = DiscoveryPreview(
        source_id="rentals-drift",
        connector_type=ConnectorType.STATIC_HTML,
        base_url="https://rentals.example.com/",
        sample_mentions=(),
        contract_passed=True,
        contract_violations=(),
        custom_selector_yaml=drafted_custom_yaml,
        needs_manual_selectors=False,
        preset=ExtractionPreset.CUSTOM,
        suggested_presets=(),
    )
    preview_manual = DiscoveryPreview(
        source_id="manual-site",
        connector_type=ConnectorType.STATIC_HTML,
        base_url="https://manual.example.com/",
        sample_mentions=(),
        contract_passed=False,
        contract_violations=(),
        custom_selector_yaml=None,
        needs_manual_selectors=True,
        preset=ExtractionPreset.MENTION,
        suggested_presets=(product_suggestion,),
    )

    outcomes: list[DiscoveryPreview] = [
        preview_mention_draft,
        preview_product_draft,
        preview_custom_draft,
        preview_manual,
    ]

    class _DriftDiscoveryService:
        def discover(
            self,
            url: str,
            *,
            source_id: str | None = None,
            existing_source_ids: Collection[str] = (),
            keywords: Sequence[str] = (),
            preset: ExtractionPreset = ExtractionPreset.MENTION,
            fields: Sequence[ExtractionFieldSpec] = (),
            allow_browser_fallback: bool = False,
            crawl_details: bool = False,
        ) -> DiscoveryPreview:
            return outcomes.pop(0)

    drift_service = _DriftDiscoveryService()

    async def _run() -> None:
        app = FaramirTuiApp(
            config_path=config_path,
            config=app_config,
            discovery_factory=lambda **kw: _FakeDiscoveryContext(drift_service),
            environ={},
        )
        async with app.run_test(size=(130, 40), notifications=True) as pilot:
            await pilot.pause()
            await pilot.press("a")
            await pilot.pause()
            assert isinstance(app.screen, AddSourceModal)

            save_btn = app.screen.query_one("#btn-save", Button)
            preset_select: Select[str] = app.screen.query_one("#add-preset-select", Select)
            sugg_select: Select[str] = app.screen.query_one("#add-suggestion-select", Select)
            fields_input = app.screen.query_one("#add-custom-fields-input", Input)
            status = app.screen.query_one("#add-status", Static)

            # 1) Probe under Mention (drafted Mention YAML) -> Save enabled
            app.screen.query_one("#add-url-input", Input).value = "https://shop.example.com/items"
            await pilot.click("#btn-probe")
            await _settle_workers(pilot, app)
            assert save_btn.disabled is False

            # 2) Apply Product suggestion -> drafted selectors stale -> Save disabled
            sugg_select.value = "0"
            await pilot.pause()
            assert preset_select.value == ExtractionPreset.PRODUCT.value
            assert save_btn.disabled is True
            assert "Press Probe to re-draft selectors before saving." in str(status.content)

            # 3) Switching back to Mention restores Save; re-applying & re-probing enables Save
            preset_select.value = ExtractionPreset.MENTION.value
            await pilot.pause()
            assert save_btn.disabled is False

            sugg_select.value = "0"
            await pilot.pause()
            assert save_btn.disabled is True

            await pilot.pause(0.25)
            await pilot.click("#btn-probe")
            await _settle_workers(pilot, app)
            assert save_btn.disabled is False

            # 4) Drafted CUSTOM probe -> editing custom fields disables Save; reverting re-enables
            preset_select.value = ExtractionPreset.CUSTOM.value
            await pilot.pause()
            fields_input.value = "url:url:required, rent:price"
            await pilot.pause(0.25)
            await pilot.click("#btn-probe")
            await _settle_workers(pilot, app)
            assert save_btn.disabled is False

            fields_input.value = "url:url:required, rent:price, bedrooms:number"
            await pilot.pause()
            assert save_btn.disabled is True
            assert "Preset or fields changed after selector drafting." in str(status.content)

            fields_input.value = "url:url:required, rent:price"
            await pilot.pause()
            assert save_btn.disabled is False

            # 5) Manual starter probe (custom_selector_yaml=None) keeps Save enabled on change
            preset_select.value = ExtractionPreset.MENTION.value
            await pilot.pause(0.25)
            await pilot.click("#btn-probe")
            await _settle_workers(pilot, app)
            assert save_btn.disabled is False

            sugg_select.value = "0"
            await pilot.pause()
            assert save_btn.disabled is False
            assert "Press Probe to re-preview or Save." in str(status.content)

    asyncio.run(_run())


def test_tui_add_source_modal_crawl_details_forwarding_staleness_and_80x24(tmp_path: Path) -> None:
    config_path, app_config, _ = _write_sqlite_config(tmp_path)
    product_suggestion = PresetSuggestion(
        label="Product Catalog",
        preset=ExtractionPreset.PRODUCT,
        detected_type="Product",
    )
    drafted_yaml = (
        'version: "1.0.0"\nconnector_type: static_html\ntier: 2\nengine: parsel_html\n'
        'item_selector: "css:div.product"\nfields:\n  canonical_url:\n'
        '    expr: ["css:a::attr(href)"]\n    required: true\n'
    )
    detail_drafted_yaml = (
        'version: "1.0.0"\nconnector_type: static_html\ntier: 2\nengine: parsel_html\n'
        'item_selector: "css:div.product_main"\n'
        'detail_page:\n  link_selector: "css:article.pod a::attr(href)"\n'
        'fields:\n  title:\n    expr: ["css:h1::text"]\n'
    )
    preview_single = DiscoveryPreview(
        source_id="books-shop",
        connector_type=ConnectorType.STATIC_HTML,
        base_url="https://books.example.com/",
        sample_mentions=(),
        contract_passed=True,
        contract_violations=(),
        custom_selector_yaml=drafted_yaml,
        needs_manual_selectors=False,
        preset=ExtractionPreset.PRODUCT,
        suggested_presets=(product_suggestion,),
    )
    preview_detail = DiscoveryPreview(
        source_id="books-shop",
        connector_type=ConnectorType.STATIC_HTML,
        base_url="https://books.example.com/",
        sample_mentions=(),
        contract_passed=True,
        contract_violations=(),
        custom_selector_yaml=detail_drafted_yaml,
        needs_manual_selectors=False,
        preset=ExtractionPreset.PRODUCT,
        suggested_presets=(product_suggestion,),
    )

    class _DetailToggleService:
        def __init__(self, items: list[DiscoveryPreview]) -> None:
            self._items = items
            self.calls: list[dict[str, Any]] = []

        def discover(
            self,
            url: str,
            *,
            source_id: str | None = None,
            existing_source_ids: Collection[str] = (),
            keywords: Sequence[str] = (),
            preset: ExtractionPreset = ExtractionPreset.MENTION,
            fields: Sequence[ExtractionFieldSpec] = (),
            allow_browser_fallback: bool = False,
            crawl_details: bool = False,
        ) -> DiscoveryPreview:
            self.calls.append({"url": url, "crawl_details": crawl_details})
            return self._items.pop(0)

    toggle_service = _DetailToggleService([preview_single, preview_detail])

    async def _run() -> None:
        # 1) Forwarding crawl_details=False -> toggle -> staleness -> re-probe crawl_details=True
        app = FaramirTuiApp(
            config_path=config_path,
            config=app_config,
            discovery_factory=lambda **kw: _FakeDiscoveryContext(toggle_service),
            environ={},
        )
        async with app.run_test(size=(130, 40), notifications=True) as pilot:
            await pilot.pause()
            await pilot.press("a")
            await pilot.pause()
            assert isinstance(app.screen, AddSourceModal)

            crawl_cb = app.screen.query_one("#add-crawl-details", Checkbox)
            save_btn = app.screen.query_one("#btn-save", Button)
            status = app.screen.query_one("#add-status", Static)
            assert crawl_cb.value is False

            app.screen.query_one("#add-url-input", Input).value = "https://books.example.com/"
            await pilot.click("#btn-probe")
            await _settle_workers(pilot, app)

            assert len(toggle_service.calls) == 1
            assert toggle_service.calls[0]["crawl_details"] is False
            assert save_btn.disabled is False

            # Toggling #add-crawl-details marks drafted selector stale and disables Save
            crawl_cb.value = True
            await pilot.pause()
            assert save_btn.disabled is True
            assert (
                "Detail crawl option changed after selector drafting." in str(status.content)
            )

            # Toggling back restores Save
            crawl_cb.value = False
            await pilot.pause()
            assert save_btn.disabled is False

            # Toggle back to True and re-Probe -> forwards crawl_details=True and enables Save
            crawl_cb.value = True
            await pilot.pause(0.25)
            await pilot.click("#btn-probe")
            await _settle_workers(pilot, app)

            assert len(toggle_service.calls) == 2
            assert toggle_service.calls[1]["crawl_details"] is True
            assert save_btn.disabled is False

        # 2) 80x24 layout regression test with #add-options-row, custom fields, and suggestions
        compact_service = _FakeDiscoveryService(preview_detail)
        compact_app = FaramirTuiApp(
            config_path=config_path,
            config=app_config,
            discovery_factory=lambda **kw: _FakeDiscoveryContext(compact_service),
            environ={},
        )
        async with compact_app.run_test(size=(80, 24), notifications=True) as pilot:
            await pilot.pause()
            await pilot.press("a")
            await pilot.pause()
            assert isinstance(compact_app.screen, AddSourceModal)

            compact_app.screen.query_one("#add-url-input", Input).value = (
                "https://books.example.com/"
            )
            await pilot.click("#btn-probe")
            await _settle_workers(pilot, compact_app)

            compact_preset: Select[str] = compact_app.screen.query_one(
                "#add-preset-select", Select
            )
            compact_preset.value = ExtractionPreset.CUSTOM.value
            await pilot.pause()

            assert compact_app.screen.query_one("#add-custom-fields-input", Input).display is True
            assert compact_app.screen.query_one("#add-save-preset-input", Input).display is True
            assert compact_app.screen.query_one("#add-suggestion-select", Select).display is True

            for btn_id in ("#btn-probe", "#btn-save", "#btn-cancel"):
                btn = compact_app.screen.query_one(btn_id, Button)
                assert btn.region.width > 0
                assert btn.region.height > 0
                assert btn.region.y >= 0
                assert btn.region.bottom <= 24

            options_row = compact_app.screen.query_one("#add-options-row")
            browser_cb = compact_app.screen.query_one("#add-allow-browser", Checkbox)
            crawl_cb_compact = compact_app.screen.query_one("#add-crawl-details", Checkbox)
            assert options_row.region.height == 1
            assert browser_cb.region.height == 1
            assert crawl_cb_compact.region.height == 1
            assert browser_cb.region.y == crawl_cb_compact.region.y
            assert browser_cb.region.right <= crawl_cb_compact.region.x
            assert crawl_cb_compact.region.right <= options_row.region.right

    asyncio.run(_run())


def test_tui_heal_worker_succeeds_with_missing_selector_path_and_broken_sibling(
    tmp_path: Path,
) -> None:
    from faramir.connectors.registry import build_default_registry
    from faramir.domain.enums import SelectorOrigin
    from faramir.domain.selectors import SelectorVersionRecord
    from faramir.infrastructure.config import load_selector_config
    from faramir.infrastructure.db.sqlite import SqliteSelectorRepository

    db_path = tmp_path / "faramir.db"
    db_url = f"sqlite:///{db_path.as_posix()}"
    config_path = tmp_path / "config.yaml"
    config_path.write_text(
        f'database_url: "{db_url}"\n'
        "schedule_interval_minutes: 360\n"
        'user_agent: "FaramirTest/0.1"\n'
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
    app_config = load_app_config(config_path, environ={})
    registry = build_default_registry()
    spec, spec_yaml = load_selector_config(
        registry.get_default_selector_path(ConnectorType.STATIC_HTML)
    )

    with SqliteDatabase(db_url) as db:
        ensure_migrations_applied(db)
        sel_repo = SqliteSelectorRepository(db)
        saved_sel = sel_repo.seed_from_yaml(
            SelectorVersionRecord.from_spec(
                source_id="demo-site",
                spec=spec,
                spec_yaml=spec_yaml,
                created_by=SelectorOrigin.GIT_SEED,
            )
        )
        run_id = uuid4()
        SqliteRunRepository(db).create_run(
            ScrapeRun(
                run_id=run_id,
                source_id="demo-site",
                connector_type=ConnectorType.STATIC_HTML,
                selector_version=saved_sel.version,
                started_at=_NOW,
                finished_at=_NOW,
                status=RunStatus.QUARANTINED,
                items_fetched=0,
                items_upserted=0,
            )
        )
        SqliteQuarantineRepository(db).save_batch(
            QuarantinedBatch(
                batch_id=uuid4(),
                run_id=run_id,
                source_id="demo-site",
                selector_version=saved_sel.version,
                status=QuarantineStatus.PENDING_REVIEW,
                item_count=0,
                source_url="https://demo.example.com/changelog",
                content_type="text/html; charset=utf-8",
                raw_payload="<html><body><article>Demo</article></body></html>",
                dom_snippet="<html><body><article>Demo</article></body></html>",
                created_at=_NOW,
            )
        )

    async def _run() -> None:
        tui_app = FaramirTuiApp(
            config_path=config_path,
            config=app_config,
            environ={},
        )
        async with tui_app.run_test(size=(130, 40), notifications=True) as pilot:
            await pilot.pause()
            await pilot.press("4")
            await pilot.pause()
            await pilot.press("h")
            await _settle_workers(pilot, tui_app)

            joined = " ".join(tui_app.recent_notifications)
            assert "SelectorConfigError" not in joined
            assert "FARAMIR_LLM_BASE_URL" in joined

    asyncio.run(_run())


def test_tui_compile_studio_rapid_format_switch_no_stale_overwrite_or_cancel_crash(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from faramir.domain.compile import CompiledDataset, CompileFormat, CompileRecipe
    from faramir.pipeline.compiler import MentionCompiler

    config_path, app_config, db_path = _write_sqlite_config(tmp_path)
    _seed_sample_data(db_path)

    orig_preview = MentionCompiler.preview
    seen_formats: list[CompileFormat] = []
    xlsx_started = threading.Event()
    release_xlsx = threading.Event()
    markdown_done = threading.Event()

    def _controlled_preview(
        self: MentionCompiler,
        recipe: CompileRecipe,
    ) -> CompiledDataset:
        seen_formats.append(recipe.format)
        if recipe.format == CompileFormat.XLSX:
            xlsx_started.set()
            release_xlsx.wait(timeout=5.0)
        dataset = orig_preview(self, recipe)
        if recipe.format == CompileFormat.MARKDOWN:
            markdown_done.set()
        return dataset

    monkeypatch.setattr(MentionCompiler, "preview", _controlled_preview)

    async def _run() -> None:
        app = FaramirTuiApp(config_path=config_path, config=app_config, environ={})
        try:
            async with app.run_test(size=(120, 36), notifications=True) as pilot:
                await pilot.pause()
                await pilot.press("C")
                await _settle_workers(pilot, app)
                assert isinstance(app.screen, CompileStudioModal)
                # Opening CompileStudioModal must trigger exactly one initial preview
                assert seen_formats == [CompileFormat.CSV]

                fmt_select: Select[str] = app.screen.query_one("#compile-format-select", Select)
                filename_input = app.screen.query_one("#compile-output-filename", Input)
                filename_input.value = "report.csv"

                # Start a slow xlsx preview, then supersede it rapidly with rss -> markdown
                fmt_select.value = CompileFormat.XLSX.value
                await pilot.pause()
                await pilot.pause()
                assert await asyncio.to_thread(xlsx_started.wait, 5.0)

                fmt_select.value = CompileFormat.RSS.value
                await pilot.pause()
                await pilot.pause()
                fmt_select.value = CompileFormat.MARKDOWN.value
                await pilot.pause()
                await pilot.pause()
                assert await asyncio.to_thread(markdown_done.wait, 5.0)

                # Release the superseded slower xlsx worker after markdown already finished
                release_xlsx.set()
                await _settle_workers(pilot, app, allow_cancelled=True)

                assert filename_input.value == "report.md"
                status_text = str(app.screen.query_one("#compile-preview-status", Static).content)
                assert "[markdown]" in status_text
                assert "[xlsx]" not in status_text
                assert "row(s) ready" in status_text
                assert "Preview failed" not in status_text
                assert list(app.recent_notifications) == []
        finally:
            release_xlsx.set()

    asyncio.run(_run())


def test_tui_compile_studio_dismiss_mid_flight_preview_is_safe(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from faramir.domain.compile import CompiledDataset, CompileRecipe
    from faramir.pipeline.compiler import MentionCompiler

    config_path, app_config, db_path = _write_sqlite_config(tmp_path)
    _seed_sample_data(db_path)

    orig_preview = MentionCompiler.preview
    preview_started = threading.Event()
    allow_finish = threading.Event()

    def _blocking_preview(
        self: MentionCompiler,
        recipe: CompileRecipe,
    ) -> CompiledDataset:
        preview_started.set()
        allow_finish.wait(timeout=5.0)
        return orig_preview(self, recipe)

    monkeypatch.setattr(MentionCompiler, "preview", _blocking_preview)

    async def _run() -> None:
        app = FaramirTuiApp(config_path=config_path, config=app_config, environ={})
        try:
            async with app.run_test(size=(120, 36), notifications=True) as pilot:
                await pilot.pause()
                await pilot.press("C")
                await pilot.pause()
                assert isinstance(app.screen, CompileStudioModal)
                assert await asyncio.to_thread(preview_started.wait, 5.0)

                # Dismiss modal via Esc while preview worker is actively running
                await pilot.press("escape")
                await pilot.pause()
                assert not isinstance(app.screen, CompileStudioModal)

                # Unblock cancelled preview thread after modal unmount and verify clean settle
                allow_finish.set()
                await _settle_workers(pilot, app, allow_cancelled=True)
                assert not isinstance(app.screen, CompileStudioModal)
                assert list(app.recent_notifications) == []
        finally:
            allow_finish.set()

    asyncio.run(_run())







