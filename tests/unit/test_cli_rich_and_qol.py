from __future__ import annotations

import ast
import io
import os
import subprocess
import sys
from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path
from types import TracebackType
from typing import Any
from uuid import UUID, uuid4

import httpx
import pytest
from rich.console import Console
from typer.testing import CliRunner

from faramir.connectors.discovery import DiscoveryPreview
from faramir.domain import (
    ConnectorTier,
    ConnectorType,
    ExtractionFieldSpec,
    ExtractionFieldType,
    ExtractionPreset,
    Mention,
    PresetSuggestion,
    QuarantinedBatch,
    QuarantineStatus,
    RawMention,
    RunStatus,
    ScrapeRun,
    SelectorOrigin,
    SelectorVersionRecord,
    SimHashCandidate,
    VolumeBaseline,
)
from faramir.harness.fixture_runner import FixtureCaseResult
from faramir.infrastructure.config import AppConfig, load_app_config
from faramir.interfaces import bootstrap as bootstrap_mod
from faramir.interfaces import cli as cli_mod
from faramir.interfaces.bootstrap import (
    DbReadContainer,
    build_db_container,
    build_initial_config_yaml,
    write_config_safely,
)
from faramir.interfaces.console import (
    SourceStatusRow,
    build_console,
    is_rich_enabled,
    render_discovery_preview,
    render_mentions_table,
    render_runs_summary,
    render_status_dashboard,
    render_verify_results,
    status_spinner,
)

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


class _SpyMentionRepo:
    def __init__(
        self,
        mentions: Sequence[Mention] = (),
        counts: Mapping[str, int] | None = None,
    ) -> None:
        self._mentions = tuple(mentions)
        self._counts = dict(counts or {})
        self.list_calls: list[dict[str, Any]] = []
        self.count_calls: list[str | None] = []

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
        self.list_calls.append(
            {
                "source_id": source_id,
                "since": since,
                "tag": tag,
                "search": search,
                "limit": limit,
            }
        )
        return self._mentions[offset : offset + limit]

    def list_extra_field_keys(
        self, *, source_ids: Sequence[str] | None = None
    ) -> tuple[str, ...]:
        return ()

    def get_by_key(self, source_id: str, external_id: str) -> Mention | None:
        return next(
            (
                m
                for m in self._mentions
                if m.source_id == source_id and m.external_id == external_id
            ),
            None,
        )

    def find_by_keys(
        self, source_id: str, external_ids: Sequence[str]
    ) -> Mapping[str, Mention]:
        wanted = set(external_ids)
        return {
            m.external_id: m
            for m in self._mentions
            if m.source_id == source_id and m.external_id in wanted
        }

    def count_by_source(self, source_id: str | None = None) -> Mapping[str, int]:
        self.count_calls.append(source_id)
        if source_id is not None:
            return {source_id: self._counts[source_id]} if source_id in self._counts else {}
        return dict(self._counts)


class _SpyRunRepo:
    def __init__(self, latest_by_source: Mapping[str, ScrapeRun] | None = None) -> None:
        self._latest = dict(latest_by_source or {})

    def create_run(self, run: ScrapeRun) -> ScrapeRun:
        return run

    def finish_run(self, run: ScrapeRun) -> None:
        return None

    def get_volume_baseline(self, source_id: str, window_days: int) -> VolumeBaseline:
        return VolumeBaseline(source_id=source_id, window_days=window_days)

    def get_latest_runs_by_source(self, source_id: str | None = None) -> Mapping[str, ScrapeRun]:
        if source_id is not None:
            return {source_id: self._latest[source_id]} if source_id in self._latest else {}
        return dict(self._latest)


class _SpySelectorRepo:
    def __init__(self, active_by_source: Mapping[str, SelectorVersionRecord] | None = None) -> None:
        self._active = dict(active_by_source or {})

    def get_active(self, source_id: str) -> SelectorVersionRecord | None:
        return self._active.get(source_id)

    def list_history(self, source_id: str, limit: int = 10) -> Sequence[SelectorVersionRecord]:
        return ()

    def seed_from_yaml(
        self, record: SelectorVersionRecord, *, force_activate: bool = False
    ) -> SelectorVersionRecord:
        return record

    def save_version(
        self, record: SelectorVersionRecord, *, activate: bool = False
    ) -> SelectorVersionRecord:
        return record


class _SpyQuarantineRepo:
    def __init__(self, pending_counts: Mapping[str, int] | None = None) -> None:
        self._counts = dict(pending_counts or {})

    def save_batch(self, batch: QuarantinedBatch) -> None:
        return None

    def list_pending(self, source_id: str | None = None) -> Sequence[QuarantinedBatch]:
        return ()

    def list_by_status(
        self, status: QuarantineStatus, source_id: str | None = None, limit: int = 100
    ) -> Sequence[QuarantinedBatch]:
        return ()

    def mark_resolved(self, batch_id: UUID, status: QuarantineStatus) -> None:
        return None

    def count_pending_by_source(self, source_id: str | None = None) -> Mapping[str, int]:
        if source_id is not None:
            return {source_id: self._counts[source_id]} if source_id in self._counts else {}
        return dict(self._counts)


def _sample_config(tmp_path: Path) -> tuple[Path, AppConfig]:
    cfg_path = tmp_path / "config.yaml"
    cfg_path.write_text(
        """
database_url: "postgresql://user:secret@localhost:5432/faramir"
schedule_interval_minutes: 60
sources:
  - source_id: hn-search
    connector_type: hacker_news
    base_url: "https://hn.algolia.com/api/v1/search_by_date"
  - source_id: static-main
    connector_type: static_html
    base_url: "https://reviews.example.com/directory"
""",
        encoding="utf-8",
    )
    return cfg_path, load_app_config(cfg_path, environ={})


def _sample_mention(source_id: str = "hn-search", body: str = "Great Postgres engine") -> Mention:
    return Mention(
        source_id=source_id,
        external_id="m-1",
        canonical_url="https://news.ycombinator.com/item?id=1",
        author_handle="alice",
        published_at=_NOW,
        fetched_at=_NOW,
        title="Postgres notes",
        body=body,
        rating=92.5,
        tags=("bug_report", "pricing"),
        content_hash="a" * 64,
        simhash=12345,
        selector_version="1.0.0+12345678",
    )


def test_is_rich_enabled_respects_plain_no_color_and_tty() -> None:
    assert is_rich_enabled(plain=False, environ={}, is_tty=True) is True
    assert is_rich_enabled(plain=True, environ={}, is_tty=True) is False
    assert is_rich_enabled(plain=False, environ={"NO_COLOR": "1"}, is_tty=True) is False
    assert is_rich_enabled(plain=False, environ={"NO_COLOR": ""}, is_tty=True) is True
    assert is_rich_enabled(plain=False, environ={}, is_tty=False) is False

    # Passing empty environ={} must NOT fall back to os.environ["NO_COLOR"]
    old_no_color = os.environ.get("NO_COLOR")
    os.environ["NO_COLOR"] = "1"
    try:
        assert is_rich_enabled(plain=False, environ={}, is_tty=True) is True
        assert is_rich_enabled(plain=False, environ=None, is_tty=True) is False
    finally:
        if old_no_color is None:
            os.environ.pop("NO_COLOR", None)
        else:
            os.environ["NO_COLOR"] = old_no_color


def test_rich_renderers_are_windows_cp1252_safe() -> None:
    raw_buffer = io.BytesIO()
    cp1252_stream = io.TextIOWrapper(raw_buffer, encoding="cp1252", errors="strict")
    console = Console(file=cp1252_stream, safe_box=True, force_terminal=True)

    run = ScrapeRun(
        run_id=uuid4(),
        source_id="hn-search",
        connector_type=ConnectorType.HACKER_NEWS,
        selector_version="1.0.0+12345678",
        status=RunStatus.SUCCEEDED,
        started_at=_NOW,
        finished_at=_NOW,
        items_fetched=10,
        items_upserted=8,
        items_deduped=1,
        items_dropped=1,
    )
    verify_res = FixtureCaseResult(
        name="hacker_news",
        passed=True,
        structural_passed=True,
        contract_passed=True,
        semantic_passed=True,
        item_count=5,
        errors=(),
    )
    status_row = SourceStatusRow(
        source_id="hn-search",
        connector="hacker_news",
        last_status="succeeded",
        last_run="2026-12-13 12:00 UTC",
        mentions=42,
        active_selector="1.0.0+12345678",
        pending_quarantine=2,
    )
    long_body = "[bold]Untrusted[/bold] " + ("PostgreSQL reliability signal " * 8)
    mention = _sample_mention(body=long_body)

    render_runs_summary([run], rich_enabled=True, console=console)
    render_verify_results([verify_res], rich_enabled=True, console=console)
    render_status_dashboard([status_row], rich_enabled=True, console=console)
    render_mentions_table([mention], rich_enabled=True, console=console)
    render_mentions_table([], rich_enabled=True, console=console)
    cp1252_stream.flush()

    rendered = raw_buffer.getvalue().decode("cp1252")
    # Strict cp1252 & ASCII check (safe_box=True prevents box-drawing UnicodeEncodeError)
    rendered.encode("cp1252", errors="strict")
    assert "hn-search" in rendered
    assert "hacker_news" in rendered
    assert "PASS" in rendered
    assert "Faramir Source Status" in rendered
    assert "1.0.0+123" in rendered
    assert "45678" in rendered
    assert "..." in rendered
    assert "No mentions found" in rendered

    # build_console and disabled status_spinner smoke checks
    built = build_console(plain=True)
    assert built.no_color is True
    with status_spinner("Working...", enabled=False):
        pass


def test_build_db_container_is_db_only_and_closes_on_error(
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
        assert min_size == 1
        assert max_size == 3
        pool = _FakePool()
        created_pools.append(pool)
        return pool

    def _forbid_http_client(*args: Any, **kwargs: Any) -> Any:
        raise AssertionError("build_db_container must never instantiate httpx.Client")

    monkeypatch.setattr(bootstrap_mod, "create_pool", _fake_create_pool)
    monkeypatch.setattr(httpx, "Client", _forbid_http_client)

    with build_db_container(cfg) as db:
        assert isinstance(db, DbReadContainer)
        assert not created_pools[-1].closed
    assert created_pools[-1].closed is True
    db.close()  # idempotent

    # Partial-init failure closes pool cleanly
    def _boom_repo(pool: Any) -> Any:
        raise RuntimeError("repo init boom")

    monkeypatch.setattr(bootstrap_mod, "PostgresQuarantineRepository", _boom_repo)
    with pytest.raises(RuntimeError, match="repo init boom"):
        build_db_container(cfg)
    assert created_pools[-1].closed is True


def test_cli_init_non_interactive_force_guard_and_interactive_prompt(tmp_path: Path) -> None:
    out_path = tmp_path / "config.yaml"

    res_ok = _RUNNER.invoke(
        cli_mod.app,
        [
            "init",
            "--output",
            str(out_path),
            "--non-interactive",
            "--sources",
            "discourse,hacker_news",
        ],
    )
    assert res_ok.exit_code == 0, res_ok.output
    assert out_path.is_file()
    text = out_path.read_text(encoding="utf-8")
    assert 'database_url: "${DATABASE_URL:-sqlite:///faramir.db}"' in text
    assert "postgresql://" not in text
    assert "faramir migrate" in res_ok.output
    assert "faramir run" in res_ok.output

    validated = load_app_config(
        out_path,
        environ={"DATABASE_URL": "postgresql://faramir:faramir@localhost:5432/faramir"},
    )
    assert [s.connector_type for s in validated.sources] == [
        ConnectorType.DISCOURSE,
        ConnectorType.HACKER_NEWS,
    ]

    # Refuses overwrite without --force (exit 1)
    res_refuse = _RUNNER.invoke(
        cli_mod.app,
        ["init", "--output", str(out_path), "--non-interactive"],
    )
    assert res_refuse.exit_code == 1

    # Overwrites cleanly with --force (exit 0)
    res_force = _RUNNER.invoke(
        cli_mod.app,
        [
            "init",
            "--output",
            str(out_path),
            "--non-interactive",
            "--force",
            "--sources",
            "rss_atom,static_html",
        ],
    )
    assert res_force.exit_code == 0, res_force.output
    overwritten = load_app_config(
        out_path,
        environ={"DATABASE_URL": "postgresql://faramir:faramir@localhost:5432/faramir"},
    )
    assert [s.connector_type for s in overwritten.sources] == [
        ConnectorType.RSS_ATOM,
        ConnectorType.STATIC_HTML,
    ]

    # Interactive prompt path via CliRunner(input=...)
    interactive_path = tmp_path / "interactive.yaml"
    res_interactive = _RUNNER.invoke(
        cli_mod.app,
        ["init", "--output", str(interactive_path)],
        input="discourse,static_html\npostgres, billing\n120\ny\n",
    )
    assert res_interactive.exit_code == 0, res_interactive.output
    interactive_cfg = load_app_config(
        interactive_path,
        environ={"DATABASE_URL": "postgresql://faramir:faramir@localhost:5432/faramir"},
    )
    assert interactive_cfg.schedule_interval_minutes == 120
    assert [s.connector_type for s in interactive_cfg.sources] == [
        ConnectorType.DISCOURSE,
        ConnectorType.STATIC_HTML,
    ]
    assert interactive_cfg.sources[0].keywords == ("postgres", "billing")

    # write_config_safely rejects invalid YAML before creating destination
    bad_dest = tmp_path / "should_not_exist.yaml"
    with pytest.raises((ValueError, Exception)):
        write_config_safely("database_url: 123\nunknown_field: true\n", bad_dest)
    assert not bad_dest.exists()

    # build_initial_config_yaml validates empty connector list
    with pytest.raises(ValueError, match="At least one connector"):
        build_initial_config_yaml(connector_types=(), keywords=())


def test_cli_status_and_inspect_use_db_container_only(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    cfg_path, cfg = _sample_config(tmp_path)
    latest_run = ScrapeRun(
        run_id=uuid4(),
        source_id="hn-search",
        connector_type=ConnectorType.HACKER_NEWS,
        selector_version="1.0.0+11111111",
        status=RunStatus.SUCCEEDED,
        started_at=_NOW,
        finished_at=_NOW,
        items_fetched=20,
    )
    active_selector = SelectorVersionRecord(
        source_id="hn-search",
        connector_type=ConnectorType.HACKER_NEWS,
        version="1.0.0",
        tier=ConnectorTier.API_FEED,
        spec_yaml="version: '1.0.0'\n",
        spec_hash="1" * 64,
        is_active=True,
        created_by=SelectorOrigin.GIT_SEED,
    )
    sample_mention = _sample_mention(source_id="hn-search")

    mention_repo = _SpyMentionRepo(
        mentions=[sample_mention],
        counts={"hn-search": 42},
    )
    run_repo = _SpyRunRepo(latest_by_source={"hn-search": latest_run})
    selector_repo = _SpySelectorRepo(active_by_source={"hn-search": active_selector})
    quarantine_repo = _SpyQuarantineRepo(pending_counts={"hn-search": 3})
    db_calls: list[AppConfig] = []

    def _fake_build_db_container(app_cfg: AppConfig) -> DbReadContainer:
        db_calls.append(app_cfg)
        return DbReadContainer(
            config=app_cfg,
            pool=_FakePool(),
            mention_repo=mention_repo,
            run_repo=run_repo,
            selector_repo=selector_repo,
            quarantine_repo=quarantine_repo,
        )

    def _forbid_full_container(*args: Any, **kwargs: Any) -> Any:
        raise AssertionError("status/inspect must never call build_container")

    def _forbid_http_client(*args: Any, **kwargs: Any) -> Any:
        raise AssertionError("status/inspect must never instantiate httpx.Client")

    monkeypatch.setattr(cli_mod, "build_db_container", _fake_build_db_container)
    monkeypatch.setattr(cli_mod, "build_container", _forbid_full_container)
    monkeypatch.setattr(httpx, "Client", _forbid_http_client)

    # 1. faramir --plain status (all sources)
    res_status = _RUNNER.invoke(cli_mod.app, ["--plain", "status", "--config", str(cfg_path)])
    assert res_status.exit_code == 0, res_status.output
    assert "hn-search" in res_status.output
    assert "mentions=42" in res_status.output
    assert "pending_quarantine=3" in res_status.output
    assert "1.0.0+11111111" in res_status.output
    assert "static-main" in res_status.output
    assert "last_status=never" in res_status.output
    assert "active_selector=unseeded" in res_status.output
    assert len(db_calls) == 1

    # 2. faramir status --source hn-search & unknown --source -> exit 2
    res_one = _RUNNER.invoke(
        cli_mod.app, ["status", "--config", str(cfg_path), "--source", "hn-search"]
    )
    assert res_one.exit_code == 0, res_one.output
    assert "hn-search" in res_one.output
    assert "static-main" not in res_one.output

    res_bad_src = _RUNNER.invoke(
        cli_mod.app, ["status", "--config", str(cfg_path), "--source", "does-not-exist"]
    )
    assert res_bad_src.exit_code == 2

    # 3. faramir inspect with all filters
    res_inspect = _RUNNER.invoke(
        cli_mod.app,
        [
            "--plain",
            "inspect",
            "--config",
            str(cfg_path),
            "--source",
            "hn-search",
            "--tag",
            "bug_report",
            "--search",
            "Postgres",
            "--since",
            "2026-12-13T00:00:00Z",
            "--limit",
            "15",
        ],
    )
    assert res_inspect.exit_code == 0, res_inspect.output
    assert "hn-search" in res_inspect.output
    assert "alice" in res_inspect.output
    assert "Great Postgres engine" in res_inspect.output
    assert mention_repo.list_calls[-1] == {
        "source_id": "hn-search",
        "since": datetime(2026, 12, 13, 0, 0, tzinfo=UTC),
        "tag": "bug_report",
        "search": "Postgres",
        "limit": 15,
    }

    # 4. Empty result state
    empty_repo = _SpyMentionRepo(mentions=())
    monkeypatch.setattr(
        cli_mod,
        "build_db_container",
        lambda app_cfg: DbReadContainer(
            config=app_cfg,
            pool=_FakePool(),
            mention_repo=empty_repo,
            run_repo=run_repo,
            selector_repo=selector_repo,
            quarantine_repo=quarantine_repo,
        ),
    )
    res_empty = _RUNNER.invoke(cli_mod.app, ["inspect", "--config", str(cfg_path)])
    assert res_empty.exit_code == 0, res_empty.output
    assert "No mentions found" in res_empty.output

    # 5. Invalid --since and --limit 0 -> exit 2
    res_bad_since = _RUNNER.invoke(
        cli_mod.app, ["inspect", "--config", str(cfg_path), "--since", "not-a-date"]
    )
    assert res_bad_since.exit_code == 2

    res_bad_limit = _RUNNER.invoke(
        cli_mod.app, ["inspect", "--config", str(cfg_path), "--limit", "0"]
    )
    assert res_bad_limit.exit_code == 2


def test_gitignore_ignores_config_yaml_but_keeps_config_example_yaml() -> None:
    gitignore_lines = {
        line.strip()
        for line in (_REPO_ROOT / ".gitignore").read_text(encoding="utf-8").splitlines()
        if line.strip() and not line.strip().startswith("#")
    }
    assert "config.yaml" in gitignore_lines
    assert "config.example.yaml" not in gitignore_lines

    ignored = subprocess.run(
        ["git", "check-ignore", "-q", "config.yaml"],
        cwd=_REPO_ROOT,
        check=False,
    )
    assert ignored.returncode == 0

    example = subprocess.run(
        ["git", "check-ignore", "-q", "config.example.yaml"],
        cwd=_REPO_ROOT,
        check=False,
    )
    assert example.returncode == 1


def test_rich_is_isolated_strictly_to_interfaces_console() -> None:
    src_root = _REPO_ROOT / "src" / "faramir"
    for py_file in src_root.rglob("*.py"):
        rel_parts = py_file.relative_to(src_root).parts
        if rel_parts == ("interfaces", "console.py"):
            continue
        tree = ast.parse(py_file.read_text(encoding="utf-8"))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                roots = {alias.name.split(".")[0] for alias in node.names}
                assert "rich" not in roots, f"Forbidden rich import in {py_file}"
            elif isinstance(node, ast.ImportFrom) and node.module:
                root = node.module.split(".")[0]
                assert root != "rich", f"Forbidden rich import in {py_file}"

    script = (
        "import sys, "
        "faramir.domain, faramir.ports, faramir.pipeline, faramir.harness, "
        "faramir.healing, faramir.connectors, faramir.infrastructure; "
        "loaded = [m for m in sys.modules if m == 'rich' or m.startswith('rich.')]; "
        "assert not loaded, f'rich imported outside interfaces: {loaded}'"
    )
    subprocess.run(
        [sys.executable, "-c", script],
        check=True,
        env={**os.environ, "PYTHONPATH": str(src_root.parent)},
    )


def test_render_discovery_preview_displays_detected_schemas_plain_rich_and_cp1252(
    capsys: pytest.CaptureFixture[str],
) -> None:
    preview = DiscoveryPreview(
        source_id="events-example-com",
        connector_type=ConnectorType.STATIC_HTML,
        base_url="https://events.example.com",
        sample_mentions=(),
        contract_passed=False,
        contract_violations=(),
        needs_manual_selectors=True,
        notes=("Manual selectors required.",),
        suggested_presets=(
            PresetSuggestion(
                label="Product Catalog",
                preset=ExtractionPreset.PRODUCT,
                detected_type="Product",
            ),
            PresetSuggestion(
                label="Event",
                preset=ExtractionPreset.CUSTOM,
                fields=(
                    ExtractionFieldSpec(
                        name="title", field_type=ExtractionFieldType.STRING, required=True
                    ),
                    ExtractionFieldSpec(
                        name="url", field_type=ExtractionFieldType.URL, required=True
                    ),
                ),
                detected_type="Event",
            ),
        ),
    )

    render_discovery_preview(preview, rich_enabled=False)
    plain_out = capsys.readouterr().out
    assert "Detected page schemas: Product Catalog (Product), Event (Event)" in plain_out

    raw_buffer = io.BytesIO()
    cp1252_stream = io.TextIOWrapper(raw_buffer, encoding="cp1252", errors="strict")
    rich_console = Console(file=cp1252_stream, safe_box=True, force_terminal=True)
    render_discovery_preview(preview, rich_enabled=True, console=rich_console)
    cp1252_stream.flush()
    rendered = raw_buffer.getvalue().decode("cp1252")
    rendered.encode("cp1252", errors="strict")
    assert "Detected page schemas:" in rendered
    assert "Product Catalog (Product), Event (Event)" in rendered


def test_render_discovery_preview_sanitizes_cjk_and_emoji_on_cp1252_but_preserves_utf8(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    unicode_preview = DiscoveryPreview(
        source_id="intl-shop",
        connector_type=ConnectorType.STATIC_HTML,
        base_url="https://intl.example.com/catalog",
        sample_mentions=(
            RawMention(
                source_id="intl-shop",
                selector_version="1.0.0",
                fetched_at=_NOW,
                author_handle="kenji",
                published_at=_NOW,
                title="Deal \u65e5\u672c\u8a9e \U0001f680",
                body="Launch \u65e5\u672c\u8a9e \U0001f680 \u20ac50",
                canonical_url="https://intl.example.com/item/1",
            ),
        ),
        contract_passed=True,
        contract_violations=(),
        notes=("Fetched \u65e5\u672c\u8a9e \U0001f680",),
        suggested_presets=(
            PresetSuggestion(
                label="Shop \u65e5\u672c\u8a9e \U0001f680",
                preset=ExtractionPreset.PRODUCT,
                detected_type="Product",
            ),
        ),
    )

    # 1. Strict cp1252 Rich Console -> zero UnicodeEncodeError
    rich_cp_buf = io.BytesIO()
    rich_cp_stream = io.TextIOWrapper(rich_cp_buf, encoding="cp1252", errors="strict")
    rich_cp_console = Console(file=rich_cp_stream, safe_box=True, force_terminal=True)
    render_discovery_preview(unicode_preview, rich_enabled=True, console=rich_cp_console)
    rich_cp_stream.flush()
    rich_cp_text = rich_cp_buf.getvalue().decode("cp1252")
    rich_cp_text.encode("cp1252", errors="strict")
    assert "Detected page schemas:" in rich_cp_text
    assert "Launch" in rich_cp_text

    # 2. Strict cp1252 plain sys.stdout -> zero UnicodeEncodeError
    plain_cp_buf = io.BytesIO()
    plain_cp_stream = io.TextIOWrapper(plain_cp_buf, encoding="cp1252", errors="strict")
    monkeypatch.setattr(sys, "stdout", plain_cp_stream)
    render_discovery_preview(unicode_preview, rich_enabled=False)
    plain_cp_stream.flush()
    plain_cp_text = plain_cp_buf.getvalue().decode("cp1252")
    plain_cp_text.encode("cp1252", errors="strict")
    assert "Detected page schemas:" in plain_cp_text
    assert "Launch" in plain_cp_text

    # 3. UTF-8 streams preserve CJK & emoji intact in both plain and Rich modes
    rich_utf_buf = io.BytesIO()
    rich_utf_stream = io.TextIOWrapper(rich_utf_buf, encoding="utf-8", errors="strict")
    rich_utf_console = Console(file=rich_utf_stream, safe_box=True, force_terminal=True)
    render_discovery_preview(unicode_preview, rich_enabled=True, console=rich_utf_console)
    rich_utf_stream.flush()
    rich_utf_text = rich_utf_buf.getvalue().decode("utf-8")
    assert "\u65e5\u672c\u8a9e" in rich_utf_text
    assert "\U0001f680" in rich_utf_text

    plain_utf_buf = io.BytesIO()
    plain_utf_stream = io.TextIOWrapper(plain_utf_buf, encoding="utf-8", errors="strict")
    monkeypatch.setattr(sys, "stdout", plain_utf_stream)
    render_discovery_preview(unicode_preview, rich_enabled=False)
    plain_utf_stream.flush()
    plain_utf_text = plain_utf_buf.getvalue().decode("utf-8")
    assert "\u65e5\u672c\u8a9e" in plain_utf_text
    assert "\U0001f680" in plain_utf_text


def test_cli_init_global_workspace_mutual_exclusion_and_local_default(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    global_home = tmp_path / "isolated_home" / ".faramir"
    work_dir = tmp_path / "work"
    work_dir.mkdir()
    monkeypatch.setenv("FARAMIR_HOME", str(global_home))
    monkeypatch.chdir(work_dir)

    # 1. --global creates $FARAMIR_HOME/config.yaml (including parent dir) and leaves CWD empty
    res_global = _RUNNER.invoke(cli_mod.app, ["init", "--global", "--non-interactive"])
    assert res_global.exit_code == 0, res_global.output
    assert (global_home / "config.yaml").is_file()
    assert list(work_dir.iterdir()) == []

    # 2. --global + --output together fails cleanly with non-zero exit code
    res_conflict = _RUNNER.invoke(
        cli_mod.app,
        ["init", "--global", "--output", str(work_dir / "foo.yaml"), "--non-interactive"],
    )
    assert res_conflict.exit_code != 0
    assert "--global" in res_conflict.output and "--output" in res_conflict.output
    assert not (work_dir / "foo.yaml").exists()

    # 3. Plain `faramir init` still creates ./config.yaml in CWD
    res_local = _RUNNER.invoke(cli_mod.app, ["init", "--non-interactive"])
    assert res_local.exit_code == 0, res_local.output
    assert (work_dir / "config.yaml").is_file()


def test_rich_renderers_preserve_literal_substrings_with_external_default_highlight_console(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from faramir.domain.memory import SitePlaybook, StrategyLesson
    from faramir.interfaces.console import render_doctor_report, render_memory_show
    from faramir.interfaces.doctor import DoctorCheck, DoctorReport

    # 1. render_discovery_preview with external stock Console (default highlight=True)
    preview = DiscoveryPreview(
        source_id="events-example-com",
        connector_type=ConnectorType.STATIC_HTML,
        base_url="https://events.example.com/list",
        sample_mentions=(),
        contract_passed=False,
        contract_violations=("Field 'published_at' null rate 1.0 > 0.15",),
        needs_manual_selectors=True,
        notes=("Re-run with --allow-browser (requires faramir[browser]).",),
        suggested_presets=(
            PresetSuggestion(
                label="Product Catalog",
                preset=ExtractionPreset.PRODUCT,
                detected_type="Product",
            ),
            PresetSuggestion(
                label="Event",
                preset=ExtractionPreset.CUSTOM,
                fields=(
                    ExtractionFieldSpec(
                        name="title", field_type=ExtractionFieldType.STRING, required=True
                    ),
                    ExtractionFieldSpec(
                        name="url", field_type=ExtractionFieldType.URL, required=True
                    ),
                ),
                detected_type="Event",
            ),
        ),
    )
    disc_buf = io.StringIO()
    stock_disc_console = Console(
        file=disc_buf,
        safe_box=True,
        force_terminal=True,
        color_system="standard",
        width=160,
    )
    render_discovery_preview(preview, rich_enabled=True, console=stock_disc_console)
    disc_rendered = disc_buf.getvalue()
    assert "\x1b[" in disc_rendered  # intentional Rich markup still styled
    assert "events-example-com (static_html) -> https://events.example.com/list" in disc_rendered
    assert "Product Catalog (Product), Event (Event)" in disc_rendered
    assert "(requires faramir[browser])" in disc_rendered
    assert "Field 'published_at' null rate 1.0 > 0.15" in disc_rendered

    # 2. render_memory_show with external stock Console (default highlight=True)
    playbook = SitePlaybook(
        domain="books.example.com",
        requires_js=True,
        strategy_health="degraded",
        consecutive_failures=2,
        verified_preset="product",
        verified_item_selector="css:article.product_pod",
        verified_detail_link_selector="css:h3 a::attr(href)",
        verified_pagination_mode="next_link",
        verified_extra_fields=("price", "rating"),
        last_verified_at=_NOW,
        last_status="succeeded",
        superseded_lessons=(
            StrategyLesson(
                status="degraded",
                item_selector="css:div.legacy",
                detail_link_selector="css:a.old::attr(href)",
                failure_reason="empty_batch",
                recorded_at=_NOW,
            ),
        ),
        operator_notes="Check https://books.example.com/catalogue (page 1).",
    )
    mem_buf = io.StringIO()
    stock_mem_console = Console(
        file=mem_buf,
        safe_box=True,
        force_terminal=True,
        color_system="standard",
        width=160,
    )
    render_memory_show(playbook, rich_enabled=True, console=stock_mem_console)
    mem_rendered = mem_buf.getvalue()
    assert "\x1b[" in mem_rendered
    assert "requires_js: true" in mem_rendered
    assert "consecutive_failures: 2" in mem_rendered
    assert "verified_detail_link_selector: css:h3 a::attr(href)" in mem_rendered
    assert "- [degraded] item=css:div.legacy detail=css:a.old::attr(href)" in mem_rendered
    assert "reason=empty_batch" in mem_rendered
    assert "Check https://books.example.com/catalogue (page 1)." in mem_rendered

    # 3. render_doctor_report under forced ANSI color
    monkeypatch.delenv("NO_COLOR", raising=False)
    monkeypatch.setenv("FORCE_COLOR", "1")
    monkeypatch.setenv("TERM", "xterm-256color")
    doc_buf = io.StringIO()
    report = DoctorReport(
        version="0.4.1",
        python_version="3.11.9",
        config_path="/tmp/faramir/config.yaml",
        config_source="explicit --config",
        checks=(
            DoctorCheck(
                name="workspace_config",
                status="pass",
                summary="Loaded /tmp/faramir/config.yaml (explicit --config).",
            ),
        ),
    )
    render_doctor_report(report, use_rich=True, stream=doc_buf)
    doc_rendered = doc_buf.getvalue()
    assert "\x1b[" in doc_rendered
    assert "v0.4.1 (Python 3.11.9)" in doc_rendered
    assert "/tmp/faramir/config.yaml (explicit --config)" in doc_rendered



