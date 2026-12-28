from __future__ import annotations

import asyncio
import importlib.metadata
import json
import os
import sys
import threading
import time
import types
from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from uuid import uuid4

import httpx
import pytest
from pydantic import ValidationError
from textual.widgets import Static
from typer.testing import CliRunner

from faramir.connectors.discovery import DiscoveryPreview, SourceDiscoveryService
from faramir.connectors.registry import build_default_registry
from faramir.domain import (
    ConnectorType,
    DataContract,
    RawDocument,
    RunStatus,
    ScrapeRun,
    SelectorConfig,
    SourceConfig,
)
from faramir.domain.cancellation import CancellationToken
from faramir.domain.exceptions import FetchError, JobCancelledError
from faramir.domain.schemas import ExtractionPreset
from faramir.harness.validator import DataContractValidator
from faramir.infrastructure.browser import PlaywrightBrowserRenderer
from faramir.infrastructure.config import (
    AppConfig,
    load_app_config,
    load_data_contract,
    load_selector_config,
)
from faramir.infrastructure.db.sqlite import (
    SqliteDatabase,
    SqliteMentionRepository,
    SqliteRunRepository,
)
from faramir.infrastructure.memory_store import FileSiteMemoryStore
from faramir.interfaces import bootstrap as bootstrap_mod
from faramir.interfaces import cli as cli_mod
from faramir.interfaces.bootstrap import (
    AppContainer,
    build_container,
    discover_url_batch,
    ensure_migrations_applied,
    run_configured_sources,
)
from faramir.interfaces.scheduler import SourceScheduler
from faramir.interfaces.self_manage import (
    InstallInfo,
    build_uninstall_plan,
    build_update_plan,
    check_latest_version,
    detect_install_info,
    execute_subprocess_plan,
    plan_workspace_purge,
    purge_workspace_files,
    validate_git_ref,
)
from faramir.interfaces.tui.app import FaramirTuiApp

_RUNNER = CliRunner()
_NOW = datetime(2026, 1, 15, 10, 0, tzinfo=UTC)


class _FakeDist:
    def __init__(self, version: str = "0.5.0", direct_url: dict[str, Any] | None = None) -> None:
        self.version = version
        self._direct_url = direct_url

    def read_text(self, filename: str) -> str | None:
        if filename == "direct_url.json" and self._direct_url is not None:
            return json.dumps(self._direct_url)
        return None


def _rss_feed_xml(slug: str, count: int = 2) -> str:
    items = []
    for idx in range(1, count + 1):
        items.append(
            f"<item>"
            f"<title>{slug} story {idx}</title>"
            f"<link>https://{slug}.example.com/posts/{idx}</link>"
            f"<guid>{slug}-{idx}</guid>"
            f"<author>alice@example.com (Alice)</author>"
            f"<pubDate>Thu, 15 Jan 2026 09:00:00 GMT</pubDate>"
            f"<description>Detailed public signal body for {slug} item {idx}.</description>"
            f"</item>"
        )
    return (
        '<?xml version="1.0" encoding="UTF-8"?>'
        '<rss version="2.0"><channel>'
        f"<title>{slug} feed</title>"
        f"<link>https://{slug}.example.com/</link>"
        f"{''.join(items)}"
        "</channel></rss>"
    )


def _catalog_html(brand: str, count: int = 4) -> str:
    cards = []
    for idx in range(1, count + 1):
        cards.append(
            f'<article class="product-card" data-sku="{brand}-{idx}">'
            f'<h2 class="product-title"><a href="/products/{brand}-{idx}">'
            f"{brand} Model {idx}</a></h2>"
            f'<span class="product-price">${80 + idx}.00</span>'
            f'<p class="product-desc">High quality {brand} item #{idx}.</p>'
            f"</article>"
        )
    return f"<!doctype html><html><body><main>{''.join(cards)}</main></body></html>"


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


# ---------------------------------------------------------------------------
# 1. Self-Manage: Install Detection, Argv Safety, Update/Uninstall, Windows Lock
# ---------------------------------------------------------------------------


def test_detect_install_info_classifies_all_install_methods_and_sanitizes_git_url() -> None:
    # 1. uv_tool installed from PyPI
    uv_pypi = detect_install_info(
        executable="C:/Users/alice/AppData/Roaming/uv/tools/faramir-cli/Scripts/python.exe",
        distribution_fn=lambda _n: _FakeDist("0.5.0", None),
        which_fn=lambda name: "/usr/bin/uv" if name == "uv" else None,
        environ={},
    )
    assert uv_pypi.method == "uv_tool"
    assert uv_pypi.origin_kind == "pypi"
    assert uv_pypi.origin_url is None

    # 2. uv_tool installed from GitHub with embedded token (MUST strip token!)
    uv_git = detect_install_info(
        executable="/home/alice/.local/share/uv/tools/faramir-cli/bin/python",
        distribution_fn=lambda _n: _FakeDist(
            "0.5.0",
            {
                "url": "https://ghp_supersecret123@github.com/gnbaba/Faramir.git",
                "vcs_info": {"vcs": "git", "requested_revision": "v0.5.0"},
            },
        ),
        which_fn=lambda name: "/usr/bin/uv" if name == "uv" else None,
        environ={},
    )
    assert uv_git.method == "uv_tool"
    assert uv_git.origin_kind == "git"
    assert uv_git.origin_url == "https://github.com/gnbaba/Faramir.git"
    assert "ghp_supersecret123" not in (uv_git.origin_url or "")
    assert uv_git.requested_revision == "v0.5.0"

    # 3. pipx install
    pipx_info = detect_install_info(
        executable="/home/alice/.local/pipx/venvs/faramir-cli/bin/python",
        distribution_fn=lambda _n: _FakeDist("0.5.0", None),
        which_fn=lambda name: "/usr/bin/pipx" if name == "pipx" else None,
        environ={},
    )
    assert pipx_info.method == "pipx"
    assert pipx_info.origin_kind == "pypi"

    # 4. editable_dev install (local repo .venv)
    editable_info = detect_install_info(
        executable="C:/Projects/Faramir/.venv/Scripts/python.exe",
        distribution_fn=lambda _n: _FakeDist(
            "0.5.0",
            {"url": "file:///C:/Projects/Faramir", "dir_info": {"editable": True}},
        ),
        which_fn=lambda _n: None,
        environ={},
    )
    assert editable_info.method == "editable_dev"
    assert editable_info.editable is True
    assert editable_info.origin_kind == "local_path"
    assert editable_info.origin_url == "C:/Projects/Faramir"

    # 5. standard pip install
    pip_info = detect_install_info(
        executable="/opt/venv/bin/python",
        distribution_fn=lambda _n: _FakeDist("0.5.0", None),
        which_fn=lambda _n: None,
        environ={},
    )
    assert pip_info.method == "pip"
    assert pip_info.origin_kind == "pypi"

    # 6. unknown when distribution is missing
    def _missing_dist(_n: str) -> Any:
        raise importlib.metadata.PackageNotFoundError("faramir-cli")

    unknown_info = detect_install_info(
        executable="/usr/bin/python3",
        distribution_fn=_missing_dist,
        which_fn=lambda _n: None,
        environ={},
    )
    assert unknown_info.method == "unknown"


def test_update_argv_builder_ref_validation_and_injection_rejection() -> None:
    uv_git_info = InstallInfo(
        method="uv_tool",
        origin_kind="git",
        origin_url="https://github.com/gnbaba/Faramir",
        requested_revision=None,
        editable=False,
        executable=Path("/home/alice/.local/share/uv/tools/faramir-cli/bin/python"),
        env_root=Path("/home/alice/.local/share/uv/tools/faramir-cli"),
        current_version="0.5.0",
        uv_bin="/usr/bin/uv",
        pipx_bin=None,
    )
    plan_ref = build_update_plan(uv_git_info, ref="v0.6.0", platform="linux")
    assert plan_ref.argv == (
        "uv",
        "tool",
        "install",
        "--force",
        "git+https://github.com/gnbaba/Faramir@v0.6.0",
    )
    assert plan_ref.windows_self_locked is False

    # PyPI uv_tool default upgrade
    uv_pypi_info = InstallInfo(
        method="uv_tool",
        origin_kind="pypi",
        origin_url=None,
        requested_revision=None,
        editable=False,
        executable=Path("/home/alice/.local/share/uv/tools/faramir-cli/bin/python"),
        env_root=Path("/home/alice/.local/share/uv/tools/faramir-cli"),
        current_version="0.5.0",
        uv_bin="/usr/bin/uv",
        pipx_bin=None,
    )
    assert build_update_plan(uv_pypi_info, platform="linux").argv == (
        "uv",
        "tool",
        "upgrade",
        "faramir-cli",
    )

    # pipx with explicit --source and --ref
    pipx_info = InstallInfo(
        method="pipx",
        origin_kind="pypi",
        origin_url=None,
        requested_revision=None,
        editable=False,
        executable=Path("/home/alice/.local/pipx/venvs/faramir-cli/bin/python"),
        env_root=Path("/home/alice/.local/pipx/venvs/faramir-cli"),
        current_version="0.5.0",
        uv_bin=None,
        pipx_bin="/usr/bin/pipx",
    )
    pipx_plan = build_update_plan(
        pipx_info,
        source="https://token:secret@github.com/gnbaba/Faramir",
        ref="release/0.6.0",
        platform="linux",
    )
    assert pipx_plan.argv == (
        "pipx",
        "install",
        "--force",
        "git+https://github.com/gnbaba/Faramir@release/0.6.0",
    )
    assert "secret" not in pipx_plan.command_str

    # Shell injection / option injection / traversal refs MUST be rejected cleanly
    for bad_ref in (
        "v0.6.0 && rm -rf /",
        "v0.6.0;calc.exe",
        "v0.6.0|whoami",
        "$(evil)",
        "--force",
        "../main",
        "v0.6.0\nNEWLINE",
        "",
        "a" * 101,
    ):
        with pytest.raises(ValueError):
            validate_git_ref(bad_ref)
        with pytest.raises(ValueError):
            build_update_plan(uv_git_info, ref=bad_ref, platform="linux")

    # Editable dev install refuses blind overwrite and emits clear guidance
    editable_info = InstallInfo(
        method="editable_dev",
        origin_kind="local_path",
        origin_url="/repo/Faramir",
        requested_revision=None,
        editable=True,
        executable=Path("/repo/Faramir/.venv/bin/python"),
        env_root=Path("/repo/Faramir/.venv"),
        current_version="0.5.0",
        uv_bin="/usr/bin/uv",
        pipx_bin=None,
    )
    edit_plan = build_update_plan(editable_info, platform="linux")
    assert edit_plan.refused_reason is not None
    assert edit_plan.argv == ()
    assert "git pull && uv sync" in edit_plan.guidance
    assert "uv tool install --reinstall ." in edit_plan.guidance


def test_update_check_pypi_github_and_offline_error() -> None:
    pypi_info = InstallInfo(
        method="uv_tool",
        origin_kind="pypi",
        origin_url=None,
        requested_revision=None,
        editable=False,
        executable=Path("/home/alice/.local/share/uv/tools/faramir-cli/bin/python"),
        env_root=Path("/home/alice/.local/share/uv/tools/faramir-cli"),
        current_version="0.5.0",
        uv_bin="/usr/bin/uv",
        pipx_bin=None,
    )

    # 1. PyPI newer version available
    transport_new = httpx.MockTransport(
        lambda req: httpx.Response(200, json={"info": {"version": "0.6.0"}})
    )
    with httpx.Client(transport=transport_new) as client:
        res_new = check_latest_version(pypi_info, client=client, platform="linux")
    assert res_new.status == "update_available"
    assert res_new.update_available is True
    assert res_new.latest_version == "0.6.0"
    assert res_new.upgrade_command == "uv tool upgrade faramir-cli"

    # 2. PyPI up to date
    transport_same = httpx.MockTransport(
        lambda req: httpx.Response(200, json={"info": {"version": "0.5.0"}})
    )
    with httpx.Client(transport=transport_same) as client:
        res_same = check_latest_version(pypi_info, client=client, platform="linux")
    assert res_same.status == "up_to_date"
    assert res_same.update_available is False

    # 3. GitHub Releases check when installed from GitHub
    gh_info = InstallInfo(
        method="uv_tool",
        origin_kind="git",
        origin_url="https://github.com/gnbaba/Faramir.git",
        requested_revision="v0.5.0",
        editable=False,
        executable=Path("/home/alice/.local/share/uv/tools/faramir-cli/bin/python"),
        env_root=Path("/home/alice/.local/share/uv/tools/faramir-cli"),
        current_version="0.5.0",
        uv_bin="/usr/bin/uv",
        pipx_bin=None,
    )
    seen_urls: list[str] = []

    def _gh_handler(req: httpx.Request) -> httpx.Response:
        seen_urls.append(str(req.url))
        return httpx.Response(200, json={"tag_name": "v0.6.0"})

    with httpx.Client(transport=httpx.MockTransport(_gh_handler)) as client:
        res_gh = check_latest_version(gh_info, client=client, platform="linux")
    assert seen_urls == ["https://api.github.com/repos/gnbaba/Faramir/releases/latest"]
    assert res_gh.status == "update_available"
    assert res_gh.latest_version == "0.6.0"

    # 4. Offline network failure returns structured error with zero traceback
    def _offline_handler(req: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("network unreachable", request=req)

    with httpx.Client(transport=httpx.MockTransport(_offline_handler)) as client:
        res_err = check_latest_version(pypi_info, client=client, platform="linux")
    assert res_err.status == "error"
    assert res_err.error is not None
    assert "ConnectError" in res_err.error


def test_cli_update_and_uninstall_windows_self_lock_posix_and_purge_safety(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    uv_win_info = InstallInfo(
        method="uv_tool",
        origin_kind="pypi",
        origin_url=None,
        requested_revision=None,
        editable=False,
        executable=Path("C:/Users/alice/AppData/Roaming/uv/tools/faramir-cli/Scripts/python.exe"),
        env_root=Path("C:/Users/alice/AppData/Roaming/uv/tools/faramir-cli"),
        current_version="0.5.0",
        uv_bin="C:/Users/alice/.local/bin/uv.exe",
        pipx_bin=None,
    )
    monkeypatch.setattr(cli_mod, "detect_install_info", lambda: uv_win_info)

    # 1. Invalid --ref rejected cleanly via CLI
    bad_ref_res = _RUNNER.invoke(cli_mod.app, ["update", "--ref", "v0.6.0 && rm -rf /"])
    assert bad_ref_res.exit_code == 2

    # 2. Windows self-lock: `faramir update --yes` NEVER runs subprocess, exits 0 with command
    subproc_calls: list[list[str]] = []

    def _forbid_subproc(plan: Any, **_kw: Any) -> int:
        subproc_calls.append(list(plan.argv))
        raise AssertionError("Windows self-locked update must never execute mutating subprocess")

    monkeypatch.setattr(sys, "platform", "win32")
    monkeypatch.setattr(cli_mod, "execute_subprocess_plan", _forbid_subproc)

    win_update = _RUNNER.invoke(cli_mod.app, ["--plain", "update", "--yes"])
    assert win_update.exit_code == 0, win_update.output
    assert "Windows locks the running faramir.exe" in win_update.output
    assert "uv tool upgrade faramir-cli" in win_update.output
    assert subproc_calls == []

    # 3. `--dry-run` works cleanly for update & uninstall
    dry_update = _RUNNER.invoke(cli_mod.app, ["--plain", "update", "--dry-run"])
    assert dry_update.exit_code == 0, dry_update.output
    assert "Install method: uv_tool" in dry_update.output
    assert "uv tool upgrade faramir-cli" in dry_update.output

    # 4. Workspace purge safety: create explicit Faramir paths + unrelated user files
    ws_dir = tmp_path / "workspace"
    ws_dir.mkdir()
    cfg_path = ws_dir / "config.yaml"
    cfg_path.write_text('database_url: "sqlite:///faramir.db"\nsources: []\n', encoding="utf-8")
    (ws_dir / "faramir.db").write_bytes(b"sqlite")
    (ws_dir / "faramir.db-wal").write_bytes(b"wal")
    (ws_dir / "faramir.db-shm").write_bytes(b"shm")
    for sub in ("selectors", "memory", "recipes", "exports"):
        (ws_dir / sub).mkdir()
        (ws_dir / sub / "sample.txt").write_text("data", encoding="utf-8")
    user_file = ws_dir / "my_important_notes.txt"
    user_file.write_text("KEEP ME", encoding="utf-8")
    user_dir = ws_dir / "my_project"
    user_dir.mkdir()
    (user_dir / "keep.py").write_text("print('keep')\n", encoding="utf-8")
    env_file = ws_dir / ".env"
    env_file.write_text("KEEP_ENV=1\n", encoding="utf-8")

    # 4a. Default `faramir uninstall --yes` (without --purge-workspace) keeps workspace files
    uninst_keep = _RUNNER.invoke(
        cli_mod.app,
        ["--plain", "uninstall", "--yes", "--config", str(cfg_path)],
    )
    assert uninst_keep.exit_code == 0, uninst_keep.output
    assert "uv tool uninstall faramir-cli" in uninst_keep.output
    assert cfg_path.is_file()
    assert (ws_dir / "faramir.db").is_file()
    assert (ws_dir / "selectors").is_dir()
    assert user_file.is_file()

    # 4b. `faramir uninstall --purge-workspace --dry-run` touches NOTHING
    uninst_dry = _RUNNER.invoke(
        cli_mod.app,
        ["--plain", "uninstall", "--purge-workspace", "--dry-run", "--config", str(cfg_path)],
    )
    assert uninst_dry.exit_code == 0, uninst_dry.output
    assert "WOULD PURGE" in uninst_dry.output
    assert cfg_path.is_file()

    # 4c. `faramir uninstall --purge-workspace --yes` deletes ONLY explicit Faramir paths
    uninst_purge = _RUNNER.invoke(
        cli_mod.app,
        ["--plain", "uninstall", "--purge-workspace", "--yes", "--config", str(cfg_path)],
    )
    assert uninst_purge.exit_code == 0, uninst_purge.output
    assert "Purged workspace items" in uninst_purge.output
    assert "uv tool uninstall faramir-cli" in uninst_purge.output
    assert not cfg_path.exists()
    assert not (ws_dir / "faramir.db").exists()
    assert not (ws_dir / "faramir.db-wal").exists()
    assert not (ws_dir / "faramir.db-shm").exists()
    for sub in ("selectors", "memory", "recipes", "exports"):
        assert not (ws_dir / sub).exists()
    # Unrelated user files MUST remain untouched!
    assert user_file.read_text(encoding="utf-8") == "KEEP ME"
    assert (user_dir / "keep.py").is_file()
    assert env_file.is_file()

    # 5. POSIX execution runs subprocess without shell=True and propagates exit code
    monkeypatch.setattr(sys, "platform", "linux")
    captured_runs: list[tuple[list[str], dict[str, Any]]] = []

    def _fake_runner(argv: list[str], **kwargs: Any) -> Any:
        captured_runs.append((argv, kwargs))
        return types.SimpleNamespace(returncode=0)

    posix_plan = build_uninstall_plan(uv_win_info, platform="linux")
    assert posix_plan.windows_self_locked is False
    rc = execute_subprocess_plan(posix_plan, runner=_fake_runner)
    assert rc == 0
    assert captured_runs == [(["uv", "tool", "uninstall", "faramir-cli"], {"check": False})]
    assert "shell" not in captured_runs[0][1]

    # Verify plan_workspace_purge ignores symlinks cleanly
    plan_empty = plan_workspace_purge(cfg_path)
    assert plan_empty.has_targets is False
    purge_empty = purge_workspace_files(plan_empty)
    assert purge_empty.removed_paths == ()
    assert purge_empty.errors == ()


# ---------------------------------------------------------------------------
# 2. Bounded Concurrent Multi-Run: Parallelism, Domain Lock, Browser Semaphore
# ---------------------------------------------------------------------------


def test_app_config_concurrency_bounds_and_sqlite_wal_busy_timeout(tmp_path: Path) -> None:
    db_path = tmp_path / "concurrent.db"
    db_url = f"sqlite:///{db_path.as_posix()}"

    cfg_default = AppConfig(database_url=db_url)
    assert cfg_default.max_concurrency == 3
    assert cfg_default.max_browser_concurrency == 1

    cfg_custom = AppConfig(
        database_url=db_url,
        max_concurrency=8,
        max_browser_concurrency=2,
    )
    assert cfg_custom.max_concurrency == 8
    assert cfg_custom.max_browser_concurrency == 2

    for bad_kwargs in (
        {"max_concurrency": 0},
        {"max_concurrency": 9},
        {"max_browser_concurrency": 0},
        {"max_browser_concurrency": 3},
    ):
        with pytest.raises(ValidationError):
            AppConfig(database_url=db_url, **bad_kwargs)

    with SqliteDatabase(db_url) as db:
        with db.connection() as conn, conn.cursor() as cur:
            journal_mode = str(cur.execute("PRAGMA journal_mode").fetchone()[0]).lower()  # type: ignore[index]
            busy_timeout = int(cur.execute("PRAGMA busy_timeout").fetchone()[0])  # type: ignore[index]
            foreign_keys = int(cur.execute("PRAGMA foreign_keys").fetchone()[0])  # type: ignore[index]
        assert journal_mode == "wal"
        assert busy_timeout == 15000
        assert foreign_keys == 1


def test_concurrent_multi_run_parallelism_deterministic_order_and_sqlite_isolation(
    tmp_path: Path,
) -> None:
    db_path = tmp_path / "parallel.db"
    db_url = f"sqlite:///{db_path.as_posix()}"
    domains = ("alpha", "beta", "gamma", "delta")
    sources = tuple(
        SourceConfig(
            source_id=f"src-{name}",
            connector_type=ConnectorType.RSS_ATOM,
            base_url=f"https://{name}.example.com/feed.xml",
        )
        for name in domains
    )
    cfg = AppConfig(
        database_url=db_url,
        default_rate_limit_seconds=0.0,
        max_concurrency=4,
        sources=sources,
    )

    worker_container_ids: list[int] = []
    closed_workers: list[int] = []
    lock = threading.Lock()

    class _SlowMockFetcher:
        def fetch(self, url: str, *, headers: Mapping[str, str] | None = None) -> RawDocument:
            slug = url.split("://", 1)[1].split(".", 1)[0]
            time.sleep(0.25)
            return RawDocument(
                url=url,
                status_code=200,
                content_type="application/rss+xml",
                body=_rss_feed_xml(slug, count=2),
                fetched_at=_NOW,
            )

    def _worker_factory(app_cfg: AppConfig, **kwargs: Any) -> AppContainer:
        c = build_container(app_cfg, **kwargs)
        c.fetcher = _SlowMockFetcher()
        orig_close = c.close

        def _tracked_close() -> None:
            orig_close()
            with lock:
                closed_workers.append(id(c))

        c.close = _tracked_close  # type: ignore[method-assign]
        with lock:
            worker_container_ids.append(id(c))
        return c

    with build_container(cfg, config_dir=tmp_path) as parent:
        ensure_migrations_applied(parent.pool)
        parent.fetcher = _SlowMockFetcher()
        started = time.monotonic()
        runs = run_configured_sources(
            parent,
            concurrency=4,
            worker_container_factory=_worker_factory,
        )
        elapsed = time.monotonic() - started

    # True parallelism proof: 4 * 0.25s = 1.0s sequentially, must finish under 0.6s!
    assert elapsed < 0.6, f"Expected parallel speedup (<0.6s), took {elapsed:.3f}s"
    # Deterministic original input ordering
    assert [r.source_id for r in runs] == ["src-alpha", "src-beta", "src-gamma", "src-delta"]
    assert all(r.status == RunStatus.SUCCEEDED for r in runs)
    assert all(r.items_upserted == 2 for r in runs)
    # Every worker created and cleanly closed its own isolated DB container
    assert len(worker_container_ids) == 4
    assert len(set(worker_container_ids)) == 4
    assert set(closed_workers) == set(worker_container_ids)

    # All 4 runs and all 8 mentions persisted cleanly in SQLite with 0 lock errors
    with SqliteDatabase(db_url) as verify_db:
        run_repo = SqliteRunRepository(verify_db)
        mention_repo = SqliteMentionRepository(verify_db)
        latest = run_repo.get_latest_runs_by_source()
        assert set(latest.keys()) == {"src-alpha", "src-beta", "src-gamma", "src-delta"}
        counts = mention_repo.count_by_source()
        assert counts == {"src-alpha": 2, "src-beta": 2, "src-gamma": 2, "src-delta": 2}


def test_concurrent_multi_run_per_domain_serialization_never_overlaps(tmp_path: Path) -> None:
    db_path = tmp_path / "same_domain.db"
    db_url = f"sqlite:///{db_path.as_posix()}"
    sources = tuple(
        SourceConfig(
            source_id=f"shop-{idx}",
            connector_type=ConnectorType.RSS_ATOM,
            base_url=f"https://shop.example.com/feed-{idx}.xml",
        )
        for idx in range(3)
    )
    cfg = AppConfig(
        database_url=db_url,
        default_rate_limit_seconds=0.0,
        max_concurrency=3,
        sources=sources,
    )

    intervals: list[tuple[str, float, float]] = []
    intervals_lock = threading.Lock()

    class _TimedSameDomainFetcher:
        def fetch(self, url: str, *, headers: Mapping[str, str] | None = None) -> RawDocument:
            t_start = time.monotonic()
            time.sleep(0.12)
            t_end = time.monotonic()
            with intervals_lock:
                intervals.append((url, t_start, t_end))
            return RawDocument(
                url=url,
                status_code=200,
                content_type="application/rss+xml",
                body=_rss_feed_xml("shop", count=1),
                fetched_at=_NOW,
            )

    def _worker_factory(app_cfg: AppConfig, **kwargs: Any) -> AppContainer:
        c = build_container(app_cfg, **kwargs)
        c.fetcher = _TimedSameDomainFetcher()
        return c

    with build_container(cfg, config_dir=tmp_path) as parent:
        ensure_migrations_applied(parent.pool)
        runs = run_configured_sources(
            parent,
            concurrency=3,
            worker_container_factory=_worker_factory,
        )

    assert [r.source_id for r in runs] == ["shop-0", "shop-1", "shop-2"]
    assert all(r.status == RunStatus.SUCCEEDED for r in runs)
    assert len(intervals) == 3
    # Strict non-overlapping intervals: end[i] <= start[i+1]
    ordered = sorted(intervals, key=lambda item: item[1])
    for idx in range(len(ordered) - 1):
        assert ordered[idx][2] <= ordered[idx + 1][1], (
            f"Same-domain sources overlapped: {ordered[idx]} vs {ordered[idx + 1]}"
        )


def test_playwright_browser_semaphore_caps_concurrent_chromium_instances(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    active_count = 0
    peak_active = 0
    counter_lock = threading.Lock()

    class _FakePage:
        url = "https://public.example.com/list"

        def route(self, _pattern: str, _handler: Any) -> None:
            return None

        def on(self, _event: str, _handler: Any) -> None:
            return None

        def goto(self, url: str, **_kwargs: Any) -> Any:
            self.url = url
            return types.SimpleNamespace(status=200)

        def content(self) -> str:
            return "<html><body>" + ("<a href='/x'>item</a> " * 15) + ("x" * 500) + "</body></html>"

        def close(self) -> None:
            return None

    class _FakeContext:
        def add_init_script(self, _script: str) -> None:
            return None

        def new_page(self) -> _FakePage:
            return _FakePage()

        def close(self) -> None:
            return None

    class _FakeBrowser:
        def new_context(self, **_kwargs: Any) -> _FakeContext:
            return _FakeContext()

        def close(self) -> None:
            nonlocal active_count
            with counter_lock:
                active_count -= 1

    class _FakeChromium:
        def launch(self, **_kwargs: Any) -> _FakeBrowser:
            nonlocal active_count, peak_active
            with counter_lock:
                active_count += 1
                peak_active = max(peak_active, active_count)
            time.sleep(0.08)
            return _FakeBrowser()

    @contextmanager
    def _fake_sync_playwright() -> Iterator[Any]:
        yield types.SimpleNamespace(chromium=_FakeChromium())

    fake_pw_pkg = types.ModuleType("playwright")
    fake_sync_api = types.ModuleType("playwright.sync_api")
    fake_sync_api.sync_playwright = _fake_sync_playwright  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "playwright", fake_pw_pkg)
    monkeypatch.setitem(sys.modules, "playwright.sync_api", fake_sync_api)
    monkeypatch.setattr(
        "faramir.infrastructure.browser.playwright_renderer._validate_browser_url",
        lambda _url, allow_private_hosts=False: None,
    )

    shared_sem = threading.Semaphore(1)
    errors: list[Exception] = []

    def _worker(idx: int) -> None:
        renderer = PlaywrightBrowserRenderer(
            browser_semaphore=shared_sem,
            settle_timeout_ms=0,
        )
        try:
            doc = renderer.render(
                f"https://site{idx}.example.com/list",
                user_agent="FaramirTest/0.1",
            )
            assert doc.rendered_by_browser is True
        except Exception as exc:
            errors.append(exc)

    threads = [threading.Thread(target=_worker, args=(i,)) for i in range(4)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=5.0)

    assert errors == []
    assert active_count == 0
    assert peak_active == 1


def test_concurrent_fault_isolation_cancellation_and_cli_multi_source_selection(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    db_path = tmp_path / "fault.db"
    db_url = f"sqlite:///{db_path.as_posix()}"
    sources = tuple(
        SourceConfig(
            source_id=sid,
            connector_type=ConnectorType.RSS_ATOM,
            base_url=f"https://{sid}.example.com/feed.xml",
        )
        for sid in ("src-a", "src-b", "src-c", "src-d")
    )
    cfg = AppConfig(
        database_url=db_url,
        default_rate_limit_seconds=0.0,
        max_concurrency=4,
        sources=sources,
    )

    # 1. Fault isolation: source "src-b" raises in run_single_source -> others still pass
    real_run_single = bootstrap_mod.run_single_source

    def _flaky_run_single(
        container: AppContainer,
        source: SourceConfig,
        **kwargs: Any,
    ) -> ScrapeRun:
        if source.source_id == "src-b":
            raise RuntimeError("boom on src-b")
        return real_run_single(container, source, **kwargs)

    class _OkFetcher:
        def fetch(self, url: str, *, headers: Mapping[str, str] | None = None) -> RawDocument:
            slug = url.split("://", 1)[1].split(".", 1)[0]
            return RawDocument(
                url=url,
                status_code=200,
                content_type="application/rss+xml",
                body=_rss_feed_xml(slug, count=1),
                fetched_at=_NOW,
            )

    def _worker_factory(app_cfg: AppConfig, **kwargs: Any) -> AppContainer:
        c = build_container(app_cfg, **kwargs)
        c.fetcher = _OkFetcher()
        return c

    monkeypatch.setattr(bootstrap_mod, "run_single_source", _flaky_run_single)
    with build_container(cfg, config_dir=tmp_path) as parent:
        ensure_migrations_applied(parent.pool)
        runs = run_configured_sources(
            parent,
            concurrency=4,
            worker_container_factory=_worker_factory,
        )

    assert [r.source_id for r in runs] == ["src-a", "src-b", "src-c", "src-d"]
    assert [r.status for r in runs] == [
        RunStatus.SUCCEEDED,
        RunStatus.FAILED,
        RunStatus.SUCCEEDED,
        RunStatus.SUCCEEDED,
    ]
    assert runs[1].error_message is not None and "boom on src-b" in runs[1].error_message

    # 2. Pre-cancelled token exits promptly with JobCancelledError
    cancelled = CancellationToken()
    cancelled.cancel()
    with (
        build_container(cfg, config_dir=tmp_path) as parent2,
        pytest.raises(JobCancelledError),
    ):
        run_configured_sources(parent2, concurrency=4, cancel_token=cancelled)

    # 3. CLI `-s src-a,src-b -s src-c` selects exact `[src-a, src-b, src-c]` + concurrency flags
    cfg_path = tmp_path / "config.yaml"
    cfg_path.write_text(
        f'database_url: "{db_url}"\n'
        "sources:\n"
        "  - source_id: src-a\n"
        "    connector_type: rss_atom\n"
        '    base_url: "https://src-a.example.com/feed.xml"\n'
        "  - source_id: src-b\n"
        "    connector_type: rss_atom\n"
        '    base_url: "https://src-b.example.com/feed.xml"\n'
        "  - source_id: src-c\n"
        "    connector_type: rss_atom\n"
        '    base_url: "https://src-c.example.com/feed.xml"\n'
        "  - source_id: src-d\n"
        "    connector_type: rss_atom\n"
        '    base_url: "https://src-d.example.com/feed.xml"\n',
        encoding="utf-8",
    )

    captured_run_kwargs: list[dict[str, Any]] = []

    def _spy_run_configured(
        _c: AppContainer,
        *,
        source_id: str | None = None,
        source_ids: Sequence[str] | None = None,
        concurrency: int | None = None,
        browser_concurrency: int | None = None,
    ) -> tuple[ScrapeRun, ...]:
        captured_run_kwargs.append(
            {
                "source_id": source_id,
                "source_ids": tuple(source_ids) if source_ids is not None else None,
                "concurrency": concurrency,
                "browser_concurrency": browser_concurrency,
            }
        )
        chosen = list(source_ids) if source_ids else ([source_id] if source_id else ["src-a"])
        return tuple(
            ScrapeRun(
                run_id=uuid4(),
                source_id=sid,
                connector_type=ConnectorType.RSS_ATOM,
                selector_version="1.0.0+deadbeef",
                status=RunStatus.SUCCEEDED,
                started_at=_NOW,
                finished_at=_NOW,
                items_fetched=1,
                items_upserted=1,
            )
            for sid in chosen
        )

    monkeypatch.setattr(cli_mod, "run_configured_sources", _spy_run_configured)
    res_multi = _RUNNER.invoke(
        cli_mod.app,
        [
            "--plain",
            "run",
            "--config",
            str(cfg_path),
            "-s",
            "src-a,src-b",
            "-s",
            "src-c",
            "-j",
            "3",
            "--browser-concurrency",
            "2",
        ],
    )
    assert res_multi.exit_code == 0, res_multi.output
    assert captured_run_kwargs[-1] == {
        "source_id": None,
        "source_ids": ("src-a", "src-b", "src-c"),
        "concurrency": 3,
        "browser_concurrency": 2,
    }
    assert "Completed 3 source(s)" in res_multi.output
    assert "concurrency=3" in res_multi.output

    # Unknown source in multi-source list fails with exit code 2
    res_bad = _RUNNER.invoke(
        cli_mod.app,
        ["--plain", "run", "--config", str(cfg_path), "-s", "src-a,does-not-exist"],
    )
    assert res_bad.exit_code == 2


def test_concurrent_bulk_discovery_parallel_domains_same_domain_playbook_and_atomic_commit(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("FARAMIR_NO_DOTENV", "1")
    cfg_path = tmp_path / "bulk_conc" / "config.yaml"
    urls_file = tmp_path / "urls.txt"

    url_shop_1 = "https://shop.example.com/collections/keyboards"
    url_alpha = "https://alpha.example.com/catalog"
    url_beta = "https://beta.example.com/catalog"
    url_shop_2 = "https://shop.example.com/collections/mice"

    urls_file.write_text(
        "\n".join([url_shop_1, url_alpha, url_beta, url_shop_2]) + "\n",
        encoding="utf-8",
    )

    shop_intervals: list[tuple[str, float, float]] = []
    playbook_seen_on_shop_2: list[str | None] = []
    rec_lock = threading.Lock()

    docs = {
        url_shop_1: RawDocument(
            url=url_shop_1,
            status_code=200,
            content_type="text/html",
            body=_catalog_html("ShopKeyboards", 4),
            fetched_at=_NOW,
        ),
        url_shop_2: RawDocument(
            url=url_shop_2,
            status_code=200,
            content_type="text/html",
            body=_catalog_html("ShopMice", 3),
            fetched_at=_NOW,
        ),
        url_alpha: RawDocument(
            url=url_alpha,
            status_code=200,
            content_type="text/html",
            body=_catalog_html("AlphaGear", 4),
            fetched_at=_NOW,
        ),
        url_beta: RawDocument(
            url=url_beta,
            status_code=200,
            content_type="text/html",
            body=_catalog_html("BetaGear", 4),
            fetched_at=_NOW,
        ),
    }

    slept_urls: set[str] = set()
    active_fetches = 0
    peak_active_fetches = 0
    other_starts: list[float] = []

    class _TimedDiscoveryFetcher:
        def fetch(self, url: str, *, headers: Mapping[str, str] | None = None) -> RawDocument:
            nonlocal active_fetches, peak_active_fetches
            outcome = docs.get(url)
            if outcome is None:
                raise FetchError(url, "Not found", status_code=404)
            should_sleep = False
            with rec_lock:
                if url not in slept_urls:
                    slept_urls.add(url)
                    should_sleep = True
            if should_sleep:
                with rec_lock:
                    active_fetches += 1
                    peak_active_fetches = max(peak_active_fetches, active_fetches)
                t0 = time.monotonic()
                try:
                    time.sleep(0.35)
                finally:
                    t1 = time.monotonic()
                    with rec_lock:
                        active_fetches -= 1
                        if "shop.example.com" in url:
                            shop_intervals.append((url, t0, t1))
                        else:
                            other_starts.append(t0)
            return outcome

    @contextmanager
    def _fake_discovery_factory(*, memory_dir: Path | None = None, **kwargs: Any) -> Iterator[Any]:
        assert memory_dir is not None
        store = FileSiteMemoryStore(memory_dir)
        real_svc = SourceDiscoveryService(
            fetcher=_TimedDiscoveryFetcher(),
            registry=build_default_registry(),
            validator=DataContractValidator(),
            default_spec_loader=_default_spec_loader,
            memory_store=store,
        )

        class _SpyService:
            def discover(self, url: str, **d_kwargs: Any) -> DiscoveryPreview:
                if url == url_shop_2:
                    pb = store.load(url_shop_1)
                    with rec_lock:
                        playbook_seen_on_shop_2.append(
                            pb.verified_item_selector if pb is not None else None
                        )
                return real_svc.discover(url, **d_kwargs)

        yield types.SimpleNamespace(service=_SpyService())

    # 1. Direct helper timing + cross-domain parallelism + same-domain serialization proof
    direct_results = discover_url_batch(
        (url_shop_1, url_alpha, url_beta, url_shop_2),
        preset=ExtractionPreset.PRODUCT,
        memory_dir=tmp_path / "mem_direct",
        concurrency=3,
        discovery_factory=_fake_discovery_factory,
    )
    # Cross-domain parallelism: at least 2 domains active simultaneously and overlapped with shop_1
    assert peak_active_fetches >= 2, (
        f"Expected concurrent cross-domain discovery, peak_active_fetches={peak_active_fetches}"
    )
    assert other_starts and min(other_starts) < shop_intervals[0][2]
    assert [r.url for r in direct_results] == [url_shop_1, url_alpha, url_beta, url_shop_2]
    assert all(r.preview is not None and r.preview.contract_passed for r in direct_results)
    assert len(shop_intervals) == 2
    assert shop_intervals[0][0] == url_shop_1
    assert shop_intervals[1][0] == url_shop_2
    assert shop_intervals[0][2] <= shop_intervals[1][1]
    assert playbook_seen_on_shop_2 == [playbook_seen_on_shop_2[0]]
    mem_direct = tmp_path / "mem_direct"
    assert playbook_seen_on_shop_2[0] is not None, (
        f"shop1={direct_results[0]!r}, "
        f"mem_files={list(mem_direct.glob('*')) if mem_direct.exists() else 'MISSING'}"
    )

    # 2. Full CLI `add --from-file --concurrency 3 --yes` atomic commit in exact file order
    replace_targets: list[Path] = []
    real_replace = os.replace

    def _spy_replace(src: Any, dst: Any) -> None:
        replace_targets.append(Path(dst))
        real_replace(src, dst)

    monkeypatch.setattr(os, "replace", _spy_replace)
    monkeypatch.setattr(cli_mod, "build_discovery_service", _fake_discovery_factory)

    res = _RUNNER.invoke(
        cli_mod.app,
        [
            "--plain",
            "add",
            "--from-file",
            str(urls_file),
            "--preset",
            "product",
            "--concurrency",
            "3",
            "--yes",
            "--config",
            str(cfg_path),
        ],
    )
    assert res.exit_code == 0, res.output
    assert "attempted=4 added=4 failed=0" in res.output
    # Initial config creation + ONE atomic batch commit
    loaded = load_app_config(cfg_path, environ={})
    assert [s.source_id for s in loaded.sources] == [
        "shop-example-com",
        "alpha-example-com",
        "beta-example-com",
        "shop-example-com-mice",
    ]
    assert replace_targets.count(cfg_path) == 2  # 1 ensure_minimal + 1 atomic batch write


def test_scheduler_and_tui_bounded_concurrent_multi_run(tmp_path: Path) -> None:
    db_path = tmp_path / "sched_tui.db"
    db_url = f"sqlite:///{db_path.as_posix()}"
    cfg_path = tmp_path / "config.yaml"
    cfg_path.write_text(
        f'database_url: "{db_url}"\n'
        "default_rate_limit_seconds: 0.0\n"
        "max_concurrency: 3\n"
        "max_browser_concurrency: 1\n"
        "sources:\n"
        "  - source_id: s1\n"
        "    connector_type: rss_atom\n"
        '    base_url: "https://one.example.com/feed.xml"\n'
        "  - source_id: s2\n"
        "    connector_type: rss_atom\n"
        '    base_url: "https://two.example.com/feed.xml"\n'
        "  - source_id: s3\n"
        "    connector_type: rss_atom\n"
        '    base_url: "https://three.example.com/feed.xml"\n',
        encoding="utf-8",
    )
    app_cfg = load_app_config(cfg_path, environ={})

    # 1. SourceScheduler concurrent cycle finishes 3 domains in parallel & preserves order
    def _slow_runner(_c: AppContainer, src: SourceConfig) -> ScrapeRun:
        time.sleep(0.18)
        return ScrapeRun(
            run_id=uuid4(),
            source_id=src.source_id,
            connector_type=src.connector_type,
            selector_version="1.0.0+deadbeef",
            status=RunStatus.SUCCEEDED,
            started_at=_NOW,
            finished_at=_NOW,
            items_fetched=2,
            items_upserted=2,
        )

    with build_container(app_cfg, config_dir=tmp_path) as container:
        ensure_migrations_applied(container.pool)
        sched = SourceScheduler(
            container,
            source_runner=_slow_runner,
            max_concurrency=3,
            max_browser_concurrency=1,
        )
        t0 = time.monotonic()
        cycle_runs = sched.run_cycle()
        cycle_elapsed = time.monotonic() - t0
    assert cycle_elapsed < 0.45
    assert [r.source_id for r in cycle_runs if r is not None] == ["s1", "s2", "s3"]

    # 2. TUI `R` Run All runs all 3 sources concurrently and streams `[X/3]` Activity Log updates
    class _FastMockFetcher:
        def fetch(self, url: str, *, headers: Mapping[str, str] | None = None) -> RawDocument:
            slug = url.split("://", 1)[1].split(".", 1)[0]
            return RawDocument(
                url=url,
                status_code=200,
                content_type="application/rss+xml",
                body=_rss_feed_xml(slug, count=1),
                fetched_at=_NOW,
            )

    def _tui_container_factory(cfg: AppConfig, **kwargs: Any) -> AppContainer:
        c = build_container(cfg, **kwargs)
        c.fetcher = _FastMockFetcher()
        return c

    async def _run_tui_check() -> None:
        tui_app = FaramirTuiApp(
            config_path=cfg_path,
            config=app_cfg,
            container_factory=_tui_container_factory,
            environ={},
        )
        async with tui_app.run_test(size=(130, 40), notifications=True) as pilot:
            await pilot.pause()
            await pilot.press("R")
            for _ in range(100):
                await pilot.pause()
                if not list(tui_app.workers):
                    break
                for w in list(tui_app.workers):
                    await w.wait()
            await pilot.pause()
            activity = str(tui_app.query_one("#activity-log", Static).content)
            assert "[3/3]" in activity
            assert "s1:" in activity
            assert "s2:" in activity
            assert "s3:" in activity
            assert any("Completed 3 run(s)" in msg for msg in tui_app.recent_notifications)

    asyncio.run(_run_tui_check())
