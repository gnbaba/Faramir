from __future__ import annotations

import io
import json
import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from uuid import uuid4

import pytest
from rich.console import Console
from typer.testing import CliRunner

from faramir.connectors.discovery import DiscoveryPreview
from faramir.domain.enums import ConnectorType, RunStatus, SelectorOrigin
from faramir.domain.models import RawMention, ScrapeRun
from faramir.domain.selectors import SelectorVersionRecord
from faramir.infrastructure.config import AppConfig, load_app_config, load_selector_config
from faramir.infrastructure.db.sqlite import (
    SqliteDatabase,
    SqliteRunRepository,
    SqliteSelectorRepository,
    run_sqlite_migrations,
)
from faramir.interfaces import cli as cli_mod
from faramir.interfaces.bootstrap import (
    ensure_mcp_workspace_initialized,
    ensure_minimal_workspace_config,
    resolve_default_migrations_dir,
)
from faramir.interfaces.console import BulkAddRow, render_bulk_add_summary

_RUNNER = CliRunner()
_REPO_ROOT = Path(__file__).resolve().parents[2]
_SQLITE_MIGRATIONS = resolve_default_migrations_dir(
    environ={"FARAMIR_MIGRATIONS_DIR": str(_REPO_ROOT / "migrations" / "sqlite")},
    dialect="sqlite",
)

_ALL_HELP_COMMANDS: tuple[tuple[str, ...], ...] = (
    (),
    ("add",),
    ("grab",),
    ("run",),
    ("status",),
    ("compile",),
    ("doctor",),
    ("llm",),
    ("llm", "status"),
    ("llm", "set"),
    ("llm", "test"),
    ("llm", "clear"),
    ("update",),
    ("uninstall",),
    ("ui",),
    ("mcp",),
    ("schedule",),
    ("heal",),
    ("init",),
    ("migrate",),
    ("verify",),
    ("inspect",),
    ("changes",),
    ("export",),
    ("memory",),
    ("memory", "list"),
    ("memory", "show"),
    ("replay",),
)


def test_cli_help_rich_markup_exhaustive_audit(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("FARAMIR_NO_DOTENV", "1")
    outputs: dict[tuple[str, ...], str] = {}
    for cmd in _ALL_HELP_COMMANDS:
        res = _RUNNER.invoke(
            cli_mod.app,
            [*cmd, "--help"],
            env={"COLUMNS": "140", "FARAMIR_NO_DOTENV": "1"},
        )
        assert res.exit_code == 0, f"cmd={cmd} failed: {res.output}"
        outputs[cmd] = res.output
        assert "(requires faramir)" not in res.output, f"Swallowed bracket in {cmd}:\n{res.output}"
        assert r"\[" not in res.output, f"Stray escaped '[' in {cmd}:\n{res.output}"
        assert r"\]" not in res.output, f"Stray escaped ']' in {cmd}:\n{res.output}"

    root_help = outputs[()]
    assert "faramir-cli[mcp]" in root_help
    assert "faramir-cli[tui]" in root_help
    assert "faramir-cli[browser]" in outputs[("add",)]
    assert "faramir-cli[mcp]" in outputs[("mcp",)]
    assert "faramir-cli[tui]" in outputs[("ui",)]

    plain_root = _RUNNER.invoke(
        cli_mod.app,
        ["--plain", "--help"],
        env={"COLUMNS": "140", "FARAMIR_NO_DOTENV": "1"},
    )
    assert plain_root.exit_code == 0, plain_root.output
    assert "faramir-cli[mcp]" in plain_root.output
    assert "faramir-cli[tui]" in plain_root.output
    assert "(requires faramir)" not in plain_root.output
    assert r"\[" not in plain_root.output


def test_default_user_agent_updated_in_init_and_app_config(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("FARAMIR_NO_DOTENV", "1")

    default_cfg = AppConfig(database_url="sqlite:///:memory:")
    assert "FaramirBot/0.6" in default_cfg.user_agent
    assert "https://github.com/gnbaba/Faramir" in default_cfg.user_agent
    assert "FaramirBot/0.1" not in default_cfg.user_agent
    assert "example.org/faramir" not in default_cfg.user_agent

    init_cfg_path = tmp_path / "init_ws" / "config.yaml"
    res = _RUNNER.invoke(
        cli_mod.app,
        ["--plain", "init", "--non-interactive", "--output", str(init_cfg_path)],
    )
    assert res.exit_code == 0, res.output
    raw_yaml = init_cfg_path.read_text(encoding="utf-8")
    assert "FaramirBot/0.6 (+https://github.com/gnbaba/Faramir)" in raw_yaml
    assert "FaramirBot/0.1" not in raw_yaml
    assert "example.org/faramir" not in raw_yaml
    loaded = load_app_config(init_cfg_path, environ={})
    assert loaded.user_agent == "FaramirBot/0.6 (+https://github.com/gnbaba/Faramir)"

    min_cfg_path = tmp_path / "min_ws" / "config.yaml"
    assert ensure_minimal_workspace_config(min_cfg_path) is True
    assert "FaramirBot/0.6 (+https://github.com/gnbaba/Faramir)" in min_cfg_path.read_text(
        encoding="utf-8"
    )

    mcp_cfg_path = tmp_path / "mcp_ws" / "config.yaml"
    assert ensure_mcp_workspace_initialized(mcp_cfg_path) is True
    assert "FaramirBot/0.6 (+https://github.com/gnbaba/Faramir)" in mcp_cfg_path.read_text(
        encoding="utf-8"
    )


def test_add_from_file_reports_duplicates_and_untruncated_notes(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("FARAMIR_NO_DOTENV", "1")
    cfg_path = tmp_path / "ws" / "config.yaml"
    cfg_path.parent.mkdir(parents=True, exist_ok=True)

    url_existing = "https://existing.example.test/feed.xml"
    url_new = "https://fresh.example.test/feed.xml"
    url_failing = "https://broken-dns.example.invalid/feed.xml"

    cfg_path.write_text(
        'database_url: "sqlite:///faramir.db"\n'
        "sources:\n"
        "  - source_id: existing-feed\n"
        "    connector_type: rss_atom\n"
        f'    base_url: "{url_existing}"\n',
        encoding="utf-8",
    )

    urls_file = tmp_path / "urls.txt"
    urls_file.write_text(
        "\n".join(
            [
                "# batch with in-file duplicate, existing-config duplicate, and long failure",
                url_new,
                url_new,
                url_existing,
                url_failing,
            ]
        )
        + "\n",
        encoding="utf-8",
    )

    long_error = (
        "DNS resolution failed while connecting to broken-dns.example.invalid: "
        "gaierror [Errno 11001] getaddrinfo failed after checking system resolver "
        "and verifying public host reachability TAIL_MARKER_UNTRUNCATED_END"
    )
    assert len(long_error) > 150

    @contextmanager
    def _fake_discovery(**_kwargs: Any) -> Iterator[Any]:
        class _Svc:
            def discover(self, url: str, **_d_kwargs: Any) -> DiscoveryPreview:
                if url == url_failing:
                    raise RuntimeError(long_error)
                assert url == url_new
                return DiscoveryPreview(
                    source_id="fresh-example-test",
                    connector_type=ConnectorType.RSS_ATOM,
                    base_url=url_new,
                    sample_mentions=(
                        RawMention(
                            source_id="fresh-example-test",
                            selector_version="1.0.0",
                            fetched_at=datetime(2026, 12, 29, 12, 0, tzinfo=UTC),
                            external_id="item-1",
                            canonical_url="https://fresh.example.test/posts/1",
                            title="Fresh Post",
                            body="Fresh body",
                        ),
                    ),
                    contract_passed=True,
                    contract_violations=(),
                    custom_selector_yaml=None,
                    custom_selector_config=None,
                    needs_manual_selectors=False,
                    notes=("direct RSS/Atom feed",),
                )

        class _Holder:
            service = _Svc()

        yield _Holder()

    monkeypatch.setattr(cli_mod, "build_discovery_service", _fake_discovery)

    res = _RUNNER.invoke(
        cli_mod.app,
        [
            "--plain",
            "add",
            "--from-file",
            str(urls_file),
            "--yes",
            "--config",
            str(cfg_path),
        ],
    )
    assert res.exit_code == 0, res.output
    assert "attempted=2 added=1 failed=1 duplicates_skipped=2" in res.output
    assert "TAIL_MARKER_UNTRUNCATED_END" in res.output
    assert "reachability..." not in res.output

    rich_buf = io.StringIO()
    rich_console = Console(file=rich_buf, width=220, no_color=True, safe_box=True)
    render_bulk_add_summary(
        [
            BulkAddRow(
                url=url_failing,
                source_id="-",
                connector="-",
                items=0,
                status="failed",
                notes=long_error,
            )
        ],
        attempted=2,
        added=1,
        failed=1,
        duplicates_skipped=2,
        rich_enabled=True,
        console=rich_console,
    )
    rich_out = rich_buf.getvalue()
    assert "duplicates_skipped=2" in rich_out
    assert "TAIL_MARKER_UNTRUNCATED_END" in rich_out


def test_doctor_offline_respects_faramir_home_path_label(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    custom_home = tmp_path / "custom_home"
    empty_cwd = tmp_path / "empty_cwd"
    empty_cwd.mkdir()

    monkeypatch.chdir(empty_cwd)
    monkeypatch.setenv("FARAMIR_NO_DOTENV", "1")
    monkeypatch.setenv("FARAMIR_HOME", str(custom_home))
    monkeypatch.delenv("FARAMIR_CONFIG", raising=False)
    monkeypatch.delenv("FARAMIR_CONFIG_PATH", raising=False)

    # Before init: doctor fails with resolved custom_home path, never hardcoded ~/.faramir
    missing_res = _RUNNER.invoke(cli_mod.app, ["--plain", "doctor", "--offline"])
    assert missing_res.exit_code == 1
    assert str(custom_home / "config.yaml") in missing_res.output
    assert "~/.faramir/config.yaml" not in missing_res.output

    # After init --global: doctor passes and still displays resolved custom_home path
    init_res = _RUNNER.invoke(
        cli_mod.app,
        ["--plain", "init", "--global", "--non-interactive"],
    )
    assert init_res.exit_code == 0, init_res.output
    ok_res = _RUNNER.invoke(cli_mod.app, ["--plain", "doctor", "--offline"])
    assert ok_res.exit_code == 0, ok_res.output
    assert str(custom_home / "config.yaml") in ok_res.output
    assert "~/.faramir/config.yaml" not in ok_res.output


def test_status_plain_honestly_renders_fill_rates_and_origin(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("FARAMIR_NO_DOTENV", "1")
    ws = tmp_path / "status_ws"
    ws.mkdir()
    db_path = ws / "faramir.db"
    cfg_path = ws / "config.yaml"
    cfg_path.write_text(
        f'database_url: "sqlite:///{db_path.as_posix()}"\n'
        "sources:\n"
        "  - source_id: books-toscrape-com\n"
        "    connector_type: static_html\n"
        '    base_url: "https://books.toscrape.com/"\n',
        encoding="utf-8",
    )
    default_spec_path = (
        _REPO_ROOT / "src" / "faramir" / "connectors" / "static_html" / "selectors.yaml"
    )
    spec, spec_yaml = load_selector_config(default_spec_path)
    now = datetime(2026, 12, 29, 12, 0, tzinfo=UTC)

    with SqliteDatabase(f"sqlite:///{db_path.as_posix()}") as db:
        run_sqlite_migrations(db, _SQLITE_MIGRATIONS)
        SqliteSelectorRepository(db).seed_from_yaml(
            SelectorVersionRecord.from_spec(
                source_id="books-toscrape-com",
                spec=spec,
                spec_yaml=spec_yaml,
                created_by=SelectorOrigin.GIT_SEED,
            )
        )
        SqliteRunRepository(db).create_run(
            ScrapeRun(
                run_id=uuid4(),
                source_id="books-toscrape-com",
                connector_type=ConnectorType.STATIC_HTML,
                selector_version="1.0.0",
                status=RunStatus.SUCCEEDED,
                started_at=now,
                finished_at=now,
                items_fetched=20,
                items_upserted=20,
                null_rates={"canonical_url": 0.0, "title": 0.0, "rating": 1.0},
                contract_passed=True,
            )
        )

    res = _RUNNER.invoke(cli_mod.app, ["--plain", "status", "--config", str(cfg_path)])
    assert res.exit_code == 0, res.output
    assert "books-toscrape-com" in res.output
    assert "fill=[canonical_url 100%, title 100%, rating 0%]" in res.output
    assert "origin=git_seed" in res.output


def test_grab_local_atom_feed_is_fast_minimal_requests_and_zero_workspace_files(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    atom_xml = (
        b'<?xml version="1.0" encoding="utf-8"?>\n'
        b'<feed xmlns="http://www.w3.org/2005/Atom">\n'
        b"  <title>Local Release Feed</title>\n"
        b"  <id>urn:uuid:local-release-feed</id>\n"
        b"  <updated>2025-12-29T12:00:00Z</updated>\n"
        b"  <entry>\n"
        b"    <id>tag:local,2025:v1</id>\n"
        b"    <title>Release 1.0.0</title>\n"
        b'    <link href="http://127.0.0.1/releases/1.0.0"/>\n'
        b"    <updated>2025-12-29T10:00:00Z</updated>\n"
        b"    <author><name>release-bot</name></author>\n"
        b"    <summary>First release notes.</summary>\n"
        b"  </entry>\n"
        b"  <entry>\n"
        b"    <id>tag:local,2025:v2</id>\n"
        b"    <title>Release 1.1.0</title>\n"
        b'    <link href="http://127.0.0.1/releases/1.1.0"/>\n'
        b"    <updated>2025-12-29T11:00:00Z</updated>\n"
        b"    <author><name>release-bot</name></author>\n"
        b"    <summary>Second release notes.</summary>\n"
        b"  </entry>\n"
        b"  <entry>\n"
        b"    <id>tag:local,2025:v3</id>\n"
        b"    <title>Release 1.2.0</title>\n"
        b'    <link href="http://127.0.0.1/releases/1.2.0"/>\n'
        b"    <updated>2025-12-29T12:00:00Z</updated>\n"
        b"    <author><name>release-bot</name></author>\n"
        b"    <summary>Third release notes.</summary>\n"
        b"  </entry>\n"
        b"</feed>\n"
    )

    requested_paths: list[str] = []

    class _AtomHandler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            requested_paths.append(self.path)
            if self.path == "/robots.txt":
                body = b"User-agent: *\nAllow: /\n"
                self.send_response(200)
                self.send_header("Content-Type", "text/plain; charset=utf-8")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return
            if self.path == "/feed.atom":
                self.send_response(200)
                self.send_header("Content-Type", "application/atom+xml; charset=utf-8")
                self.send_header("Content-Length", str(len(atom_xml)))
                self.end_headers()
                self.wfile.write(atom_xml)
                return
            self.send_response(404)
            self.end_headers()

        def log_message(self, format: str, *args: object) -> None:  # noqa: A002
            _ = (format, args)

    server = ThreadingHTTPServer(("127.0.0.1", 0), _AtomHandler)
    port = server.server_address[1]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()

    empty_cwd = tmp_path / "grab_cwd"
    empty_cwd.mkdir()
    out_file = tmp_path / "out.json"
    monkeypatch.chdir(empty_cwd)
    monkeypatch.setenv("FARAMIR_NO_DOTENV", "1")
    monkeypatch.setenv("FARAMIR_ALLOW_PRIVATE_HOSTS", "1")
    monkeypatch.setenv("FARAMIR_HOME", str(tmp_path / "isolated_home"))

    try:
        started = time.perf_counter()
        res = _RUNNER.invoke(
            cli_mod.app,
            [
                "--plain",
                "grab",
                f"http://127.0.0.1:{port}/feed.atom",
                "--out",
                str(out_file),
                "--no-llm",
                "--http-profile",
                "polite",
                "--no-allow-browser",
            ],
        )
        elapsed = time.perf_counter() - started
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=2.0)

    assert res.exit_code == 0, res.output
    assert elapsed < 2.0, f"Local Atom grab took too long: {elapsed:.2f}s"
    assert requested_paths == ["/robots.txt", "/feed.atom"]
    payload = json.loads(out_file.read_text(encoding="utf-8"))
    assert len(payload) == 3
    assert list(empty_cwd.iterdir()) == []
    assert not (tmp_path / "isolated_home").exists()
