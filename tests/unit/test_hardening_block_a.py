from __future__ import annotations

import asyncio
import csv
import gzip
import json
import os
import socket
import sqlite3
import subprocess
import sys
import threading
import time
import tracemalloc
import zlib
from collections.abc import Mapping
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import uuid4

import httpx
import openpyxl
import pytest
import yaml
from textual.widgets import DataTable, Input

from faramir.domain import (
    ChangeEvent,
    ChangeEventType,
    ConnectorType,
    FetchError,
    Mention,
    RunStatus,
    ScrapeRun,
    SelectorOrigin,
    SelectorVersionRecord,
    SourceConfig,
)
from faramir.domain.compile import (
    CompileDedupeMode,
    CompileFilter,
    CompileFormat,
    CompileRecipe,
    CompileSortOrder,
)
from faramir.domain.enums import AutoHealMode
from faramir.infrastructure.config import load_app_config, parse_selector_yaml
from faramir.infrastructure.db.sqlite import (
    SqliteChangeEventRepository,
    SqliteDatabase,
    SqliteMentionRepository,
    SqliteRunRepository,
    run_sqlite_migrations,
)
from faramir.infrastructure.exports.compile_writers import (
    write_compiled_dataset,
    write_compiled_stream,
)
from faramir.infrastructure.file_lock import (
    atomic_replace_with_retry,
    cross_process_file_lock,
    read_text_with_retry,
)
from faramir.infrastructure.http import CompliantHttpFetcher
from faramir.infrastructure.http.curl_cffi_fetcher import (
    CurlCffiHttpFetcher,
    is_curl_cffi_available,
)
from faramir.infrastructure.memory_store import FileSiteMemoryStore
from faramir.interfaces.bootstrap import (
    build_container,
    build_db_container,
    build_initial_config_yaml,
    collect_source_trust_snapshots,
    ensure_migrations_applied,
    resolve_default_migrations_dir,
    write_config_safely,
)
from faramir.interfaces.scheduler import SourceScheduler
from faramir.interfaces.tui.app import FaramirTuiApp
from faramir.pipeline.compiler import CompiledStream, MentionCompiler

_REPO_ROOT = Path(__file__).resolve().parents[2]
_NOW = datetime(2026, 12, 28, 12, 0, 0, tzinfo=UTC)


class _AllowAllRobots:
    def is_allowed(self, url: str, user_agent: str) -> bool:
        return True

    def crawl_delay(self, url: str, user_agent: str) -> float | None:
        return None

    def sitemaps(self, url: str) -> tuple[str, ...]:
        return ()

    def content_signals(self, url: str) -> Mapping[str, str]:
        return {}


class _NoopRateLimiter:
    def acquire(self, key: str, min_interval_seconds: float = 0.0) -> None:
        return None


def _allow_url(url: str) -> str:
    return url


def _make_mention(
    *,
    source_id: str = "src-a",
    external_id: str = "ext-1",
    canonical_url: str = "https://example.com/1",
    title: str | None = "Hello",
    body: str = "World",
    published_at: datetime | None = _NOW,
    fetched_at: datetime = _NOW,
    schema_preset: str = "mention",
    extra_fields: dict[str, Any] | None = None,
) -> Mention:
    return Mention(
        source_id=source_id,
        external_id=external_id,
        canonical_url=canonical_url,
        published_at=published_at,
        fetched_at=fetched_at,
        title=title,
        body=body,
        tags=("tag1",),
        content_hash="a" * 64,
        simhash=123456,
        selector_version="1.0.0+deadbeef",
        schema_preset=schema_preset,
        extra_fields=extra_fields or {},
    )


# ---------------------------------------------------------------------------
# Workstream 1: Cross-Process File Locking & Windows Atomic Replace Resilience
# ---------------------------------------------------------------------------


def test_file_lock_preserves_lockfile_and_supports_reentrant_acquire(tmp_path: Path) -> None:
    target = tmp_path / "config.yaml"
    lock_file = tmp_path / "config.yaml.lock"
    with cross_process_file_lock(target):
        assert lock_file.is_file()
        # Re-entrant acquisition on same thread must not deadlock
        with cross_process_file_lock(target):
            target.write_text("ok: true\n", encoding="utf-8")
    # Lockfile MUST NOT be deleted on release
    assert lock_file.is_file()
    # Second acquisition after clean lseek(0)+unlock must succeed immediately
    with cross_process_file_lock(target, timeout_seconds=1.0):
        assert target.read_text(encoding="utf-8") == "ok: true\n"


def test_atomic_replace_and_read_text_retry_transient_permission_error(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    src = tmp_path / ".target.tmp"
    dst = tmp_path / "target.txt"
    src.write_text("updated", encoding="utf-8")

    real_replace = os.replace
    replace_attempts = 0

    def _flaky_replace(a: os.PathLike[str] | str, b: os.PathLike[str] | str) -> None:
        nonlocal replace_attempts
        replace_attempts += 1
        if replace_attempts < 4:
            raise PermissionError(13, "Sharing violation")
        real_replace(a, b)

    monkeypatch.setattr(os, "replace", _flaky_replace)
    atomic_replace_with_retry(src, dst, max_attempts=6)
    assert replace_attempts == 4
    assert dst.read_text(encoding="utf-8") == "updated"
    assert not src.exists()

    # Fatal failure cleans up src_tmp
    src2 = tmp_path / ".target2.tmp"
    src2.write_text("fatal", encoding="utf-8")
    monkeypatch.setattr(
        os,
        "replace",
        lambda _a, _b: (_ for _ in ()).throw(PermissionError(13, "Always locked")),
    )
    with pytest.raises(PermissionError):
        atomic_replace_with_retry(src2, dst, max_attempts=2)
    assert not src2.exists()

    # read_text_with_retry recovers from transient PermissionError
    real_open = Path.open
    read_attempts = 0

    def _flaky_open(self: Path, *args: Any, **kwargs: Any) -> Any:
        nonlocal read_attempts
        read_attempts += 1
        if read_attempts < 3:
            raise PermissionError(13, "Transient lock")
        return real_open(self, *args, **kwargs)

    monkeypatch.setattr(Path, "open", _flaky_open)
    assert read_text_with_retry(dst, max_attempts=5) == "updated"
    assert read_attempts == 3


def test_config_yaml_multiprocess_contention_zero_lost_updates(tmp_path: Path) -> None:
    config_path = tmp_path / "config.yaml"
    yaml_text = (
        'database_url: "sqlite:///test.db"\n'
        "sources:\n"
        "  - source_id: src-a\n"
        "    connector_type: rss_atom\n"
        '    base_url: "https://example.com/a.xml"\n'
        "  - source_id: src-b\n"
        "    connector_type: rss_atom\n"
        '    base_url: "https://example.com/b.xml"\n'
    )
    write_config_safely(yaml_text, config_path, force=True)

    worker_code = """
import sys
from pathlib import Path
from faramir.domain.enums import AutoHealMode, ConnectorType
from faramir.domain.models import SourceConfig
from faramir.interfaces.bootstrap import (
    append_source_to_config,
    update_source_auto_heal_in_config,
)

cfg = Path(sys.argv[1])
prefix = sys.argv[2]
target_src = sys.argv[3]
final_mode = AutoHealMode(sys.argv[4])

for i in range(6):
    src = SourceConfig(
        source_id=f"{prefix}-{i}",
        connector_type=ConnectorType.RSS_ATOM,
        base_url=f"https://example.com/{prefix}/{i}.xml",
    )
    append_source_to_config(config_path=cfg, source=src)
    mode = AutoHealMode.FULL if i % 2 == 0 else AutoHealMode.DETERMINISTIC
    update_source_auto_heal_in_config(cfg, target_src, mode)

update_source_auto_heal_in_config(cfg, target_src, final_mode)
"""
    p1 = subprocess.Popen(
        [sys.executable, "-c", worker_code, str(config_path), "p1", "src-a", "deterministic"],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    p2 = subprocess.Popen(
        [sys.executable, "-c", worker_code, str(config_path), "p2", "src-b", "full"],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    out1, err1 = p1.communicate(timeout=45)
    out2, err2 = p2.communicate(timeout=45)
    assert p1.returncode == 0, f"p1 failed: {out1}\n{err1}"
    assert p2.returncode == 0, f"p2 failed: {out2}\n{err2}"

    loaded = load_app_config(config_path, environ={})
    ids = {s.source_id for s in loaded.sources}
    assert len(ids) == 14  # 2 initial + 6 + 6
    by_id = {s.source_id: s for s in loaded.sources}
    assert by_id["src-a"].auto_heal == AutoHealMode.DETERMINISTIC
    assert by_id["src-b"].auto_heal == AutoHealMode.FULL
    assert list(tmp_path.glob("*.tmp")) == []


def test_file_site_memory_store_concurrent_localhost_ports_zero_winerror(tmp_path: Path) -> None:
    store = FileSiteMemoryStore(tmp_path / "memory")
    errors: list[BaseException] = []

    def _worker(port: int) -> None:
        url = f"http://127.0.0.1:{port}/items"
        try:
            for idx in range(25):
                store.record_facts(
                    url,
                    verified_item_selector=f"css:article.card-{port}-{idx}",
                    last_verified_at=_NOW,
                    last_status="ok",
                )
                pb = store.load(url)
                assert pb is not None
                assert pb.domain == "127.0.0.1"
        except BaseException as exc:  # pragma: no cover - asserted empty
            errors.append(exc)

    threads = [threading.Thread(target=_worker, args=(8001 + i,)) for i in range(4)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=20.0)

    assert errors == []
    assert list((tmp_path / "memory").glob("*.tmp")) == []
    final_pb = store.load("http://127.0.0.1:8001")
    assert final_pb is not None
    assert final_pb.domain == "127.0.0.1"


# ---------------------------------------------------------------------------
# Workstream 2: Hostile Network Defense (Gzip Bomb, Bad Gzip, Slowloris)
# ---------------------------------------------------------------------------


def test_httpx_gzip_bomb_rejected_with_bounded_tracemalloc() -> None:
    raw_bomb = b"0" * (58 * 1024 * 1024)
    compressed_bomb = gzip.compress(raw_bomb, compresslevel=9)
    assert len(compressed_bomb) < 512 * 1024
    del raw_bomb

    seen_ae: list[str] = []

    def handler(req: httpx.Request) -> httpx.Response:
        seen_ae.append(req.headers.get("accept-encoding", ""))
        return httpx.Response(
            200,
            stream=httpx.ByteStream(compressed_bomb),
            headers={
                "Content-Type": "text/html; charset=utf-8",
                "Content-Encoding": "gzip",
            },
        )

    client = httpx.Client(transport=httpx.MockTransport(handler))
    fetcher = CompliantHttpFetcher(
        client,
        _AllowAllRobots(),
        _NoopRateLimiter(),
        max_response_bytes=5 * 1024 * 1024,
        url_validator=_allow_url,
    )

    tracemalloc.start()
    try:
        with pytest.raises(FetchError, match="max_response_bytes") as exc_info:
            fetcher.fetch("https://example.com/bomb")
        _cur, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
        client.close()

    assert exc_info.value.retryable is False
    assert peak / (1024 * 1024) <= 12.0
    assert seen_ae == ["gzip, deflate"]


def test_httpx_empty_204_and_304_with_gzip_content_encoding() -> None:
    def handler(req: httpx.Request) -> httpx.Response:
        if req.url.path == "/204":
            return httpx.Response(204, content=b"", headers={"Content-Encoding": "gzip"})
        return httpx.Response(304, content=b"", headers={"Content-Encoding": "gzip"})

    client = httpx.Client(transport=httpx.MockTransport(handler))
    try:
        fetcher = CompliantHttpFetcher(
            client, _AllowAllRobots(), _NoopRateLimiter(), url_validator=_allow_url
        )
        doc_204 = fetcher.fetch("https://example.com/204")
        assert doc_204.status_code == 204
        assert doc_204.body == ""

        doc_304 = fetcher.fetch("https://example.com/304")
        assert doc_304.status_code == 304
        assert doc_304.not_modified is True
        assert doc_304.body == ""
    finally:
        client.close()


def test_httpx_deflate_rfc1950_and_raw_rfc1951_and_bad_gzip_single_attempt() -> None:
    payload = b"hello deflate world " * 100
    zlib_deflate = zlib.compress(payload)
    raw_comp = zlib.compressobj(level=6, wbits=-zlib.MAX_WBITS)
    raw_deflate = raw_comp.compress(payload) + raw_comp.flush()
    bad_attempts = 0

    def handler(req: httpx.Request) -> httpx.Response:
        nonlocal bad_attempts
        if req.url.path == "/zlib":
            return httpx.Response(
                200,
                stream=httpx.ByteStream(zlib_deflate),
                headers={"Content-Encoding": "deflate"},
            )
        if req.url.path == "/raw":
            return httpx.Response(
                200,
                stream=httpx.ByteStream(raw_deflate),
                headers={"Content-Encoding": "deflate"},
            )
        bad_attempts += 1
        return httpx.Response(
            200,
            content=b"not-valid-gzip-garbage-bytes",
            headers={"Content-Encoding": "gzip"},
        )

    client = httpx.Client(transport=httpx.MockTransport(handler))
    try:
        fetcher = CompliantHttpFetcher(
            client,
            _AllowAllRobots(),
            _NoopRateLimiter(),
            max_retries=3,
            url_validator=_allow_url,
        )
        assert fetcher.fetch("https://example.com/zlib").body == payload.decode("utf-8")
        assert fetcher.fetch("https://example.com/raw").body == payload.decode("utf-8")

        with pytest.raises(FetchError, match="Malformed compressed response") as exc_info:
            fetcher.fetch("https://example.com/bad-gzip")
        assert exc_info.value.retryable is False
        assert bad_attempts == 1
    finally:
        client.close()


def _start_slowloris_server(stop_event: threading.Event) -> tuple[int, threading.Thread]:
    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind(("127.0.0.1", 0))
    srv.listen(8)
    srv.settimeout(0.2)
    port = srv.getsockname()[1]

    def _serve_client(conn: socket.socket) -> None:
        try:
            conn.settimeout(1.0)
            conn.recv(4096)
            conn.sendall(
                b"HTTP/1.1 200 OK\r\n"
                b"Content-Type: text/plain\r\n"
                b"Transfer-Encoding: chunked\r\n"
                b"\r\n"
            )
            while not stop_event.is_set():
                try:
                    conn.sendall(b"a\r\n0123456789\r\n")
                except OSError:
                    break
                if stop_event.wait(0.25):
                    break
        except OSError:
            pass
        finally:
            conn.close()

    def _accept_loop() -> None:
        try:
            while not stop_event.is_set():
                try:
                    conn, _ = srv.accept()
                except TimeoutError:
                    continue
                except OSError:
                    break
                threading.Thread(target=_serve_client, args=(conn,), daemon=True).start()
        finally:
            srv.close()

    thread = threading.Thread(target=_accept_loop, daemon=True)
    thread.start()
    return port, thread


def test_slowloris_aborts_within_total_deadline_for_httpx_and_curl_cffi() -> None:
    stop_event = threading.Event()
    port, thread = _start_slowloris_server(stop_event)
    url = f"http://127.0.0.1:{port}/slow"
    try:
        # 1. CompliantHttpFetcher
        client = httpx.Client(timeout=1.5)
        try:
            fetcher = CompliantHttpFetcher(
                client,
                _AllowAllRobots(),
                _NoopRateLimiter(),
                max_retries=0,
                total_timeout_seconds=2.0,
                url_validator=_allow_url,
            )
            t0 = time.monotonic()
            with pytest.raises(FetchError, match="deadline") as exc_info:
                fetcher.fetch(url)
            elapsed = time.monotonic() - t0
            assert exc_info.value.retryable is False
            assert elapsed <= 3.5
        finally:
            client.close()

        # 2. CurlCffiHttpFetcher
        if is_curl_cffi_available():
            with CurlCffiHttpFetcher(
                _AllowAllRobots(),
                _NoopRateLimiter(),
                timeout=1.5,
                total_timeout_seconds=2.0,
                max_retries=0,
                url_validator=_allow_url,
            ) as curl_fetcher:
                t1 = time.monotonic()
                with pytest.raises(FetchError, match="deadline") as exc_curl:
                    curl_fetcher.fetch(url)
                elapsed_curl = time.monotonic() - t1
                assert exc_curl.value.retryable is False
                assert elapsed_curl <= 3.5
    finally:
        stop_event.set()
        thread.join(timeout=3.0)


# ---------------------------------------------------------------------------
# Workstream 3: Migration 005, O(1) Batched Status, Streaming Compile, Async TUI
# ---------------------------------------------------------------------------


def test_migration_005_upgrade_from_004_and_explain_query_plan_all_indexed(
    tmp_path: Path,
) -> None:
    sqlite_mig_dir = resolve_default_migrations_dir(dialect="sqlite")
    stage_004 = tmp_path / "mig_004"
    stage_004.mkdir()
    for name in (
        "001_initial_schema.sql",
        "002_extraction_schemas.sql",
        "003_change_events.sql",
        "004_healing_structural_and_quarantine_context.sql",
    ):
        (stage_004 / name).write_text((sqlite_mig_dir / name).read_text(encoding="utf-8"), "utf-8")

    db_path = tmp_path / "scale.db"
    with SqliteDatabase(f"sqlite:///{db_path.as_posix()}") as db:
        run_sqlite_migrations(db, stage_004)
        mention_repo = SqliteMentionRepository(db)
        change_repo = SqliteChangeEventRepository(db)
        run_repo = SqliteRunRepository(db)

        run_id = uuid4()
        run_repo.create_run(
            ScrapeRun(
                run_id=run_id,
                source_id="src-1",
                connector_type=ConnectorType.RSS_ATOM,
                selector_version="1.0.0+deadbeef",
                status=RunStatus.SUCCEEDED,
                started_at=_NOW,
                finished_at=_NOW,
                items_fetched=10,
                items_upserted=10,
            )
        )
        mention_repo.upsert_batch(
            [
                _make_mention(
                    source_id=f"src-{i % 3}",
                    external_id=f"ext-{i}",
                    canonical_url=f"https://example.com/{i}",
                    published_at=(_NOW - timedelta(minutes=i)) if i % 5 != 0 else None,
                    schema_preset="product" if i % 2 == 0 else "mention",
                )
                for i in range(30)
            ],
            run_id,
        )
        change_repo.record_batch(
            [
                ChangeEvent(
                    event_id=uuid4(),
                    source_id="src-1",
                    external_id=f"ext-{i}",
                    canonical_url=f"https://example.com/{i}",
                    event_type=ChangeEventType.ADDED,
                    detected_at=_NOW - timedelta(minutes=i),
                )
                for i in range(10)
            ]
        )

        # Upgrade 004 -> 005
        applied = run_sqlite_migrations(db, sqlite_mig_dir)
        assert applied == ("005_scale_indexes.sql",)
        # Idempotent re-run
        assert run_sqlite_migrations(db, sqlite_mig_dir) == ()

        # Verify EXPLAIN QUERY PLAN on all 4 indexed queries
        with db.connection() as conn, conn.cursor() as cur:
            queries = [
                (
                    "default_mentions",
                    "EXPLAIN QUERY PLAN SELECT id FROM mentions "
                    "ORDER BY published_at DESC, id DESC LIMIT 50 OFFSET 0",
                    (),
                ),
                (
                    "source_mentions",
                    "EXPLAIN QUERY PLAN SELECT id FROM mentions WHERE source_id = ? "
                    "ORDER BY published_at DESC, id DESC LIMIT 50 OFFSET 0",
                    ("src-1",),
                ),
                (
                    "preset_mentions",
                    "EXPLAIN QUERY PLAN SELECT id FROM mentions WHERE schema_preset IN (?) "
                    "ORDER BY published_at DESC, id DESC LIMIT 50 OFFSET 0",
                    ("product",),
                ),
                (
                    "default_changes",
                    "EXPLAIN QUERY PLAN SELECT event_id FROM change_events "
                    "ORDER BY detected_at DESC, event_id DESC LIMIT 50 OFFSET 0",
                    (),
                ),
            ]
            for label, sql, params in queries:
                cur.execute(sql, params)
                plan_lines = [str(row[-1]) for row in cur.fetchall()]
                joined = " | ".join(plan_lines)
                assert "TEMP B-TREE" not in joined.upper(), f"{label}: {joined}"
                assert "USING" in joined.upper() and "INDEX" in joined.upper(), (
                    f"{label}: {joined}"
                )

    # Postgres parity check
    pg_005 = _REPO_ROOT / "migrations" / "005_scale_indexes.sql"
    assert pg_005.is_file()
    pg_sql = pg_005.read_text(encoding="utf-8")
    for idx_name in (
        "idx_mentions_published_id",
        "idx_mentions_source_published_id",
        "idx_mentions_schema_preset",
        "idx_change_events_detected_id",
    ):
        assert idx_name in pg_sql


def test_batched_status_trust_snapshots_constant_query_count(tmp_path: Path) -> None:
    db_path = tmp_path / "status_batch.db"
    sources = tuple(
        SourceConfig(
            source_id=f"src-{i:03d}",
            connector_type=ConnectorType.RSS_ATOM,
            base_url=f"https://example.com/{i}.xml",
        )
        for i in range(60)
    )
    cfg_path = tmp_path / "config.yaml"
    cfg_data = {
        "database_url": f"sqlite:///{db_path.as_posix()}",
        "sources": [
            {
                "source_id": s.source_id,
                "connector_type": s.connector_type.value,
                "base_url": s.base_url,
            }
            for s in sources
        ],
    }
    cfg_path.write_text(yaml.safe_dump(cfg_data, sort_keys=False), encoding="utf-8")
    app_config = load_app_config(cfg_path, environ={})

    spec_yaml = yaml.safe_dump(
        {
            "version": "1.0.0",
            "connector_type": "rss_atom",
            "tier": 1,
            "engine": "xml_feed",
            "item_selector": "json:entries",
            "fields": {"body": {"expr": ["json:summary"]}},
        },
        sort_keys=False,
    )
    parsed_spec = parse_selector_yaml(spec_yaml)

    with build_db_container(app_config) as db:
        ensure_migrations_applied(db.pool)
        assert isinstance(db.pool, SqliteDatabase)
        for idx, src in enumerate(sources):
            db.selector_repo.save_version(
                SelectorVersionRecord.from_spec(
                    source_id=src.source_id,
                    spec=parsed_spec,
                    spec_yaml=spec_yaml,
                    created_by=SelectorOrigin.GIT_SEED,
                    is_active=True,
                ),
                activate=True,
            )
            run_id = uuid4()
            db.run_repo.create_run(
                ScrapeRun(
                    run_id=run_id,
                    source_id=src.source_id,
                    connector_type=src.connector_type,
                    selector_version="1.0.0+deadbeef",
                    status=RunStatus.SUCCEEDED,
                    started_at=_NOW - timedelta(hours=1),
                    finished_at=_NOW,
                    items_fetched=10 + idx,
                    items_upserted=10 + idx,
                )
            )
            if idx % 3 == 0 and db.change_repo is not None:
                db.change_repo.record_batch(
                    [
                        ChangeEvent(
                            event_id=uuid4(),
                            source_id=src.source_id,
                            external_id="e1",
                            canonical_url=f"https://example.com/{idx}/e1",
                            event_type=ChangeEventType.ADDED,
                            detected_at=_NOW - timedelta(minutes=30),
                        )
                    ]
                )

        sql_count = 0
        raw_conn = db.pool._get_thread_connection()

        def _trace(_stmt: str) -> None:
            nonlocal sql_count
            sql_count += 1

        raw_conn.set_trace_callback(_trace)
        try:
            snapshots = collect_source_trust_snapshots(db, sources, now=_NOW)
        finally:
            raw_conn.set_trace_callback(None)

        assert len(snapshots) == 60
        assert sql_count <= 10
        by_id = {s.source_id: s for s in snapshots}
        assert by_id["src-000"].recent_changes_24h == 1
        assert by_id["src-001"].recent_changes_24h == 0
        assert by_id["src-000"].selector_origin == "git_seed"
        assert by_id["src-005"].items_fetched == 15


def test_streaming_compile_parity_utf8_formula_sanitization_and_high_limit(
    tmp_path: Path,
) -> None:
    # Limit up to 250_000 is accepted
    big_filter = CompileFilter(limit=100_000)
    assert big_filter.limit == 100_000

    db_path = tmp_path / "compile_stream.db"
    with SqliteDatabase(f"sqlite:///{db_path.as_posix()}") as db:
        ensure_migrations_applied(db)
        mention_repo = SqliteMentionRepository(db)
        run_repo = SqliteRunRepository(db)
        run_id = uuid4()
        run_repo.create_run(
            ScrapeRun(
                run_id=run_id,
                source_id="src-shop",
                connector_type=ConnectorType.STATIC_HTML,
                selector_version="1.0.0+deadbeef",
                status=RunStatus.SUCCEEDED,
                started_at=_NOW,
                finished_at=_NOW,
            )
        )
        mention_repo.upsert_batch(
            [
                _make_mention(
                    source_id="src-shop",
                    external_id="p1",
                    canonical_url="https://shop.example/p1",
                    title="Coffee ₱250 ☕",
                    body="Fresh roast",
                    fetched_at=_NOW,
                    published_at=_NOW,
                    schema_preset="product",
                    extra_fields={"price": 250.5, "note": "=CMD|'/C calc'!A0"},
                ),
                # Duplicate canonical_url (older) should be dropped
                _make_mention(
                    source_id="src-shop-dup",
                    external_id="p1-dup",
                    canonical_url="https://shop.example/p1",
                    title="Older duplicate",
                    body="Old",
                    fetched_at=_NOW - timedelta(hours=1),
                    published_at=_NOW - timedelta(hours=1),
                    schema_preset="product",
                    extra_fields={"price": 200.0},
                ),
                # Unrelated source with different extra key should NOT appear when filtered
                _make_mention(
                    source_id="src-other",
                    external_id="o1",
                    canonical_url="https://other.example/o1",
                    title="Other item",
                    body="Other",
                    fetched_at=_NOW,
                    extra_fields={"secret_other_key": "x"},
                ),
            ],
            run_id,
        )

        # Filtered extra key discovery excludes unrelated source keys
        scoped_keys = mention_repo.list_extra_field_keys_for_query(
            source_ids=("src-shop", "src-shop-dup"),
            limit=10,
        )
        assert scoped_keys == ("note", "price")

        compiler = MentionCompiler(mention_repo)
        for fmt in (
            CompileFormat.CSV,
            CompileFormat.JSON,
            CompileFormat.JSONL,
            CompileFormat.XLSX,
        ):
            recipe = CompileRecipe(
                name=f"stream-{fmt.value}",
                format=fmt,
                filters=CompileFilter(
                    source_ids=("src-shop", "src-shop-dup"),
                    deduplicate=CompileDedupeMode.CANONICAL_URL,
                    sort_order=CompileSortOrder.FETCHED_DESC,
                    limit=100_000,
                ),
            )
            stream = compiler.stream(recipe)
            dest_stream = tmp_path / f"stream.{fmt.value}"
            def _get_sources(s: CompiledStream = stream) -> tuple[str, ...]:
                return tuple(s.sources_included)

            def _get_dupes(s: CompiledStream = stream) -> int:
                return s.duplicates_removed

            res_stream = write_compiled_stream(
                stream.columns,
                stream.rows,
                recipe,
                dest_stream,
                sources_fn=_get_sources,
                duplicates_removed_fn=_get_dupes,
            )
            dataset = compiler.preview(recipe)
            dest_mem = tmp_path / f"mem.{fmt.value}"
            res_mem = write_compiled_dataset(dataset, recipe, dest_mem)

            assert res_stream.row_count == res_mem.row_count == 1
            assert res_stream.duplicates_removed == res_mem.duplicates_removed == 1
            assert res_stream.columns_written == res_mem.columns_written
            assert "secret_other_key" not in res_stream.columns_written

            if fmt == CompileFormat.CSV:
                with dest_stream.open(encoding="utf-8", newline="") as fh:
                    rows = list(csv.DictReader(fh))
                assert rows[0]["title"] == "Coffee ₱250 ☕"
                assert rows[0]["note"] == "'=CMD|'/C calc'!A0"
            elif fmt == CompileFormat.JSON:
                parsed = json.loads(dest_stream.read_text(encoding="utf-8"))
                assert parsed[0]["title"] == "Coffee ₱250 ☕"
                assert parsed[0]["price"] == 250.5
            elif fmt == CompileFormat.JSONL:
                lines = dest_stream.read_text(encoding="utf-8").splitlines()
                assert len(lines) == 1
                assert json.loads(lines[0])["title"] == "Coffee ₱250 ☕"
            elif fmt == CompileFormat.XLSX:
                wb = openpyxl.load_workbook(dest_stream)
                ws = wb.active
                assert ws is not None
                headers = [cell.value for cell in ws[1]]
                vals = [cell.value for cell in ws[2]]
                row_map = dict(zip(headers, vals, strict=True))
                assert row_map["title"] == "Coffee ₱250 ☕"
                assert row_map["price"] == 250.5
                assert row_map["note"] == "'=CMD|'/C calc'!A0"


def test_tui_debounced_background_search_runs_off_ui_thread(tmp_path: Path) -> None:
    db_path = tmp_path / "tui_search.db"
    cfg_path = tmp_path / "config.yaml"
    cfg_path.write_text(
        build_initial_config_yaml(
            connector_types=(ConnectorType.RSS_ATOM,),
            keywords=(),
        ).replace('sqlite:///faramir.db', f"sqlite:///{db_path.as_posix()}"),
        encoding="utf-8",
    )
    app_config = load_app_config(cfg_path, environ={})
    with build_db_container(app_config) as db:
        ensure_migrations_applied(db.pool)
        run_id = uuid4()
        db.run_repo.create_run(
            ScrapeRun(
                run_id=run_id,
                source_id="engineering-rss",
                connector_type=ConnectorType.RSS_ATOM,
                selector_version="1.0.0+deadbeef",
                status=RunStatus.SUCCEEDED,
                started_at=_NOW,
                finished_at=_NOW,
            )
        )
        db.mention_repo.upsert_batch(
            [
                _make_mention(
                    source_id="engineering-rss",
                    external_id="m1",
                    canonical_url="https://example.com/alpha",
                    title="Alpha Needle",
                    body="Find alpha here",
                ),
                _make_mention(
                    source_id="engineering-rss",
                    external_id="m2",
                    canonical_url="https://example.com/beta",
                    title="Beta Item",
                    body="Unrelated text",
                ),
            ],
            run_id,
        )

    async def _run() -> None:
        app = FaramirTuiApp(config_path=cfg_path, config=app_config, environ={})
        async with app.run_test(size=(120, 36)) as pilot:
            await pilot.pause()
            search_input = app.query_one("#mentions-search", Input)
            search_input.value = "a"
            search_input.value = "alpha"
            # Wait for 150ms debounce + background thread completion
            await asyncio.sleep(0.35)
            await pilot.pause()
            await app.workers.wait_for_complete()
            await pilot.pause()

            table = app.query_one("#mentions-table", DataTable)
            assert table.row_count == 1
            assert app._current_mentions[0].title == "Alpha Needle"

    asyncio.run(_run())


# ---------------------------------------------------------------------------
# Workstream 4: Scheduler Graceful Shutdown Drain & SQLite WAL Cap
# ---------------------------------------------------------------------------


def test_scheduler_graceful_stop_drains_inflight_job_without_closed_db_error(
    tmp_path: Path,
) -> None:
    db_path = tmp_path / "sched_drain.db"
    cfg_path = tmp_path / "config.yaml"
    cfg_path.write_text(
        (
            f'database_url: "sqlite:///{db_path.as_posix()}"\n'
            "schedule_interval_minutes: 60\n"
            "sources:\n"
            "  - source_id: slow-src\n"
            "    connector_type: rss_atom\n"
            '    base_url: "https://example.com/feed.xml"\n'
        ),
        encoding="utf-8",
    )
    app_config = load_app_config(cfg_path, environ={})
    container = build_container(app_config)
    ensure_migrations_applied(container.pool)

    job_started = threading.Event()
    job_finished = threading.Event()
    job_errors: list[BaseException] = []

    def _slow_runner(active_container: Any, source: SourceConfig) -> ScrapeRun:
        job_started.set()
        try:
            time.sleep(0.25)
            # Access SQLite AFTER stop() has been requested; DB MUST still be open!
            _ = active_container.mention_repo.count_by_source(source.source_id)
            return ScrapeRun(
                run_id=uuid4(),
                source_id=source.source_id,
                connector_type=source.connector_type,
                selector_version="1.0.0+deadbeef",
                status=RunStatus.SUCCEEDED,
                started_at=_NOW,
                finished_at=_NOW,
            )
        except BaseException as exc:  # pragma: no cover - asserted empty
            job_errors.append(exc)
            raise
        finally:
            job_finished.set()

    scheduler = SourceScheduler(
        container,
        health_host="127.0.0.1",
        health_port=0,
        run_on_start=False,
        source_runner=_slow_runner,
    )

    start_errors: list[BaseException] = []

    def _run_scheduler() -> None:
        try:
            scheduler.start()
        except BaseException as exc:  # pragma: no cover - asserted empty
            start_errors.append(exc)

    sched_thread = threading.Thread(target=_run_scheduler, daemon=True)
    sched_thread.start()
    try:
        # Wait until APScheduler is running, failing fast if startup exits/errors
        deadline = time.monotonic() + 15.0
        while not (
            scheduler.wait_until_ready(timeout=0.05)
            and scheduler.scheduler is not None
            and scheduler.scheduler.running
        ):
            if not sched_thread.is_alive() and not scheduler.scheduler:
                pytest.fail(f"Scheduler thread exited before ready: {start_errors!r}")
            assert time.monotonic() < deadline, (
                f"Scheduler did not become ready within 15s (start_errors={start_errors!r})"
            )
        assert scheduler.scheduler is not None
        scheduler.scheduler.modify_job(
            "source:slow-src",
            next_run_time=datetime.now(UTC),
        )
        assert job_started.wait(timeout=5.0)
        # Stop mid-job and wait for scheduler.start() to drain completely
        scheduler.stop()
        sched_thread.join(timeout=5.0)
        assert not sched_thread.is_alive()
        # In-flight job MUST have finished BEFORE start() returned (so closing container is safe!)
        assert job_finished.is_set()
    finally:
        container.close()

    assert start_errors == []
    assert job_errors == []


def test_sqlite_wal_journal_size_limit_and_truncate_on_close(tmp_path: Path) -> None:
    db_path = tmp_path / "wal_cap.db"
    db = SqliteDatabase(f"sqlite:///{db_path.as_posix()}")
    ensure_migrations_applied(db)
    with db.connection() as conn, conn.cursor() as cur:
        cur.execute("PRAGMA journal_size_limit")
        row = cur.fetchone()
        assert row is not None
        assert int(row[0]) == 67108864

    mention_repo = SqliteMentionRepository(db)
    run_repo = SqliteRunRepository(db)
    run_id = uuid4()
    run_repo.create_run(
        ScrapeRun(
            run_id=run_id,
            source_id="src-wal",
            connector_type=ConnectorType.RSS_ATOM,
            selector_version="1.0.0+deadbeef",
            status=RunStatus.SUCCEEDED,
            started_at=_NOW,
            finished_at=_NOW,
        )
    )
    mention_repo.upsert_batch(
        [
            _make_mention(
                source_id="src-wal",
                external_id=f"w-{i}",
                canonical_url=f"https://example.com/w-{i}",
                body="x" * 2048,
            )
            for i in range(50)
        ],
        run_id,
    )
    db.close()

    wal_path = Path(f"{db_path}-wal")
    if wal_path.exists():
        assert wal_path.stat().st_size == 0

    # Confirm DB remains intact after WAL truncation
    with sqlite3.connect(str(db_path)) as verify_conn:
        count = verify_conn.execute("SELECT COUNT(*) FROM mentions").fetchone()[0]
        assert count == 50
