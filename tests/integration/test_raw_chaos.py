from __future__ import annotations

import json
import os
import socket
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
from collections.abc import Callable, Iterator, Mapping
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from email.utils import format_datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlsplit
from uuid import uuid4

import psycopg
import pytest
import yaml

from faramir.domain.contracts import MAX_DOM_SNIPPET_BYTES, MAX_RAW_PAYLOAD_BYTES

_REPO_ROOT = Path(__file__).resolve().parents[2]
_FIXTURES_DIR = _REPO_ROOT / "tests" / "fixtures"
_MIGRATIONS_DIR = _REPO_ROOT / "migrations"

_TEST_DB_URL = os.getenv("TEST_DATABASE_URL", "")
_RUN_LIVE_SMOKE = os.getenv("RUN_LIVE_SMOKE", "") == "1"
_RUN_LIVE_LLM_SMOKE = os.getenv("RUN_LIVE_LLM_SMOKE", "") == "1"
_LLM_BASE_URL = os.getenv("FARAMIR_LLM_BASE_URL", "").strip()
_LLM_MODEL = os.getenv("FARAMIR_LLM_MODEL", "").strip()
_RUN_DOCKER_CHAOS = os.getenv("RUN_DOCKER_CHAOS", "") == "1"

# Constants inspected from CompliantHttpFetcher & bootstrap.py:
_MAX_RESPONSE_BYTES = 5_242_880
_MAX_RETRIES = 3
_BASE_BACKOFF_SECONDS = 1.0
_MAX_BACKOFF_SECONDS = 60.0
_HTTP_READ_TIMEOUT_SECONDS = 30.0
_SLOW_LORIS_BACKOFF_BUDGET_SECONDS = int(
    sum(_BASE_BACKOFF_SECONDS * ((1 << i) + 1) for i in range(_MAX_RETRIES))
)

_ROBOTS_ALLOW_ALL = b"User-agent: *\nAllow: /\n"

_PYTHON_ORG_SELECTORS_YAML = """version: "1.0.0"
connector_type: static_html
tier: 2
engine: parsel_html
item_selector: "xpath://ul[contains(@class, 'menu')]/li[h3/a and time]"
pagination:
  mode: none
  max_pages: 1
fields:
  external_id:
    expr:
      - "css:h3 a::attr(href)"
    transform: strip
    required: true
  canonical_url:
    expr:
      - "css:h3 a::attr(href)"
    transform: resolve_relative_url
    required: true
  published_at:
    expr:
      - "css:time::attr(datetime)"
    transform: parse_iso_or_fuzzy_utc
    required: false
  title:
    expr:
      - "css:h3 a::text"
    transform: strip
    required: false
  body:
    expr:
      - "css:h3 a::text"
    transform: join_whitespace
    required: true
"""

_PYTHON_ORG_CONTRACT_YAML = """source_id: python-org-blogs
version: "1.0.0"
field_rules:
  - field_name: external_id
    expected_type: str
    required: true
    max_null_rate: 0.0
  - field_name: canonical_url
    expected_type: url
    required: true
    max_null_rate: 0.0
  - field_name: published_at
    expected_type: datetime_utc
    required: false
    max_null_rate: 0.15
  - field_name: body
    expected_type: str
    required: true
    max_null_rate: 0.0
    min_value: 1
volume_rule:
  window_days: 7
  min_baseline_runs: 3
  min_ratio_to_baseline: 0.25
  allow_zero_items: false
quarantine_policy:
  max_raw_payload_bytes: 262144
  max_dom_snippet_bytes: 16384
  sample_size: 10
"""

_MUTATED_REVIEWS_HTML = """<!DOCTYPE html>
<html lang="en"><body><main>
  <section class="customer-review" data-review-id="rev-401" data-product-slug="chaos-llm">
    <h3 class="review-title">Latency stayed flat under burst</h3>
    <span class="author-name">maya_eng</span>
    <time class="review-date" datetime="2026-12-10T14:30:00Z">Dec 10</time>
    <a class="permalink" href="/reviews/rev-401">Link</a>
    <div class="review-copy"><p>Postgres ingestion held steady with zero duplicate rows.</p></div>
    <div class="star-rating" data-score="4.5">4.5</div>
  </section>
  <section class="customer-review" data-review-id="rev-402" data-product-slug="chaos-llm">
    <h3 class="review-title">Clean quarantine and replay</h3>
    <span class="author-name">liam_ops</span>
    <time class="review-date" datetime="2026-12-09T09:00:00Z">Dec 9</time>
    <a class="permalink" href="/reviews/rev-402">Link</a>
    <div class="review-copy"><p>Broken selectors paused writes instead of corrupting data.</p></div>
    <div class="star-rating" data-score="5.0">5.0</div>
  </section>
  <section class="customer-review" data-review-id="rev-403" data-product-slug="chaos-llm">
    <h3 class="review-title">Golden fixture verification</h3>
    <span class="author-name">nora_qa</span>
    <time class="review-date" datetime="2026-12-08T16:15:00Z">Dec 8</time>
    <a class="permalink" href="/reviews/rev-403">Link</a>
    <div class="review-copy"><p>Backward compatibility kept older snapshots parsing fine.</p></div>
    <div class="star-rating" data-score="4.0">4.0</div>
  </section>
</main></body></html>
"""


def _resolve_cli_exe() -> Path:
    bin_dir = Path(sys.executable).parent
    for name in ("faramir.exe", "faramir"):
        candidate = bin_dir / name
        if candidate.is_file():
            return candidate
    raise FileNotFoundError(f"faramir CLI executable not found in {bin_dir}")


def _build_env(
    *,
    database_url: str | None = None,
    env_overrides: Mapping[str, str | None] | None = None,
) -> dict[str, str]:
    env = os.environ.copy()
    env["DATABASE_URL"] = _TEST_DB_URL if database_url is None else database_url
    if env_overrides:
        for key, value in env_overrides.items():
            if value is None:
                env.pop(key, None)
            else:
                env[key] = value
    return env


def _run_cli(
    args: list[str],
    *,
    database_url: str | None = None,
    env_overrides: Mapping[str, str | None] | None = None,
    timeout: float = 90.0,
) -> subprocess.CompletedProcess[str]:
    cli_exe = _resolve_cli_exe()
    env = _build_env(database_url=database_url, env_overrides=env_overrides)
    return subprocess.run(
        [str(cli_exe), *args],
        cwd=str(_REPO_ROOT),
        env=env,
        capture_output=True,
        text=True,
        check=False,
        timeout=timeout,
    )


def _migrate_db(database_url: str | None = None) -> None:
    target_url = _TEST_DB_URL if database_url is None else database_url
    res = _run_cli(
        [
            "migrate",
            "--database-url",
            target_url,
            "--migrations-dir",
            str(_MIGRATIONS_DIR),
        ],
        database_url=target_url,
    )
    assert res.returncode == 0, f"migrate failed:\nSTDOUT: {res.stdout}\nSTDERR: {res.stderr}"


def _cleanup_sources(
    source_ids: list[str],
    *,
    database_url: str | None = None,
    cache_url_prefix: str | None = None,
) -> None:
    target_url = _TEST_DB_URL if database_url is None else database_url
    if not target_url:
        return
    with psycopg.connect(target_url) as conn, conn.transaction(), conn.cursor() as cur:
        for sid in source_ids:
            cur.execute("DELETE FROM quarantined_batches WHERE source_id = %s", (sid,))
            cur.execute("DELETE FROM mentions WHERE source_id = %s", (sid,))
            cur.execute("DELETE FROM scrape_runs WHERE source_id = %s", (sid,))
            cur.execute("DELETE FROM source_checkpoints WHERE source_id = %s", (sid,))
            cur.execute("DELETE FROM selector_versions WHERE source_id = %s", (sid,))
        if cache_url_prefix is not None:
            cur.execute(
                "DELETE FROM http_cache_entries WHERE url LIKE %s",
                (f"{cache_url_prefix}%",),
            )


def _write_config(
    path: Path,
    *,
    sources: list[dict[str, Any]],
    default_rate_limit_seconds: float = 0.0,
    schedule_interval_minutes: int = 60,
    health_port: int = 8080,
) -> Path:
    payload: dict[str, Any] = {
        "database_url": "${DATABASE_URL}",
        "schedule_interval_minutes": schedule_interval_minutes,
        "user_agent": "FaramirChaosBot/0.1",
        "default_rate_limit_seconds": default_rate_limit_seconds,
        "health_host": "127.0.0.1",
        "health_port": health_port,
        "sources": sources,
    }
    path.write_text(yaml.safe_dump(payload, sort_keys=False), encoding="utf-8")
    return path


def _find_free_local_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _make_review_cards_html(count: int, *, start_id: int = 501, slug: str = "chaos") -> bytes:
    cards: list[str] = []
    base_dt = datetime(2026, 12, 10, 12, 0, 0, tzinfo=UTC)
    for idx in range(count):
        rev_num = start_id + idx
        dt_str = (base_dt - timedelta(minutes=idx)).strftime("%Y-%m-%dT%H:%M:%SZ")
        cards.append(
            f'<article class="review-card" data-review-id="rev-{rev_num}" '
            f'data-product-slug="{slug}">'
            f'<h3 class="review-title">Chaos review {rev_num}</h3>'
            f'<span class="author-name">user_{rev_num}</span>'
            f'<time class="review-date" datetime="{dt_str}">Dec 10</time>'
            f'<a class="permalink" href="/reviews/rev-{rev_num}">Link</a>'
            f'<div class="review-body"><p>Unique body payload for review {rev_num} '
            f"with token {rev_num * 37}.</p></div>"
            f'<div class="star-rating" data-score="4.5">4.5</div>'
            f"</article>"
        )
    html = f'<!DOCTYPE html><html lang="en"><body><main>{"".join(cards)}</main></body></html>'
    return html.encode("utf-8")


def _http_get_raw(url: str, *, timeout: float = 10.0) -> tuple[int, str]:
    try:
        with urllib.request.urlopen(url, timeout=timeout) as resp:
            return int(resp.status), resp.read().decode("utf-8", errors="replace")
    except urllib.error.HTTPError as err:
        return int(err.code), err.read().decode("utf-8", errors="replace")


class _ChaosHttpServer:
    def __init__(
        self,
        get_handler: Callable[[str, str], tuple[int, dict[str, str], bytes]],
        post_handler: Callable[[str, str, bytes, dict[str, str]], tuple[int, dict[str, str], bytes]]
        | None = None,
    ) -> None:
        self._get_handler = get_handler
        self._post_handler = post_handler
        self._server: ThreadingHTTPServer | None = None
        self._thread: threading.Thread | None = None

    @property
    def base_url(self) -> str:
        assert self._server is not None
        raw_host, port = self._server.server_address[:2]
        host = raw_host.decode("ascii") if isinstance(raw_host, bytes) else str(raw_host)
        return f"http://{host}:{int(port)}"

    def start(self) -> None:
        get_fn = self._get_handler
        post_fn = self._post_handler

        class _Handler(BaseHTTPRequestHandler):
            def log_message(self, format: str, *args: object) -> None:
                return None

            def _write_response(self, code: int, headers: dict[str, str], body: bytes) -> None:
                self.send_response(code)
                for key, val in headers.items():
                    self.send_header(key, val)
                self.send_header("Content-Length", str(len(body)))
                self.send_header("Connection", "close")
                self.end_headers()
                self.close_connection = True
                if body:
                    self.wfile.write(body)

            def do_GET(self) -> None:  # noqa: N802
                split = urlsplit(self.path)
                if split.path == "/robots.txt":
                    self._write_response(200, {"Content-Type": "text/plain"}, _ROBOTS_ALLOW_ALL)
                    return
                code, headers, body = get_fn(split.path, split.query)
                self._write_response(code, headers, body)

            def do_POST(self) -> None:  # noqa: N802
                split = urlsplit(self.path)
                if post_fn is None:
                    self._write_response(404, {"Content-Type": "text/plain"}, b"not found")
                    return
                length = int(self.headers.get("Content-Length", "0"))
                raw = self.rfile.read(length) if length > 0 else b""
                hdrs = {k.lower(): v for k, v in self.headers.items()}
                code, headers, body = post_fn(split.path, split.query, raw, hdrs)
                self._write_response(code, headers, body)

        class _Server(ThreadingHTTPServer):
            allow_reuse_address = True
            daemon_threads = True

        self._server = _Server(("127.0.0.1", 0), _Handler)
        self._thread = threading.Thread(
            target=self._server.serve_forever,
            kwargs={"poll_interval": 0.05},
            daemon=True,
        )
        self._thread.start()

    def stop(self) -> None:
        if self._server is not None:
            self._server.shutdown()
            self._server.server_close()
            self._server = None
        if self._thread is not None:
            self._thread.join(timeout=5.0)
            self._thread = None


@contextmanager
def _running_chaos_server(
    get_handler: Callable[[str, str], tuple[int, dict[str, str], bytes]],
    post_handler: Callable[[str, str, bytes, dict[str, str]], tuple[int, dict[str, str], bytes]]
    | None = None,
) -> Iterator[_ChaosHttpServer]:
    srv = _ChaosHttpServer(get_handler, post_handler)
    srv.start()
    try:
        yield srv
    finally:
        srv.stop()


@contextmanager
def _running_custom_handler_server(
    handler_cls: type[BaseHTTPRequestHandler],
) -> Iterator[str]:
    class _Server(ThreadingHTTPServer):
        allow_reuse_address = True
        daemon_threads = True

    server = _Server(("127.0.0.1", 0), handler_cls)
    thread = threading.Thread(
        target=server.serve_forever,
        kwargs={"poll_interval": 0.05},
        daemon=True,
    )
    thread.start()
    raw_host, port = server.server_address[:2]
    host = raw_host.decode("ascii") if isinstance(raw_host, bytes) else str(raw_host)
    try:
        yield f"http://{host}:{int(port)}"
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5.0)


@pytest.mark.skipif(not _TEST_DB_URL, reason="TEST_DATABASE_URL not set")
def test_chaos_nul_bytes_and_broken_encoding_attack(tmp_path: Path) -> None:
    _migrate_db()
    tag = uuid4().hex[:8]
    sid_a1 = f"chaos-a1-{tag}"
    sid_a2 = f"chaos-a2-{tag}"
    sid_b = f"chaos-b-{tag}"
    sid_c = f"chaos-c-{tag}"
    sid_d = f"chaos-d-{tag}"

    discourse_good_payload = json.dumps(
        {
            "latest_posts": [
                {
                    "id": 1001,
                    "topic_id": 501,
                    "topic_slug": "nul-byte-topic",
                    "post_number": 1,
                    "username": "alice\u0000nul",
                    "topic_title": "Chaos\u0000Title",
                    "cooked": "<p>Body text with\u0000embedded nul byte.</p>",
                    "created_at": "2026-12-10T10:00:00Z",
                }
            ]
        }
    ).encode("utf-8")

    hn_payload = json.dumps(
        {
            "nbPages": 1,
            "hits": [
                {
                    "objectID": "9001",
                    "story_id": 9001,
                    "author": "hn_chaos",
                    "created_at": "2026-12-10T10:00:00Z",
                    "title": "HN Chaos Story",
                    "comment_text": "<p>HN comment with\u0000nul byte.</p>",
                    "story_url": "https://example.com/story\u0000meta",
                }
            ],
        }
    ).encode("utf-8")

    discourse_broken_payload = json.dumps(
        {
            "latest_posts": [
                {
                    "id": 2001,
                    "topic_id": 601,
                    "topic_slug": "broken-nul-topic",
                    "post_number": 1,
                    "username": "bob_broken",
                    "topic_title": "Broken\u0000Quarantine\u0000Title",
                    "cooked": None,
                    "created_at": "2026-12-10T11:00:00Z",
                }
            ]
        }
    ).encode("utf-8")

    win1252_html_bytes = (
        b'<!DOCTYPE html><html lang="en"><body><main>'
        b'<article class="review-card" data-review-id="rev-901" data-product-slug="win1252">'
        b'<h3 class="review-title">Legacy \x93smart quotes\x94 title</h3>'
        b'<span class="author-name">win_user</span>'
        b'<time class="review-date" datetime="2026-12-10T12:00:00Z">Dec 10</time>'
        b'<a class="permalink" href="/reviews/rev-901">Link</a>'
        b'<div class="review-body"><p>Review with \x93smart quotes\x94 and stray '
        b"\xff\xfe bytes.</p></div>"
        b'<div class="star-rating" data-score="4.0">4.0</div>'
        b"</article></main></body></html>"
    )

    nul_html_bytes = (
        b'<!DOCTYPE html><html lang="en"><body><div class="broken-nul">'
        b"Literal\x00NUL\x00payload</div></body></html>"
    )

    def _on_get(path: str, query: str) -> tuple[int, dict[str, str], bytes]:
        params = parse_qs(query)
        if path == "/good/posts.json":
            if "before" in params:
                return 200, {"Content-Type": "application/json"}, b'{"latest_posts": []}'
            return 200, {"Content-Type": "application/json"}, discourse_good_payload
        if path == "/hn":
            return 200, {"Content-Type": "application/json"}, hn_payload
        if path == "/broken/posts.json":
            if "before" in params:
                return 200, {"Content-Type": "application/json"}, b'{"latest_posts": []}'
            return 200, {"Content-Type": "application/json"}, discourse_broken_payload
        if path == "/win1252.html":
            return 200, {"Content-Type": "text/html; charset=utf-8"}, win1252_html_bytes
        if path == "/nul.html":
            return 200, {"Content-Type": "text/html; charset=utf-8"}, nul_html_bytes
        return 404, {"Content-Type": "text/plain"}, b"not found"

    base_url = ""
    try:
        with _running_chaos_server(_on_get) as srv:
            base_url = srv.base_url
            cfg_path = _write_config(
                tmp_path / "chaos1.yaml",
                sources=[
                    {
                        "source_id": sid_a1,
                        "connector_type": "discourse",
                        "base_url": f"{base_url}/good",
                    },
                    {
                        "source_id": sid_a2,
                        "connector_type": "hacker_news",
                        "base_url": f"{base_url}/hn",
                    },
                    {
                        "source_id": sid_b,
                        "connector_type": "discourse",
                        "base_url": f"{base_url}/broken",
                    },
                    {
                        "source_id": sid_c,
                        "connector_type": "static_html",
                        "base_url": f"{base_url}/win1252.html",
                    },
                    {
                        "source_id": sid_d,
                        "connector_type": "static_html",
                        "base_url": f"{base_url}/nul.html",
                    },
                ],
            )

            res_a1 = _run_cli(["run", "--config", str(cfg_path), "--source", sid_a1])
            res_a2 = _run_cli(["run", "--config", str(cfg_path), "--source", sid_a2])
            res_b = _run_cli(["run", "--config", str(cfg_path), "--source", sid_b])
            res_c = _run_cli(["run", "--config", str(cfg_path), "--source", sid_c])
            res_d = _run_cli(["run", "--config", str(cfg_path), "--source", sid_d])

            failures: list[str] = []

            with psycopg.connect(_TEST_DB_URL) as conn, conn.cursor() as cur:
                # Inspect A1 (Discourse TEXT NUL bytes)
                cur.execute(
                    "SELECT status, error_message FROM scrape_runs "
                    "WHERE source_id = %s ORDER BY started_at DESC LIMIT 1",
                    (sid_a1,),
                )
                run_a1_row = cur.fetchone()
                cur.execute(
                    "SELECT external_id, author_handle, title, body, raw_meta::text "
                    "FROM mentions WHERE source_id = %s",
                    (sid_a1,),
                )
                mentions_a1 = cur.fetchall()
                print(f"\n[Test 1 A1] rc={res_a1.returncode} run={run_a1_row} rows={mentions_a1}")
                a1_has_nul = any(
                    isinstance(col, str) and "\x00" in col for row in mentions_a1 for col in row
                )
                if res_a1.returncode != 0 or len(mentions_a1) != 1 or a1_has_nul:
                    failures.append(
                        f"A1 (Discourse TEXT NUL) failed: rc={res_a1.returncode}, "
                        f"scrape_run={run_a1_row}, mentions={mentions_a1}\n"
                        f"STDOUT: {res_a1.stdout}\nSTDERR: {res_a1.stderr}"
                    )

                # Inspect A2 (HN JSONB raw_meta + TEXT NUL bytes)
                cur.execute(
                    "SELECT status, error_message FROM scrape_runs "
                    "WHERE source_id = %s ORDER BY started_at DESC LIMIT 1",
                    (sid_a2,),
                )
                run_a2_row = cur.fetchone()
                cur.execute(
                    "SELECT external_id, author_handle, title, body, raw_meta::text "
                    "FROM mentions WHERE source_id = %s",
                    (sid_a2,),
                )
                mentions_a2 = cur.fetchall()
                print(f"[Test 1 A2] rc={res_a2.returncode} run={run_a2_row} rows={mentions_a2}")
                a2_has_nul = any(
                    isinstance(col, str) and "\x00" in col for row in mentions_a2 for col in row
                )
                if res_a2.returncode != 0 or len(mentions_a2) != 1 or a2_has_nul:
                    failures.append(
                        f"A2 (HN JSONB+TEXT NUL) failed: rc={res_a2.returncode}, "
                        f"scrape_run={run_a2_row}, mentions={mentions_a2}\n"
                        f"STDOUT: {res_a2.stdout}\nSTDERR: {res_a2.stderr}"
                    )

                # Inspect B (Discourse broken contract -> quarantine with JSON NUL bytes)
                cur.execute(
                    "SELECT status, error_message FROM scrape_runs "
                    "WHERE source_id = %s ORDER BY started_at DESC LIMIT 1",
                    (sid_b,),
                )
                run_b_row = cur.fetchone()
                cur.execute(
                    "SELECT status, item_count, jsonb_array_length(sample_mentions), "
                    "raw_payload, dom_snippet, sample_mentions::text "
                    "FROM quarantined_batches WHERE source_id = %s",
                    (sid_b,),
                )
                qb_b_rows = cur.fetchall()
                print(f"[Test 1 B ] rc={res_b.returncode} run={run_b_row} qb_len={len(qb_b_rows)}")
                b_has_nul = any(
                    isinstance(col, str) and "\x00" in col for row in qb_b_rows for col in row[3:]
                )
                if (
                    res_b.returncode != 1
                    or run_b_row is None
                    or run_b_row[0] != "quarantined"
                    or len(qb_b_rows) != 1
                    or qb_b_rows[0][2] < 1
                    or not qb_b_rows[0][3]
                    or not qb_b_rows[0][4]
                    or b_has_nul
                ):
                    failures.append(
                        f"B (Quarantine NUL) failed: rc={res_b.returncode}, "
                        f"scrape_run={run_b_row}, quarantined_batches={qb_b_rows}\n"
                        f"STDOUT: {res_b.stdout}\nSTDERR: {res_b.stderr}"
                    )

                # Inspect C (win-1252 / invalid UTF-8 bytes)
                cur.execute(
                    "SELECT status, error_message FROM scrape_runs "
                    "WHERE source_id = %s ORDER BY started_at DESC LIMIT 1",
                    (sid_c,),
                )
                run_c_row = cur.fetchone()
                cur.execute(
                    "SELECT external_id, author_handle, title, body, raw_meta::text "
                    "FROM mentions WHERE source_id = %s",
                    (sid_c,),
                )
                mentions_c = cur.fetchall()
                print(f"[Test 1 C ] rc={res_c.returncode} run={run_c_row} rows={mentions_c}")
                c_has_nul = any(
                    isinstance(col, str) and "\x00" in col for row in mentions_c for col in row
                )
                if res_c.returncode != 0 or len(mentions_c) != 1 or c_has_nul:
                    failures.append(
                        f"C (Win-1252 invalid UTF-8) failed: rc={res_c.returncode}, "
                        f"scrape_run={run_c_row}, mentions={mentions_c}\n"
                        f"STDOUT: {res_c.stdout}\nSTDERR: {res_c.stderr}"
                    )

                # Inspect D (Static HTML literal 0x00 bytes -> quarantine TEXT sanitization)
                cur.execute(
                    "SELECT status, error_message FROM scrape_runs "
                    "WHERE source_id = %s ORDER BY started_at DESC LIMIT 1",
                    (sid_d,),
                )
                run_d_row = cur.fetchone()
                cur.execute(
                    "SELECT status, raw_payload, dom_snippet, sample_mentions::text "
                    "FROM quarantined_batches WHERE source_id = %s",
                    (sid_d,),
                )
                qb_d_rows = cur.fetchall()
                print(f"[Test 1 D ] rc={res_d.returncode} run={run_d_row} qb={qb_d_rows}")
                d_has_nul = any(
                    isinstance(col, str) and "\x00" in col for row in qb_d_rows for col in row[1:]
                )
                if (
                    res_d.returncode != 1
                    or run_d_row is None
                    or run_d_row[0] != "quarantined"
                    or len(qb_d_rows) != 1
                    or not qb_d_rows[0][1]
                    or not qb_d_rows[0][2]
                    or "LiteralNULpayload" not in qb_d_rows[0][1]
                    or "LiteralNULpayload" not in qb_d_rows[0][2]
                    or d_has_nul
                ):
                    failures.append(
                        f"D (Static HTML literal NUL) failed: rc={res_d.returncode}, "
                        f"scrape_run={run_d_row}, quarantined_batches={qb_d_rows}\n"
                        f"STDOUT: {res_d.stdout}\nSTDERR: {res_d.stderr}"
                    )

            if failures:
                pytest.fail("\n\n".join(failures))
    finally:
        _cleanup_sources([sid_a1, sid_a2, sid_b, sid_c, sid_d], cache_url_prefix=base_url or None)


@pytest.mark.skipif(
    not (_TEST_DB_URL and _RUN_LIVE_LLM_SMOKE and _LLM_BASE_URL and _LLM_MODEL),
    reason="Requires TEST_DATABASE_URL, RUN_LIVE_LLM_SMOKE=1, FARAMIR_LLM_BASE_URL, "
    "FARAMIR_LLM_MODEL",
)
def test_chaos_live_llm_heal_and_replay(tmp_path: Path) -> None:
    _migrate_db()
    source_id = f"chaos-llm-{uuid4().hex[:8]}"

    def _on_get(path: str, _query: str) -> tuple[int, dict[str, str], bytes]:
        if path == "/directory":
            return (
                200,
                {"Content-Type": "text/html; charset=utf-8"},
                _MUTATED_REVIEWS_HTML.encode("utf-8"),
            )
        return 404, {"Content-Type": "text/plain"}, b"not found"

    base_url = ""
    try:
        with _running_chaos_server(_on_get) as srv:
            base_url = srv.base_url
            cfg_path = _write_config(
                tmp_path / "chaos_llm.yaml",
                sources=[
                    {
                        "source_id": source_id,
                        "connector_type": "static_html",
                        "base_url": f"{base_url}/directory",
                    }
                ],
            )

            # Step 1: Default static_html selectors fail -> quarantine
            run_res = _run_cli(["run", "--config", str(cfg_path), "--source", source_id])
            assert run_res.returncode == 1, (
                f"Expected quarantine exit 1:\nSTDOUT: {run_res.stdout}\nSTDERR: {run_res.stderr}"
            )
            with psycopg.connect(_TEST_DB_URL) as conn, conn.cursor() as cur:
                cur.execute(
                    "SELECT status FROM quarantined_batches WHERE source_id = %s",
                    (source_id,),
                )
                qb_before = cur.fetchall()
                assert qb_before == [("pending_review",)]
                cur.execute("SELECT COUNT(*) FROM mentions WHERE source_id = %s", (source_id,))
                cnt_before = cur.fetchone()
                assert cnt_before is not None and cnt_before[0] == 0

            # Step 2: Live real LLM heal + replay
            heal_res = _run_cli(
                [
                    "heal",
                    "--config",
                    str(cfg_path),
                    "--source",
                    source_id,
                    "--use-llm",
                    "--replay",
                    "--fixtures-dir",
                    str(_FIXTURES_DIR),
                ],
                timeout=300.0,
            )

            with psycopg.connect(_TEST_DB_URL) as conn, conn.cursor() as cur:
                cur.execute(
                    "SELECT version, created_by, is_active, verified_at "
                    "FROM selector_versions WHERE source_id = %s ORDER BY id",
                    (source_id,),
                )
                sv_rows = cur.fetchall()
                cur.execute(
                    "SELECT batch_id, status, item_count, resolved_at "
                    "FROM quarantined_batches WHERE source_id = %s",
                    (source_id,),
                )
                qb_rows = cur.fetchall()
                cur.execute(
                    "SELECT external_id FROM mentions WHERE source_id = %s ORDER BY external_id",
                    (source_id,),
                )
                mention_ids = [r[0] for r in cur.fetchall()]

            active_rows = [r for r in sv_rows if r[2] is True]
            ok = (
                heal_res.returncode == 0
                and len(qb_rows) == 1
                and qb_rows[0][1] == "replayed"
                and len(active_rows) == 1
                and active_rows[0][1] == "self_heal_llm"
                and len(mention_ids) == 3
            )
            if not ok:
                pytest.fail(
                    "Live LLM heal + replay failed strict verification:\n"
                    f"returncode={heal_res.returncode}\n"
                    f"STDOUT:\n{heal_res.stdout}\n"
                    f"STDERR:\n{heal_res.stderr}\n"
                    f"selector_versions={sv_rows}\n"
                    f"quarantined_batches={qb_rows}\n"
                    f"mentions={mention_ids}"
                )
    finally:
        _cleanup_sources([source_id], cache_url_prefix=base_url or None)


@pytest.mark.skipif(not _TEST_DB_URL, reason="TEST_DATABASE_URL not set")
def test_chaos_schedule_run_on_start(tmp_path: Path) -> None:
    _migrate_db()
    source_id = f"chaos-sched-{uuid4().hex[:8]}"
    payload_html = _make_review_cards_html(2, start_id=301, slug="sched")

    def _on_get(path: str, _query: str) -> tuple[int, dict[str, str], bytes]:
        if path == "/reviews":
            return 200, {"Content-Type": "text/html; charset=utf-8"}, payload_html
        return 404, {"Content-Type": "text/plain"}, b"not found"

    base_url = ""
    proc: subprocess.Popen[str] | None = None
    try:
        with _running_chaos_server(_on_get) as srv:
            base_url = srv.base_url
            health_port = _find_free_local_port()
            cfg_path = _write_config(
                tmp_path / "chaos_sched.yaml",
                health_port=health_port,
                sources=[
                    {
                        "source_id": source_id,
                        "connector_type": "static_html",
                        "base_url": f"{base_url}/reviews",
                    }
                ],
            )

            cli_exe = _resolve_cli_exe()
            proc = subprocess.Popen(
                [
                    str(cli_exe),
                    "schedule",
                    "--config",
                    str(cfg_path),
                    "--health-host",
                    "127.0.0.1",
                    "--health-port",
                    str(health_port),
                    "--run-on-start",
                ],
                cwd=str(_REPO_ROOT),
                env=_build_env(),
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
            )

            health_url = f"http://127.0.0.1:{health_port}/health"
            deadline = time.monotonic() + 20.0
            health_ok = False
            last_health = ""
            while time.monotonic() < deadline:
                if proc.poll() is not None:
                    out, err = proc.communicate(timeout=5)
                    pytest.fail(
                        f"faramir schedule exited prematurely rc={proc.returncode}\n"
                        f"STDOUT:\n{out}\nSTDERR:\n{err}"
                    )
                try:
                    code, body = _http_get_raw(health_url, timeout=3.0)
                    last_health = f"{code}: {body}"
                    if code == 200:
                        parsed = json.loads(body)
                        if parsed.get("status") == "ok" and parsed.get("db") == "ok":
                            health_ok = True
                            break
                except OSError as exc:
                    last_health = str(exc)
                time.sleep(0.25)

            assert health_ok, f"/health never became 200 ok; last={last_health}"

            mention_deadline = time.monotonic() + 20.0
            mention_count = 0
            while time.monotonic() < mention_deadline:
                with psycopg.connect(_TEST_DB_URL) as conn, conn.cursor() as cur:
                    cur.execute(
                        "SELECT COUNT(*) FROM mentions WHERE source_id = %s",
                        (source_id,),
                    )
                    row = cur.fetchone()
                    mention_count = int(row[0]) if row else 0
                if mention_count == 2:
                    break
                time.sleep(0.25)

            assert mention_count == 2, (
                f"Expected 2 mentions from --run-on-start, got {mention_count}"
            )
            assert proc.poll() is None, "Scheduler process exited unexpectedly while idle"
    finally:
        if proc is not None and proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=5)
        _cleanup_sources([source_id], cache_url_prefix=base_url or None)


@pytest.mark.skipif(
    not (_TEST_DB_URL and _RUN_LIVE_SMOKE),
    reason="Requires TEST_DATABASE_URL and RUN_LIVE_SMOKE=1",
)
def test_chaos_live_public_python_org_blogs(tmp_path: Path) -> None:
    _migrate_db()
    source_id = f"chaos-pyorg-{uuid4().hex[:8]}"
    selectors_path = tmp_path / "python_org_selectors.yaml"
    contract_path = tmp_path / "python_org_contract.yaml"
    selectors_path.write_text(_PYTHON_ORG_SELECTORS_YAML, encoding="utf-8")
    contract_path.write_text(_PYTHON_ORG_CONTRACT_YAML, encoding="utf-8")

    cfg_path = _write_config(
        tmp_path / "chaos_pyorg.yaml",
        default_rate_limit_seconds=1.0,
        sources=[
            {
                "source_id": source_id,
                "connector_type": "static_html",
                "base_url": "https://www.python.org/blogs/",
                "selector_path": str(selectors_path),
                "contract_path": str(contract_path),
            }
        ],
    )

    try:
        run_1 = _run_cli(["run", "--config", str(cfg_path), "--source", source_id], timeout=60.0)
        assert run_1.returncode == 0, (
            f"Live python.org run 1 failed:\nSTDOUT: {run_1.stdout}\nSTDERR: {run_1.stderr}"
        )
        with psycopg.connect(_TEST_DB_URL) as conn, conn.cursor() as cur:
            cur.execute(
                "SELECT external_id, updated_at FROM mentions WHERE source_id = %s",
                (source_id,),
            )
            snap_1 = {str(r[0]): r[1] for r in cur.fetchall()}
        count_1 = len(snap_1)
        print(f"\n[Test 3b] python.org/blogs run 1 inserted {count_1} mentions")
        assert count_1 >= 3, f"Expected >= 3 mentions from python.org/blogs/, got {count_1}"

        run_2 = _run_cli(["run", "--config", str(cfg_path), "--source", source_id], timeout=60.0)
        assert run_2.returncode == 0, (
            f"Live python.org run 2 failed:\nSTDOUT: {run_2.stdout}\nSTDERR: {run_2.stderr}"
        )
        with psycopg.connect(_TEST_DB_URL) as conn, conn.cursor() as cur:
            cur.execute(
                "SELECT external_id, updated_at FROM mentions WHERE source_id = %s",
                (source_id,),
            )
            snap_2 = {str(r[0]): r[1] for r in cur.fetchall()}
            cur.execute(
                "SELECT status, items_upserted, items_deduped FROM scrape_runs "
                "WHERE source_id = %s ORDER BY started_at DESC LIMIT 1",
                (source_id,),
            )
            latest_run = cur.fetchone()
        count_2 = len(snap_2)
        print(f"[Test 3b] python.org/blogs run 2 total={count_2} latest_run={latest_run}")
        assert latest_run is not None and latest_run[0] == "succeeded"
        assert count_2 == count_1, f"Expected 0 duplicates on re-run: {count_1} -> {count_2}"
        assert snap_2 == snap_1, f"Expected unchanged updated_at timestamps: {snap_1} != {snap_2}"
    finally:
        _cleanup_sources([source_id], cache_url_prefix="https://www.python.org/blogs")


def _wait_for_docker_pg(container_name: str, db_url: str, *, timeout: float = 35.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        ready = subprocess.run(
            [
                "docker",
                "exec",
                container_name,
                "pg_isready",
                "-U",
                "faramir",
                "-d",
                "faramir_chaos",
            ],
            capture_output=True,
            text=True,
            check=False,
            timeout=10,
        )
        if ready.returncode == 0:
            try:
                with psycopg.connect(db_url, connect_timeout=3) as conn, conn.cursor() as cur:
                    cur.execute("SELECT 1")
                    cur.fetchone()
                return
            except Exception:
                pass
        time.sleep(0.5)
    raise TimeoutError(f"Timed out waiting for PostgreSQL container {container_name}")


@pytest.mark.skipif(not _RUN_DOCKER_CHAOS, reason="RUN_DOCKER_CHAOS!=1")
def test_chaos_postgres_crash_and_recovery_while_scheduler_stays_up(tmp_path: Path) -> None:
    container_name = "faramir-stagec-pg"
    pg_password = "chaos_secret_pw_9981"
    pg_port = _find_free_local_port()
    health_port = _find_free_local_port()
    db_url = f"postgresql://faramir:{pg_password}@127.0.0.1:{pg_port}/faramir_chaos"
    source_id = f"chaos-pg-{uuid4().hex[:8]}"
    proc: subprocess.Popen[str] | None = None

    subprocess.run(
        ["docker", "rm", "-f", container_name],
        capture_output=True,
        text=True,
        check=False,
        timeout=20,
    )

    try:
        start_res = subprocess.run(
            [
                "docker",
                "run",
                "-d",
                "--name",
                container_name,
                "-e",
                "POSTGRES_USER=faramir",
                "-e",
                f"POSTGRES_PASSWORD={pg_password}",
                "-e",
                "POSTGRES_DB=faramir_chaos",
                "-p",
                f"127.0.0.1:{pg_port}:5432",
                "postgres:16-alpine",
            ],
            capture_output=True,
            text=True,
            check=False,
            timeout=60,
        )
        assert start_res.returncode == 0, (
            f"docker run failed:\nSTDOUT: {start_res.stdout}\nSTDERR: {start_res.stderr}"
        )

        _wait_for_docker_pg(container_name, db_url)
        _migrate_db(database_url=db_url)

        cfg_path = _write_config(
            tmp_path / "chaos_docker_pg.yaml",
            health_port=health_port,
            schedule_interval_minutes=60,
            sources=[
                {
                    "source_id": source_id,
                    "connector_type": "static_html",
                    "base_url": "http://127.0.0.1:9/unused",
                }
            ],
        )

        cli_exe = _resolve_cli_exe()
        proc = subprocess.Popen(
            [
                str(cli_exe),
                "schedule",
                "--config",
                str(cfg_path),
                "--health-host",
                "127.0.0.1",
                "--health-port",
                str(health_port),
            ],
            cwd=str(_REPO_ROOT),
            env=_build_env(database_url=db_url),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )

        health_url = f"http://127.0.0.1:{health_port}/health"

        # Step 1: Healthy baseline
        deadline = time.monotonic() + 20.0
        healthy = False
        last_probe = ""
        while time.monotonic() < deadline:
            if proc.poll() is not None:
                out, err = proc.communicate(timeout=5)
                pytest.fail(
                    f"Scheduler died during startup rc={proc.returncode}\n"
                    f"STDOUT:\n{out}\nSTDERR:\n{err}"
                )
            try:
                code, body = _http_get_raw(health_url, timeout=5.0)
                last_probe = f"{code}: {body}"
                if code == 200:
                    data = json.loads(body)
                    if data.get("status") == "ok" and data.get("db") == "ok":
                        healthy = True
                        break
            except OSError as exc:
                last_probe = str(exc)
            time.sleep(0.25)
        assert healthy, f"Step 1 baseline /health did not become 200 ok; last={last_probe}"

        # Step 2: Stop Postgres while scheduler stays running
        stop_res = subprocess.run(
            ["docker", "stop", container_name],
            capture_output=True,
            text=True,
            check=False,
            timeout=30,
        )
        assert stop_res.returncode == 0, f"docker stop failed: {stop_res.stderr}"

        t0 = time.monotonic()
        outage_code, outage_body = _http_get_raw(health_url, timeout=35.0)
        outage_latency = time.monotonic() - t0
        print(
            f"\n[Test 4] Outage /health: status={outage_code}, "
            f"latency={outage_latency:.3f}s, body={outage_body}"
        )
        outage_data = json.loads(outage_body)
        assert outage_code == 503, (
            f"Expected 503 during DB outage, got {outage_code}: {outage_body}"
        )
        assert outage_data.get("status") == "degraded"
        assert outage_data.get("db") == "error"
        assert pg_password not in outage_body
        assert "postgresql://" not in outage_body
        assert "postgres://" not in outage_body
        assert proc.poll() is None, "Worker process crashed during Postgres outage"

        # Step 3: Restart Postgres and verify psycopg_pool auto-recovers
        restart_res = subprocess.run(
            ["docker", "start", container_name],
            capture_output=True,
            text=True,
            check=False,
            timeout=30,
        )
        assert restart_res.returncode == 0, f"docker start failed: {restart_res.stderr}"

        _wait_for_docker_pg(container_name, db_url)

        rec_start = time.monotonic()
        rec_deadline = rec_start + 45.0
        attempts = 0
        recovered = False
        attempt_log: list[str] = []
        while time.monotonic() < rec_deadline:
            attempts += 1
            probe_t0 = time.monotonic()
            code, body = _http_get_raw(health_url, timeout=20.0)
            probe_dt = time.monotonic() - probe_t0
            attempt_log.append(f"attempt={attempts} code={code} dt={probe_dt:.3f}s body={body}")
            if code == 200:
                parsed = json.loads(body)
                if parsed.get("status") == "ok" and parsed.get("db") == "ok":
                    recovered = True
                    break
            time.sleep(0.5)
        rec_latency = time.monotonic() - rec_start
        print(
            f"[Test 4] Recovery /health: recovered={recovered}, attempts={attempts}, "
            f"total_latency={rec_latency:.3f}s\n  " + "\n  ".join(attempt_log)
        )
        assert recovered, (
            "Pool did not auto-recover within 45s after pg_isready:\n" + "\n".join(attempt_log)
        )
        assert proc.poll() is None, "Worker process exited during recovery"
    finally:
        if proc is not None and proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=5)
        subprocess.run(
            ["docker", "rm", "-f", container_name],
            capture_output=True,
            text=True,
            check=False,
            timeout=20,
        )


@pytest.mark.skipif(not _TEST_DB_URL, reason="TEST_DATABASE_URL not set")
def test_chaos_giant_chunked_oom_guard_and_redirect_traps(tmp_path: Path) -> None:
    _migrate_db()
    tag = uuid4().hex[:8]
    sid_giant = f"chaos-giant-{tag}"
    sid_loop = f"chaos-loop-{tag}"
    sid_evil = f"chaos-evil-{tag}"

    total_target = max(15 * 1024 * 1024, _MAX_RESPONSE_BYTES + 5 * 1024 * 1024)
    chunk_payload = b"x" * 65_536
    giant_lock = threading.Lock()
    giant_stats = {"bytes_sent": 0, "disconnects": 0}

    class _GiantHttp11Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, format: str, *args: object) -> None:
            return None

        def do_GET(self) -> None:  # noqa: N802
            path = urlsplit(self.path).path
            if path == "/robots.txt":
                self.send_response(200)
                self.send_header("Content-Type", "text/plain")
                self.send_header("Content-Length", str(len(_ROBOTS_ALLOW_ALL)))
                self.send_header("Connection", "close")
                self.end_headers()
                self.close_connection = True
                self.wfile.write(_ROBOTS_ALLOW_ALL)
                return

            if path == "/giant":
                self.send_response(200)
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.send_header("Transfer-Encoding", "chunked")
                self.send_header("Connection", "close")
                self.end_headers()
                self.close_connection = True

                sent_here = 0
                try:
                    while sent_here < total_target:
                        remaining = total_target - sent_here
                        piece = (
                            chunk_payload if remaining >= len(chunk_payload) else b"x" * remaining
                        )
                        frame = f"{len(piece):x}\r\n".encode("ascii") + piece + b"\r\n"
                        self.wfile.write(frame)
                        self.wfile.flush()
                        sent_here += len(piece)
                        with giant_lock:
                            giant_stats["bytes_sent"] = sent_here
                    self.wfile.write(b"0\r\n\r\n")
                    self.wfile.flush()
                except (BrokenPipeError, ConnectionResetError, OSError):
                    with giant_lock:
                        giant_stats["disconnects"] += 1
                return

            self.send_response(404)
            self.send_header("Content-Type", "text/plain")
            self.send_header("Content-Length", "9")
            self.send_header("Connection", "close")
            self.end_headers()
            self.close_connection = True
            self.wfile.write(b"not found")

    trap_lock = threading.Lock()
    trap_hits: list[str] = []

    def _on_trap_get(path: str, _query: str) -> tuple[int, dict[str, str], bytes]:
        with trap_lock:
            trap_hits.append(path)
        if path == "/loop-a":
            return 302, {"Location": "/loop-b"}, b""
        if path == "/loop-b":
            return 302, {"Location": "/loop-a"}, b""
        if path == "/evil-redirect":
            return 302, {"Location": "file:///etc/passwd"}, b""
        return 404, {"Content-Type": "text/plain"}, b"not found"

    giant_base = ""
    trap_base = ""
    try:
        with (
            _running_custom_handler_server(_GiantHttp11Handler) as giant_url,
            _running_chaos_server(_on_trap_get) as trap_srv,
        ):
            giant_base = giant_url
            trap_base = trap_srv.base_url
            cfg_path = _write_config(
                tmp_path / "chaos5a.yaml",
                sources=[
                    {
                        "source_id": sid_giant,
                        "connector_type": "static_html",
                        "base_url": f"{giant_base}/giant",
                    },
                    {
                        "source_id": sid_loop,
                        "connector_type": "static_html",
                        "base_url": f"{trap_base}/loop-a",
                    },
                    {
                        "source_id": sid_evil,
                        "connector_type": "static_html",
                        "base_url": f"{trap_base}/evil-redirect",
                    },
                ],
            )

            res_giant = _run_cli(["run", "--config", str(cfg_path), "--source", sid_giant])
            res_loop = _run_cli(["run", "--config", str(cfg_path), "--source", sid_loop])
            res_evil = _run_cli(["run", "--config", str(cfg_path), "--source", sid_evil])

            with giant_lock:
                bytes_sent = giant_stats["bytes_sent"]
                disconnects = giant_stats["disconnects"]
            with trap_lock:
                loop_reqs = [p for p in trap_hits if p in {"/loop-a", "/loop-b"}]

            print(
                f"\n[Test 5a] /giant bytes_sent={bytes_sent} / total_target={total_target} "
                f"(max_response_bytes={_MAX_RESPONSE_BYTES}, disconnects={disconnects}); "
                f"/loop requests={len(loop_reqs)}"
            )

            with psycopg.connect(_TEST_DB_URL) as conn, conn.cursor() as cur:
                cur.execute(
                    "SELECT status, error_message FROM scrape_runs "
                    "WHERE source_id = %s ORDER BY started_at DESC LIMIT 1",
                    (sid_giant,),
                )
                giant_run = cur.fetchone()
                cur.execute(
                    "SELECT status, error_message FROM scrape_runs "
                    "WHERE source_id = %s ORDER BY started_at DESC LIMIT 1",
                    (sid_loop,),
                )
                loop_run = cur.fetchone()
                cur.execute(
                    "SELECT status, error_message FROM scrape_runs "
                    "WHERE source_id = %s ORDER BY started_at DESC LIMIT 1",
                    (sid_evil,),
                )
                evil_run = cur.fetchone()
                cur.execute("SELECT COUNT(*) FROM mentions WHERE source_id = %s", (sid_evil,))
                evil_mentions = cur.fetchone()

            assert res_giant.returncode == 1
            assert giant_run is not None and giant_run[0] == "failed", f"giant_run={giant_run}"
            assert 0 < bytes_sent < total_target, (
                f"Expected mid-stream cutoff: bytes_sent={bytes_sent}, total_target={total_target}"
            )

            assert res_loop.returncode == 1
            assert loop_run is not None and loop_run[0] == "failed", f"loop_run={loop_run}"
            assert 1 <= len(loop_reqs) <= 6, f"Expected <=6 redirect loop hits, got {loop_reqs}"

            assert res_evil.returncode == 1
            assert evil_run is not None and evil_run[0] == "failed", f"evil_run={evil_run}"
            assert evil_mentions is not None and evil_mentions[0] == 0
            assert "root:" not in str(evil_run[1] or "")
    finally:
        _cleanup_sources([sid_giant, sid_loop, sid_evil], cache_url_prefix=giant_base or None)
        if trap_base:
            _cleanup_sources([], cache_url_prefix=trap_base)


@pytest.mark.skipif(not _TEST_DB_URL, reason="TEST_DATABASE_URL not set")
def test_chaos_weird_retry_after_and_slow_loris_timeout(tmp_path: Path) -> None:
    _migrate_db()
    tag = uuid4().hex[:8]
    sid_retry = f"chaos-retry-{tag}"
    sid_slow = f"chaos-slow-{tag}"

    valid_html = _make_review_cards_html(1, start_id=701, slug="retry")
    retry_lock = threading.Lock()
    retry_state = {"calls": 0}
    slow_release = threading.Event()
    slow_calls = {"count": 0}

    class _HostileTimingHandler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: object) -> None:
            return None

        def _send_simple(self, code: int, headers: dict[str, str], body: bytes) -> None:
            self.send_response(code)
            for k, v in headers.items():
                self.send_header(k, v)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Connection", "close")
            self.end_headers()
            self.close_connection = True
            if body:
                self.wfile.write(body)

        def do_GET(self) -> None:  # noqa: N802
            path = urlsplit(self.path).path
            if path == "/robots.txt":
                self._send_simple(200, {"Content-Type": "text/plain"}, _ROBOTS_ALLOW_ALL)
                return

            if path == "/weird-retry":
                with retry_lock:
                    retry_state["calls"] += 1
                    call_num = retry_state["calls"]
                if call_num == 1:
                    self._send_simple(
                        429,
                        {"Content-Type": "text/plain", "Retry-After": "-10"},
                        b"rate limited negative",
                    )
                    return
                if call_num == 2:
                    soon = datetime.now(UTC) + timedelta(seconds=1)
                    http_date = format_datetime(soon, usegmt=True)
                    self._send_simple(
                        429,
                        {"Content-Type": "text/plain", "Retry-After": http_date},
                        b"rate limited http-date",
                    )
                    return
                if call_num == 3:
                    self._send_simple(
                        429,
                        {"Content-Type": "text/plain", "Retry-After": "99999"},
                        b"rate limited huge",
                    )
                    return
                self._send_simple(200, {"Content-Type": "text/html; charset=utf-8"}, valid_html)
                return

            if path == "/slow-loris":
                with retry_lock:
                    slow_calls["count"] += 1
                self.send_response(200)
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.send_header("Content-Length", "4096")
                self.send_header("Connection", "close")
                self.end_headers()
                self.close_connection = True
                try:
                    self.wfile.flush()
                except OSError:
                    return
                slow_release.wait(timeout=300.0)
                return

            self._send_simple(404, {"Content-Type": "text/plain"}, b"not found")

    base_url = ""
    try:
        with _running_custom_handler_server(_HostileTimingHandler) as srv_url:
            base_url = srv_url
            cfg_path = _write_config(
                tmp_path / "chaos5b.yaml",
                sources=[
                    {
                        "source_id": sid_retry,
                        "connector_type": "static_html",
                        "base_url": f"{base_url}/weird-retry",
                    },
                    {
                        "source_id": sid_slow,
                        "connector_type": "static_html",
                        "base_url": f"{base_url}/slow-loris",
                    },
                ],
            )

            retry_timeout = _MAX_BACKOFF_SECONDS + 35.0
            t0 = time.monotonic()
            res_retry = _run_cli(
                ["run", "--config", str(cfg_path), "--source", sid_retry],
                timeout=retry_timeout,
            )
            retry_elapsed = time.monotonic() - t0
            print(
                f"\n[Test 5b] /weird-retry rc={res_retry.returncode} "
                f"elapsed={retry_elapsed:.2f}s calls={retry_state['calls']}"
            )

            slow_timeout = (
                (_MAX_RETRIES + 1) * _HTTP_READ_TIMEOUT_SECONDS
                + _SLOW_LORIS_BACKOFF_BUDGET_SECONDS
                + 15.0
            )
            t1 = time.monotonic()
            res_slow = _run_cli(
                ["run", "--config", str(cfg_path), "--source", sid_slow],
                timeout=slow_timeout,
            )
            slow_elapsed = time.monotonic() - t1
            print(
                f"[Test 5b] /slow-loris rc={res_slow.returncode} "
                f"elapsed={slow_elapsed:.2f}s calls={slow_calls['count']}"
            )

            with psycopg.connect(_TEST_DB_URL) as conn, conn.cursor() as cur:
                cur.execute(
                    "SELECT status, error_message FROM scrape_runs "
                    "WHERE source_id = %s ORDER BY started_at DESC LIMIT 1",
                    (sid_retry,),
                )
                retry_run = cur.fetchone()
                cur.execute("SELECT COUNT(*) FROM mentions WHERE source_id = %s", (sid_retry,))
                retry_mentions = cur.fetchone()
                cur.execute(
                    "SELECT status, error_message FROM scrape_runs "
                    "WHERE source_id = %s ORDER BY started_at DESC LIMIT 1",
                    (sid_slow,),
                )
                slow_run = cur.fetchone()

            assert res_retry.returncode == 0, (
                f"/weird-retry failed:\nSTDOUT: {res_retry.stdout}\nSTDERR: {res_retry.stderr}"
            )
            assert retry_run is not None and retry_run[0] == "succeeded"
            assert retry_mentions is not None and retry_mentions[0] == 1
            assert retry_state["calls"] == 4

            assert res_slow.returncode == 1
            assert slow_run is not None and slow_run[0] == "failed", f"slow_run={slow_run}"
    finally:
        slow_release.set()
        _cleanup_sources([sid_retry, sid_slow], cache_url_prefix=base_url or None)


@pytest.mark.skipif(not _TEST_DB_URL, reason="TEST_DATABASE_URL not set")
def test_chaos_oversized_truncated_quarantine_spy_llm_and_replay(tmp_path: Path) -> None:
    _migrate_db()
    tag = uuid4().hex[:8]
    sid_json = f"chaos-tjson-{tag}"
    sid_html = f"chaos-thtml-{tag}"

    payload_size = 410_000
    assert MAX_RAW_PAYLOAD_BYTES < payload_size < _MAX_RESPONSE_BYTES
    assert MAX_DOM_SNIPPET_BYTES < MAX_RAW_PAYLOAD_BYTES

    large_broken_json = json.dumps(
        {"padding": "J" * payload_size, "latest_posts": []}
    ).encode("utf-8")
    large_broken_html = (
        f"<!DOCTYPE html><html><body><div>{'H' * payload_size}</div></body></html>"
    ).encode()

    spy_lock = threading.Lock()
    spy_llm_requests = {"count": 0}

    def _on_get(path: str, _query: str) -> tuple[int, dict[str, str], bytes]:
        if path == "/trunc-json/posts.json":
            return 200, {"Content-Type": "application/json"}, large_broken_json
        if path == "/trunc-html":
            return 200, {"Content-Type": "text/html; charset=utf-8"}, large_broken_html
        return 404, {"Content-Type": "text/plain"}, b"not found"

    def _on_post(
        path: str,
        _query: str,
        _raw: bytes,
        _headers: dict[str, str],
    ) -> tuple[int, dict[str, str], bytes]:
        if path == "/v1/chat/completions":
            with spy_lock:
                spy_llm_requests["count"] += 1
            body = json.dumps(
                {"choices": [{"message": {"role": "assistant", "content": "{}"}}]}
            ).encode("utf-8")
            return 200, {"Content-Type": "application/json"}, body
        return 404, {"Content-Type": "text/plain"}, b"not found"

    base_url = ""
    try:
        with _running_chaos_server(_on_get, _on_post) as srv:
            base_url = srv.base_url
            cfg_path = _write_config(
                tmp_path / "chaos5c.yaml",
                sources=[
                    {
                        "source_id": sid_json,
                        "connector_type": "discourse",
                        "base_url": f"{base_url}/trunc-json",
                    },
                    {
                        "source_id": sid_html,
                        "connector_type": "static_html",
                        "base_url": f"{base_url}/trunc-html",
                    },
                ],
            )

            res_json = _run_cli(["run", "--config", str(cfg_path), "--source", sid_json])
            res_html = _run_cli(["run", "--config", str(cfg_path), "--source", sid_html])
            assert res_json.returncode == 1, (
                f"Expected trunc-json quarantine exit 1:\n{res_json.stdout}\n{res_json.stderr}"
            )
            assert res_html.returncode == 1, (
                f"Expected trunc-html quarantine exit 1:\n{res_html.stdout}\n{res_html.stderr}"
            )

            with psycopg.connect(_TEST_DB_URL) as conn, conn.cursor() as cur:
                for sid in (sid_json, sid_html):
                    cur.execute(
                        "SELECT status, octet_length(raw_payload), raw_payload_truncated, "
                        "octet_length(dom_snippet) FROM quarantined_batches WHERE source_id = %s",
                        (sid,),
                    )
                    rows = cur.fetchall()
                    assert len(rows) == 1, f"{sid} expected 1 quarantine row, got {rows}"
                    status, raw_len, is_trunc, dom_len = rows[0]
                    print(
                        f"\n[Test 5c] {sid}: status={status}, raw_len={raw_len}, "
                        f"truncated={is_trunc}, dom_len={dom_len}"
                    )
                    assert status == "pending_review"
                    assert raw_len <= MAX_RAW_PAYLOAD_BYTES
                    assert is_trunc is True
                    assert dom_len <= MAX_DOM_SNIPPET_BYTES

            # Heal truncated JSON with spy LLM -> must short-circuit with 0 LLM requests
            heal_res = _run_cli(
                [
                    "heal",
                    "--config",
                    str(cfg_path),
                    "--use-llm",
                    "--source",
                    sid_json,
                    "--fixtures-dir",
                    str(_FIXTURES_DIR),
                ],
                env_overrides={
                    "FARAMIR_LLM_BASE_URL": f"{base_url}/v1",
                    "FARAMIR_LLM_MODEL": "spy-model",
                    "FARAMIR_LLM_API_KEY": "sk-spy",
                },
            )
            print(
                f"[Test 5c] heal trunc-json rc={heal_res.returncode} "
                f"spy_llm_requests={spy_llm_requests['count']}\n"
                f"STDOUT: {heal_res.stdout.strip()}"
            )
            assert spy_llm_requests["count"] == 0, (
                f"Expected 0 spy LLM calls on truncated JSON, got {spy_llm_requests['count']}"
            )
            with psycopg.connect(_TEST_DB_URL) as conn, conn.cursor() as cur:
                cur.execute(
                    "SELECT status FROM quarantined_batches WHERE source_id = %s",
                    (sid_json,),
                )
                row = cur.fetchone()
                assert row == ("pending_review",)

            # Default replay on truncated HTML must refuse ingestion
            replay_res = _run_cli(
                [
                    "replay",
                    "--config",
                    str(cfg_path),
                    "--status",
                    "pending_review",
                    "--source",
                    sid_html,
                ]
            )
            print(
                f"[Test 5c] replay trunc-html rc={replay_res.returncode}\n"
                f"STDOUT: {replay_res.stdout.strip()}"
            )
            assert replay_res.returncode == 1
            with psycopg.connect(_TEST_DB_URL) as conn, conn.cursor() as cur:
                cur.execute("SELECT COUNT(*) FROM mentions WHERE source_id = %s", (sid_html,))
                m_row = cur.fetchone()
                assert m_row is not None and m_row[0] == 0
                cur.execute(
                    "SELECT status FROM quarantined_batches WHERE source_id = %s",
                    (sid_html,),
                )
                qb_row = cur.fetchone()
                assert qb_row == ("pending_review",)
    finally:
        _cleanup_sources([sid_json, sid_html], cache_url_prefix=base_url or None)


@pytest.mark.skipif(not _TEST_DB_URL, reason="TEST_DATABASE_URL not set")
def test_chaos_concurrent_three_way_run_race(tmp_path: Path) -> None:
    _migrate_db()
    source_id = f"chaos-race-{uuid4().hex[:8]}"
    feed_html = _make_review_cards_html(25, start_id=801, slug="race")
    barrier = threading.Barrier(3, timeout=15.0)
    barrier_info = {"broken": False, "arrivals": 0}
    lock = threading.Lock()

    def _on_get(path: str, _query: str) -> tuple[int, dict[str, str], bytes]:
        if path == "/race-feed":
            with lock:
                barrier_info["arrivals"] += 1
            try:
                barrier.wait()
            except threading.BrokenBarrierError:
                with lock:
                    barrier_info["broken"] = True
            return 200, {"Content-Type": "text/html; charset=utf-8"}, feed_html
        return 404, {"Content-Type": "text/plain"}, b"not found"

    base_url = ""
    try:
        with _running_chaos_server(_on_get) as srv:
            base_url = srv.base_url
            cfg_path = _write_config(
                tmp_path / "chaos5d.yaml",
                sources=[
                    {
                        "source_id": source_id,
                        "connector_type": "static_html",
                        "base_url": f"{base_url}/race-feed",
                    }
                ],
            )

            cli_exe = _resolve_cli_exe()
            env = _build_env()
            procs = [
                subprocess.Popen(
                    [str(cli_exe), "run", "--config", str(cfg_path), "--source", source_id],
                    cwd=str(_REPO_ROOT),
                    env=env,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                    text=True,
                )
                for _ in range(3)
            ]

            results: list[tuple[int, str, str]] = []
            for p in procs:
                out, err = p.communicate(timeout=60)
                results.append((int(p.returncode), out, err))

            print(
                f"\n[Test 5d] barrier_arrivals={barrier_info['arrivals']} "
                f"broken={barrier_info['broken']} "
                f"returncodes={[r[0] for r in results]}"
            )

            with psycopg.connect(_TEST_DB_URL) as conn, conn.cursor() as cur:
                cur.execute("SELECT COUNT(*) FROM mentions WHERE source_id = %s", (source_id,))
                m_row = cur.fetchone()
                mention_count = int(m_row[0]) if m_row else 0

                cur.execute(
                    "SELECT status, items_upserted, items_deduped, error_message "
                    "FROM scrape_runs WHERE source_id = %s ORDER BY started_at",
                    (source_id,),
                )
                run_rows = cur.fetchall()

                cur.execute(
                    "SELECT version, created_by, is_active "
                    "FROM selector_versions WHERE source_id = %s",
                    (source_id,),
                )
                sv_rows = cur.fetchall()

            bad_workers = [
                f"worker[{idx}] rc={rc}\nSTDOUT:\n{out}\nSTDERR:\n{err}"
                for idx, (rc, out, err) in enumerate(results)
                if rc != 0
            ]
            if bad_workers:
                pytest.fail(
                    "Concurrent 3-way race had worker failures:\n"
                    + "\n---\n".join(bad_workers)
                    + f"\nscrape_runs={run_rows}\nmentions={mention_count}\n"
                    + f"selector_versions={sv_rows}"
                )

            assert mention_count == 25, f"Expected 25 unique mentions, got {mention_count}"
            assert len(run_rows) == 3 and all(r[0] == "succeeded" for r in run_rows), (
                f"Expected 3 succeeded scrape_runs, got {run_rows}"
            )
            active_sv = [r for r in sv_rows if r[2] is True]
            assert len(active_sv) == 1, f"Expected 1 active selector_version, got {sv_rows}"
    finally:
        barrier.abort()
        _cleanup_sources([source_id], cache_url_prefix=base_url or None)
