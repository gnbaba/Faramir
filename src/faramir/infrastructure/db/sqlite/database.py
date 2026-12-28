from __future__ import annotations

import sqlite3
import threading
import weakref
from collections.abc import Iterable, Iterator
from contextlib import contextmanager, suppress
from datetime import UTC, datetime
from pathlib import Path
from types import TracebackType
from typing import Any, Literal
from urllib.parse import urlsplit

from faramir.domain.models import ensure_utc

_UTC_FMT = "%Y-%m-%dT%H:%M:%S.%fZ"


def format_utc(value: datetime) -> str:
    """Serialize an aware datetime into a fixed 27-char lexicographically sortable UTC string."""
    return ensure_utc(value).strftime(_UTC_FMT)


def format_utc_opt(value: datetime | None) -> str | None:
    """Serialize an optional aware datetime into a fixed-width UTC string or None."""
    return format_utc(value) if value is not None else None


def utc_now_str() -> str:
    """Return the current UTC instant as a fixed 27-char microsecond ISO-8601 string."""
    return format_utc(datetime.now(UTC))


def parse_utc(value: str) -> datetime:
    """Parse a stored UTC ISO-8601 string back into an aware UTC datetime."""
    return ensure_utc(datetime.fromisoformat(value))


def parse_utc_opt(value: str | None) -> datetime | None:
    """Parse an optional stored UTC ISO-8601 string back into an aware UTC datetime."""
    return parse_utc(value) if value is not None else None


def parse_sqlite_url(database_url: str) -> Literal[":memory:"] | Path:
    """Parse and validate a sqlite:/// URL into ':memory:' or a filesystem Path."""
    if not database_url.startswith("sqlite:///"):
        raise ValueError("SQLite database_url must start with sqlite:///")
    if any(ord(ch) < 32 for ch in database_url):
        raise ValueError("SQLite database_url must not contain control characters")

    parsed = urlsplit(database_url)
    if parsed.scheme != "sqlite" or parsed.netloc:
        raise ValueError("SQLite database_url must not contain a host or credentials")
    if parsed.query or parsed.fragment:
        raise ValueError("SQLite database_url must not contain query parameters or fragments")

    raw_target = database_url[len("sqlite:///") :]
    if not raw_target.strip():
        raise ValueError("SQLite database_url must specify a file path or :memory:")
    if "?" in raw_target or "#" in raw_target:
        raise ValueError("SQLite database_url must not contain query parameters or fragments")
    if raw_target == ":memory:":
        return ":memory:"

    # Normalize /C:/... (e.g., from RFC 8089 file URI form) to C:/... on Windows.
    if (
        len(raw_target) >= 3
        and raw_target[0] == "/"
        and raw_target[1].isalpha()
        and raw_target[2] == ":"
    ):
        raw_target = raw_target[1:]

    return Path(raw_target)


class _SqliteCursor:
    """Context-managed sqlite3.Cursor wrapper compatible with psycopg cursor usage."""

    def __init__(self, cursor: sqlite3.Cursor) -> None:
        self._cursor = cursor

    def __enter__(self) -> _SqliteCursor:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        self.close()

    def execute(self, sql: str, params: Any = None) -> _SqliteCursor:
        if params is None:
            self._cursor.execute(sql)
        else:
            self._cursor.execute(sql, params)
        return self

    def executemany(self, sql: str, seq_of_params: Iterable[Any]) -> _SqliteCursor:
        self._cursor.executemany(sql, seq_of_params)
        return self

    def fetchone(self) -> tuple[Any, ...] | None:
        row = self._cursor.fetchone()
        return tuple(row) if row is not None else None

    def fetchmany(self, size: int = 1000) -> list[tuple[Any, ...]]:
        return [tuple(row) for row in self._cursor.fetchmany(size)]

    def fetchall(self) -> list[tuple[Any, ...]]:
        return [tuple(row) for row in self._cursor.fetchall()]

    @property
    def rowcount(self) -> int:
        return self._cursor.rowcount

    def close(self) -> None:
        self._cursor.close()


class _SqliteConnection:
    """Thin sqlite3.Connection wrapper exposing context-managed cursor() for ConnectionPoolLike."""

    def __init__(self, conn: sqlite3.Connection) -> None:
        self._conn = conn

    def cursor(self) -> _SqliteCursor:
        return _SqliteCursor(self._conn.cursor())

    def execute(self, sql: str, params: Any = None) -> _SqliteCursor:
        cur = self.cursor()
        return cur.execute(sql, params)

    def commit(self) -> None:
        self._conn.commit()

    def rollback(self) -> None:
        self._conn.rollback()

    def close(self) -> None:
        self._conn.close()


class _LockBox:
    """Weakly-referenceable holder for a per-file-path reentrant SQLite write lock."""

    __slots__ = ("lock", "__weakref__")

    def __init__(self) -> None:
        self.lock = threading.RLock()


_FILE_LOCKS_GUARD = threading.Lock()
_FILE_LOCKS: weakref.WeakValueDictionary[Path, _LockBox] = weakref.WeakValueDictionary()
_WAL_VERIFIED_PATHS: set[Path] = set()


def _get_file_lock_box(path: Path) -> _LockBox:
    resolved = path.resolve(strict=False)
    with _FILE_LOCKS_GUARD:
        box = _FILE_LOCKS.get(resolved)
        if box is None:
            box = _LockBox()
            _FILE_LOCKS[resolved] = box
        return box


def _is_wal_verified(path: Path) -> bool:
    resolved = path.resolve(strict=False)
    with _FILE_LOCKS_GUARD:
        return resolved in _WAL_VERIFIED_PATHS and path.is_file()


def _mark_wal_verified(path: Path) -> None:
    resolved = path.resolve(strict=False)
    with _FILE_LOCKS_GUARD:
        if len(_WAL_VERIFIED_PATHS) > 512:
            _WAL_VERIFIED_PATHS.clear()
        _WAL_VERIFIED_PATHS.add(resolved)


class SqliteDatabase:
    """Synchronous, thread-safe SQLite backend satisfying ConnectionPoolLike and ClosablePool."""

    def __init__(self, database_url: str, *, busy_timeout_ms: int = 15000) -> None:
        if busy_timeout_ms < 0:
            raise ValueError("busy_timeout_ms must be >= 0")
        self._database_url = database_url
        self._target: Literal[":memory:"] | Path = parse_sqlite_url(database_url)
        self._busy_timeout_ms = busy_timeout_ms
        self._timeout_seconds = max(1.0, busy_timeout_ms / 1000.0)
        self._lock_box: _LockBox | None = None
        if self._target == ":memory:":
            self._write_lock = threading.RLock()
        else:
            self._lock_box = _get_file_lock_box(self._target)
            self._write_lock = self._lock_box.lock
        self._conns_lock = threading.Lock()
        self._thread_conns: dict[int, sqlite3.Connection] = {}
        self._closed = False
        self._memory_conn: sqlite3.Connection | None = None

        if self._target == ":memory:":
            self._memory_conn = self._open_raw_connection()
        else:
            self._target.parent.mkdir(parents=True, exist_ok=True)
            if not _is_wal_verified(self._target):
                with self._write_lock:
                    if not _is_wal_verified(self._target):
                        init_conn = self._open_raw_connection()
                        try:
                            mode_row = init_conn.execute("PRAGMA journal_mode").fetchone()
                            current_mode = str(mode_row[0]).lower() if mode_row else ""
                            if current_mode != "wal":
                                init_conn.execute("PRAGMA journal_mode = WAL")
                        finally:
                            init_conn.close()
                        _mark_wal_verified(self._target)

    @property
    def target(self) -> Literal[":memory:"] | Path:
        """Return ':memory:' or the resolved filesystem Path for this SQLite database."""
        return self._target

    def _open_raw_connection(self) -> sqlite3.Connection:
        conn = sqlite3.connect(
            str(self._target),
            timeout=self._timeout_seconds,
            isolation_level=None,
            check_same_thread=False,
        )
        conn.execute(f"PRAGMA busy_timeout = {self._busy_timeout_ms}")
        conn.execute("PRAGMA foreign_keys = ON")
        conn.execute("PRAGMA synchronous = NORMAL")
        conn.execute("PRAGMA journal_size_limit = 67108864")
        return conn

    def _get_thread_connection(self) -> sqlite3.Connection:
        tid = threading.get_ident()
        with self._conns_lock:
            if self._closed:
                raise RuntimeError("SqliteDatabase is closed")
            existing = self._thread_conns.get(tid)
            if existing is not None:
                return existing
            conn = self._open_raw_connection()
            self._thread_conns[tid] = conn
            return conn

    @contextmanager
    def connection(self) -> Iterator[_SqliteConnection]:
        """Borrow a thread-local connection with context-managed cursor() support."""
        if self._target == ":memory:":
            with self._write_lock:
                if self._closed or self._memory_conn is None:
                    raise RuntimeError("SqliteDatabase is closed")
                yield _SqliteConnection(self._memory_conn)
            return

        raw_conn = self._get_thread_connection()
        yield _SqliteConnection(raw_conn)

    @contextmanager
    def transaction(self) -> Iterator[_SqliteConnection]:
        """Execute statements atomically inside a serialized BEGIN IMMEDIATE transaction."""
        with self._write_lock:
            if self._closed:
                raise RuntimeError("SqliteDatabase is closed")
            if self._target == ":memory:":
                if self._memory_conn is None:
                    raise RuntimeError("SqliteDatabase is closed")
                raw_conn = self._memory_conn
            else:
                raw_conn = self._get_thread_connection()

            conn = _SqliteConnection(raw_conn)
            started_tx = not raw_conn.in_transaction
            if started_tx:
                raw_conn.execute("BEGIN IMMEDIATE")
            try:
                yield conn
            except Exception:
                if started_tx and raw_conn.in_transaction:
                    raw_conn.execute("ROLLBACK")
                raise
            else:
                if started_tx and raw_conn.in_transaction:
                    raw_conn.execute("COMMIT")

    def close(self) -> None:
        """Idempotently close all thread-local and in-memory SQLite connections."""
        with self._write_lock, self._conns_lock:
            if self._closed:
                return
            self._closed = True
            if self._memory_conn is not None:
                self._memory_conn.close()
                self._memory_conn = None
            conns = list(self._thread_conns.values())
            self._thread_conns.clear()
            if conns:
                for conn in conns[:-1]:
                    conn.close()
                last_conn = conns[-1]
                if self._target != ":memory:":
                    with suppress(sqlite3.OperationalError):
                        last_conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
                last_conn.close()
            elif self._target != ":memory:" and self._target.is_file():
                wal_path = Path(f"{self._target}-wal")
                if wal_path.is_file() and wal_path.stat().st_size > 0:
                    with suppress(sqlite3.OperationalError):
                        chk_conn = self._open_raw_connection()
                        try:
                            chk_conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
                        finally:
                            chk_conn.close()

    def __enter__(self) -> SqliteDatabase:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        self.close()


def _split_sql_statements(sql_text: str) -> list[str]:
    """Split a SQL migration script into executable statements without executescript()."""
    statements: list[str] = []
    buf: list[str] = []
    has_code = False
    in_single = False
    in_double = False
    in_line_comment = False
    in_block_comment = False
    idx = 0
    length = len(sql_text)

    while idx < length:
        ch = sql_text[idx]
        nxt = sql_text[idx + 1] if idx + 1 < length else ""

        if in_line_comment:
            buf.append(ch)
            if ch == "\n":
                in_line_comment = False
            idx += 1
            continue

        if in_block_comment:
            buf.append(ch)
            if ch == "*" and nxt == "/":
                buf.append(nxt)
                in_block_comment = False
                idx += 2
                continue
            idx += 1
            continue

        if in_single:
            buf.append(ch)
            if ch == "'":
                if nxt == "'":
                    buf.append(nxt)
                    idx += 2
                    continue
                in_single = False
            idx += 1
            continue

        if in_double:
            buf.append(ch)
            if ch == '"':
                if nxt == '"':
                    buf.append(nxt)
                    idx += 2
                    continue
                in_double = False
            idx += 1
            continue

        if ch == "-" and nxt == "-":
            buf.append(ch)
            buf.append(nxt)
            in_line_comment = True
            idx += 2
            continue

        if ch == "/" and nxt == "*":
            buf.append(ch)
            buf.append(nxt)
            in_block_comment = True
            idx += 2
            continue

        if ch == "'":
            buf.append(ch)
            in_single = True
            has_code = True
            idx += 1
            continue

        if ch == '"':
            buf.append(ch)
            in_double = True
            has_code = True
            idx += 1
            continue

        if ch == ";":
            stmt = "".join(buf).strip()
            if stmt and has_code:
                statements.append(stmt)
            buf = []
            has_code = False
            idx += 1
            continue

        if not ch.isspace():
            has_code = True
        buf.append(ch)
        idx += 1

    tail = "".join(buf).strip()
    if tail and has_code:
        statements.append(tail)
    return statements


def run_sqlite_migrations(db: SqliteDatabase, migrations_dir: Path) -> tuple[str, ...]:
    """Apply pending *.sql migration files lexicographically inside a single BEGIN IMMEDIATE txn."""
    if not migrations_dir.exists() or not migrations_dir.is_dir():
        raise ValueError(f"migrations_dir must be an existing directory: {migrations_dir}")

    sql_files = sorted(
        (path for path in migrations_dir.iterdir() if path.is_file() and path.suffix == ".sql"),
        key=lambda path: path.name,
    )

    newly_applied: list[str] = []
    with db.transaction() as conn, conn.cursor() as cur:
        cur.execute(
            "CREATE TABLE IF NOT EXISTS schema_migrations "
            "(filename TEXT PRIMARY KEY, applied_at TEXT NOT NULL)"
        )
        cur.execute("SELECT filename FROM schema_migrations")
        applied = {str(row[0]) for row in cur.fetchall()}

        for sql_path in sql_files:
            if sql_path.name in applied:
                continue
            sql_text = sql_path.read_text(encoding="utf-8")
            for statement in _split_sql_statements(sql_text):
                cur.execute(statement)
            cur.execute(
                "INSERT INTO schema_migrations (filename, applied_at) VALUES (?, ?)",
                (sql_path.name, utc_now_str()),
            )
            newly_applied.append(sql_path.name)

    return tuple(newly_applied)
