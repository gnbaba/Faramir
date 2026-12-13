from __future__ import annotations

from contextlib import AbstractContextManager
from pathlib import Path
from typing import Any, Protocol, runtime_checkable

from psycopg_pool import ConnectionPool


@runtime_checkable
class ConnectionPoolLike(Protocol):
    """Minimal synchronous connection pool contract used by PostgreSQL repositories."""

    def connection(self) -> AbstractContextManager[Any]:
        """Borrow a pooled database connection context manager."""
        ...


def create_pool(
    database_url: str,
    *,
    min_size: int = 1,
    max_size: int = 5,
    timeout: float = 15.0,
) -> ConnectionPool[Any]:
    """Create and open a synchronous psycopg ConnectionPool with validated bounds."""
    if not database_url.startswith(("postgresql://", "postgres://")):
        raise ValueError("database_url must start with postgresql:// or postgres://")
    if min_size < 0:
        raise ValueError("min_size must be >= 0")
    if max_size < max(1, min_size):
        raise ValueError("max_size must be >= max(1, min_size)")
    if timeout <= 0:
        raise ValueError("timeout must be > 0")
    return ConnectionPool(
        conninfo=database_url,
        min_size=min_size,
        max_size=max_size,
        timeout=timeout,
        open=True,
    )


def run_migrations(pool: ConnectionPoolLike, migrations_dir: Path) -> tuple[str, ...]:
    """Apply pending *.sql migration files lexicographically inside an advisory-locked txn."""
    if not migrations_dir.exists() or not migrations_dir.is_dir():
        raise ValueError(f"migrations_dir must be an existing directory: {migrations_dir}")

    sql_files = sorted(
        (path for path in migrations_dir.iterdir() if path.is_file() and path.suffix == ".sql"),
        key=lambda path: path.name,
    )

    newly_applied: list[str] = []
    with pool.connection() as conn, conn.transaction(), conn.cursor() as cur:
        cur.execute("SELECT pg_advisory_xact_lock(hashtext('faramir_schema_migrations'))")
        cur.execute(
            "CREATE TABLE IF NOT EXISTS schema_migrations "
            "(filename TEXT PRIMARY KEY, applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW())"
        )
        cur.execute("SELECT filename FROM schema_migrations")
        applied = {str(row[0]) for row in cur.fetchall()}

        for sql_path in sql_files:
            if sql_path.name in applied:
                continue
            sql_text = sql_path.read_text(encoding="utf-8")
            cur.execute(sql_text)
            cur.execute(
                "INSERT INTO schema_migrations (filename) VALUES (%s)",
                (sql_path.name,),
            )
            newly_applied.append(sql_path.name)

    return tuple(newly_applied)
