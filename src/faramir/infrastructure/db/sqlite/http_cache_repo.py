from __future__ import annotations

from faramir.domain import HttpCacheEntry
from faramir.infrastructure.db.sanitize import strip_nul_required, strip_nul_str
from faramir.infrastructure.db.sqlite.database import SqliteDatabase, format_utc, parse_utc

_UPSERT_CACHE_SQL = """
INSERT INTO http_cache_entries (url, etag, last_modified, status_code, updated_at)
VALUES (?, ?, ?, ?, ?)
ON CONFLICT (url) DO UPDATE SET
    etag = excluded.etag,
    last_modified = excluded.last_modified,
    status_code = excluded.status_code,
    updated_at = excluded.updated_at
"""


class SqliteHttpCache:
    """Synchronous SQLite HttpCache implementation."""

    def __init__(self, db: SqliteDatabase) -> None:
        self._db = db

    def get(self, url: str) -> HttpCacheEntry | None:
        """Return cached ETag/Last-Modified metadata for url, if present."""
        with self._db.connection() as conn, conn.cursor() as cur:
            cur.execute(
                "SELECT url, etag, last_modified, status_code, updated_at "
                "FROM http_cache_entries WHERE url = ?",
                (url,),
            )
            row = cur.fetchone()

        if row is None:
            return None

        return HttpCacheEntry(
            url=str(row[0]),
            etag=str(row[1]) if row[1] is not None else None,
            last_modified=str(row[2]) if row[2] is not None else None,
            status_code=int(row[3]),
            updated_at=parse_utc(str(row[4])),
        )

    def put(self, entry: HttpCacheEntry) -> None:
        """Persist updated conditional HTTP cache metadata."""
        params = (
            strip_nul_required(entry.url),
            strip_nul_str(entry.etag),
            strip_nul_str(entry.last_modified),
            entry.status_code,
            format_utc(entry.updated_at),
        )
        with self._db.transaction() as conn, conn.cursor() as cur:
            cur.execute(_UPSERT_CACHE_SQL, params)
