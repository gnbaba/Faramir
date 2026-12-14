from __future__ import annotations

from faramir.domain import SourceCheckpoint
from faramir.infrastructure.db.sanitize import strip_nul_required, strip_nul_str
from faramir.infrastructure.db.sqlite.database import (
    SqliteDatabase,
    format_utc,
    format_utc_opt,
    parse_utc,
    parse_utc_opt,
)

_UPSERT_CHECKPOINT_SQL = """
INSERT INTO source_checkpoints (source_id, cursor, last_published_at, updated_at)
VALUES (?, ?, ?, ?)
ON CONFLICT (source_id) DO UPDATE SET
    cursor = excluded.cursor,
    last_published_at = excluded.last_published_at,
    updated_at = excluded.updated_at
"""


class SqliteCheckpointRepository:
    """Synchronous SQLite CheckpointRepository implementation."""

    def __init__(self, db: SqliteDatabase) -> None:
        self._db = db

    def get(self, source_id: str) -> SourceCheckpoint | None:
        """Return the saved checkpoint for source_id, if any."""
        with self._db.connection() as conn, conn.cursor() as cur:
            cur.execute(
                "SELECT source_id, cursor, last_published_at, updated_at "
                "FROM source_checkpoints WHERE source_id = ?",
                (source_id,),
            )
            row = cur.fetchone()

        if row is None:
            return None

        return SourceCheckpoint(
            source_id=str(row[0]),
            cursor=str(row[1]) if row[1] is not None else None,
            last_published_at=parse_utc_opt(str(row[2]) if row[2] is not None else None),
            updated_at=parse_utc(str(row[3])),
        )

    def save(self, checkpoint: SourceCheckpoint) -> None:
        """Persist or update a source checkpoint."""
        params = (
            strip_nul_required(checkpoint.source_id),
            strip_nul_str(checkpoint.cursor),
            format_utc_opt(checkpoint.last_published_at),
            format_utc(checkpoint.updated_at),
        )
        with self._db.transaction() as conn, conn.cursor() as cur:
            cur.execute(_UPSERT_CHECKPOINT_SQL, params)
