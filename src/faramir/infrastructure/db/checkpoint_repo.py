from __future__ import annotations

from faramir.domain import SourceCheckpoint
from faramir.infrastructure.db.pool import ConnectionPoolLike
from faramir.infrastructure.db.sanitize import strip_nul_required, strip_nul_str

_UPSERT_CHECKPOINT_SQL = """
INSERT INTO source_checkpoints (source_id, cursor, last_published_at, updated_at)
VALUES (%s, %s, %s, %s)
ON CONFLICT (source_id) DO UPDATE SET
    cursor = EXCLUDED.cursor,
    last_published_at = EXCLUDED.last_published_at,
    updated_at = EXCLUDED.updated_at
"""


class PostgresCheckpointRepository:
    """Synchronous PostgreSQL CheckpointRepository implementation."""

    def __init__(self, pool: ConnectionPoolLike) -> None:
        self._pool = pool

    def get(self, source_id: str) -> SourceCheckpoint | None:
        """Return the saved checkpoint for source_id, if any."""
        with self._pool.connection() as conn, conn.cursor() as cur:
            cur.execute(
                "SELECT source_id, cursor, last_published_at, updated_at "
                "FROM source_checkpoints WHERE source_id = %s",
                (source_id,),
            )
            row = cur.fetchone()

        if row is None:
            return None

        return SourceCheckpoint(
            source_id=str(row[0]),
            cursor=str(row[1]) if row[1] is not None else None,
            last_published_at=row[2],
            updated_at=row[3],
        )

    def save(self, checkpoint: SourceCheckpoint) -> None:
        """Persist or update a source checkpoint."""
        params = (
            strip_nul_required(checkpoint.source_id),
            strip_nul_str(checkpoint.cursor),
            checkpoint.last_published_at,
            checkpoint.updated_at,
        )
        with self._pool.connection() as conn, conn.transaction(), conn.cursor() as cur:
            cur.execute(_UPSERT_CHECKPOINT_SQL, params)
