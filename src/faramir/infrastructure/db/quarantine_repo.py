from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any
from uuid import UUID

from psycopg.types.json import Jsonb

from faramir.domain import ContractViolation, QuarantinedBatch, QuarantineStatus
from faramir.infrastructure.db.pool import ConnectionPoolLike
from faramir.infrastructure.db.sanitize import strip_nul_json, strip_nul_required, strip_nul_str

_SELECT_COLS = (
    "batch_id, run_id, source_id, selector_version, status, item_count, "
    "violations, sample_mentions, source_url, content_type, raw_payload, "
    "raw_payload_truncated, dom_snippet, created_at, resolved_at, "
    "crawl_stage, rendered_by_browser"
)

_INSERT_QUARANTINE_SQL = f"""
INSERT INTO quarantined_batches ({_SELECT_COLS})
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
"""

_LIST_BY_STATUS_ALL_SQL = (
    f"SELECT {_SELECT_COLS} FROM quarantined_batches "
    "WHERE status = %s ORDER BY created_at DESC LIMIT %s"
)

_LIST_BY_STATUS_BY_SOURCE_SQL = (
    f"SELECT {_SELECT_COLS} FROM quarantined_batches "
    "WHERE status = %s AND source_id = %s ORDER BY created_at DESC LIMIT %s"
)


def _row_to_batch(row: tuple[Any, ...]) -> QuarantinedBatch:
    raw_violations = row[6]
    raw_samples = row[7]
    return QuarantinedBatch(
        batch_id=row[0],
        run_id=row[1],
        source_id=str(row[2]),
        selector_version=str(row[3]),
        status=QuarantineStatus(str(row[4])),
        item_count=int(row[5]),
        violations=tuple(ContractViolation.model_validate(item) for item in raw_violations),
        sample_mentions=tuple(dict(item) for item in raw_samples),
        source_url=str(row[8]) if row[8] is not None else None,
        content_type=str(row[9]) if row[9] is not None else None,
        raw_payload=str(row[10]) if row[10] is not None else None,
        raw_payload_truncated=bool(row[11]),
        dom_snippet=str(row[12]) if row[12] is not None else None,
        created_at=row[13],
        resolved_at=row[14],
        crawl_stage=str(row[15]) if len(row) > 15 and row[15] is not None else "single",
        rendered_by_browser=bool(row[16]) if len(row) > 16 else False,
    )


class PostgresQuarantineRepository:
    """Synchronous PostgreSQL QuarantineRepository implementation."""

    def __init__(self, pool: ConnectionPoolLike) -> None:
        self._pool = pool

    def save_batch(self, batch: QuarantinedBatch) -> None:
        """Persist a quarantined batch record."""
        params = (
            batch.batch_id,
            batch.run_id,
            strip_nul_required(batch.source_id),
            strip_nul_required(batch.selector_version),
            strip_nul_required(batch.status.value),
            batch.item_count,
            Jsonb(strip_nul_json([v.model_dump(mode="json") for v in batch.violations])),
            Jsonb(strip_nul_json(list(batch.sample_mentions))),
            strip_nul_str(batch.source_url),
            strip_nul_str(batch.content_type),
            strip_nul_str(batch.raw_payload),
            batch.raw_payload_truncated,
            strip_nul_str(batch.dom_snippet),
            batch.created_at,
            batch.resolved_at,
            strip_nul_required(batch.crawl_stage),
            batch.rendered_by_browser,
        )
        with self._pool.connection() as conn, conn.transaction(), conn.cursor() as cur:
            cur.execute(_INSERT_QUARANTINE_SQL, params)

    def list_pending(self, source_id: str | None = None) -> Sequence[QuarantinedBatch]:
        """Return pending-review quarantined batches, optionally filtered by source_id."""
        return self.list_by_status(QuarantineStatus.PENDING_REVIEW, source_id=source_id)

    def list_by_status(
        self,
        status: QuarantineStatus,
        source_id: str | None = None,
        limit: int = 100,
    ) -> Sequence[QuarantinedBatch]:
        """Return quarantined batches matching status, optionally filtered by source_id."""
        if isinstance(limit, bool) or limit < 1:
            raise ValueError("limit must be >= 1")

        with self._pool.connection() as conn, conn.cursor() as cur:
            if source_id is None:
                cur.execute(_LIST_BY_STATUS_ALL_SQL, (status.value, limit))
            else:
                cur.execute(_LIST_BY_STATUS_BY_SOURCE_SQL, (status.value, source_id, limit))
            rows = cur.fetchall()
        return tuple(_row_to_batch(row) for row in rows)

    def mark_resolved(self, batch_id: UUID, status: QuarantineStatus) -> None:
        """Transition a quarantined batch to a resolved status."""
        if status == QuarantineStatus.PENDING_REVIEW:
            raise ValueError("Resolved status cannot be pending_review")

        with self._pool.connection() as conn, conn.transaction(), conn.cursor() as cur:
            cur.execute(
                "UPDATE quarantined_batches SET status = %s, resolved_at = NOW() "
                "WHERE batch_id = %s",
                (status.value, batch_id),
            )

    def count_pending_by_source(self, source_id: str | None = None) -> Mapping[str, int]:
        """Return pending_review quarantined batch counts keyed by source_id."""
        if source_id is not None:
            sql = (
                "SELECT source_id, COUNT(*)::INTEGER FROM quarantined_batches "
                "WHERE status = 'pending_review' AND source_id = %s GROUP BY source_id"
            )
            params: tuple[Any, ...] = (source_id,)
        else:
            sql = (
                "SELECT source_id, COUNT(*)::INTEGER FROM quarantined_batches "
                "WHERE status = 'pending_review' GROUP BY source_id"
            )
            params = ()

        with self._pool.connection() as conn, conn.cursor() as cur:
            cur.execute(sql, params)
            rows = cur.fetchall()
        return {str(row[0]): int(row[1]) for row in rows}
