from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from typing import Any
from uuid import UUID

from faramir.domain import ContractViolation, QuarantinedBatch, QuarantineStatus
from faramir.infrastructure.db.sanitize import strip_nul_json, strip_nul_required, strip_nul_str
from faramir.infrastructure.db.sqlite.database import (
    SqliteDatabase,
    format_utc,
    format_utc_opt,
    parse_utc,
    parse_utc_opt,
    utc_now_str,
)

_SELECT_COLS = (
    "batch_id, run_id, source_id, selector_version, status, item_count, "
    "violations, sample_mentions, source_url, content_type, raw_payload, "
    "raw_payload_truncated, dom_snippet, created_at, resolved_at, "
    "crawl_stage, rendered_by_browser"
)

_INSERT_QUARANTINE_SQL = f"""
INSERT INTO quarantined_batches ({_SELECT_COLS})
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
"""

_LIST_BY_STATUS_ALL_SQL = (
    f"SELECT {_SELECT_COLS} FROM quarantined_batches "
    "WHERE status = ? ORDER BY created_at DESC LIMIT ?"
)

_LIST_BY_STATUS_BY_SOURCE_SQL = (
    f"SELECT {_SELECT_COLS} FROM quarantined_batches "
    "WHERE status = ? AND source_id = ? ORDER BY created_at DESC LIMIT ?"
)


def _row_to_batch(row: tuple[Any, ...]) -> QuarantinedBatch:
    raw_violations = json.loads(str(row[6])) if row[6] is not None else []
    raw_samples = json.loads(str(row[7])) if row[7] is not None else []
    return QuarantinedBatch(
        batch_id=UUID(str(row[0])),
        run_id=UUID(str(row[1])),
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
        created_at=parse_utc(str(row[13])),
        resolved_at=parse_utc_opt(str(row[14]) if row[14] is not None else None),
        crawl_stage=str(row[15]) if len(row) > 15 and row[15] is not None else "single",
        rendered_by_browser=bool(row[16]) if len(row) > 16 else False,
    )


class SqliteQuarantineRepository:
    """Synchronous SQLite QuarantineRepository implementation."""

    def __init__(self, db: SqliteDatabase) -> None:
        self._db = db

    def save_batch(self, batch: QuarantinedBatch) -> None:
        """Persist a quarantined batch record."""
        params = (
            str(batch.batch_id),
            str(batch.run_id),
            strip_nul_required(batch.source_id),
            strip_nul_required(batch.selector_version),
            strip_nul_required(batch.status.value),
            batch.item_count,
            json.dumps(strip_nul_json([v.model_dump(mode="json") for v in batch.violations])),
            json.dumps(strip_nul_json(list(batch.sample_mentions))),
            strip_nul_str(batch.source_url),
            strip_nul_str(batch.content_type),
            strip_nul_str(batch.raw_payload),
            1 if batch.raw_payload_truncated else 0,
            strip_nul_str(batch.dom_snippet),
            format_utc(batch.created_at),
            format_utc_opt(batch.resolved_at),
            strip_nul_required(batch.crawl_stage),
            1 if batch.rendered_by_browser else 0,
        )
        with self._db.transaction() as conn, conn.cursor() as cur:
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

        with self._db.connection() as conn, conn.cursor() as cur:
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

        with self._db.transaction() as conn, conn.cursor() as cur:
            cur.execute(
                "UPDATE quarantined_batches SET status = ?, resolved_at = ? WHERE batch_id = ?",
                (status.value, utc_now_str(), str(batch_id)),
            )

    def count_pending_by_source(self, source_id: str | None = None) -> Mapping[str, int]:
        """Return pending_review quarantined batch counts keyed by source_id."""
        if source_id is not None:
            sql = (
                "SELECT source_id, COUNT(*) FROM quarantined_batches "
                "WHERE status = 'pending_review' AND source_id = ? GROUP BY source_id"
            )
            params: tuple[Any, ...] = (source_id,)
        else:
            sql = (
                "SELECT source_id, COUNT(*) FROM quarantined_batches "
                "WHERE status = 'pending_review' GROUP BY source_id"
            )
            params = ()

        with self._db.connection() as conn, conn.cursor() as cur:
            cur.execute(sql, params)
            rows = cur.fetchall()
        return {str(row[0]): int(row[1]) for row in rows}
