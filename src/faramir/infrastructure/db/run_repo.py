from __future__ import annotations

from psycopg.types.json import Jsonb

from faramir.domain import ScrapeRun, VolumeBaseline
from faramir.infrastructure.db.pool import ConnectionPoolLike
from faramir.infrastructure.db.sanitize import strip_nul_json, strip_nul_required, strip_nul_str

_INSERT_RUN_SQL = """
INSERT INTO scrape_runs (
    run_id,
    source_id,
    connector_type,
    selector_version,
    status,
    started_at,
    finished_at,
    items_fetched,
    items_upserted,
    items_deduped,
    items_dropped,
    http_not_modified,
    null_rates,
    contract_passed,
    error_message,
    run_meta
)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
"""

_UPDATE_RUN_SQL = """
UPDATE scrape_runs
SET status = %s,
    finished_at = %s,
    items_fetched = %s,
    items_upserted = %s,
    items_deduped = %s,
    items_dropped = %s,
    http_not_modified = %s,
    null_rates = %s,
    contract_passed = %s,
    error_message = %s,
    run_meta = %s
WHERE run_id = %s
"""

_VOLUME_BASELINE_SQL = """
SELECT
    COUNT(*)::INTEGER AS run_count,
    COALESCE(
        PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY items_fetched),
        0.0
    )::DOUBLE PRECISION AS median_items
FROM scrape_runs
WHERE source_id = %s
  AND status = 'succeeded'
  AND started_at >= NOW() - make_interval(days => %s)
"""


class PostgresRunRepository:
    """Synchronous PostgreSQL RunRepository implementation."""

    def __init__(self, pool: ConnectionPoolLike) -> None:
        self._pool = pool

    def create_run(self, run: ScrapeRun) -> ScrapeRun:
        """Persist a new ScrapeRun record."""
        params = (
            run.run_id,
            strip_nul_required(run.source_id),
            strip_nul_required(run.connector_type.value),
            strip_nul_required(run.selector_version),
            strip_nul_required(run.status.value),
            run.started_at,
            run.finished_at,
            run.items_fetched,
            run.items_upserted,
            run.items_deduped,
            run.items_dropped,
            run.http_not_modified,
            Jsonb(strip_nul_json(run.null_rates)),
            run.contract_passed,
            strip_nul_str(run.error_message),
            Jsonb(strip_nul_json(run.run_meta)),
        )
        with self._pool.connection() as conn, conn.transaction(), conn.cursor() as cur:
            cur.execute(_INSERT_RUN_SQL, params)
        return run

    def finish_run(self, run: ScrapeRun) -> None:
        """Update an existing ScrapeRun with completion metrics and status."""
        params = (
            strip_nul_required(run.status.value),
            run.finished_at,
            run.items_fetched,
            run.items_upserted,
            run.items_deduped,
            run.items_dropped,
            run.http_not_modified,
            Jsonb(strip_nul_json(run.null_rates)),
            run.contract_passed,
            strip_nul_str(run.error_message),
            Jsonb(strip_nul_json(run.run_meta)),
            run.run_id,
        )
        with self._pool.connection() as conn, conn.transaction(), conn.cursor() as cur:
            cur.execute(_UPDATE_RUN_SQL, params)

    def get_volume_baseline(self, source_id: str, window_days: int) -> VolumeBaseline:
        """Compute historical healthy volume baseline for source_id over window_days."""
        if window_days < 1:
            raise ValueError("window_days must be >= 1")

        with self._pool.connection() as conn, conn.cursor() as cur:
            cur.execute(_VOLUME_BASELINE_SQL, (source_id, window_days))
            row = cur.fetchone()

        if row is None:
            return VolumeBaseline(
                source_id=source_id,
                window_days=window_days,
                run_count=0,
                median_items=0.0,
            )

        return VolumeBaseline(
            source_id=source_id,
            window_days=window_days,
            run_count=int(row[0]),
            median_items=float(row[1]),
        )
