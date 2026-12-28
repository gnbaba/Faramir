from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any

from psycopg.types.json import Jsonb

from faramir.domain import ConnectorType, RunStatus, ScrapeRun, VolumeBaseline
from faramir.infrastructure.db.pool import ConnectionPoolLike
from faramir.infrastructure.db.sanitize import strip_nul_json, strip_nul_required, strip_nul_str

_SELECT_RUN_COLS = (
    "run_id, source_id, connector_type, selector_version, status, "
    "started_at, finished_at, items_fetched, items_upserted, items_deduped, "
    "items_dropped, http_not_modified, null_rates, contract_passed, "
    "error_message, run_meta"
)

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


def _row_to_run(row: tuple[Any, ...]) -> ScrapeRun:
    raw_null_rates = row[12]
    raw_run_meta = row[15]
    return ScrapeRun(
        run_id=row[0],
        source_id=str(row[1]),
        connector_type=ConnectorType(str(row[2])),
        selector_version=str(row[3]),
        status=RunStatus(str(row[4])),
        started_at=row[5],
        finished_at=row[6],
        items_fetched=int(row[7]),
        items_upserted=int(row[8]),
        items_deduped=int(row[9]),
        items_dropped=int(row[10]),
        http_not_modified=int(row[11]),
        null_rates={str(k): float(v) for k, v in raw_null_rates.items()}
        if raw_null_rates is not None
        else {},
        contract_passed=bool(row[13]) if row[13] is not None else None,
        error_message=str(row[14]) if row[14] is not None else None,
        run_meta=dict(raw_run_meta) if raw_run_meta is not None else {},
    )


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

    def get_volume_baselines_by_sources(
        self,
        source_ids: Sequence[str] | None = None,
        days: int = 7,
    ) -> dict[str, VolumeBaseline]:
        """Compute historical healthy volume baselines for multiple sources in one query."""
        if isinstance(days, bool) or days < 1:
            raise ValueError("days must be >= 1")

        cleaned: list[str] | None = None
        if source_ids is not None:
            cleaned = list(dict.fromkeys(s.strip() for s in source_ids if s.strip()))
            if not cleaned:
                return {}

        with self._pool.connection() as conn, conn.cursor() as cur:
            if cleaned is None:
                cur.execute(
                    "SELECT source_id, COUNT(*)::INTEGER, "
                    "COALESCE(PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY items_fetched), 0.0)"
                    "::DOUBLE PRECISION "
                    "FROM scrape_runs "
                    "WHERE status = 'succeeded' "
                    "AND started_at >= NOW() - make_interval(days => %s) "
                    "GROUP BY source_id",
                    (days,),
                )
            else:
                cur.execute(
                    "SELECT source_id, COUNT(*)::INTEGER, "
                    "COALESCE(PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY items_fetched), 0.0)"
                    "::DOUBLE PRECISION "
                    "FROM scrape_runs "
                    "WHERE status = 'succeeded' "
                    "AND started_at >= NOW() - make_interval(days => %s) "
                    "AND source_id = ANY(%s) "
                    "GROUP BY source_id",
                    (days, cleaned),
                )
            rows = cur.fetchall()

        results: dict[str, VolumeBaseline] = {}
        if cleaned is not None:
            for sid in cleaned:
                results[sid] = VolumeBaseline(
                    source_id=sid,
                    window_days=days,
                    run_count=0,
                    median_items=0.0,
                )
        for sid_raw, run_count, median_items in rows:
            sid = str(sid_raw)
            results[sid] = VolumeBaseline(
                source_id=sid,
                window_days=days,
                run_count=int(run_count),
                median_items=float(median_items),
            )
        return results

    def get_latest_runs_by_source(self, source_id: str | None = None) -> Mapping[str, ScrapeRun]:
        """Return the most recent ScrapeRun per source_id."""
        if source_id is not None:
            sql = (
                f"SELECT DISTINCT ON (source_id) {_SELECT_RUN_COLS} FROM scrape_runs "
                "WHERE source_id = %s ORDER BY source_id, started_at DESC"
            )
            params: tuple[Any, ...] = (source_id,)
        else:
            sql = (
                f"SELECT DISTINCT ON (source_id) {_SELECT_RUN_COLS} FROM scrape_runs "
                "ORDER BY source_id, started_at DESC"
            )
            params = ()

        with self._pool.connection() as conn, conn.cursor() as cur:
            cur.execute(sql, params)
            rows = cur.fetchall()
        return {run.source_id: run for run in (_row_to_run(row) for row in rows)}
