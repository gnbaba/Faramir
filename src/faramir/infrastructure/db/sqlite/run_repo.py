from __future__ import annotations

import json
import statistics
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID

from faramir.domain import ConnectorType, RunStatus, ScrapeRun, VolumeBaseline
from faramir.infrastructure.db.sanitize import strip_nul_json, strip_nul_required, strip_nul_str
from faramir.infrastructure.db.sqlite.database import (
    SqliteDatabase,
    format_utc,
    format_utc_opt,
    parse_utc,
    parse_utc_opt,
)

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
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
"""

_UPDATE_RUN_SQL = """
UPDATE scrape_runs
SET status = ?,
    finished_at = ?,
    items_fetched = ?,
    items_upserted = ?,
    items_deduped = ?,
    items_dropped = ?,
    http_not_modified = ?,
    null_rates = ?,
    contract_passed = ?,
    error_message = ?,
    run_meta = ?
WHERE run_id = ?
"""


def _bool_to_int_opt(value: bool | None) -> int | None:
    if value is None:
        return None
    return 1 if value else 0


def _row_to_run(row: tuple[Any, ...]) -> ScrapeRun:
    raw_null_rates = json.loads(str(row[12])) if row[12] is not None else {}
    raw_run_meta = json.loads(str(row[15])) if row[15] is not None else {}
    return ScrapeRun(
        run_id=UUID(str(row[0])),
        source_id=str(row[1]),
        connector_type=ConnectorType(str(row[2])),
        selector_version=str(row[3]),
        status=RunStatus(str(row[4])),
        started_at=parse_utc(str(row[5])),
        finished_at=parse_utc_opt(str(row[6]) if row[6] is not None else None),
        items_fetched=int(row[7]),
        items_upserted=int(row[8]),
        items_deduped=int(row[9]),
        items_dropped=int(row[10]),
        http_not_modified=int(row[11]),
        null_rates={str(k): float(v) for k, v in raw_null_rates.items()}
        if isinstance(raw_null_rates, dict)
        else {},
        contract_passed=bool(row[13]) if row[13] is not None else None,
        error_message=str(row[14]) if row[14] is not None else None,
        run_meta=dict(raw_run_meta) if isinstance(raw_run_meta, dict) else {},
    )


class SqliteRunRepository:
    """Synchronous SQLite RunRepository implementation."""

    def __init__(self, db: SqliteDatabase) -> None:
        self._db = db

    def create_run(self, run: ScrapeRun) -> ScrapeRun:
        """Persist a new ScrapeRun record."""
        params = (
            str(run.run_id),
            strip_nul_required(run.source_id),
            strip_nul_required(run.connector_type.value),
            strip_nul_required(run.selector_version),
            strip_nul_required(run.status.value),
            format_utc(run.started_at),
            format_utc_opt(run.finished_at),
            run.items_fetched,
            run.items_upserted,
            run.items_deduped,
            run.items_dropped,
            run.http_not_modified,
            json.dumps(strip_nul_json(run.null_rates)),
            _bool_to_int_opt(run.contract_passed),
            strip_nul_str(run.error_message),
            json.dumps(strip_nul_json(run.run_meta)),
        )
        with self._db.transaction() as conn, conn.cursor() as cur:
            cur.execute(_INSERT_RUN_SQL, params)
        return run

    def finish_run(self, run: ScrapeRun) -> None:
        """Update an existing ScrapeRun with completion metrics and status."""
        params = (
            strip_nul_required(run.status.value),
            format_utc_opt(run.finished_at),
            run.items_fetched,
            run.items_upserted,
            run.items_deduped,
            run.items_dropped,
            run.http_not_modified,
            json.dumps(strip_nul_json(run.null_rates)),
            _bool_to_int_opt(run.contract_passed),
            strip_nul_str(run.error_message),
            json.dumps(strip_nul_json(run.run_meta)),
            str(run.run_id),
        )
        with self._db.transaction() as conn, conn.cursor() as cur:
            cur.execute(_UPDATE_RUN_SQL, params)

    def get_volume_baseline(self, source_id: str, window_days: int) -> VolumeBaseline:
        """Compute historical healthy volume baseline for source_id over window_days."""
        if isinstance(window_days, bool) or window_days < 1:
            raise ValueError("window_days must be >= 1")

        cutoff_str = format_utc(datetime.now(UTC) - timedelta(days=window_days))
        with self._db.connection() as conn, conn.cursor() as cur:
            cur.execute(
                "SELECT items_fetched FROM scrape_runs "
                "WHERE source_id = ? AND status = 'succeeded' AND started_at >= ?",
                (source_id, cutoff_str),
            )
            counts = [int(row[0]) for row in cur.fetchall()]

        if not counts:
            return VolumeBaseline(
                source_id=source_id,
                window_days=window_days,
                run_count=0,
                median_items=0.0,
            )

        return VolumeBaseline(
            source_id=source_id,
            window_days=window_days,
            run_count=len(counts),
            median_items=float(statistics.median(counts)),
        )

    def get_volume_baselines_by_sources(
        self,
        source_ids: Sequence[str] | None = None,
        days: int = 7,
    ) -> dict[str, VolumeBaseline]:
        """Compute historical healthy volume baselines for multiple sources in O(1) queries."""
        if isinstance(days, bool) or days < 1:
            raise ValueError("days must be >= 1")

        cutoff_str = format_utc(datetime.now(UTC) - timedelta(days=days))
        grouped: dict[str, list[int]] = {}
        cleaned: list[str] | None = None
        if source_ids is not None:
            cleaned = list(dict.fromkeys(s.strip() for s in source_ids if s.strip()))
            if not cleaned:
                return {}
            for sid in cleaned:
                grouped[sid] = []

        with self._db.connection() as conn, conn.cursor() as cur:
            if cleaned is None:
                cur.execute(
                    "SELECT source_id, items_fetched FROM scrape_runs "
                    "WHERE status = 'succeeded' AND started_at >= ?",
                    (cutoff_str,),
                )
                for sid_raw, count_raw in cur.fetchall():
                    grouped.setdefault(str(sid_raw), []).append(int(count_raw))
            else:
                for offset in range(0, len(cleaned), 900):
                    chunk = cleaned[offset : offset + 900]
                    placeholders = ", ".join("?" for _ in chunk)
                    cur.execute(
                        "SELECT source_id, items_fetched FROM scrape_runs "
                        f"WHERE status = 'succeeded' AND started_at >= ? "
                        f"AND source_id IN ({placeholders})",
                        (cutoff_str, *chunk),
                    )
                    for sid_raw, count_raw in cur.fetchall():
                        grouped.setdefault(str(sid_raw), []).append(int(count_raw))

        return {
            sid: VolumeBaseline(
                source_id=sid,
                window_days=days,
                run_count=len(counts),
                median_items=float(statistics.median(counts)) if counts else 0.0,
            )
            for sid, counts in grouped.items()
        }

    def get_latest_runs_by_source(self, source_id: str | None = None) -> Mapping[str, ScrapeRun]:
        """Return the most recent ScrapeRun per source_id."""
        if source_id is not None:
            sql = (
                f"SELECT {_SELECT_RUN_COLS} FROM ("
                f"  SELECT {_SELECT_RUN_COLS}, "
                "    ROW_NUMBER() OVER ("
                "      PARTITION BY source_id ORDER BY started_at DESC, run_id DESC"
                "    ) AS rn "
                "  FROM scrape_runs WHERE source_id = ?"
                ") WHERE rn = 1"
            )
            params: tuple[Any, ...] = (source_id,)
        else:
            sql = (
                f"SELECT {_SELECT_RUN_COLS} FROM ("
                f"  SELECT {_SELECT_RUN_COLS}, "
                "    ROW_NUMBER() OVER ("
                "      PARTITION BY source_id ORDER BY started_at DESC, run_id DESC"
                "    ) AS rn "
                "  FROM scrape_runs"
                ") WHERE rn = 1"
            )
            params = ()

        with self._db.connection() as conn, conn.cursor() as cur:
            cur.execute(sql, params)
            rows = cur.fetchall()
        return {run.source_id: run for run in (_row_to_run(row) for row in rows)}
