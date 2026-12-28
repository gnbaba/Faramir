from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime
from typing import Any
from uuid import UUID

from faramir.domain import ChangeEvent, ChangeEventType, PresenceUpdateResult
from faramir.infrastructure.db.sanitize import strip_nul_required, strip_nul_str
from faramir.infrastructure.db.sqlite.database import (
    SqliteDatabase,
    format_utc,
    parse_utc,
)

_INSERT_CHANGE_SQL = """
INSERT INTO change_events (
    event_id,
    source_id,
    external_id,
    canonical_url,
    title,
    event_type,
    field_name,
    old_value,
    new_value,
    delta_pct,
    run_id,
    detected_at
)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
"""

_SELECT_CHANGE_COLS = (
    "event_id, source_id, external_id, canonical_url, title, event_type, "
    "field_name, old_value, new_value, delta_pct, run_id, detected_at"
)

_UPSERT_PRESENCE_SQL = """
INSERT INTO mention_presence_state (
    source_id,
    external_id,
    canonical_url,
    title,
    missing_streak,
    is_removed,
    last_seen_at
)
VALUES (?, ?, ?, ?, 0, 0, ?)
ON CONFLICT (source_id, external_id) DO UPDATE SET
    canonical_url = excluded.canonical_url,
    title = excluded.title,
    missing_streak = 0,
    is_removed = 0,
    last_seen_at = excluded.last_seen_at
"""

_UPDATE_MISSING_PRESENCE_SQL = """
UPDATE mention_presence_state
SET missing_streak = ?,
    is_removed = ?
WHERE source_id = ? AND external_id = ?
"""


def _row_to_change_event(row: tuple[Any, ...]) -> ChangeEvent:
    return ChangeEvent(
        event_id=UUID(str(row[0])),
        source_id=str(row[1]),
        external_id=str(row[2]),
        canonical_url=str(row[3]),
        title=str(row[4]) if row[4] is not None else None,
        event_type=ChangeEventType(str(row[5])),
        field_name=str(row[6]) if row[6] is not None else None,
        old_value=str(row[7]) if row[7] is not None else None,
        new_value=str(row[8]) if row[8] is not None else None,
        delta_pct=float(row[9]) if row[9] is not None else None,
        run_id=UUID(str(row[10])) if row[10] is not None else None,
        detected_at=parse_utc(str(row[11])),
    )


class SqliteChangeEventRepository:
    """Synchronous SQLite ChangeEventRepository implementation."""

    def __init__(self, db: SqliteDatabase) -> None:
        self._db = db

    def record_batch(self, events: Sequence[ChangeEvent]) -> int:
        """Persist a batch of ChangeEvent records inside a single transaction."""
        if not events:
            return 0

        rows = [
            (
                str(ev.event_id),
                strip_nul_required(ev.source_id),
                strip_nul_required(ev.external_id),
                strip_nul_required(ev.canonical_url),
                strip_nul_str(ev.title),
                ev.event_type.value,
                strip_nul_str(ev.field_name),
                strip_nul_str(ev.old_value),
                strip_nul_str(ev.new_value),
                ev.delta_pct,
                str(ev.run_id) if ev.run_id is not None else None,
                format_utc(ev.detected_at),
            )
            for ev in events
        ]
        with self._db.transaction() as conn, conn.cursor() as cur:
            cur.executemany(_INSERT_CHANGE_SQL, rows)
        return len(rows)

    def list_changes(
        self,
        *,
        source_id: str | None = None,
        event_type: ChangeEventType | None = None,
        field_name: str | None = None,
        run_id: UUID | None = None,
        since: datetime | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> Sequence[ChangeEvent]:
        """Return persisted change events ordered newest first."""
        if isinstance(limit, bool) or limit < 1:
            raise ValueError("limit must be >= 1")
        if isinstance(offset, bool) or offset < 0:
            raise ValueError("offset must be >= 0")

        conditions: list[str] = []
        params: list[Any] = []
        if source_id is not None:
            conditions.append("source_id = ?")
            params.append(source_id)
        if event_type is not None:
            conditions.append("event_type = ?")
            params.append(event_type.value)
        if field_name is not None:
            conditions.append("field_name = ?")
            params.append(field_name)
        if run_id is not None:
            conditions.append("run_id = ?")
            params.append(str(run_id))
        if since is not None:
            conditions.append("detected_at >= ?")
            params.append(format_utc(since))
        params.extend((limit, offset))

        where_clause = f"WHERE {' AND '.join(conditions)} " if conditions else ""
        sql = (
            f"SELECT {_SELECT_CHANGE_COLS} FROM change_events "
            f"{where_clause}"
            "ORDER BY detected_at DESC, event_id DESC LIMIT ? OFFSET ?"
        )
        with self._db.connection() as conn, conn.cursor() as cur:
            cur.execute(sql, tuple(params))
            rows = cur.fetchall()
        return tuple(_row_to_change_event(row) for row in rows)

    def count_changes(
        self,
        *,
        source_id: str | None = None,
        event_type: ChangeEventType | None = None,
        since: datetime | None = None,
    ) -> int:
        """Return total count of persisted change events matching optional filters."""
        conditions: list[str] = []
        params: list[Any] = []
        if source_id is not None:
            conditions.append("source_id = ?")
            params.append(source_id)
        if event_type is not None:
            conditions.append("event_type = ?")
            params.append(event_type.value)
        if since is not None:
            conditions.append("detected_at >= ?")
            params.append(format_utc(since))

        where_clause = f"WHERE {' AND '.join(conditions)}" if conditions else ""
        sql = f"SELECT COUNT(*) FROM change_events {where_clause}"
        with self._db.connection() as conn, conn.cursor() as cur:
            cur.execute(sql, tuple(params))
            row = cur.fetchone()
        return int(row[0]) if row is not None else 0

    def count_changes_by_sources(
        self,
        source_ids: Sequence[str] | None = None,
        *,
        since: datetime | None = None,
    ) -> dict[str, int]:
        """Return change event counts grouped by source_id in O(1) queries."""
        counts: dict[str, int] = {}
        since_str = format_utc(since) if since is not None else None
        cleaned: list[str] | None = None
        if source_ids is not None:
            cleaned = list(dict.fromkeys(s.strip() for s in source_ids if s.strip()))
            if not cleaned:
                return {}
            for sid in cleaned:
                counts[sid] = 0

        with self._db.connection() as conn, conn.cursor() as cur:
            if cleaned is None:
                if since_str is not None:
                    cur.execute(
                        "SELECT source_id, COUNT(*) FROM change_events "
                        "WHERE detected_at >= ? GROUP BY source_id",
                        (since_str,),
                    )
                else:
                    cur.execute(
                        "SELECT source_id, COUNT(*) FROM change_events GROUP BY source_id"
                    )
                for sid_raw, cnt in cur.fetchall():
                    counts[str(sid_raw)] = int(cnt)
            else:
                for offset in range(0, len(cleaned), 900):
                    chunk = cleaned[offset : offset + 900]
                    placeholders = ", ".join("?" for _ in chunk)
                    if since_str is not None:
                        cur.execute(
                            "SELECT source_id, COUNT(*) FROM change_events "
                            f"WHERE detected_at >= ? AND source_id IN ({placeholders}) "
                            "GROUP BY source_id",
                            (since_str, *chunk),
                        )
                    else:
                        cur.execute(
                            "SELECT source_id, COUNT(*) FROM change_events "
                            f"WHERE source_id IN ({placeholders}) "
                            "GROUP BY source_id",
                            tuple(chunk),
                        )
                    for sid_raw, cnt in cur.fetchall():
                        counts[str(sid_raw)] = int(cnt)
        return counts

    def record_presence_and_find_removals(
        self,
        *,
        source_id: str,
        seen_items: Sequence[tuple[str, str, str | None]],
        miss_threshold: int,
        observed_at: datetime,
    ) -> PresenceUpdateResult:
        """Update full-snapshot presence state and return newly removed and relisted items."""
        if isinstance(miss_threshold, bool) or miss_threshold < 1:
            raise ValueError("miss_threshold must be >= 1")

        clean_source = strip_nul_required(source_id)
        observed_str = format_utc(observed_at)
        seen_by_id: dict[str, tuple[str, str | None]] = {}
        for ext_id, canon_url, title in seen_items:
            seen_by_id[strip_nul_required(ext_id)] = (
                strip_nul_required(canon_url),
                strip_nul_str(title),
            )

        relisted_ids: list[str] = []
        newly_removed: list[tuple[str, str, str | None]] = []
        missing_updates: list[tuple[int, int, str, str]] = []

        with self._db.transaction() as conn, conn.cursor() as cur:
            cur.execute(
                "SELECT external_id, canonical_url, title, missing_streak, is_removed "
                "FROM mention_presence_state WHERE source_id = ? ORDER BY external_id ASC",
                (clean_source,),
            )
            existing_rows = cur.fetchall()

            for ext_id_raw, canon_url_raw, title_raw, streak_raw, removed_raw in existing_rows:
                ext_id = str(ext_id_raw)
                was_removed = bool(int(removed_raw))
                if ext_id in seen_by_id:
                    if was_removed:
                        relisted_ids.append(ext_id)
                    continue
                if was_removed:
                    continue
                next_streak = int(streak_raw) + 1
                now_removed = next_streak >= miss_threshold
                missing_updates.append((next_streak, 1 if now_removed else 0, clean_source, ext_id))
                if now_removed:
                    newly_removed.append(
                        (
                            ext_id,
                            str(canon_url_raw),
                            str(title_raw) if title_raw is not None else None,
                        )
                    )

            if seen_by_id:
                upsert_rows = [
                    (clean_source, ext_id, canon_url, title, observed_str)
                    for ext_id, (canon_url, title) in seen_by_id.items()
                ]
                cur.executemany(_UPSERT_PRESENCE_SQL, upsert_rows)

            if missing_updates:
                cur.executemany(_UPDATE_MISSING_PRESENCE_SQL, missing_updates)

        return PresenceUpdateResult(
            newly_removed=tuple(newly_removed),
            relisted_ids=frozenset(relisted_ids),
        )
