from __future__ import annotations

import logging
from collections.abc import Sequence
from typing import Any

from faramir.domain import ConnectorTier, ConnectorType, SelectorOrigin, SelectorVersionRecord
from faramir.infrastructure.db.sqlite.database import (
    SqliteDatabase,
    format_utc,
    format_utc_opt,
    parse_utc_opt,
    utc_now_str,
)

logger = logging.getLogger(__name__)

_GIT_OVERRIDABLE_ORIGINS = frozenset({SelectorOrigin.GIT_SEED, SelectorOrigin.HUMAN})
_PROTECTED_SELF_HEAL_ORIGINS = frozenset(
    {
        SelectorOrigin.SELF_HEAL_MEMORY,
        SelectorOrigin.SELF_HEAL_STRUCTURAL,
        SelectorOrigin.SELF_HEAL_LLM,
    }
)

_SELECT_COLS = (
    "source_id, connector_type, version, tier, spec_yaml, spec_hash, "
    "is_active, created_by, verified_at, created_at"
)

_DEACTIVATE_ACTIVE_SQL = (
    "UPDATE selector_versions SET is_active = 0 WHERE source_id = ? AND is_active = 1"
)

_ACTIVATE_BY_HASH_SQL = (
    f"UPDATE selector_versions SET is_active = 1 "
    f"WHERE source_id = ? AND spec_hash = ? RETURNING {_SELECT_COLS}"
)

_INSERT_SEED_SQL = f"""
INSERT INTO selector_versions (
    source_id,
    connector_type,
    version,
    tier,
    spec_yaml,
    spec_hash,
    is_active,
    created_by,
    verified_at,
    created_at
)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
RETURNING {_SELECT_COLS}
"""

_SAVE_VERSION_SQL = f"""
INSERT INTO selector_versions (
    source_id,
    connector_type,
    version,
    tier,
    spec_yaml,
    spec_hash,
    is_active,
    created_by,
    verified_at,
    created_at
)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT (source_id, spec_hash) DO UPDATE SET
    is_active = CASE
        WHEN selector_versions.is_active = 1 OR excluded.is_active = 1 THEN 1
        ELSE 0
    END,
    created_by = CASE
        WHEN excluded.is_active = 1 THEN excluded.created_by
        ELSE selector_versions.created_by
    END,
    verified_at = COALESCE(excluded.verified_at, selector_versions.verified_at)
RETURNING {_SELECT_COLS}
"""


def _validate_no_nul_bytes(record: SelectorVersionRecord) -> None:
    if any("\x00" in field for field in (record.source_id, record.version, record.spec_yaml)):
        raise ValueError("selector_versions fields cannot contain NUL bytes")


def _row_to_record(row: tuple[Any, ...]) -> SelectorVersionRecord:
    return SelectorVersionRecord(
        source_id=str(row[0]),
        connector_type=ConnectorType(str(row[1])),
        version=str(row[2]),
        tier=ConnectorTier(int(row[3])),
        spec_yaml=str(row[4]),
        spec_hash=str(row[5]).strip(),
        is_active=bool(row[6]),
        created_by=SelectorOrigin(str(row[7])),
        verified_at=parse_utc_opt(str(row[8]) if row[8] is not None else None),
        created_at=parse_utc_opt(str(row[9]) if row[9] is not None else None),
    )


def _fetch_by_hash(cur: Any, source_id: str, spec_hash: str) -> SelectorVersionRecord | None:
    cur.execute(
        f"SELECT {_SELECT_COLS} FROM selector_versions WHERE source_id = ? AND spec_hash = ?",
        (source_id, spec_hash),
    )
    row = cur.fetchone()
    return _row_to_record(row) if row is not None else None


def _fetch_active(cur: Any, source_id: str) -> SelectorVersionRecord | None:
    cur.execute(
        f"SELECT {_SELECT_COLS} FROM selector_versions WHERE source_id = ? AND is_active = 1",
        (source_id,),
    )
    row = cur.fetchone()
    return _row_to_record(row) if row is not None else None


def _seed_existing(
    cur: Any,
    existing: SelectorVersionRecord,
    active: SelectorVersionRecord | None,
    should_activate: bool,
) -> SelectorVersionRecord:
    if existing.is_active:
        return existing
    if not should_activate:
        if active is None:
            raise RuntimeError("Invariant violation: inactive seed skipped without active selector")
        logger.warning(
            "Keeping self-healed active selector %s for %s instead of git seed %s",
            active.version,
            existing.source_id,
            existing.version,
        )
        return active
    if active is not None:
        cur.execute(_DEACTIVATE_ACTIVE_SQL, (existing.source_id,))
    cur.execute(_ACTIVATE_BY_HASH_SQL, (existing.source_id, existing.spec_hash))
    row = cur.fetchone()
    if row is None:
        raise RuntimeError("Expected RETURNING row when activating selector version")
    return _row_to_record(row)


def _seed_new(
    cur: Any,
    record: SelectorVersionRecord,
    active: SelectorVersionRecord | None,
    should_activate: bool,
) -> SelectorVersionRecord:
    if should_activate and active is not None:
        cur.execute(_DEACTIVATE_ACTIVE_SQL, (record.source_id,))
    created_at_str = (
        format_utc(record.created_at) if record.created_at is not None else utc_now_str()
    )
    cur.execute(
        _INSERT_SEED_SQL,
        (
            record.source_id,
            record.connector_type.value,
            record.version,
            int(record.tier),
            record.spec_yaml,
            record.spec_hash,
            1 if should_activate else 0,
            record.created_by.value,
            format_utc_opt(record.verified_at),
            created_at_str,
        ),
    )
    row = cur.fetchone()
    if row is None:
        raise RuntimeError("Expected RETURNING row when inserting seeded selector version")
    inserted = _row_to_record(row)
    if not should_activate:
        if active is None:
            raise RuntimeError("Invariant violation: inactive seed skipped without active selector")
        logger.warning(
            "Inserted inactive git seed %s for %s; keeping self-healed active selector %s",
            record.version,
            record.source_id,
            active.version,
        )
        return active
    return inserted


class SqliteSelectorRepository:
    """Synchronous SQLite SelectorRepository implementation."""

    def __init__(self, db: SqliteDatabase) -> None:
        self._db = db

    def get_active(self, source_id: str) -> SelectorVersionRecord | None:
        """Return the currently active selector version for source_id."""
        with self._db.connection() as conn, conn.cursor() as cur:
            return _fetch_active(cur, source_id)

    def get_active_by_sources(
        self,
        source_ids: Sequence[str] | None = None,
    ) -> dict[str, SelectorVersionRecord]:
        """Return currently active selector versions keyed by source_id in O(1) queries."""
        results: dict[str, SelectorVersionRecord] = {}
        with self._db.connection() as conn, conn.cursor() as cur:
            if source_ids is None:
                cur.execute(
                    f"SELECT {_SELECT_COLS} FROM selector_versions WHERE is_active = 1"
                )
                for row in cur.fetchall():
                    rec = _row_to_record(row)
                    results[rec.source_id] = rec
                return results

            cleaned = list(dict.fromkeys(s.strip() for s in source_ids if s.strip()))
            if not cleaned:
                return {}
            for offset in range(0, len(cleaned), 900):
                chunk = cleaned[offset : offset + 900]
                placeholders = ", ".join("?" for _ in chunk)
                cur.execute(
                    f"SELECT {_SELECT_COLS} FROM selector_versions "
                    f"WHERE is_active = 1 AND source_id IN ({placeholders})",
                    tuple(chunk),
                )
                for row in cur.fetchall():
                    rec = _row_to_record(row)
                    results[rec.source_id] = rec
        return results

    def list_history(self, source_id: str, limit: int = 10) -> Sequence[SelectorVersionRecord]:
        """Return recent selector versions for source_id ordered newest first."""
        if isinstance(limit, bool) or limit < 1:
            raise ValueError("limit must be >= 1")

        with self._db.connection() as conn, conn.cursor() as cur:
            cur.execute(
                f"SELECT {_SELECT_COLS} FROM selector_versions "
                "WHERE source_id = ? ORDER BY created_at DESC, id DESC LIMIT ?",
                (source_id, limit),
            )
            rows = cur.fetchall()
        return tuple(_row_to_record(row) for row in rows)

    def seed_from_yaml(
        self,
        record: SelectorVersionRecord,
        *,
        force_activate: bool = False,
    ) -> SelectorVersionRecord:
        """Insert a git-seeded selector version idempotently, protecting self-healed specs."""
        _validate_no_nul_bytes(record)
        with self._db.transaction() as conn, conn.cursor() as cur:
            existing = _fetch_by_hash(cur, record.source_id, record.spec_hash)
            active = _fetch_active(cur, record.source_id)
            should_activate = (
                force_activate
                or active is None
                or (
                    active.created_by not in _PROTECTED_SELF_HEAL_ORIGINS
                    and active.created_by in _GIT_OVERRIDABLE_ORIGINS
                )
            )
            if existing is not None:
                return _seed_existing(cur, existing, active, should_activate)
            return _seed_new(cur, record, active, should_activate)

    def save_version(
        self,
        record: SelectorVersionRecord,
        *,
        activate: bool = False,
    ) -> SelectorVersionRecord:
        """Persist a selector version and optionally promote it to active."""
        _validate_no_nul_bytes(record)
        created_at_str = (
            format_utc(record.created_at) if record.created_at is not None else utc_now_str()
        )
        with self._db.transaction() as conn, conn.cursor() as cur:
            if activate:
                cur.execute(_DEACTIVATE_ACTIVE_SQL, (record.source_id,))
            cur.execute(
                _SAVE_VERSION_SQL,
                (
                    record.source_id,
                    record.connector_type.value,
                    record.version,
                    int(record.tier),
                    record.spec_yaml,
                    record.spec_hash,
                    1 if activate else 0,
                    record.created_by.value,
                    format_utc_opt(record.verified_at),
                    created_at_str,
                ),
            )
            row = cur.fetchone()

        if row is None:
            raise RuntimeError("Expected RETURNING row from selector_versions upsert")
        return _row_to_record(row)
