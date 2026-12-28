from __future__ import annotations

import logging
from collections.abc import Sequence
from typing import Any

from faramir.domain import ConnectorTier, ConnectorType, SelectorOrigin, SelectorVersionRecord
from faramir.infrastructure.db.pool import ConnectionPoolLike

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
    "UPDATE selector_versions SET is_active = FALSE WHERE source_id = %s AND is_active = TRUE"
)

_ACTIVATE_BY_HASH_SQL = (
    f"UPDATE selector_versions SET is_active = TRUE "
    f"WHERE source_id = %s AND spec_hash = %s RETURNING {_SELECT_COLS}"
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
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, COALESCE(%s, NOW()))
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
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, COALESCE(%s, NOW()))
ON CONFLICT (source_id, spec_hash) DO UPDATE SET
    is_active = selector_versions.is_active OR EXCLUDED.is_active,
    created_by = CASE
        WHEN EXCLUDED.is_active THEN EXCLUDED.created_by
        ELSE selector_versions.created_by
    END,
    verified_at = COALESCE(EXCLUDED.verified_at, selector_versions.verified_at)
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
        verified_at=row[8],
        created_at=row[9],
    )


def _fetch_by_hash(cur: Any, source_id: str, spec_hash: str) -> SelectorVersionRecord | None:
    cur.execute(
        f"SELECT {_SELECT_COLS} FROM selector_versions WHERE source_id = %s AND spec_hash = %s",
        (source_id, spec_hash),
    )
    row = cur.fetchone()
    return _row_to_record(row) if row is not None else None


def _fetch_active(cur: Any, source_id: str) -> SelectorVersionRecord | None:
    cur.execute(
        f"SELECT {_SELECT_COLS} FROM selector_versions WHERE source_id = %s AND is_active = TRUE",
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
    cur.execute(
        _INSERT_SEED_SQL,
        (
            record.source_id,
            record.connector_type.value,
            record.version,
            int(record.tier),
            record.spec_yaml,
            record.spec_hash,
            should_activate,
            record.created_by.value,
            record.verified_at,
            record.created_at,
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


class PostgresSelectorRepository:
    """Synchronous PostgreSQL SelectorRepository implementation."""

    def __init__(self, pool: ConnectionPoolLike) -> None:
        self._pool = pool

    def get_active(self, source_id: str) -> SelectorVersionRecord | None:
        """Return the currently active selector version for source_id."""
        with self._pool.connection() as conn, conn.cursor() as cur:
            return _fetch_active(cur, source_id)

    def get_active_by_sources(
        self,
        source_ids: Sequence[str] | None = None,
    ) -> dict[str, SelectorVersionRecord]:
        """Return currently active selector versions keyed by source_id in one query."""
        with self._pool.connection() as conn, conn.cursor() as cur:
            if source_ids is None:
                cur.execute(
                    f"SELECT {_SELECT_COLS} FROM selector_versions WHERE is_active = TRUE"
                )
            else:
                cleaned = list(dict.fromkeys(s.strip() for s in source_ids if s.strip()))
                if not cleaned:
                    return {}
                cur.execute(
                    f"SELECT {_SELECT_COLS} FROM selector_versions "
                    "WHERE is_active = TRUE AND source_id = ANY(%s)",
                    (cleaned,),
                )
            rows = cur.fetchall()
        return {rec.source_id: rec for rec in (_row_to_record(row) for row in rows)}

    def list_history(self, source_id: str, limit: int = 10) -> Sequence[SelectorVersionRecord]:
        """Return recent selector versions for source_id ordered newest first."""
        if limit < 1:
            raise ValueError("limit must be >= 1")

        with self._pool.connection() as conn, conn.cursor() as cur:
            cur.execute(
                f"SELECT {_SELECT_COLS} FROM selector_versions "
                "WHERE source_id = %s ORDER BY created_at DESC, id DESC LIMIT %s",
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
        with self._pool.connection() as conn, conn.transaction(), conn.cursor() as cur:
            cur.execute(
                "SELECT pg_advisory_xact_lock(hashtext(%s))",
                (f"selector:{record.source_id}",),
            )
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
        with self._pool.connection() as conn, conn.transaction(), conn.cursor() as cur:
            cur.execute(
                "SELECT pg_advisory_xact_lock(hashtext(%s))",
                (f"selector:{record.source_id}",),
            )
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
                    activate,
                    record.created_by.value,
                    record.verified_at,
                    record.created_at,
                ),
            )
            row = cur.fetchone()

        if row is None:
            raise RuntimeError("Expected RETURNING row from selector_versions upsert")
        return _row_to_record(row)
