from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import datetime
from uuid import UUID

from psycopg.types.json import Jsonb

from faramir.domain import Mention, SimHashCandidate, ensure_utc, from_pg_bigint, to_pg_bigint
from faramir.infrastructure.db.pool import ConnectionPoolLike

_UPSERT_MENTION_SQL = """
INSERT INTO mentions (
    source_id,
    external_id,
    canonical_url,
    thread_id,
    author_handle,
    published_at,
    fetched_at,
    title,
    body,
    rating,
    tags,
    content_hash,
    simhash,
    near_dup_cluster_id,
    selector_version,
    run_id,
    raw_meta
)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (source_id, external_id) DO UPDATE SET
    canonical_url = EXCLUDED.canonical_url,
    thread_id = EXCLUDED.thread_id,
    author_handle = EXCLUDED.author_handle,
    published_at = EXCLUDED.published_at,
    fetched_at = EXCLUDED.fetched_at,
    title = EXCLUDED.title,
    body = EXCLUDED.body,
    rating = EXCLUDED.rating,
    tags = EXCLUDED.tags,
    content_hash = EXCLUDED.content_hash,
    simhash = EXCLUDED.simhash,
    near_dup_cluster_id = COALESCE(mentions.near_dup_cluster_id, EXCLUDED.near_dup_cluster_id),
    selector_version = EXCLUDED.selector_version,
    run_id = EXCLUDED.run_id,
    raw_meta = EXCLUDED.raw_meta,
    updated_at = CASE
        WHEN (mentions.title, mentions.body, mentions.rating, mentions.tags, mentions.content_hash)
            IS DISTINCT FROM
            (EXCLUDED.title, EXCLUDED.body, EXCLUDED.rating, EXCLUDED.tags, EXCLUDED.content_hash)
        THEN NOW()
        ELSE mentions.updated_at
    END
"""


class PostgresMentionRepository:
    """Synchronous PostgreSQL MentionRepository implementation."""

    def __init__(self, pool: ConnectionPoolLike) -> None:
        self._pool = pool

    def upsert_batch(self, mentions: Sequence[Mention], run_id: UUID) -> int:
        """Upsert mentions with in-batch (source_id, external_id) last-write-wins dedupe."""
        if not mentions:
            return 0

        deduped: dict[tuple[str, str], Mention] = {}
        for mention in mentions:
            deduped[(mention.source_id, mention.external_id)] = mention

        rows = [
            (
                m.source_id,
                m.external_id,
                m.canonical_url,
                m.thread_id,
                m.author_handle,
                m.published_at,
                m.fetched_at,
                m.title,
                m.body,
                m.rating,
                list(m.tags),
                m.content_hash,
                to_pg_bigint(m.simhash),
                m.near_dup_cluster_id,
                m.selector_version,
                run_id,
                Jsonb(m.raw_meta),
            )
            for m in deduped.values()
        ]

        with self._pool.connection() as conn, conn.transaction(), conn.cursor() as cur:
            cur.executemany(_UPSERT_MENTION_SQL, rows)

        return len(rows)

    def find_existing_urls(self, urls: Sequence[str]) -> Mapping[str, tuple[str, str]]:
        """Map known canonical URLs to earliest (source_id, external_id) owner."""
        if not urls:
            return {}

        unique_urls = list(dict.fromkeys(urls))
        with self._pool.connection() as conn, conn.cursor() as cur:
            cur.execute(
                "SELECT canonical_url, source_id, external_id "
                "FROM mentions WHERE canonical_url = ANY(%s) "
                "ORDER BY created_at ASC, id ASC",
                (unique_urls,),
            )
            existing: dict[str, tuple[str, str]] = {}
            for canonical_url, source_id, external_id in cur.fetchall():
                existing.setdefault(str(canonical_url), (str(source_id), str(external_id)))
        return existing

    def find_recent_simhashes(self, since: datetime) -> Sequence[SimHashCandidate]:
        """Return SimHash candidates fetched since the given UTC timestamp."""
        since_utc = ensure_utc(since)
        with self._pool.connection() as conn, conn.cursor() as cur:
            cur.execute(
                "SELECT simhash, content_hash, near_dup_cluster_id "
                "FROM mentions WHERE fetched_at >= %s ORDER BY fetched_at DESC",
                (since_utc,),
            )
            rows = cur.fetchall()

        return tuple(
            SimHashCandidate(
                simhash=from_pg_bigint(int(row[0])),
                content_hash=str(row[1]).strip(),
                near_dup_cluster_id=str(row[2]) if row[2] is not None else None,
            )
            for row in rows
        )
