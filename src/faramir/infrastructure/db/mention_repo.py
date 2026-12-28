from __future__ import annotations

from collections.abc import Iterator, Mapping, Sequence
from datetime import datetime
from typing import Any
from uuid import UUID

from psycopg.types.json import Jsonb

from faramir.domain import Mention, SimHashCandidate, ensure_utc, from_pg_bigint, to_pg_bigint
from faramir.infrastructure.db.pool import ConnectionPoolLike
from faramir.infrastructure.db.sanitize import strip_nul_json, strip_nul_required, strip_nul_str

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
    raw_meta,
    schema_preset,
    extra_fields
)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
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
    schema_preset = EXCLUDED.schema_preset,
    extra_fields = EXCLUDED.extra_fields,
    updated_at = CASE
        WHEN (
            mentions.title,
            mentions.body,
            mentions.rating,
            mentions.tags,
            mentions.content_hash,
            mentions.extra_fields
        )
            IS DISTINCT FROM
            (
                EXCLUDED.title,
                EXCLUDED.body,
                EXCLUDED.rating,
                EXCLUDED.tags,
                EXCLUDED.content_hash,
                EXCLUDED.extra_fields
            )
        THEN NOW()
        ELSE mentions.updated_at
    END
"""


_SELECT_MENTION_COLS = (
    "source_id, external_id, canonical_url, thread_id, author_handle, "
    "published_at, fetched_at, title, body, rating, tags, content_hash, "
    "simhash, near_dup_cluster_id, selector_version, raw_meta, schema_preset, extra_fields"
)

_ALLOWED_COMPILE_CORE_COLS: frozenset[str] = frozenset(
    {
        "source_id",
        "external_id",
        "canonical_url",
        "thread_id",
        "author_handle",
        "published_at",
        "fetched_at",
        "title",
        "body",
        "rating",
        "tags",
        "content_hash",
        "simhash",
        "near_dup_cluster_id",
        "selector_version",
        "schema_preset",
    }
)

_COMPILE_ORDER_SQL: dict[str, str] = {
    "published_desc": "ORDER BY published_at DESC NULLS LAST, id DESC",
    "fetched_desc": "ORDER BY fetched_at DESC, id DESC",
    "source_asc": "ORDER BY source_id ASC, fetched_at ASC, external_id ASC",
}


def _build_pg_filter_clause(
    *,
    source_id: str | None = None,
    source_ids: Sequence[str] | None = None,
    presets: Sequence[str] | None = None,
    since: datetime | None = None,
    until: datetime | None = None,
    tag: str | None = None,
    tags: Sequence[str] | None = None,
    search: str | None = None,
) -> tuple[bool, str, list[Any]]:
    since_utc = ensure_utc(since) if since is not None else None
    until_utc = ensure_utc(until) if until is not None else None

    cleaned_source_ids: list[str] | None = None
    if source_ids is not None:
        cleaned_source_ids = list(dict.fromkeys(s.strip() for s in source_ids if s.strip()))
        if not cleaned_source_ids:
            return True, "", []

    cleaned_presets: list[str] | None = None
    if presets is not None:
        cleaned_presets = list(dict.fromkeys(p.strip() for p in presets if p.strip()))
        if not cleaned_presets:
            return True, "", []

    cleaned_tags: list[str] | None = None
    if tags is not None:
        cleaned_tags = list(dict.fromkeys(t.strip() for t in tags if t.strip()))
        if not cleaned_tags:
            return True, "", []

    conditions: list[str] = []
    params: list[Any] = []
    if source_id is not None:
        conditions.append("source_id = %s")
        params.append(source_id)
    if cleaned_source_ids is not None:
        conditions.append("source_id = ANY(%s)")
        params.append(cleaned_source_ids)
    if cleaned_presets is not None:
        conditions.append("schema_preset = ANY(%s)")
        params.append(cleaned_presets)
    if since_utc is not None:
        conditions.append("fetched_at >= %s")
        params.append(since_utc)
    if until_utc is not None:
        conditions.append("fetched_at <= %s")
        params.append(until_utc)
    if tag is not None and tag.strip():
        conditions.append("tags @> ARRAY[%s]::text[]")
        params.append(tag.strip())
    if cleaned_tags is not None:
        conditions.append("tags && %s::text[]")
        params.append(cleaned_tags)
    if search is not None and search.strip():
        pattern = f"%{_escape_like(search.strip())}%"
        conditions.append(
            "(COALESCE(title, '') ILIKE %s ESCAPE '\\' OR body ILIKE %s ESCAPE '\\')"
        )
        params.extend((pattern, pattern))

    where_clause = f"WHERE {' AND '.join(conditions)} " if conditions else ""
    return False, where_clause, params


def _convert_pg_compile_value(col_name: str, raw: Any) -> Any:
    if raw is None:
        if col_name == "tags":
            return ()
        if col_name == "extra_fields":
            return {}
        if col_name == "schema_preset":
            return "mention"
        return None
    if col_name in {"published_at", "fetched_at"}:
        return raw
    if col_name == "rating":
        return float(raw)
    if col_name == "simhash":
        return from_pg_bigint(int(raw))
    if col_name == "content_hash":
        return str(raw).strip()
    if col_name == "tags":
        return tuple(str(tag) for tag in raw)
    if col_name == "extra_fields":
        return dict(raw) if isinstance(raw, Mapping) else {}
    return str(raw)


def _escape_like(value: str) -> str:
    """Escape LIKE/ILIKE metacharacters so user search text matches literally."""
    return value.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


def _row_to_mention(row: tuple[Any, ...]) -> Mention:
    raw_tags = row[10] or ()
    raw_meta = row[15]
    schema_preset = str(row[16]) if len(row) > 16 and row[16] is not None else "mention"
    extra_fields = row[17] if len(row) > 17 else None
    return Mention(
        source_id=str(row[0]),
        external_id=str(row[1]),
        canonical_url=str(row[2]),
        thread_id=str(row[3]) if row[3] is not None else None,
        author_handle=str(row[4]) if row[4] is not None else None,
        published_at=row[5],
        fetched_at=row[6],
        title=str(row[7]) if row[7] is not None else None,
        body=str(row[8]),
        rating=float(row[9]) if row[9] is not None else None,
        tags=tuple(str(tag) for tag in raw_tags),
        content_hash=str(row[11]).strip(),
        simhash=from_pg_bigint(int(row[12])),
        near_dup_cluster_id=str(row[13]) if row[13] is not None else None,
        selector_version=str(row[14]),
        schema_preset=schema_preset,
        extra_fields=dict(extra_fields) if isinstance(extra_fields, Mapping) else {},
        raw_meta=dict(raw_meta) if raw_meta is not None else {},
    )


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
                strip_nul_required(m.source_id),
                strip_nul_required(m.external_id),
                strip_nul_required(m.canonical_url),
                strip_nul_str(m.thread_id),
                strip_nul_str(m.author_handle),
                m.published_at,
                m.fetched_at,
                strip_nul_str(m.title),
                strip_nul_required(m.body),
                m.rating,
                [strip_nul_required(tag) for tag in m.tags],
                strip_nul_required(m.content_hash),
                to_pg_bigint(m.simhash),
                strip_nul_str(m.near_dup_cluster_id),
                strip_nul_required(m.selector_version),
                run_id,
                Jsonb(strip_nul_json(m.raw_meta)),
                strip_nul_required(m.schema_preset),
                Jsonb(strip_nul_json(m.extra_fields)),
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

    def list_mentions(
        self,
        *,
        source_id: str | None = None,
        source_ids: Sequence[str] | None = None,
        presets: Sequence[str] | None = None,
        since: datetime | None = None,
        until: datetime | None = None,
        tag: str | None = None,
        tags: Sequence[str] | None = None,
        search: str | None = None,
        limit: int = 10_000,
        offset: int = 0,
    ) -> Sequence[Mention]:
        """Return persisted mentions matching optional source, preset, cutoff, tag, and search."""
        if isinstance(limit, bool) or limit < 1:
            raise ValueError("limit must be >= 1")
        if isinstance(offset, bool) or offset < 0:
            raise ValueError("offset must be >= 0")

        empty_result, where_clause, params = _build_pg_filter_clause(
            source_id=source_id,
            source_ids=source_ids,
            presets=presets,
            since=since,
            until=until,
            tag=tag,
            tags=tags,
            search=search,
        )
        if empty_result:
            return ()
        params.extend((limit, offset))

        sql = (
            f"SELECT {_SELECT_MENTION_COLS} FROM mentions "
            f"{where_clause}"
            "ORDER BY published_at DESC NULLS LAST, id DESC LIMIT %s OFFSET %s"
        )
        with self._pool.connection() as conn, conn.cursor() as cur:
            cur.execute(sql, tuple(params))
            rows = cur.fetchall()
        return tuple(_row_to_mention(row) for row in rows)

    def list_extra_field_keys_for_query(
        self,
        *,
        source_ids: Sequence[str] | None = None,
        presets: Sequence[str] | None = None,
        since: datetime | None = None,
        until: datetime | None = None,
        tags: Sequence[str] | None = None,
        search: str | None = None,
        limit: int = 1000,
        sort_order: str = "fetched_desc",
    ) -> tuple[str, ...]:
        """Discover distinct extra_fields keys strictly within the filtered/limited slice."""
        if isinstance(limit, bool) or limit < 1:
            raise ValueError("limit must be >= 1")
        empty_result, where_clause, params = _build_pg_filter_clause(
            source_ids=source_ids,
            presets=presets,
            since=since,
            until=until,
            tags=tags,
            search=search,
        )
        if empty_result:
            return ()
        order_sql = _COMPILE_ORDER_SQL.get(sort_order, _COMPILE_ORDER_SQL["fetched_desc"])
        params.append(limit)
        sql = (
            "SELECT DISTINCT k FROM ("
            f"SELECT extra_fields FROM mentions {where_clause}{order_sql} LIMIT %s"
            ") AS sub, LATERAL jsonb_object_keys(sub.extra_fields) AS k "
            "WHERE sub.extra_fields IS NOT NULL AND sub.extra_fields <> '{}'::jsonb "
            "ORDER BY k ASC"
        )
        with self._pool.connection() as conn, conn.cursor() as cur:
            cur.execute(sql, tuple(params))
            rows = cur.fetchall()
        return tuple(str(row[0]) for row in rows if row[0] is not None)

    def iter_compile_rows(
        self,
        *,
        core_columns: Sequence[str],
        include_extra_fields: bool = False,
        source_ids: Sequence[str] | None = None,
        presets: Sequence[str] | None = None,
        since: datetime | None = None,
        until: datetime | None = None,
        tags: Sequence[str] | None = None,
        search: str | None = None,
        sort_order: str = "fetched_desc",
        limit: int | None = None,
        batch_size: int = 2000,
    ) -> Iterator[dict[str, Any]]:
        """Stream lightweight projected row dicts via fetchmany without constructing Mentions."""
        if batch_size < 1:
            raise ValueError("batch_size must be >= 1")
        if limit is not None and (isinstance(limit, bool) or limit < 1):
            raise ValueError("limit must be >= 1")

        empty_result, where_clause, params = _build_pg_filter_clause(
            source_ids=source_ids,
            presets=presets,
            since=since,
            until=until,
            tags=tags,
            search=search,
        )
        if empty_result:
            return

        select_cols: list[str] = ["source_id", "canonical_url", "near_dup_cluster_id"]
        for col in core_columns:
            if col not in _ALLOWED_COMPILE_CORE_COLS:
                raise ValueError(f"Invalid core column: {col!r}")
            if col not in select_cols:
                select_cols.append(col)
        if include_extra_fields:
            select_cols.append("extra_fields")

        order_sql = _COMPILE_ORDER_SQL.get(sort_order, _COMPILE_ORDER_SQL["fetched_desc"])
        limit_sql = ""
        if limit is not None:
            limit_sql = " LIMIT %s"
            params.append(limit)

        sql = (
            f"SELECT {', '.join(select_cols)} FROM mentions "
            f"{where_clause}{order_sql}{limit_sql}"
        )
        with self._pool.connection() as conn, conn.cursor() as cur:
            cur.execute(sql, tuple(params))
            while True:
                batch = cur.fetchmany(batch_size)
                if not batch:
                    break
                for raw_row in batch:
                    yield {
                        col_name: _convert_pg_compile_value(col_name, raw_row[idx])
                        for idx, col_name in enumerate(select_cols)
                    }

    def list_extra_field_keys(
        self,
        *,
        source_ids: Sequence[str] | None = None,
    ) -> tuple[str, ...]:
        """Return sorted distinct extra_fields keys across all or selected sources."""
        params: tuple[Any, ...] = ()
        where_clause = ""
        if source_ids is not None:
            cleaned_source_ids = list(dict.fromkeys(s.strip() for s in source_ids if s.strip()))
            if not cleaned_source_ids:
                return ()
            where_clause = " WHERE source_id = ANY(%s)"
            params = (cleaned_source_ids,)

        sql = (
            "SELECT DISTINCT k FROM mentions, LATERAL jsonb_object_keys(extra_fields) AS k"
            f"{where_clause} ORDER BY k ASC"
        )
        with self._pool.connection() as conn, conn.cursor() as cur:
            cur.execute(sql, params)
            rows = cur.fetchall()
        return tuple(str(row[0]) for row in rows if row[0] is not None)

    def get_by_key(self, source_id: str, external_id: str) -> Mention | None:
        """Return a single persisted mention by natural key (source_id, external_id)."""
        sql = (
            f"SELECT {_SELECT_MENTION_COLS} FROM mentions "
            "WHERE source_id = %s AND external_id = %s"
        )
        with self._pool.connection() as conn, conn.cursor() as cur:
            cur.execute(sql, (source_id, external_id))
            row = cur.fetchone()
        return _row_to_mention(row) if row is not None else None

    def find_by_keys(
        self, source_id: str, external_ids: Sequence[str]
    ) -> Mapping[str, Mention]:
        """Return persisted mentions for source_id keyed by external_id."""
        if not external_ids:
            return {}
        unique_ids = list(dict.fromkeys(external_ids))
        sql = (
            f"SELECT {_SELECT_MENTION_COLS} FROM mentions "
            "WHERE source_id = %s AND external_id = ANY(%s)"
        )
        with self._pool.connection() as conn, conn.cursor() as cur:
            cur.execute(sql, (source_id, unique_ids))
            rows = cur.fetchall()
        mentions = (_row_to_mention(row) for row in rows)
        return {m.external_id: m for m in mentions}

    def count_by_source(self, source_id: str | None = None) -> Mapping[str, int]:
        """Return persisted mention counts keyed by source_id."""
        if source_id is not None:
            sql = (
                "SELECT source_id, COUNT(*)::INTEGER FROM mentions "
                "WHERE source_id = %s GROUP BY source_id"
            )
            params: tuple[Any, ...] = (source_id,)
        else:
            sql = "SELECT source_id, COUNT(*)::INTEGER FROM mentions GROUP BY source_id"
            params = ()

        with self._pool.connection() as conn, conn.cursor() as cur:
            cur.execute(sql, params)
            rows = cur.fetchall()
        return {str(row[0]): int(row[1]) for row in rows}
