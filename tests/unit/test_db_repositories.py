from __future__ import annotations

import logging
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import pytest
from psycopg.types.json import Jsonb

from faramir.domain import (
    AlertSeverity,
    ConnectorTier,
    ConnectorType,
    ContractViolation,
    HttpCacheEntry,
    Mention,
    QuarantinedBatch,
    QuarantineStatus,
    RunStatus,
    ScrapeRun,
    SelectorOrigin,
    SelectorVersionRecord,
    SourceCheckpoint,
    from_pg_bigint,
    to_pg_bigint,
)
from faramir.infrastructure.db import (
    ConnectionPoolLike,
    PostgresCheckpointRepository,
    PostgresHttpCache,
    PostgresMentionRepository,
    PostgresQuarantineRepository,
    PostgresRunRepository,
    PostgresSelectorRepository,
    create_pool,
    run_migrations,
)
from faramir.infrastructure.db.sanitize import (
    strip_nul_json,
    strip_nul_required,
    strip_nul_str,
)
from faramir.ports import (
    CheckpointRepository,
    HttpCache,
    MentionRepository,
    QuarantineRepository,
    RunRepository,
    SelectorRepository,
)

_UNSET = object()


class RecordedExecute:
    def __init__(self, sql: str, params: Any, has_params: bool) -> None:
        self.sql = sql
        self.params = params
        self.has_params = has_params


class RecordedExecuteMany:
    def __init__(self, sql: str, params_seq: list[Any]) -> None:
        self.sql = sql
        self.params_seq = params_seq


class FakeCursor:
    def __init__(self, pool: FakePool) -> None:
        self._pool = pool
        self._current_rows: list[tuple[Any, ...]] = []

    def __enter__(self) -> FakeCursor:
        return self

    def __exit__(self, exc_type: object, exc: object, tb: object) -> None:
        return None

    def execute(self, sql: str, params: Any = _UNSET) -> None:
        has_params = params is not _UNSET
        recorded_params = None if not has_params else params
        self._pool.executed.append(RecordedExecute(sql, recorded_params, has_params))
        if self._pool.results:
            self._current_rows = list(self._pool.results.pop(0))
        else:
            self._current_rows = []

    def executemany(self, sql: str, params_seq: Sequence[Any]) -> None:
        self._pool.executemany_calls.append(RecordedExecuteMany(sql, list(params_seq)))

    def fetchone(self) -> tuple[Any, ...] | None:
        if not self._current_rows:
            return None
        return self._current_rows[0]

    def fetchall(self) -> list[tuple[Any, ...]]:
        return list(self._current_rows)


class FakeConnection:
    def __init__(self, pool: FakePool) -> None:
        self._pool = pool

    @contextmanager
    def transaction(self) -> Iterator[None]:
        self._pool.transactions_started += 1
        try:
            yield
        except Exception:
            self._pool.transactions_rolled_back += 1
            raise
        self._pool.transactions_committed += 1

    def cursor(self) -> FakeCursor:
        return FakeCursor(self._pool)


class FakePool:
    def __init__(self, results: list[list[tuple[Any, ...]]] | None = None) -> None:
        self.results: list[list[tuple[Any, ...]]] = list(results or [])
        self.executed: list[RecordedExecute] = []
        self.executemany_calls: list[RecordedExecuteMany] = []
        self.transactions_started = 0
        self.transactions_committed = 0
        self.transactions_rolled_back = 0

    @contextmanager
    def connection(self) -> Iterator[FakeConnection]:
        yield FakeConnection(self)


def _assert_typed_repos(
    pool: ConnectionPoolLike,
) -> tuple[
    MentionRepository,
    RunRepository,
    CheckpointRepository,
    SelectorRepository,
    QuarantineRepository,
    HttpCache,
]:
    return (
        PostgresMentionRepository(pool),
        PostgresRunRepository(pool),
        PostgresCheckpointRepository(pool),
        PostgresSelectorRepository(pool),
        PostgresQuarantineRepository(pool),
        PostgresHttpCache(pool),
    )


def _make_mention(
    *,
    source_id: str = "hn-main",
    external_id: str = "ext-1",
    body: str = "hello world",
    simhash: int = (1 << 63) + 42,
    near_dup_cluster_id: str | None = None,
) -> Mention:
    now = datetime(2026, 1, 15, 12, 0, tzinfo=UTC)
    return Mention(
        source_id=source_id,
        external_id=external_id,
        canonical_url=f"https://example.com/{external_id}",
        thread_id="thread-1",
        author_handle="alice",
        published_at=now,
        fetched_at=now,
        title="Title",
        body=body,
        rating=85.5,
        tags=("ai", "search"),
        content_hash="a" * 64,
        simhash=simhash,
        near_dup_cluster_id=near_dup_cluster_id,
        selector_version="1.0.0+12345678",
        raw_meta={"k": "v"},
    )


def _make_selector_record(
    *,
    source_id: str = "hn-main",
    version: str = "1.0.0+11111111",
    spec_hash: str | None = None,
    is_active: bool = False,
    created_by: SelectorOrigin = SelectorOrigin.GIT_SEED,
) -> SelectorVersionRecord:
    return SelectorVersionRecord(
        source_id=source_id,
        connector_type=ConnectorType.HACKER_NEWS,
        version=version,
        tier=ConnectorTier.API_FEED,
        spec_yaml="version: '1.0.0'\n",
        spec_hash=spec_hash or ("1" * 64),
        is_active=is_active,
        created_by=created_by,
        verified_at=datetime(2026, 1, 15, 12, 0, tzinfo=UTC),
        created_at=datetime(2026, 1, 15, 12, 0, tzinfo=UTC),
    )


def _selector_row(record: SelectorVersionRecord) -> tuple[Any, ...]:
    return (
        record.source_id,
        record.connector_type.value,
        record.version,
        int(record.tier),
        record.spec_yaml,
        record.spec_hash,
        record.is_active,
        record.created_by.value,
        record.verified_at,
        record.created_at,
    )


def test_repositories_satisfy_runtime_and_static_protocols() -> None:
    pool = FakePool()
    mention_repo, run_repo, checkpoint_repo, selector_repo, quarantine_repo, http_cache = (
        _assert_typed_repos(pool)
    )
    assert isinstance(pool, ConnectionPoolLike)
    assert isinstance(mention_repo, MentionRepository)
    assert isinstance(run_repo, RunRepository)
    assert isinstance(checkpoint_repo, CheckpointRepository)
    assert isinstance(selector_repo, SelectorRepository)
    assert isinstance(quarantine_repo, QuarantineRepository)
    assert isinstance(http_cache, HttpCache)


def test_create_pool_validation() -> None:
    with pytest.raises(ValueError):
        create_pool("mysql://user:pass@localhost/db")
    with pytest.raises(ValueError):
        create_pool("postgresql://localhost/db", min_size=-1)
    with pytest.raises(ValueError):
        create_pool("postgresql://localhost/db", min_size=3, max_size=2)
    with pytest.raises(ValueError):
        create_pool("postgresql://localhost/db", min_size=0, max_size=0)
    with pytest.raises(ValueError):
        create_pool("postgresql://localhost/db", timeout=0.0)


def test_run_migrations_rejects_invalid_dir(tmp_path: Path) -> None:
    pool = FakePool()
    with pytest.raises(ValueError):
        run_migrations(pool, tmp_path / "missing")
    file_path = tmp_path / "not_a_dir.sql"
    file_path.write_text("SELECT 1;", encoding="utf-8")
    with pytest.raises(ValueError):
        run_migrations(pool, file_path)


def test_run_migrations_applies_sorted_unapplied_sql_without_params(tmp_path: Path) -> None:
    (tmp_path / "002_second.sql").write_text("CREATE TABLE t2 (id INT);", encoding="utf-8")
    (tmp_path / "001_first.sql").write_text("CREATE TABLE t1 (id INT);", encoding="utf-8")
    (tmp_path / "003_third.sql").write_text("CREATE TABLE t3 (id INT);", encoding="utf-8")
    (tmp_path / "README.md").write_text("ignore me", encoding="utf-8")

    # Executed: lock, create table, select applied, exec 002, insert 002, exec 003, insert 003
    pool = FakePool(results=[[], [], [("001_first.sql",)], [], [], [], []])
    applied = run_migrations(pool, tmp_path)

    assert applied == ("002_second.sql", "003_third.sql")
    assert pool.transactions_committed == 1
    assert "pg_advisory_xact_lock" in pool.executed[0].sql
    assert "CREATE TABLE IF NOT EXISTS schema_migrations" in pool.executed[1].sql

    sql_002_call = pool.executed[3]
    assert sql_002_call.sql == "CREATE TABLE t2 (id INT);"
    assert sql_002_call.has_params is False

    sql_003_call = pool.executed[5]
    assert sql_003_call.sql == "CREATE TABLE t3 (id INT);"
    assert sql_003_call.has_params is False


def test_mention_repo_empty_early_returns() -> None:
    pool = FakePool()
    repo = PostgresMentionRepository(pool)

    assert repo.upsert_batch([], uuid4()) == 0
    assert repo.find_existing_urls([]) == {}
    assert pool.executed == []
    assert pool.executemany_calls == []


def test_mention_repo_upsert_dedupes_high_bit_simhash_and_16_columns() -> None:
    pool = FakePool()
    repo = PostgresMentionRepository(pool)
    run_id = uuid4()
    high_bit_simhash = (1 << 63) + 999
    m1 = _make_mention(external_id="dup-1", body="stale", simhash=10)
    m2 = _make_mention(
        external_id="dup-1",
        body="fresh",
        simhash=high_bit_simhash,
        near_dup_cluster_id="cluster-9",
    )

    affected = repo.upsert_batch([m1, m2], run_id)

    assert affected == 1
    assert pool.transactions_committed == 1
    assert len(pool.executemany_calls) == 1
    call = pool.executemany_calls[0]
    assert len(call.params_seq) == 1
    row_params = call.params_seq[0]
    assert row_params[9] == 85.5
    assert row_params[10] == ["ai", "search"]
    assert row_params[12] == to_pg_bigint(high_bit_simhash)
    assert row_params[12] < 0
    assert isinstance(row_params[16], Jsonb)

    sql_norm = " ".join(call.sql.split())
    for col in (
        "canonical_url = EXCLUDED.canonical_url",
        "thread_id = EXCLUDED.thread_id",
        "author_handle = EXCLUDED.author_handle",
        "published_at = EXCLUDED.published_at",
        "fetched_at = EXCLUDED.fetched_at",
        "title = EXCLUDED.title",
        "body = EXCLUDED.body",
        "rating = EXCLUDED.rating",
        "tags = EXCLUDED.tags",
        "content_hash = EXCLUDED.content_hash",
        "simhash = EXCLUDED.simhash",
        "near_dup_cluster_id = COALESCE("
        "mentions.near_dup_cluster_id, EXCLUDED.near_dup_cluster_id)",
        "selector_version = EXCLUDED.selector_version",
        "run_id = EXCLUDED.run_id",
        "raw_meta = EXCLUDED.raw_meta",
        "schema_preset = EXCLUDED.schema_preset",
        "extra_fields = EXCLUDED.extra_fields",
        "updated_at = CASE WHEN ( mentions.title, mentions.body, mentions.rating, "
        "mentions.tags, mentions.content_hash, mentions.extra_fields ) IS DISTINCT FROM",
    ):
        assert col in sql_norm


def test_mention_repo_find_existing_urls_and_recent_simhashes() -> None:
    high_bit = (1 << 63) + 77
    pool = FakePool(
        results=[
            [
                ("https://example.com/1", "src-a", "ext-1"),
                ("https://example.com/1", "src-b", "ext-2"),
            ],
            [
                (to_pg_bigint(high_bit), ("b" * 64) + "  ", "cluster-1"),
            ],
        ]
    )
    repo = PostgresMentionRepository(pool)

    urls_map = repo.find_existing_urls(["https://example.com/1", "https://example.com/1"])
    assert urls_map == {"https://example.com/1": ("src-a", "ext-1")}
    assert pool.executed[0].params == (["https://example.com/1"],)

    candidates = repo.find_recent_simhashes(datetime(2026, 1, 1, 0, 0, tzinfo=UTC))
    assert len(candidates) == 1
    assert candidates[0].simhash == high_bit
    assert from_pg_bigint(to_pg_bigint(high_bit)) == high_bit
    assert candidates[0].content_hash == "b" * 64
    assert candidates[0].near_dup_cluster_id == "cluster-1"


def test_mention_repo_list_mentions_filters_hydration_and_validation() -> None:
    now = datetime(2026, 2, 10, 12, 0, tzinfo=UTC)
    high_bit = (1 << 63) + 555
    row = (
        "hn-main",
        "ext-42",
        "https://example.com/posts/42",
        "thread-7",
        "alice",
        now,
        now,
        "Hello",
        "Mention body",
        Decimal("88.50"),
        ["pricing", "bug"],
        ("c" * 64) + " ",
        to_pg_bigint(high_bit),
        "cluster-9",
        "1.0.0+12345678",
        {"k": "v"},
    )
    pool = FakePool(results=[[row], [row]])
    repo = PostgresMentionRepository(pool)

    all_rows = repo.list_mentions()
    assert len(all_rows) == 1
    hydrated = all_rows[0]
    assert hydrated.simhash == high_bit
    assert hydrated.rating == 88.5
    assert isinstance(hydrated.rating, float)
    assert hydrated.tags == ("pricing", "bug")
    assert hydrated.content_hash == "c" * 64
    assert "WHERE" not in pool.executed[0].sql
    assert (
        "ORDER BY published_at DESC NULLS LAST, id DESC LIMIT %s OFFSET %s"
        in pool.executed[0].sql
    )
    assert pool.executed[0].params == (10_000, 0)

    tz_plus_2 = timezone(timedelta(hours=2))
    since_local = datetime(2026, 2, 10, 10, 0, tzinfo=tz_plus_2)
    filtered = repo.list_mentions(source_id="hn-main", since=since_local, limit=25, offset=5)
    assert len(filtered) == 1
    assert "WHERE source_id = %s AND fetched_at >= %s" in pool.executed[1].sql
    assert pool.executed[1].params == ("hn-main", datetime(2026, 2, 10, 8, 0, tzinfo=UTC), 25, 5)

    with pytest.raises(ValueError, match="limit must be >= 1"):
        repo.list_mentions(limit=0)
    with pytest.raises(ValueError, match="offset must be >= 0"):
        repo.list_mentions(offset=-1)
    with pytest.raises(ValueError, match="offset must be >= 0"):
        repo.list_mentions(offset=True)
    with pytest.raises(ValueError, match="Naive datetime"):
        repo.list_mentions(since=datetime(2026, 2, 10, 8, 0))


def test_run_repo_lifecycle_and_volume_baseline() -> None:
    now = datetime(2026, 1, 15, 12, 0, tzinfo=UTC)
    run = ScrapeRun(
        run_id=uuid4(),
        source_id="hn-main",
        connector_type=ConnectorType.HACKER_NEWS,
        selector_version="1.0.0+12345678",
        status=RunStatus.RUNNING,
        started_at=now,
        null_rates={"title": 0.1},
        run_meta={"page": 1},
    )
    pool = FakePool(
        results=[
            [],
            [],
            [(0, 0.0)],
            [(4, 18.5)],
        ]
    )
    repo = PostgresRunRepository(pool)

    created = repo.create_run(run)
    assert created == run
    assert isinstance(pool.executed[0].params[12], Jsonb)
    assert isinstance(pool.executed[0].params[15], Jsonb)

    finished = run.model_copy(
        update={
            "status": RunStatus.SUCCEEDED,
            "finished_at": now,
            "items_fetched": 20,
            "items_upserted": 18,
            "contract_passed": True,
        }
    )
    repo.finish_run(finished)
    assert pool.executed[1].params[0] == "succeeded"
    assert pool.executed[1].params[-1] == run.run_id

    cold = repo.get_volume_baseline("hn-main", 7)
    assert cold.run_count == 0
    assert cold.median_items == 0.0
    sql_norm = " ".join(pool.executed[2].sql.split())
    assert "make_interval(days => %s)" in sql_norm
    assert "COALESCE( PERCENTILE_CONT(0.5)" in sql_norm

    warm = repo.get_volume_baseline("hn-main", 14)
    assert warm.run_count == 4
    assert warm.median_items == 18.5

    with pytest.raises(ValueError):
        repo.get_volume_baseline("hn-main", 0)


def test_checkpoint_and_http_cache_repositories() -> None:
    now = datetime(2026, 1, 15, 12, 0, tzinfo=UTC)
    pool = FakePool(
        results=[
            [],
            [("hn-main", "cur-9", now, now)],
            [],
            [],
            [("https://example.com/feed", '"etag-1"', "Mon, 01 Jan 2026 00:00:00 GMT", 200, now)],
            [],
        ]
    )
    cp_repo = PostgresCheckpointRepository(pool)
    cache_repo = PostgresHttpCache(pool)

    assert cp_repo.get("hn-main") is None
    cp = cp_repo.get("hn-main")
    assert cp is not None
    assert cp.cursor == "cur-9"
    cp_repo.save(SourceCheckpoint(source_id="hn-main", cursor="cur-10", updated_at=now))
    assert "ON CONFLICT (source_id) DO UPDATE" in pool.executed[2].sql

    assert cache_repo.get("https://example.com/feed") is None
    entry = cache_repo.get("https://example.com/feed")
    assert entry is not None
    assert entry.etag == '"etag-1"'
    cache_repo.put(
        HttpCacheEntry(
            url="https://example.com/feed",
            etag='"etag-2"',
            status_code=304,
            updated_at=now,
        )
    )
    assert "ON CONFLICT (url) DO UPDATE" in pool.executed[5].sql


def test_selector_repo_seed_from_yaml_all_branches(caplog: pytest.LogCaptureFixture) -> None:
    git_rec_1 = _make_selector_record(
        version="1.0.0+11111111", spec_hash="1" * 64, created_by=SelectorOrigin.GIT_SEED
    )
    git_rec_1_active = git_rec_1.model_copy(update={"is_active": True})
    git_rec_2 = _make_selector_record(
        version="2.0.0+22222222", spec_hash="2" * 64, created_by=SelectorOrigin.GIT_SEED
    )
    git_rec_2_active = git_rec_2.model_copy(update={"is_active": True})
    healed_active = _make_selector_record(
        version="1.0.1+99999999",
        spec_hash="9" * 64,
        is_active=True,
        created_by=SelectorOrigin.SELF_HEAL_LLM,
    )

    # 1. Empty DB -> insert & activate
    pool_empty = FakePool(results=[[], [], [], [_selector_row(git_rec_1_active)]])
    res_empty = PostgresSelectorRepository(pool_empty).seed_from_yaml(git_rec_1)
    assert res_empty.is_active is True
    assert res_empty.spec_hash == git_rec_1.spec_hash

    # 2. Duplicate active spec_hash -> no-op
    pool_dup = FakePool(
        results=[[], [_selector_row(git_rec_1_active)], [_selector_row(git_rec_1_active)]]
    )
    res_dup = PostgresSelectorRepository(pool_dup).seed_from_yaml(git_rec_1)
    assert res_dup == git_rec_1_active
    assert len(pool_dup.executed) == 3

    # 3. Git rollback: inactive spec_hash + git_seed/human active -> reactivate matching
    pool_rollback = FakePool(
        results=[
            [],
            [_selector_row(git_rec_1)],
            [_selector_row(git_rec_2_active)],
            [],
            [_selector_row(git_rec_1_active)],
        ]
    )
    res_rollback = PostgresSelectorRepository(pool_rollback).seed_from_yaml(git_rec_1)
    assert res_rollback.is_active is True
    assert res_rollback.version == git_rec_1.version

    # 4. Active git_seed + new hash -> deactivate old, insert new active
    pool_swap = FakePool(
        results=[[], [], [_selector_row(git_rec_1_active)], [], [_selector_row(git_rec_2_active)]]
    )
    res_swap = PostgresSelectorRepository(pool_swap).seed_from_yaml(git_rec_2)
    assert res_swap.is_active is True
    assert res_swap.version == git_rec_2.version

    # 5a. Active self_heal_llm + new hash, force_activate=False -> keep self-heal
    caplog.set_level(logging.WARNING)
    caplog.clear()
    pool_keep_new = FakePool(
        results=[[], [], [_selector_row(healed_active)], [_selector_row(git_rec_2)]]
    )
    res_keep_new = PostgresSelectorRepository(pool_keep_new).seed_from_yaml(git_rec_2)
    assert res_keep_new == healed_active
    assert "keeping self-healed active selector" in caplog.text.lower()

    # 5b. Active self_heal_llm + existing inactive hash, force_activate=False -> keep self-heal
    caplog.clear()
    pool_keep_old = FakePool(
        results=[[], [_selector_row(git_rec_1)], [_selector_row(healed_active)]]
    )
    res_keep_old = PostgresSelectorRepository(pool_keep_old).seed_from_yaml(git_rec_1)
    assert res_keep_old == healed_active
    assert "keeping self-healed active selector" in caplog.text.lower()

    # 6. Active self_heal_llm + force_activate=True -> deactivate self-heal, activate git seed
    pool_force = FakePool(
        results=[
            [],
            [_selector_row(git_rec_1)],
            [_selector_row(healed_active)],
            [],
            [_selector_row(git_rec_1_active)],
        ]
    )
    res_force = PostgresSelectorRepository(pool_force).seed_from_yaml(
        git_rec_1, force_activate=True
    )
    assert res_force.is_active is True
    assert res_force.version == git_rec_1.version


def test_selector_repo_save_version_and_history_validation() -> None:
    rec = _make_selector_record(created_by=SelectorOrigin.SELF_HEAL_LLM)
    rec_active = rec.model_copy(update={"is_active": True})
    pool = FakePool(
        results=[
            [],
            [],
            [_selector_row(rec_active)],
            [_selector_row(rec_active)],
            [_selector_row(rec_active)],
        ]
    )
    repo = PostgresSelectorRepository(pool)

    saved = repo.save_version(rec, activate=True)
    assert saved.is_active is True
    assert "pg_advisory_xact_lock" in pool.executed[0].sql
    assert "UPDATE selector_versions SET is_active = FALSE" in pool.executed[1].sql

    assert repo.get_active("hn-main") == rec_active
    assert list(repo.list_history("hn-main", limit=5)) == [rec_active]

    with pytest.raises(ValueError):
        repo.list_history("hn-main", limit=0)


def test_selector_repo_save_version_updates_created_by_only_when_activating() -> None:
    reactivated = _make_selector_record(
        is_active=True,
        created_by=SelectorOrigin.SELF_HEAL_MEMORY,
    )
    inactive_draft = _make_selector_record(
        is_active=False,
        created_by=SelectorOrigin.SELF_HEAL_LLM,
    )
    preserved_existing = _make_selector_record(
        is_active=False,
        created_by=SelectorOrigin.GIT_SEED,
    )
    pool = FakePool(
        results=[
            [],
            [],
            [_selector_row(reactivated)],
            [],
            [_selector_row(preserved_existing)],
        ]
    )
    repo = PostgresSelectorRepository(pool)

    saved_active = repo.save_version(reactivated, activate=True)
    assert saved_active.is_active is True
    assert saved_active.created_by == SelectorOrigin.SELF_HEAL_MEMORY
    active_exec = pool.executed[2]
    active_sql = " ".join(active_exec.sql.split())
    assert (
        "created_by = CASE WHEN EXCLUDED.is_active THEN EXCLUDED.created_by "
        "ELSE selector_versions.created_by END"
    ) in active_sql
    assert active_exec.params[6] is True
    assert active_exec.params[7] == SelectorOrigin.SELF_HEAL_MEMORY.value

    saved_inactive = repo.save_version(inactive_draft, activate=False)
    assert saved_inactive.is_active is False
    assert saved_inactive.created_by == SelectorOrigin.GIT_SEED
    inactive_exec = pool.executed[4]
    assert inactive_exec.params[6] is False
    assert inactive_exec.params[7] == SelectorOrigin.SELF_HEAL_LLM.value


def test_quarantine_repo_serialization_list_and_resolve() -> None:
    now = datetime(2026, 1, 15, 12, 0, tzinfo=UTC)
    batch_id = UUID("11111111-1111-1111-1111-111111111111")
    run_id = UUID("22222222-2222-2222-2222-222222222222")
    violation = ContractViolation(
        rule_name="volume_drop",
        message="Too few items",
        field_name="body",
        severity=AlertSeverity.CRITICAL,
        observed=0,
        expected=10,
    )
    batch = QuarantinedBatch(
        batch_id=batch_id,
        run_id=run_id,
        source_id="hn-main",
        selector_version="1.0.0+12345678",
        status=QuarantineStatus.PENDING_REVIEW,
        item_count=2,
        violations=(violation,),
        sample_mentions=({"external_id": "1", "body": "sample"},),
        source_url="https://news.ycombinator.com",
        content_type="text/html",
        raw_payload="<html></html>",
        raw_payload_truncated=False,
        dom_snippet="<div></div>",
        created_at=now,
        resolved_at=None,
    )
    db_row = (
        batch_id,
        run_id,
        "hn-main",
        "1.0.0+12345678",
        "pending_review",
        2,
        [violation.model_dump(mode="json")],
        [{"external_id": "1", "body": "sample"}],
        "https://news.ycombinator.com",
        "text/html",
        "<html></html>",
        False,
        "<div></div>",
        now,
        None,
    )
    healed_row = (
        batch_id,
        run_id,
        "hn-main",
        "1.0.0+12345678",
        "healed",
        2,
        [violation.model_dump(mode="json")],
        [{"external_id": "1", "body": "sample"}],
        "https://news.ycombinator.com",
        "text/html",
        "<html></html>",
        False,
        "<div></div>",
        now,
        now,
    )
    pool = FakePool(results=[[], [db_row], [db_row], [healed_row], [healed_row], []])
    repo = PostgresQuarantineRepository(pool)

    repo.save_batch(batch)
    save_params = pool.executed[0].params
    assert isinstance(save_params[6], Jsonb)
    assert isinstance(save_params[7], Jsonb)
    assert save_params[8] == "https://news.ycombinator.com"
    assert save_params[9] == "text/html"

    pending_all = repo.list_pending()
    assert len(pending_all) == 1
    assert pending_all[0] == batch
    assert "LIMIT %s" in pool.executed[1].sql
    assert pool.executed[1].params == ("pending_review", 100)

    pending_filtered = repo.list_pending("hn-main")
    assert len(pending_filtered) == 1
    assert pool.executed[2].params == ("pending_review", "hn-main", 100)

    healed_all = repo.list_by_status(QuarantineStatus.HEALED, limit=25)
    assert len(healed_all) == 1
    assert healed_all[0].status == QuarantineStatus.HEALED
    assert pool.executed[3].params == ("healed", 25)

    healed_filtered = repo.list_by_status(QuarantineStatus.HEALED, source_id="hn-main", limit=10)
    assert len(healed_filtered) == 1
    assert pool.executed[4].params == ("healed", "hn-main", 10)

    with pytest.raises(ValueError, match="limit must be >= 1"):
        repo.list_by_status(QuarantineStatus.HEALED, limit=0)
    with pytest.raises(ValueError, match="limit must be >= 1"):
        repo.list_by_status(QuarantineStatus.HEALED, limit=True)

    repo.mark_resolved(batch_id, QuarantineStatus.HEALED)
    assert pool.executed[5].params == ("healed", batch_id)

    with pytest.raises(ValueError):
        repo.mark_resolved(batch_id, QuarantineStatus.PENDING_REVIEW)


def test_sanitize_nul_helpers_collision_priority_and_non_string_keys() -> None:
    assert strip_nul_required("a\x00b") == "ab"
    assert strip_nul_str("a\x00b") == "ab"
    assert strip_nul_str(None) is None

    assert strip_nul_json({"foo": "good", "foo\x00": "evil"}) == {"foo": "good"}
    assert strip_nul_json({"foo\x00": "evil", "foo": "good"}) == {"foo": "good"}
    assert strip_nul_json(
        {
            1: "a\x00b",
            "k\x00": ["x\x00y", ("z\x00", 2, True, None)],
            "nested": {"inner\x00": "bad", "inner": "clean\x00val"},
        }
    ) == {
        1: "ab",
        "k": ["xy", ["z", 2, True, None]],
        "nested": {"inner": "cleanval"},
    }


def test_non_selector_repositories_strip_nul_bytes_before_cursor_execution() -> None:
    now = datetime(2026, 2, 1, 12, 0, tzinfo=UTC)
    pool = FakePool()
    mention_repo = PostgresMentionRepository(pool)
    quarantine_repo = PostgresQuarantineRepository(pool)
    run_repo = PostgresRunRepository(pool)
    cp_repo = PostgresCheckpointRepository(pool)
    cache_repo = PostgresHttpCache(pool)

    # 1. MentionRepository
    tainted_mention = _make_mention(
        external_id="ext-1",
        body="hello\x00world",
        near_dup_cluster_id="cluster\x00-1",
    ).model_copy(
        update={
            "external_id": "ext\x00-1",
            "thread_id": "th\x00-1",
            "author_handle": "al\x00ice",
            "title": "Ti\x00tle",
            "tags": ("tag\x00one",),
            "selector_version": "1.0\x00.0",
            "raw_meta": {"foo": "good", "foo\x00": "evil", "url": "https://ex.com/\x00a"},
            "schema_preset": "prod\x00uct",
            "extra_fields": {"sku": "A\x001", "sku\x00": "bad"},
        }
    )
    assert mention_repo.upsert_batch([tainted_mention], uuid4()) == 1
    m_row = pool.executemany_calls[0].params_seq[0]
    assert m_row[1] == "ext-1"
    assert m_row[3] == "th-1"
    assert m_row[4] == "alice"
    assert m_row[7] == "Title"
    assert m_row[8] == "helloworld"
    assert m_row[10] == ["tagone"]
    assert m_row[13] == "cluster-1"
    assert m_row[14] == "1.0.0"
    assert isinstance(m_row[16], Jsonb)
    assert m_row[16].obj == {"foo": "good", "url": "https://ex.com/a"}
    assert m_row[17] == "product"
    assert isinstance(m_row[18], Jsonb)
    assert m_row[18].obj == {"sku": "A1"}

    # 2. QuarantineRepository
    violation = ContractViolation(
        rule_name="bad\x00rule",
        message="msg\x00nul",
        field_name="body\x00",
        observed="val\x00",
    )
    tainted_batch = QuarantinedBatch(
        batch_id=uuid4(),
        run_id=uuid4(),
        source_id="hn-main",
        selector_version="1.0\x00.0",
        item_count=1,
        violations=(violation,),
        sample_mentions=({"title": "Br\x00oken", "k\x00": "v\x00"},),
        source_url="https://example.com/\x00p",
        content_type="text/html\x00",
        raw_payload="<p>raw\x00html</p>",
        dom_snippet="<div>dom\x00</div>",
        created_at=now,
    )
    quarantine_repo.save_batch(tainted_batch)
    q_params = pool.executed[0].params
    assert q_params[3] == "1.0.0"
    assert isinstance(q_params[6], Jsonb)
    assert "\x00" not in str(q_params[6].obj)
    assert isinstance(q_params[7], Jsonb)
    assert q_params[7].obj == [{"title": "Broken", "k": "v"}]
    assert q_params[8] == "https://example.com/p"
    assert q_params[9] == "text/html"
    assert q_params[10] == "<p>rawhtml</p>"
    assert q_params[12] == "<div>dom</div>"

    # 3. RunRepository (create_run & finish_run)
    tainted_run = ScrapeRun(
        run_id=uuid4(),
        source_id="hn-main",
        connector_type=ConnectorType.HACKER_NEWS,
        selector_version="1.0\x00.0",
        status=RunStatus.RUNNING,
        started_at=now,
        null_rates={"body\x00": 0.5},
        error_message="err\x00msg",
        run_meta={"detail": "bad\x00meta"},
    )
    run_repo.create_run(tainted_run)
    c_params = pool.executed[1].params
    assert c_params[3] == "1.0.0"
    assert isinstance(c_params[12], Jsonb) and c_params[12].obj == {"body": 0.5}
    assert c_params[14] == "errmsg"
    assert isinstance(c_params[15], Jsonb) and c_params[15].obj == {"detail": "badmeta"}

    run_repo.finish_run(tainted_run.model_copy(update={"status": RunStatus.FAILED}))
    f_params = pool.executed[2].params
    assert isinstance(f_params[7], Jsonb) and f_params[7].obj == {"body": 0.5}
    assert f_params[9] == "errmsg"
    assert isinstance(f_params[10], Jsonb) and f_params[10].obj == {"detail": "badmeta"}

    # 4. CheckpointRepository
    cp_repo.save(SourceCheckpoint(source_id="hn-main", cursor="cur\x00-1", updated_at=now))
    assert pool.executed[3].params[:2] == ("hn-main", "cur-1")

    # 5. HttpCache
    cache_repo.put(
        HttpCacheEntry(
            url="https://example.com/feed",
            etag='"et\x00ag"',
            last_modified="Mon\x00, 01 Jan 2026",
            status_code=200,
            updated_at=now,
        )
    )
    assert pool.executed[4].params[:3] == (
        "https://example.com/feed",
        '"etag"',
        "Mon, 01 Jan 2026",
    )


def test_selector_repo_rejects_nul_bytes_without_mutating_spec_yaml() -> None:
    pool = FakePool()
    repo = PostgresSelectorRepository(pool)
    tainted_yaml_rec = _make_selector_record().model_copy(
        update={"spec_yaml": "version: '1.0\x00.0'\n"}
    )
    tainted_ver_rec = _make_selector_record(version="1.0\x00.0")

    for rec in (tainted_yaml_rec, tainted_ver_rec):
        with pytest.raises(ValueError, match="selector_versions fields cannot contain NUL bytes"):
            repo.save_version(rec, activate=True)
        with pytest.raises(ValueError, match="selector_versions fields cannot contain NUL bytes"):
            repo.seed_from_yaml(rec)

    assert pool.executed == []
    assert pool.transactions_started == 0


def test_mention_repo_list_mentions_tag_search_escaping_and_count_by_source() -> None:
    now = datetime(2026, 2, 10, 12, 0, tzinfo=UTC)
    row: tuple[Any, ...] = (
        "hn-main",
        "ext-99",
        "https://example.com/posts/99",
        None,
        "bob",
        now,
        now,
        "100% bug_fix \\ path",
        "Mention body",
        None,
        ["bug_report"],
        "d" * 64,
        to_pg_bigint(123),
        None,
        "1.0.0+12345678",
        {},
    )
    pool = FakePool(
        results=[
            [row],
            [row],
            [("hn-main", 12), ("discourse-main", 4)],
            [("hn-main", 12)],
        ]
    )
    repo = PostgresMentionRepository(pool)

    # Tag and wildcard-laden search text
    matched = repo.list_mentions(
        source_id="hn-main",
        tag="bug_report",
        search=r"%_\\",
        limit=10,
    )
    assert len(matched) == 1
    sql_0 = pool.executed[0].sql
    assert "tags @> ARRAY[%s]::text[]" in sql_0
    assert "(COALESCE(title, '') ILIKE %s ESCAPE '\\' OR body ILIKE %s ESCAPE '\\')" in sql_0
    expected_pattern = r"%\%\_\\\\%"
    assert pool.executed[0].params == (
        "hn-main",
        "bug_report",
        expected_pattern,
        expected_pattern,
        10,
        0,
    )

    # Blank tag/search are ignored
    repo.list_mentions(tag="   ", search="  ", limit=5)
    assert "ARRAY[" not in pool.executed[1].sql
    assert "ILIKE" not in pool.executed[1].sql
    assert pool.executed[1].params == (5, 0)

    # count_by_source (all vs filtered)
    counts_all = repo.count_by_source()
    assert counts_all == {"hn-main": 12, "discourse-main": 4}
    assert "WHERE" not in pool.executed[2].sql
    assert pool.executed[2].params == ()

    counts_one = repo.count_by_source("hn-main")
    assert counts_one == {"hn-main": 12}
    assert "WHERE source_id = %s" in pool.executed[3].sql
    assert pool.executed[3].params == ("hn-main",)


def test_run_repo_latest_runs_and_quarantine_pending_counts() -> None:
    now = datetime(2026, 2, 10, 12, 0, tzinfo=UTC)
    run_id = uuid4()
    run_row = (
        run_id,
        "hn-main",
        "hacker_news",
        "1.0.0+12345678",
        "succeeded",
        now,
        now,
        15,
        12,
        2,
        1,
        0,
        {"title": 0.0},
        True,
        None,
        {"page": 1},
    )
    run_pool = FakePool(results=[[run_row], [run_row]])
    run_repo = PostgresRunRepository(run_pool)

    latest_all = run_repo.get_latest_runs_by_source()
    assert set(latest_all) == {"hn-main"}
    assert latest_all["hn-main"].run_id == run_id
    assert latest_all["hn-main"].status == RunStatus.SUCCEEDED
    assert latest_all["hn-main"].items_fetched == 15
    assert "SELECT DISTINCT ON (source_id)" in run_pool.executed[0].sql
    assert "ORDER BY source_id, started_at DESC" in run_pool.executed[0].sql
    assert run_pool.executed[0].params == ()

    latest_one = run_repo.get_latest_runs_by_source("hn-main")
    assert latest_one["hn-main"].run_id == run_id
    assert "WHERE source_id = %s" in run_pool.executed[1].sql
    assert run_pool.executed[1].params == ("hn-main",)

    q_pool = FakePool(results=[[("hn-main", 3), ("rss-main", 1)], [("hn-main", 3)]])
    q_repo = PostgresQuarantineRepository(q_pool)

    pending_all = q_repo.count_pending_by_source()
    assert pending_all == {"hn-main": 3, "rss-main": 1}
    assert "status = 'pending_review'" in q_pool.executed[0].sql
    assert q_pool.executed[0].params == ()

    pending_one = q_repo.count_pending_by_source("hn-main")
    assert pending_one == {"hn-main": 3}
    assert "AND source_id = %s" in q_pool.executed[1].sql
    assert q_pool.executed[1].params == ("hn-main",)


def test_mention_repo_get_by_key_hit_and_miss() -> None:
    now = datetime(2026, 2, 10, 12, 0, tzinfo=UTC)
    row: tuple[Any, ...] = (
        "hn-main",
        "ext-77",
        "https://example.com/posts/77",
        "thread-77",
        "carol",
        now,
        now,
        "Key lookup title",
        "Full body text",
        Decimal("95.0"),
        ["reliability"],
        "e" * 64,
        to_pg_bigint(987654321),
        None,
        "1.0.0+12345678",
        {"score": 42},
    )
    pool = FakePool(results=[[row], []])
    repo = PostgresMentionRepository(pool)

    found = repo.get_by_key("hn-main", "ext-77")
    assert found is not None
    assert found.source_id == "hn-main"
    assert found.external_id == "ext-77"
    assert found.raw_meta == {"score": 42}
    assert "WHERE source_id = %s AND external_id = %s" in pool.executed[0].sql
    assert pool.executed[0].params == ("hn-main", "ext-77")

    missing = repo.get_by_key("hn-main", "does-not-exist")
    assert missing is None
    assert pool.executed[1].params == ("hn-main", "does-not-exist")


def test_postgres_mention_repo_compile_filters_and_extra_field_keys() -> None:
    until = datetime(2026, 2, 10, 15, 0, tzinfo=UTC)
    pool = FakePool(results=[[], [("availability",), ("price",)], [("price",)]])
    repo = PostgresMentionRepository(pool)

    # Empty-sequence guards short-circuit without executing SQL
    assert repo.list_mentions(source_ids=[]) == ()
    assert repo.list_mentions(presets=[]) == ()
    assert repo.list_mentions(tags=[]) == ()
    assert repo.list_extra_field_keys(source_ids=[]) == ()
    assert len(pool.executed) == 0

    # Multi-filter SQL generation
    assert (
        repo.list_mentions(
            source_ids=["src-a", "src-b"],
            presets=["product", "article"],
            tags=["deals", "books"],
            until=until,
            limit=50,
            offset=5,
        )
        == ()
    )
    sql_0 = pool.executed[0].sql
    assert "source_id = ANY(%s)" in sql_0
    assert "schema_preset = ANY(%s)" in sql_0
    assert "fetched_at <= %s" in sql_0
    assert "tags && %s::text[]" in sql_0
    assert pool.executed[0].params == (
        ["src-a", "src-b"],
        ["product", "article"],
        until,
        ["deals", "books"],
        50,
        5,
    )

    # list_extra_field_keys global + filtered
    assert repo.list_extra_field_keys() == ("availability", "price")
    assert "LATERAL jsonb_object_keys(extra_fields) AS k ORDER BY k ASC" in pool.executed[1].sql
    assert pool.executed[1].params == ()

    assert repo.list_extra_field_keys(source_ids=["src-a"]) == ("price",)
    assert "WHERE source_id = ANY(%s) ORDER BY k ASC" in pool.executed[2].sql
    assert pool.executed[2].params == (["src-a"],)

