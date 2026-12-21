from __future__ import annotations

import os
import threading
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import uuid4

import pytest

from faramir.domain import (
    AlertSeverity,
    ChangeEvent,
    ChangeEventType,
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
)
from faramir.infrastructure.db import (
    ConnectionPoolLike,
    PostgresChangeEventRepository,
    PostgresCheckpointRepository,
    PostgresHttpCache,
    PostgresMentionRepository,
    PostgresQuarantineRepository,
    PostgresRunRepository,
    PostgresSelectorRepository,
    create_pool,
    run_migrations,
)
from faramir.infrastructure.db.sqlite import (
    SqliteChangeEventRepository,
    SqliteCheckpointRepository,
    SqliteDatabase,
    SqliteHttpCache,
    SqliteMentionRepository,
    SqliteQuarantineRepository,
    SqliteRunRepository,
    SqliteSelectorRepository,
    run_sqlite_migrations,
)
from faramir.interfaces.health import check_db_health
from faramir.ports import (
    ChangeEventRepository,
    CheckpointRepository,
    HttpCache,
    MentionRepository,
    QuarantineRepository,
    RunRepository,
    SelectorRepository,
)

_TEST_DB_URL = os.getenv("TEST_DATABASE_URL", "")
_REPO_ROOT = Path(__file__).resolve().parents[2]
_PG_MIGRATIONS_DIR = _REPO_ROOT / "migrations"
_SQLITE_MIGRATIONS_DIR = _REPO_ROOT / "migrations" / "sqlite"


@dataclass(frozen=True)
class RepoBundle:
    backend: str
    pool: ConnectionPoolLike
    mention_repo: MentionRepository
    run_repo: RunRepository
    checkpoint_repo: CheckpointRepository
    selector_repo: SelectorRepository
    quarantine_repo: QuarantineRepository
    change_repo: ChangeEventRepository
    http_cache: HttpCache
    source_id: str
    cache_url: str

    def backdate_mention_updated_at(self, source_id: str, external_id: str) -> str | datetime:
        """Backdate mentions.updated_at by 1 minute and return the stored value."""
        if isinstance(self.pool, SqliteDatabase):
            backdated = (datetime.now(UTC) - timedelta(minutes=1)).strftime(
                "%Y-%m-%dT%H:%M:%S.%fZ"
            )
            with self.pool.transaction() as conn, conn.cursor() as cur:
                cur.execute(
                    "UPDATE mentions SET updated_at = ? WHERE source_id = ? AND external_id = ?",
                    (backdated, source_id, external_id),
                )
            return backdated

        with self.pool.connection() as conn, conn.transaction(), conn.cursor() as cur:
            cur.execute(
                "UPDATE mentions SET updated_at = updated_at - INTERVAL '1 minute' "
                "WHERE source_id = %s AND external_id = %s RETURNING updated_at",
                (source_id, external_id),
            )
            row = cur.fetchone()
            assert row is not None
            result: datetime = row[0]
            return result

    def read_mention_updated_and_cluster(
        self, source_id: str, external_id: str
    ) -> tuple[Any, str | None]:
        placeholder = "?" if isinstance(self.pool, SqliteDatabase) else "%s"
        with self.pool.connection() as conn, conn.cursor() as cur:
            cur.execute(
                "SELECT updated_at, near_dup_cluster_id FROM mentions "
                f"WHERE source_id = {placeholder} AND external_id = {placeholder}",
                (source_id, external_id),
            )
            row = cur.fetchone()
            assert row is not None
            return row[0], (str(row[1]) if row[1] is not None else None)


@pytest.fixture(params=["sqlite_memory", "sqlite_file", "postgres"])
def repo_bundle(request: pytest.FixtureRequest, tmp_path: Path) -> Iterator[RepoBundle]:
    backend = str(request.param)
    source_id = f"ct-{uuid4().hex[:12]}"
    cache_url = f"https://example.com/{source_id}/feed"

    if backend == "postgres":
        if not _TEST_DB_URL:
            pytest.skip("TEST_DATABASE_URL not set")
        pool = create_pool(_TEST_DB_URL, min_size=1, max_size=3, timeout=10.0)
        migrated = False
        try:
            run_migrations(pool, _PG_MIGRATIONS_DIR)
            migrated = True
            assert run_migrations(pool, _PG_MIGRATIONS_DIR) == ()
            yield RepoBundle(
                backend=backend,
                pool=pool,
                mention_repo=PostgresMentionRepository(pool),
                run_repo=PostgresRunRepository(pool),
                checkpoint_repo=PostgresCheckpointRepository(pool),
                selector_repo=PostgresSelectorRepository(pool),
                quarantine_repo=PostgresQuarantineRepository(pool),
                change_repo=PostgresChangeEventRepository(pool),
                http_cache=PostgresHttpCache(pool),
                source_id=source_id,
                cache_url=cache_url,
            )
        finally:
            try:
                if migrated:
                    with pool.connection() as conn, conn.transaction(), conn.cursor() as cur:
                        cur.execute(
                            "DELETE FROM change_events WHERE source_id = %s",
                            (source_id,),
                        )
                        cur.execute(
                            "DELETE FROM mention_presence_state WHERE source_id = %s",
                            (source_id,),
                        )
                        cur.execute(
                            "DELETE FROM quarantined_batches WHERE source_id = %s",
                            (source_id,),
                        )
                        cur.execute("DELETE FROM mentions WHERE source_id = %s", (source_id,))
                        cur.execute("DELETE FROM scrape_runs WHERE source_id = %s", (source_id,))
                        cur.execute(
                            "DELETE FROM source_checkpoints WHERE source_id = %s",
                            (source_id,),
                        )
                        cur.execute(
                            "DELETE FROM selector_versions WHERE source_id = %s",
                            (source_id,),
                        )
                        cur.execute("DELETE FROM http_cache_entries WHERE url = %s", (cache_url,))
            finally:
                pool.close()
        return

    db_url = (
        "sqlite:///:memory:"
        if backend == "sqlite_memory"
        else f"sqlite:///{(tmp_path / 'contract.db').as_posix()}"
    )
    db = SqliteDatabase(db_url)
    try:
        applied = run_sqlite_migrations(db, _SQLITE_MIGRATIONS_DIR)
        assert applied == (
            "001_initial_schema.sql",
            "002_extraction_schemas.sql",
            "003_change_events.sql",
        )
        assert run_sqlite_migrations(db, _SQLITE_MIGRATIONS_DIR) == ()
        yield RepoBundle(
            backend=backend,
            pool=db,
            mention_repo=SqliteMentionRepository(db),
            run_repo=SqliteRunRepository(db),
            checkpoint_repo=SqliteCheckpointRepository(db),
            selector_repo=SqliteSelectorRepository(db),
            quarantine_repo=SqliteQuarantineRepository(db),
            change_repo=SqliteChangeEventRepository(db),
            http_cache=SqliteHttpCache(db),
            source_id=source_id,
            cache_url=cache_url,
        )
    finally:
        db.close()


def test_repository_contract_full_parity(repo_bundle: RepoBundle) -> None:
    assert isinstance(repo_bundle.pool, ConnectionPoolLike)
    assert isinstance(repo_bundle.mention_repo, MentionRepository)
    assert isinstance(repo_bundle.run_repo, RunRepository)
    assert isinstance(repo_bundle.checkpoint_repo, CheckpointRepository)
    assert isinstance(repo_bundle.selector_repo, SelectorRepository)
    assert isinstance(repo_bundle.quarantine_repo, QuarantineRepository)
    assert isinstance(repo_bundle.change_repo, ChangeEventRepository)
    assert isinstance(repo_bundle.http_cache, HttpCache)

    # Health probe parity
    health = check_db_health(repo_bundle.pool)
    assert health.healthy is True
    assert health.db_ok is True

    source_id = repo_bundle.source_id
    cache_url = repo_bundle.cache_url
    now = datetime.now(UTC)

    # 1. RunRepository: 0 runs, even median, odd median, latest run
    empty_baseline = repo_bundle.run_repo.get_volume_baseline(source_id, window_days=7)
    assert empty_baseline.run_count == 0
    assert empty_baseline.median_items == 0.0
    with pytest.raises(ValueError, match="window_days"):
        repo_bundle.run_repo.get_volume_baseline(source_id, window_days=0)

    for offset_sec, fetched in ((0, 10), (1, 30)):
        r = ScrapeRun(
            run_id=uuid4(),
            source_id=source_id,
            connector_type=ConnectorType.HACKER_NEWS,
            selector_version="1.0.0+aaaaaaaa",
            status=RunStatus.RUNNING,
            started_at=now + timedelta(seconds=offset_sec),
        )
        repo_bundle.run_repo.create_run(r)
        repo_bundle.run_repo.finish_run(
            r.model_copy(
                update={
                    "status": RunStatus.SUCCEEDED,
                    "finished_at": now + timedelta(seconds=offset_sec + 1),
                    "items_fetched": fetched,
                    "contract_passed": True,
                    "null_rates": {"title": 0.0},
                    "run_meta": {"note": "clean\x00ok"},
                }
            )
        )
    even_baseline = repo_bundle.run_repo.get_volume_baseline(source_id, window_days=7)
    assert even_baseline.run_count == 2
    assert even_baseline.median_items == pytest.approx(20.0)

    third_run = ScrapeRun(
        run_id=uuid4(),
        source_id=source_id,
        connector_type=ConnectorType.HACKER_NEWS,
        selector_version="1.0.0+aaaaaaaa",
        status=RunStatus.RUNNING,
        started_at=now + timedelta(seconds=2),
    )
    repo_bundle.run_repo.create_run(third_run)
    repo_bundle.run_repo.finish_run(
        third_run.model_copy(
            update={
                "status": RunStatus.SUCCEEDED,
                "finished_at": now + timedelta(seconds=3),
                "items_fetched": 90,
                "contract_passed": True,
            }
        )
    )
    odd_baseline = repo_bundle.run_repo.get_volume_baseline(source_id, window_days=7)
    assert odd_baseline.run_count == 3
    assert odd_baseline.median_items == pytest.approx(30.0)

    parent_run = ScrapeRun(
        run_id=uuid4(),
        source_id=source_id,
        connector_type=ConnectorType.HACKER_NEWS,
        selector_version="1.0.0+aaaaaaaa",
        status=RunStatus.RUNNING,
        started_at=now + timedelta(seconds=4),
        error_message="warn\x00msg",
    )
    repo_bundle.run_repo.create_run(parent_run)
    latest_runs = repo_bundle.run_repo.get_latest_runs_by_source(source_id=source_id)
    assert latest_runs[source_id].run_id == parent_run.run_id
    assert latest_runs[source_id].error_message == "warnmsg"

    # 2. MentionRepository: empty early returns, in-batch dedupe, high-bit simhash, updated_at
    assert repo_bundle.mention_repo.upsert_batch([], parent_run.run_id) == 0
    assert repo_bundle.mention_repo.find_existing_urls([]) == {}

    high_bit_simhash = (1 << 63) + 123456
    stale_mention = Mention(
        source_id=source_id,
        external_id="item-1",
        canonical_url=f"https://example.com/{source_id}/item-1",
        fetched_at=now,
        published_at=now,
        title="Stale Title",
        body="Stale body",
        rating=50.0,
        tags=("old",),
        content_hash="9" * 64,
        simhash=1,
        selector_version="1.0.0+aaaaaaaa",
    )
    mention = Mention(
        source_id=source_id,
        external_id="item-1",
        canonical_url=f"https://example.com/{source_id}/item-1",
        fetched_at=now,
        published_at=now,
        title="Initial\x00 Title",
        body="Initial\x00 body",
        rating=90.0,
        tags=("tag-a",),
        content_hash="a" * 64,
        simhash=high_bit_simhash,
        selector_version="1.0.0+aaaaaaaa",
        raw_meta={"k\x00": "v\x00"},
    )
    assert repo_bundle.mention_repo.upsert_batch([stale_mention, mention], parent_run.run_id) == 1

    clean_mention = mention.model_copy(
        update={"title": "Initial Title", "body": "Initial body", "raw_meta": {"k": "v"}}
    )
    backdated_at = repo_bundle.backdate_mention_updated_at(source_id, "item-1")
    # Identical re-upsert preserves updated_at
    assert repo_bundle.mention_repo.upsert_batch([clean_mention], parent_run.run_id) == 1
    after_noop_updated, _ = repo_bundle.read_mention_updated_and_cluster(source_id, "item-1")
    assert after_noop_updated == backdated_at

    # Content edit bumps updated_at and COALESCE preserves first non-null cluster id
    edited = clean_mention.model_copy(
        update={
            "body": "Edited body",
            "content_hash": "b" * 64,
            "near_dup_cluster_id": "cluster-1",
        }
    )
    assert repo_bundle.mention_repo.upsert_batch([edited], parent_run.run_id) == 1
    assert (
        repo_bundle.mention_repo.upsert_batch(
            [edited.model_copy(update={"near_dup_cluster_id": "cluster-2"})],
            parent_run.run_id,
        )
        == 1
    )
    after_edit_updated, cluster_id = repo_bundle.read_mention_updated_and_cluster(
        source_id, "item-1"
    )
    assert after_edit_updated > backdated_at
    assert cluster_id == "cluster-1"

    # Insert second mention with published_at=None to verify NULLS LAST ordering
    undated = Mention(
        source_id=source_id,
        external_id="item-undated",
        canonical_url=f"https://example.com/{source_id}/item-undated",
        fetched_at=now + timedelta(seconds=1),
        published_at=None,
        title="Undated Item",
        body="No publication timestamp",
        tags=("tag-b",),
        content_hash="c" * 64,
        simhash=42,
        selector_version="1.0.0+aaaaaaaa",
    )
    assert repo_bundle.mention_repo.upsert_batch([undated], parent_run.run_id) == 1

    assert repo_bundle.mention_repo.find_existing_urls([mention.canonical_url]) == {
        mention.canonical_url: (source_id, "item-1")
    }
    simhashes = repo_bundle.mention_repo.find_recent_simhashes(now - timedelta(minutes=5))
    assert any(c.simhash == high_bit_simhash for c in simhashes)

    listed = repo_bundle.mention_repo.list_mentions(
        source_id=source_id,
        since=now - timedelta(minutes=5),
        limit=10,
    )
    assert [m.external_id for m in listed] == ["item-1", "item-undated"]
    assert listed[0].simhash == high_bit_simhash
    assert listed[0].rating == pytest.approx(90.0)
    assert listed[0].tags == ("tag-a",)
    assert listed[0].near_dup_cluster_id == "cluster-1"
    assert listed[0].raw_meta == {"k": "v"}

    assert repo_bundle.mention_repo.count_by_source(source_id=source_id) == {source_id: 2}
    assert len(repo_bundle.mention_repo.list_mentions(source_id=source_id, tag="tag-a")) == 1
    assert repo_bundle.mention_repo.list_mentions(source_id=source_id, tag="missing") == ()
    assert (
        len(repo_bundle.mention_repo.list_mentions(source_id=source_id, search="EDITED BODY")) == 1
    )
    assert repo_bundle.mention_repo.list_mentions(source_id=source_id, search="%_\\") == ()
    assert len(repo_bundle.mention_repo.list_mentions(source_id=source_id, limit=1, offset=1)) == 1
    assert repo_bundle.mention_repo.list_mentions(source_id=source_id, limit=10, offset=2) == ()

    with pytest.raises(ValueError, match="limit"):
        repo_bundle.mention_repo.list_mentions(limit=0)
    with pytest.raises(ValueError, match="offset"):
        repo_bundle.mention_repo.list_mentions(offset=-1)
    with pytest.raises(ValueError, match="Naive datetime"):
        repo_bundle.mention_repo.list_mentions(since=datetime(2026, 1, 1, 0, 0))

    by_key = repo_bundle.mention_repo.get_by_key(source_id, "item-1")
    assert by_key is not None
    assert by_key.body == "Edited body"
    assert by_key.schema_preset == "mention"
    assert by_key.extra_fields == {}
    assert repo_bundle.mention_repo.get_by_key(source_id, "missing") is None

    # 2b. Phase 2.2: schema_preset, NUL-sanitized extra_fields & extra_fields updated_at dirty check
    product_item = Mention(
        source_id=source_id,
        external_id="prod-1",
        canonical_url=f"https://example.com/{source_id}/prod-1",
        fetched_at=now,
        published_at=now,
        title="A Light in the Attic",
        body="A Light in the Attic",
        content_hash="d" * 64,
        simhash=999,
        selector_version="1.0.0+aaaaaaaa",
        schema_preset="product",
        extra_fields={
            "price": 51.77,
            "availability": "In\x00 stock",
            "sku": "BK-100",
            "sku\x00": "tainted",
        },
    )
    assert repo_bundle.mention_repo.upsert_batch([product_item], parent_run.run_id) == 1
    loaded_prod = repo_bundle.mention_repo.get_by_key(source_id, "prod-1")
    assert loaded_prod is not None
    assert loaded_prod.schema_preset == "product"
    assert loaded_prod.extra_fields == {
        "price": 51.77,
        "availability": "In stock",
        "sku": "BK-100",
    }

    clean_prod = loaded_prod
    prod_backdated = repo_bundle.backdate_mention_updated_at(source_id, "prod-1")
    assert repo_bundle.mention_repo.upsert_batch([clean_prod], parent_run.run_id) == 1
    prod_after_noop, _ = repo_bundle.read_mention_updated_and_cluster(source_id, "prod-1")
    assert prod_after_noop == prod_backdated

    # Updating ONLY extra_fields["price"] (same content_hash) strictly advances updated_at
    price_changed = clean_prod.model_copy(
        update={
            "extra_fields": {
                "price": 45.0,
                "availability": "In stock",
                "sku": "BK-100",
            }
        }
    )
    assert repo_bundle.mention_repo.upsert_batch([price_changed], parent_run.run_id) == 1
    prod_after_price, _ = repo_bundle.read_mention_updated_and_cluster(source_id, "prod-1")
    assert prod_after_price > prod_backdated
    reloaded_prod = repo_bundle.mention_repo.get_by_key(source_id, "prod-1")
    assert reloaded_prod is not None
    assert reloaded_prod.extra_fields["price"] == 45.0

    # 3. CheckpointRepository
    assert repo_bundle.checkpoint_repo.get(source_id) is None
    cp1 = SourceCheckpoint(
        source_id=source_id,
        cursor="next-1",
        last_published_at=now,
        updated_at=now,
    )
    repo_bundle.checkpoint_repo.save(cp1)
    loaded_cp1 = repo_bundle.checkpoint_repo.get(source_id)
    assert loaded_cp1 is not None
    assert loaded_cp1.cursor == "next-1"
    repo_bundle.checkpoint_repo.save(
        cp1.model_copy(update={"cursor": "next-2", "updated_at": now + timedelta(seconds=5)})
    )
    loaded_cp2 = repo_bundle.checkpoint_repo.get(source_id)
    assert loaded_cp2 is not None
    assert loaded_cp2.cursor == "next-2"

    # 4. SelectorRepository: all seed_from_yaml branches, save_version created_by, NUL validation
    seed_1 = SelectorVersionRecord(
        source_id=source_id,
        connector_type=ConnectorType.HACKER_NEWS,
        version="1.0.0+11111111",
        tier=ConnectorTier.API_FEED,
        spec_yaml="version: '1.0.0'\n",
        spec_hash="1" * 64,
        created_by=SelectorOrigin.GIT_SEED,
        created_at=now,
    )
    seed_2 = SelectorVersionRecord(
        source_id=source_id,
        connector_type=ConnectorType.HACKER_NEWS,
        version="1.1.0+33333333",
        tier=ConnectorTier.API_FEED,
        spec_yaml="version: '1.1.0'\n",
        spec_hash="3" * 64,
        created_by=SelectorOrigin.GIT_SEED,
        created_at=now + timedelta(seconds=1),
    )
    healed = SelectorVersionRecord(
        source_id=source_id,
        connector_type=ConnectorType.HACKER_NEWS,
        version="1.0.1+22222222",
        tier=ConnectorTier.API_FEED,
        spec_yaml="version: '1.0.1'\n",
        spec_hash="2" * 64,
        created_by=SelectorOrigin.SELF_HEAL_LLM,
        created_at=now + timedelta(seconds=2),
    )

    # Fresh insert + idempotent re-seed
    seeded = repo_bundle.selector_repo.seed_from_yaml(seed_1)
    assert seeded.is_active is True
    assert repo_bundle.selector_repo.seed_from_yaml(seed_1).version == seed_1.version

    # New git_seed supersedes active git_seed, and rollback reactivates seed_1
    assert repo_bundle.selector_repo.seed_from_yaml(seed_2).version == seed_2.version
    assert repo_bundle.selector_repo.seed_from_yaml(seed_1).version == seed_1.version

    # Self-healed activation protected from git_seed unless force_activate=True
    saved_healed = repo_bundle.selector_repo.save_version(healed, activate=True)
    assert saved_healed.is_active is True
    assert repo_bundle.selector_repo.seed_from_yaml(seed_1).version == healed.version

    seed_3 = SelectorVersionRecord(
        source_id=source_id,
        connector_type=ConnectorType.HACKER_NEWS,
        version="2.0.0+44444444",
        tier=ConnectorTier.API_FEED,
        spec_yaml="version: '2.0.0'\n",
        spec_hash="4" * 64,
        created_by=SelectorOrigin.GIT_SEED,
        created_at=now + timedelta(seconds=3),
    )
    assert repo_bundle.selector_repo.seed_from_yaml(seed_3).version == healed.version
    assert (
        repo_bundle.selector_repo.seed_from_yaml(seed_1, force_activate=True).version
        == seed_1.version
    )

    # save_version conflict: activate=False preserves created_by; activate=True updates it
    inactive_conflict = repo_bundle.selector_repo.save_version(
        seed_2.model_copy(update={"created_by": SelectorOrigin.SELF_HEAL_LLM}),
        activate=False,
    )
    assert inactive_conflict.is_active is False
    assert inactive_conflict.created_by == SelectorOrigin.GIT_SEED

    memory_reactivated = repo_bundle.selector_repo.save_version(
        seed_1.model_copy(
            update={
                "created_by": SelectorOrigin.SELF_HEAL_MEMORY,
                "is_active": True,
                "verified_at": now,
            }
        ),
        activate=True,
    )
    assert memory_reactivated.is_active is True
    assert memory_reactivated.created_by == SelectorOrigin.SELF_HEAL_MEMORY
    assert len(repo_bundle.selector_repo.list_history(source_id, limit=10)) == 4

    with pytest.raises(ValueError, match="NUL bytes"):
        repo_bundle.selector_repo.save_version(
            seed_1.model_copy(update={"spec_yaml": "version: '1.0.0'\x00\n"}),
            activate=False,
        )

    # 5. QuarantineRepository
    batch = QuarantinedBatch(
        batch_id=uuid4(),
        run_id=parent_run.run_id,
        source_id=source_id,
        selector_version="1.0.0+aaaaaaaa",
        status=QuarantineStatus.PENDING_REVIEW,
        item_count=1,
        violations=(
            ContractViolation(
                rule_name="null_rate",
                message="Body\x00 null rate exceeded",
                severity=AlertSeverity.CRITICAL,
            ),
        ),
        sample_mentions=({"external_id": "item-1\x00"},),
        source_url=cache_url,
        content_type="text/html",
        raw_payload="<html>\x00body</html>",
        dom_snippet="<div>\x00frag</div>",
        created_at=now,
    )
    repo_bundle.quarantine_repo.save_batch(batch)
    assert repo_bundle.quarantine_repo.count_pending_by_source(source_id=source_id) == {
        source_id: 1
    }
    pending = repo_bundle.quarantine_repo.list_pending(source_id)
    assert len(pending) == 1
    assert pending[0].batch_id == batch.batch_id
    assert pending[0].source_url == cache_url
    assert pending[0].content_type == "text/html"
    assert pending[0].raw_payload == "<html>body</html>"
    assert pending[0].dom_snippet == "<div>frag</div>"
    assert pending[0].violations[0].message == "Body null rate exceeded"
    assert (
        len(
            repo_bundle.quarantine_repo.list_by_status(
                QuarantineStatus.PENDING_REVIEW, source_id, limit=1
            )
        )
        == 1
    )
    with pytest.raises(ValueError, match="limit"):
        repo_bundle.quarantine_repo.list_by_status(QuarantineStatus.PENDING_REVIEW, limit=0)
    with pytest.raises(ValueError, match="pending_review"):
        repo_bundle.quarantine_repo.mark_resolved(batch.batch_id, QuarantineStatus.PENDING_REVIEW)

    repo_bundle.quarantine_repo.mark_resolved(batch.batch_id, QuarantineStatus.HEALED)
    assert repo_bundle.quarantine_repo.count_pending_by_source(source_id=source_id) == {}
    assert repo_bundle.quarantine_repo.list_pending(source_id) == ()
    healed_batches = repo_bundle.quarantine_repo.list_by_status(QuarantineStatus.HEALED, source_id)
    assert len(healed_batches) == 1
    assert healed_batches[0].resolved_at is not None

    # 6. HttpCache
    assert repo_bundle.http_cache.get(cache_url) is None
    cache_entry = HttpCacheEntry(
        url=cache_url,
        etag='"etag-1"',
        last_modified="Mon, 14 Dec 2026 00:00:00 GMT",
        status_code=200,
        updated_at=now,
    )
    repo_bundle.http_cache.put(cache_entry)
    loaded_cache = repo_bundle.http_cache.get(cache_url)
    assert loaded_cache is not None
    assert loaded_cache.etag == '"etag-1"'
    repo_bundle.http_cache.put(
        cache_entry.model_copy(
            update={
                "etag": '"etag-2"',
                "status_code": 304,
                "updated_at": now + timedelta(seconds=5),
            }
        )
    )
    updated_cache = repo_bundle.http_cache.get(cache_url)
    assert updated_cache is not None
    assert updated_cache.etag == '"etag-2"'
    assert updated_cache.status_code == 304


def test_sqlite_multithreaded_concurrent_writes_and_windows_cleanup(tmp_path: Path) -> None:
    db_path = tmp_path / "threaded.db"
    db_url = f"sqlite:///{db_path.as_posix()}"
    db = SqliteDatabase(db_url)
    run_sqlite_migrations(db, _SQLITE_MIGRATIONS_DIR)

    mention_repo = SqliteMentionRepository(db)
    run_repo = SqliteRunRepository(db)
    errors: list[Exception] = []
    barrier = threading.Barrier(4)

    def _worker(worker_idx: int) -> None:
        try:
            barrier.wait(timeout=5.0)
            source_id = f"worker-{worker_idx}"
            now = datetime.now(UTC)
            for iteration in range(10):
                run = ScrapeRun(
                    run_id=uuid4(),
                    source_id=source_id,
                    connector_type=ConnectorType.RSS_ATOM,
                    selector_version="1.0.0+12345678",
                    status=RunStatus.RUNNING,
                    started_at=now + timedelta(milliseconds=iteration),
                )
                run_repo.create_run(run)
                mention = Mention(
                    source_id=source_id,
                    external_id=f"item-{iteration}",
                    canonical_url=f"https://example.com/{source_id}/{iteration}",
                    fetched_at=now + timedelta(milliseconds=iteration),
                    published_at=now + timedelta(milliseconds=iteration),
                    title=f"Worker {worker_idx} item {iteration}",
                    body="Concurrent SQLite write verification",
                    content_hash=f"{worker_idx:01x}" * 64,
                    simhash=(1 << 63) + worker_idx * 100 + iteration,
                    selector_version="1.0.0+12345678",
                )
                mention_repo.upsert_batch([mention], run.run_id)
                run_repo.finish_run(
                    run.model_copy(
                        update={
                            "status": RunStatus.SUCCEEDED,
                            "finished_at": now + timedelta(milliseconds=iteration + 1),
                            "items_fetched": 1,
                            "items_upserted": 1,
                            "contract_passed": True,
                        }
                    )
                )
                status = check_db_health(db)
                assert status.healthy is True
                assert status.db_ok is True
        except Exception as exc:  # pragma: no cover - surfaced in assertion below
            errors.append(exc)

    threads = [threading.Thread(target=_worker, args=(idx,)) for idx in range(4)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=30.0)
        assert not t.is_alive()

    assert errors == []
    counts = mention_repo.count_by_source()
    assert counts == {f"worker-{idx}": 10 for idx in range(4)}

    db.close()
    # Explicitly verify zero leaked Windows file handles by unlinking the SQLite DB file
    assert db_path.exists()
    db_path.unlink()
    assert not db_path.exists()


def test_mention_repo_compile_filters_and_extra_field_keys(repo_bundle: RepoBundle) -> None:
    now = datetime(2026, 12, 10, 12, 0, tzinfo=UTC)
    src_a = f"compile-a-{uuid4().hex[:6]}"
    src_b = f"compile-b-{uuid4().hex[:6]}"
    src_c = f"compile-c-{uuid4().hex[:6]}"
    run_id = uuid4()
    repo_bundle.run_repo.create_run(
        ScrapeRun(
            run_id=run_id,
            source_id=src_a,
            connector_type=ConnectorType.STATIC_HTML,
            selector_version="1.0.0+11111111",
            started_at=now,
            finished_at=now,
            status=RunStatus.SUCCEEDED,
        )
    )
    mentions = [
        Mention(
            source_id=src_a,
            external_id="a-1",
            canonical_url=f"https://example.com/{src_a}/1",
            fetched_at=now - timedelta(hours=2),
            published_at=now - timedelta(hours=2),
            title="Alpha Product",
            body="Alpha body",
            tags=("deals", "books"),
            content_hash="1" * 64,
            simhash=101,
            selector_version="1.0.0+11111111",
            schema_preset="product",
            extra_fields={"price": 15.0, "sku": "A1"},
        ),
        Mention(
            source_id=src_b,
            external_id="b-1",
            canonical_url=f"https://example.com/{src_b}/1",
            fetched_at=now - timedelta(hours=1),
            published_at=now - timedelta(hours=1),
            title="Beta Article",
            body="Beta body",
            tags=("engineering",),
            content_hash="2" * 64,
            simhash=102,
            selector_version="1.0.0+11111111",
            schema_preset="article",
            extra_fields={"reading_time": 5, "price": 0.0},
        ),
        Mention(
            source_id=src_c,
            external_id="c-1",
            canonical_url=f"https://example.com/{src_c}/1",
            fetched_at=now,
            published_at=now,
            title="Gamma Job",
            body="Gamma body",
            tags=("hiring",),
            content_hash="3" * 64,
            simhash=103,
            selector_version="1.0.0+11111111",
            schema_preset="job",
            extra_fields={"salary": "150k"},
        ),
    ]
    assert repo_bundle.mention_repo.upsert_batch(mentions, run_id) == 3

    # Multi-source source_ids filter + pagination ordering intact
    page0 = repo_bundle.mention_repo.list_mentions(
        source_ids=[src_a, src_b, src_c], limit=2, offset=0
    )
    page1 = repo_bundle.mention_repo.list_mentions(
        source_ids=[src_a, src_b, src_c], limit=2, offset=2
    )
    assert [m.external_id for m in page0] == ["c-1", "b-1"]
    assert [m.external_id for m in page1] == ["a-1"]

    # Presets filter
    by_presets = repo_bundle.mention_repo.list_mentions(
        source_ids=[src_a, src_b, src_c], presets=["product", "job"]
    )
    assert {m.external_id for m in by_presets} == {"a-1", "c-1"}

    # OR tags filter
    by_tags = repo_bundle.mention_repo.list_mentions(
        source_ids=[src_a, src_b, src_c], tags=["deals", "hiring"]
    )
    assert {m.external_id for m in by_tags} == {"a-1", "c-1"}

    # until filter (inclusive <=)
    by_until = repo_bundle.mention_repo.list_mentions(
        source_ids=[src_a, src_b, src_c], until=now - timedelta(hours=1)
    )
    assert {m.external_id for m in by_until} == {"a-1", "b-1"}

    with pytest.raises(ValueError, match="Naive datetime"):
        repo_bundle.mention_repo.list_mentions(until=datetime(2026, 12, 10, 12, 0))

    # Empty-sequence guards must return empty tuple without executing invalid IN () SQL
    assert repo_bundle.mention_repo.list_mentions(source_ids=[]) == ()
    assert repo_bundle.mention_repo.list_mentions(presets=[]) == ()
    assert repo_bundle.mention_repo.list_mentions(tags=[]) == ()

    # list_extra_field_keys: global, filtered by source_ids, and empty guard
    all_keys = repo_bundle.mention_repo.list_extra_field_keys()
    assert {"price", "reading_time", "salary", "sku"}.issubset(set(all_keys))
    ab_keys = repo_bundle.mention_repo.list_extra_field_keys(source_ids=[src_a, src_b])
    assert ab_keys == ("price", "reading_time", "sku")
    c_keys = repo_bundle.mention_repo.list_extra_field_keys(source_ids=[src_c])
    assert c_keys == ("salary",)
    assert repo_bundle.mention_repo.list_extra_field_keys(source_ids=[]) == ()


def test_find_by_keys_and_change_event_repo_contract_parity(
    repo_bundle: RepoBundle,
) -> None:
    """Verify PG/SQLite parity for find_by_keys (>900 chunking) and ChangeEventRepository."""
    source_id = repo_bundle.source_id
    now = datetime.now(UTC)
    run_id_1 = uuid4()
    run_id_2 = uuid4()

    for rid, offset_s in ((run_id_1, 0), (run_id_2, 10)):
        repo_bundle.run_repo.create_run(
            ScrapeRun(
                run_id=rid,
                source_id=source_id,
                connector_type=ConnectorType.STATIC_HTML,
                selector_version="1.0.0+11111111",
                status=RunStatus.RUNNING,
                started_at=now + timedelta(seconds=offset_s),
            )
        )

    # 1. find_by_keys: empty guard + >900 keys SQLite chunking
    assert repo_bundle.mention_repo.find_by_keys(source_id, ()) == {}

    total_keys = 950
    bulk_mentions = [
        Mention(
            source_id=source_id,
            external_id=f"bulk-{i:04d}",
            canonical_url=f"https://example.com/{source_id}/bulk/{i}",
            fetched_at=now,
            published_at=now,
            title=f"Item {i}",
            body=f"Body {i}",
            content_hash="a" * 64,
            simhash=i + 1,
            selector_version="1.0.0+11111111",
            extra_fields={"price": float(i)},
        )
        for i in range(total_keys)
    ]
    assert repo_bundle.mention_repo.upsert_batch(bulk_mentions, run_id_1) == total_keys
    query_ids = [f"bulk-{i:04d}" for i in range(total_keys)] + ["nonexistent-id", "bulk-0001"]
    found = repo_bundle.mention_repo.find_by_keys(source_id, query_ids)
    assert len(found) == total_keys
    assert "nonexistent-id" not in found
    assert found["bulk-0000"].extra_fields == {"price": 0.0}
    assert found["bulk-0949"].title == "Item 949"

    # 2. ChangeEventRepository: record_batch (with NUL sanitization), list_changes, count_changes
    assert repo_bundle.change_repo.record_batch(()) == 0
    ev_added = ChangeEvent(
        event_id=uuid4(),
        source_id=source_id,
        external_id="bulk-0001",
        canonical_url=f"https://example.com/{source_id}/bulk/1",
        title="Item\x00 1",
        event_type=ChangeEventType.ADDED,
        field_name=None,
        old_value=None,
        new_value="Item\x00 1",
        delta_pct=None,
        run_id=run_id_1,
        detected_at=now,
    )
    ev_changed = ChangeEvent(
        event_id=uuid4(),
        source_id=source_id,
        external_id="bulk-0001",
        canonical_url=f"https://example.com/{source_id}/bulk/1",
        title="Item 1",
        event_type=ChangeEventType.CHANGED,
        field_name="extra_fields.price",
        old_value="100.0",
        new_value="85.0",
        delta_pct=-15.0,
        run_id=run_id_2,
        detected_at=now + timedelta(seconds=5),
    )
    ev_removed = ChangeEvent(
        event_id=uuid4(),
        source_id=source_id,
        external_id="bulk-0002",
        canonical_url=f"https://example.com/{source_id}/bulk/2",
        title="Item 2",
        event_type=ChangeEventType.REMOVED,
        field_name=None,
        old_value="Item 2",
        new_value=None,
        delta_pct=None,
        run_id=run_id_2,
        detected_at=now + timedelta(seconds=10),
    )
    assert repo_bundle.change_repo.record_batch([ev_added, ev_changed, ev_removed]) == 3

    all_events = repo_bundle.change_repo.list_changes(source_id=source_id, limit=10)
    assert [e.event_type for e in all_events] == [
        ChangeEventType.REMOVED,
        ChangeEventType.CHANGED,
        ChangeEventType.ADDED,
    ]
    assert all_events[2].title == "Item 1"
    assert all_events[2].new_value == "Item 1"
    assert all_events[1].delta_pct == pytest.approx(-15.0)

    # Filtering + pagination
    only_changed = repo_bundle.change_repo.list_changes(
        source_id=source_id,
        event_type=ChangeEventType.CHANGED,
        field_name="extra_fields.price",
        run_id=run_id_2,
        since=now + timedelta(seconds=4),
    )
    assert len(only_changed) == 1
    assert only_changed[0].event_id == ev_changed.event_id

    page_0 = repo_bundle.change_repo.list_changes(source_id=source_id, limit=2, offset=0)
    page_1 = repo_bundle.change_repo.list_changes(source_id=source_id, limit=2, offset=2)
    assert len(page_0) == 2
    assert len(page_1) == 1
    assert page_1[0].event_id == ev_added.event_id

    assert repo_bundle.change_repo.count_changes(source_id=source_id) == 3
    assert (
        repo_bundle.change_repo.count_changes(
            source_id=source_id,
            event_type=ChangeEventType.CHANGED,
            since=now + timedelta(seconds=4),
        )
        == 1
    )

    with pytest.raises(ValueError, match="limit"):
        repo_bundle.change_repo.list_changes(limit=0)
    with pytest.raises(ValueError, match="offset"):
        repo_bundle.change_repo.list_changes(offset=-1)
    with pytest.raises(ValueError, match="miss_threshold"):
        repo_bundle.change_repo.record_presence_and_find_removals(
            source_id=source_id, seen_items=(), miss_threshold=0, observed_at=now
        )

    # 3. Presence tracking: >900 seen items + 2-run grace window + no duplicate removal + relist
    initial_seen = [
        (f"pres-{i:04d}", f"https://example.com/{source_id}/pres/{i}", f"Pres {i}")
        for i in range(950)
    ]
    r1 = repo_bundle.change_repo.record_presence_and_find_removals(
        source_id=source_id,
        seen_items=initial_seen,
        miss_threshold=2,
        observed_at=now,
    )
    assert r1.newly_removed == ()
    assert r1.relisted_ids == frozenset()

    # Run 2: pres-0000 missing once -> streak=1, not yet removed
    without_zero = initial_seen[1:]
    r2 = repo_bundle.change_repo.record_presence_and_find_removals(
        source_id=source_id,
        seen_items=without_zero,
        miss_threshold=2,
        observed_at=now + timedelta(minutes=1),
    )
    assert r2.newly_removed == ()
    assert r2.relisted_ids == frozenset()

    # Run 3: pres-0000 missing twice -> removed once
    r3 = repo_bundle.change_repo.record_presence_and_find_removals(
        source_id=source_id,
        seen_items=without_zero,
        miss_threshold=2,
        observed_at=now + timedelta(minutes=2),
    )
    assert r3.newly_removed == (
        ("pres-0000", f"https://example.com/{source_id}/pres/0", "Pres 0"),
    )
    assert r3.relisted_ids == frozenset()

    # Run 4: pres-0000 still missing -> NOT emitted again
    r4 = repo_bundle.change_repo.record_presence_and_find_removals(
        source_id=source_id,
        seen_items=without_zero,
        miss_threshold=2,
        observed_at=now + timedelta(minutes=3),
    )
    assert r4.newly_removed == ()
    assert r4.relisted_ids == frozenset()

    # Run 5: pres-0000 reappears -> flagged in relisted_ids, streak reset
    r5 = repo_bundle.change_repo.record_presence_and_find_removals(
        source_id=source_id,
        seen_items=initial_seen,
        miss_threshold=2,
        observed_at=now + timedelta(minutes=4),
    )
    assert r5.newly_removed == ()
    assert r5.relisted_ids == frozenset({"pres-0000"})

