from __future__ import annotations

import os
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import uuid4

import pytest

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
)
from faramir.infrastructure.db import (
    PostgresCheckpointRepository,
    PostgresHttpCache,
    PostgresMentionRepository,
    PostgresQuarantineRepository,
    PostgresRunRepository,
    PostgresSelectorRepository,
    create_pool,
    run_migrations,
)

_TEST_DB_URL = os.getenv("TEST_DATABASE_URL", "")
_MIGRATIONS_DIR = Path(__file__).resolve().parents[2] / "migrations"


@pytest.mark.skipif(not _TEST_DB_URL, reason="TEST_DATABASE_URL not set")
def test_postgres_repositories_live_round_trip() -> None:
    pool = create_pool(_TEST_DB_URL, min_size=1, max_size=3, timeout=10.0)
    source_id = f"it-{uuid4().hex[:12]}"
    cache_url = f"https://example.com/{source_id}/feed"
    migrated = False

    try:
        run_migrations(pool, _MIGRATIONS_DIR)
        migrated = True
        # Re-running migrations must be idempotent.
        assert run_migrations(pool, _MIGRATIONS_DIR) == ()

        run_repo = PostgresRunRepository(pool)
        mention_repo = PostgresMentionRepository(pool)
        checkpoint_repo = PostgresCheckpointRepository(pool)
        selector_repo = PostgresSelectorRepository(pool)
        quarantine_repo = PostgresQuarantineRepository(pool)
        http_cache = PostgresHttpCache(pool)

        now = datetime.now(UTC)

        # 1. RunRepository + PERCENTILE_CONT(0.5) baseline
        for fetched in (10, 30):
            r = ScrapeRun(
                run_id=uuid4(),
                source_id=source_id,
                connector_type=ConnectorType.HACKER_NEWS,
                selector_version="1.0.0+aaaaaaaa",
                status=RunStatus.RUNNING,
                started_at=now,
            )
            run_repo.create_run(r)
            run_repo.finish_run(
                r.model_copy(
                    update={
                        "status": RunStatus.SUCCEEDED,
                        "finished_at": now,
                        "items_fetched": fetched,
                        "contract_passed": True,
                    }
                )
            )
        baseline = run_repo.get_volume_baseline(source_id, window_days=7)
        assert baseline.run_count == 2
        assert baseline.median_items == pytest.approx(20.0)

        # Create parent ScrapeRun for mentions and quarantined batches
        parent_run = ScrapeRun(
            run_id=uuid4(),
            source_id=source_id,
            connector_type=ConnectorType.HACKER_NEWS,
            selector_version="1.0.0+aaaaaaaa",
            status=RunStatus.RUNNING,
            started_at=now + timedelta(seconds=1),
        )
        run_repo.create_run(parent_run)
        latest_runs = run_repo.get_latest_runs_by_source(source_id=source_id)
        assert latest_runs[source_id].run_id == parent_run.run_id

        # 2. MentionRepository: high-bit SimHash + conditional updated_at
        high_bit_simhash = (1 << 63) + 123456
        mention = Mention(
            source_id=source_id,
            external_id="item-1",
            canonical_url=f"https://example.com/{source_id}/item-1",
            fetched_at=now,
            published_at=now,
            title="Initial Title",
            body="Initial body",
            rating=90.0,
            tags=("tag-a",),
            content_hash="a" * 64,
            simhash=high_bit_simhash,
            selector_version="1.0.0+aaaaaaaa",
            raw_meta={"k": "v"},
        )
        assert mention_repo.upsert_batch([mention], parent_run.run_id) == 1

        # Backdate updated_at so identical vs edited re-upserts are strictly distinguishable.
        with pool.connection() as conn, conn.transaction(), conn.cursor() as cur:
            cur.execute(
                "UPDATE mentions SET updated_at = updated_at - INTERVAL '1 minute' "
                "WHERE source_id = %s AND external_id = %s RETURNING updated_at",
                (source_id, "item-1"),
            )
            row = cur.fetchone()
            assert row is not None
            backdated_at = row[0]

        # Identical re-upsert keeps updated_at unchanged
        assert mention_repo.upsert_batch([mention], parent_run.run_id) == 1
        with pool.connection() as conn, conn.cursor() as cur:
            cur.execute(
                "SELECT updated_at FROM mentions WHERE source_id = %s AND external_id = %s",
                (source_id, "item-1"),
            )
            row = cur.fetchone()
            assert row is not None
            assert row[0] == backdated_at

        # Content change bumps updated_at strictly and preserves existing near_dup_cluster_id
        edited = mention.model_copy(
            update={
                "body": "Edited body",
                "content_hash": "b" * 64,
                "near_dup_cluster_id": "cluster-1",
            }
        )
        assert mention_repo.upsert_batch([edited], parent_run.run_id) == 1
        assert (
            mention_repo.upsert_batch(
                [edited.model_copy(update={"near_dup_cluster_id": "cluster-2"})],
                parent_run.run_id,
            )
            == 1
        )
        with pool.connection() as conn, conn.cursor() as cur:
            cur.execute(
                "SELECT updated_at, near_dup_cluster_id FROM mentions "
                "WHERE source_id = %s AND external_id = %s",
                (source_id, "item-1"),
            )
            row = cur.fetchone()
            assert row is not None
            assert row[0] > backdated_at
            assert row[1] == "cluster-1"

        assert mention_repo.find_existing_urls([mention.canonical_url]) == {
            mention.canonical_url: (source_id, "item-1")
        }
        simhashes = mention_repo.find_recent_simhashes(now - timedelta(minutes=5))
        assert any(c.simhash == high_bit_simhash for c in simhashes)
        listed = mention_repo.list_mentions(
            source_id=source_id,
            since=now - timedelta(minutes=5),
            limit=10,
        )
        assert len(listed) == 1
        assert listed[0].external_id == "item-1"
        assert listed[0].simhash == high_bit_simhash
        assert listed[0].rating == pytest.approx(90.0)
        assert listed[0].tags == ("tag-a",)
        assert listed[0].near_dup_cluster_id == "cluster-1"
        assert mention_repo.count_by_source(source_id=source_id) == {source_id: 1}
        assert len(mention_repo.list_mentions(source_id=source_id, tag="tag-a")) == 1
        assert mention_repo.list_mentions(source_id=source_id, tag="nonexistent-tag") == ()
        assert len(mention_repo.list_mentions(source_id=source_id, search="edited body")) == 1
        assert mention_repo.list_mentions(source_id=source_id, search="%_\\") == ()
        assert mention_repo.list_mentions(source_id=source_id, limit=10, offset=1) == ()
        by_key = mention_repo.get_by_key(source_id, "item-1")
        assert by_key is not None
        assert by_key.body == "Edited body"
        assert mention_repo.get_by_key(source_id, "missing-item") is None

        # 3. CheckpointRepository
        cp = SourceCheckpoint(source_id=source_id, cursor="next-2", updated_at=now)
        checkpoint_repo.save(cp)
        loaded_cp = checkpoint_repo.get(source_id)
        assert loaded_cp is not None
        assert loaded_cp.cursor == "next-2"

        # 4. SelectorRepository + uq_selector_one_active_per_source
        seed_1 = SelectorVersionRecord(
            source_id=source_id,
            connector_type=ConnectorType.HACKER_NEWS,
            version="1.0.0+11111111",
            tier=ConnectorTier.API_FEED,
            spec_yaml="version: '1.0.0'\n",
            spec_hash="1" * 64,
            created_by=SelectorOrigin.GIT_SEED,
        )
        seeded = selector_repo.seed_from_yaml(seed_1)
        assert seeded.is_active is True

        healed = SelectorVersionRecord(
            source_id=source_id,
            connector_type=ConnectorType.HACKER_NEWS,
            version="1.0.1+22222222",
            tier=ConnectorTier.API_FEED,
            spec_yaml="version: '1.0.1'\n",
            spec_hash="2" * 64,
            created_by=SelectorOrigin.SELF_HEAL_LLM,
        )
        saved_healed = selector_repo.save_version(healed, activate=True)
        assert saved_healed.is_active is True
        active = selector_repo.get_active(source_id)
        assert active is not None
        assert active.version == healed.version
        # Re-seeding old YAML hash keeps self-healed active unless force_activate=True
        assert selector_repo.seed_from_yaml(seed_1).version == healed.version
        assert selector_repo.seed_from_yaml(seed_1, force_activate=True).version == seed_1.version
        # Milestone 5A conflict activation updates created_by to SELF_HEAL_MEMORY
        memory_reactivated = selector_repo.save_version(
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
        assert len(selector_repo.list_history(source_id, limit=10)) == 2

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
                    message="Body null rate exceeded",
                    severity=AlertSeverity.CRITICAL,
                ),
            ),
            sample_mentions=({"external_id": "item-1"},),
            source_url=cache_url,
            content_type="text/html",
            created_at=now,
        )
        quarantine_repo.save_batch(batch)
        assert quarantine_repo.count_pending_by_source(source_id=source_id) == {source_id: 1}
        pending = quarantine_repo.list_pending(source_id)
        assert len(pending) == 1
        assert pending[0].batch_id == batch.batch_id
        assert len(quarantine_repo.list_by_status(QuarantineStatus.PENDING_REVIEW, source_id)) == 1
        assert (
            len(
                quarantine_repo.list_by_status(
                    QuarantineStatus.PENDING_REVIEW, source_id, limit=1
                )
            )
            == 1
        )
        quarantine_repo.mark_resolved(batch.batch_id, QuarantineStatus.HEALED)
        assert quarantine_repo.count_pending_by_source(source_id=source_id) == {}
        assert quarantine_repo.list_pending(source_id) == ()
        healed_batches = quarantine_repo.list_by_status(QuarantineStatus.HEALED, source_id)
        assert len(healed_batches) == 1
        assert healed_batches[0].batch_id == batch.batch_id

        # 6. HttpCache
        cache_entry = HttpCacheEntry(
            url=cache_url,
            etag='"etag-1"',
            status_code=200,
            updated_at=now,
        )
        http_cache.put(cache_entry)
        loaded_cache = http_cache.get(cache_url)
        assert loaded_cache is not None
        assert loaded_cache.etag == '"etag-1"'
    finally:
        try:
            if migrated:
                with pool.connection() as conn, conn.transaction(), conn.cursor() as cur:
                    cur.execute(
                        "DELETE FROM quarantined_batches WHERE source_id = %s",
                        (source_id,),
                    )
                    cur.execute("DELETE FROM mentions WHERE source_id = %s", (source_id,))
                    cur.execute("DELETE FROM scrape_runs WHERE source_id = %s", (source_id,))
                    cur.execute("DELETE FROM source_checkpoints WHERE source_id = %s", (source_id,))
                    cur.execute("DELETE FROM selector_versions WHERE source_id = %s", (source_id,))
                    cur.execute("DELETE FROM http_cache_entries WHERE url = %s", (cache_url,))
        finally:
            pool.close()
