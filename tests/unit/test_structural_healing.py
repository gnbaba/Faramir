from __future__ import annotations

import ast
import json
import sqlite3
from collections.abc import Sequence
from datetime import UTC, datetime
from pathlib import Path
from uuid import uuid4

import pytest
import yaml

from faramir.connectors.json_api.parser import JsonApiParser
from faramir.connectors.static_html.parser import StaticHtmlParser
from faramir.connectors.structural_healer import DeterministicStructuralSynthesizer
from faramir.domain.contracts import (
    ContractViolation,
    DataContract,
    FieldRule,
    VolumeBaseline,
    VolumeRule,
)
from faramir.domain.enums import (
    ConnectorTier,
    ConnectorType,
    ExpectedFieldType,
    PaginationMode,
    ParserEngine,
    QuarantineStatus,
    RunStatus,
    SelectorOrigin,
)
from faramir.domain.healing import (
    FailureReport,
    QuarantinedBatch,
    RepairProposal,
    SourceVerificationContext,
    StructuralCandidate,
)
from faramir.domain.models import Mention, RawDocument, ScrapeRun, SourceConfig
from faramir.domain.schemas import ExtractionPreset, ExtractionSchema
from faramir.domain.selectors import (
    DetailPageSpec,
    FieldSelector,
    PaginationSpec,
    SelectorConfig,
    SelectorVersionRecord,
)
from faramir.harness.fixture_runner import GoldenFixtureRunner
from faramir.harness.validator import DataContractValidator
from faramir.healing.loop import SelfHealingEngine, validate_repair_boundaries
from faramir.healing.memory import (
    SelectorMemoryReplayer,
    build_quarantine_document,
    verify_candidate_spec,
)
from faramir.infrastructure.config import AppConfig, parse_selector_yaml
from faramir.infrastructure.db.sqlite import (
    SqliteDatabase,
    SqliteQuarantineRepository,
    SqliteRunRepository,
    SqliteSelectorRepository,
    run_sqlite_migrations,
)
from faramir.interfaces.bootstrap import (
    build_container,
    build_healing_verification_inputs,
    ensure_migrations_applied,
    format_selector_version,
    resolve_default_migrations_dir,
)
from faramir.ports.healing import StructuralSelectorSynthesizer

NOW = datetime(2026, 4, 1, 12, 0, tzinfo=UTC)
_REPO_ROOT = Path(__file__).resolve().parents[2]


def _product_contract(source_id: str = "shop-catalog") -> DataContract:
    return DataContract(
        source_id=source_id,
        field_rules=(
            FieldRule(
                field_name="canonical_url",
                expected_type=ExpectedFieldType.URL,
                required=True,
                max_null_rate=0.0,
            ),
            FieldRule(
                field_name="body",
                expected_type=ExpectedFieldType.STR,
                required=True,
                max_null_rate=0.0,
            ),
        ),
        volume_rule=VolumeRule(
            allow_zero_items=False,
            min_ratio_to_baseline=0.5,
            min_baseline_runs=3,
        ),
    )


def _mention_contract(source_id: str = "board-src") -> DataContract:
    return DataContract(
        source_id=source_id,
        field_rules=(
            FieldRule(
                field_name="external_id",
                expected_type=ExpectedFieldType.STR,
                required=True,
                max_null_rate=0.0,
            ),
            FieldRule(
                field_name="canonical_url",
                expected_type=ExpectedFieldType.URL,
                required=True,
                max_null_rate=0.0,
            ),
            FieldRule(
                field_name="body",
                expected_type=ExpectedFieldType.STR,
                required=True,
                max_null_rate=0.0,
            ),
        ),
        volume_rule=VolumeRule(
            allow_zero_items=False,
            min_ratio_to_baseline=0.5,
            min_baseline_runs=3,
        ),
    )


def _zero_baseline(source_id: str) -> VolumeBaseline:
    return VolumeBaseline(source_id=source_id, window_days=7, run_count=0, median_items=0.0)


def _source_ctx(
    source_id: str,
    *,
    baseline: VolumeBaseline | None = None,
    anchor_titles: tuple[str, ...] = (),
    anchor_urls: tuple[str, ...] = (),
    anchor_numeric_fields: tuple[str, ...] = (),
    allow_activation: bool = True,
) -> SourceVerificationContext:
    return SourceVerificationContext(
        volume_baseline=baseline or _zero_baseline(source_id),
        anchor_titles=anchor_titles,
        anchor_urls=anchor_urls,
        anchor_numeric_fields=anchor_numeric_fields,
        allow_activation_without_connector_fixtures=allow_activation,
    )


class _SpyRepairer:
    def __init__(self) -> None:
        self.calls = 0

    def propose_repair(
        self,
        report: FailureReport,
        current_spec: SelectorConfig,
        *,
        extraction_schema: ExtractionSchema | None = None,
        site_playbook: str | None = None,
    ) -> RepairProposal | None:
        self.calls += 1
        return None


class _SpySynthesizer:
    def __init__(self) -> None:
        self.calls = 0

    def synthesize(
        self,
        *,
        batch: QuarantinedBatch,
        source: SourceConfig,
        current_spec: SelectorConfig,
        anchor_titles: Sequence[str] = (),
        anchor_urls: Sequence[str] = (),
    ) -> tuple[StructuralCandidate, ...]:
        self.calls += 1
        return ()


def _seed_run_for_fk(run_repo: SqliteRunRepository, source_id: str) -> ScrapeRun:
    run = ScrapeRun(
        run_id=uuid4(),
        source_id=source_id,
        connector_type=ConnectorType.STATIC_HTML,
        selector_version="1.0.0+aaaaaaaa",
        status=RunStatus.QUARANTINED,
        started_at=NOW,
    )
    return run_repo.create_run(run)


def _make_engine(
    db: SqliteDatabase,
    *,
    repairer: _SpyRepairer | None = None,
    synthesizer: StructuralSelectorSynthesizer | None = None,
) -> tuple[SelfHealingEngine, SqliteSelectorRepository, SqliteQuarantineRepository]:
    selector_repo = SqliteSelectorRepository(db)
    quarantine_repo = SqliteQuarantineRepository(db)
    validator = DataContractValidator(clock=lambda: NOW)
    fixture_runner = GoldenFixtureRunner(validator=validator, clock=lambda: NOW)
    memory = SelectorMemoryReplayer(
        selector_repo=selector_repo,
        spec_loader=parse_selector_yaml,
        validator=validator,
        fixture_runner=fixture_runner,
    )
    engine = SelfHealingEngine(
        selector_repo=selector_repo,
        quarantine_repo=quarantine_repo,
        memory_replayer=memory,
        spec_loader=parse_selector_yaml,
        validator=validator,
        fixture_runner=fixture_runner,
        repairer=repairer,
        structural_synthesizer=synthesizer or DeterministicStructuralSynthesizer(),
        clock=lambda: NOW,
    )
    return engine, selector_repo, quarantine_repo


# ---------------------------------------------------------------------------
# 1. Migration 004 Tests (Fresh + Upgrade + Postgres Parity)
# ---------------------------------------------------------------------------


def test_migration_004_fresh_sqlite_and_postgres_parity(tmp_path: Path) -> None:
    db_path = tmp_path / "fresh.db"
    with SqliteDatabase(f"sqlite:///{db_path.as_posix()}") as db:
        applied = ensure_migrations_applied(db)
        assert "004_healing_structural_and_quarantine_context.sql" in applied

        selector_repo = SqliteSelectorRepository(db)
        quarantine_repo = SqliteQuarantineRepository(db)
        run_repo = SqliteRunRepository(db)

        spec_yaml_a = yaml.safe_dump(
            {
                "version": "1.0.0",
                "connector_type": "static_html",
                "tier": 2,
                "engine": "parsel_html",
                "item_selector": "css:article.card",
                "fields": {"body": {"expr": ["css:p::text"]}},
            },
            sort_keys=False,
        )
        rec_a = SelectorVersionRecord.from_spec(
            source_id="fresh-src",
            spec=parse_selector_yaml(spec_yaml_a),
            spec_yaml=spec_yaml_a,
            created_by=SelectorOrigin.SELF_HEAL_STRUCTURAL,
            is_active=True,
            verified_at=NOW,
        )
        saved = selector_repo.save_version(rec_a, activate=True)
        assert saved.created_by == SelectorOrigin.SELF_HEAL_STRUCTURAL
        assert saved.is_active is True

        # Partial unique index uq_selector_one_active_per_source still enforced
        with (
            pytest.raises(sqlite3.IntegrityError),
            db.transaction() as conn,
            conn.cursor() as cur,
        ):
                cur.execute(
                    """
                    INSERT INTO selector_versions (
                        source_id, connector_type, version, tier, spec_yaml, spec_hash,
                        is_active, created_by, verified_at, created_at
                    ) VALUES (?, ?, ?, ?, ?, ?, 1, 'human', ?, ?)
                    """,
                    (
                        "fresh-src",
                        "static_html",
                        "2.0.0+bbbbbbbb",
                        2,
                        spec_yaml_a + "\n# v2\n",
                        "b" * 64,
                        NOW.isoformat(),
                        NOW.isoformat(),
                    ),
                )

        # Quarantine crawl_stage & rendered_by_browser round-trip
        run = _seed_run_for_fk(run_repo, "fresh-src")
        batch = QuarantinedBatch(
            batch_id=uuid4(),
            run_id=run.run_id,
            source_id="fresh-src",
            selector_version=saved.version,
            item_count=0,
            source_url="https://example.com/list",
            content_type="text/html",
            raw_payload="<html><body><a href='/p/1'>Item</a></body></html>",
            crawl_stage="listing_no_links",
            rendered_by_browser=True,
            created_at=NOW,
        )
        quarantine_repo.save_batch(batch)
        loaded = quarantine_repo.list_pending("fresh-src")
        assert len(loaded) == 1
        assert loaded[0].crawl_stage == "listing_no_links"
        assert loaded[0].rendered_by_browser is True
        restored_doc = build_quarantine_document(loaded[0])
        assert restored_doc is not None
        assert restored_doc.crawl_stage == "listing_no_links"
        assert restored_doc.rendered_by_browser is True

    pg_sql = (_REPO_ROOT / "migrations" / "004_healing_structural_and_quarantine_context.sql")
    assert pg_sql.is_file()
    pg_text = pg_sql.read_text(encoding="utf-8")
    assert "self_heal_structural" in pg_text
    assert "crawl_stage" in pg_text
    assert "rendered_by_browser" in pg_text


def test_migration_004_upgrade_from_003_preserves_rows_and_protects_structural_origin(
    tmp_path: Path,
) -> None:
    sqlite_mig_dir = resolve_default_migrations_dir(dialect="sqlite")
    stage_003 = tmp_path / "mig_003"
    stage_003.mkdir()
    for name in (
        "001_initial_schema.sql",
        "002_extraction_schemas.sql",
        "003_change_events.sql",
    ):
        (stage_003 / name).write_text((sqlite_mig_dir / name).read_text(encoding="utf-8"), "utf-8")

    db_path = tmp_path / "upgrade.db"
    with SqliteDatabase(f"sqlite:///{db_path.as_posix()}") as db:
        run_sqlite_migrations(db, stage_003)

        spec_v1 = yaml.safe_dump(
            {
                "version": "1.0.0",
                "connector_type": "static_html",
                "tier": 2,
                "engine": "parsel_html",
                "item_selector": "css:article.v1",
                "fields": {"body": {"expr": ["css:p::text"]}},
            },
            sort_keys=False,
        )
        spec_v2 = spec_v1.replace("article.v1", "article.v2").replace("1.0.0", "1.0.1")
        selector_repo = SqliteSelectorRepository(db)
        run_repo = SqliteRunRepository(db)

        rec_v1 = SelectorVersionRecord.from_spec(
            source_id="upg-src",
            spec=parse_selector_yaml(spec_v1),
            spec_yaml=spec_v1,
            created_by=SelectorOrigin.GIT_SEED,
            is_active=False,
        )
        rec_v2 = SelectorVersionRecord.from_spec(
            source_id="upg-src",
            spec=parse_selector_yaml(spec_v2),
            spec_yaml=spec_v2,
            created_by=SelectorOrigin.SELF_HEAL_LLM,
            is_active=True,
            verified_at=NOW,
        )
        selector_repo.save_version(rec_v1, activate=False)
        selector_repo.save_version(rec_v2, activate=True)

        run = _seed_run_for_fk(run_repo, "upg-src")
        batch_id = str(uuid4())
        with db.transaction() as conn, conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO quarantined_batches (
                    batch_id, run_id, source_id, selector_version, status, item_count,
                    violations, sample_mentions, source_url, content_type, raw_payload,
                    raw_payload_truncated, dom_snippet, created_at, resolved_at
                ) VALUES (?, ?, ?, ?, 'pending_review', 0, '[]', '[]', ?, 'text/html',
                          '<html></html>', 0, NULL, ?, NULL)
                """,
                (
                    batch_id,
                    str(run.run_id),
                    "upg-src",
                    rec_v2.version,
                    "https://example.com/upg",
                    NOW.isoformat(),
                ),
            )

        # Apply 004+ on top of 003
        applied = run_sqlite_migrations(db, sqlite_mig_dir)
        assert applied == (
            "004_healing_structural_and_quarantine_context.sql",
            "005_scale_indexes.sql",
        )

        # Prior selector_versions rows preserved verbatim
        history = selector_repo.list_history("upg-src", limit=10)
        assert len(history) == 2
        active = selector_repo.get_active("upg-src")
        assert active is not None
        assert active.spec_hash == rec_v2.spec_hash
        assert active.created_by == SelectorOrigin.SELF_HEAL_LLM

        # Prior quarantined_batches row gets clean defaults
        quarantine_repo = SqliteQuarantineRepository(db)
        loaded_batches = quarantine_repo.list_pending("upg-src")
        assert len(loaded_batches) == 1
        assert str(loaded_batches[0].batch_id) == batch_id
        assert loaded_batches[0].crawl_stage == "single"
        assert loaded_batches[0].rendered_by_browser is False

        # Save active self_heal_structural version -> seed_from_yaml must NOT overwrite it
        spec_v3 = spec_v1.replace("article.v1", "article.v3").replace("1.0.0", "1.0.2")
        rec_v3 = SelectorVersionRecord.from_spec(
            source_id="upg-src",
            spec=parse_selector_yaml(spec_v3),
            spec_yaml=spec_v3,
            created_by=SelectorOrigin.SELF_HEAL_STRUCTURAL,
            is_active=True,
            verified_at=NOW,
        )
        saved_v3 = selector_repo.save_version(rec_v3, activate=True)
        assert saved_v3.created_by == SelectorOrigin.SELF_HEAL_STRUCTURAL

        spec_git = spec_v1.replace("article.v1", "article.git").replace("1.0.0", "1.0.3")
        git_seed = SelectorVersionRecord.from_spec(
            source_id="upg-src",
            spec=parse_selector_yaml(spec_git),
            spec_yaml=spec_git,
            created_by=SelectorOrigin.GIT_SEED,
        )
        returned = selector_repo.seed_from_yaml(git_seed)
        assert returned.spec_hash == saved_v3.spec_hash
        assert returned.created_by == SelectorOrigin.SELF_HEAL_STRUCTURAL
        still_active = selector_repo.get_active("upg-src")
        assert still_active is not None
        assert still_active.spec_hash == saved_v3.spec_hash


# ---------------------------------------------------------------------------
# 2. Pre-Heal Interstitial Gate Test
# ---------------------------------------------------------------------------


def test_pre_heal_interstitial_gate_aborts_with_zero_synthesis_and_zero_llm(
    tmp_path: Path,
) -> None:
    db_path = tmp_path / "interstitial.db"
    with SqliteDatabase(f"sqlite:///{db_path.as_posix()}") as db:
        ensure_migrations_applied(db)
        spy_synth = _SpySynthesizer()
        spy_llm = _SpyRepairer()
        engine, selector_repo, quarantine_repo = _make_engine(
            db, repairer=spy_llm, synthesizer=spy_synth
        )
        spec_yaml = yaml.safe_dump(
            {
                "version": "1.0.0",
                "connector_type": "static_html",
                "tier": 2,
                "engine": "parsel_html",
                "item_selector": "css:article.card",
                "fields": {"body": {"expr": ["css:p::text"]}},
            },
            sort_keys=False,
        )
        spec = parse_selector_yaml(spec_yaml)
        active = selector_repo.save_version(
            SelectorVersionRecord.from_spec(
                source_id="cf-site",
                spec=spec,
                spec_yaml=spec_yaml,
                created_by=SelectorOrigin.GIT_SEED,
                is_active=True,
            ),
            activate=True,
        )
        source = SourceConfig(
            source_id="cf-site",
            connector_type=ConnectorType.STATIC_HTML,
            base_url="https://protected.example.com/list",
        )
        batch = QuarantinedBatch(
            batch_id=uuid4(),
            run_id=uuid4(),
            source_id="cf-site",
            selector_version=active.version,
            item_count=0,
            violations=(
                ContractViolation(
                    rule_name="interstitial_block",
                    message="interstitial_block:cloudflare_challenge:cf_just_a_moment",
                ),
            ),
            source_url="https://protected.example.com/list",
            content_type="text/html",
            raw_payload="<html><title>Just a moment...</title><body>Cloudflare</body></html>",
            created_at=NOW,
        )

        outcome = engine.heal_batch(
            batch=batch,
            parser=StaticHtmlParser(),
            source=source,
            current_spec=spec,
            current_spec_yaml=spec_yaml,
            contract=_mention_contract("cf-site"),
            source_verification=_source_ctx("cf-site"),
        )

        assert outcome.status == "skipped_interstitial"
        assert outcome.activated is False
        assert outcome.activated_record is None
        assert spy_synth.calls == 0
        assert spy_llm.calls == 0
        assert selector_repo.get_active("cf-site") == active
        assert quarantine_repo.list_pending("cf-site") == ()


# ---------------------------------------------------------------------------
# 3. Killing the Promotion Paradox (Custom PRODUCT Source End-to-End)
# ---------------------------------------------------------------------------


def test_custom_product_source_heals_at_zero_cost_and_replays_cleanly(tmp_path: Path) -> None:
    db_path = tmp_path / "product.db"
    selector_file = tmp_path / "selectors" / "books-shop.yaml"
    selector_file.parent.mkdir(parents=True)
    broken_yaml = yaml.safe_dump(
        {
            "version": "1.0.0",
            "connector_type": "static_html",
            "tier": 2,
            "engine": "parsel_html",
            "item_selector": "css:article.old-pod",
            "fields": {
                "title": {"expr": ["css:h3 a::text"]},
                "canonical_url": {
                    "expr": ["css:h3 a::attr(href)"],
                    "transform": "resolve_relative_url",
                },
            },
            "extra_fields": {"price": "css:.old-price::text"},
        },
        sort_keys=False,
    )
    selector_file.write_text(broken_yaml, encoding="utf-8")

    product_source = SourceConfig(
        source_id="books-shop",
        connector_type=ConnectorType.STATIC_HTML,
        base_url="https://books.example.com/catalogue",
        selector_path=str(selector_file),
        preset=ExtractionPreset.PRODUCT,
    )
    config = AppConfig(
        database_url=f"sqlite:///{db_path.as_posix()}",
        sources=(product_source,),
    )

    renamed_html = """
    <html><body>
      <header><nav><a href="/home">Home</a><a href="/cart">Cart</a></nav></header>
      <main>
        <article class="product-tile css-1k9xjs3">
          <h3><a href="/catalogue/light-in-attic" title="A Light in the Attic">Light</a></h3>
          <p class="price-tag">£51.77</p>
        </article>
        <article class="product-tile css-1k9xjs3">
          <h3><a href="/catalogue/tipping-velvet" title="Tipping the Velvet">Tipping</a></h3>
          <p class="price-tag">£53.74</p>
        </article>
        <article class="product-tile css-1k9xjs3">
          <h3><a href="/catalogue/soumission" title="Soumission">Soumission</a></h3>
          <p class="price-tag">£50.10</p>
        </article>
      </main>
    </body></html>
    """.strip()

    with build_container(
        config,
        include_healing=True,
        enable_llm=False,
        config_dir=tmp_path,
    ) as container:
        ensure_migrations_applied(container.pool)
        assert container.healing_engine is not None
        assert container.replayer is not None

        # Seed prior healthy mention so build_healing_verification_inputs builds anchors
        prior_run = container.run_repo.create_run(
            ScrapeRun(
                run_id=uuid4(),
                source_id="books-shop",
                connector_type=ConnectorType.STATIC_HTML,
                selector_version="1.0.0+aaaaaaaa",
                status=RunStatus.SUCCEEDED,
                started_at=NOW,
                finished_at=NOW,
                items_fetched=3,
                items_upserted=3,
                contract_passed=True,
            )
        )
        container.mention_repo.upsert_batch(
            (
                Mention(
                    source_id="books-shop",
                    external_id="prev-1",
                    canonical_url="https://books.example.com/catalogue/light-in-attic",
                    fetched_at=NOW,
                    title="A Light in the Attic",
                    body="A Light in the Attic",
                    content_hash="a" * 64,
                    simhash=1,
                    selector_version="1.0.0+aaaaaaaa",
                    schema_preset="product",
                    extra_fields={"price": 51.77},
                ),
            ),
            prior_run.run_id,
        )

        # Save broken active selector + quarantined batch
        broken_spec = parse_selector_yaml(broken_yaml)
        active = container.selector_repo.save_version(
            SelectorVersionRecord.from_spec(
                source_id="books-shop",
                spec=broken_spec,
                spec_yaml=broken_yaml,
                created_by=SelectorOrigin.GIT_SEED,
                is_active=True,
            ),
            activate=True,
        )
        q_run = container.run_repo.create_run(
            ScrapeRun(
                run_id=uuid4(),
                source_id="books-shop",
                connector_type=ConnectorType.STATIC_HTML,
                selector_version=active.version,
                status=RunStatus.QUARANTINED,
                started_at=NOW,
            )
        )
        batch = QuarantinedBatch(
            batch_id=uuid4(),
            run_id=q_run.run_id,
            source_id="books-shop",
            selector_version=active.version,
            item_count=0,
            violations=(ContractViolation(rule_name="zero_items", message="Expected >= 1 item"),),
            source_url="https://books.example.com/catalogue",
            content_type="text/html",
            raw_payload=renamed_html,
            created_at=NOW,
        )
        container.quarantine_repo.save_batch(batch)

        contract = _product_contract("books-shop")
        fixture_cases, source_verification = build_healing_verification_inputs(
            container,
            product_source,
            contract=contract,
        )
        assert fixture_cases == ()
        assert source_verification.allow_activation_without_connector_fixtures is True
        assert "A Light in the Attic" in source_verification.anchor_titles
        assert "price" in source_verification.anchor_numeric_fields

        outcome = container.healing_engine.heal_batch(
            batch=batch,
            parser=StaticHtmlParser(),
            source=product_source,
            current_spec=broken_spec,
            current_spec_yaml=broken_yaml,
            contract=contract,
            fixture_cases=fixture_cases,
            source_verification=source_verification,
        )

        assert outcome.status == "healed_by_structural"
        assert outcome.activated is True
        assert outcome.activated_record is not None
        assert outcome.activated_record.created_by == SelectorOrigin.SELF_HEAL_STRUCTURAL
        assert "css-1k9xjs3" not in outcome.activated_record.spec_yaml
        assert outcome.attempts_used == 0

        # Replay the quarantined batch with the structurally healed selector
        repaired_spec = parse_selector_yaml(outcome.activated_record.spec_yaml)
        replay = container.replayer.replay_batch(
            batch=batch.model_copy(update={"status": QuarantineStatus.HEALED}),
            parser=StaticHtmlParser(),
            source=product_source,
            selector_config=repaired_spec,
            contract=contract,
            selector_version=format_selector_version(outcome.activated_record),
        )
        assert replay.replayed is True
        assert replay.items_parsed == 3
        assert replay.items_upserted >= 2


# ---------------------------------------------------------------------------
# 4. Tier 1 All 4 Deterministic Strategies (Zero LLM)
# ---------------------------------------------------------------------------


def test_tier1_strategy_dom_repeating_container_with_anchor_matching(tmp_path: Path) -> None:
    html = """
    <html><body>
      <div class="promo-strip">
        <div class="promo-box"><a href="/ads/1">Buy now</a><span>Promo</span></div>
        <div class="promo-box"><a href="/ads/2">Sale today</a><span>Promo</span></div>
      </div>
      <section class="feed">
        <article class="story-v2 css-9ab12cd" data-id="s-1">
          <h2><a class="story-link" href="/stories/1">PostgreSQL 17 Benchmarks</a></h2>
          <p class="story-body">Detailed vacuum and I/O streaming benchmark results.</p>
        </article>
        <article class="story-v2 css-9ab12cd" data-id="s-2">
          <h2><a class="story-link" href="/stories/2">SQLite WAL Concurrency Deep Dive</a></h2>
          <p class="story-body">How WAL mode handles concurrent readers safely.</p>
        </article>
      </section>
    </body></html>
    """.strip()
    broken_yaml = yaml.safe_dump(
        {
            "version": "1.0.0",
            "connector_type": "static_html",
            "tier": 2,
            "engine": "parsel_html",
            "item_selector": "css:article.story-v1",
            "fields": {
                "external_id": {"expr": ["xpath:@data-id"], "required": True},
                "canonical_url": {
                    "expr": ["css:a.old-link::attr(href)"],
                    "transform": "resolve_relative_url",
                },
                "title": {"expr": ["css:h2 a::text"]},
                "body": {"expr": ["css:p.old-body::text"], "required": True},
            },
        },
        sort_keys=False,
    )
    broken_spec = parse_selector_yaml(broken_yaml)
    source = SourceConfig(
        source_id="eng-stories",
        connector_type=ConnectorType.STATIC_HTML,
        base_url="https://eng.example.com/stories",
        selector_path="selectors/eng-stories.yaml",
    )

    with SqliteDatabase(f"sqlite:///{(tmp_path / 'dom.db').as_posix()}") as db:
        ensure_migrations_applied(db)
        spy_llm = _SpyRepairer()
        engine, _, quarantine_repo = _make_engine(db, repairer=spy_llm)
        run = _seed_run_for_fk(SqliteRunRepository(db), "eng-stories")
        batch = QuarantinedBatch(
            batch_id=uuid4(),
            run_id=run.run_id,
            source_id="eng-stories",
            selector_version="1.0.0+aaaaaaaa",
            item_count=0,
            violations=(ContractViolation(rule_name="zero_items", message="0 items"),),
            source_url="https://eng.example.com/stories",
            content_type="text/html",
            raw_payload=html,
            created_at=NOW,
        )
        quarantine_repo.save_batch(batch)

        outcome = engine.heal_batch(
            batch=batch,
            parser=StaticHtmlParser(),
            source=source,
            current_spec=broken_spec,
            current_spec_yaml=broken_yaml,
            contract=_mention_contract("eng-stories"),
            source_verification=_source_ctx(
                "eng-stories",
                anchor_titles=("PostgreSQL 17 Benchmarks",),
                anchor_urls=("https://eng.example.com/stories/1",),
            ),
        )

        assert outcome.status == "healed_by_structural"
        assert outcome.activated_record is not None
        assert "article.story-v2" in outcome.activated_record.spec_yaml
        assert "css-9ab12cd" not in outcome.activated_record.spec_yaml
        assert spy_llm.calls == 0


def test_tier1_strategy_embedded_state_upgrade_from_broken_css(tmp_path: Path) -> None:
    next_data = {
        "props": {
            "pageProps": {
                "products": [
                    {
                        "id": "sku-101",
                        "title": "Mechanical Keyboard",
                        "description": "Tactile hot-swap aluminum mechanical keyboard.",
                        "url": "/products/mechanical-keyboard",
                        "price": 149.99,
                    },
                    {
                        "id": "sku-102",
                        "title": "Ergonomic Mouse",
                        "description": "Wireless vertical ergonomic mouse with USB-C.",
                        "url": "/products/ergonomic-mouse",
                        "price": 79.50,
                    },
                ]
            }
        }
    }
    html = (
        "<html><body>"
        '<div class="css-88a9bc"><span class="css-11f23ab">Obfuscated layout</span></div>'
        f'<script id="__NEXT_DATA__" type="application/json">{json.dumps(next_data)}</script>'
        "</body></html>"
    )
    broken_yaml = yaml.safe_dump(
        {
            "version": "1.0.0",
            "connector_type": "static_html",
            "tier": 2,
            "engine": "parsel_html",
            "item_selector": "css:div.legacy-card",
            "fields": {
                "title": {"expr": ["css:h2::text"]},
                "canonical_url": {
                    "expr": ["css:a::attr(href)"],
                    "transform": "resolve_relative_url",
                },
            },
            "extra_fields": {"price": "css:.legacy-price::text"},
        },
        sort_keys=False,
    )
    broken_spec = parse_selector_yaml(broken_yaml)
    source = SourceConfig(
        source_id="next-store",
        connector_type=ConnectorType.STATIC_HTML,
        base_url="https://store.example.com/catalog",
        selector_path="selectors/next-store.yaml",
        preset=ExtractionPreset.PRODUCT,
    )

    with SqliteDatabase(f"sqlite:///{(tmp_path / 'next.db').as_posix()}") as db:
        ensure_migrations_applied(db)
        spy_llm = _SpyRepairer()
        engine, _, quarantine_repo = _make_engine(db, repairer=spy_llm)
        run = _seed_run_for_fk(SqliteRunRepository(db), "next-store")
        batch = QuarantinedBatch(
            batch_id=uuid4(),
            run_id=run.run_id,
            source_id="next-store",
            selector_version="1.0.0+aaaaaaaa",
            item_count=0,
            violations=(ContractViolation(rule_name="zero_items", message="0 items"),),
            source_url="https://store.example.com/catalog",
            content_type="text/html",
            raw_payload=html,
            created_at=NOW,
        )
        quarantine_repo.save_batch(batch)

        outcome = engine.heal_batch(
            batch=batch,
            parser=StaticHtmlParser(),
            source=source,
            current_spec=broken_spec,
            current_spec_yaml=broken_yaml,
            contract=_product_contract("next-store"),
            source_verification=_source_ctx("next-store", anchor_numeric_fields=("price",)),
        )

        assert outcome.status == "healed_by_structural"
        assert outcome.activated_record is not None
        healed_spec = parse_selector_yaml(outcome.activated_record.spec_yaml)
        assert healed_spec.embedded_state is not None
        assert healed_spec.embedded_state.script_id == "__NEXT_DATA__"
        assert spy_llm.calls == 0


def test_tier1_strategy_json_api_drift_repair(tmp_path: Path) -> None:
    drifted_json = json.dumps(
        {
            "meta": {"page": 1},
            "data": {
                "results": [
                    {
                        "id": "job-1",
                        "title": "Senior Backend Engineer",
                        "description": "Build resilient distributed ingestion pipelines.",
                        "url": "https://jobs.example.com/openings/1",
                        "company": "Acme Labs",
                        "location": "Remote",
                    },
                    {
                        "id": "job-2",
                        "title": "Staff Data Engineer",
                        "description": "Design PostgreSQL-native analytics workflows.",
                        "url": "https://jobs.example.com/openings/2",
                        "company": "Acme Labs",
                        "location": "New York",
                    },
                ]
            },
        }
    )
    broken_yaml = yaml.safe_dump(
        {
            "version": "1.0.0",
            "connector_type": "json_api",
            "tier": 1,
            "engine": "json_path",
            "item_selector": "json:$.items",
            "fields": {
                "external_id": {"expr": ["json:$.id"], "transform": "to_str"},
                "title": {"expr": ["json:$.headline"]},
                "body": {"expr": ["json:$.summary"]},
                "canonical_url": {"expr": ["json:$.link"], "transform": "resolve_relative_url"},
            },
            "extra_fields": {"company": "json:$.org"},
        },
        sort_keys=False,
    )
    broken_spec = parse_selector_yaml(broken_yaml)
    source = SourceConfig(
        source_id="acme-jobs",
        connector_type=ConnectorType.JSON_API,
        base_url="https://jobs.example.com/api/v2/openings",
        selector_path="selectors/acme-jobs.yaml",
        preset=ExtractionPreset.JOB,
    )

    with SqliteDatabase(f"sqlite:///{(tmp_path / 'jsonapi.db').as_posix()}") as db:
        ensure_migrations_applied(db)
        spy_llm = _SpyRepairer()
        engine, _, quarantine_repo = _make_engine(db, repairer=spy_llm)
        run = _seed_run_for_fk(SqliteRunRepository(db), "acme-jobs")
        batch = QuarantinedBatch(
            batch_id=uuid4(),
            run_id=run.run_id,
            source_id="acme-jobs",
            selector_version="1.0.0+aaaaaaaa",
            item_count=0,
            violations=(ContractViolation(rule_name="zero_items", message="0 items"),),
            source_url="https://jobs.example.com/api/v2/openings",
            content_type="application/json",
            raw_payload=drifted_json,
            created_at=NOW,
        )
        quarantine_repo.save_batch(batch)

        outcome = engine.heal_batch(
            batch=batch,
            parser=JsonApiParser(),
            source=source,
            current_spec=broken_spec,
            current_spec_yaml=broken_yaml,
            contract=_product_contract("acme-jobs"),
            source_verification=_source_ctx("acme-jobs"),
        )

        assert outcome.status == "healed_by_structural"
        assert outcome.activated_record is not None
        healed_spec = parse_selector_yaml(outcome.activated_record.spec_yaml)
        assert healed_spec.item_selector == "json:$.data.results"
        assert healed_spec.fields["title"].expr == ("json:$.title",)
        assert spy_llm.calls == 0


def test_tier1_strategy_detail_link_repair_on_listing_no_links(tmp_path: Path) -> None:
    listing_html = """
    <html><body>
      <header><nav><a href="/about">About Us</a><a href="/contact">Contact</a></nav></header>
      <main>
        <ul class="openings-v2">
          <li class="job-row">
            <a class="opening-link" href="/jobs/backend-101">Senior Backend Role</a>
          </li>
          <li class="job-row">
            <a class="opening-link" href="/jobs/frontend-102">Staff Frontend Role</a>
          </li>
          <li class="job-row">
            <a class="opening-link" href="/jobs/infra-103">Platform Infra Role</a>
          </li>
        </ul>
      </main>
    </body></html>
    """.strip()
    broken_yaml = yaml.safe_dump(
        {
            "version": "1.0.0",
            "connector_type": "static_html",
            "tier": 2,
            "engine": "parsel_html",
            "item_selector": "css:main.job-detail",
            "detail_page": {
                "link_selector": "css:ul.openings-v1 a.old-link::attr(href)",
                "max_detail_pages": 15,
                "same_origin_only": True,
                "skip_known_urls": True,
            },
            "fields": {
                "title": {"expr": ["css:h1::text"]},
                "body": {"expr": ["css:div.job-description::text"], "required": True},
            },
        },
        sort_keys=False,
    )
    broken_spec = parse_selector_yaml(broken_yaml)
    source = SourceConfig(
        source_id="careers-portal",
        connector_type=ConnectorType.STATIC_HTML,
        base_url="https://careers.example.com/jobs",
        selector_path="selectors/careers-portal.yaml",
    )

    with SqliteDatabase(f"sqlite:///{(tmp_path / 'detail_links.db').as_posix()}") as db:
        ensure_migrations_applied(db)
        spy_llm = _SpyRepairer()
        engine, _, quarantine_repo = _make_engine(db, repairer=spy_llm)
        run = _seed_run_for_fk(SqliteRunRepository(db), "careers-portal")
        batch = QuarantinedBatch(
            batch_id=uuid4(),
            run_id=run.run_id,
            source_id="careers-portal",
            selector_version="1.0.0+aaaaaaaa",
            item_count=0,
            violations=(
                ContractViolation(rule_name="zero_items", message="listing yielded 0 links"),
            ),
            source_url="https://careers.example.com/jobs",
            content_type="text/html",
            raw_payload=listing_html,
            crawl_stage="listing_no_links",
            created_at=NOW,
        )
        quarantine_repo.save_batch(batch)

        outcome = engine.heal_batch(
            batch=batch,
            parser=StaticHtmlParser(),
            source=source,
            current_spec=broken_spec,
            current_spec_yaml=broken_yaml,
            contract=_mention_contract("careers-portal"),
            source_verification=_source_ctx("careers-portal"),
        )

        assert outcome.status == "healed_by_structural"
        assert outcome.activated_record is not None
        healed_spec = parse_selector_yaml(outcome.activated_record.spec_yaml)
        assert healed_spec.detail_page is not None
        assert healed_spec.detail_page.link_selector != "css:a::attr(href)"
        # Existing detail fields preserved verbatim
        assert healed_spec.item_selector == "css:main.job-detail"
        assert healed_spec.fields["body"].expr == ("css:div.job-description::text",)
        # Verify healed link_selector extracts all 3 job detail URLs
        doc = build_quarantine_document(batch)
        assert doc is not None
        extracted = StaticHtmlParser().extract_detail_urls(doc, source, healed_spec)
        assert len(extracted) == 3
        assert spy_llm.calls == 0


# ---------------------------------------------------------------------------
# 5. Volume Baseline, Fragile Selector, Pagination & Anchor Guards
# ---------------------------------------------------------------------------


def test_volume_baseline_enforced_during_verify_candidate_spec() -> None:
    single_item_html = """
    <html><body>
      <article class="card" data-id="only-1">
        <a class="link" href="/items/1">Only Item</a>
        <p class="body">Single body item.</p>
      </article>
    </body></html>
    """.strip()
    spec = parse_selector_yaml(
        yaml.safe_dump(
            {
                "version": "1.0.0",
                "connector_type": "static_html",
                "tier": 2,
                "engine": "parsel_html",
                "item_selector": "css:article.card",
                "fields": {
                    "external_id": {"expr": ["xpath:@data-id"], "required": True},
                    "canonical_url": {
                        "expr": ["css:a.link::attr(href)"],
                        "transform": "resolve_relative_url",
                        "required": True,
                    },
                    "title": {"expr": ["css:a.link::text"]},
                    "body": {"expr": ["css:p.body::text"], "required": True},
                },
            },
            sort_keys=False,
        )
    )
    source = SourceConfig(
        source_id="vol-src",
        connector_type=ConnectorType.STATIC_HTML,
        base_url="https://example.com/items",
        selector_path="selectors/vol-src.yaml",
    )
    doc = RawDocument(
        url="https://example.com/items",
        status_code=200,
        content_type="text/html",
        body=single_item_html,
        fetched_at=NOW,
    )
    validator = DataContractValidator(clock=lambda: NOW)
    fixture_runner = GoldenFixtureRunner(validator=validator, clock=lambda: NOW)

    # With median=20.0 across 5 healthy runs, returning only 1 item must fail!
    strict_ctx = _source_ctx(
        "vol-src",
        baseline=VolumeBaseline(
            source_id="vol-src", window_days=7, run_count=5, median_items=20.0
        ),
    )
    q_ok, second_ok, errors = verify_candidate_spec(
        candidate_spec=spec,
        doc=doc,
        parser=StaticHtmlParser(),
        source=source,
        contract=_mention_contract("vol-src"),
        validator=validator,
        fixture_runner=fixture_runner,
        fixture_cases=(),
        source_verification=strict_ctx,
    )
    assert q_ok is False
    assert second_ok is False
    assert any("volume" in e.lower() or "median" in e.lower() for e in errors)


def test_fragile_selectors_and_bad_pagination_and_anchor_sanity_rejected() -> None:
    base = parse_selector_yaml(
        yaml.safe_dump(
            {
                "version": "1.0.0",
                "connector_type": "static_html",
                "tier": 2,
                "engine": "parsel_html",
                "item_selector": "css:article.card",
                "detail_page": {
                    "link_selector": "css:article.card a::attr(href)",
                    "max_detail_pages": 10,
                },
                "fields": {
                    "title": {"expr": ["css:h2::text"]},
                    "body": {"expr": ["css:p::text"]},
                },
            },
            sort_keys=False,
        )
    )

    # 1. Hashed CSS-in-JS item_selector rejected
    hashed_item = base.model_copy(update={"item_selector": "css:div.css-1k9xjs3"})
    err_hash = validate_repair_boundaries(base, hashed_item)
    assert err_hash is not None
    assert "fragile" in err_hash

    # 2. Generic detail_page.link_selector rejected
    generic_dp = base.model_copy(
        update={
            "detail_page": DetailPageSpec(
                link_selector="css:a::attr(href)", max_detail_pages=10
            )
        }
    )
    err_generic = validate_repair_boundaries(base, generic_dp)
    assert err_generic is not None
    assert "generic_detail_link_selector" in err_generic

    # 3. Absolute structural XPath and deep nth-child rejected
    abs_xpath = base.model_copy(
        update={
            "fields": {
                **base.fields,
                "title": FieldSelector(expr=("xpath:/html/body/div[1]/div[2]/div[3]/h2/text()",)),
            }
        }
    )
    assert validate_repair_boundaries(base, abs_xpath) is not None

    deep_nth = base.model_copy(
        update={
            "fields": {
                **base.fields,
                "body": FieldSelector(
                    expr=("css:div:nth-child(2) > p:nth-child(3)::text",)
                ),
            }
        }
    )
    assert validate_repair_boundaries(base, deep_nth) is not None

    # 4. Invalid pagination.next_selector CSS syntax fails verify_candidate_spec
    bad_pag_spec = parse_selector_yaml(
        yaml.safe_dump(
            {
                "version": "1.0.0",
                "connector_type": "static_html",
                "tier": 2,
                "engine": "parsel_html",
                "item_selector": "css:article.card",
                "pagination": {
                    "mode": "next_link",
                    "next_selector": "css:a[[[invalid",
                    "max_pages": 2,
                },
                "fields": {
                    "external_id": {"expr": ["xpath:@data-id"]},
                    "canonical_url": {
                        "expr": ["css:a::attr(href)"],
                        "transform": "resolve_relative_url",
                    },
                    "body": {"expr": ["css:p::text"]},
                },
            },
            sort_keys=False,
        )
    )
    html = (
        '<html><body><article class="card" data-id="1">'
        '<a href="/p/1">One</a><p>Body text</p></article></body></html>'
    )
    doc = RawDocument(
        url="https://example.com/list",
        status_code=200,
        content_type="text/html",
        body=html,
        fetched_at=NOW,
    )
    source = SourceConfig(
        source_id="pag-src",
        connector_type=ConnectorType.STATIC_HTML,
        base_url="https://example.com/list",
        selector_path="selectors/pag-src.yaml",
    )
    validator = DataContractValidator(clock=lambda: NOW)
    fixture_runner = GoldenFixtureRunner(validator=validator, clock=lambda: NOW)
    q_ok, _, errs = verify_candidate_spec(
        candidate_spec=bad_pag_spec,
        doc=doc,
        parser=StaticHtmlParser(),
        source=source,
        contract=_mention_contract("pag-src"),
        validator=validator,
        fixture_runner=fixture_runner,
        fixture_cases=(),
        source_verification=_source_ctx("pag-src"),
    )
    assert q_ok is False
    assert any("pagination.next_selector" in e for e in errs)

    # 5. Anchor numeric field guard rejects wrong-element price extraction
    bad_price_html = (
        "<html><body>"
        '<article class="card"><a href="/p/1">Item 1</a>'
        '<span class="label">In Stock</span></article>'
        '<article class="card"><a href="/p/2">Item 2</a>'
        '<span class="label">In Stock</span></article>'
        "</body></html>"
    )
    wrong_price_spec = parse_selector_yaml(
        yaml.safe_dump(
            {
                "version": "1.0.0",
                "connector_type": "static_html",
                "tier": 2,
                "engine": "parsel_html",
                "item_selector": "css:article.card",
                "fields": {
                    "title": {"expr": ["css:a::text"]},
                    "canonical_url": {
                        "expr": ["css:a::attr(href)"],
                        "transform": "resolve_relative_url",
                    },
                },
                "extra_fields": {"price": "css:span.label::text"},
            },
            sort_keys=False,
        )
    )
    prod_source = SourceConfig(
        source_id="price-guard",
        connector_type=ConnectorType.STATIC_HTML,
        base_url="https://shop.example.com/list",
        selector_path="selectors/price-guard.yaml",
        preset=ExtractionPreset.CUSTOM,
    )
    q_price_ok, _, price_errs = verify_candidate_spec(
        candidate_spec=wrong_price_spec,
        doc=RawDocument(
            url="https://shop.example.com/list",
            status_code=200,
            content_type="text/html",
            body=bad_price_html,
            fetched_at=NOW,
        ),
        parser=StaticHtmlParser(),
        source=prod_source,
        contract=_product_contract("price-guard"),
        validator=validator,
        fixture_runner=fixture_runner,
        fixture_cases=(),
        source_verification=_source_ctx(
            "price-guard",
            anchor_numeric_fields=("price",),
        ),
    )
    assert q_price_ok is False
    assert any("numeric field 'price'" in e for e in price_errs)


# ---------------------------------------------------------------------------
# 6. AST / DIP Compliance for structural_healer.py
# ---------------------------------------------------------------------------


def test_structural_healer_has_zero_forbidden_imports() -> None:
    target = _REPO_ROOT / "src" / "faramir" / "connectors" / "structural_healer.py"
    tree = ast.parse(target.read_text(encoding="utf-8"))
    forbidden_roots = {"yaml", "playwright", "httpx", "psycopg", "psycopg_pool"}
    forbidden_prefixes = ("faramir.infrastructure", "faramir.interfaces")

    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                assert alias.name.split(".")[0] not in forbidden_roots
                assert not alias.name.startswith(forbidden_prefixes)
        elif isinstance(node, ast.ImportFrom) and node.module:
            assert node.module.split(".")[0] not in forbidden_roots
            assert not node.module.startswith(forbidden_prefixes)

    assert isinstance(DeterministicStructuralSynthesizer(), StructuralSelectorSynthesizer)
    _ = PaginationSpec(mode=PaginationMode.NONE)
    _ = (ConnectorTier.STATIC_HTML, ParserEngine.PARSEL_HTML)


# ---------------------------------------------------------------------------
# 7. Slice B Hotfix Regression Tests (Bugs #1, #2, #3)
# ---------------------------------------------------------------------------


def test_listing_no_links_replay_and_cli_heal_replay_exit_zero(tmp_path: Path) -> None:
    from typer.testing import CliRunner

    from faramir.interfaces.cli import app as cli_app

    listing_html = """
    <html><body>
      <header><nav><a href="/about">About Us</a></nav></header>
      <main>
        <ul class="openings-v2">
          <li class="job-row">
            <a class="opening-link" href="/jobs/backend-101">Senior Backend Role</a>
          </li>
          <li class="job-row">
            <a class="opening-link" href="/jobs/frontend-102">Staff Frontend Role</a>
          </li>
          <li class="job-row">
            <a class="opening-link" href="/jobs/infra-103">Platform Infra Role</a>
          </li>
        </ul>
      </main>
    </body></html>
    """.strip()

    selectors_dir = tmp_path / "selectors"
    selectors_dir.mkdir(parents=True)
    selector_path = selectors_dir / "careers-portal.yaml"
    broken_yaml = yaml.safe_dump(
        {
            "version": "1.0.0",
            "connector_type": "static_html",
            "tier": 2,
            "engine": "parsel_html",
            "item_selector": "css:main.job-detail",
            "detail_page": {
                "link_selector": "css:ul.openings-v1 a.old-link::attr(href)",
                "max_detail_pages": 15,
                "same_origin_only": True,
                "skip_known_urls": True,
            },
            "fields": {
                "title": {"expr": ["css:h1::text"]},
                "body": {"expr": ["css:div.job-description::text"], "required": True},
            },
        },
        sort_keys=False,
    )
    selector_path.write_text(broken_yaml, encoding="utf-8")

    db_path = tmp_path / "hotfix_listing.db"
    config_path = tmp_path / "config.yaml"
    config_path.write_text(
        yaml.safe_dump(
            {
                "database_url": f"sqlite:///{db_path.as_posix()}",
                "sources": [
                    {
                        "source_id": "careers-portal",
                        "connector_type": "static_html",
                        "base_url": "https://careers.example.com/jobs",
                        "selector_path": "selectors/careers-portal.yaml",
                    }
                ],
            },
            sort_keys=False,
        ),
        encoding="utf-8",
    )

    source = SourceConfig(
        source_id="careers-portal",
        connector_type=ConnectorType.STATIC_HTML,
        base_url="https://careers.example.com/jobs",
        selector_path="selectors/careers-portal.yaml",
    )
    app_config = AppConfig(
        database_url=f"sqlite:///{db_path.as_posix()}",
        sources=(source,),
    )
    broken_spec = parse_selector_yaml(broken_yaml)

    with build_container(
        app_config, include_healing=True, enable_llm=False, config_dir=tmp_path
    ) as container:
        ensure_migrations_applied(container.pool)
        assert container.replayer is not None

        active = container.selector_repo.save_version(
            SelectorVersionRecord.from_spec(
                source_id="careers-portal",
                spec=broken_spec,
                spec_yaml=broken_yaml,
                created_by=SelectorOrigin.GIT_SEED,
                is_active=True,
            ),
            activate=True,
        )
        run = container.run_repo.create_run(
            ScrapeRun(
                run_id=uuid4(),
                source_id="careers-portal",
                connector_type=ConnectorType.STATIC_HTML,
                selector_version=active.version,
                status=RunStatus.QUARANTINED,
                started_at=NOW,
            )
        )
        batch = QuarantinedBatch(
            batch_id=uuid4(),
            run_id=run.run_id,
            source_id="careers-portal",
            selector_version=active.version,
            item_count=0,
            violations=(
                ContractViolation(rule_name="zero_items", message="listing yielded 0 links"),
            ),
            source_url="https://careers.example.com/jobs",
            content_type="text/html",
            raw_payload=listing_html,
            crawl_stage="listing_no_links",
            created_at=NOW,
        )
        container.quarantine_repo.save_batch(batch)

        # 1. Broken selector on listing_no_links still fails replay with contract_failed
        failed_replay = container.replayer.replay_batch(
            batch=batch,
            parser=StaticHtmlParser(),
            source=source,
            selector_config=broken_spec,
            contract=_mention_contract("careers-portal"),
        )
        assert failed_replay.replayed is False
        assert failed_replay.status == "contract_failed"
        assert failed_replay.reason == "contract_failed"
        assert failed_replay.message is not None
        assert "0 detail URLs" in failed_replay.message

    # 2. `faramir heal --replay` heals via Tier 1 structural healer & exits 0 cleanly
    runner = CliRunner()
    result = runner.invoke(cli_app, ["heal", "--config", str(config_path), "--replay"])
    assert result.exit_code == 0, result.output
    assert "healed_by_structural" in result.output
    assert "listing_stage_requires_live_crawl" in result.output

    with build_container(
        app_config, include_healing=True, enable_llm=False, config_dir=tmp_path
    ) as container:
        assert container.replayer is not None
        # Batch resolved to REPLAYED so subsequent heals do not loop on it
        assert container.quarantine_repo.list_pending("careers-portal") == ()
        replayed_rows = container.quarantine_repo.list_by_status(
            QuarantineStatus.REPLAYED, source_id="careers-portal"
        )
        assert len(replayed_rows) == 1

        # Direct replay_batch call on healed listing_no_links batch returns clean status
        healed_record = container.selector_repo.get_active("careers-portal")
        assert healed_record is not None
        healed_spec = parse_selector_yaml(healed_record.spec_yaml)
        direct_outcome = container.replayer.replay_batch(
            batch=batch.model_copy(update={"status": QuarantineStatus.HEALED}),
            parser=StaticHtmlParser(),
            source=source,
            selector_config=healed_spec,
            contract=_mention_contract("careers-portal"),
            selector_version=format_selector_version(healed_record),
        )
        assert direct_outcome.replayed is False
        assert direct_outcome.status == "listing_stage_requires_live_crawl"
        assert direct_outcome.items_upserted == 0
        assert direct_outcome.message is not None
        assert "3 detail URL(s)" in direct_outcome.message


def test_scheduler_interstitial_skip_does_not_poison_fingerprint_guard(tmp_path: Path) -> None:
    from faramir.healing.loop import HealOutcome
    from faramir.interfaces.scheduler import SourceScheduler

    db_path = tmp_path / "sched_interstitial.db"
    source = SourceConfig(
        source_id="cf-guarded",
        connector_type=ConnectorType.STATIC_HTML,
        base_url="https://guarded.example.com/list",
    )
    app_config = AppConfig(
        database_url=f"sqlite:///{db_path.as_posix()}",
        sources=(source,),
    )
    yaml_v1 = yaml.safe_dump(
        {
            "version": "1.0.0",
            "connector_type": "static_html",
            "tier": 2,
            "engine": "parsel_html",
            "item_selector": "css:article.v1",
            "fields": {"body": {"expr": ["css:p::text"]}},
        },
        sort_keys=False,
    )
    yaml_v2 = yaml_v1.replace("article.v1", "article.v2").replace("1.0.0", "1.0.1")
    rec_v1 = SelectorVersionRecord.from_spec(
        source_id=source.source_id,
        spec=parse_selector_yaml(yaml_v1),
        spec_yaml=yaml_v1,
        created_by=SelectorOrigin.GIT_SEED,
        is_active=True,
    )
    rec_v2 = SelectorVersionRecord.from_spec(
        source_id=source.source_id,
        spec=parse_selector_yaml(yaml_v2),
        spec_yaml=yaml_v2,
        created_by=SelectorOrigin.SELF_HEAL_STRUCTURAL,
        is_active=True,
        verified_at=NOW,
    )

    with build_container(
        app_config, include_healing=False, enable_llm=False, config_dir=tmp_path
    ) as container:
        ensure_migrations_applied(container.pool)
        container.selector_repo.save_version(rec_v1, activate=True)

        outcomes = iter(
            [
                HealOutcome(
                    status="skipped_interstitial",
                    errors=("interstitial_soft_block_detected",),
                ),
                HealOutcome(
                    status="healed_by_structural",
                    activated_record=rec_v2,
                ),
                HealOutcome(status="unhealed", attempts_used=3),
            ]
        )
        heal_calls: list[str] = []

        def _scripted_heal(c: object, s: SourceConfig) -> HealOutcome:
            _ = c
            heal_calls.append(s.source_id)
            out = next(outcomes)
            if out.activated_record is not None:
                container.selector_repo.save_version(out.activated_record, activate=True)
            return out

        def _quarantined_run(_c: object, s: SourceConfig) -> ScrapeRun:
            return ScrapeRun(
                run_id=uuid4(),
                source_id=s.source_id,
                connector_type=s.connector_type,
                selector_version=rec_v1.version,
                status=RunStatus.QUARANTINED,
                started_at=NOW,
                finished_at=NOW,
            )

        scheduler = SourceScheduler(
            container,
            source_runner=_quarantined_run,
            auto_heal=True,
            heal_runner=_scripted_heal,
        )

        # Tick 1: transient skipped_interstitial on spec_hash_A -> MUST NOT lock out source
        scheduler._run_job(source)
        assert len(heal_calls) == 1
        assert source.source_id not in scheduler._attempted_heal_fingerprints

        # Tick 2: real drift on SAME spec_hash_A -> still invokes healer and activates rec_v2
        scheduler._run_job(source)
        assert len(heal_calls) == 2
        active = container.selector_repo.get_active(source.source_id)
        assert active is not None
        assert active.spec_hash == rec_v2.spec_hash
        assert source.source_id not in scheduler._attempted_heal_fingerprints

        # Tick 3: genuine unhealed on rec_v2 -> DOES record fingerprint -> Tick 4 skipped
        scheduler._run_job(source)
        assert len(heal_calls) == 3
        assert scheduler._attempted_heal_fingerprints.get(source.source_id) == rec_v2.spec_hash
        scheduler._run_job(source)
        assert len(heal_calls) == 3


def test_validate_repair_boundaries_legacy_safe_diffing_and_strict_new_fragility() -> None:
    legacy_spec = parse_selector_yaml(
        yaml.safe_dump(
            {
                "version": "1.0.0",
                "connector_type": "static_html",
                "tier": 2,
                "engine": "parsel_html",
                "item_selector": "css:article.card-v1",
                "fields": {
                    "title": {"expr": ["css:h2.old-title::text"]},
                    "body": {"expr": ["css:div:nth-child(4)::text"]},
                },
                "extra_fields": {
                    "price": "css:span:nth-child(5)::text",
                },
            },
            sort_keys=False,
        )
    )

    # 1. Untouched legacy :nth-child(4)/(5) fields do NOT block clean repair to item/title
    clean_other_repair = legacy_spec.model_copy(
        update={
            "item_selector": "css:article.card-v2",
            "fields": {
                **legacy_spec.fields,
                "title": FieldSelector(expr=("css:h2.new-title::text",)),
            },
        }
    )
    assert validate_repair_boundaries(legacy_spec, clean_other_repair) is None

    # 2. Repairing a legacy field to (clean_selector, legacy_nth_child_4) PASSES
    hybrid_fallback = legacy_spec.model_copy(
        update={
            "fields": {
                **legacy_spec.fields,
                "body": FieldSelector(
                    expr=("css:p.body-v2::text", "css:div:nth-child(4)::text")
                ),
            }
        }
    )
    assert validate_repair_boundaries(legacy_spec, hybrid_fallback) is None

    # 3. Introducing a brand-new fragile selector alone or alongside a clean one is REJECTED
    new_fragile_only = legacy_spec.model_copy(
        update={
            "fields": {
                **legacy_spec.fields,
                "title": FieldSelector(expr=("css:h2.css-1k9xjs3::text",)),
            }
        }
    )
    err_only = validate_repair_boundaries(legacy_spec, new_fragile_only)
    assert err_only is not None
    assert "fragile" in err_only

    new_fragile_pair = legacy_spec.model_copy(
        update={
            "fields": {
                **legacy_spec.fields,
                "title": FieldSelector(
                    expr=("css:h2.new-title::text", "css:h2.css-1k9xjs3::text")
                ),
            }
        }
    )
    err_pair = validate_repair_boundaries(legacy_spec, new_fragile_pair)
    assert err_pair is not None
    assert "fragile" in err_pair

    # 4. Modifying a legacy fragile field without adding at least one clean selector is REJECTED
    multi_legacy = legacy_spec.model_copy(
        update={
            "fields": {
                **legacy_spec.fields,
                "body": FieldSelector(
                    expr=("css:div:nth-child(4)::text", "css:div:nth-child(5)::text")
                ),
            }
        }
    )
    still_all_fragile = multi_legacy.model_copy(
        update={
            "fields": {
                **multi_legacy.fields,
                "body": FieldSelector(expr=("css:div:nth-child(4)::text",)),
            }
        }
    )
    err_no_clean = validate_repair_boundaries(multi_legacy, still_all_fragile)
    assert err_no_clean is not None
    assert "non-fragile" in err_no_clean


def test_standalone_cli_replay_on_healed_listing_no_links_exits_zero(tmp_path: Path) -> None:
    from typer.testing import CliRunner

    from faramir.interfaces.cli import app as cli_app

    listing_html = """
    <html><body>
      <main>
        <ul class="openings-v2">
          <li class="job-row">
            <a class="opening-link" href="/jobs/backend-101">Senior Backend Role</a>
          </li>
          <li class="job-row">
            <a class="opening-link" href="/jobs/frontend-102">Staff Frontend Role</a>
          </li>
        </ul>
      </main>
    </body></html>
    """.strip()

    selectors_dir = tmp_path / "selectors"
    selectors_dir.mkdir(parents=True)
    healed_yaml = yaml.safe_dump(
        {
            "version": "1.0.1",
            "connector_type": "static_html",
            "tier": 2,
            "engine": "parsel_html",
            "item_selector": "css:main.job-detail",
            "detail_page": {
                "link_selector": "css:a.opening-link::attr(href)",
                "max_detail_pages": 15,
                "same_origin_only": True,
                "skip_known_urls": True,
            },
            "fields": {
                "title": {"expr": ["css:h1::text"]},
                "body": {"expr": ["css:div.job-description::text"], "required": True},
            },
        },
        sort_keys=False,
    )
    (selectors_dir / "careers-standalone.yaml").write_text(healed_yaml, encoding="utf-8")

    db_path = tmp_path / "standalone_replay.db"
    config_path = tmp_path / "config.yaml"
    config_path.write_text(
        yaml.safe_dump(
            {
                "database_url": f"sqlite:///{db_path.as_posix()}",
                "sources": [
                    {
                        "source_id": "careers-standalone",
                        "connector_type": "static_html",
                        "base_url": "https://careers.example.com/jobs",
                        "selector_path": "selectors/careers-standalone.yaml",
                    }
                ],
            },
            sort_keys=False,
        ),
        encoding="utf-8",
    )

    source = SourceConfig(
        source_id="careers-standalone",
        connector_type=ConnectorType.STATIC_HTML,
        base_url="https://careers.example.com/jobs",
        selector_path="selectors/careers-standalone.yaml",
    )
    app_config = AppConfig(
        database_url=f"sqlite:///{db_path.as_posix()}",
        sources=(source,),
    )
    healed_spec = parse_selector_yaml(healed_yaml)

    with build_container(
        app_config, include_healing=True, enable_llm=False, config_dir=tmp_path
    ) as container:
        ensure_migrations_applied(container.pool)
        active = container.selector_repo.save_version(
            SelectorVersionRecord.from_spec(
                source_id="careers-standalone",
                spec=healed_spec,
                spec_yaml=healed_yaml,
                created_by=SelectorOrigin.SELF_HEAL_STRUCTURAL,
                is_active=True,
                verified_at=NOW,
            ),
            activate=True,
        )
        run = container.run_repo.create_run(
            ScrapeRun(
                run_id=uuid4(),
                source_id="careers-standalone",
                connector_type=ConnectorType.STATIC_HTML,
                selector_version=active.version,
                status=RunStatus.QUARANTINED,
                started_at=NOW,
            )
        )
        batch = QuarantinedBatch(
            batch_id=uuid4(),
            run_id=run.run_id,
            source_id="careers-standalone",
            selector_version=active.version,
            status=QuarantineStatus.HEALED,
            item_count=0,
            violations=(
                ContractViolation(rule_name="zero_items", message="listing yielded 0 links"),
            ),
            source_url="https://careers.example.com/jobs",
            content_type="text/html",
            raw_payload=listing_html,
            crawl_stage="listing_no_links",
            created_at=NOW,
            resolved_at=NOW,
        )
        container.quarantine_repo.save_batch(batch)

    runner = CliRunner()
    result = runner.invoke(
        cli_app,
        ["replay", "--config", str(config_path), "--status", "healed"],
    )
    assert result.exit_code == 0, result.output
    assert "listing_stage_requires_live_crawl" in result.output
    assert "2 detail URL(s)" in result.output

    with build_container(
        app_config, include_healing=False, enable_llm=False, config_dir=tmp_path
    ) as container:
        assert (
            container.quarantine_repo.list_by_status(
                QuarantineStatus.HEALED, source_id="careers-standalone"
            )
            == ()
        )
        replayed = container.quarantine_repo.list_by_status(
            QuarantineStatus.REPLAYED, source_id="careers-standalone"
        )
        assert len(replayed) == 1
        assert replayed[0].batch_id == batch.batch_id


