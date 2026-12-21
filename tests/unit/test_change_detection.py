from __future__ import annotations

import ast
import io
import json
from collections.abc import Iterator, Mapping, Sequence
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import uuid4

import httpx
import pytest
from rich.console import Console
from typer.testing import CliRunner

from faramir.connectors.static_html.connector import StaticHtmlConnector
from faramir.domain import (
    MAX_CHANGE_VALUE_CHARS,
    ChangeEvent,
    ChangeEventType,
    ConnectorTier,
    ConnectorType,
    CrawlContext,
    DataContract,
    DetailPageSpec,
    ExpectedFieldType,
    FieldRule,
    FieldSelector,
    HealthAlert,
    Mention,
    PaginationMode,
    PaginationSpec,
    ParserEngine,
    RawDocument,
    RawMention,
    RunStatus,
    SelectorConfig,
    SourceCheckpoint,
    SourceConfig,
    VolumeRule,
)
from faramir.domain.exceptions import FetchError
from faramir.harness.validator import DataContractValidator
from faramir.infrastructure.db.sqlite import (
    SqliteChangeEventRepository,
    SqliteCheckpointRepository,
    SqliteDatabase,
    SqliteMentionRepository,
    SqliteQuarantineRepository,
    SqliteRunRepository,
    run_sqlite_migrations,
)
from faramir.interfaces import cli as cli_mod
from faramir.interfaces.bootstrap import build_db_container
from faramir.interfaces.console import render_changes_table
from faramir.pipeline.deduplicator import TwoStageDeduplicator
from faramir.pipeline.differ import ChangeDiffer, diff_mentions
from faramir.pipeline.normalizer import MentionNormalizer
from faramir.pipeline.orchestrator import PipelineOrchestrator
from faramir.pipeline.tagger import RuleBasedTagger

_REPO_ROOT = Path(__file__).resolve().parents[2]
_SQLITE_MIGRATIONS = _REPO_ROOT / "migrations" / "sqlite"
_RUNNER = CliRunner()
_T0 = datetime(2026, 12, 20, 12, 0, tzinfo=UTC)


def _mention(
    external_id: str,
    *,
    source_id: str = "shop-watch",
    title: str | None = "Widget Pro",
    body: str = "Solid widget description",
    rating: float | None = 4.5,
    tags: tuple[str, ...] = ("hardware",),
    canonical_url: str | None = None,
    author_handle: str | None = "acme",
    published_at: datetime | None = _T0,
    schema_preset: str = "product",
    extra_fields: Mapping[str, Any] | None = None,
) -> Mention:
    return Mention(
        source_id=source_id,
        external_id=external_id,
        canonical_url=canonical_url or f"https://shop.example.com/item/{external_id}",
        author_handle=author_handle,
        published_at=published_at,
        fetched_at=_T0,
        title=title,
        body=body,
        rating=rating,
        tags=tags,
        content_hash="a" * 64,
        simhash=42,
        selector_version="1.0.0+12345678",
        schema_preset=schema_preset,
        extra_fields=dict(extra_fields or {}),
    )


def _source(
    *,
    source_id: str = "shop-watch",
    detect_removals: bool = False,
    removal_miss_threshold: int = 2,
    change_ignore_fields: tuple[str, ...] = (),
    change_numeric_threshold_pct: float | None = None,
) -> SourceConfig:
    return SourceConfig(
        source_id=source_id,
        connector_type=ConnectorType.STATIC_HTML,
        base_url="https://shop.example.com/catalog",
        detect_removals=detect_removals,
        removal_miss_threshold=removal_miss_threshold,
        change_ignore_fields=change_ignore_fields,
        change_numeric_threshold_pct=change_numeric_threshold_pct,
    )


# --- 1. Pure ChangeDiffer Unit Tests ---


def test_differ_cold_start_baseline_produces_zero_events() -> None:
    events, summary = diff_mentions(
        source=_source(),
        incoming=[_mention("p1"), _mention("p2")],
        existing_by_id={},
        prior_source_mention_count=0,
        run_id=uuid4(),
        detected_at=_T0,
    )
    assert events == ()
    assert summary.baseline_indexed is True
    assert summary.added == 0
    assert summary.changed == 0
    assert summary.removed == 0


def test_differ_added_and_changed_core_and_extra_fields() -> None:
    rid = uuid4()
    old_p1 = _mention(
        "p1",
        title="Old Title",
        body="Old body",
        rating=80.0,
        tags=("sale",),
        extra_fields={"price": 100.0, "meta": {"b": 2, "a": 1}, "stock": "in_stock"},
    )
    new_p1 = _mention(
        "p1",
        title="New Title",
        body="Old body",
        rating=88.0,
        tags=("sale", "featured"),
        extra_fields={"price": 85.0, "meta": {"a": 1, "b": 2}, "stock": "low"},
    )
    new_p2 = _mention("p2", title="Brand New Item", extra_fields={"price": 50.0})

    events, summary = ChangeDiffer().diff_batch(
        source=_source(),
        incoming=[new_p1, new_p2],
        existing_by_id={"p1": old_p1},
        prior_source_mention_count=1,
        run_id=rid,
        detected_at=_T0,
    )

    assert summary.baseline_indexed is False
    assert summary.added == 1
    assert summary.changed == 5  # title, rating, tags, extra_fields.price, extra_fields.stock

    by_key = {(e.external_id, e.event_type, e.field_name): e for e in events}
    assert ("p2", ChangeEventType.ADDED, None) in by_key
    assert by_key[("p2", ChangeEventType.ADDED, None)].new_value == "Brand New Item"

    # Dict key reordering in extra_fields.meta MUST produce zero diff
    assert ("p1", ChangeEventType.CHANGED, "extra_fields.meta") not in by_key

    price_ev = by_key[("p1", ChangeEventType.CHANGED, "extra_fields.price")]
    assert price_ev.old_value == "100.0"
    assert price_ev.new_value == "85.0"
    assert price_ev.delta_pct == pytest.approx(-15.0)
    assert price_ev.run_id == rid

    rating_ev = by_key[("p1", ChangeEventType.CHANGED, "rating")]
    assert rating_ev.delta_pct == pytest.approx(10.0)


def test_differ_ignore_fields_matches_bare_and_prefixed_keys() -> None:
    old = _mention(
        "p1",
        title="A",
        extra_fields={"price": 100, "views": 10, "stock": "yes"},
    )
    new = _mention(
        "p1",
        title="B",
        extra_fields={"price": 200, "views": 99, "stock": "no"},
    )
    events, _ = ChangeDiffer().diff_batch(
        source=_source(change_ignore_fields=("title", "price", "extra_fields.views")),
        incoming=[new],
        existing_by_id={"p1": old},
        prior_source_mention_count=1,
        run_id=uuid4(),
        detected_at=_T0,
    )
    assert [e.field_name for e in events] == ["extra_fields.stock"]


def test_differ_numeric_guardrails_zero_jitter_bool_nonfinite_and_threshold() -> None:
    old = _mention(
        "p1",
        extra_fields={
            "zero_base": 0,
            "tiny_jitter": 10.0,
            "sub_threshold": 100.0,
            "over_threshold": 100.0,
            "flag": False,
            "bool_vs_int": True,
            "nan_val": float("nan"),
            "inf_val": float("inf"),
        },
    )
    new = _mention(
        "p1",
        extra_fields={
            "zero_base": 25,
            "tiny_jitter": 10.0 + 1e-7,
            "sub_threshold": 102.0,  # +2% < 5% threshold -> ignored
            "over_threshold": 106.0,  # +6% >= 5% threshold -> kept
            "flag": True,
            "bool_vs_int": 1,
            "nan_val": 5.0,
            "inf_val": 5.0,
        },
    )
    events, _ = ChangeDiffer().diff_batch(
        source=_source(change_numeric_threshold_pct=5.0),
        incoming=[new],
        existing_by_id={"p1": old},
        prior_source_mention_count=1,
        run_id=uuid4(),
        detected_at=_T0,
    )
    by_field = {e.field_name: e for e in events}
    assert "extra_fields.tiny_jitter" not in by_field
    assert "extra_fields.sub_threshold" not in by_field

    assert by_field["extra_fields.zero_base"].delta_pct is None
    assert by_field["extra_fields.over_threshold"].delta_pct == pytest.approx(6.0)
    assert by_field["extra_fields.flag"].delta_pct is None
    assert by_field["extra_fields.bool_vs_int"].delta_pct is None
    assert by_field["extra_fields.nan_val"].delta_pct is None
    assert by_field["extra_fields.inf_val"].delta_pct is None


def test_differ_truncation_500_chars_and_in_batch_last_write_wins() -> None:
    long_old = "A" * 700
    long_new_mid = "B" * 700
    long_new_final = "C" * 700
    old = _mention("p1", body=long_old)
    inc_1 = _mention("p1", body=long_new_mid)
    inc_2 = _mention("p1", body=long_new_final)

    events, summary = ChangeDiffer().diff_batch(
        source=_source(),
        incoming=[inc_1, inc_2],
        existing_by_id={"p1": old},
        prior_source_mention_count=1,
        run_id=uuid4(),
        detected_at=_T0,
    )
    assert summary.changed == 1
    assert len(events) == 1
    ev = events[0]
    assert ev.field_name == "body"
    assert ev.old_value is not None and len(ev.old_value) == MAX_CHANGE_VALUE_CHARS
    assert ev.old_value.endswith("...")
    assert ev.new_value is not None and len(ev.new_value) == MAX_CHANGE_VALUE_CHARS
    assert ev.new_value.startswith("CCC")
    assert ev.new_value.endswith("...")


# --- 2. End-to-End Orchestrator Tests (Real SQLite) ---


class _NoopAlertSink:
    def __init__(self) -> None:
        self.alerts: list[HealthAlert] = []

    def send(self, alert: HealthAlert) -> None:
        self.alerts.append(alert)


class _ScriptedParser:
    def __init__(self, batches: dict[str, Sequence[RawMention]]) -> None:
        self._batches = batches

    def parse(
        self, doc: RawDocument, source: SourceConfig, selector_config: SelectorConfig
    ) -> Sequence[RawMention]:
        return self._batches.get(doc.body, ())


class _ScriptedConnector:
    def __init__(
        self,
        docs: Sequence[RawDocument],
        batches: dict[str, Sequence[RawMention]],
        *,
        partial_reason: str | None = None,
    ) -> None:
        self._docs = tuple(docs)
        self._parser = _ScriptedParser(batches)
        self._partial_reason = partial_reason

    @property
    def connector_type(self) -> ConnectorType:
        return ConnectorType.STATIC_HTML

    @property
    def tier(self) -> ConnectorTier:
        return ConnectorTier.STATIC_HTML

    @property
    def parser(self) -> _ScriptedParser:
        return self._parser

    def collect(
        self,
        source: SourceConfig,
        selector_config: SelectorConfig,
        checkpoint: SourceCheckpoint | None = None,
    ) -> Iterator[RawDocument]:
        yield from self._docs

    def collect_with_context(
        self,
        source: SourceConfig,
        selector_config: SelectorConfig,
        checkpoint: SourceCheckpoint | None = None,
        context: CrawlContext | None = None,
    ) -> Iterator[RawDocument]:
        if (
            self._partial_reason is not None
            and context is not None
            and context.record_partial_crawl is not None
        ):
            context.record_partial_crawl(self._partial_reason)
        yield from self._docs


class _MutableClock:
    def __init__(self, start: datetime) -> None:
        self.now = start

    def __call__(self) -> datetime:
        return self.now

    def advance(self, minutes: int = 1) -> None:
        self.now = self.now + timedelta(minutes=minutes)


def _raw_mention(
    ext_id: str,
    *,
    source_id: str = "shop-watch",
    title: str = "Widget",
    body: str = "Widget body text",
    price: float = 100.0,
    fetched_at: datetime = _T0,
) -> RawMention:
    return RawMention(
        source_id=source_id,
        selector_version="1.0.0+11111111",
        fetched_at=fetched_at,
        external_id=ext_id,
        canonical_url=f"https://shop.example.com/item/{ext_id}",
        title=title,
        body=body,
        schema_preset="product",
        extra_fields={"price": price},
    )


def _make_orchestrator_stack(
    tmp_path: Path,
    clock: _MutableClock,
) -> tuple[
    SqliteDatabase,
    PipelineOrchestrator,
    SqliteMentionRepository,
    SqliteChangeEventRepository,
]:
    db = SqliteDatabase(f"sqlite:///{(tmp_path / 'changes.db').as_posix()}")
    run_sqlite_migrations(db, _SQLITE_MIGRATIONS)
    mention_repo = SqliteMentionRepository(db)
    run_repo = SqliteRunRepository(db)
    checkpoint_repo = SqliteCheckpointRepository(db)
    quarantine_repo = SqliteQuarantineRepository(db)
    change_repo = SqliteChangeEventRepository(db)
    orch = PipelineOrchestrator(
        run_repo=run_repo,
        mention_repo=mention_repo,
        checkpoint_repo=checkpoint_repo,
        quarantine_repo=quarantine_repo,
        contract_validator=DataContractValidator(),
        normalizer=MentionNormalizer(),
        deduplicator=TwoStageDeduplicator(mention_repo),
        tagger=RuleBasedTagger(),
        alert_sink=_NoopAlertSink(),
        clock=clock,
        change_repo=change_repo,
    )
    return db, orch, mention_repo, change_repo


def _simple_selector(
    *,
    pagination: PaginationSpec | None = None,
    detail_page: DetailPageSpec | None = None,
) -> SelectorConfig:
    return SelectorConfig(
        version="1.0.0",
        connector_type=ConnectorType.STATIC_HTML,
        engine=ParserEngine.PARSEL_HTML,
        item_selector="css:.item",
        pagination=pagination or PaginationSpec(mode=PaginationMode.NONE, max_pages=1),
        detail_page=detail_page,
        fields={
            "external_id": FieldSelector(expr=("css:.id::text",)),
            "canonical_url": FieldSelector(expr=("css:a::attr(href)",)),
            "title": FieldSelector(expr=("css:.title::text",)),
            "body": FieldSelector(expr=("css:.body::text",)),
        },
        extra_fields={
            "price": FieldSelector(expr=("css:.price::text",), transform="to_float"),
        },
    )


def _simple_contract(source_id: str = "shop-watch") -> DataContract:
    return DataContract(
        source_id=source_id,
        volume_rule=VolumeRule(window_days=7, allow_zero_items=False),
        field_rules=(
            FieldRule(
                field_name="body",
                expected_type=ExpectedFieldType.STR,
                max_null_rate=0.2,
            ),
        ),
    )


def _presence_row(db: SqliteDatabase, source_id: str, external_id: str) -> tuple[int, int] | None:
    with db.connection() as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT missing_streak, is_removed FROM mention_presence_state "
            "WHERE source_id = ? AND external_id = ?",
            (source_id, external_id),
        )
        row = cur.fetchone()
    return (int(row[0]), int(row[1])) if row is not None else None


def test_orchestrator_e2e_baseline_price_drop_added_and_quarantine_isolation(
    tmp_path: Path,
) -> None:
    clock = _MutableClock(_T0)
    db, orch, _, change_repo = _make_orchestrator_stack(tmp_path, clock)
    try:
        src = _source(detect_removals=True, removal_miss_threshold=2)
        sel = _simple_selector()
        contract = _simple_contract()
        doc1 = RawDocument(
            url=src.base_url,
            status_code=200,
            content_type="text/html",
            body="run1",
            fetched_at=clock.now,
        )

        # Run 1: Cold-start baseline -> 0 change events, presence seeded
        conn1 = _ScriptedConnector(
            [doc1],
            {
                "run1": [
                    _raw_mention("p1", title="Item 1", price=100.0, fetched_at=clock.now)
                ]
            },
        )
        r1 = orch.run_source(
            source=src,
            connector=conn1,
            selector_config=sel,
            selector_version="1.0.0+11111111",
            contract=contract,
        )
        assert r1.status == RunStatus.SUCCEEDED
        assert r1.run_meta["baseline_indexed"] is True
        assert r1.run_meta["changes_added"] == 0
        assert r1.run_meta["removal_check_skipped_reason"] == "cold_start_baseline"
        assert change_repo.count_changes(source_id=src.source_id) == 0
        assert _presence_row(db, src.source_id, "p1") == (0, 0)

        # Quarantined run: 0 items violates min_items=1 -> 0 change events & streak untouched
        clock.advance(5)
        doc_q = RawDocument(
            url=src.base_url,
            status_code=200,
            content_type="text/html",
            body="broken_html",
            fetched_at=clock.now,
        )
        rq = orch.run_source(
            source=src,
            connector=_ScriptedConnector([doc_q], {"broken_html": []}),
            selector_config=sel,
            selector_version="1.0.0+11111111",
            contract=contract,
        )
        assert rq.status == RunStatus.QUARANTINED
        assert change_repo.count_changes(source_id=src.source_id) == 0
        assert _presence_row(db, src.source_id, "p1") == (0, 0)

        # Run 2: p1 drops 100 -> 85 (-15%) + p2 added -> 1 CHANGED + 1 ADDED
        clock.advance(5)
        doc2 = RawDocument(
            url=src.base_url,
            status_code=200,
            content_type="text/html",
            body="run2",
            fetched_at=clock.now,
        )
        conn2 = _ScriptedConnector(
            [doc2],
            {
                "run2": [
                    _raw_mention("p1", title="Item 1", price=85.0, fetched_at=clock.now),
                    _raw_mention("p2", title="Item 2", price=50.0, fetched_at=clock.now),
                ]
            },
        )
        r2 = orch.run_source(
            source=src,
            connector=conn2,
            selector_config=sel,
            selector_version="1.0.0+11111111",
            contract=contract,
        )
        assert r2.status == RunStatus.SUCCEEDED
        assert r2.run_meta["changes_added"] == 1
        assert r2.run_meta["changes_changed"] == 1
        assert r2.run_meta["changes_removed"] == 0
        assert r2.run_meta["removal_check_skipped_reason"] is None

        events = change_repo.list_changes(source_id=src.source_id, run_id=r2.run_id)
        by_type = {e.event_type: e for e in events}
        assert by_type[ChangeEventType.ADDED].external_id == "p2"
        assert by_type[ChangeEventType.CHANGED].external_id == "p1"
        assert by_type[ChangeEventType.CHANGED].field_name == "extra_fields.price"
        assert by_type[ChangeEventType.CHANGED].delta_pct == pytest.approx(-15.0)
    finally:
        db.close()


def test_orchestrator_removal_grace_window_and_relist_lifecycle(tmp_path: Path) -> None:
    clock = _MutableClock(_T0)
    db, orch, _, change_repo = _make_orchestrator_stack(tmp_path, clock)
    try:
        src = _source(detect_removals=True, removal_miss_threshold=2)
        sel = _simple_selector()
        contract = _simple_contract()

        def _run_items(label: str, ids: Sequence[str]) -> Any:
            clock.advance(5)
            doc = RawDocument(
                url=src.base_url,
                status_code=200,
                content_type="text/html",
                body=label,
                fetched_at=clock.now,
            )
            connector = _ScriptedConnector(
                [doc],
                {
                    label: [
                        _raw_mention(eid, title=f"Title {eid}", price=10.0, fetched_at=clock.now)
                        for eid in ids
                    ]
                },
            )
            return orch.run_source(
                source=src,
                connector=connector,
                selector_config=sel,
                selector_version="1.0.0+11111111",
                contract=contract,
            )

        # Baseline: p1 and p2 present
        _run_items("baseline", ["p1", "p2"])
        assert _presence_row(db, src.source_id, "p2") == (0, 0)

        # Miss #1: p2 absent -> missing_streak=1, 0 REMOVED
        r_m1 = _run_items("miss1", ["p1"])
        assert r_m1.run_meta["changes_removed"] == 0
        assert _presence_row(db, src.source_id, "p2") == (1, 0)

        # Miss #2: p2 absent again -> REMOVED emitted once
        r_m2 = _run_items("miss2", ["p1"])
        assert r_m2.run_meta["changes_removed"] == 1
        assert _presence_row(db, src.source_id, "p2") == (2, 1)
        removed = change_repo.list_changes(
            source_id=src.source_id, event_type=ChangeEventType.REMOVED
        )
        assert len(removed) == 1
        assert removed[0].external_id == "p2"
        assert removed[0].old_value == "Title p2"
        assert removed[0].new_value is None

        # Miss #3: p2 still absent -> 0 duplicate REMOVED
        r_m3 = _run_items("miss3", ["p1"])
        assert r_m3.run_meta["changes_removed"] == 0
        assert (
            change_repo.count_changes(source_id=src.source_id, event_type=ChangeEventType.REMOVED)
            == 1
        )

        # Run #4: p2 reappears -> streak reset to 0, is_removed=0, ADDED emitted
        r_relist = _run_items("relist", ["p1", "p2"])
        assert r_relist.run_meta["changes_added"] == 1
        assert _presence_row(db, src.source_id, "p2") == (0, 0)
        relist_events = change_repo.list_changes(source_id=src.source_id, run_id=r_relist.run_id)
        assert len(relist_events) == 1
        assert relist_events[0].event_type == ChangeEventType.ADDED
        assert relist_events[0].external_id == "p2"
    finally:
        db.close()


def test_orchestrator_detect_removals_disabled_and_all_partial_skip_gates(
    tmp_path: Path,
) -> None:
    clock = _MutableClock(_T0)
    db, orch, _, change_repo = _make_orchestrator_stack(tmp_path, clock)
    try:
        contract = _simple_contract()

        # 1. detect_removals=False never emits REMOVED
        src_disabled = _source(source_id="disabled-src", detect_removals=False)
        sel = _simple_selector()
        d1 = RawDocument(
            url=src_disabled.base_url,
            status_code=200,
            content_type="text/html",
            body="b1",
            fetched_at=clock.now,
        )
        orch.run_source(
            source=src_disabled,
            connector=_ScriptedConnector(
                [d1],
                {
                    "b1": [
                        _raw_mention("x1", source_id="disabled-src"),
                        _raw_mention("x2", source_id="disabled-src"),
                    ]
                },
            ),
            selector_config=sel,
            selector_version="1.0.0+11111111",
            contract=_simple_contract("disabled-src"),
        )
        clock.advance(5)
        r_dis = orch.run_source(
            source=src_disabled,
            connector=_ScriptedConnector(
                [d1], {"b1": [_raw_mention("x1", source_id="disabled-src")]}
            ),
            selector_config=sel,
            selector_version="1.0.0+11111111",
            contract=_simple_contract("disabled-src"),
        )
        assert r_dis.run_meta["removal_check_skipped_reason"] == "detect_removals_disabled"
        assert (
            change_repo.count_changes(
                source_id="disabled-src", event_type=ChangeEventType.REMOVED
            )
            == 0
        )

        # 2. detect_removals=True with all_304 + real StaticHtmlConnector partial crawl modes
        src_enabled = _source(
            source_id="shop-watch", detect_removals=True, removal_miss_threshold=1
        )
        # Seed baseline with p1 and p2
        clock.advance(5)
        base_doc = RawDocument(
            url=src_enabled.base_url,
            status_code=200,
            content_type="text/html",
            body="seed",
            fetched_at=clock.now,
        )
        orch.run_source(
            source=src_enabled,
            connector=_ScriptedConnector(
                [base_doc],
                {
                    "seed": [
                        _raw_mention("p1", fetched_at=clock.now),
                        _raw_mention("p2", fetched_at=clock.now),
                    ]
                },
            ),
            selector_config=sel,
            selector_version="1.0.0+11111111",
            contract=contract,
        )
        assert _presence_row(db, "shop-watch", "p2") == (0, 0)

        # (a) all_304
        clock.advance(5)
        doc_304 = RawDocument(
            url=src_enabled.base_url,
            status_code=304,
            content_type="text/html",
            body="",
            fetched_at=clock.now,
            not_modified=True,
        )
        r_304 = orch.run_source(
            source=src_enabled,
            connector=_ScriptedConnector([doc_304], {}),
            selector_config=sel,
            selector_version="1.0.0+11111111",
            contract=contract,
        )
        assert r_304.status == RunStatus.SUCCEEDED
        assert r_304.run_meta["removal_check_skipped_reason"] == "all_not_modified"
        assert _presence_row(db, "shop-watch", "p2") == (0, 0)

        # (b) real StaticHtmlConnector max_pages_reached (page 1 has next link, max_pages=1)
        class _StaticFetcher:
            def __init__(self, responses: dict[str, RawDocument | Exception]) -> None:
                self._responses = responses

            def fetch(
                self, url: str, *, headers: Mapping[str, str] | None = None
            ) -> RawDocument:
                res = self._responses[url]
                if isinstance(res, Exception):
                    raise res
                return res

        page1_html = (
            "<html><body>"
            "<div class='item'><span class='id'>p1</span>"
            "<a href='https://shop.example.com/item/p1'>Link</a>"
            "<span class='title'>Widget</span><span class='body'>Body text</span>"
            "<span class='price'>100</span></div>"
            "<a class='next' href='https://shop.example.com/catalog?page=2'>Next</a>"
            "</body></html>"
        )
        sel_next = _simple_selector(
            pagination=PaginationSpec(
                mode=PaginationMode.NEXT_LINK,
                next_selector="css:a.next::attr(href)",
                max_pages=1,
            )
        )
        clock.advance(5)
        r_max_pages = orch.run_source(
            source=src_enabled,
            connector=StaticHtmlConnector(
                _StaticFetcher(
                    {
                        src_enabled.base_url: RawDocument(
                            url=src_enabled.base_url,
                            status_code=200,
                            content_type="text/html",
                            body=page1_html,
                            fetched_at=clock.now,
                        )
                    }
                )
            ),
            selector_config=sel_next,
            selector_version="1.0.0+11111111",
            contract=contract,
        )
        assert r_max_pages.status == RunStatus.SUCCEEDED
        assert r_max_pages.run_meta["removal_check_skipped_reason"] == "max_pages_reached"
        assert _presence_row(db, "shop-watch", "p2") == (0, 0)

        # (c) real StaticHtmlConnector detail crawler: max_detail_pages_reached
        listing_html = (
            "<html><body>"
            "<a class='detail' href='https://shop.example.com/item/p1'>P1</a>"
            "<a class='detail' href='https://shop.example.com/item/p2'>P2</a>"
            "</body></html>"
        )
        detail_p1_html = (
            "<html><body><div class='item'><span class='id'>p1</span>"
            "<a href='https://shop.example.com/item/p1'>Link</a>"
            "<span class='title'>Widget</span><span class='body'>Detail body</span>"
            "<span class='price'>100</span></div></body></html>"
        )
        sel_detail_cap = _simple_selector(
            detail_page=DetailPageSpec(
                link_selector="css:a.detail::attr(href)",
                max_detail_pages=1,
                skip_known_urls=False,
            )
        )
        clock.advance(5)
        r_detail_cap = orch.run_source(
            source=src_enabled,
            connector=StaticHtmlConnector(
                _StaticFetcher(
                    {
                        src_enabled.base_url: RawDocument(
                            url=src_enabled.base_url,
                            status_code=200,
                            content_type="text/html",
                            body=listing_html,
                            fetched_at=clock.now,
                        ),
                        "https://shop.example.com/item/p1": RawDocument(
                            url="https://shop.example.com/item/p1",
                            status_code=200,
                            content_type="text/html",
                            body=detail_p1_html,
                            fetched_at=clock.now,
                        ),
                    }
                )
            ),
            selector_config=sel_detail_cap,
            selector_version="1.0.0+11111111",
            contract=contract,
        )
        assert r_detail_cap.status == RunStatus.SUCCEEDED
        assert r_detail_cap.run_meta["removal_check_skipped_reason"] == "max_detail_pages_reached"
        assert _presence_row(db, "shop-watch", "p2") == (0, 0)

        # (d) real StaticHtmlConnector detail crawler: skip_known_urls_enabled
        sel_skip_known = _simple_selector(
            detail_page=DetailPageSpec(
                link_selector="css:a.detail::attr(href)",
                max_detail_pages=10,
                skip_known_urls=True,
            )
        )
        clock.advance(5)
        r_skip_known = orch.run_source(
            source=src_enabled,
            connector=StaticHtmlConnector(
                _StaticFetcher(
                    {
                        src_enabled.base_url: RawDocument(
                            url=src_enabled.base_url,
                            status_code=200,
                            content_type="text/html",
                            body=listing_html,
                            fetched_at=clock.now,
                        ),
                    }
                )
            ),
            selector_config=sel_skip_known,
            selector_version="1.0.0+11111111",
            contract=contract,
        )
        assert r_skip_known.status == RunStatus.SUCCEEDED
        # All URLs were known -> synthetic 304 yielded, so skip reason is all_not_modified
        assert r_skip_known.run_meta["removal_check_skipped_reason"] in {
            "skip_known_urls_enabled",
            "all_not_modified",
        }
        assert _presence_row(db, "shop-watch", "p2") == (0, 0)

        # Also test skip_known_urls_enabled when a new URL IS fetched (non-304 run)
        listing_with_p3 = (
            "<html><body>"
            "<a class='detail' href='https://shop.example.com/item/p1'>P1</a>"
            "<a class='detail' href='https://shop.example.com/item/p3'>P3</a>"
            "</body></html>"
        )
        detail_p3_html = (
            "<html><body><div class='item'><span class='id'>p3</span>"
            "<a href='https://shop.example.com/item/p3'>Link</a>"
            "<span class='title'>Widget 3</span><span class='body'>Detail 3</span>"
            "<span class='price'>55</span></div></body></html>"
        )
        clock.advance(5)
        r_skip_known_live = orch.run_source(
            source=src_enabled,
            connector=StaticHtmlConnector(
                _StaticFetcher(
                    {
                        src_enabled.base_url: RawDocument(
                            url=src_enabled.base_url,
                            status_code=200,
                            content_type="text/html",
                            body=listing_with_p3,
                            fetched_at=clock.now,
                        ),
                        "https://shop.example.com/item/p3": RawDocument(
                            url="https://shop.example.com/item/p3",
                            status_code=200,
                            content_type="text/html",
                            body=detail_p3_html,
                            fetched_at=clock.now,
                        ),
                    }
                )
            ),
            selector_config=sel_skip_known,
            selector_version="1.0.0+11111111",
            contract=contract,
        )
        assert r_skip_known_live.status == RunStatus.SUCCEEDED
        assert (
            r_skip_known_live.run_meta["removal_check_skipped_reason"]
            == "skip_known_urls_enabled"
        )
        assert _presence_row(db, "shop-watch", "p2") == (0, 0)

        # (e) real StaticHtmlConnector detail crawler: partial_fetch_errors
        sel_detail_err = _simple_selector(
            detail_page=DetailPageSpec(
                link_selector="css:a.detail::attr(href)",
                max_detail_pages=10,
                skip_known_urls=False,
            )
        )
        clock.advance(5)
        r_partial_err = orch.run_source(
            source=src_enabled,
            connector=StaticHtmlConnector(
                _StaticFetcher(
                    {
                        src_enabled.base_url: RawDocument(
                            url=src_enabled.base_url,
                            status_code=200,
                            content_type="text/html",
                            body=listing_html,
                            fetched_at=clock.now,
                        ),
                        "https://shop.example.com/item/p1": RawDocument(
                            url="https://shop.example.com/item/p1",
                            status_code=200,
                            content_type="text/html",
                            body=detail_p1_html,
                            fetched_at=clock.now,
                        ),
                        "https://shop.example.com/item/p2": FetchError(
                            "https://shop.example.com/item/p2", "503 temporary error"
                        ),
                    }
                )
            ),
            selector_config=sel_detail_err,
            selector_version="1.0.0+11111111",
            contract=contract,
        )
        assert r_partial_err.status == RunStatus.SUCCEEDED
        assert r_partial_err.run_meta["removal_check_skipped_reason"] == "partial_fetch_errors"
        assert _presence_row(db, "shop-watch", "p2") == (0, 0)
        assert (
            change_repo.count_changes(source_id="shop-watch", event_type=ChangeEventType.REMOVED)
            == 0
        )
    finally:
        db.close()


# --- 3. CLI `faramir changes` & CP1252 Rendering Tests ---


def test_render_changes_table_cp1252_safe() -> None:
    ev = ChangeEvent(
        event_id=uuid4(),
        source_id="shop-watch",
        external_id="p1",
        canonical_url="https://shop.example.com/item/p1",
        title="Widget \U0001f680 \u2192 Pro",
        event_type=ChangeEventType.CHANGED,
        field_name="extra_fields.price",
        old_value="100.0 \u20ac",
        new_value="85.0 \U0001f525",
        delta_pct=-15.0,
        run_id=uuid4(),
        detected_at=_T0,
    )
    raw_buf = io.BytesIO()
    stream = io.TextIOWrapper(raw_buf, encoding="cp1252", errors="strict")
    console = Console(file=stream, safe_box=True, force_terminal=False, width=120)
    render_changes_table([ev], rich_enabled=True, console=console)
    stream.flush()
    output = raw_buf.getvalue().decode("cp1252")
    assert "shop-watch" in output
    assert "-15.00%" in output
    assert "extra_fields.price" in output


def test_cli_changes_table_json_filters_validation_and_read_only_guard(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    db_path = tmp_path / "cli_changes.db"
    cfg_path = tmp_path / "config.yaml"
    cfg_path.write_text(
        f'database_url: "sqlite:///{db_path.as_posix()}"\n'
        "sources:\n"
        "  - source_id: shop-watch\n"
        "    connector_type: static_html\n"
        '    base_url: "https://shop.example.com/catalog"\n',
        encoding="utf-8",
    )

    run_id_1 = uuid4()
    run_id_2 = uuid4()
    with SqliteDatabase(f"sqlite:///{db_path.as_posix()}") as db:
        run_sqlite_migrations(db, _SQLITE_MIGRATIONS)
        change_repo = SqliteChangeEventRepository(db)
        ev1 = ChangeEvent(
            event_id=uuid4(),
            source_id="shop-watch",
            external_id="p1",
            canonical_url="https://shop.example.com/item/p1",
            title="Widget Pro",
            event_type=ChangeEventType.CHANGED,
            field_name="extra_fields.price",
            old_value="100.0",
            new_value="85.0",
            delta_pct=-15.0,
            run_id=None,
            detected_at=_T0 + timedelta(minutes=10),
        )
        ev2 = ChangeEvent(
            event_id=uuid4(),
            source_id="other-src",
            external_id="p9",
            canonical_url="https://other.example.com/item/p9",
            title="Other Item",
            event_type=ChangeEventType.ADDED,
            field_name=None,
            old_value=None,
            new_value="Other Item",
            delta_pct=None,
            run_id=None,
            detected_at=_T0,
        )
        # Insert scrape_runs so run_id FK is satisfied
        from faramir.domain import ScrapeRun

        run_repo = SqliteRunRepository(db)
        for rid in (run_id_1, run_id_2):
            run_repo.create_run(
                ScrapeRun(
                    run_id=rid,
                    source_id="shop-watch",
                    connector_type=ConnectorType.STATIC_HTML,
                    selector_version="1.0.0+11111111",
                    status=RunStatus.SUCCEEDED,
                    started_at=_T0,
                )
            )
        change_repo.record_batch(
            [
                ev1.model_copy(update={"run_id": run_id_1}),
                ev2.model_copy(update={"run_id": run_id_2}),
            ]
        )

    # Read-only invariant: forbid build_container, ensure_migrations_applied, httpx.Client
    def _forbid(*args: Any, **kwargs: Any) -> Any:
        raise AssertionError("faramir changes must remain strictly DB-only read-only")

    db_calls: list[str] = []
    real_build_db = build_db_container

    def _spy_build_db(cfg: Any) -> Any:
        db_calls.append(cfg.database_url)
        return real_build_db(cfg)

    monkeypatch.setattr(cli_mod, "build_db_container", _spy_build_db)
    monkeypatch.setattr(cli_mod, "build_container", _forbid)
    monkeypatch.setattr(cli_mod, "ensure_migrations_applied", _forbid)
    monkeypatch.setattr(httpx, "Client", _forbid)

    # 1. Plain table output with all filters
    res_tbl = _RUNNER.invoke(
        cli_mod.app,
        [
            "--plain",
            "changes",
            "--config",
            str(cfg_path),
            "--source",
            "shop-watch",
            "--event-type",
            "changed",
            "--field",
            "extra_fields.price",
            "--run-id",
            str(run_id_1),
            "--since",
            "2026-12-20T12:05:00Z",
            "--limit",
            "10",
        ],
    )
    assert res_tbl.exit_code == 0, res_tbl.output
    assert "shop-watch" in res_tbl.output
    assert "extra_fields.price" in res_tbl.output
    assert "-15.00%" in res_tbl.output
    assert "other-src" not in res_tbl.output
    assert len(db_calls) == 1

    # 2. JSON output
    res_json = _RUNNER.invoke(
        cli_mod.app,
        ["changes", "--config", str(cfg_path), "--format", "json"],
    )
    assert res_json.exit_code == 0, res_json.output
    parsed = json.loads(res_json.stdout)
    assert len(parsed) == 2
    assert parsed[0]["source_id"] == "shop-watch"
    assert parsed[0]["delta_pct"] == pytest.approx(-15.0)
    assert parsed[1]["source_id"] == "other-src"

    # 3. Validation failures -> exit code 2
    for bad_args in (
        ["changes", "--config", str(cfg_path), "--event-type", "invalid"],
        ["changes", "--config", str(cfg_path), "--run-id", "not-a-uuid"],
        ["changes", "--config", str(cfg_path), "--limit", "0"],
        ["changes", "--config", str(cfg_path), "--limit", "501"],
        ["changes", "--config", str(cfg_path), "--format", "xml"],
    ):
        res_bad = _RUNNER.invoke(cli_mod.app, bad_args)
        assert res_bad.exit_code == 2, f"Expected exit 2 for {bad_args}, got {res_bad.exit_code}"


def test_cli_changes_pre_003_db_prints_migrate_hint_and_stays_read_only(
    tmp_path: Path,
) -> None:
    partial_migrations = tmp_path / "partial_migrations"
    partial_migrations.mkdir()
    for fname in ("001_initial_schema.sql", "002_extraction_schemas.sql"):
        (partial_migrations / fname).write_text(
            (_SQLITE_MIGRATIONS / fname).read_text(encoding="utf-8"),
            encoding="utf-8",
        )
    db_path = tmp_path / "pre_003.db"
    with SqliteDatabase(f"sqlite:///{db_path.as_posix()}") as db:
        run_sqlite_migrations(db, partial_migrations)

    cfg_path = tmp_path / "config.yaml"
    cfg_path.write_text(
        f'database_url: "sqlite:///{db_path.as_posix()}"\nsources: []\n',
        encoding="utf-8",
    )

    before_bytes = db_path.read_bytes()
    res = _RUNNER.invoke(cli_mod.app, ["changes", "--config", str(cfg_path)])
    assert res.exit_code == 1
    assert "faramir migrate" in res.stderr
    assert "Change tracking table is not initialized yet" in res.stderr
    assert db_path.read_bytes() == before_bytes


# --- 4. DIP Import Isolation Check ---


def test_dip_change_domain_and_differ_import_zero_infrastructure_or_io() -> None:
    forbidden_roots = {"yaml", "sqlite3", "psycopg", "psycopg_pool", "httpx"}
    targets = (
        _REPO_ROOT / "src" / "faramir" / "domain" / "changes.py",
        _REPO_ROOT / "src" / "faramir" / "pipeline" / "differ.py",
    )
    for py_file in targets:
        tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=str(py_file))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    root = alias.name.split(".")[0]
                    assert root not in forbidden_roots, f"{py_file}: import {alias.name}"
                    assert not alias.name.startswith("faramir.infrastructure"), (
                        f"{py_file}: import {alias.name}"
                    )
            elif isinstance(node, ast.ImportFrom) and node.module:
                root = node.module.split(".")[0]
                assert root not in forbidden_roots, f"{py_file}: from {node.module}"
                assert not node.module.startswith("faramir.infrastructure"), (
                    f"{py_file}: from {node.module}"
                )
