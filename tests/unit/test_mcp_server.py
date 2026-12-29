from __future__ import annotations

import ast
import builtins
import json
import logging
import os
import subprocess
import sys
from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import TracebackType
from typing import Any
from uuid import UUID, uuid4

import anyio
import pytest
from mcp import Client
from mcp.types import TextContent
from typer.testing import CliRunner

from faramir.domain import (
    AlertSeverity,
    ChangeEvent,
    ChangeEventType,
    ConnectorTier,
    ConnectorType,
    ContractViolation,
    Mention,
    PresenceUpdateResult,
    QuarantinedBatch,
    QuarantineStatus,
    RunStatus,
    ScrapeRun,
    SelectorOrigin,
    SelectorVersionRecord,
    SimHashCandidate,
    VolumeBaseline,
)
from faramir.infrastructure.config import AppConfig, load_app_config
from faramir.interfaces import cli as cli_mod
from faramir.interfaces import mcp_server as mcp_mod
from faramir.interfaces.bootstrap import DbReadContainer
from faramir.interfaces.mcp_server import FaramirMcpService, create_mcp_server, run_mcp_stdio

_REPO_ROOT = Path(__file__).resolve().parents[2]
_RUNNER = CliRunner()
_NOW = datetime(2026, 12, 13, 12, 0, tzinfo=UTC)


class _FakePool:
    def __init__(self) -> None:
        self.closed = False

    def __enter__(self) -> _FakePool:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        self.close()

    @contextmanager
    def connection(self) -> Iterator[Any]:
        yield object()

    def close(self) -> None:
        self.closed = True


class _FakeMentionRepo:
    def __init__(
        self,
        mentions: Sequence[Mention] = (),
        counts: Mapping[str, int] | None = None,
    ) -> None:
        self._mentions = tuple(mentions)
        self._counts = dict(counts or {})
        self.list_calls: list[dict[str, Any]] = []
        self.key_calls: list[tuple[str, str]] = []

    def upsert_batch(self, mentions: Sequence[Mention], run_id: UUID) -> int:
        return len(mentions)

    def find_existing_urls(self, urls: Sequence[str]) -> Mapping[str, tuple[str, str]]:
        return {}

    def find_recent_simhashes(self, since: datetime) -> Sequence[SimHashCandidate]:
        return ()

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
        self.list_calls.append(
            {
                "source_id": source_id,
                "since": since,
                "tag": tag,
                "search": search,
                "limit": limit,
                "offset": offset,
            }
        )
        filtered = list(self._mentions)
        if source_id is not None:
            filtered = [m for m in filtered if m.source_id == source_id]
        if since is not None:
            filtered = [m for m in filtered if m.fetched_at >= since]
        if tag is not None and tag.strip():
            filtered = [m for m in filtered if tag.strip() in m.tags]
        if search is not None and search.strip():
            needle = search.strip().lower()
            filtered = [
                m
                for m in filtered
                if needle in (m.title or "").lower() or needle in m.body.lower()
            ]
        return tuple(filtered[offset : offset + limit])

    def get_by_key(self, source_id: str, external_id: str) -> Mention | None:
        self.key_calls.append((source_id, external_id))
        return next(
            (
                m
                for m in self._mentions
                if m.source_id == source_id and m.external_id == external_id
            ),
            None,
        )

    def find_by_keys(
        self, source_id: str, external_ids: Sequence[str]
    ) -> Mapping[str, Mention]:
        wanted = set(external_ids)
        return {
            m.external_id: m
            for m in self._mentions
            if m.source_id == source_id and m.external_id in wanted
        }

    def count_by_source(self, source_id: str | None = None) -> Mapping[str, int]:
        if source_id is not None:
            return {source_id: self._counts[source_id]} if source_id in self._counts else {}
        return dict(self._counts)

    def list_extra_field_keys(
        self, *, source_ids: Sequence[str] | None = None
    ) -> tuple[str, ...]:
        return ()


class _FakeRunRepo:
    def __init__(
        self,
        latest_by_source: Mapping[str, ScrapeRun] | None = None,
        baselines: Mapping[str, VolumeBaseline] | None = None,
    ) -> None:
        self._latest = dict(latest_by_source or {})
        self._baselines = dict(baselines or {})
        self.baseline_calls: list[tuple[str, int]] = []

    def create_run(self, run: ScrapeRun) -> ScrapeRun:
        return run

    def finish_run(self, run: ScrapeRun) -> None:
        return None

    def get_volume_baseline(self, source_id: str, window_days: int) -> VolumeBaseline:
        self.baseline_calls.append((source_id, window_days))
        return self._baselines.get(
            source_id,
            VolumeBaseline(source_id=source_id, window_days=window_days),
        )

    def get_latest_runs_by_source(self, source_id: str | None = None) -> Mapping[str, ScrapeRun]:
        if source_id is not None:
            return {source_id: self._latest[source_id]} if source_id in self._latest else {}
        return dict(self._latest)


class _FakeSelectorRepo:
    def __init__(
        self, active_by_source: Mapping[str, SelectorVersionRecord] | None = None
    ) -> None:
        self._active = dict(active_by_source or {})

    def get_active(self, source_id: str) -> SelectorVersionRecord | None:
        return self._active.get(source_id)

    def list_history(self, source_id: str, limit: int = 10) -> Sequence[SelectorVersionRecord]:
        return ()

    def seed_from_yaml(
        self, record: SelectorVersionRecord, *, force_activate: bool = False
    ) -> SelectorVersionRecord:
        return record

    def save_version(
        self, record: SelectorVersionRecord, *, activate: bool = False
    ) -> SelectorVersionRecord:
        return record


class _FakeQuarantineRepo:
    def __init__(
        self,
        batches: Sequence[QuarantinedBatch] = (),
        pending_counts: Mapping[str, int] | None = None,
    ) -> None:
        self._batches = tuple(batches)
        self._pending_counts = dict(pending_counts or {})
        self.list_by_status_calls: list[tuple[QuarantineStatus, str | None, int]] = []

    def save_batch(self, batch: QuarantinedBatch) -> None:
        return None

    def list_pending(self, source_id: str | None = None) -> Sequence[QuarantinedBatch]:
        return self.list_by_status(QuarantineStatus.PENDING_REVIEW, source_id=source_id)

    def list_by_status(
        self,
        status: QuarantineStatus,
        source_id: str | None = None,
        limit: int = 100,
    ) -> Sequence[QuarantinedBatch]:
        self.list_by_status_calls.append((status, source_id, limit))
        matched = [
            b
            for b in self._batches
            if b.status == status and (source_id is None or b.source_id == source_id)
        ]
        return tuple(matched[:limit])

    def mark_resolved(self, batch_id: UUID, status: QuarantineStatus) -> None:
        return None

    def count_pending_by_source(self, source_id: str | None = None) -> Mapping[str, int]:
        if source_id is not None:
            return (
                {source_id: self._pending_counts[source_id]}
                if source_id in self._pending_counts
                else {}
            )
        return dict(self._pending_counts)


class _FakeChangeRepo:
    def __init__(self, events: Sequence[ChangeEvent] = ()) -> None:
        self._events = tuple(events)
        self.list_calls: list[dict[str, Any]] = []

    def record_batch(self, events: Sequence[ChangeEvent]) -> int:
        return len(events)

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
        self.list_calls.append(
            {
                "source_id": source_id,
                "event_type": event_type,
                "field_name": field_name,
                "run_id": run_id,
                "since": since,
                "limit": limit,
                "offset": offset,
            }
        )
        filtered = list(self._events)
        if source_id is not None:
            filtered = [e for e in filtered if e.source_id == source_id]
        if event_type is not None:
            filtered = [e for e in filtered if e.event_type == event_type]
        if field_name is not None:
            filtered = [e for e in filtered if e.field_name == field_name]
        if run_id is not None:
            filtered = [e for e in filtered if e.run_id == run_id]
        if since is not None:
            filtered = [e for e in filtered if e.detected_at >= since]
        return tuple(filtered[offset : offset + limit])

    def count_changes(
        self,
        *,
        source_id: str | None = None,
        event_type: ChangeEventType | None = None,
        since: datetime | None = None,
    ) -> int:
        return len(self._events)

    def record_presence_and_find_removals(
        self,
        *,
        source_id: str,
        seen_items: Sequence[tuple[str, str, str | None]],
        miss_threshold: int,
        observed_at: datetime,
    ) -> PresenceUpdateResult:
        return PresenceUpdateResult()


def _sample_config(tmp_path: Path) -> tuple[Path, AppConfig]:
    cfg_path = tmp_path / "config.yaml"
    cfg_path.write_text(
        """
database_url: "postgresql://faramir_user:super_secret_pg_pass@db.internal:5432/faramir"
alert_webhook_url: "https://hooks.slack.com/services/T000/B000/SUPER_SECRET_WEBHOOK"
schedule_interval_minutes: 60
sources:
  - source_id: hn-search
    connector_type: hacker_news
    base_url: "https://hn.algolia.com/api/v1/search_by_date"
  - source_id: static-main
    connector_type: static_html
    base_url: "https://reviews.example.com/directory"
""",
        encoding="utf-8",
    )
    return cfg_path, load_app_config(cfg_path, environ={})


def _make_mention(
    external_id: str,
    *,
    source_id: str = "hn-search",
    title: str | None = "Postgres signal",
    body: str = "Signal body text",
    tags: tuple[str, ...] = ("bug_report",),
    raw_meta: dict[str, Any] | None = None,
    fetched_at: datetime = _NOW,
) -> Mention:
    return Mention(
        source_id=source_id,
        external_id=external_id,
        canonical_url=f"https://news.ycombinator.com/item?id={external_id}",
        thread_id=f"thread-{external_id}",
        author_handle="alice",
        published_at=fetched_at,
        fetched_at=fetched_at,
        title=title,
        body=body,
        rating=87.5,
        tags=tags,
        content_hash="a" * 64,
        simhash=123456,
        near_dup_cluster_id="cluster-1",
        selector_version="1.0.0+12345678",
        raw_meta=raw_meta if raw_meta is not None else {"raw_points": 99, "secret_debug": "x"},
    )


def _make_batch(
    *,
    source_id: str = "hn-search",
    status: QuarantineStatus = QuarantineStatus.PENDING_REVIEW,
) -> QuarantinedBatch:
    return QuarantinedBatch(
        batch_id=uuid4(),
        run_id=uuid4(),
        source_id=source_id,
        selector_version="1.0.0+12345678",
        status=status,
        item_count=5,
        violations=(
            ContractViolation(
                rule_name="null_rate",
                message="body null rate exceeded threshold",
                severity=AlertSeverity.CRITICAL,
            ),
        ),
        sample_mentions=({"external_id": "m-1", "body": "huge sample"},),
        source_url="https://news.ycombinator.com/newest",
        content_type="text/html",
        raw_payload="<html><body>GIANT RAW PAYLOAD</body></html>",
        raw_payload_truncated=False,
        dom_snippet="<div class='broken'>DOM SNIPPET</div>",
        created_at=_NOW,
    )


def _make_change_event(
    external_id: str,
    *,
    source_id: str = "hn-search",
    event_type: ChangeEventType = ChangeEventType.CHANGED,
    field_name: str | None = "extra_fields.price",
    old_value: str | None = "100.0",
    new_value: str | None = "85.0",
    delta_pct: float | None = -15.0,
    run_id: UUID | None = None,
    detected_at: datetime = _NOW,
) -> ChangeEvent:
    return ChangeEvent(
        event_id=uuid4(),
        source_id=source_id,
        external_id=external_id,
        canonical_url=f"https://news.ycombinator.com/item?id={external_id}",
        title=f"Item {external_id}",
        event_type=event_type,
        field_name=field_name,
        old_value=old_value,
        new_value=new_value,
        delta_pct=delta_pct,
        run_id=run_id,
        detected_at=detected_at,
    )


def _make_db_container(
    tmp_path: Path,
    *,
    mentions: Sequence[Mention] = (),
    counts: Mapping[str, int] | None = None,
    latest_runs: Mapping[str, ScrapeRun] | None = None,
    baselines: Mapping[str, VolumeBaseline] | None = None,
    active_selectors: Mapping[str, SelectorVersionRecord] | None = None,
    batches: Sequence[QuarantinedBatch] = (),
    pending_counts: Mapping[str, int] | None = None,
    changes: Sequence[ChangeEvent] = (),
) -> tuple[Path, DbReadContainer, _FakeMentionRepo, _FakeRunRepo, _FakeQuarantineRepo]:
    cfg_path, config = _sample_config(tmp_path)
    mention_repo = _FakeMentionRepo(mentions=mentions, counts=counts)
    run_repo = _FakeRunRepo(latest_by_source=latest_runs, baselines=baselines)
    selector_repo = _FakeSelectorRepo(active_by_source=active_selectors)
    quarantine_repo = _FakeQuarantineRepo(batches=batches, pending_counts=pending_counts)
    change_repo = _FakeChangeRepo(events=changes)
    db = DbReadContainer(
        config=config,
        pool=_FakePool(),
        mention_repo=mention_repo,
        run_repo=run_repo,
        selector_repo=selector_repo,
        quarantine_repo=quarantine_repo,
        change_repo=change_repo,
    )
    return cfg_path, db, mention_repo, run_repo, quarantine_repo


def test_service_search_mentions_pagination_caps_and_validation(tmp_path: Path) -> None:
    mentions = [
        _make_mention(f"m-{i}", body="x" * 3000, raw_meta={"points": i})
        for i in range(5)
    ]
    _, db, mention_repo, _, _ = _make_db_container(tmp_path, mentions=mentions)
    service = FaramirMcpService(db)

    page1 = service.search_mentions(
        source_id="hn-search",
        tag="bug_report",
        query="xxx",
        since_iso="2026-12-13T10:00:00+00:00",
        limit=2,
        offset=0,
        body_max_chars=20,
    )
    assert page1["returned"] == 2
    assert page1["has_more"] is True
    assert page1["next_offset"] == 2
    assert mention_repo.list_calls[0]["limit"] == 3
    assert mention_repo.list_calls[0]["offset"] == 0
    assert mention_repo.list_calls[0]["since"] == datetime(2026, 12, 13, 10, 0, tzinfo=UTC)
    for item in page1["items"]:
        assert "raw_meta" not in item
        assert item["body_truncated"] is True
        assert item["body_excerpt"].endswith("...")
        assert len(item["body_excerpt"]) <= 20

    page_last = service.search_mentions(limit=2, offset=4, body_max_chars=5000)
    assert page_last["returned"] == 1
    assert page_last["has_more"] is False
    assert page_last["next_offset"] is None

    # Hard caps: limit=500 -> 50 (repo receives 51), body_max_chars=9999 -> 2000
    capped = service.search_mentions(limit=500, body_max_chars=9999)
    assert mention_repo.list_calls[-1]["limit"] == 51
    assert len(capped["items"][0]["body_excerpt"]) <= 2000
    assert capped["items"][0]["body_excerpt"].endswith("...")
    assert capped["items"][0]["body_truncated"] is True

    # Invalid parameters raise ValueError
    with pytest.raises(ValueError, match="offset must be >= 0"):
        service.search_mentions(offset=-1)
    with pytest.raises(ValueError, match="limit must be >= 1"):
        service.search_mentions(limit=0)
    with pytest.raises(ValueError, match="limit must be >= 1"):
        service.search_mentions(limit=True)
    with pytest.raises(ValueError, match="body_max_chars must be >= 1"):
        service.search_mentions(body_max_chars=0)
    with pytest.raises(ValueError, match="Invalid since_iso"):
        service.search_mentions(since_iso="not-a-timestamp")
    with pytest.raises(ValueError, match="Invalid since_iso"):
        service.search_mentions(since_iso="   ")


def test_service_get_mention_hit_miss_and_validation(tmp_path: Path) -> None:
    mention = _make_mention(
        "ext-42",
        body="Complete un-truncated body content",
        raw_meta={"points": 256, "nested": {"ok": True}},
    )
    _, db, mention_repo, _, _ = _make_db_container(tmp_path, mentions=[mention])
    service = FaramirMcpService(db)

    hit = service.get_mention(source_id=" hn-search ", external_id=" ext-42 ")
    assert hit["found"] is True
    assert hit["mention"]["body"] == "Complete un-truncated body content"
    assert hit["mention"]["raw_meta"] == {"points": 256, "nested": {"ok": True}}
    assert mention_repo.key_calls[0] == ("hn-search", "ext-42")

    miss = service.get_mention(source_id="hn-search", external_id="does-not-exist")
    assert miss == {
        "found": False,
        "source_id": "hn-search",
        "external_id": "does-not-exist",
        "mention": None,
    }

    with pytest.raises(ValueError, match="non-empty"):
        service.get_mention(source_id="  ", external_id="ext-42")
    with pytest.raises(ValueError, match="non-empty"):
        service.get_mention(source_id="hn-search", external_id="")


def test_service_get_source_health_metrics_and_no_secret_leakage(tmp_path: Path) -> None:
    run = ScrapeRun(
        run_id=uuid4(),
        source_id="hn-search",
        connector_type=ConnectorType.HACKER_NEWS,
        selector_version="1.0.0+12345678",
        status=RunStatus.SUCCEEDED,
        started_at=_NOW - timedelta(minutes=5),
        finished_at=_NOW,
        items_fetched=40,
        items_upserted=32,
        contract_passed=True,
    )
    selector = SelectorVersionRecord(
        source_id="hn-search",
        connector_type=ConnectorType.HACKER_NEWS,
        version="1.0.0",
        tier=ConnectorTier.API_FEED,
        spec_yaml="version: '1.0.0'\n",
        spec_hash="a" * 64,
        created_by=SelectorOrigin.GIT_SEED,
        is_active=True,
    )
    baseline = VolumeBaseline(
        source_id="hn-search",
        window_days=7,
        run_count=6,
        median_items=35.5,
    )
    _, db, _, run_repo, _ = _make_db_container(
        tmp_path,
        counts={"hn-search": 120},
        latest_runs={"hn-search": run},
        baselines={"hn-search": baseline},
        active_selectors={"hn-search": selector},
        pending_counts={"hn-search": 2},
    )
    service = FaramirMcpService(db)

    result = service.get_source_health()
    assert len(result["sources"]) == 2
    by_id = {entry["source_id"]: entry for entry in result["sources"]}

    hn = by_id["hn-search"]
    assert hn["connector_type"] == "hacker_news"
    assert hn["last_run_status"] == "succeeded"
    assert hn["last_items_fetched"] == 40
    assert hn["last_items_upserted"] == 32
    assert hn["last_contract_passed"] is True
    assert hn["active_selector_version"] == "1.0.0+aaaaaaaa"
    assert hn["total_mentions"] == 120
    assert hn["pending_quarantined_batches"] == 2
    assert hn["baseline_7d"] == {"run_count": 6, "median_items": 35.5}

    static = by_id["static-main"]
    assert static["last_run_status"] is None
    assert static["active_selector_version"] is None
    assert static["total_mentions"] == 0
    assert static["pending_quarantined_batches"] == 0
    assert static["baseline_7d"] == {"run_count": 0, "median_items": 0.0}
    assert ("hn-search", 7) in run_repo.baseline_calls

    # Single-source filter
    filtered = service.get_source_health(source_id="hn-search")
    assert [s["source_id"] for s in filtered["sources"]] == ["hn-search"]

    # Zero secret leakage
    dumped = json.dumps(result)
    assert "super_secret_pg_pass" not in dumped
    assert "SUPER_SECRET_WEBHOOK" not in dumped
    assert "postgresql://" not in dumped

    # Unknown source_id rejected
    with pytest.raises(ValueError, match="Unknown source_id"):
        service.get_source_health(source_id="unknown-source")


def test_service_list_quarantined_batches_dynamic_statuses_and_no_blobs(tmp_path: Path) -> None:
    batches = [_make_batch(status=status) for status in QuarantineStatus]
    _, db, _, _, quarantine_repo = _make_db_container(tmp_path, batches=batches)
    service = FaramirMcpService(db)

    for status in QuarantineStatus:
        res = service.list_quarantined_batches(status=status.value, limit=999)
        assert res["returned"] == 1
        assert quarantine_repo.list_by_status_calls[-1] == (status, None, 50)
        entry = res["batches"][0]
        assert entry["status"] == status.value
        assert entry["item_count"] == 5
        assert len(entry["violations"]) == 1
        assert "raw_payload" not in entry
        assert "dom_snippet" not in entry
        assert "sample_mentions" not in entry
        assert "GIANT RAW PAYLOAD" not in json.dumps(entry)
        assert "DOM SNIPPET" not in json.dumps(entry)

    with pytest.raises(ValueError, match="Invalid quarantine status"):
        service.list_quarantined_batches(status="bogus_status")
    with pytest.raises(ValueError, match="limit must be >= 1"):
        service.list_quarantined_batches(limit=0)


def test_service_list_changes_pagination_filtering_and_validation(tmp_path: Path) -> None:
    rid = uuid4()
    events = [
        _make_change_event(f"c-{i}", run_id=rid, detected_at=_NOW - timedelta(minutes=i))
        for i in range(4)
    ]
    _, db, _, _, _ = _make_db_container(tmp_path, changes=events)
    service = FaramirMcpService(db)

    page1 = service.list_changes(
        source_id="hn-search",
        event_type="changed",
        field_name="extra_fields.price",
        run_id=str(rid),
        since_iso="2026-12-13T11:00:00Z",
        limit=2,
        offset=0,
    )
    assert page1["returned"] == 2
    assert page1["has_more"] is True
    assert page1["next_offset"] == 2
    assert page1["items"][0]["event_type"] == "changed"
    assert page1["items"][0]["delta_pct"] == -15.0

    page2 = service.list_changes(limit=2, offset=2)
    assert page2["returned"] == 2
    assert page2["has_more"] is False
    assert page2["next_offset"] is None

    with pytest.raises(ValueError, match="Invalid event_type"):
        service.list_changes(event_type="bogus")
    with pytest.raises(ValueError, match="Invalid run_id UUID"):
        service.list_changes(run_id="not-a-uuid")
    with pytest.raises(ValueError, match="limit must be >= 1"):
        service.list_changes(limit=0)
    with pytest.raises(ValueError, match="offset must be >= 0"):
        service.list_changes(offset=-1)


def test_mcp_sdk_v2_protocol_smoke_and_tool_error_boundary(tmp_path: Path) -> None:
    mention = _make_mention("ext-101", body="MCP protocol test mention", raw_meta={"k": "v"})
    batch = _make_batch(status=QuarantineStatus.PENDING_REVIEW)
    run_id = uuid4()
    changes = [
        _make_change_event("ext-101", run_id=run_id),
        _make_change_event(
            "ext-102",
            event_type=ChangeEventType.ADDED,
            field_name=None,
            old_value=None,
            new_value="New",
            delta_pct=None,
            run_id=run_id,
        ),
        _make_change_event(
            "ext-103",
            event_type=ChangeEventType.REMOVED,
            field_name=None,
            old_value="Gone",
            new_value=None,
            delta_pct=None,
            run_id=run_id,
        ),
    ]
    _, db, _, _, _ = _make_db_container(
        tmp_path,
        mentions=[mention],
        counts={"hn-search": 1},
        batches=[batch],
        pending_counts={"hn-search": 1},
        changes=changes,
    )
    server = create_mcp_server(db)

    async def _exercise() -> None:
        async with Client(server) as client:
            tools_res = await client.list_tools()
            tools_by_name = {tool.name: tool for tool in tools_res.tools}
            expected_tools = {
                "search_mentions",
                "get_mention",
                "get_source_health",
                "list_quarantined_batches",
                "list_changes",
            }
            assert set(tools_by_name) == expected_tools
            for tool in tools_by_name.values():
                assert tool.annotations is not None
                assert tool.annotations.read_only_hint is True
                assert tool.annotations.destructive_hint is False
                assert tool.annotations.idempotent_hint is True
                assert tool.annotations.open_world_hint is False

            search_res = await client.call_tool("search_mentions", {"limit": 5})
            assert not search_res.is_error
            assert search_res.structured_content is not None
            assert search_res.structured_content["returned"] == 1
            assert "raw_meta" not in search_res.structured_content["items"][0]

            get_res = await client.call_tool(
                "get_mention",
                {"source_id": "hn-search", "external_id": "ext-101"},
            )
            assert not get_res.is_error
            assert get_res.structured_content is not None
            assert get_res.structured_content["found"] is True
            assert get_res.structured_content["mention"]["raw_meta"] == {"k": "v"}

            health_res = await client.call_tool("get_source_health", {"source_id": "hn-search"})
            assert not health_res.is_error
            assert health_res.structured_content is not None
            assert health_res.structured_content["sources"][0]["total_mentions"] == 1

            q_res = await client.call_tool(
                "list_quarantined_batches",
                {"status": "pending_review", "limit": 5},
            )
            assert not q_res.is_error
            assert q_res.structured_content is not None
            assert q_res.structured_content["returned"] == 1
            assert "raw_payload" not in q_res.structured_content["batches"][0]

            ch_res = await client.call_tool("list_changes", {"limit": 2, "offset": 0})
            assert not ch_res.is_error
            assert ch_res.structured_content is not None
            assert ch_res.structured_content["returned"] == 2
            assert ch_res.structured_content["has_more"] is True
            assert ch_res.structured_content["next_offset"] == 2

            # ToolError boundary: invalid since_iso, source_id, event_type, run_id
            bad_since = await client.call_tool("search_mentions", {"since_iso": "not-a-date"})
            assert bad_since.is_error is True
            bad_since_text = " ".join(
                block.text for block in bad_since.content if isinstance(block, TextContent)
            )
            assert "Invalid since_iso" in bad_since_text

            bad_source = await client.call_tool(
                "get_source_health", {"source_id": "nonexistent-source"}
            )
            assert bad_source.is_error is True
            bad_source_text = " ".join(
                block.text for block in bad_source.content if isinstance(block, TextContent)
            )
            assert "Unknown source_id" in bad_source_text

            bad_ev_type = await client.call_tool(
                "list_changes", {"event_type": "invalid_type"}
            )
            assert bad_ev_type.is_error is True
            bad_ev_text = " ".join(
                block.text for block in bad_ev_type.content if isinstance(block, TextContent)
            )
            assert "Invalid event_type" in bad_ev_text

            bad_run_id = await client.call_tool(
                "list_changes", {"run_id": "not-a-valid-uuid"}
            )
            assert bad_run_id.is_error is True
            bad_run_text = " ".join(
                block.text for block in bad_run_id.content if isinstance(block, TextContent)
            )
            assert "Invalid run_id UUID" in bad_run_text

    anyio.run(_exercise, backend="asyncio")


@pytest.mark.parametrize(
    "error_message",
    [
        "no such table: change_events",
        'relation "change_events" does not exist',
    ],
)
def test_mcp_list_changes_pre_003_db_returns_migrate_hint(
    tmp_path: Path,
    error_message: str,
) -> None:
    class _UnmigratedChangeRepo(_FakeChangeRepo):
        def list_changes(self, **kwargs: Any) -> Sequence[ChangeEvent]:
            raise RuntimeError(error_message)

    _, db, _, _, _ = _make_db_container(tmp_path)
    db.change_repo = _UnmigratedChangeRepo()
    server = create_mcp_server(db)

    async def _exercise() -> None:
        async with Client(server) as client:
            res = await client.call_tool("list_changes", {"limit": 5})
            assert res.is_error is True
            text = " ".join(
                block.text for block in res.content if isinstance(block, TextContent)
            )
            assert "faramir migrate" in text
            assert "Change tracking table is not initialized yet" in text

    anyio.run(_exercise, backend="asyncio")


def test_run_mcp_stdio_configures_stderr_logging_and_closes_db(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _, db, _, _, _ = _make_db_container(tmp_path)
    run_calls: list[str] = []

    class _FakeServer:
        def run(self, *, transport: str = "stdio") -> None:
            run_calls.append(transport)
            # Confirm root logger streams exclusively to stderr (never stdout)
            root_handlers = logging.getLogger().handlers
            assert root_handlers
            for handler in root_handlers:
                if isinstance(handler, logging.StreamHandler):
                    assert handler.stream is sys.stderr

    monkeypatch.setattr(mcp_mod, "build_db_container", lambda cfg: db)
    monkeypatch.setattr(mcp_mod, "create_mcp_server", lambda container: _FakeServer())

    run_mcp_stdio(db.config)
    assert run_calls == ["stdio"]
    assert db._closed is True


def test_cli_mcp_missing_extra_writes_only_stderr_and_exits_1(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cfg_path, _ = _sample_config(tmp_path)
    real_import = builtins.__import__

    def _missing_mcp_import(
        name: str,
        globals_: Mapping[str, Any] | None = None,
        locals_: Mapping[str, Any] | None = None,
        fromlist: Sequence[str] = (),
        level: int = 0,
    ) -> Any:
        if name == "faramir.interfaces.mcp_server" or name.startswith("mcp"):
            raise ModuleNotFoundError("No module named 'mcp'", name="mcp")
        return real_import(name, globals_, locals_, fromlist, level)

    monkeypatch.delitem(sys.modules, "faramir.interfaces.mcp_server", raising=False)
    monkeypatch.setattr(builtins, "__import__", _missing_mcp_import)

    result = _RUNNER.invoke(cli_mod.app, ["mcp", "--config", str(cfg_path)])
    assert result.exit_code == 1
    assert result.stdout == ""
    assert 'pip install "faramir-cli[mcp]"' in result.stderr


def test_cli_mcp_invokes_run_mcp_stdio_with_zero_stdout(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cfg_path, expected_cfg = _sample_config(tmp_path)
    captured: list[AppConfig] = []

    monkeypatch.setattr(mcp_mod, "run_mcp_stdio", lambda cfg: captured.append(cfg))

    result = _RUNNER.invoke(cli_mod.app, ["mcp", "--config", str(cfg_path)])
    assert result.exit_code == 0
    assert result.stdout == ""
    assert result.stderr == ""
    assert len(captured) == 1
    assert captured[0].sources == expected_cfg.sources


def test_dip_mcp_import_isolation_ast_and_cli_subprocess() -> None:
    src_root = _REPO_ROOT / "src" / "faramir"
    allowed = (src_root / "interfaces" / "mcp_server.py").resolve()
    violations: list[str] = []

    for py_file in sorted(src_root.rglob("*.py")):
        if py_file.resolve() == allowed:
            continue
        tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=str(py_file))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    if alias.name == "mcp" or alias.name.startswith("mcp."):
                        violations.append(f"{py_file}: import {alias.name}")
            elif (
                isinstance(node, ast.ImportFrom)
                and node.module is not None
                and (node.module == "mcp" or node.module.startswith("mcp."))
            ):
                violations.append(f"{py_file}: from {node.module} import ...")

    assert violations == []

    # Isolated subprocess: importing faramir.interfaces.cli must not import mcp
    proc = subprocess.run(
        [
            sys.executable,
            "-c",
            (
                "import sys; import faramir.interfaces.cli; "
                "assert 'mcp' not in sys.modules, 'mcp eagerly imported'; "
                "assert 'faramir.interfaces.mcp_server' not in sys.modules, "
                "'mcp_server eagerly imported'"
            ),
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, f"stderr={proc.stderr} stdout={proc.stdout}"


def test_cli_mcp_print_config_works_without_mcp_extra_and_never_leaks_secrets(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cfg_path = tmp_path / "my config" / "config.yaml"
    cfg_path.parent.mkdir(parents=True)
    cfg_path.write_text('database_url: "${DATABASE_URL}"\n', encoding="utf-8")

    secret_dsn = "postgresql://admin:ULTRA_SECRET_PG_PASS_999@db.internal:5432/faramir"
    monkeypatch.setenv("DATABASE_URL", secret_dsn)

    # Simulate an unactivated .venv with a sibling faramir(.exe) shim
    fake_venv_bin = tmp_path / "fake_venv" / "Scripts"
    fake_venv_bin.mkdir(parents=True)
    fake_python = fake_venv_bin / ("python.exe" if os.name == "nt" else "python")
    fake_python.write_text("", encoding="utf-8")
    exe_name = "faramir.exe" if os.name == "nt" else "faramir"
    fake_shim = fake_venv_bin / exe_name
    fake_shim.write_text("", encoding="utf-8")
    monkeypatch.setattr(sys, "executable", str(fake_python))

    # Block importing mcp / mcp_server to prove --print-config needs neither
    real_import = builtins.__import__

    def _missing_mcp_import(
        name: str,
        globals_: Mapping[str, Any] | None = None,
        locals_: Mapping[str, Any] | None = None,
        fromlist: Sequence[str] = (),
        level: int = 0,
    ) -> Any:
        if name == "faramir.interfaces.mcp_server" or name.startswith("mcp"):
            raise ModuleNotFoundError("No module named 'mcp'", name="mcp")
        return real_import(name, globals_, locals_, fromlist, level)

    monkeypatch.delitem(sys.modules, "faramir.interfaces.mcp_server", raising=False)
    monkeypatch.setattr(builtins, "__import__", _missing_mcp_import)

    result = _RUNNER.invoke(
        cli_mod.app,
        ["mcp", "--print-config", "--config", str(cfg_path)],
    )
    assert result.exit_code == 0, result.output
    parsed = json.loads(result.stdout)
    server_cfg = parsed["mcpServers"]["faramir"]
    assert server_cfg["command"] == str(fake_shim)
    assert server_cfg["args"] == ["mcp", "--config", str(cfg_path.resolve())]
    assert "ULTRA_SECRET_PG_PASS_999" not in result.stdout
    assert "ULTRA_SECRET_PG_PASS_999" not in result.stderr
    assert "env" not in server_cfg


def test_cli_mcp_autoloads_sibling_dotenv_with_zero_stdout(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cfg_path = tmp_path / "config.yaml"
    cfg_path.write_text(
        'database_url: "${FARAMIR_MCP_DOTENV_DSN}"\nsources: []\n',
        encoding="utf-8",
    )
    (tmp_path / ".env").write_text(
        'FARAMIR_MCP_DOTENV_DSN="postgresql://u:p@localhost:5432/faramir"\n',
        encoding="utf-8",
    )
    monkeypatch.delenv("FARAMIR_MCP_DOTENV_DSN", raising=False)
    monkeypatch.delenv("FARAMIR_NO_DOTENV", raising=False)

    captured: list[AppConfig] = []
    monkeypatch.setattr(mcp_mod, "run_mcp_stdio", lambda cfg: captured.append(cfg))

    result = _RUNNER.invoke(cli_mod.app, ["mcp", "--config", str(cfg_path)])
    assert result.exit_code == 0, result.output
    assert result.stdout == ""
    assert result.stderr == ""
    assert len(captured) == 1
    assert captured[0].database_url == "postgresql://u:p@localhost:5432/faramir"


def test_mcp_extra_fields_full_on_get_and_bounded_preview_on_search(tmp_path: Path) -> None:
    long_desc = "A" * 260
    many_tags = [f"item-{idx}" for idx in range(9)]
    product = _make_mention("prod-99", title="Book 99", body="Product body").model_copy(
        update={
            "schema_preset": "product",
            "extra_fields": {
                "price": 51.77,
                "summary": long_desc,
                "categories": many_tags,
            },
        }
    )
    _, db, _, _, _ = _make_db_container(tmp_path, mentions=[product])
    service = FaramirMcpService(db)

    full = service.get_mention(source_id="hn-search", external_id="prod-99")
    assert full["found"] is True
    assert full["mention"]["schema_preset"] == "product"
    assert full["mention"]["extra_fields"]["summary"] == long_desc
    assert full["mention"]["extra_fields"]["categories"] == many_tags
    assert full["mention"]["extra_fields"]["price"] == 51.77

    search = service.search_mentions(limit=5)
    assert search["returned"] == 1
    item = search["items"][0]
    assert item["schema_preset"] == "product"
    assert item["extra_fields"]["price"] == 51.77
    assert len(item["extra_fields"]["summary"]) <= 200
    assert item["extra_fields"]["summary"].endswith("...")
    assert item["extra_fields"]["categories"] == many_tags[:5]

