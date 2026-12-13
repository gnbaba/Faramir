from __future__ import annotations

import ast
import os
import subprocess
import sys
from collections.abc import Iterator, Mapping, Sequence
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import UUID

from faramir.domain.contracts import (
    DataContract,
    HealthAlert,
    QuarantinePolicy,
    VolumeBaseline,
    VolumeRule,
)
from faramir.domain.enums import (
    AlertSeverity,
    ConnectorTier,
    ConnectorType,
    ParserEngine,
    QuarantineStatus,
    RunStatus,
)
from faramir.domain.exceptions import FetchError, NeedsPaidApiError, PolicyBlockedError
from faramir.domain.healing import QuarantinedBatch
from faramir.domain.models import (
    Mention,
    RawDocument,
    RawMention,
    ScrapeRun,
    SimHashCandidate,
    SourceCheckpoint,
    SourceConfig,
)
from faramir.domain.selectors import SelectorConfig
from faramir.harness.validator import DataContractValidator
from faramir.pipeline.deduplicator import TwoStageDeduplicator
from faramir.pipeline.normalizer import MentionNormalizer
from faramir.pipeline.orchestrator import PipelineOrchestrator
from faramir.pipeline.tagger import RuleBasedTagger, TagRule

NOW = datetime(2026, 3, 20, 12, 0, tzinfo=UTC)


class FakeRunRepo:
    def __init__(self, baseline: VolumeBaseline | None = None) -> None:
        self.created: list[ScrapeRun] = []
        self.finished: list[ScrapeRun] = []
        self._baseline = baseline or VolumeBaseline(source_id="hn-main", window_days=7)

    def create_run(self, run: ScrapeRun) -> ScrapeRun:
        self.created.append(run)
        return run

    def finish_run(self, run: ScrapeRun) -> None:
        self.finished.append(run)

    def get_volume_baseline(self, source_id: str, window_days: int) -> VolumeBaseline:
        return self._baseline

    def get_latest_runs_by_source(self, source_id: str | None = None) -> Mapping[str, ScrapeRun]:
        return {}


class FakeMentionRepo:
    def __init__(self) -> None:
        self.upserted_batches: list[tuple[tuple[Mention, ...], UUID]] = []

    def upsert_batch(self, mentions: Sequence[Mention], run_id: UUID) -> int:
        batch = tuple(mentions)
        self.upserted_batches.append((batch, run_id))
        return len(batch)

    def find_existing_urls(self, urls: Sequence[str]) -> Mapping[str, tuple[str, str]]:
        return {}

    def find_recent_simhashes(self, since: datetime) -> Sequence[SimHashCandidate]:
        return ()

    def list_mentions(
        self,
        *,
        source_id: str | None = None,
        since: datetime | None = None,
        tag: str | None = None,
        search: str | None = None,
        limit: int = 10_000,
        offset: int = 0,
    ) -> Sequence[Mention]:
        return ()

    def get_by_key(self, source_id: str, external_id: str) -> Mention | None:
        return None

    def count_by_source(self, source_id: str | None = None) -> Mapping[str, int]:
        return {}


class FakeCheckpointRepo:
    def __init__(self, initial: SourceCheckpoint | None = None) -> None:
        self.current = initial
        self.saved: list[SourceCheckpoint] = []

    def get(self, source_id: str) -> SourceCheckpoint | None:
        return self.current

    def save(self, checkpoint: SourceCheckpoint) -> None:
        self.current = checkpoint
        self.saved.append(checkpoint)


class FakeQuarantineRepo:
    def __init__(self) -> None:
        self.batches: list[QuarantinedBatch] = []

    def save_batch(self, batch: QuarantinedBatch) -> None:
        self.batches.append(batch)

    def list_pending(self, source_id: str | None = None) -> Sequence[QuarantinedBatch]:
        return self.batches

    def list_by_status(
        self,
        status: QuarantineStatus,
        source_id: str | None = None,
        limit: int = 100,
    ) -> Sequence[QuarantinedBatch]:
        return tuple(
            b
            for b in self.batches
            if b.status == status and (source_id is None or b.source_id == source_id)
        )[:limit]

    def mark_resolved(self, batch_id: UUID, status: QuarantineStatus) -> None:
        return None

    def count_pending_by_source(self, source_id: str | None = None) -> Mapping[str, int]:
        return {}


class FakeAlertSink:
    def __init__(self, *, fail: bool = False) -> None:
        self.fail = fail
        self.alerts: list[HealthAlert] = []

    def send(self, alert: HealthAlert) -> None:
        if self.fail:
            raise RuntimeError("alert webhook unavailable")
        self.alerts.append(alert)


class FakeParser:
    def __init__(self, mentions_by_url: Mapping[str, Sequence[RawMention]] | None = None) -> None:
        self._mentions_by_url = dict(mentions_by_url or {})

    def parse(
        self,
        doc: RawDocument,
        source: SourceConfig,
        selector_config: SelectorConfig,
    ) -> Sequence[RawMention]:
        return self._mentions_by_url.get(doc.url, ())


class FakeConnector:
    def __init__(
        self,
        docs: Sequence[RawDocument] = (),
        parser: FakeParser | None = None,
        *,
        error: Exception | None = None,
    ) -> None:
        self._docs = tuple(docs)
        self._parser = parser or FakeParser()
        self._error = error

    @property
    def connector_type(self) -> ConnectorType:
        return ConnectorType.HACKER_NEWS

    @property
    def tier(self) -> ConnectorTier:
        return ConnectorTier.API_FEED

    @property
    def parser(self) -> FakeParser:
        return self._parser

    def collect(
        self,
        source: SourceConfig,
        selector_config: SelectorConfig,
        checkpoint: SourceCheckpoint | None = None,
    ) -> Iterator[RawDocument]:
        if self._error is not None:
            raise self._error
        return iter(self._docs)


def _source(*, keywords: tuple[str, ...] = (), require_keyword_match: bool = False) -> SourceConfig:
    return SourceConfig(
        source_id="hn-main",
        connector_type=ConnectorType.HACKER_NEWS,
        base_url="https://news.ycombinator.com",
        keywords=keywords,
        require_keyword_match=require_keyword_match,
    )


def _selector() -> SelectorConfig:
    return SelectorConfig(
        version="1.0.0",
        connector_type=ConnectorType.HACKER_NEWS,
        engine=ParserEngine.JSON_PATH,
        item_selector="json:$.hits[*]",
    )


def _contract(*, allow_zero_items: bool = False) -> DataContract:
    return DataContract(
        source_id="hn-main",
        volume_rule=VolumeRule(allow_zero_items=allow_zero_items),
        quarantine_policy=QuarantinePolicy(max_raw_payload_bytes=32, max_dom_snippet_bytes=16),
    )


def _doc(
    url: str = "https://news.ycombinator.com/page1",
    *,
    not_modified: bool = False,
    next_cursor: str | None = None,
    body: str = '{"hits": []}',
) -> RawDocument:
    return RawDocument(
        url=url,
        status_code=304 if not_modified else 200,
        content_type="application/json",
        body=body,
        fetched_at=NOW,
        not_modified=not_modified,
        next_cursor=next_cursor,
    )


def _raw(
    external_id: str,
    *,
    published_at: datetime | None = None,
    body: str = "Faramir ingestion works",
) -> RawMention:
    return RawMention(
        source_id="hn-main",
        selector_version="1.0.0+12345678",
        fetched_at=NOW,
        external_id=external_id,
        canonical_url=f"https://news.ycombinator.com/item?id={external_id}",
        published_at=published_at,
        title="Signal",
        body=body,
    )


def _build_orchestrator(
    *,
    run_repo: FakeRunRepo | None = None,
    mention_repo: FakeMentionRepo | None = None,
    checkpoint_repo: FakeCheckpointRepo | None = None,
    quarantine_repo: FakeQuarantineRepo | None = None,
    alert_sink: FakeAlertSink | None = None,
) -> tuple[
    PipelineOrchestrator,
    FakeRunRepo,
    FakeMentionRepo,
    FakeCheckpointRepo,
    FakeQuarantineRepo,
    FakeAlertSink,
]:
    rr = run_repo or FakeRunRepo()
    mr = mention_repo or FakeMentionRepo()
    cr = checkpoint_repo or FakeCheckpointRepo()
    qr = quarantine_repo or FakeQuarantineRepo()
    sink = alert_sink or FakeAlertSink()
    orch = PipelineOrchestrator(
        run_repo=rr,
        mention_repo=mr,
        checkpoint_repo=cr,
        quarantine_repo=qr,
        contract_validator=DataContractValidator(clock=lambda: NOW),
        normalizer=MentionNormalizer(),
        deduplicator=TwoStageDeduplicator(clock=lambda: NOW),
        tagger=RuleBasedTagger(rules=(TagRule(tag="ingestion", keywords=("ingestion",)),)),
        alert_sink=sink,
        clock=lambda: NOW,
    )
    return orch, rr, mr, cr, qr, sink


def test_happy_path_runs_all_six_stages_and_advances_checkpoint() -> None:
    orch, rr, mr, cr, qr, sink = _build_orchestrator()
    doc = _doc(next_cursor="cursor-2")
    raw1 = _raw("1", published_at=NOW - timedelta(minutes=10), body="Faramir ingestion signal")
    raw2 = _raw("2", published_at=NOW - timedelta(minutes=2), body="Unrelated topic")
    connector = FakeConnector([doc], FakeParser({doc.url: [raw1, raw2]}))

    run = orch.run_source(
        source=_source(keywords=("faramir",), require_keyword_match=True),
        connector=connector,
        selector_config=_selector(),
        selector_version="1.0.0+12345678",
        contract=_contract(),
    )

    assert run.status == RunStatus.SUCCEEDED
    assert run.contract_passed is True
    assert run.items_fetched == 2
    assert run.items_upserted == 1
    assert run.items_dropped == 1
    assert len(mr.upserted_batches) == 1
    upserted_mentions, _ = mr.upserted_batches[0]
    assert upserted_mentions[0].tags == ("faramir", "ingestion")
    assert len(cr.saved) == 1
    assert cr.saved[0].cursor == "cursor-2"
    assert cr.saved[0].last_published_at == NOW - timedelta(minutes=2)
    assert qr.batches == []
    assert sink.alerts == []
    assert len(rr.finished) == 1


def test_zero_docs_non_304_quarantines_cleanly_with_none_doc_fields() -> None:
    orch, rr, mr, cr, qr, sink = _build_orchestrator()
    connector = FakeConnector(docs=())

    run = orch.run_source(
        source=_source(),
        connector=connector,
        selector_config=_selector(),
        selector_version="1.0.0+12345678",
        contract=_contract(allow_zero_items=False),
    )

    assert run.status == RunStatus.QUARANTINED
    assert run.contract_passed is False
    assert len(qr.batches) == 1
    batch = qr.batches[0]
    assert batch.source_url is None
    assert batch.content_type is None
    assert batch.raw_payload is None
    assert batch.raw_payload_truncated is False
    assert batch.dom_snippet is None
    assert mr.upserted_batches == []
    assert cr.saved == []
    assert len(sink.alerts) == 1
    assert sink.alerts[0].severity == AlertSeverity.CRITICAL
    assert len(rr.finished) == 1


def test_pre_checkpoint_validation_inclusive_boundary_and_cursor_preservation() -> None:
    cutoff = NOW - timedelta(hours=1)
    initial_cp = SourceCheckpoint(
        source_id="hn-main",
        cursor="prior-cursor",
        last_published_at=cutoff,
        updated_at=cutoff,
    )
    orch, _, mr, cr, qr, _ = _build_orchestrator(checkpoint_repo=FakeCheckpointRepo(initial_cp))
    doc = _doc(next_cursor=None)
    older = _raw("1", published_at=cutoff - timedelta(seconds=1))
    boundary = _raw("2", published_at=cutoff)
    connector = FakeConnector([doc], FakeParser({doc.url: [older, boundary]}))

    run = orch.run_source(
        source=_source(),
        connector=connector,
        selector_config=_selector(),
        selector_version="1.0.0+12345678",
        contract=_contract(allow_zero_items=False),
    )

    assert run.status == RunStatus.SUCCEEDED
    assert run.items_fetched == 2
    assert run.items_upserted == 1
    assert mr.upserted_batches[0][0][0].external_id == "2"
    assert cr.saved[0].cursor == "prior-cursor"
    assert cr.saved[0].last_published_at == cutoff
    assert qr.batches == []


def test_persist_before_alert_when_alert_sink_fails_on_quarantine_and_policy_block() -> None:
    failing_sink = FakeAlertSink(fail=True)
    orch, rr, _, _, qr, _ = _build_orchestrator(alert_sink=failing_sink)

    long_body = "X" * 100
    doc = _doc(body=long_body)
    quarantine_contract = DataContract(
        source_id="hn-main",
        volume_rule=VolumeRule(allow_zero_items=False),
        quarantine_policy=QuarantinePolicy(max_raw_payload_bytes=20, max_dom_snippet_bytes=10),
    )
    q_run_fail = orch.run_source(
        source=_source(),
        connector=FakeConnector([doc], FakeParser({doc.url: []})),
        selector_config=_selector(),
        selector_version="1.0.0+12345678",
        contract=quarantine_contract,
    )
    assert q_run_fail.status == RunStatus.QUARANTINED
    assert len(qr.batches) == 1
    assert qr.batches[0].raw_payload_truncated is True
    assert len(qr.batches[0].raw_payload or "") == 20
    assert len(qr.batches[0].dom_snippet or "") == 10

    blocked_run = orch.run_source(
        source=_source(),
        connector=FakeConnector(error=PolicyBlockedError("https://news.ycombinator.com", "robots")),
        selector_config=_selector(),
        selector_version="1.0.0+12345678",
        contract=_contract(),
    )
    assert blocked_run.status == RunStatus.BLOCKED_BY_POLICY
    assert rr.finished[-1].status == RunStatus.BLOCKED_BY_POLICY


def test_terminal_error_states_and_304_not_modified() -> None:
    orch, rr, mr, cr, _, sink = _build_orchestrator()

    paid_run = orch.run_source(
        source=_source(),
        connector=FakeConnector(error=NeedsPaidApiError("https://example.com", "402")),
        selector_config=_selector(),
        selector_version="1.0.0+12345678",
        contract=_contract(),
    )
    assert paid_run.status == RunStatus.NEEDS_PAID_API
    assert sink.alerts[-1].severity == AlertSeverity.WARNING

    fetch_run = orch.run_source(
        source=_source(),
        connector=FakeConnector(error=FetchError("https://example.com", "503")),
        selector_config=_selector(),
        selector_version="1.0.0+12345678",
        contract=_contract(),
    )
    assert fetch_run.status == RunStatus.FAILED
    assert [a.severity for a in sink.alerts] == [
        AlertSeverity.WARNING,
        AlertSeverity.CRITICAL,
    ]

    class ExplodingMentionRepo(FakeMentionRepo):
        def upsert_batch(self, mentions: Sequence[Mention], run_id: UUID) -> int:
            raise RuntimeError("db connection lost")

    orch_boom, rr_boom, _, _, _, sink_boom = _build_orchestrator(
        mention_repo=ExplodingMentionRepo()
    )
    doc = _doc()
    boom_run = orch_boom.run_source(
        source=_source(),
        connector=FakeConnector([doc], FakeParser({doc.url: [_raw("9")]})),
        selector_config=_selector(),
        selector_version="1.0.0+12345678",
        contract=_contract(),
    )
    assert boom_run.status == RunStatus.FAILED
    assert rr_boom.finished[-1].status == RunStatus.FAILED
    assert sink_boom.alerts[-1].severity == AlertSeverity.CRITICAL

    doc_304 = _doc(not_modified=True)
    run_304 = orch.run_source(
        source=_source(),
        connector=FakeConnector([doc_304]),
        selector_config=_selector(),
        selector_version="1.0.0+12345678",
        contract=_contract(allow_zero_items=False),
    )
    assert run_304.status == RunStatus.SUCCEEDED
    assert run_304.http_not_modified == 1
    assert mr.upserted_batches == []
    assert cr.saved == []
    assert rr.finished[-1].status == RunStatus.SUCCEEDED


def test_empty_exception_message_uses_exception_type_and_valid_alert() -> None:
    orch, rr, _, _, _, sink = _build_orchestrator()
    run = orch.run_source(
        source=_source(),
        connector=FakeConnector(error=TimeoutError()),
        selector_config=_selector(),
        selector_version="1.0.0+12345678",
        contract=_contract(),
    )
    assert run.status == RunStatus.FAILED
    assert run.error_message == "TimeoutError"
    assert rr.finished[-1].error_message == "TimeoutError"
    assert len(sink.alerts) == 1
    assert sink.alerts[0].message == "TimeoutError"


def test_pipeline_and_harness_import_no_infra_or_pydantic() -> None:
    forbidden = {
        "pydantic",
        "httpx",
        "psycopg",
        "psycopg_pool",
        "parsel",
        "yaml",
        "protego",
        "feedparser",
        "typer",
        "apscheduler",
    }
    src_root = Path(__file__).resolve().parents[2] / "src" / "faramir"
    for subdir in ("pipeline", "harness"):
        for py_file in (src_root / subdir).glob("*.py"):
            tree = ast.parse(py_file.read_text(encoding="utf-8"))
            for node in ast.walk(tree):
                if isinstance(node, ast.Import):
                    roots = {alias.name.split(".")[0] for alias in node.names}
                    assert roots.isdisjoint(forbidden), f"{py_file.name}: {roots & forbidden}"
                elif isinstance(node, ast.ImportFrom) and node.module:
                    root = node.module.split(".")[0]
                    assert root not in forbidden, f"{py_file.name}: {root}"

    script = (
        "import sys, faramir.pipeline, faramir.harness; "
        f"bad = {sorted(forbidden - {'pydantic'})!r}; "
        "loaded = [m for m in bad if m in sys.modules]; "
        "assert not loaded, f'Forbidden modules loaded: {loaded}'"
    )
    subprocess.run(
        [sys.executable, "-c", script],
        check=True,
        env={**os.environ, "PYTHONPATH": str(src_root.parent)},
    )
