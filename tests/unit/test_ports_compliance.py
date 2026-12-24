from __future__ import annotations

import ast
import inspect
import os
import subprocess
import sys
from collections.abc import Callable, Iterator, Mapping, Sequence
from datetime import datetime
from pathlib import Path
from uuid import UUID

import faramir.domain as d
import faramir.ports as p
from faramir.domain.cancellation import CancellationToken


class FakeRobotsPolicy:
    def is_allowed(self, url: str, user_agent: str) -> bool:
        return True
    def crawl_delay(self, url: str, user_agent: str) -> float | None:
        return None
    def sitemaps(self, url: str) -> tuple[str, ...]:
        return ()
    def content_signals(self, url: str) -> Mapping[str, str]:
        return {}

class FakeRateLimiter:
    def acquire(self, key: str, min_interval_seconds: float = 0.0) -> None:
        return None

class FakeHttpCache:
    def get(self, url: str) -> d.HttpCacheEntry | None:
        return None
    def put(self, entry: d.HttpCacheEntry) -> None:
        return None

class FakeFetcher:
    def fetch(self, url: str, *, headers: Mapping[str, str] | None = None) -> d.RawDocument:
        raise NotImplementedError

class FakeBrowserRenderer:
    def render(
        self,
        url: str,
        *,
        user_agent: str,
        headers: Mapping[str, str] | None = None,
        cancel_token: CancellationToken | None = None,
        is_url_allowed: Callable[[str], bool] | None = None,
        load_more: d.LoadMoreSpec | None = None,
        capture_json_responses: bool = False,
    ) -> d.RawDocument:
        raise NotImplementedError

class FakeParser:
    def parse(
        self, doc: d.RawDocument, source: d.SourceConfig, selector_config: d.SelectorConfig
    ) -> Sequence[d.RawMention]:
        return ()

class FakeConnector:
    @property
    def connector_type(self) -> d.ConnectorType:
        return d.ConnectorType.STATIC_HTML
    @property
    def tier(self) -> d.ConnectorTier:
        return d.ConnectorTier.STATIC_HTML
    @property
    def parser(self) -> p.Parser:
        return FakeParser()
    def collect(
        self, source: d.SourceConfig, selector_config: d.SelectorConfig,
        checkpoint: d.SourceCheckpoint | None = None,
    ) -> Iterator[d.RawDocument]:
        return iter(())

class FakeNormalizer:
    def normalize(
        self, raw_mentions: Sequence[d.RawMention], source: d.SourceConfig
    ) -> d.NormalizeResult:
        return d.NormalizeResult(mentions=(), dropped_count=0, dropped_reasons={})

class FakeDeduplicator:
    def deduplicate(
        self, mentions: Sequence[d.Mention], existing_urls: Mapping[str, tuple[str, str]],
        recent_simhashes: Sequence[d.SimHashCandidate],
    ) -> d.DedupeResult:
        return d.DedupeResult(
            unique_mentions=(), exact_duplicates_dropped=0, near_duplicates_clustered=0
        )

class FakeTagger:
    def tag(self, mention: d.Mention, source: d.SourceConfig) -> d.Mention:
        return mention

class FakeExporter:
    def export(self, mentions: Sequence[d.Mention], destination: str) -> int:
        return len(mentions)

class FakeMentionRepository:
    def upsert_batch(self, mentions: Sequence[d.Mention], run_id: UUID) -> int:
        return len(mentions)
    def find_existing_urls(self, urls: Sequence[str]) -> Mapping[str, tuple[str, str]]:
        return {}
    def find_recent_simhashes(self, since: datetime) -> Sequence[d.SimHashCandidate]:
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
    ) -> Sequence[d.Mention]:
        return ()
    def list_extra_field_keys(
        self, *, source_ids: Sequence[str] | None = None
    ) -> tuple[str, ...]:
        return ()
    def get_by_key(self, source_id: str, external_id: str) -> d.Mention | None:
        return None
    def find_by_keys(
        self, source_id: str, external_ids: Sequence[str]
    ) -> Mapping[str, d.Mention]:
        return {}
    def count_by_source(self, source_id: str | None = None) -> Mapping[str, int]:
        return {}

class FakeRunRepository:
    def create_run(self, run: d.ScrapeRun) -> d.ScrapeRun:
        return run
    def finish_run(self, run: d.ScrapeRun) -> None:
        return None
    def get_volume_baseline(self, source_id: str, window_days: int) -> d.VolumeBaseline:
        return d.VolumeBaseline(source_id=source_id, window_days=window_days)
    def get_latest_runs_by_source(self, source_id: str | None = None) -> Mapping[str, d.ScrapeRun]:
        return {}

class FakeCheckpointRepository:
    def get(self, source_id: str) -> d.SourceCheckpoint | None:
        return None
    def save(self, checkpoint: d.SourceCheckpoint) -> None:
        return None

class FakeSelectorRepository:
    def get_active(self, source_id: str) -> d.SelectorVersionRecord | None:
        return None
    def list_history(self, source_id: str, limit: int = 10) -> Sequence[d.SelectorVersionRecord]:
        return ()
    def seed_from_yaml(
        self, record: d.SelectorVersionRecord, *, force_activate: bool = False
    ) -> d.SelectorVersionRecord:
        return record
    def save_version(
        self, record: d.SelectorVersionRecord, *, activate: bool = False
    ) -> d.SelectorVersionRecord:
        return record

class FakeQuarantineRepository:
    def save_batch(self, batch: d.QuarantinedBatch) -> None:
        return None
    def list_pending(self, source_id: str | None = None) -> Sequence[d.QuarantinedBatch]:
        return ()
    def list_by_status(
        self,
        status: d.QuarantineStatus,
        source_id: str | None = None,
        limit: int = 100,
    ) -> Sequence[d.QuarantinedBatch]:
        return ()
    def mark_resolved(self, batch_id: UUID, status: d.QuarantineStatus) -> None:
        return None
    def count_pending_by_source(self, source_id: str | None = None) -> Mapping[str, int]:
        return {}

class FakeChangeEventRepository:
    def record_batch(self, events: Sequence[d.ChangeEvent]) -> int:
        return len(events)
    def list_changes(
        self,
        *,
        source_id: str | None = None,
        event_type: d.ChangeEventType | None = None,
        field_name: str | None = None,
        run_id: UUID | None = None,
        since: datetime | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> Sequence[d.ChangeEvent]:
        return ()
    def count_changes(
        self,
        *,
        source_id: str | None = None,
        event_type: d.ChangeEventType | None = None,
        since: datetime | None = None,
    ) -> int:
        return 0
    def record_presence_and_find_removals(
        self,
        *,
        source_id: str,
        seen_items: Sequence[tuple[str, str, str | None]],
        miss_threshold: int,
        observed_at: datetime,
    ) -> d.PresenceUpdateResult:
        return d.PresenceUpdateResult()

class FakeContractValidator:
    def validate(
        self, raw_mentions: Sequence[d.RawMention], contract: d.DataContract,
        baseline: d.VolumeBaseline, *, all_not_modified: bool = False,
        extraction_schema: d.ExtractionSchema | None = None,
    ) -> d.ContractReport:
        return d.ContractReport(passed=True)

class FakeAlertSink:
    def send(self, alert: d.HealthAlert) -> None:
        return None

class FakeSelectorRepairer:
    def propose_repair(
        self,
        report: d.FailureReport,
        current_spec: d.SelectorConfig,
        *,
        extraction_schema: d.ExtractionSchema | None = None,
        site_playbook: str | None = None,
    ) -> d.RepairProposal | None:
        return None


class FakeStructuralSelectorSynthesizer:
    def synthesize(
        self,
        *,
        batch: d.QuarantinedBatch,
        source: d.SourceConfig,
        current_spec: d.SelectorConfig,
        anchor_titles: Sequence[str] = (),
        anchor_urls: Sequence[str] = (),
    ) -> tuple[d.StructuralCandidate, ...]:
        return ()


class FakeSiteMemoryStore:
    def load(self, domain: str) -> d.SitePlaybook | None:
        return None

    def record_facts(
        self,
        domain: str,
        *,
        requires_js: bool | None = None,
        verified_preset: str | None = None,
        verified_item_selector: str | None = None,
        verified_detail_link_selector: str | None = None,
        verified_pagination_mode: str | None = None,
        verified_extra_fields: Sequence[str] | None = None,
        last_verified_at: datetime | None = None,
        last_status: str | None = None,
    ) -> d.SitePlaybook | None:
        return None

    def record_drift(
        self,
        domain: str,
        *,
        failed_item_selector: str | None = None,
        failed_detail_link_selector: str | None = None,
        pagination_mode: str | None = None,
        preset: str | None = None,
        failure_reason: str | None = None,
        observed_at: datetime | None = None,
        requires_js: bool | None = None,
        last_status: str = "quarantined",
    ) -> d.SitePlaybook | None:
        return None

    def list_domains(self) -> tuple[str, ...]:
        return ()


def _assert_typed_fakes(
    r: p.RobotsPolicy, rl: p.RateLimiter, hc: p.HttpCache, f: p.Fetcher,
    br: p.BrowserRenderer, pa: p.Parser,
    co: p.Connector, n: p.Normalizer, de: p.Deduplicator, t: p.Tagger, ex: p.Exporter,
    mr: p.MentionRepository, rr: p.RunRepository, cr: p.CheckpointRepository,
    sr: p.SelectorRepository, qr: p.QuarantineRepository, cer: p.ChangeEventRepository,
    cv: p.ContractValidator,
    al: p.AlertSink, rep: p.SelectorRepairer, syn: p.StructuralSelectorSynthesizer,
    mem: p.SiteMemoryStore,
) -> tuple[tuple[type[object], object], ...]:
    return (
        (p.RobotsPolicy, r), (p.RateLimiter, rl), (p.HttpCache, hc), (p.Fetcher, f),
        (p.BrowserRenderer, br),
        (p.Parser, pa), (p.Connector, co), (p.Normalizer, n), (p.Deduplicator, de),
        (p.Tagger, t), (p.Exporter, ex), (p.MentionRepository, mr), (p.RunRepository, rr),
        (p.CheckpointRepository, cr), (p.SelectorRepository, sr),
        (p.QuarantineRepository, qr), (p.ChangeEventRepository, cer),
        (p.ContractValidator, cv),
        (p.AlertSink, al), (p.SelectorRepairer, rep),
        (p.StructuralSelectorSynthesizer, syn), (p.SiteMemoryStore, mem),
    )

def test_all_22_protocols_are_synchronous_and_runtime_checkable() -> None:
    pairs = _assert_typed_fakes(
        FakeRobotsPolicy(), FakeRateLimiter(), FakeHttpCache(), FakeFetcher(),
        FakeBrowserRenderer(), FakeParser(),
        FakeConnector(), FakeNormalizer(), FakeDeduplicator(), FakeTagger(), FakeExporter(),
        FakeMentionRepository(), FakeRunRepository(), FakeCheckpointRepository(),
        FakeSelectorRepository(), FakeQuarantineRepository(), FakeChangeEventRepository(),
        FakeContractValidator(),
        FakeAlertSink(), FakeSelectorRepairer(), FakeStructuralSelectorSynthesizer(),
        FakeSiteMemoryStore(),
    )
    assert len(pairs) == 22
    for protocol_cls, fake_instance in pairs:
        assert isinstance(fake_instance, protocol_cls)
        for name, member in inspect.getmembers(protocol_cls):
            if not name.startswith("_"):
                assert not inspect.iscoroutinefunction(member), f"{protocol_cls.__name__}.{name}"

def test_domain_and_ports_import_no_infrastructure_packages() -> None:
    infra = {
        "httpx", "psycopg", "psycopg_pool", "parsel", "yaml", "protego", "feedparser", "playwright"
    }
    forbidden = infra | {"typer", "apscheduler"}
    src_root = Path(__file__).resolve().parents[2] / "src" / "faramir"
    for subdir in ("domain", "ports"):
        disallowed = forbidden | ({"pydantic"} if subdir == "ports" else set())
        for py_file in (src_root / subdir).glob("*.py"):
            tree = ast.parse(py_file.read_text(encoding="utf-8"))
            for node in ast.walk(tree):
                if isinstance(node, ast.Import):
                    roots = {alias.name.split(".")[0] for alias in node.names}
                    assert roots.isdisjoint(disallowed), f"{py_file.name}: {roots & disallowed}"
                elif isinstance(node, ast.ImportFrom) and node.module:
                    root = node.module.split(".")[0]
                    assert root not in disallowed, f"{py_file.name}: {root}"
    # Core packages must never import playwright or faramir.infrastructure
    for subdir in ("domain", "ports", "pipeline", "healing", "connectors"):
        for py_file in (src_root / subdir).rglob("*.py"):
            tree = ast.parse(py_file.read_text(encoding="utf-8"))
            for node in ast.walk(tree):
                if isinstance(node, ast.Import):
                    for alias in node.names:
                        assert alias.name.split(".")[0] != "playwright", f"{py_file}: {alias.name}"
                        assert not alias.name.startswith("faramir.infrastructure"), (
                            f"{py_file}: {alias.name}"
                        )
                elif isinstance(node, ast.ImportFrom) and node.module:
                    assert node.module.split(".")[0] != "playwright", f"{py_file}: {node.module}"
                    assert not node.module.startswith("faramir.infrastructure"), (
                        f"{py_file}: {node.module}"
                    )
    script = (
        "import sys, faramir.domain, faramir.ports; "
        f"bad = {sorted(forbidden)!r}; "
        "loaded = [m for m in bad if m in sys.modules]; "
        "assert not loaded, f'Forbidden modules loaded: {loaded}'"
    )
    subprocess.run(
        [sys.executable, "-c", script],
        check=True,
        env={**os.environ, "PYTHONPATH": str(src_root.parent)},
    )
    json_api_script = (
        "import sys, faramir.connectors.json_api; "
        "bad = [m for m in sys.modules if m == 'playwright' or m.startswith('playwright.') "
        "or m.startswith('faramir.infrastructure')]; "
        "assert not bad, f'Forbidden modules loaded by connectors.json_api: {bad}'"
    )
    subprocess.run(
        [sys.executable, "-c", json_api_script],
        check=True,
        env={**os.environ, "PYTHONPATH": str(src_root.parent)},
    )
