from __future__ import annotations

import ast
import json
import os
import subprocess
import sys
from collections.abc import Iterator, Mapping, Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import httpx
import pytest
import yaml

from faramir.connectors.discovery import SourceDiscoveryService
from faramir.connectors.registry import build_default_registry
from faramir.connectors.static_html.parser import StaticHtmlParser
from faramir.domain import healing as domain_healing
from faramir.domain import memory as domain_memory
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
    QuarantineStatus,
    RunStatus,
    SelectorOrigin,
)
from faramir.domain.healing import FailureReport, QuarantinedBatch, RepairProposal
from faramir.domain.memory import (
    SitePlaybook,
    format_playbook_for_llm,
    normalize_domain_key,
)
from faramir.domain.models import (
    Mention,
    RawDocument,
    ScrapeRun,
    SimHashCandidate,
    SourceCheckpoint,
    SourceConfig,
)
from faramir.domain.schemas import ExtractionPreset, ExtractionSchema
from faramir.domain.selectors import SelectorConfig, SelectorVersionRecord
from faramir.harness.fixture_runner import GoldenFixtureRunner
from faramir.harness.validator import DataContractValidator
from faramir.healing.loop import SelfHealingEngine
from faramir.healing.memory import FixtureCaseSpec, SelectorMemoryReplayer
from faramir.infrastructure.config import (
    load_data_contract,
    load_selector_config,
    parse_selector_yaml,
)
from faramir.infrastructure.llm import OpenAICompatibleRepairer
from faramir.infrastructure.memory_store import FileSiteMemoryStore
from faramir.pipeline.deduplicator import TwoStageDeduplicator
from faramir.pipeline.normalizer import MentionNormalizer
from faramir.pipeline.orchestrator import PipelineOrchestrator
from faramir.pipeline.tagger import RuleBasedTagger
from faramir.ports.memory import SiteMemoryStore

NOW = datetime(2026, 12, 15, 10, 0, tzinfo=UTC)

_JS_SHELL_HTML = (
    "<!doctype html><html><head><title>App</title></head><body>"
    '<div id="__next"></div>'
    '<script src="/_next/static/chunks/webpack.js"></script>'
    '<script src="/_next/static/chunks/framework.js"></script>'
    '<script src="/_next/static/chunks/main.js"></script>'
    "<noscript>You need to enable JavaScript to run this app.</noscript>"
    "</body></html>"
)

_GOOD_HTML = """<!doctype html>
<html><body>
  <article class="card-v2" data-id="post-1">
    <a class="link-v2" href="/posts/1">SECRET_PAGE_TITLE_DO_NOT_SAVE</a>
    <p class="body-v2">SECRET_RAW_HTML_BODY_DO_NOT_SAVE</p>
    <span class="price">$42.00</span>
  </article>
</body></html>
"""


def _selector_yaml(item_selector: str = "css:article.card-v2", version: str = "1.0.0") -> str:
    payload: dict[str, Any] = {
        "version": version,
        "connector_type": "static_html",
        "engine": "parsel_html",
        "tier": 2,
        "item_selector": item_selector,
        "fields": {
            "external_id": {"expr": ["xpath:@data-id"], "required": True},
            "canonical_url": {
                "expr": ["css:a.link-v2::attr(href)"],
                "transform": "resolve_relative_url",
                "required": True,
            },
            "title": {"expr": ["css:a.link-v2::text"]},
            "body": {"expr": ["css:p.body-v2::text"], "required": True},
        },
        "extra_fields": {
            "price": "css:span.price::text",
            "sku": "xpath:@data-id",
        },
        "pagination": {"mode": "none", "max_pages": 1},
    }
    return yaml.safe_dump(payload, sort_keys=False)


# --- 1. normalize_domain_key ---


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("https://Vercel.com:443/changelog?ref=top", "vercel.com"),
        ("http://DOCS.Example.org:8080/api", "docs.example.org"),
        ("Vercel.com.", "vercel.com"),
        ("münchen.de", "xn--mnchen-3ya.de"),
        ("https://münchen.de/news", "xn--mnchen-3ya.de"),
        ("sub.domain-1.co.uk", "sub.domain-1.co.uk"),
    ],
)
def test_normalize_domain_key_valid(raw: str, expected: str) -> None:
    assert normalize_domain_key(raw) == expected


@pytest.mark.parametrize(
    "bad",
    [
        "",
        "   ",
        "..",
        "../etc/passwd",
        "foo/bar",
        r"foo\bar",
        "a..b.com",
        "[::1]",
        "https://[::1]/path",
        "CON",
        "con.example.com",
        "NUL",
        "AUX",
        "PRN.org",
        "COM1",
        "lpt9.local",
        "bad\x00.com",
        "has space.com",
        "https://example.com:notaport/x",
    ],
)
def test_normalize_domain_key_rejects_unsafe_and_reserved(bad: str) -> None:
    assert normalize_domain_key(bad) is None


# --- 2. format_playbook_for_llm & truncate_utf8 reuse ---


def test_format_playbook_for_llm_enforces_byte_budget_and_reuses_truncate_utf8() -> None:
    assert domain_memory.__dict__["truncate_utf8"] is domain_healing.truncate_utf8

    huge_unicode_notes = ("日本語のメモ 🚀 価格セレクタは .price-box を使用。\n" * 120).strip()
    pb = SitePlaybook(
        domain="shop.example.com",
        requires_js=False,
        verified_preset="product",
        verified_item_selector="css:article.product-card",
        verified_extra_fields=("availability", "price"),
        last_verified_at=NOW,
        last_status="succeeded",
        operator_notes=huge_unicode_notes,
    )
    rendered = format_playbook_for_llm(pb, max_bytes=1536)
    encoded = rendered.encode("utf-8")
    assert len(encoded) <= 1536
    assert rendered.endswith("\n...[truncated]")
    # Structured facts always survive intact at the top
    assert "domain: shop.example.com" in rendered
    assert "requires_js: false" in rendered
    assert "verified_preset: product" in rendered
    assert "verified_item_selector: css:article.product-card" in rendered
    assert "verified_extra_fields: availability, price" in rendered
    assert "last_status: succeeded" in rendered


# --- 3. FileSiteMemoryStore ---


def test_file_memory_store_preserves_body_rules_custom_frontmatter_bom_and_crlf(
    tmp_path: Path,
) -> None:
    store = FileSiteMemoryStore(tmp_path / "memory")
    assert isinstance(store, SiteMemoryStore)
    mem_dir = tmp_path / "memory"
    mem_dir.mkdir(parents=True, exist_ok=True)

    # File with UTF-8 BOM, CRLF endings, custom Obsidian properties, and `---` inside body
    original_body = (
        "\r\n## Operator Notes\r\n"
        "Prefer `article.release`.\r\n"
        "---\r\n"
        "Horizontal rule above must stay verbatim!\r\n"
    )
    raw_content = (
        "\ufeff---\r\n"
        "domain: vercel.com\r\n"
        "tags:\r\n"
        "  - changelog\r\n"
        "  - priority\r\n"
        "aliases:\r\n"
        "  - Vercel Changelog\r\n"
        "---\r\n"
        f"{original_body}"
    )
    target = mem_dir / "vercel.com.md"
    target.write_bytes(raw_content.encode("utf-8"))

    loaded = store.load("https://Vercel.com:443/changelog")
    assert loaded is not None
    assert loaded.domain == "vercel.com"
    assert loaded.operator_notes == original_body

    updated = store.record_facts(
        "vercel.com",
        requires_js=False,
        verified_preset="article",
        verified_item_selector="css:article.release",
        verified_extra_fields=("category",),
        last_verified_at=NOW,
        last_status="succeeded",
    )
    assert updated is not None
    assert updated.verified_preset == "article"
    assert updated.operator_notes == original_body

    # Re-read raw file: custom frontmatter keys & exact body survived verbatim
    rewritten = target.read_bytes().decode("utf-8")
    assert "tags:\n- changelog\n- priority" in rewritten or "changelog" in rewritten
    assert "aliases:" in rewritten
    assert original_body in rewritten

    reloaded = store.load("vercel.com")
    assert reloaded is not None
    assert reloaded.verified_item_selector == "css:article.release"
    assert reloaded.verified_extra_fields == ("category",)
    assert reloaded.operator_notes == original_body


def test_file_memory_store_handles_no_frontmatter_and_refuses_corrupt_files(
    tmp_path: Path,
) -> None:
    mem_dir = tmp_path / "memory"
    mem_dir.mkdir(parents=True, exist_ok=True)
    store = FileSiteMemoryStore(mem_dir)

    # 1. File with NO opening --- treats entire content as operator_notes
    plain_path = mem_dir / "plain.example.com.md"
    plain_text = "# Hand-written playbook\nAlways check pagination.\n---\nFooter note.\n"
    plain_path.write_bytes(plain_text.encode("utf-8"))

    pb = store.load("plain.example.com")
    assert pb is not None
    assert pb.domain == "plain.example.com"
    assert pb.operator_notes == plain_text

    updated = store.record_facts("plain.example.com", requires_js=True, last_status="js_shell")
    assert updated is not None
    assert updated.requires_js is True
    assert updated.operator_notes == plain_text
    assert store.load("plain.example.com") == updated

    # 2. Missing closing --- -> load returns None, record_facts refuses to overwrite
    unclosed_path = mem_dir / "unclosed.example.com.md"
    unclosed_bytes = (
        b"---\ndomain: unclosed.example.com\nrequires_js: true\n# forgot closing fence\n"
    )
    unclosed_path.write_bytes(unclosed_bytes)

    assert store.load("unclosed.example.com") is None
    assert store.record_facts("unclosed.example.com", last_status="succeeded") is None
    assert unclosed_path.read_bytes() == unclosed_bytes

    # 3. Corrupt YAML frontmatter -> load returns None, record_facts refuses to overwrite
    corrupt_path = mem_dir / "corrupt.example.com.md"
    corrupt_bytes = b"---\n: [invalid: yaml: {{\n---\nHuman notes\n"
    corrupt_path.write_bytes(corrupt_bytes)

    assert store.load("corrupt.example.com") is None
    assert store.record_facts("corrupt.example.com", last_status="succeeded") is None
    assert corrupt_path.read_bytes() == corrupt_bytes

    # 4. Non-dict YAML frontmatter (e.g., list) -> refused
    list_path = mem_dir / "list.example.com.md"
    list_bytes = b"---\n- item1\n- item2\n---\nNotes\n"
    list_path.write_bytes(list_bytes)
    assert store.load("list.example.com") is None
    assert store.record_facts("list.example.com", last_status="succeeded") is None
    assert list_path.read_bytes() == list_bytes

    # list_domains ignores invalid/non-domain filenames
    (mem_dir / "NOT A DOMAIN.md").write_text("ignored", encoding="utf-8")
    domains = store.list_domains()
    assert "plain.example.com" in domains
    assert "NOT A DOMAIN" not in domains


# --- 4. OpenAICompatibleRepairer <site_playbook> framing ---


def test_openai_repairer_injects_site_playbook_separate_from_untrusted_dom() -> None:
    captured_payloads: list[dict[str, Any]] = []
    valid_yaml = _selector_yaml()

    def handler(request: httpx.Request) -> httpx.Response:
        captured_payloads.append(json.loads(request.content.decode("utf-8")))
        return httpx.Response(
            200,
            json={
                "choices": [
                    {
                        "finish_reason": "stop",
                        "message": {
                            "role": "assistant",
                            "content": json.dumps(
                                {"proposed_yaml": valid_yaml, "rationale": "Used playbook hint"}
                            ),
                        },
                    }
                ]
            },
        )

    client = httpx.Client(transport=httpx.MockTransport(handler))
    repairer = OpenAICompatibleRepairer(
        base_url="https://api.example.com/v1",
        model="gpt-4o-mini",
        client=client,
    )
    spec = parse_selector_yaml(_selector_yaml(item_selector="css:article.old"))
    playbook_text = (
        "domain: example.com\nrequires_js: false\n\nOperator Notes:\nUse article.card-v2"
    )

    report = FailureReport(
        source_id="shop-board",
        run_id=uuid4(),
        selector_version="1.0.0+12345678",
        attempt_number=1,
        violations=(ContractViolation(rule_name="zero_items", message="0 items"),),
        source_url="https://example.com/board",
        content_type="text/html",
        dom_snippet=_GOOD_HTML,
    )
    assert repairer.propose_repair(report, spec, site_playbook=playbook_text) is not None

    doc = RawDocument(
        url="https://example.com/board",
        status_code=200,
        content_type="text/html",
        body=_GOOD_HTML,
        fetched_at=NOW,
    )
    assert repairer.draft_static_html_selectors(doc, spec, site_playbook=playbook_text) is not None

    assert len(captured_payloads) == 2
    for payload in captured_payloads:
        sys_msg = payload["messages"][0]["content"]
        user_msg = payload["messages"][1]["content"]
        assert "<site_playbook>" in sys_msg
        assert "structural hints" in sys_msg.lower()
        assert "<site_playbook>\n" in user_msg
        assert "</site_playbook>" in user_msg
        assert "<untrusted_dom_snippet>\n" in user_msg
        pb_end = user_msg.index("</site_playbook>")
        dom_start = user_msg.index("<untrusted_dom_snippet>")
        assert pb_end < dom_start
        assert "Use article.card-v2" in user_msg[:pb_end]


# --- 5. Orchestrator, Discovery, and Healing Loop Memory Hooks ---


class _ExplodingMemoryStore:
    def load(self, domain: str) -> SitePlaybook | None:
        raise OSError("disk read failure")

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
    ) -> SitePlaybook | None:
        raise OSError("disk write failure")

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
    ) -> SitePlaybook | None:
        raise OSError("disk drift write failure")

    def list_domains(self) -> tuple[str, ...]:
        return ()


class _StubRunRepo:
    def create_run(self, run: ScrapeRun) -> ScrapeRun:
        return run

    def finish_run(self, run: ScrapeRun) -> None:
        return None

    def get_volume_baseline(self, source_id: str, window_days: int) -> VolumeBaseline:
        return VolumeBaseline(source_id=source_id, window_days=window_days)

    def get_latest_runs_by_source(self, source_id: str | None = None) -> Mapping[str, ScrapeRun]:
        return {}


class _StubMentionRepo:
    def upsert_batch(self, mentions: Sequence[Mention], run_id: UUID) -> int:
        return len(mentions)

    def find_existing_urls(self, urls: Sequence[str]) -> Mapping[str, tuple[str, str]]:
        return {}

    def find_recent_simhashes(self, since: datetime) -> Sequence[SimHashCandidate]:
        return ()

    def list_mentions(self, **kwargs: Any) -> Sequence[Mention]:
        return ()

    def list_extra_field_keys(
        self, *, source_ids: Sequence[str] | None = None
    ) -> tuple[str, ...]:
        return ()

    def get_by_key(self, source_id: str, external_id: str) -> Mention | None:
        return None

    def find_by_keys(
        self, source_id: str, external_ids: Sequence[str]
    ) -> Mapping[str, Mention]:
        return {}

    def count_by_source(self, source_id: str | None = None) -> Mapping[str, int]:
        return {}


class _StubCheckpointRepo:
    def get(self, source_id: str) -> SourceCheckpoint | None:
        return None

    def save(self, checkpoint: SourceCheckpoint) -> None:
        return None


class _StubQuarantineRepo:
    def __init__(self) -> None:
        self.batches: list[QuarantinedBatch] = []

    def save_batch(self, batch: QuarantinedBatch) -> None:
        self.batches.append(batch)

    def list_pending(self, source_id: str | None = None) -> Sequence[QuarantinedBatch]:
        return self.batches

    def list_by_status(
        self, status: QuarantineStatus, source_id: str | None = None, limit: int = 100
    ) -> Sequence[QuarantinedBatch]:
        return ()

    def mark_resolved(self, batch_id: UUID, status: QuarantineStatus) -> None:
        return None

    def count_pending_by_source(self, source_id: str | None = None) -> Mapping[str, int]:
        return {}


class _StubAlertSink:
    def send(self, alert: Any) -> None:
        return None


class _StubConnector:
    def __init__(self, doc: RawDocument) -> None:
        self._doc = doc
        self._parser = StaticHtmlParser()

    @property
    def connector_type(self) -> ConnectorType:
        return ConnectorType.STATIC_HTML

    @property
    def tier(self) -> ConnectorTier:
        return ConnectorTier.STATIC_HTML

    @property
    def parser(self) -> StaticHtmlParser:
        return self._parser

    def collect(
        self,
        source: SourceConfig,
        selector_config: SelectorConfig,
        checkpoint: SourceCheckpoint | None = None,
    ) -> Iterator[RawDocument]:
        yield self._doc


def _contract(source_id: str = "shop-a") -> DataContract:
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
        volume_rule=VolumeRule(),
    )


def test_orchestrator_records_deterministic_facts_js_shell_and_survives_store_errors(
    tmp_path: Path,
) -> None:
    store = FileSiteMemoryStore(tmp_path / "memory")
    mention_repo = _StubMentionRepo()
    orchestrator = PipelineOrchestrator(
        run_repo=_StubRunRepo(),
        mention_repo=mention_repo,
        checkpoint_repo=_StubCheckpointRepo(),
        quarantine_repo=_StubQuarantineRepo(),
        contract_validator=DataContractValidator(clock=lambda: NOW),
        normalizer=MentionNormalizer(),
        deduplicator=TwoStageDeduplicator(mention_repo),
        tagger=RuleBasedTagger(()),
        alert_sink=_StubAlertSink(),
        clock=lambda: NOW,
        memory_store=store,
    )
    source = SourceConfig(
        source_id="shop-a",
        connector_type=ConnectorType.STATIC_HTML,
        base_url="https://shop.example.com/catalog",
        preset=ExtractionPreset.PRODUCT,
    )
    spec = parse_selector_yaml(_selector_yaml())
    doc = RawDocument(
        url="https://shop.example.com/catalog",
        status_code=200,
        content_type="text/html",
        body=_GOOD_HTML,
        fetched_at=NOW,
    )

    run = orchestrator.run_source(
        source=source,
        connector=_StubConnector(doc),
        selector_config=spec,
        selector_version="1.0.0+deadbeef",
        contract=_contract(),
    )
    assert run.status == RunStatus.SUCCEEDED

    pb = store.load("shop.example.com")
    assert pb is not None
    assert pb.requires_js is False
    assert pb.verified_preset == "product"
    assert pb.verified_item_selector == "css:article.card-v2"
    assert pb.verified_extra_fields == ("price", "sku")
    assert pb.last_status == "succeeded"
    assert pb.last_verified_at == NOW

    raw_file = (tmp_path / "memory" / "shop.example.com.md").read_text(encoding="utf-8")
    assert "SECRET_PAGE_TITLE_DO_NOT_SAVE" not in raw_file
    assert "SECRET_RAW_HTML_BODY_DO_NOT_SAVE" not in raw_file

    # JS shell quarantine records requires_js=True, last_status="js_shell"
    spa_source = SourceConfig(
        source_id="spa-site",
        connector_type=ConnectorType.STATIC_HTML,
        base_url="https://spa.example.com/app",
    )
    spa_doc = RawDocument(
        url="https://spa.example.com/app",
        status_code=200,
        content_type="text/html",
        body=_JS_SHELL_HTML,
        fetched_at=NOW,
    )
    q_run = orchestrator.run_source(
        source=spa_source,
        connector=_StubConnector(spa_doc),
        selector_config=spec,
        selector_version="1.0.0+deadbeef",
        contract=_contract("spa-site"),
    )
    assert q_run.status == RunStatus.QUARANTINED
    spa_pb = store.load("spa.example.com")
    assert spa_pb is not None
    assert spa_pb.requires_js is True
    assert spa_pb.last_status == "js_shell"

    # Exploding memory store never breaks a healthy scrape
    resilient = PipelineOrchestrator(
        run_repo=_StubRunRepo(),
        mention_repo=mention_repo,
        checkpoint_repo=_StubCheckpointRepo(),
        quarantine_repo=_StubQuarantineRepo(),
        contract_validator=DataContractValidator(clock=lambda: NOW),
        normalizer=MentionNormalizer(),
        deduplicator=TwoStageDeduplicator(mention_repo),
        tagger=RuleBasedTagger(()),
        alert_sink=_StubAlertSink(),
        clock=lambda: NOW,
        memory_store=_ExplodingMemoryStore(),
    )
    ok_run = resilient.run_source(
        source=source,
        connector=_StubConnector(doc),
        selector_config=spec,
        selector_version="1.0.0+deadbeef",
        contract=_contract(),
    )
    assert ok_run.status == RunStatus.SUCCEEDED


def test_discovery_records_js_shell_passes_playbook_and_survives_errors(tmp_path: Path) -> None:
    store = FileSiteMemoryStore(tmp_path / "memory")
    store.record_facts(
        "shop.example.com",
        requires_js=False,
        verified_item_selector="css:article.card-v2",
        last_status="succeeded",
    )

    class _MapFetcher:
        def __init__(self, docs: dict[str, RawDocument]) -> None:
            self._docs = docs

        def fetch(self, url: str, *, headers: Mapping[str, str] | None = None) -> RawDocument:
            if url not in self._docs:
                from faramir.domain.exceptions import FetchError

                raise FetchError(url, "404", status_code=404)
            return self._docs[url]

    registry = build_default_registry()

    def _default_loader(ct: ConnectorType, sid: str) -> tuple[SelectorConfig, DataContract]:
        spec, _ = load_selector_config(registry.get_default_selector_path(ct))
        contract = load_data_contract(registry.get_default_contract_path(ct), source_id=sid)
        return spec, contract

    seen_playbooks: list[str | None] = []
    good_yaml = _selector_yaml()

    def _drafter(
        doc: RawDocument,
        template_spec: SelectorConfig,
        extraction_schema: ExtractionSchema | None = None,
        site_playbook: str | None = None,
    ) -> tuple[SelectorConfig, str] | None:
        seen_playbooks.append(site_playbook)
        return parse_selector_yaml(good_yaml), good_yaml

    fetcher = _MapFetcher(
        {
            "https://shop.example.com/list": RawDocument(
                url="https://shop.example.com/list",
                status_code=200,
                content_type="text/html",
                body=_GOOD_HTML,
                fetched_at=NOW,
            ),
            "https://spa.example.com/": RawDocument(
                url="https://spa.example.com/",
                status_code=200,
                content_type="text/html",
                body=_JS_SHELL_HTML,
                fetched_at=NOW,
            ),
        }
    )

    service = SourceDiscoveryService(
        fetcher=fetcher,
        registry=registry,
        validator=DataContractValidator(clock=lambda: NOW),
        default_spec_loader=_default_loader,
        selector_drafter=_drafter,
        memory_store=store,
    )
    preview = service.discover("https://shop.example.com/list", preset=ExtractionPreset.PRODUCT)
    assert preview.contract_passed is True
    assert seen_playbooks and seen_playbooks[0] is not None
    assert "verified_item_selector: css:article.card-v2" in seen_playbooks[0]

    # JS shell discovery records requires_js=True
    service.discover("https://spa.example.com/")
    spa_pb = store.load("spa.example.com")
    assert spa_pb is not None
    assert spa_pb.requires_js is True
    assert spa_pb.last_status == "js_shell"

    # Exploding memory store does not crash discovery
    resilient_service = SourceDiscoveryService(
        fetcher=fetcher,
        registry=registry,
        validator=DataContractValidator(clock=lambda: NOW),
        default_spec_loader=_default_loader,
        selector_drafter=_drafter,
        memory_store=_ExplodingMemoryStore(),
    )
    resilient_preview = resilient_service.discover("https://spa.example.com/")
    assert resilient_preview.connector_type == ConnectorType.STATIC_HTML


def test_healing_engine_reads_playbook_and_records_memory_and_llm_activations(
    tmp_path: Path,
) -> None:
    store = FileSiteMemoryStore(tmp_path / "memory")
    store.record_facts("example.com", requires_js=False, last_status="quarantined")
    (tmp_path / "memory" / "example.com.md").write_text(
        (tmp_path / "memory" / "example.com.md").read_text(encoding="utf-8")
        + "\n## Operator Notes\nItems moved to article.card-v2.\n",
        encoding="utf-8",
    )

    good_yaml = _selector_yaml(item_selector="css:article.card-v2", version="1.0.1")
    broken_yaml = _selector_yaml(item_selector="css:article.broken", version="1.0.0")
    broken_spec = parse_selector_yaml(broken_yaml)

    # Write golden fixture so LLM activation can succeed
    fx_input = tmp_path / "fx.html"
    fx_expected = tmp_path / "expected.json"
    fx_input.write_text(_GOOD_HTML, encoding="utf-8")
    fx_expected.write_text(
        json.dumps(
            {
                "source_url": "https://example.com/board",
                "content_type": "text/html",
                "min_expected_items": 1,
                "semantic_fields": ["external_id", "canonical_url", "body"],
                "expected_items": [
                    {
                        "external_id": "post-1",
                        "canonical_url": "https://example.com/posts/1",
                        "body": "SECRET_RAW_HTML_BODY_DO_NOT_SAVE",
                    }
                ],
            }
        ),
        encoding="utf-8",
    )
    fixtures = (FixtureCaseSpec(name="static", input_path=fx_input, expected_path=fx_expected),)

    class _FakeSelectorRepo:
        def __init__(self, history: Sequence[SelectorVersionRecord] = ()) -> None:
            self.history = list(history)

        def get_active(self, source_id: str) -> SelectorVersionRecord | None:
            return None

        def list_history(
            self, source_id: str, limit: int = 10
        ) -> Sequence[SelectorVersionRecord]:
            return tuple(self.history[:limit])

        def seed_from_yaml(
            self, record: SelectorVersionRecord, *, force_activate: bool = False
        ) -> SelectorVersionRecord:
            return record

        def save_version(
            self, record: SelectorVersionRecord, *, activate: bool = False
        ) -> SelectorVersionRecord:
            return record

    seen_playbooks: list[str | None] = []

    class _CapturingRepairer:
        def propose_repair(
            self,
            report: FailureReport,
            current_spec: SelectorConfig,
            *,
            extraction_schema: ExtractionSchema | None = None,
            site_playbook: str | None = None,
        ) -> RepairProposal | None:
            seen_playbooks.append(site_playbook)
            return RepairProposal(
                source_id=report.source_id,
                origin=SelectorOrigin.SELF_HEAL_LLM,
                proposed_spec=parse_selector_yaml(good_yaml),
                proposed_yaml=good_yaml,
                rationale="Used card-v2",
            )

    source = SourceConfig(
        source_id="shop-a",
        connector_type=ConnectorType.STATIC_HTML,
        base_url="https://example.com/board",
        preset=ExtractionPreset.PRODUCT,
    )
    batch = QuarantinedBatch(
        batch_id=uuid4(),
        run_id=uuid4(),
        source_id="shop-a",
        selector_version="1.0.0+deadbeef",
        status=QuarantineStatus.PENDING_REVIEW,
        item_count=0,
        violations=(ContractViolation(rule_name="min_items", message="0 items"),),
        source_url="https://example.com/board",
        content_type="text/html",
        raw_payload=_GOOD_HTML,
        dom_snippet=_GOOD_HTML,
        created_at=NOW,
    )

    validator = DataContractValidator(clock=lambda: NOW)
    fixture_runner = GoldenFixtureRunner(validator=validator, clock=lambda: NOW)

    # 1. LLM heal path: injects playbook and records healed_by_llm
    sel_repo_llm = _FakeSelectorRepo()
    engine_llm = SelfHealingEngine(
        selector_repo=sel_repo_llm,
        quarantine_repo=_StubQuarantineRepo(),
        memory_replayer=SelectorMemoryReplayer(
            selector_repo=sel_repo_llm,
            spec_loader=parse_selector_yaml,
            validator=validator,
            fixture_runner=fixture_runner,
        ),
        spec_loader=parse_selector_yaml,
        validator=validator,
        fixture_runner=fixture_runner,
        repairer=_CapturingRepairer(),
        clock=lambda: NOW,
        memory_store=store,
    )
    outcome_llm = engine_llm.heal_batch(
        batch=batch,
        parser=StaticHtmlParser(),
        source=source,
        current_spec=broken_spec,
        current_spec_yaml=broken_yaml,
        contract=_contract("shop-a"),
        fixture_cases=fixtures,
    )
    assert outcome_llm.status == "healed_by_llm"
    assert seen_playbooks and seen_playbooks[0] is not None
    assert "Items moved to article.card-v2." in seen_playbooks[0]

    pb_after_llm = store.load("example.com")
    assert pb_after_llm is not None
    assert pb_after_llm.last_status == "healed_by_llm"
    assert pb_after_llm.verified_item_selector == "css:article.card-v2"
    assert pb_after_llm.verified_extra_fields == ("price", "sku")
    assert "Items moved to article.card-v2." in pb_after_llm.operator_notes

    # 2. Memory replay heal path: records healed_from_memory and survives exploding store
    historical_rec = SelectorVersionRecord.from_spec(
        source_id="shop-a",
        spec=parse_selector_yaml(good_yaml),
        spec_yaml=good_yaml,
        created_by=SelectorOrigin.GIT_SEED,
        is_active=False,
        verified_at=NOW,
    )
    sel_repo_mem = _FakeSelectorRepo(history=[historical_rec])
    engine_mem = SelfHealingEngine(
        selector_repo=sel_repo_mem,
        quarantine_repo=_StubQuarantineRepo(),
        memory_replayer=SelectorMemoryReplayer(
            selector_repo=sel_repo_mem,
            spec_loader=parse_selector_yaml,
            validator=validator,
            fixture_runner=fixture_runner,
        ),
        spec_loader=parse_selector_yaml,
        validator=validator,
        fixture_runner=fixture_runner,
        repairer=None,
        clock=lambda: NOW,
        memory_store=store,
    )
    outcome_mem = engine_mem.heal_batch(
        batch=batch,
        parser=StaticHtmlParser(),
        source=source,
        current_spec=broken_spec,
        current_spec_yaml=broken_yaml,
        contract=_contract("shop-a"),
        fixture_cases=fixtures,
    )
    assert outcome_mem.status == "healed_from_memory"
    pb_after_mem = store.load("example.com")
    assert pb_after_mem is not None
    assert pb_after_mem.last_status == "healed_from_memory"

    # Exploding memory store does not abort healing
    engine_resilient = SelfHealingEngine(
        selector_repo=sel_repo_mem,
        quarantine_repo=_StubQuarantineRepo(),
        memory_replayer=SelectorMemoryReplayer(
            selector_repo=sel_repo_mem,
            spec_loader=parse_selector_yaml,
            validator=validator,
            fixture_runner=fixture_runner,
        ),
        spec_loader=parse_selector_yaml,
        validator=validator,
        fixture_runner=fixture_runner,
        repairer=None,
        clock=lambda: NOW,
        memory_store=_ExplodingMemoryStore(),
    )
    assert (
        engine_resilient.heal_batch(
            batch=batch,
            parser=StaticHtmlParser(),
            source=source,
            current_spec=broken_spec,
            current_spec_yaml=broken_yaml,
            contract=_contract("shop-a"),
            fixture_cases=fixtures,
        ).status
        == "healed_from_memory"
    )


# --- 6. DIP & Clean Layer Imports ---


def test_memory_dip_layers_have_zero_infrastructure_or_yaml_imports() -> None:
    src_root = Path(__file__).resolve().parents[2] / "src" / "faramir"
    targets: list[Path] = [
        src_root / "domain" / "memory.py",
        src_root / "ports" / "memory.py",
        src_root / "connectors" / "discovery.py",
        *(src_root / "pipeline").glob("*.py"),
        *(src_root / "healing").glob("*.py"),
    ]
    for py_file in targets:
        tree = ast.parse(py_file.read_text(encoding="utf-8"))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    assert alias.name.split(".")[0] != "yaml", f"{py_file.name} imports yaml"
                    assert not alias.name.startswith("faramir.infrastructure"), (
                        f"{py_file.name} imports {alias.name}"
                    )
            elif isinstance(node, ast.ImportFrom) and node.module:
                assert node.module.split(".")[0] != "yaml", f"{py_file.name} imports yaml"
                assert not node.module.startswith("faramir.infrastructure"), (
                    f"{py_file.name} imports {node.module}"
                )

    script = (
        "import sys, faramir.domain.memory, faramir.ports.memory, "
        "faramir.pipeline.orchestrator, faramir.healing.loop, faramir.connectors.discovery; "
        "loaded = [m for m in sys.modules if m == 'yaml' "
        "or m.startswith('faramir.infrastructure')]; "
        "assert not loaded, f'Forbidden modules loaded: {loaded}'"
    )
    subprocess.run(
        [sys.executable, "-c", script],
        check=True,
        env={**os.environ, "PYTHONPATH": str(src_root.parent)},
    )


# --- 7. Phase 4b: Self-Superseding Lessons, Sanitization & Byte Budgets ---


def test_memory_sanitization_preserves_css_xpath_angle_brackets_and_rejects_prose() -> None:
    from faramir.domain.memory import sanitize_memory_token, sanitize_reason_code

    assert (
        sanitize_memory_token("  css:div.product_main > h1::text\r\n")
        == "css:div.product_main > h1::text"
    )
    assert (
        sanitize_memory_token("xpath://article[position() > 1 and position() < 10]\x00\x07")
        == "xpath://article[position() > 1 and position() < 10]"
    )
    assert sanitize_memory_token("css:div.a\n\t  div.b") == "css:div.a div.b"
    assert sanitize_memory_token("   \r\n\x00  ") is None
    assert len(sanitize_memory_token("css:" + ("a" * 300), max_len=160) or "") == 160

    assert sanitize_reason_code("zero_items") == "zero_items"
    assert sanitize_reason_code("  Listing_No_Links ") == "listing_no_links"
    assert sanitize_reason_code("http:403") == "http:403"
    assert sanitize_reason_code("unexpected error: failed to parse DOM") is None
    assert sanitize_reason_code("   ") is None
    assert sanitize_reason_code("a" * 60) is None


def test_continuous_learning_lifecycle_superseding_rollback_and_strict_max_bytes(
    tmp_path: Path,
) -> None:
    from datetime import timedelta

    from faramir.domain.memory import MAX_SUPERSEDED_LESSONS, StrategyLesson

    t1 = NOW
    t2 = NOW + timedelta(hours=1)
    t3 = NOW + timedelta(hours=2)
    t4 = NOW + timedelta(hours=3)

    store = FileSiteMemoryStore(tmp_path / "memory")

    # 1. Verified run records active strategy with CSS > combinator, detail link, and pagination
    v1_item = "css:div.product_main > h1::text"
    v1_detail = "css:article.product_pod > h3 > a::attr(href)"
    pb1 = store.record_facts(
        "books.example.com",
        requires_js=True,
        verified_preset="product",
        verified_item_selector=v1_item,
        verified_detail_link_selector=v1_detail,
        verified_pagination_mode="next_link",
        verified_extra_fields=("price",),
        last_verified_at=t1,
        last_status="succeeded",
    )
    assert pb1 is not None
    assert pb1.requires_js is True
    assert pb1.verified_item_selector == v1_item
    assert pb1.verified_detail_link_selector == v1_detail
    assert pb1.verified_pagination_mode == "next_link"
    assert pb1.strategy_health == "healthy"
    assert pb1.consecutive_failures == 0
    assert pb1.superseded_lessons == ()

    # 2. Site drifts -> degraded, consecutive_failures=1, standardized reason code
    pb2 = store.record_drift(
        "books.example.com",
        failed_item_selector=v1_item,
        failed_detail_link_selector=v1_detail,
        pagination_mode="next_link",
        preset="product",
        failure_reason="zero_items",
        observed_at=t2,
        last_status="quarantined",
    )
    assert pb2 is not None
    assert pb2.requires_js is True
    assert pb2.strategy_health == "degraded"
    assert pb2.consecutive_failures == 1
    assert len(pb2.superseded_lessons) == 1
    assert pb2.superseded_lessons[0].status == "degraded"
    assert pb2.superseded_lessons[0].failure_reason == "zero_items"
    assert pb2.superseded_lessons[0].item_selector == v1_item

    # 3. format_playbook_for_llm surfaces avoid block & strictly obeys max_bytes under stress
    prompt_text = format_playbook_for_llm(pb2, max_bytes=1536)
    assert "Avoid recently failed/superseded selectors:" in prompt_text
    assert v1_item in prompt_text
    assert "reason=zero_items" in prompt_text
    assert len(prompt_text.encode("utf-8")) <= 1536

    stress_lessons = tuple(
        StrategyLesson(
            item_selector=f"css:div.item-{idx}-" + ("a" * 145),
            detail_link_selector=f"css:a.detail-{idx}-" + ("b" * 143),
            pagination_mode="next_link",
            status="superseded",
            failure_reason="zero_items",
        )
        for idx in range(MAX_SUPERSEDED_LESSONS)
    )
    stress_pb = SitePlaybook(
        domain="stress.example.com",
        requires_js=True,
        verified_preset="product",
        verified_item_selector="css:div.active-" + ("c" * 140),
        verified_detail_link_selector="css:a.active-" + ("d" * 140),
        verified_pagination_mode="next_link",
        strategy_health="degraded",
        consecutive_failures=3,
        superseded_lessons=stress_lessons,
        operator_notes="Long human notes: " + ("notes " * 400),
    )
    for limit in (512, 1024, 1536):
        rendered = format_playbook_for_llm(stress_pb, max_bytes=limit)
        assert len(rendered.encode("utf-8")) <= limit

    # 4. Healing promotes new selector with requires_js=None -> preserves requires_js=True,
    # resets health, and archives v1 as superseded with superseded_at=t3
    v2_item = "css:section.catalog-v2 > article"
    v2_detail = "css:section.catalog-v2 > article a::attr(href)"
    pb3 = store.record_facts(
        "books.example.com",
        requires_js=None,
        verified_preset="product",
        verified_item_selector=v2_item,
        verified_detail_link_selector=v2_detail,
        verified_pagination_mode="next_link",
        last_verified_at=t3,
        last_status="healed_by_llm",
    )
    assert pb3 is not None
    assert pb3.requires_js is True
    assert pb3.strategy_health == "healthy"
    assert pb3.consecutive_failures == 0
    assert pb3.verified_item_selector == v2_item
    assert pb3.verified_detail_link_selector == v2_detail
    assert len(pb3.superseded_lessons) == 1
    archived_v1 = pb3.superseded_lessons[0]
    assert archived_v1.item_selector == v1_item
    assert archived_v1.detail_link_selector == v1_detail
    assert archived_v1.status == "superseded"
    assert archived_v1.superseded_at == t3
    assert archived_v1.failure_reason == "zero_items"

    # 5. $0 rollback reactivates v1 -> v1 removed from superseded_lessons, v2 archived instead
    pb4 = store.record_facts(
        "books.example.com",
        requires_js=None,
        verified_item_selector=v1_item,
        verified_detail_link_selector=v1_detail,
        last_verified_at=t4,
        last_status="healed_from_memory",
    )
    assert pb4 is not None
    assert pb4.verified_item_selector == v1_item
    assert all(
        (lsn.item_selector, lsn.detail_link_selector) != (v1_item, v1_detail)
        for lsn in pb4.superseded_lessons
    )
    assert any(
        (lsn.item_selector, lsn.detail_link_selector) == (v2_item, v2_detail)
        for lsn in pb4.superseded_lessons
    )
    assert store.load("books.example.com") == pb4


def test_superseded_lessons_cap_dedupe_legacy_compat_and_corrupt_drift_refusal(
    tmp_path: Path,
) -> None:
    mem_dir = tmp_path / "memory"
    mem_dir.mkdir(parents=True, exist_ok=True)
    store = FileSiteMemoryStore(mem_dir)

    # 1. Cap at 5 and deduplicate repeated broken selectors
    for idx in range(8):
        store.record_drift(
            "cap.example.com",
            failed_item_selector=f"css:article.v{idx}",
            failure_reason="zero_items",
            observed_at=NOW,
        )
    # Repeat latest broken selector -> deduplicates rather than adding duplicate
    pb_cap = store.record_drift(
        "cap.example.com",
        failed_item_selector="css:article.v7",
        failure_reason="listing_no_links",
        observed_at=NOW,
    )
    assert pb_cap is not None
    assert len(pb_cap.superseded_lessons) == 5
    assert pb_cap.superseded_lessons[0].item_selector == "css:article.v7"
    assert pb_cap.superseded_lessons[0].failure_reason == "listing_no_links"
    assert [lsn.item_selector for lsn in pb_cap.superseded_lessons] == [
        "css:article.v7",
        "css:article.v6",
        "css:article.v5",
        "css:article.v4",
        "css:article.v3",
    ]

    # 2. Legacy Phase 2 file (missing new keys) loads cleanly & preserves custom keys + notes
    legacy_notes = "\n## Operator Notes\nDo not touch these exact bytes!\n"
    legacy_path = mem_dir / "legacy.example.com.md"
    legacy_path.write_bytes(
        (
            "---\n"
            "domain: legacy.example.com\n"
            "requires_js: false\n"
            "verified_preset: article\n"
            "verified_item_selector: css:article.legacy\n"
            "custom_owner: ops-team\n"
            "---\n"
            f"{legacy_notes}"
        ).encode()
    )
    loaded = store.load("legacy.example.com")
    assert loaded is not None
    assert loaded.strategy_health == "healthy"
    assert loaded.consecutive_failures == 0
    assert loaded.superseded_lessons == ()
    assert loaded.operator_notes == legacy_notes

    drifted = store.record_drift(
        "legacy.example.com",
        failed_item_selector="css:article.legacy",
        failure_reason="zero_items",
        observed_at=NOW,
    )
    assert drifted is not None
    assert drifted.operator_notes == legacy_notes
    rewritten = legacy_path.read_bytes().decode("utf-8")
    assert "custom_owner: ops-team" in rewritten
    assert rewritten.endswith(legacy_notes)

    # 3. Corrupt frontmatter refused on record_drift without modifying file bytes
    corrupt_path = mem_dir / "bad.example.com.md"
    corrupt_bytes = b"---\n: [bad yaml\n---\nKeep me\n"
    corrupt_path.write_bytes(corrupt_bytes)
    assert store.record_drift("bad.example.com", failed_item_selector="css:div") is None
    assert corrupt_path.read_bytes() == corrupt_bytes

