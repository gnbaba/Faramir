from __future__ import annotations

import asyncio
import json
import time
from collections.abc import Mapping
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, cast
from uuid import uuid4

import httpx
import pytest
import yaml
from typer.testing import CliRunner

from faramir.connectors.discovery import DiscoveryPreview
from faramir.connectors.static_html.parser import StaticHtmlParser
from faramir.domain.contracts import (
    MAX_DOM_SNIPPET_BYTES,
    ContractViolation,
    DataContract,
    FieldRule,
    VolumeBaseline,
    VolumeRule,
)
from faramir.domain.enums import (
    AutoHealMode,
    ConnectorType,
    ExpectedFieldType,
    QuarantineStatus,
    RunStatus,
    SelectorOrigin,
)
from faramir.domain.healing import (
    FailureReport,
    QuarantinedBatch,
    SourceVerificationContext,
)
from faramir.domain.html_cleaner import build_llm_dom_skeleton, build_llm_json_skeleton
from faramir.domain.memory import (
    AutoHealAttemptRecord,
    can_attempt_auto_heal,
    update_auto_heal_attempt,
)
from faramir.domain.models import RawDocument, RawMention, ScrapeRun, SourceConfig
from faramir.domain.schemas import ExtractionFieldSpec, ExtractionFieldType, ExtractionPreset
from faramir.domain.selectors import SelectorVersionRecord
from faramir.harness.fixture_runner import GoldenFixtureRunner
from faramir.harness.validator import DataContractValidator
from faramir.healing.loop import HealOutcome, SelfHealingEngine
from faramir.healing.memory import SelectorMemoryReplayer
from faramir.infrastructure.config import AppConfig, load_app_config, parse_selector_yaml
from faramir.infrastructure.llm.openai_repairer import (
    OpenAICompatibleRepairer,
    _normalize_llm_selector_yaml,
)
from faramir.infrastructure.memory_store import FileSiteMemoryStore
from faramir.interfaces.bootstrap import (
    AppContainer,
    DiscoveryContainer,
    _save_auto_heal_record,
    build_container,
    build_db_container,
    ensure_migrations_applied,
    is_byok_llm_configured,
    rollback_source_selector,
    run_single_source,
    seed_source_selectors,
    update_source_auto_heal_in_config,
)
from faramir.interfaces.cli import app as cli_app
from faramir.interfaces.mcp_server import FaramirMcpService
from faramir.interfaces.scheduler import SourceScheduler
from faramir.interfaces.tui.app import FaramirTuiApp

NOW = datetime(2026, 12, 24, 12, 0, tzinfo=UTC)


def _chat_response(content: str) -> httpx.Response:
    return httpx.Response(
        200,
        json={
            "choices": [
                {
                    "finish_reason": "stop",
                    "message": {"role": "assistant", "content": content},
                }
            ]
        },
    )


class _StubFetcher:
    def __init__(self, body: str, *, content_type: str = "text/html") -> None:
        self._body = body
        self._content_type = content_type

    def fetch(self, url: str, *, headers: object = None) -> RawDocument:
        return RawDocument(
            url=url,
            status_code=200,
            content_type=self._content_type,
            body=self._body,
            fetched_at=NOW,
        )


def _write_sqlite_workspace(
    tmp_path: Path,
    *,
    source_id: str = "shop-catalog",
    base_url: str = "https://shop.example.com/catalog",
    selector_yaml: str,
    auto_heal: AutoHealMode = AutoHealMode.OFF,
    preset: ExtractionPreset = ExtractionPreset.MENTION,
    fields: tuple[ExtractionFieldSpec, ...] = (),
) -> tuple[Path, AppConfig]:
    selectors_dir = tmp_path / "selectors"
    selectors_dir.mkdir(parents=True, exist_ok=True)
    (selectors_dir / f"{source_id}.yaml").write_text(selector_yaml, encoding="utf-8")

    source_entry: dict[str, Any] = {
        "source_id": source_id,
        "connector_type": "static_html",
        "base_url": base_url,
        "keywords": [],
        "require_keyword_match": False,
        "selector_path": f"selectors/{source_id}.yaml",
    }
    if preset != ExtractionPreset.MENTION:
        source_entry["preset"] = preset.value
    if fields:
        source_entry["fields"] = [f.model_dump(mode="json") for f in fields]
    if auto_heal != AutoHealMode.OFF:
        source_entry["auto_heal"] = auto_heal.value

    cfg_dict: dict[str, Any] = {
        "database_url": f"sqlite:///{(tmp_path / 'faramir.db').as_posix()}",
        "schedule_interval_minutes": 60,
        "user_agent": "FaramirTest/0.1",
        "default_rate_limit_seconds": 0.0,
        "health_host": "127.0.0.1",
        "health_port": 8080,
        "tag_rules": [],
        "sources": [source_entry],
    }
    cfg_path = tmp_path / "config.yaml"
    cfg_path.write_text(
        "# workspace comment\n" + yaml.safe_dump(cfg_dict, sort_keys=False),
        encoding="utf-8",
    )
    return cfg_path, load_app_config(cfg_path, environ={})


# ---------------------------------------------------------------------------
# 1. DOM & JSON Skeleton Pruning + Embedded-State Normalization
# ---------------------------------------------------------------------------


def test_dom_skeleton_collapses_siblings_and_preserves_pagination_and_embedded_state() -> None:
    cards = "".join(
        f'<article class="card featured" style="color:red" onclick="x()">'
        f'<h2><a href="/p/item-{i}">Widget Item {i}</a></h2>'
        f'<p class="desc">{"Description text " * 25}</p>'
        f'<span class="price">${10 + i}.99</span>'
        f"</article>\n"
        for i in range(1, 26)
    )
    ld_json = json.dumps(
        {
            "@context": "https://schema.org",
            "@type": "ItemList",
            "name": "Widgets",
            "numberOfItems": 25,
        }
    )
    html = (
        "<!DOCTYPE html><html><head>"
        "<style>.card { display: block; }</style>"
        f'<script type="application/ld+json">{ld_json}</script>'
        "</head><body><main>"
        f"{cards}"
        '<nav class="pagination" aria-label="Pagination">'
        '<a rel="next" href="/p/2">Next</a>'
        "</nav>"
        "</main></body></html>"
    )

    skeleton = build_llm_dom_skeleton(html, max_bytes=16_384)
    assert len(skeleton.encode("utf-8")) <= 16_384
    # Collapses 25 siblings down to 2 representative cards + summary comment
    assert skeleton.count("<article ") == 2
    assert "23 similar <article> siblings collapsed" in skeleton
    # Preserves pagination link
    assert 'rel="next"' in skeleton
    assert 'href="/p/2"' in skeleton
    # Preserves embedded-state summary comment without dumping raw script tags
    assert "embedded_state:" in skeleton
    assert "ld+json" in skeleton
    assert "ItemList" in skeleton
    assert "<script" not in skeleton
    assert "<style" not in skeleton
    assert "onclick=" not in skeleton

    # Also verify pagination tail survives tight max_bytes truncation
    tight = build_llm_dom_skeleton(html, max_bytes=1_500)
    assert len(tight.encode("utf-8")) <= 1_500
    assert 'rel="next"' in tight
    assert 'href="/p/2"' in tight


def test_json_skeleton_collapses_large_lists_and_preserves_cursor_keys() -> None:
    payload = {
        "status": "ok",
        "items": [
            {
                "id": f"id-{i}",
                "title": f"Item {i} " + ("x" * 250),
                "url": f"https://api.example.com/items/{i}",
            }
            for i in range(100)
        ],
        "meta": {"total": 100, "next_cursor": "abc"},
    }
    raw_json = json.dumps(payload)
    skeleton = build_llm_json_skeleton(raw_json, max_bytes=16_384)
    assert len(skeleton.encode("utf-8")) <= 16_384

    parsed = json.loads(skeleton)
    assert parsed["meta"]["next_cursor"] == "abc"
    assert len(parsed["items"]) == 3
    assert parsed["items"][2] == {"__collapsed_items__": 98}
    assert len(parsed["items"][0]["title"]) <= 160


def test_normalize_llm_selector_yaml_uses_json_prefix_for_embedded_state() -> None:
    embedded_yaml = (
        "version: '1.0.1'\n"
        "connector_type: static_html\n"
        "engine: parsel_html\n"
        "tier: 2\n"
        "embedded_state:\n"
        "  kind: script_id\n"
        "  script_id: __NEXT_DATA__\n"
        "item_selector: '$.props.pageProps.items'\n"
        "fields:\n"
        "  title:\n"
        "    expr:\n"
        "      - '$.name'\n"
        "      - 'css:json:$.headline'\n"
        "  canonical_url:\n"
        "    expr:\n"
        "      - 'json:$.url'\n"
        "extra_fields:\n"
        "  price: '$.offers.price'\n"
    )
    normalized = _normalize_llm_selector_yaml(embedded_yaml)
    spec = parse_selector_yaml(normalized)
    assert spec.item_selector == "json:$.props.pageProps.items"
    assert spec.fields["title"].expr == ("json:$.name", "json:$.headline")
    assert spec.fields["canonical_url"].expr == ("json:$.url",)
    assert spec.extra_fields["price"].expr == ("json:$.offers.price",)
    assert "css:json:" not in normalized


def test_openai_repairer_skips_double_pruning_when_snippet_within_budget() -> None:
    captured_prompts: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content.decode("utf-8"))
        captured_prompts.append(body["messages"][1]["content"])
        valid_yaml = (
            "version: '1.0.1'\n"
            "connector_type: static_html\n"
            "engine: parsel_html\n"
            "tier: 2\n"
            "item_selector: 'css:article.card'\n"
            "fields:\n"
            "  title:\n"
            "    expr:\n"
            "      - 'css:a::text'\n"
        )
        return _chat_response(json.dumps({"proposed_yaml": valid_yaml, "rationale": "ok"}))

    pre_skeleton = (
        "<!-- embedded_state: ld+json @type=ItemList -->\n"
        '<main><article class="card"><a href="/1">One</a></article>'
        "<!-- ... 20 similar <article> siblings collapsed ... -->"
        '<nav class="pagination"><a rel="next" href="/p/2">Next</a></nav></main>'
    )
    assert len(pre_skeleton.encode("utf-8")) <= MAX_DOM_SNIPPET_BYTES

    report = FailureReport(
        source_id="docs-board",
        run_id=uuid4(),
        selector_version="1.0.0+12345678",
        attempt_number=1,
        violations=(ContractViolation(rule_name="zero_items", message="0 items"),),
        source_url="https://example.com/board",
        content_type="text/html",
        dom_snippet=pre_skeleton,
    )
    current_spec = parse_selector_yaml(
        "version: '1.0.0'\nconnector_type: static_html\nengine: parsel_html\n"
        "tier: 2\nitem_selector: 'css:div.old'\n"
        "fields:\n  title:\n    expr:\n      - 'css:h1::text'\n"
    )
    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        repairer = OpenAICompatibleRepairer(
            base_url="https://api.example.com/v1",
            model="gpt-4o-mini",
            client=client,
            api_key="sk-test",
        )
        assert repairer.propose_repair(report, current_spec) is not None

    prompt = captured_prompts[0]
    # Nav, embedded_state comment, and collapse marker survive without double-pruning
    assert "embedded_state: ld+json" in prompt
    assert "20 similar <article> siblings collapsed" in prompt
    assert '<nav class="pagination">' in prompt


# ---------------------------------------------------------------------------
# 2. Tier 2 Multi-Pass Rich Feedback
# ---------------------------------------------------------------------------


def test_tier2_multipass_rich_feedback_delivers_null_rates_preview_and_anchors(
    tmp_path: Path,
) -> None:
    product_html = """
    <html><body><main>
      <div class="wrong-card">
        <a href="/products/wrong-1">
          Wrong Item 1 with a very long title to exercise feedback budget
        </a>
        <a href="/products/wrong-2">
          Wrong Item 2 with extra descriptive text for preview output
        </a>
      </div>
      <section class="real-product">
        <a class="p-link" href="/products/p1">Mechanical Keyboard Pro</a>
        <span class="p-price">$149.99</span>
      </section>
      <section class="real-product">
        <a class="p-link" href="/products/p2">Ergonomic Mouse Ultra</a>
        <span class="p-price">$79.50</span>
      </section>
    </main></body></html>
    """.strip()

    broken_yaml = (
        "version: '1.0.0'\n"
        "connector_type: static_html\n"
        "engine: parsel_html\n"
        "tier: 2\n"
        "item_selector: 'css:article.legacy-product'\n"
        "fields:\n"
        "  title:\n"
        "    expr:\n"
        "      - 'css:a::text'\n"
        "  canonical_url:\n"
        "    expr:\n"
        "      - 'css:a::attr(href)'\n"
        "    transform: resolve_relative_url\n"
        "extra_fields:\n"
        "  price: 'css:.legacy-price::text'\n"
    )
    attempt1_yaml = (
        "version: '1.0.1'\n"
        "connector_type: static_html\n"
        "engine: parsel_html\n"
        "tier: 2\n"
        "item_selector: 'css:div.wrong-card a'\n"
        "fields:\n"
        "  title:\n"
        "    expr:\n"
        "      - 'css:a::text'\n"
        "  canonical_url:\n"
        "    expr:\n"
        "      - 'css:a::attr(href)'\n"
        "    transform: resolve_relative_url\n"
        "extra_fields:\n"
        "  price: 'css:.missing-price::text'\n"
    )
    attempt2_yaml = (
        "version: '1.0.2'\n"
        "connector_type: static_html\n"
        "engine: parsel_html\n"
        "tier: 2\n"
        "item_selector: 'css:section.real-product'\n"
        "fields:\n"
        "  title:\n"
        "    expr:\n"
        "      - 'css:a.p-link::text'\n"
        "  canonical_url:\n"
        "    expr:\n"
        "      - 'css:a.p-link::attr(href)'\n"
        "    transform: resolve_relative_url\n"
        "extra_fields:\n"
        "  price: 'css:span.p-price::text'\n"
    )

    captured_prompts: list[str] = []
    call_idx = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal call_idx
        body = json.loads(request.content.decode("utf-8"))
        captured_prompts.append(body["messages"][1]["content"])
        call_idx += 1
        if call_idx == 1:
            return _chat_response(
                json.dumps({"proposed_yaml": attempt1_yaml, "rationale": "First guess"})
            )
        return _chat_response(
            json.dumps({"proposed_yaml": attempt2_yaml, "rationale": "Fixed after null rates"})
        )

    source = SourceConfig(
        source_id="gear-shop",
        connector_type=ConnectorType.STATIC_HTML,
        base_url="https://gear.example.com/products",
        preset=ExtractionPreset.CUSTOM,
        fields=(
            ExtractionFieldSpec(name="title", field_type=ExtractionFieldType.STRING, required=True),
            ExtractionFieldSpec(
                name="canonical_url", field_type=ExtractionFieldType.URL, required=True
            ),
            ExtractionFieldSpec(name="price", field_type=ExtractionFieldType.PRICE, required=True),
        ),
        selector_path="selectors/gear-shop.yaml",
    )
    contract = DataContract(
        source_id="gear-shop",
        field_rules=(
            FieldRule(
                field_name="canonical_url",
                expected_type=ExpectedFieldType.URL,
                required=True,
                max_null_rate=0.0,
            ),
            FieldRule(
                field_name="title",
                expected_type=ExpectedFieldType.STR,
                required=True,
                max_null_rate=0.0,
            ),
        ),
        volume_rule=VolumeRule(allow_zero_items=False),
    )
    batch = QuarantinedBatch(
        batch_id=uuid4(),
        run_id=uuid4(),
        source_id="gear-shop",
        selector_version="1.0.0+11111111",
        status=QuarantineStatus.PENDING_REVIEW,
        item_count=0,
        violations=(ContractViolation(rule_name="zero_items", message="Expected >= 1 item"),),
        source_url="https://gear.example.com/products",
        content_type="text/html",
        raw_payload=product_html,
        dom_snippet=product_html,
        created_at=NOW,
    )
    verification = SourceVerificationContext(
        volume_baseline=VolumeBaseline(
            source_id="gear-shop", window_days=7, run_count=5, median_items=2.0
        ),
        anchor_titles=("Mechanical Keyboard Pro", "Ergonomic Mouse Ultra"),
        anchor_urls=(
            "https://gear.example.com/products/p1",
            "https://gear.example.com/products/p2",
        ),
        anchor_numeric_fields=("price",),
        allow_activation_without_connector_fixtures=True,
    )

    _, app_cfg = _write_sqlite_workspace(
        tmp_path,
        source_id="gear-shop",
        base_url=source.base_url,
        selector_yaml=broken_yaml,
        preset=source.preset,
        fields=source.fields,
    )
    with build_db_container(app_cfg) as db:
        ensure_migrations_applied(db.pool)
        db.selector_repo.seed_from_yaml(
            SelectorVersionRecord.from_spec(
                source_id="gear-shop",
                spec=parse_selector_yaml(broken_yaml),
                spec_yaml=broken_yaml,
                created_by=SelectorOrigin.GIT_SEED,
            )
        )
        db.run_repo.create_run(
            ScrapeRun(
                run_id=batch.run_id,
                source_id="gear-shop",
                connector_type=ConnectorType.STATIC_HTML,
                selector_version=batch.selector_version,
                status=RunStatus.QUARANTINED,
                started_at=NOW,
            )
        )
        db.quarantine_repo.save_batch(batch)
        validator = DataContractValidator(clock=lambda: NOW)
        fixture_runner = GoldenFixtureRunner(validator=validator, clock=lambda: NOW)
        with httpx.Client(transport=httpx.MockTransport(handler)) as client:
            repairer = OpenAICompatibleRepairer(
                base_url="https://api.example.com/v1",
                model="gpt-4o-mini",
                client=client,
                api_key="sk-test",
            )
            engine = SelfHealingEngine(
                selector_repo=db.selector_repo,
                quarantine_repo=db.quarantine_repo,
                memory_replayer=SelectorMemoryReplayer(
                    selector_repo=db.selector_repo,
                    spec_loader=parse_selector_yaml,
                    validator=validator,
                    fixture_runner=fixture_runner,
                ),
                spec_loader=parse_selector_yaml,
                validator=validator,
                fixture_runner=fixture_runner,
                repairer=repairer,
                clock=lambda: NOW,
            )
            outcome = engine.heal_batch(
                batch=batch,
                parser=StaticHtmlParser(),
                source=source,
                current_spec=parse_selector_yaml(broken_yaml),
                current_spec_yaml=broken_yaml,
                contract=contract,
                source_verification=verification,
            )

    assert outcome.status == "healed_by_llm"
    assert outcome.attempts_used == 2
    assert len(captured_prompts) == 2

    attempt2_prompt = captured_prompts[1]
    assert "<untrusted_anchor_samples>" in attempt2_prompt
    assert "</untrusted_anchor_samples>" in attempt2_prompt
    assert "Mechanical Keyboard Pro" in attempt2_prompt
    assert "parsed_count=2" in attempt2_prompt
    assert "baseline_median=2.0" in attempt2_prompt
    assert "price" in attempt2_prompt
    assert "null_rates=" in attempt2_prompt
    assert "<untrusted_extracted_preview>" in attempt2_prompt
    assert "Wrong Item 1" in attempt2_prompt

    # Verify the attempt-1 feedback violation line exceeded old 300-char cap while staying <= 1200
    feedback_lines = [
        line for line in attempt2_prompt.splitlines() if "quarantine_contract_failed" in line
    ]
    assert len(feedback_lines) == 1
    assert 300 < len(feedback_lines[0]) <= 1300


# ---------------------------------------------------------------------------
# 3. Strict BYOK Gating
# ---------------------------------------------------------------------------


def test_is_byok_llm_configured_enforces_cloud_api_key_and_allows_local_ollama() -> None:
    assert is_byok_llm_configured(
        {"FARAMIR_LLM_BASE_URL": "https://api.openai.com/v1", "FARAMIR_LLM_MODEL": "gpt-4o-mini"}
    ) == (False, "missing_api_key")

    assert is_byok_llm_configured(
        {
            "FARAMIR_LLM_BASE_URL": "https://api.openai.com/v1",
            "FARAMIR_LLM_MODEL": "gpt-4o-mini",
            "FARAMIR_LLM_API_KEY": "sk-live-test",
        }
    ) == (True, "ok")

    assert is_byok_llm_configured(
        {"FARAMIR_LLM_BASE_URL": "http://localhost:11434/v1", "FARAMIR_LLM_MODEL": "qwen2.5"}
    ) == (True, "ok")

    assert is_byok_llm_configured(
        {"FARAMIR_LLM_BASE_URL": "https://api.openai.com/v1", "FARAMIR_LLM_MODEL": ""}
    ) == (False, "missing_base_url_or_model")


# ---------------------------------------------------------------------------
# 4. Inline auto_heal (off / deterministic / full) + Cooldown + Scheduler Dedup
# ---------------------------------------------------------------------------


_BROKEN_SHOP_SELECTOR = (
    "version: '1.0.0'\n"
    "connector_type: static_html\n"
    "engine: parsel_html\n"
    "tier: 2\n"
    "item_selector: 'css:article.old-broken-card'\n"
    "fields:\n"
    "  external_id:\n"
    "    expr:\n"
    "      - 'css:a::attr(href)'\n"
    "    required: true\n"
    "  canonical_url:\n"
    "    expr:\n"
    "      - 'css:a::attr(href)'\n"
    "    transform: resolve_relative_url\n"
    "    required: true\n"
    "  title:\n"
    "    expr:\n"
    "      - 'css:h2 a::text'\n"
    "  published_at:\n"
    "    expr:\n"
    "      - 'css:time::attr(datetime)'\n"
    "    transform: parse_iso_or_fuzzy_utc\n"
    "  body:\n"
    "    expr:\n"
    "      - 'css:p.summary::text'\n"
    "    required: true\n"
)

_DRIFTED_SHOP_HTML = """
<html><body><main>
  <section class="product-tile">
    <h2><a href="/catalog/item-1">Alpha Sensor</a></h2>
    <time datetime="2026-01-15T10:00:00Z">Jan 15</time>
    <p class="summary">High precision temperature monitor</p>
  </section>
  <section class="product-tile">
    <h2><a href="/catalog/item-2">Beta Sensor</a></h2>
    <time datetime="2026-01-15T11:00:00Z">Jan 15</time>
    <p class="summary">Wireless humidity tracker</p>
  </section>
  <section class="product-tile">
    <h2><a href="/catalog/item-3">Gamma Sensor</a></h2>
    <time datetime="2026-01-15T12:00:00Z">Jan 15</time>
    <p class="summary">Industrial pressure gauge</p>
  </section>
</main></body></html>
""".strip()


def test_inline_auto_heal_off_does_not_heal(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cfg_path, app_cfg = _write_sqlite_workspace(
        tmp_path,
        selector_yaml=_BROKEN_SHOP_SELECTOR,
        auto_heal=AutoHealMode.OFF,
    )
    synth_calls = 0

    def _fail_synth(*args: Any, **kwargs: Any) -> Any:
        nonlocal synth_calls
        synth_calls += 1
        raise AssertionError("Synthesizer must not run when auto_heal=off")

    monkeypatch.setattr(
        "faramir.interfaces.bootstrap.DeterministicStructuralSynthesizer.synthesize",
        _fail_synth,
    )

    with build_container(
        app_cfg,
        memory_dir=tmp_path / "memory",
        config_dir=tmp_path,
    ) as container:
        ensure_migrations_applied(container.pool)
        seed_source_selectors(container)
        container.fetcher = _StubFetcher(_DRIFTED_SHOP_HTML)
        run = run_single_source(container, app_cfg.sources[0])

    assert run.status == RunStatus.QUARANTINED
    assert run.run_meta.get("auto_heal_mode") is None
    assert synth_calls == 0
    assert cfg_path.is_file()


def test_inline_auto_heal_deterministic_heals_at_zero_cost_and_replays_in_same_run(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _, app_cfg = _write_sqlite_workspace(
        tmp_path,
        selector_yaml=_BROKEN_SHOP_SELECTOR,
        auto_heal=AutoHealMode.DETERMINISTIC,
    )
    llm_calls = 0

    def _forbid_llm(*args: Any, **kwargs: Any) -> Any:
        nonlocal llm_calls
        llm_calls += 1
        raise AssertionError("LLM repairer must not be called in deterministic mode")

    monkeypatch.setattr(
        "faramir.interfaces.bootstrap.OpenAICompatibleRepairer.propose_repair",
        _forbid_llm,
    )

    with build_container(
        app_cfg,
        memory_dir=tmp_path / "memory",
        config_dir=tmp_path,
    ) as container:
        ensure_migrations_applied(container.pool)
        seed_source_selectors(container)
        container.fetcher = _StubFetcher(_DRIFTED_SHOP_HTML)
        run = run_single_source(container, app_cfg.sources[0])
        persisted = container.mention_repo.list_mentions(source_id="shop-catalog")
        active = container.selector_repo.get_active("shop-catalog")

    assert llm_calls == 0
    assert run.status == RunStatus.SUCCEEDED
    assert run.run_meta["auto_heal_mode"] == "deterministic"
    assert run.run_meta["auto_heal_status"] == "healed_by_structural"
    assert run.run_meta["auto_heal_activated"] is True
    assert run.run_meta["auto_heal_replayed"] is True
    assert run.run_meta["auto_heal_items_recovered"] == 3
    assert len(persisted) == 3
    assert active is not None
    assert active.created_by == SelectorOrigin.SELF_HEAL_STRUCTURAL


def test_inline_auto_heal_full_without_api_key_records_skipped_byok_with_zero_llm_calls(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    unhealable_html = "<html><body><div>Just a single paragraph with no items.</div></body></html>"
    _, app_cfg = _write_sqlite_workspace(
        tmp_path,
        selector_yaml=_BROKEN_SHOP_SELECTOR,
        auto_heal=AutoHealMode.FULL,
    )
    llm_network_calls = 0

    def _forbid_post(*args: Any, **kwargs: Any) -> Any:
        nonlocal llm_network_calls
        llm_network_calls += 1
        raise AssertionError("No LLM network call permitted when cloud API key is missing")

    monkeypatch.setattr(httpx.Client, "post", _forbid_post)
    cloud_no_key_env = {
        "FARAMIR_LLM_BASE_URL": "https://api.openai.com/v1",
        "FARAMIR_LLM_MODEL": "gpt-4o-mini",
    }

    with build_container(
        app_cfg,
        memory_dir=tmp_path / "memory",
        config_dir=tmp_path,
    ) as container:
        ensure_migrations_applied(container.pool)
        seed_source_selectors(container)
        container.fetcher = _StubFetcher(unhealable_html)
        run = run_single_source(container, app_cfg.sources[0], environ=cloud_no_key_env)

    assert llm_network_calls == 0
    assert run.status == RunStatus.QUARANTINED
    assert run.run_meta["auto_heal_mode"] == "full"
    assert run.run_meta["auto_heal_status"] == "skipped_byok_unconfigured"
    assert run.run_meta["auto_heal_activated"] is False


def test_inline_auto_heal_full_with_byok_escalates_after_tier1_miss_and_replays(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _, app_cfg = _write_sqlite_workspace(
        tmp_path,
        selector_yaml=_BROKEN_SHOP_SELECTOR,
        auto_heal=AutoHealMode.FULL,
    )
    repaired_yaml = (
        "version: '1.0.1'\n"
        "connector_type: static_html\n"
        "engine: parsel_html\n"
        "tier: 2\n"
        "item_selector: 'css:section.product-tile'\n"
        "fields:\n"
        "  external_id:\n"
        "    expr:\n"
        "      - 'css:a::attr(href)'\n"
        "    required: true\n"
        "  canonical_url:\n"
        "    expr:\n"
        "      - 'css:a::attr(href)'\n"
        "    transform: resolve_relative_url\n"
        "    required: true\n"
        "  title:\n"
        "    expr:\n"
        "      - 'css:h2 a::text'\n"
        "  published_at:\n"
        "    expr:\n"
        "      - 'css:time::attr(datetime)'\n"
        "    transform: parse_iso_or_fuzzy_utc\n"
        "  body:\n"
        "    expr:\n"
        "      - 'css:p.summary::text'\n"
        "    required: true\n"
    )
    # Force Tier 1 miss so Tier 2 BYOK escalation is exercised
    monkeypatch.setattr(
        "faramir.interfaces.bootstrap.DeterministicStructuralSynthesizer.synthesize",
        lambda self, **kwargs: (),
    )

    llm_calls = 0

    def _fake_post(self: httpx.Client, url: str, **kwargs: Any) -> httpx.Response:
        nonlocal llm_calls
        llm_calls += 1
        return _chat_response(
            json.dumps({"proposed_yaml": repaired_yaml, "rationale": "LLM fixed"})
        )

    monkeypatch.setattr(httpx.Client, "post", _fake_post)
    byok_env = {
        "FARAMIR_LLM_BASE_URL": "https://api.openai.com/v1",
        "FARAMIR_LLM_MODEL": "gpt-4o-mini",
        "FARAMIR_LLM_API_KEY": "sk-test-key",
    }

    with build_container(
        app_cfg,
        memory_dir=tmp_path / "memory",
        config_dir=tmp_path,
    ) as container:
        ensure_migrations_applied(container.pool)
        seed_source_selectors(container)
        container.fetcher = _StubFetcher(_DRIFTED_SHOP_HTML)
        run = run_single_source(container, app_cfg.sources[0], environ=byok_env)
        persisted = container.mention_repo.list_mentions(source_id="shop-catalog")

    assert llm_calls == 1
    assert run.status == RunStatus.SUCCEEDED
    assert run.run_meta["auto_heal_mode"] == "full"
    assert run.run_meta["auto_heal_status"] == "healed_by_llm"
    assert run.run_meta["auto_heal_activated"] is True
    assert run.run_meta["auto_heal_replayed"] is True
    assert run.run_meta["auto_heal_items_recovered"] == 3
    assert len(persisted) == 3


def test_persistent_cooldown_blocks_repeat_failed_spec_hash_and_exempts_interstitial(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Pure domain rolling 24h cap (transient errors) + spec_hash reset
    rec: AutoHealAttemptRecord | None = None
    rec = update_auto_heal_attempt(
        rec,
        broken_spec_hash="hash_a",
        outcome_status="unhealed",
        activated=False,
        is_transient=True,
        now=NOW,
    )
    assert can_attempt_auto_heal(rec, broken_spec_hash="hash_a", now=NOW + timedelta(hours=1)) == (
        True,
        "ok",
    )
    rec = update_auto_heal_attempt(
        rec,
        broken_spec_hash="hash_a",
        outcome_status="unhealed",
        activated=False,
        is_transient=True,
        now=NOW + timedelta(hours=1),
    )
    assert can_attempt_auto_heal(rec, broken_spec_hash="hash_a", now=NOW + timedelta(hours=2)) == (
        False,
        "window_budget_exhausted",
    )
    # Changing spec_hash resets cleanly
    assert can_attempt_auto_heal(rec, broken_spec_hash="hash_b", now=NOW + timedelta(hours=2)) == (
        True,
        "ok",
    )
    # Rolling 24h window expiry allows retry
    assert can_attempt_auto_heal(
        rec, broken_spec_hash="hash_a", now=NOW + timedelta(hours=26)
    ) == (True, "ok")

    # End-to-end persistent cooldown across fresh run_single_source calls
    unhealable_html = "<html><body><div>Empty page without cards</div></body></html>"
    interstitial_html = (
        "<html><head><title>Just a moment...</title></head>"
        "<body>Checking your browser before accessing shop.example.com. "
        "Cloudflare Ray ID: 123</body>"
        "</html>"
    )
    _, app_cfg = _write_sqlite_workspace(
        tmp_path,
        selector_yaml=_BROKEN_SHOP_SELECTOR,
        auto_heal=AutoHealMode.DETERMINISTIC,
    )
    memory_dir = tmp_path / "memory"

    # Interstitial first: must NOT consume cooldown budget
    with build_container(app_cfg, memory_dir=memory_dir, config_dir=tmp_path) as c1:
        ensure_migrations_applied(c1.pool)
        seed_source_selectors(c1)
        c1.fetcher = _StubFetcher(interstitial_html)
        run_interstitial = run_single_source(c1, app_cfg.sources[0])
    assert run_interstitial.run_meta["auto_heal_status"] == "skipped_interstitial"
    pb_after = FileSiteMemoryStore(memory_dir).load("shop.example.com")
    assert pb_after is None or "shop-catalog" not in pb_after.auto_heal_attempts

    # Non-transient failure consumes same-spec-hash cooldown on disk
    synth_calls = 0

    def _counting_empty_synth(self: Any, **kwargs: Any) -> tuple[Any, ...]:
        nonlocal synth_calls
        synth_calls += 1
        return ()

    monkeypatch.setattr(
        "faramir.interfaces.bootstrap.DeterministicStructuralSynthesizer.synthesize",
        _counting_empty_synth,
    )

    with build_container(app_cfg, memory_dir=memory_dir, config_dir=tmp_path) as c2:
        c2.fetcher = _StubFetcher(unhealable_html)
        run_fail1 = run_single_source(c2, app_cfg.sources[0])
    assert run_fail1.run_meta["auto_heal_status"] == "unhealed"
    assert synth_calls == 1

    # Fresh container + run_single_source skips immediately due to persistent cooldown
    with build_container(app_cfg, memory_dir=memory_dir, config_dir=tmp_path) as c3:
        c3.fetcher = _StubFetcher(unhealable_html)
        run_fail2 = run_single_source(c3, app_cfg.sources[0])
    assert run_fail2.run_meta["auto_heal_status"] == "skipped_cooldown"
    assert synth_calls == 1


def test_scheduler_skips_double_healing_when_inline_auto_heal_already_ran(
    tmp_path: Path,
) -> None:
    _, app_cfg = _write_sqlite_workspace(
        tmp_path,
        selector_yaml=_BROKEN_SHOP_SELECTOR,
        auto_heal=AutoHealMode.DETERMINISTIC,
    )
    src = app_cfg.sources[0]
    heal_calls: list[str] = []

    def _inline_handled_runner(_container: AppContainer, source: SourceConfig) -> ScrapeRun:
        return ScrapeRun(
            run_id=uuid4(),
            source_id=source.source_id,
            connector_type=source.connector_type,
            selector_version="1.0.0+12345678",
            status=RunStatus.QUARANTINED,
            started_at=NOW,
            finished_at=NOW,
            contract_passed=False,
            run_meta={
                "auto_heal_mode": "deterministic",
                "auto_heal_status": "unhealed",
                "auto_heal_activated": False,
            },
        )

    def _legacy_unhandled_runner(_container: AppContainer, source: SourceConfig) -> ScrapeRun:
        return ScrapeRun(
            run_id=uuid4(),
            source_id=source.source_id,
            connector_type=source.connector_type,
            selector_version="1.0.0+12345678",
            status=RunStatus.QUARANTINED,
            started_at=NOW,
            finished_at=NOW,
            contract_passed=False,
        )

    def _fake_heal_runner(_container: AppContainer, source: SourceConfig) -> HealOutcome:
        heal_calls.append(source.source_id)
        return HealOutcome(status="unhealed")

    with build_container(app_cfg, memory_dir=tmp_path / "memory", config_dir=tmp_path) as container:
        ensure_migrations_applied(container.pool)
        seed_source_selectors(container)

        sched_inline = SourceScheduler(
            container,
            source_runner=_inline_handled_runner,
            auto_heal=True,
            heal_runner=_fake_heal_runner,
        )
        sched_inline._run_job(src)
        assert heal_calls == []

        sched_legacy = SourceScheduler(
            container,
            source_runner=_legacy_unhandled_runner,
            auto_heal=True,
            heal_runner=_fake_heal_runner,
        )
        sched_legacy._run_job(src)
        assert heal_calls == ["shop-catalog"]


# ---------------------------------------------------------------------------
# 5. Rollback, CLI, MCP & TUI
# ---------------------------------------------------------------------------


def test_cli_heal_rollback_reverts_healed_selector_and_errors_without_prior(
    tmp_path: Path,
) -> None:
    cfg_path, app_cfg = _write_sqlite_workspace(
        tmp_path,
        selector_yaml=_BROKEN_SHOP_SELECTOR,
    )
    healed_yaml = _BROKEN_SHOP_SELECTOR.replace("article.old-broken-card", "section.product-tile")
    runner = CliRunner()

    # Without --source -> exit 1
    missing_src = runner.invoke(cli_app, ["heal", "--rollback", "--config", str(cfg_path)])
    assert missing_src.exit_code == 1
    assert "--source" in missing_src.output

    with build_db_container(app_cfg) as db:
        ensure_migrations_applied(db.pool)
        git_rec = db.selector_repo.seed_from_yaml(
            SelectorVersionRecord.from_spec(
                source_id="shop-catalog",
                spec=parse_selector_yaml(_BROKEN_SHOP_SELECTOR),
                spec_yaml=_BROKEN_SHOP_SELECTOR,
                created_by=SelectorOrigin.GIT_SEED,
            )
        )

    # Only 1 version in history -> rollback exits 1 cleanly
    no_prior = runner.invoke(
        cli_app,
        ["heal", "--rollback", "--source", "shop-catalog", "--config", str(cfg_path)],
    )
    assert no_prior.exit_code == 1
    assert "No prior selector version" in no_prior.output

    # Promote a self_heal_structural version, then roll back via CLI
    with build_db_container(app_cfg) as db:
        db.selector_repo.save_version(
            SelectorVersionRecord.from_spec(
                source_id="shop-catalog",
                spec=parse_selector_yaml(healed_yaml),
                spec_yaml=healed_yaml,
                created_by=SelectorOrigin.SELF_HEAL_STRUCTURAL,
                is_active=True,
                verified_at=NOW,
            ),
            activate=True,
        )

    ok_res = runner.invoke(
        cli_app,
        ["heal", "--rollback", "--source", "shop-catalog", "--config", str(cfg_path)],
    )
    assert ok_res.exit_code == 0, ok_res.output
    assert "Rolled back selector" in ok_res.output
    assert "git_seed" in ok_res.output

    with build_db_container(app_cfg) as db:
        active = db.selector_repo.get_active("shop-catalog")
        assert active is not None
        assert active.spec_hash == git_rec.spec_hash
        assert active.created_by == SelectorOrigin.GIT_SEED
        with pytest.raises(ValueError, match="No active selector"):
            rollback_source_selector(db.selector_repo, "nonexistent-source")


def test_cli_add_auto_heal_flag_persists_and_reloads(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cfg_path, _ = _write_sqlite_workspace(tmp_path, selector_yaml=_BROKEN_SHOP_SELECTOR)

    class _FakeDiscoveryService:
        def discover(self, url: str, **kwargs: Any) -> DiscoveryPreview:
            return DiscoveryPreview(
                source_id="news-feed",
                connector_type=ConnectorType.RSS_ATOM,
                base_url=url,
                sample_mentions=(
                    RawMention(
                        source_id="news-feed",
                        selector_version="1.0.0",
                        fetched_at=NOW,
                        title="Hello",
                        canonical_url="https://news.example.com/1",
                        body="Body",
                    ),
                ),
                contract_passed=True,
                contract_violations=(),
            )

    class _FakeDiscoveryCtx:
        def __init__(self) -> None:
            self.service = _FakeDiscoveryService()

        def __enter__(self) -> _FakeDiscoveryCtx:
            return self

        def __exit__(self, *args: object) -> None:
            return None

    monkeypatch.setattr(
        "faramir.interfaces.cli.build_discovery_service",
        lambda **kwargs: _FakeDiscoveryCtx(),
    )

    runner = CliRunner()
    res = runner.invoke(
        cli_app,
        [
            "add",
            "https://news.example.com/feed.xml",
            "--config",
            str(cfg_path),
            "--auto-heal",
            "deterministic",
            "--yes",
        ],
    )
    assert res.exit_code == 0, res.output
    reloaded = load_app_config(cfg_path, environ={})
    added = next(s for s in reloaded.sources if s.source_id == "news-feed")
    assert added.auto_heal == AutoHealMode.DETERMINISTIC
    assert "auto_heal: deterministic" in cfg_path.read_text(encoding="utf-8")


def test_mcp_propose_save_and_run_source_auto_heal_telemetry_and_timeout_clamp(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cfg_path, app_cfg = _write_sqlite_workspace(
        tmp_path,
        selector_yaml=_BROKEN_SHOP_SELECTOR,
        auto_heal=AutoHealMode.FULL,
    )

    class _FakeDiscoveryService:
        def discover(self, url: str, **kwargs: Any) -> DiscoveryPreview:
            return DiscoveryPreview(
                source_id="mcp-feed",
                connector_type=ConnectorType.RSS_ATOM,
                base_url=url,
                sample_mentions=(),
                contract_passed=True,
                contract_violations=(),
            )

    class _FakeDiscoveryCtx:
        def __init__(self) -> None:
            self.service = _FakeDiscoveryService()

        def __enter__(self) -> _FakeDiscoveryCtx:
            return self

        def __exit__(self, *args: object) -> None:
            return None

    repaired_yaml = _BROKEN_SHOP_SELECTOR.replace(
        "article.old-broken-card", "section.product-tile"
    )
    monkeypatch.setattr(
        "faramir.interfaces.bootstrap.DeterministicStructuralSynthesizer.synthesize",
        lambda self, **kwargs: (),
    )
    seen_timeouts: list[float] = []

    def _fake_post(self: httpx.Client, url: str, **kwargs: Any) -> httpx.Response:
        timeout_arg = kwargs.get("timeout")
        if isinstance(timeout_arg, (int, float)):
            seen_timeouts.append(float(timeout_arg))
        return _chat_response(
            json.dumps({"proposed_yaml": repaired_yaml, "rationale": "MCP healed"})
        )

    monkeypatch.setattr(httpx.Client, "post", _fake_post)

    def _container_factory(cfg: AppConfig, **kwargs: Any) -> AppContainer:
        container = build_container(cfg, **kwargs)
        ensure_migrations_applied(container.pool)
        container.fetcher = _StubFetcher(_DRIFTED_SHOP_HTML)
        return container

    byok_env: Mapping[str, str] = {
        "FARAMIR_LLM_BASE_URL": "https://api.openai.com/v1",
        "FARAMIR_LLM_MODEL": "gpt-4o-mini",
        "FARAMIR_LLM_API_KEY": "sk-mcp-test",
        "FARAMIR_LLM_TIMEOUT_SECONDS": "90",
    }

    with build_db_container(app_cfg) as db:
        ensure_migrations_applied(db.pool)
        service = FaramirMcpService(
            db,
            config_path=cfg_path,
            allow_writes=True,
            environ=byok_env,
            discovery_factory=lambda **kwargs: cast(DiscoveryContainer, _FakeDiscoveryCtx()),
            container_factory=_container_factory,
            url_validator=lambda _u: None,
        )

        # 1) propose_source -> save_source persists auto_heal
        prop = service.propose_source(
            url="https://blog.example.com/rss.xml",
            auto_heal="deterministic",
        )
        assert prop["saveable"] is True
        assert prop["auto_heal"] == "deterministic"
        saved = service.save_source(proposal_token=prop["proposal_token"])
        assert saved["saved"] is True
        reloaded = load_app_config(cfg_path, environ={})
        assert (
            next(s for s in reloaded.sources if s.source_id == "mcp-feed").auto_heal
            == AutoHealMode.DETERMINISTIC
        )

        # 2) run_source surfaces auto_heal_* telemetry and clamps LLM timeout to timeout_seconds
        start_mono = time.monotonic()
        res = service.run_source(source_id="shop-catalog", timeout_seconds=12)
        assert time.monotonic() - start_mono < 12.0
        assert res["status"] == "succeeded"
        assert res["auto_heal_mode"] == "full"
        assert res["auto_heal_status"] == "healed_by_llm"
        assert res["auto_heal_activated"] is True
        assert res["auto_heal_items_recovered"] == 3
        assert len(seen_timeouts) == 1
        assert seen_timeouts[0] <= 12.0


def test_tui_auto_heal_keybinding_cycles_persists_and_keeps_80x24_layout(
    tmp_path: Path,
) -> None:
    cfg_path, app_cfg = _write_sqlite_workspace(
        tmp_path,
        selector_yaml=_BROKEN_SHOP_SELECTOR,
        auto_heal=AutoHealMode.OFF,
    )

    # Also verify update_source_auto_heal_in_config preserves comments directly
    update_source_auto_heal_in_config(cfg_path, "shop-catalog", AutoHealMode.DETERMINISTIC)
    text_after_det = cfg_path.read_text(encoding="utf-8")
    assert "# workspace comment" in text_after_det
    assert "auto_heal: deterministic" in text_after_det
    update_source_auto_heal_in_config(cfg_path, "shop-catalog", AutoHealMode.OFF)
    assert "auto_heal:" not in cfg_path.read_text(encoding="utf-8")

    async def _run_tui_cycle() -> None:
        app = FaramirTuiApp(config_path=cfg_path, config=app_cfg, environ={})
        async with app.run_test(size=(80, 24), notifications=True) as pilot:
            await pilot.pause()
            # Press 'H' 3 times on Sources pane: off -> deterministic -> full -> off
            for expected in (
                AutoHealMode.DETERMINISTIC,
                AutoHealMode.FULL,
                AutoHealMode.OFF,
            ):
                await pilot.press("H")
                await pilot.pause(0.2)
                await app.workers.wait_for_complete()
                await pilot.pause(0.1)
                reloaded = load_app_config(cfg_path, environ={})
                assert reloaded.sources[0].auto_heal == expected
                assert app._config.sources[0].auto_heal == expected
                assert any(expected.value in msg for msg in app.recent_notifications)

    asyncio.run(_run_tui_cycle())


# ---------------------------------------------------------------------------
# 6. Slice C Hotfix Regression Tests: Anchor-Sanity Retries & Cooldown Guards
# ---------------------------------------------------------------------------


_ANCHOR_RETRY_HTML = """
<html><body><main>
  <article class="sku-card">
    <a class="sku-link" href="/items/sku-1">Carbon Tripod</a>
    <span class="badge">In Stock</span>
    <span class="subtitle">Free Shipping</span>
    <span class="cost">$129.00</span>
  </article>
  <article class="sku-card">
    <a class="sku-link" href="/items/sku-2">LED Key Light</a>
    <span class="badge">In Stock</span>
    <span class="subtitle">Ships Today</span>
    <span class="cost">$84.50</span>
  </article>
</main></body></html>
""".strip()

_ANCHOR_BROKEN_YAML = (
    "version: '1.0.0'\n"
    "connector_type: static_html\n"
    "engine: parsel_html\n"
    "tier: 2\n"
    "item_selector: 'css:article.legacy-sku'\n"
    "fields:\n"
    "  title:\n"
    "    expr:\n"
    "      - 'css:a.sku-link::text'\n"
    "  canonical_url:\n"
    "    expr:\n"
    "      - 'css:a.sku-link::attr(href)'\n"
    "    transform: resolve_relative_url\n"
    "extra_fields:\n"
    "  price: 'css:span.legacy-cost::text'\n"
)

_ANCHOR_BAD_PRICE_1_YAML = (
    "version: '1.0.1'\n"
    "connector_type: static_html\n"
    "engine: parsel_html\n"
    "tier: 2\n"
    "item_selector: 'css:article.sku-card'\n"
    "fields:\n"
    "  title:\n"
    "    expr:\n"
    "      - 'css:a.sku-link::text'\n"
    "  canonical_url:\n"
    "    expr:\n"
    "      - 'css:a.sku-link::attr(href)'\n"
    "    transform: resolve_relative_url\n"
    "extra_fields:\n"
    "  price: 'css:span.badge::text'\n"
)

_ANCHOR_BAD_PRICE_2_YAML = (
    "version: '1.0.2'\n"
    "connector_type: static_html\n"
    "engine: parsel_html\n"
    "tier: 2\n"
    "item_selector: 'css:article.sku-card'\n"
    "fields:\n"
    "  title:\n"
    "    expr:\n"
    "      - 'css:a.sku-link::text'\n"
    "  canonical_url:\n"
    "    expr:\n"
    "      - 'css:a.sku-link::attr(href)'\n"
    "    transform: resolve_relative_url\n"
    "extra_fields:\n"
    "  price: 'css:span.subtitle::text'\n"
)

_ANCHOR_GOOD_PRICE_YAML = (
    "version: '1.0.3'\n"
    "connector_type: static_html\n"
    "engine: parsel_html\n"
    "tier: 2\n"
    "item_selector: 'css:article.sku-card'\n"
    "fields:\n"
    "  title:\n"
    "    expr:\n"
    "      - 'css:a.sku-link::text'\n"
    "  canonical_url:\n"
    "    expr:\n"
    "      - 'css:a.sku-link::attr(href)'\n"
    "    transform: resolve_relative_url\n"
    "extra_fields:\n"
    "  price: 'css:span.cost::text'\n"
)


def _setup_anchor_retry_case(
    tmp_path: Path,
) -> tuple[SourceConfig, DataContract, QuarantinedBatch, SourceVerificationContext, AppConfig]:
    # Optional string price passes DataContract while anchor_numeric_fields=("price",) catches it
    source = SourceConfig(
        source_id="studio-gear",
        connector_type=ConnectorType.STATIC_HTML,
        base_url="https://studio.example.com/items",
        preset=ExtractionPreset.PRODUCT,
        fields=(
            ExtractionFieldSpec(
                name="price",
                field_type=ExtractionFieldType.STRING,
                required=False,
            ),
        ),
        selector_path="selectors/studio-gear.yaml",
    )
    contract = DataContract(
        source_id="studio-gear",
        field_rules=(
            FieldRule(
                field_name="canonical_url",
                expected_type=ExpectedFieldType.URL,
                required=True,
                max_null_rate=0.0,
            ),
            FieldRule(
                field_name="title",
                expected_type=ExpectedFieldType.STR,
                required=True,
                max_null_rate=0.0,
            ),
        ),
        volume_rule=VolumeRule(allow_zero_items=False),
    )
    batch = QuarantinedBatch(
        batch_id=uuid4(),
        run_id=uuid4(),
        source_id="studio-gear",
        selector_version="1.0.0+11111111",
        status=QuarantineStatus.PENDING_REVIEW,
        item_count=0,
        violations=(ContractViolation(rule_name="zero_items", message="Expected >= 1 item"),),
        source_url="https://studio.example.com/items",
        content_type="text/html",
        raw_payload=_ANCHOR_RETRY_HTML,
        dom_snippet=_ANCHOR_RETRY_HTML,
        created_at=NOW,
    )
    verification = SourceVerificationContext(
        volume_baseline=VolumeBaseline(
            source_id="studio-gear", window_days=7, run_count=4, median_items=2.0
        ),
        anchor_titles=("Carbon Tripod", "LED Key Light"),
        anchor_urls=(
            "https://studio.example.com/items/sku-1",
            "https://studio.example.com/items/sku-2",
        ),
        anchor_numeric_fields=("price",),
        allow_activation_without_connector_fixtures=True,
    )
    _, app_cfg = _write_sqlite_workspace(
        tmp_path,
        source_id="studio-gear",
        base_url=source.base_url,
        selector_yaml=_ANCHOR_BROKEN_YAML,
        preset=ExtractionPreset.PRODUCT,
    )
    return source, contract, batch, verification, app_cfg


def _run_anchor_retry_engine(
    app_cfg: AppConfig,
    source: SourceConfig,
    contract: DataContract,
    batch: QuarantinedBatch,
    *,
    proposals: list[str],
    source_verification: SourceVerificationContext | None,
) -> tuple[HealOutcome, list[str]]:
    captured_prompts: list[str] = []
    idx = 0

    def _handler(request: httpx.Request) -> httpx.Response:
        nonlocal idx
        body = json.loads(request.content.decode("utf-8"))
        captured_prompts.append(body["messages"][1]["content"])
        proposed = proposals[min(idx, len(proposals) - 1)]
        idx += 1
        return _chat_response(json.dumps({"proposed_yaml": proposed, "rationale": f"try {idx}"}))

    with build_db_container(app_cfg) as db:
        ensure_migrations_applied(db.pool)
        db.selector_repo.seed_from_yaml(
            SelectorVersionRecord.from_spec(
                source_id=source.source_id,
                spec=parse_selector_yaml(_ANCHOR_BROKEN_YAML),
                spec_yaml=_ANCHOR_BROKEN_YAML,
                created_by=SelectorOrigin.GIT_SEED,
            )
        )
        db.run_repo.create_run(
            ScrapeRun(
                run_id=batch.run_id,
                source_id=source.source_id,
                connector_type=ConnectorType.STATIC_HTML,
                selector_version=batch.selector_version,
                status=RunStatus.QUARANTINED,
                started_at=NOW,
            )
        )
        db.quarantine_repo.save_batch(batch)
        validator = DataContractValidator(clock=lambda: NOW)
        fixture_runner = GoldenFixtureRunner(validator=validator, clock=lambda: NOW)
        with httpx.Client(transport=httpx.MockTransport(_handler)) as client:
            repairer = OpenAICompatibleRepairer(
                base_url="https://api.example.com/v1",
                model="gpt-4o-mini",
                client=client,
                api_key="sk-test",
            )
            engine = SelfHealingEngine(
                selector_repo=db.selector_repo,
                quarantine_repo=db.quarantine_repo,
                memory_replayer=SelectorMemoryReplayer(
                    selector_repo=db.selector_repo,
                    spec_loader=parse_selector_yaml,
                    validator=validator,
                    fixture_runner=fixture_runner,
                ),
                spec_loader=parse_selector_yaml,
                validator=validator,
                fixture_runner=fixture_runner,
                repairer=repairer,
                clock=lambda: NOW,
            )
            outcome = engine.heal_batch(
                batch=batch,
                parser=StaticHtmlParser(),
                source=source,
                current_spec=parse_selector_yaml(_ANCHOR_BROKEN_YAML),
                current_spec_yaml=_ANCHOR_BROKEN_YAML,
                contract=contract,
                fixture_cases=(),
                source_verification=source_verification,
            )
    return outcome, captured_prompts


def test_hotfix_bug1_anchor_sanity_failure_retries_and_activates_on_attempt2(
    tmp_path: Path,
) -> None:
    source, contract, batch, verification, app_cfg = _setup_anchor_retry_case(tmp_path)
    outcome, prompts = _run_anchor_retry_engine(
        app_cfg,
        source,
        contract,
        batch,
        proposals=[_ANCHOR_BAD_PRICE_1_YAML, _ANCHOR_GOOD_PRICE_YAML],
        source_verification=verification,
    )

    assert outcome.status == "healed_by_llm"
    assert outcome.activated is True
    assert outcome.attempts_used == 2
    assert len(prompts) == 2

    attempt2_prompt = prompts[1]
    assert "[anchor_sanity_failed]" in attempt2_prompt
    assert "numeric field 'price'" in attempt2_prompt
    assert "In Stock" in attempt2_prompt
    assert "legacy golden fixtures failed" not in attempt2_prompt
    assert "CSS comma union" not in attempt2_prompt


def test_hotfix_bug1_anchor_sanity_exhausts_3_attempts_into_inactive_draft_and_handles_repeat(
    tmp_path: Path,
) -> None:
    source, contract, batch, verification, app_cfg = _setup_anchor_retry_case(tmp_path)
    outcome, prompts = _run_anchor_retry_engine(
        app_cfg,
        source,
        contract,
        batch,
        # Attempt 2 repeats Attempt 1 verbatim; Attempt 3 tries another non-numeric price selector
        proposals=[_ANCHOR_BAD_PRICE_1_YAML, _ANCHOR_BAD_PRICE_1_YAML, _ANCHOR_BAD_PRICE_2_YAML],
        source_verification=verification,
    )

    assert outcome.status == "needs_human_review"
    assert outcome.activated is False
    assert outcome.attempts_used == 3
    assert outcome.draft_record is not None
    assert outcome.draft_record.is_active is False
    assert len(prompts) == 3
    assert "[anchor_sanity_failed]" in prompts[1]
    assert "[duplicate_proposal]" in prompts[2]


def test_hotfix_bug1_no_fixtures_and_no_source_verification_still_breaks_after_attempt1(
    tmp_path: Path,
) -> None:
    source, contract, batch, _, app_cfg = _setup_anchor_retry_case(tmp_path)
    outcome, prompts = _run_anchor_retry_engine(
        app_cfg,
        source,
        contract,
        batch,
        proposals=[_ANCHOR_GOOD_PRICE_YAML, _ANCHOR_BAD_PRICE_1_YAML],
        source_verification=None,
    )

    assert outcome.status == "needs_human_review"
    assert outcome.activated is False
    assert outcome.attempts_used == 1
    assert outcome.draft_record is not None
    assert outcome.draft_record.is_active is False
    assert len(prompts) == 1


def test_hotfix_bug2_skipped_byok_unconfigured_does_not_poison_cooldown(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _, app_cfg = _write_sqlite_workspace(
        tmp_path,
        selector_yaml=_BROKEN_SHOP_SELECTOR,
        auto_heal=AutoHealMode.FULL,
    )
    repaired_yaml = _BROKEN_SHOP_SELECTOR.replace(
        "article.old-broken-card", "section.product-tile"
    )
    monkeypatch.setattr(
        "faramir.interfaces.bootstrap.DeterministicStructuralSynthesizer.synthesize",
        lambda self, **kwargs: (),
    )
    llm_calls = 0

    def _fake_post(self: httpx.Client, url: str, **kwargs: Any) -> httpx.Response:
        nonlocal llm_calls
        llm_calls += 1
        return _chat_response(
            json.dumps({"proposed_yaml": repaired_yaml, "rationale": "Recovered after key added"})
        )

    monkeypatch.setattr(httpx.Client, "post", _fake_post)
    memory_dir = tmp_path / "memory"

    # Run 1: cloud URL + model WITHOUT API key -> skipped_byok_unconfigured, zero cooldown poison
    no_key_env = {
        "FARAMIR_LLM_BASE_URL": "https://api.openai.com/v1",
        "FARAMIR_LLM_MODEL": "gpt-4o-mini",
    }
    with build_container(app_cfg, memory_dir=memory_dir, config_dir=tmp_path) as c1:
        ensure_migrations_applied(c1.pool)
        seed_source_selectors(c1)
        c1.fetcher = _StubFetcher(_DRIFTED_SHOP_HTML)
        run1 = run_single_source(c1, app_cfg.sources[0], environ=no_key_env)

    assert llm_calls == 0
    assert run1.status == RunStatus.QUARANTINED
    assert run1.run_meta["auto_heal_status"] == "skipped_byok_unconfigured"
    pb1 = FileSiteMemoryStore(memory_dir).load("shop.example.com")
    assert pb1 is None or "shop-catalog" not in pb1.auto_heal_attempts

    # Run 2: immediately add API key -> Tier 2 runs immediately (not skipped_cooldown) and heals
    with_key_env = {**no_key_env, "FARAMIR_LLM_API_KEY": "sk-now-configured"}
    with build_container(app_cfg, memory_dir=memory_dir, config_dir=tmp_path) as c2:
        c2.fetcher = _StubFetcher(_DRIFTED_SHOP_HTML)
        run2 = run_single_source(c2, app_cfg.sources[0], environ=with_key_env)

    assert llm_calls == 1
    assert run2.status == RunStatus.SUCCEEDED
    assert run2.run_meta["auto_heal_status"] == "healed_by_llm"
    assert run2.run_meta["auto_heal_activated"] is True
    assert run2.run_meta["auto_heal_items_recovered"] == 3


def test_hotfix_bug2_skipped_deadline_does_not_poison_cooldown(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _, app_cfg = _write_sqlite_workspace(
        tmp_path,
        selector_yaml=_BROKEN_SHOP_SELECTOR,
        auto_heal=AutoHealMode.FULL,
    )
    repaired_yaml = _BROKEN_SHOP_SELECTOR.replace(
        "article.old-broken-card", "section.product-tile"
    )
    monkeypatch.setattr(
        "faramir.interfaces.bootstrap.DeterministicStructuralSynthesizer.synthesize",
        lambda self, **kwargs: (),
    )
    llm_calls = 0

    def _fake_post(self: httpx.Client, url: str, **kwargs: Any) -> httpx.Response:
        nonlocal llm_calls
        llm_calls += 1
        return _chat_response(
            json.dumps({"proposed_yaml": repaired_yaml, "rationale": "Recovered with full budget"})
        )

    monkeypatch.setattr(httpx.Client, "post", _fake_post)
    byok_env = {
        "FARAMIR_LLM_BASE_URL": "https://api.openai.com/v1",
        "FARAMIR_LLM_MODEL": "gpt-4o-mini",
        "FARAMIR_LLM_API_KEY": "sk-deadline-test",
    }
    memory_dir = tmp_path / "memory"

    # Run 1: tight deadline (<5s remaining) -> skipped_deadline, zero cooldown poison
    with build_container(app_cfg, memory_dir=memory_dir, config_dir=tmp_path) as c1:
        ensure_migrations_applied(c1.pool)
        seed_source_selectors(c1)
        c1.fetcher = _StubFetcher(_DRIFTED_SHOP_HTML)
        run1 = run_single_source(
            c1,
            app_cfg.sources[0],
            environ=byok_env,
            deadline_monotonic=time.monotonic() + 1.0,
        )

    assert llm_calls == 0
    assert run1.status == RunStatus.QUARANTINED
    assert run1.run_meta["auto_heal_status"] == "skipped_deadline"
    pb1 = FileSiteMemoryStore(memory_dir).load("shop.example.com")
    assert pb1 is None or "shop-catalog" not in pb1.auto_heal_attempts

    # Run 2: immediately retry with sufficient deadline -> Tier 2 runs immediately and heals
    with build_container(app_cfg, memory_dir=memory_dir, config_dir=tmp_path) as c2:
        c2.fetcher = _StubFetcher(_DRIFTED_SHOP_HTML)
        run2 = run_single_source(
            c2,
            app_cfg.sources[0],
            environ=byok_env,
            deadline_monotonic=time.monotonic() + 60.0,
        )

    assert llm_calls == 1
    assert run2.status == RunStatus.SUCCEEDED
    assert run2.run_meta["auto_heal_status"] == "healed_by_llm"
    assert run2.run_meta["auto_heal_activated"] is True
    assert run2.run_meta["auto_heal_items_recovered"] == 3


def test_hotfix_bug2_non_consuming_skips_preserve_prior_failed_spec_hash_and_count(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _, app_cfg = _write_sqlite_workspace(
        tmp_path,
        selector_yaml=_BROKEN_SHOP_SELECTOR,
        auto_heal=AutoHealMode.FULL,
    )
    monkeypatch.setattr(
        "faramir.interfaces.bootstrap.DeterministicStructuralSynthesizer.synthesize",
        lambda self, **kwargs: (),
    )
    memory_dir = tmp_path / "memory"
    source = app_cfg.sources[0]

    # Seed a genuine prior failed_spec_hash = H (older than 24h so inline auto-heal executes)
    prior_ts = datetime.now(UTC) - timedelta(hours=30)
    with build_container(app_cfg, memory_dir=memory_dir, config_dir=tmp_path) as seed_c:
        ensure_migrations_applied(seed_c.pool)
        seeded_sel = seed_source_selectors(seed_c)["shop-catalog"]
        prior_hash = seeded_sel.spec_hash
        seeded_record = AutoHealAttemptRecord(
            spec_hash=prior_hash,
            attempt_timestamps=(prior_ts,),
            failed_spec_hash=prior_hash,
            last_attempt_at=prior_ts,
            last_status="unhealed",
        )
        _save_auto_heal_record(seed_c, source, seeded_record)

        # Direct no-op guard check on _save_auto_heal_record for both non-consuming statuses
        _save_auto_heal_record(seed_c, source, None, auto_heal_status="skipped_deadline")
        _save_auto_heal_record(seed_c, source, None, auto_heal_status="skipped_byok_unconfigured")

        # 1) Trigger live skipped_deadline run via run_single_source
        seed_c.fetcher = _StubFetcher(_DRIFTED_SHOP_HTML)
        run_deadline = run_single_source(
            seed_c,
            source,
            environ={
                "FARAMIR_LLM_BASE_URL": "https://api.openai.com/v1",
                "FARAMIR_LLM_MODEL": "gpt-4o-mini",
                "FARAMIR_LLM_API_KEY": "sk-key",
            },
            deadline_monotonic=time.monotonic() + 1.0,
        )
        assert run_deadline.run_meta["auto_heal_status"] == "skipped_deadline"

        # 2) Trigger live skipped_byok_unconfigured run via run_single_source
        run_byok = run_single_source(
            seed_c,
            source,
            environ={
                "FARAMIR_LLM_BASE_URL": "https://api.openai.com/v1",
                "FARAMIR_LLM_MODEL": "gpt-4o-mini",
            },
        )
        assert run_byok.run_meta["auto_heal_status"] == "skipped_byok_unconfigured"

    # Prior failed_spec_hash and attempt count must be strictly preserved (no wipe, no increment)
    pb = FileSiteMemoryStore(memory_dir).load("shop.example.com")
    assert pb is not None
    preserved = pb.auto_heal_attempts["shop-catalog"]
    assert preserved.failed_spec_hash == prior_hash
    assert len(preserved.attempt_timestamps) == 1
    assert preserved.last_status == "unhealed"

    # Pure domain update_auto_heal_attempt also preserves the record verbatim
    for status in ("skipped_deadline", "skipped_byok_unconfigured", "skipped_interstitial"):
        unchanged = update_auto_heal_attempt(
            preserved,
            broken_spec_hash=prior_hash,
            outcome_status=status,
            activated=False,
            now=datetime.now(UTC),
        )
        assert unchanged == preserved
