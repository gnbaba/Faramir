from __future__ import annotations

import asyncio
import concurrent.futures
import email.utils
import io
import json
import logging
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from urllib.parse import quote
from uuid import uuid4

import httpx
import pytest
from dotenv import dotenv_values
from textual.widgets import Input, Select, Static
from typer.testing import CliRunner

from faramir.connectors.static_html import StaticHtmlParser
from faramir.domain import (
    ContractViolation,
    DataContract,
    FieldRule,
    LlmProviderPreset,
    QuarantinedBatch,
    SelectorConfig,
    SelectorVersionRecord,
    SourceConfig,
    VolumeRule,
    api_key_fingerprint,
    detect_key_provider_mismatch,
    mask_api_key,
    scrub_secrets,
)
from faramir.domain.cancellation import CancellationToken
from faramir.domain.enums import (
    ConnectorTier,
    ConnectorType,
    ExpectedFieldType,
    LlmErrorCategory,
    ParserEngine,
    QuarantineStatus,
    SelectorOrigin,
)
from faramir.domain.exceptions import (
    JobCancelledError,
    LlmPermanentError,
    LlmTransientError,
)
from faramir.domain.healing import FailureReport, LlmProbeResult, RepairProposal
from faramir.domain.selectors import FieldSelector
from faramir.harness.fixture_runner import GoldenFixtureRunner
from faramir.harness.validator import DataContractValidator
from faramir.healing.loop import SelfHealingEngine
from faramir.healing.memory import SelectorMemoryReplayer
from faramir.infrastructure.config import (
    AppConfig,
    detect_llm_env_shadowing,
    load_app_config,
    load_dotenv_if_present,
    parse_selector_yaml,
    set_inherited_os_llm_env_for_test,
)
from faramir.infrastructure.db.sqlite import SqliteDatabase, run_sqlite_migrations
from faramir.infrastructure.llm import (
    LlmBudgetAndCircuitGuard,
    OpenAICompatibleRepairer,
    RateLimitSnapshot,
    probe_llm_endpoint,
)
from faramir.infrastructure.llm.openai_repairer import _parse_retry_after_seconds
from faramir.interfaces import cli as cli_mod
from faramir.interfaces.bootstrap import save_llm_env_settings
from faramir.interfaces.cli import app
from faramir.interfaces.console import LlmStatusView, render_llm_status
from faramir.interfaces.doctor import run_doctor
from faramir.interfaces.tui.app import FaramirTuiApp
from faramir.interfaces.tui.llm_modal import LlmSettingsModal

_REPO_ROOT = Path(__file__).resolve().parents[2]
_SQLITE_MIGRATIONS = _REPO_ROOT / "migrations" / "sqlite"

_SAMPLE_HTML = """
<html><body>
  <article class="new-card">
    <h2><a href="https://example.com/item-1">First Item</a></h2>
    <p class="body">Body text one</p>
  </article>
  <article class="new-card">
    <h2><a href="https://example.com/item-2">Second Item</a></h2>
    <p class="body">Body text two</p>
  </article>
</body></html>
""".strip()

_BROKEN_SPEC_YAML = """
version: "1.0.0"
connector_type: static_html
tier: 2
engine: parsel_html
item_selector: "css:article.old-card"
fields:
  title:
    expr: ["css:h2 a::text"]
    transform: strip
  canonical_url:
    expr: ["css:h2 a::attr(href)"]
    transform: resolve_relative_url
  body:
    expr: ["css:p.body::text"]
    transform: strip
""".strip()

_FIXED_SPEC_YAML = """
version: "1.0.0"
connector_type: static_html
tier: 2
engine: parsel_html
item_selector: "css:article.old-card, article.new-card"
fields:
  title:
    expr: ["css:h2 a::text"]
    transform: strip
  canonical_url:
    expr: ["css:h2 a::attr(href)"]
    transform: resolve_relative_url
  body:
    expr: ["css:p.body::text"]
    transform: strip
""".strip()


class _InMemorySelectorRepo:
    def __init__(self, initial: SelectorVersionRecord) -> None:
        self._records: list[SelectorVersionRecord] = [initial]

    def get_active(self, source_id: str) -> SelectorVersionRecord | None:
        for rec in reversed(self._records):
            if rec.source_id == source_id and rec.is_active:
                return rec
        return None

    def list_history(self, source_id: str, limit: int = 10) -> list[SelectorVersionRecord]:
        return [r for r in reversed(self._records) if r.source_id == source_id][:limit]

    def seed_from_yaml(
        self, record: SelectorVersionRecord, *, force_activate: bool = False
    ) -> SelectorVersionRecord:
        self._records.append(record)
        return record

    def save_version(
        self, record: SelectorVersionRecord, *, activate: bool = False
    ) -> SelectorVersionRecord:
        saved = record.model_copy(update={"is_active": activate})
        self._records.append(saved)
        return saved


class _InMemoryQuarantineRepo:
    def __init__(self) -> None:
        self.resolved: list[tuple[Any, QuarantineStatus]] = []

    def save_batch(self, batch: QuarantinedBatch) -> None:
        return None

    def list_pending(self, source_id: str | None = None) -> list[QuarantinedBatch]:
        return []

    def list_by_status(
        self,
        status: QuarantineStatus,
        source_id: str | None = None,
        limit: int = 100,
    ) -> list[QuarantinedBatch]:
        return []

    def mark_resolved(self, batch_id: Any, status: QuarantineStatus) -> None:
        self.resolved.append((batch_id, status))

    def count_pending_by_source(self, source_id: str | None = None) -> dict[str, int]:
        return {}


def _make_source(source_id: str = "demo-site") -> SourceConfig:
    return SourceConfig(
        source_id=source_id,
        connector_type=ConnectorType.STATIC_HTML,
        base_url="https://example.com/list",
    )


def _make_contract(source_id: str = "demo-site") -> DataContract:
    return DataContract(
        source_id=source_id,
        field_rules=(
            FieldRule(
                field_name="title",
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
        ),
        volume_rule=VolumeRule(window_days=7, min_baseline_runs=3, min_ratio_to_baseline=0.25),
    )


def _make_batch(source_id: str = "demo-site") -> QuarantinedBatch:
    return QuarantinedBatch(
        batch_id=uuid4(),
        run_id=uuid4(),
        source_id=source_id,
        selector_version="1.0.0",
        status=QuarantineStatus.PENDING_REVIEW,
        item_count=0,
        violations=(ContractViolation(rule_name="min_items", message="0 items"),),
        source_url="https://example.com/list",
        content_type="text/html; charset=utf-8",
        raw_payload=_SAMPLE_HTML,
        dom_snippet=_SAMPLE_HTML,
        created_at=datetime.now(UTC),
    )


def _make_failure_report(source_id: str = "demo-site") -> FailureReport:
    return FailureReport(
        source_id=source_id,
        run_id=uuid4(),
        selector_version="1.0.0",
        attempt_number=1,
        violations=(ContractViolation(rule_name="min_items", message="0 items"),),
        source_url="https://example.com/list",
        content_type="text/html",
        dom_snippet=_SAMPLE_HTML,
    )


def _make_spec() -> SelectorConfig:
    return SelectorConfig(
        version="1.0.0",
        connector_type=ConnectorType.STATIC_HTML,
        tier=ConnectorTier.STATIC_HTML,
        engine=ParserEngine.PARSEL_HTML,
        item_selector="css:article.old-card",
        fields={
            "title": FieldSelector(expr=("css:h2 a::text",)),
            "canonical_url": FieldSelector(expr=("css:h2 a::attr(href)",)),
        },
    )


def _write_sqlite_workspace(tmp_path: Path) -> tuple[Path, AppConfig, Path]:
    db_path = tmp_path / "faramir.db"
    config_path = tmp_path / "config.yaml"
    config_path.write_text(
        f"database_url: sqlite:///{db_path.as_posix()}\n"
        "sources:\n"
        "  - source_id: hn-demo\n"
        "    connector_type: hacker_news\n"
        "    base_url: https://hn.algolia.com/api/v1/search_by_date\n",
        encoding="utf-8",
    )
    with SqliteDatabase(f"sqlite:///{db_path.as_posix()}") as db:
        run_sqlite_migrations(db, _SQLITE_MIGRATIONS)
    return config_path, load_app_config(config_path), db_path


async def _settle_workers(pilot: Any, app_inst: FaramirTuiApp, max_ticks: int = 80) -> None:
    for _ in range(max_ticks):
        await pilot.pause(0.05)
        if not list(app_inst.workers):
            await pilot.pause(0.05)
            return


# --- Workstream 1: Secret Masking, Fingerprinting, Mismatch & Scrubbing ---


def test_mask_fingerprint_mismatch_and_scrub_secrets_cover_all_prefixes() -> None:
    assert mask_api_key(None) == "(not set)"
    assert mask_api_key("") == "(not set)"
    assert mask_api_key("   ") == "(not set)"
    assert mask_api_key("short123") == "***"
    assert mask_api_key("sk-or-v1-12345678909a2b") == "sk-or...9a2b"
    assert mask_api_key("123456789") == "1234...6789"

    assert api_key_fingerprint(None) == ""
    assert api_key_fingerprint("  ") == ""
    fp1 = api_key_fingerprint("sk-test-key-alpha")
    fp2 = api_key_fingerprint("sk-test-key-beta")
    assert len(fp1) == 16
    assert fp1 == api_key_fingerprint("  sk-test-key-alpha  ")
    assert fp1 != fp2
    assert "sk-test" not in fp1

    # Provider-mismatch checks
    assert detect_key_provider_mismatch("nvapi-123456", "https://api.openai.com/v1") is not None
    assert detect_key_provider_mismatch("sk-or-v1-123456", "https://api.openai.com/v1") is not None
    assert (
        detect_key_provider_mismatch("AIzaSySecretKey", "https://api.groq.com/openai/v1")
        is not None
    )
    assert detect_key_provider_mismatch("gsk_secret123", "https://api.deepseek.com") is not None
    assert detect_key_provider_mismatch("sk-ant-secret123", "https://api.openai.com/v1") is not None
    assert detect_key_provider_mismatch("xai-secret123", "https://api.openai.com/v1") is not None
    assert detect_key_provider_mismatch("pplx-secret123", "https://api.openai.com/v1") is not None
    assert detect_key_provider_mismatch("hf_secret123", "https://api.openai.com/v1") is not None

    # Compatible + local/custom proxy hosts produce zero false warnings
    assert (
        detect_key_provider_mismatch("nvapi-123456", "https://integrate.api.nvidia.com/v1")
        is None
    )
    assert detect_key_provider_mismatch("sk-or-v1-123456", "https://openrouter.ai/api/v1") is None
    assert detect_key_provider_mismatch("nvapi-123456", "http://localhost:11434/v1") is None
    assert detect_key_provider_mismatch("nvapi-123456", "http://127.0.0.1:8080/v1") is None
    assert detect_key_provider_mismatch("nvapi-123456", "https://litellm.internal.corp/v1") is None

    # Scrub all credential token prefixes + exact + URL-encoded active secrets
    active = "custom+key/secret=9999"
    sample = (
        f"Auth failed: Bearer tok_xyz123 sk-abc12345 sk-ant-ant123 sk-or-v1-or123 "
        f"nvapi-nv123 ghp_ghp123 gho_gho123 AIzaSyFakeKey gsk_groq123 xai-xai123 "
        f"pplx-pplx123 csk-csk123 hf_hf123 raw={active} enc={quote(active, safe='')}"
    )
    scrubbed = scrub_secrets(sample, active_secrets=(active,))
    for leak in (
        "tok_xyz123",
        "sk-abc12345",
        "sk-ant-ant123",
        "sk-or-v1-or123",
        "nvapi-nv123",
        "ghp_ghp123",
        "gho_gho123",
        "AIzaSyFakeKey",
        "gsk_groq123",
        "xai-xai123",
        "pplx-pplx123",
        "csk-csk123",
        "hf_hf123",
        active,
        quote(active, safe=""),
    ):
        assert leak not in scrubbed
    assert "[REDACTED]" in scrubbed
    # UI help placeholder must not be falsely mangled
    assert scrub_secrets("API Key (sk-... or leave blank)") == "API Key (sk-... or leave blank)"
    preset = LlmProviderPreset(key="t", label="T", base_url="", default_model="m")
    assert preset.default_model == "m"


# --- Workstream 2: Billing/Quota Classification, Retry-After, Breaker & Daily Ledger ---


@pytest.mark.parametrize(
    ("status_code", "body"),
    [
        (402, {"error": {"message": "Payment required: out of credits"}}),
        (
            429,
            {"error": {"code": "insufficient_quota", "message": "You exceeded your current quota"}},
        ),
        (429, {"error": {"message": "Your credit balance is too low to access the API"}}),
        (429, {"error": {"message": "billing_hard_limit reached on account"}}),
    ],
)
def test_quota_and_billing_errors_are_permanent_zero_retry_and_trip_breaker(
    tmp_path: Path,
    status_code: int,
    body: dict[str, Any],
) -> None:
    calls = 0
    secret = "sk-test-secret-999988887777"
    usage_path = tmp_path / "memory" / ".llm_usage.json"
    guard = LlmBudgetAndCircuitGuard(usage_path)

    def _handler(_req: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(status_code, json=body)

    spec = parse_selector_yaml(_BROKEN_SPEC_YAML)
    sel_repo = _InMemorySelectorRepo(
        SelectorVersionRecord.from_spec(
            source_id="demo-site",
            spec=spec,
            spec_yaml=_BROKEN_SPEC_YAML,
            created_by=SelectorOrigin.GIT_SEED,
        )
    )
    q_repo = _InMemoryQuarantineRepo()
    validator = DataContractValidator()
    fixture_runner = GoldenFixtureRunner(validator=validator)
    replayer = SelectorMemoryReplayer(
        selector_repo=sel_repo,
        spec_loader=parse_selector_yaml,
        validator=validator,
        fixture_runner=fixture_runner,
    )

    with httpx.Client(transport=httpx.MockTransport(_handler)) as client:
        repairer = OpenAICompatibleRepairer(
            base_url="https://api.openai.com/v1",
            model="gpt-4o-mini",
            client=client,
            api_key=secret,
            guard=guard,
        )
        engine = SelfHealingEngine(
            selector_repo=sel_repo,
            quarantine_repo=q_repo,
            memory_replayer=replayer,
            spec_loader=parse_selector_yaml,
            validator=validator,
            fixture_runner=fixture_runner,
            repairer=repairer,
            sleep_fn=lambda _s: None,
        )
        outcome = engine.heal_batch(
            batch=_make_batch(),
            parser=StaticHtmlParser(),
            source=_make_source(),
            current_spec=spec,
            current_spec_yaml=_BROKEN_SPEC_YAML,
            contract=_make_contract(),
        )

    assert calls == 1  # zero retries!
    assert outcome.status == "unhealed"
    assert outcome.attempts_used == 1
    assert outcome.diagnostic is not None
    assert outcome.diagnostic.permanent is True
    assert outcome.diagnostic.category == LlmErrorCategory.QUOTA_EXHAUSTED
    assert guard.snapshot().breaker_tripped is True
    assert guard.snapshot().breaker_category == LlmErrorCategory.QUOTA_EXHAUSTED
    assert secret not in usage_path.read_text(encoding="utf-8")


def test_transient_429_retry_after_numeric_http_date_and_cancel_aware_sleep() -> None:
    # 1. Numeric and RFC 7231 HTTP-date Retry-After clamping to [0.5, 30.0]
    now = datetime(2026, 12, 28, 12, 0, 0, tzinfo=UTC)
    assert _parse_retry_after_seconds(httpx.Headers({"Retry-After": "3"}), now=now) == 3.0
    assert _parse_retry_after_seconds(httpx.Headers({"Retry-After": "0.1"}), now=now) == 0.5
    assert _parse_retry_after_seconds(httpx.Headers({"Retry-After": "120"}), now=now) == 30.0
    future_date = email.utils.format_datetime(now + timedelta(seconds=7), usegmt=True)
    parsed_future = _parse_retry_after_seconds(
        httpx.Headers({"Retry-After": future_date}), now=now
    )
    assert parsed_future == pytest.approx(7.0, abs=0.2)
    far_future = email.utils.format_datetime(now + timedelta(seconds=600), usegmt=True)
    assert _parse_retry_after_seconds(httpx.Headers({"Retry-After": far_future}), now=now) == 30.0

    # 2. Repairer returns Retry-After -> SelfHealingEngine sleeps exact clamped backoff & recovers
    attempts = 0

    def _retry_handler(_req: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            return httpx.Response(
                429,
                headers={"Retry-After": "3"},
                json={"error": {"message": "slow down"}},
            )
        if attempts == 2:
            return httpx.Response(429, json={"error": {"message": "rate limit without header"}})
        return httpx.Response(
            200,
            json={
                "choices": [
                    {
                        "finish_reason": "stop",
                        "message": {
                            "content": json.dumps(
                                {"proposed_yaml": _FIXED_SPEC_YAML, "rationale": "fixed"}
                            )
                        },
                    }
                ],
                "usage": {"prompt_tokens": 100, "completion_tokens": 50, "total_tokens": 150},
            },
        )

    sleeps: list[float] = []
    spec = parse_selector_yaml(_BROKEN_SPEC_YAML)
    sel_repo = _InMemorySelectorRepo(
        SelectorVersionRecord.from_spec(
            source_id="demo-site",
            spec=spec,
            spec_yaml=_BROKEN_SPEC_YAML,
            created_by=SelectorOrigin.GIT_SEED,
        )
    )
    validator = DataContractValidator()
    fixture_runner = GoldenFixtureRunner(validator=validator)
    replayer = SelectorMemoryReplayer(
        selector_repo=sel_repo,
        spec_loader=parse_selector_yaml,
        validator=validator,
        fixture_runner=fixture_runner,
    )

    with httpx.Client(transport=httpx.MockTransport(_retry_handler)) as client:
        repairer = OpenAICompatibleRepairer(
            base_url="https://api.openai.com/v1",
            model="gpt-4o-mini",
            client=client,
            api_key="sk-retry-test",
        )
        engine = SelfHealingEngine(
            selector_repo=sel_repo,
            quarantine_repo=_InMemoryQuarantineRepo(),
            memory_replayer=replayer,
            spec_loader=parse_selector_yaml,
            validator=validator,
            fixture_runner=fixture_runner,
            repairer=repairer,
            sleep_fn=sleeps.append,
        )
        outcome = engine.heal_batch(
            batch=_make_batch(),
            parser=StaticHtmlParser(),
            source=_make_source(),
            current_spec=spec,
            current_spec_yaml=_BROKEN_SPEC_YAML,
            contract=_make_contract(),
        )

    assert attempts == 3
    assert sleeps == [3.0, 2.0]  # Retry-After: 3 on attempt 1, exponential 2.0s on attempt 2
    assert outcome.status in {"healed_by_llm", "needs_human_review"}

    # 3. Cancel token interrupts mid-sleep in 0.1s slices immediately
    token = CancellationToken()
    slice_sleeps: list[float] = []

    def _cancelling_sleep(dt: float) -> None:
        slice_sleeps.append(dt)
        if len(slice_sleeps) == 2:
            token.cancel()

    class _AlwaysRateLimitedRepairer:
        def propose_repair(self, *_a: Any, **_kw: Any) -> RepairProposal | None:
            raise LlmTransientError(
                LlmErrorCategory.RATE_LIMITED,
                status_code=429,
                retry_after_seconds=10.0,
                action_hint="rate limited",
            )

    cancel_engine = SelfHealingEngine(
        selector_repo=sel_repo,
        quarantine_repo=_InMemoryQuarantineRepo(),
        memory_replayer=replayer,
        spec_loader=parse_selector_yaml,
        validator=validator,
        fixture_runner=fixture_runner,
        repairer=_AlwaysRateLimitedRepairer(),
        sleep_fn=_cancelling_sleep,
    )
    with pytest.raises(JobCancelledError):
        cancel_engine.heal_batch(
            batch=_make_batch(),
            parser=StaticHtmlParser(),
            source=_make_source(),
            current_spec=spec,
            current_spec_yaml=_BROKEN_SPEC_YAML,
            contract=_make_contract(),
            cancel_token=token,
        )
    assert len(slice_sleeps) == 2
    assert all(pytest.approx(0.1) == s for s in slice_sleeps)


def test_persistent_circuit_breaker_blocks_sources_2_to_5_and_auto_resets_on_key_rotation(
    tmp_path: Path,
) -> None:
    usage_path = tmp_path / "memory" / ".llm_usage.json"
    key_a = "sk-key-alpha-111122223333"
    key_b = "sk-key-beta-444455556666"
    http_calls: list[str] = []

    def _handler(req: httpx.Request) -> httpx.Response:
        auth = req.headers.get("authorization", "")
        http_calls.append(auth)
        if key_a in auth:
            return httpx.Response(401, json={"error": {"message": f"Invalid key {key_a}"}})
        return httpx.Response(
            200,
            json={
                "choices": [
                    {
                        "finish_reason": "stop",
                        "message": {
                            "content": json.dumps(
                                {"proposed_yaml": _FIXED_SPEC_YAML, "rationale": "healed"}
                            )
                        },
                    }
                ],
                "usage": {"prompt_tokens": 50, "completion_tokens": 25, "total_tokens": 75},
            },
        )

    with httpx.Client(transport=httpx.MockTransport(_handler)) as client:
        # Source #1 trips breaker on 401
        guard1 = LlmBudgetAndCircuitGuard(usage_path)
        rep1 = OpenAICompatibleRepairer(
            base_url="https://api.openai.com/v1",
            model="gpt-4o-mini",
            client=client,
            api_key=key_a,
            guard=guard1,
        )
        with pytest.raises(LlmPermanentError) as exc1:
            rep1.propose_repair(_make_failure_report("source-1"), _make_spec())
        assert exc1.value.category == LlmErrorCategory.AUTH_FAILED
        assert len(http_calls) == 1

        # Sources #2..#5 (including fresh cross-run guard instances!) make 0 HTTP calls
        for idx in range(2, 6):
            fresh_guard = LlmBudgetAndCircuitGuard(usage_path)
            rep_next = OpenAICompatibleRepairer(
                base_url="https://api.openai.com/v1",
                model="gpt-4o-mini",
                client=client,
                api_key=key_a,
                guard=fresh_guard,
            )
            with pytest.raises(LlmPermanentError) as exc_next:
                rep_next.propose_repair(_make_failure_report(f"source-{idx}"), _make_spec())
            assert exc_next.value.category == LlmErrorCategory.AUTH_FAILED
            assert "circuit breaker open" in str(exc_next.value).lower()
        assert len(http_calls) == 1

        # Rotating to key_b auto-resets breaker and succeeds!
        rotated_guard = LlmBudgetAndCircuitGuard(usage_path)
        rep_rotated = OpenAICompatibleRepairer(
            base_url="https://api.openai.com/v1",
            model="gpt-4o-mini",
            client=client,
            api_key=key_b,
            guard=rotated_guard,
        )
        proposal = rep_rotated.propose_repair(_make_failure_report("source-6"), _make_spec())
        assert proposal is not None
        assert len(http_calls) == 2
        assert rotated_guard.snapshot().breaker_tripped is False

    raw_usage = usage_path.read_text(encoding="utf-8")
    assert key_a not in raw_usage
    assert key_b not in raw_usage


def test_daily_budget_ledger_warnings_rollover_corruption_concurrency_and_in_memory_mode(
    tmp_path: Path,
) -> None:
    # 1. In-memory mode (storage_path=None, e.g. zero-ceremony grab) writes ZERO files
    mem_guard = LlmBudgetAndCircuitGuard(None, max_daily_calls=5, max_daily_tokens=1000)
    warn = mem_guard.record_success(prompt_tokens=600, completion_tokens=250)
    assert warn is not None and "85%" in warn
    assert list(tmp_path.iterdir()) == []

    # 2. Persistent cap at 80% warning, 100% halt, and UTC day rollover
    current_time = [datetime(2026, 12, 28, 23, 55, 0, tzinfo=UTC)]
    usage_path = tmp_path / "memory" / ".llm_usage.json"
    guard = LlmBudgetAndCircuitGuard(
        usage_path,
        max_daily_calls=5,
        max_daily_tokens=1000,
        clock=lambda: current_time[0],
    )
    assert guard.record_success(prompt_tokens=100, completion_tokens=50) is None
    assert guard.record_success(prompt_tokens=100, completion_tokens=50) is None
    assert guard.record_success(prompt_tokens=100, completion_tokens=50) is None
    warn_80 = guard.record_success(prompt_tokens=100, completion_tokens=50)
    assert warn_80 is not None and "80%" in warn_80  # 4/5 calls
    warn_100 = guard.record_success(prompt_tokens=100, completion_tokens=50)
    assert warn_100 is not None and "100%" in warn_100  # 5/5 calls

    with pytest.raises(LlmPermanentError) as cap_exc:
        guard.check_before_call("fp-test")
    assert cap_exc.value.category == LlmErrorCategory.QUOTA_EXHAUSTED
    assert "Daily LLM heal budget reached" in str(cap_exc.value)

    # UTC day rolls over -> counters reset cleanly!
    current_time[0] = datetime(2026, 12, 29, 0, 1, 0, tzinfo=UTC)
    guard.check_before_call("fp-test")  # must not raise
    snap_next = guard.snapshot()
    assert snap_next.calls == 0
    assert snap_next.total_tokens == 0
    assert snap_next.date_utc == "2026-12-29"

    # 3. Corrupted JSON recovers fail-soft without crashing
    usage_path.write_text("{not valid json!!!", encoding="utf-8")
    recovered = guard.snapshot()
    assert recovered.calls == 0
    assert recovered.breaker_tripped is False
    guard.record_success(prompt_tokens=10, completion_tokens=5)
    assert guard.snapshot().calls == 1

    # 4. Concurrent multi-thread updates stay exact
    conc_path = tmp_path / "memory" / "conc.json"
    conc_guard = LlmBudgetAndCircuitGuard(conc_path, max_daily_calls=100, max_daily_tokens=100_000)

    def _worker(_i: int) -> None:
        conc_guard.record_success(prompt_tokens=10, completion_tokens=5)

    with concurrent.futures.ThreadPoolExecutor(max_workers=6) as pool:
        list(pool.map(_worker, range(18)))
    final_snap = conc_guard.snapshot()
    assert final_snap.calls == 18
    assert final_snap.total_tokens == 270


def test_rate_limit_low_warning_and_openrouter_auth_key_probe(
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    usage_path = tmp_path / "memory" / ".llm_usage.json"
    guard = LlmBudgetAndCircuitGuard(usage_path)
    secret = "sk-or-v1-secret-openrouter-9999"

    # 1. Low rate-limit header (<= 15%) on chat completion logs warning & persists in guard
    def _chat_handler(_req: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            headers={
                "x-ratelimit-remaining-requests": "10",
                "x-ratelimit-limit-requests": "100",
                "x-ratelimit-remaining-tokens": "5000",
                "x-ratelimit-limit-tokens": "50000",
            },
            json={
                "choices": [
                    {
                        "finish_reason": "stop",
                        "message": {
                            "content": json.dumps(
                                {"proposed_yaml": _FIXED_SPEC_YAML, "rationale": "ok"}
                            )
                        },
                    }
                ],
                "usage": {"prompt_tokens": 120, "completion_tokens": 80, "total_tokens": 200},
            },
        )

    with (
        caplog.at_level(logging.WARNING),
        httpx.Client(transport=httpx.MockTransport(_chat_handler)) as client,
    ):
        repairer = OpenAICompatibleRepairer(
            base_url="https://openrouter.ai/api/v1",
            model="openai/gpt-4o-mini",
            client=client,
            api_key=secret,
            guard=guard,
        )
        prop = repairer.propose_repair(_make_failure_report(), _make_spec())
    assert prop is not None
    assert "Provider rate limit low" in caplog.text
    snap = guard.snapshot()
    assert snap.last_rate_limit_warning is not None
    assert "10/100" in snap.last_rate_limit_warning

    # 2. OpenRouter /api/v1/auth/key credit readout + low-credit warning + fail-soft 500
    def _or_ok_handler(req: httpx.Request) -> httpx.Response:
        if req.url.path.endswith("/models"):
            return httpx.Response(
                200,
                headers={
                    "x-ratelimit-remaining-requests": "80",
                    "x-ratelimit-limit-requests": "100",
                },
                json={"data": [{"id": "openai/gpt-4o-mini"}]},
            )
        if req.url.path.endswith("/auth/key"):
            return httpx.Response(
                200,
                json={"data": {"limit": 10.0, "limit_remaining": 1.0, "usage": 9.0}},
            )
        return httpx.Response(404)

    with httpx.Client(transport=httpx.MockTransport(_or_ok_handler)) as client:
        probe = probe_llm_endpoint(
            "https://openrouter.ai/api/v1",
            "openai/gpt-4o-mini",
            secret,
            client=client,
            guard=guard,
        )
    assert probe.ok is True
    assert probe.credit_balance_usd == pytest.approx(1.0)
    assert probe.credit_limit_usd == pytest.approx(10.0)
    assert "$1.00/$10.00" in probe.message
    assert probe.warning is not None and "Low OpenRouter credits" in probe.warning
    assert secret not in probe.message

    # Fail-soft when /auth/key returns 500
    def _or_500_handler(req: httpx.Request) -> httpx.Response:
        if req.url.path.endswith("/models"):
            return httpx.Response(200, json={"data": [{"id": "openai/gpt-4o-mini"}]})
        return httpx.Response(500, text="internal error")

    with httpx.Client(transport=httpx.MockTransport(_or_500_handler)) as client:
        probe_soft = probe_llm_endpoint(
            "https://openrouter.ai/api/v1",
            "openai/gpt-4o-mini",
            secret,
            client=client,
        )
    assert probe_soft.ok is True
    assert probe_soft.credit_balance_usd is None
    rl_snap = RateLimitSnapshot(remaining_requests=10, limit_requests=100)
    assert rl_snap.low_quota_warning() is not None


# --- Workstream 3: .env Deduplication, OS Shadowing, TUI Modal, CLI & Secret Scrubbing ---


def test_save_llm_env_settings_deduplicates_keys_even_when_keeping_existing_key(
    tmp_path: Path,
) -> None:
    env_path = tmp_path / ".env"
    env_path.write_text(
        "# Unrelated setting\n"
        "CUSTOM_FLAG=keep_me\n"
        "# FARAMIR_LLM_API_KEY=\n"
        "FARAMIR_LLM_API_KEY='sk-stale-first-key'\n"
        "FARAMIR_LLM_API_KEY='sk-active-winning-key-1234'\n"
        "FARAMIR_LLM_BASE_URL='https://api.openai.com/v1'\n"
        "FARAMIR_LLM_MODEL='gpt-4o-mini'\n",
        encoding="utf-8",
    )

    save_llm_env_settings(
        env_path=env_path,
        base_url="https://api.openai.com/v1",
        model="gpt-4.1-mini",
        api_key=None,
        keep_existing_key=True,
    )

    lines = env_path.read_text(encoding="utf-8").splitlines()
    key_lines = [ln for ln in lines if "FARAMIR_LLM_API_KEY" in ln]
    assert len(key_lines) == 1
    parsed = dotenv_values(env_path)
    assert parsed["CUSTOM_FLAG"] == "keep_me"
    assert parsed["FARAMIR_LLM_MODEL"] == "gpt-4.1-mini"
    assert parsed["FARAMIR_LLM_API_KEY"] == "sk-active-winning-key-1234"


def test_accurate_os_env_shadowing_detection_in_config_doctor_and_cli(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cfg, _, _ = _write_sqlite_workspace(tmp_path)
    env_path = tmp_path / ".env"
    dotenv_secret = "sk-dotenv-secret-11112222"
    os_secret = "sk-os-env-secret-99998888"
    save_llm_env_settings(
        env_path=env_path,
        base_url="https://api.openai.com/v1",
        model="gpt-4o-mini",
        api_key=dotenv_secret,
    )

    # 1. Zero false positive when NO OS env inherited & load_dotenv_if_present populates os.environ
    monkeypatch.delenv("FARAMIR_LLM_API_KEY", raising=False)
    monkeypatch.delenv("FARAMIR_LLM_BASE_URL", raising=False)
    monkeypatch.delenv("FARAMIR_LLM_MODEL", raising=False)
    prev = set_inherited_os_llm_env_for_test({})
    try:
        load_dotenv_if_present(cfg)
        assert detect_llm_env_shadowing(env_path) == []
    finally:
        set_inherited_os_llm_env_for_test(prev)

    # 2. Real shadowing detected when inherited OS env sets FARAMIR_LLM_API_KEY
    assert detect_llm_env_shadowing(
        env_path,
        inherited_os_env={"FARAMIR_LLM_API_KEY": os_secret},
    ) == ["FARAMIR_LLM_API_KEY"]

    # 3. Doctor warns on OS shadowing without leaking raw secrets
    report = run_doctor(
        config=cfg,
        offline=True,
        environ={
            "FARAMIR_LLM_BASE_URL": "https://api.openai.com/v1",
            "FARAMIR_LLM_MODEL": "gpt-4o-mini",
            "FARAMIR_LLM_API_KEY": os_secret,
        },
    )
    llm_check = next(c for c in report.checks if c.name == "llm_byok")
    assert llm_check.status == "warn"
    assert "OS env shadows .env" in llm_check.summary
    assert os_secret not in llm_check.summary
    assert dotenv_secret not in llm_check.summary

    # 4. `faramir llm status --plain` surfaces OS shadowing without leaking secrets
    monkeypatch.setenv("FARAMIR_LLM_API_KEY", os_secret)
    monkeypatch.setenv("FARAMIR_LLM_BASE_URL", "https://api.openai.com/v1")
    monkeypatch.setenv("FARAMIR_LLM_MODEL", "gpt-4o-mini")
    prev2 = set_inherited_os_llm_env_for_test({"FARAMIR_LLM_API_KEY": os_secret})
    try:
        runner = CliRunner()
        res = runner.invoke(app, ["llm", "status", "--config", str(cfg), "--plain"])
        assert res.exit_code == 0, res.output
        assert "OS environment shadows .env" in res.output
        assert "source=os_env" in res.output
        assert os_secret not in res.output
        assert dotenv_secret not in res.output
    finally:
        set_inherited_os_llm_env_for_test(prev2)


def test_tui_llm_modal_confirmations_provider_switch_mismatch_cancel_and_scrubbing(
    tmp_path: Path,
) -> None:
    config_path, app_config, _ = _write_sqlite_workspace(tmp_path)
    env_path = tmp_path / ".env"
    original_key = "sk-original-secret-11112222"
    replacement_key = "sk-replacement-secret-33334444"
    save_llm_env_settings(
        env_path=env_path,
        base_url="https://api.openai.com/v1",
        model="gpt-4o-mini",
        api_key=original_key,
    )
    before_bytes = env_path.read_bytes()

    async def _run() -> None:
        tui = FaramirTuiApp(
            config_path=config_path,
            config=app_config,
            environ={
                "FARAMIR_LLM_BASE_URL": "https://api.openai.com/v1",
                "FARAMIR_LLM_MODEL": "gpt-4o-mini",
                "FARAMIR_LLM_API_KEY": original_key,
            },
            inherited_os_env={"FARAMIR_LLM_API_KEY": original_key},
        )
        async with tui.run_test(size=(130, 40), notifications=True) as pilot:
            await pilot.pause()

            # Secret scrubbing on TUI activity log & notifications
            tui._notify_safe(
                f"Healing failed: RuntimeError: leaked {original_key} and Bearer tok_999",
                severity="error",
            )
            await pilot.pause()
            activity = str(tui.query_one("#activity-log", Static).content)
            assert original_key not in activity
            assert "tok_999" not in activity
            assert "[REDACTED]" in activity

            # Open modal -> shows masked key preview + OS shadowing warning
            await pilot.press("k")
            await pilot.pause()
            assert isinstance(tui.screen, LlmSettingsModal)
            preview_text = str(tui.screen.query_one("#llm-key-preview", Static).content)
            assert mask_api_key(original_key) in preview_text
            assert original_key not in preview_text
            shadow_text = str(tui.screen.query_one("#llm-shadow-warning", Static).content)
            assert "FARAMIR_LLM_API_KEY" in shadow_text

            # Provider switch OpenAI -> OpenRouter updates model & refuses silent key carry-over
            provider_select: Select[str] = tui.screen.query_one("#llm-provider-select", Select)
            model_input = tui.screen.query_one("#llm-model-input", Input)
            key_input = tui.screen.query_one("#llm-api-key-input", Input)
            provider_select.value = "openrouter"
            await pilot.pause(0.25)
            assert model_input.value == "openai/gpt-4o-mini"
            await pilot.click("#btn-llm-save")
            await pilot.pause(0.25)
            assert isinstance(tui.screen, LlmSettingsModal)
            status_switch = str(tui.screen.query_one("#llm-status", Static).content)
            assert "Provider switched" in status_switch
            assert original_key not in status_switch
            assert env_path.read_bytes() == before_bytes

            # Key prefix mismatch warning (nvapi- against OpenRouter) requires 2nd click
            key_input.value = "nvapi-wrong-provider-key-9999"
            await pilot.pause(0.25)
            await pilot.click("#btn-llm-save")
            await pilot.pause(0.25)
            assert isinstance(tui.screen, LlmSettingsModal)
            status_mismatch = str(tui.screen.query_one("#llm-status", Static).content)
            assert "conflicts with host" in status_mismatch
            assert "nvapi-wrong-provider-key-9999" not in status_mismatch

            # Cancel mid-confirmation leaves .env byte-for-byte untouched
            await pilot.click("#btn-llm-cancel")
            await pilot.pause()
            assert not isinstance(tui.screen, LlmSettingsModal)
            assert env_path.read_bytes() == before_bytes

            # Re-open, enter replacement key on OpenAI -> 1st click warns, 2nd click saves!
            await pilot.press("k")
            await pilot.pause()
            assert isinstance(tui.screen, LlmSettingsModal)
            tui.screen.query_one("#llm-api-key-input", Input).value = replacement_key
            await pilot.pause(0.25)
            await pilot.click("#btn-llm-save")
            await pilot.pause(0.25)
            assert isinstance(tui.screen, LlmSettingsModal)
            status_overwrite = str(tui.screen.query_one("#llm-status", Static).content)
            assert "will be overwritten" in status_overwrite
            assert env_path.read_bytes() == before_bytes

            await pilot.click("#btn-llm-save")
            await _settle_workers(pilot, tui)
            assert not isinstance(tui.screen, LlmSettingsModal)
            assert dotenv_values(env_path)["FARAMIR_LLM_API_KEY"] == replacement_key

    asyncio.run(_run())


def test_cli_llm_set_status_test_clear_stdin_confirm_and_cp1252(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cfg, _, _ = _write_sqlite_workspace(tmp_path)
    env_path = tmp_path / ".env"
    usage_path = tmp_path / "memory" / ".llm_usage.json"
    secret_a = "sk-cli-secret-alpha-11112222"
    secret_b = "sk-cli-secret-beta-33334444"
    monkeypatch.delenv("FARAMIR_LLM_API_KEY", raising=False)
    monkeypatch.delenv("FARAMIR_LLM_BASE_URL", raising=False)
    monkeypatch.delenv("FARAMIR_LLM_MODEL", raising=False)
    prev = set_inherited_os_llm_env_for_test({})

    runner = CliRunner()
    try:
        # 1. Initial `faramir llm set --api-key-stdin` saves masked and never prints raw key
        res_set = runner.invoke(
            app,
            [
                "llm",
                "set",
                "--config",
                str(cfg),
                "--provider",
                "openai",
                "--api-key-stdin",
                "--yes",
            ],
            input=f"{secret_a}\n",
        )
        assert res_set.exit_code == 0, res_set.output
        assert secret_a not in res_set.output
        assert mask_api_key(secret_a) in res_set.output
        assert dotenv_values(env_path)["FARAMIR_LLM_API_KEY"] == secret_a

        # 2. Overwriting without --yes declined leaves .env untouched
        before = env_path.read_bytes()
        res_decline = runner.invoke(
            app,
            [
                "llm",
                "set",
                "--config",
                str(cfg),
                "--provider",
                "openai",
                "--api-key",
                secret_b,
            ],
            input="n\n",
        )
        assert res_decline.exit_code == 1
        assert secret_a not in res_decline.output
        assert secret_b not in res_decline.output
        assert env_path.read_bytes() == before

        # 3. Trip circuit breaker, then rotate via `--yes --test` -> resets breaker & passes!
        guard = LlmBudgetAndCircuitGuard(usage_path)
        guard.record_permanent_failure(
            LlmErrorCategory.QUOTA_EXHAUSTED,
            "HTTP 402 out of credits",
            api_key_fingerprint(secret_a),
        )
        assert guard.snapshot().breaker_tripped is True

        monkeypatch.setattr(
            cli_mod,
            "probe_llm_endpoint",
            lambda _u, _m, _k, guard=None: (
                guard.reset_circuit_breaker() if guard is not None else None,
                LlmProbeResult(
                    ok=True,
                    message="Connected ✓ (model found in catalog) [credits=$9.50/$10.00 remaining]",
                    model_found=True,
                    status_code=200,
                ),
            )[1],
        )
        res_rotate = runner.invoke(
            app,
            [
                "llm",
                "set",
                "--config",
                str(cfg),
                "--provider",
                "openai",
                "--api-key",
                secret_b,
                "--yes",
                "--test",
            ],
        )
        assert res_rotate.exit_code == 0, res_rotate.output
        assert secret_b not in res_rotate.output
        assert "Probe PASS" in res_rotate.output
        assert guard.snapshot().breaker_tripped is False

        # 4. `faramir llm test` failure exits 1 with classification
        monkeypatch.setattr(
            cli_mod,
            "probe_llm_endpoint",
            lambda _u, _m, _k, guard=None: LlmProbeResult(
                ok=False,
                message=f"API key rejected (HTTP 401): {secret_b}",
                status_code=401,
                category=LlmErrorCategory.AUTH_FAILED,
            ),
        )
        res_fail = runner.invoke(app, ["llm", "test", "--config", str(cfg)])
        assert res_fail.exit_code == 1
        assert "AUTH_FAILED" in res_fail.output
        assert secret_b not in res_fail.output

        # 5. `faramir llm clear` without --yes cancelled, with --yes clears & warns on OS override
        res_clear_cancel = runner.invoke(app, ["llm", "clear", "--config", str(cfg)], input="n\n")
        assert res_clear_cancel.exit_code == 1
        assert dotenv_values(env_path)["FARAMIR_LLM_API_KEY"] == secret_b

        set_inherited_os_llm_env_for_test({"FARAMIR_LLM_API_KEY": "sk-os-shadow-9999"})
        res_clear_ok = runner.invoke(app, ["llm", "clear", "--config", str(cfg), "--yes"])
        assert res_clear_ok.exit_code == 0, res_clear_ok.output
        assert "OS environment still shadows" in res_clear_ok.output
        assert "FARAMIR_LLM_API_KEY" not in dotenv_values(env_path)
    finally:
        set_inherited_os_llm_env_for_test(prev)

    # 6. CP1252-safe rendering of `render_llm_status`
    buf = io.StringIO()
    view = LlmStatusView(
        provider_label="OpenRouter ✓",
        base_url="https://openrouter.ai/api/v1",
        model="openai/gpt-4o-mini",
        model_tier="suggested",
        model_advisory="Fast JSON-friendly model — ready 🚀",
        masked_key="sk-or...9a2b",
        key_source=".env",
        env_path=str(env_path),
        shadowed_vars=("FARAMIR_LLM_API_KEY",),
        mismatch_warning=None,
        guard=LlmBudgetAndCircuitGuard(None).snapshot(),
    )
    from rich.console import Console

    cp_raw = io.BytesIO()
    cp_stream = io.TextIOWrapper(cp_raw, encoding="cp1252", errors="strict")
    render_llm_status(
        view,
        rich_enabled=True,
        console=Console(file=cp_stream, safe_box=True, no_color=True, highlight=False),
    )
    cp_stream.flush()
    cp_text = cp_raw.getvalue().decode("cp1252")
    cp_text.encode("cp1252", errors="strict")
    assert "sk-or...9a2b" in cp_text
    assert buf.getvalue() == ""
