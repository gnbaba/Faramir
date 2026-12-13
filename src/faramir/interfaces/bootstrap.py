from __future__ import annotations

import json
import logging
import math
import os
import tempfile
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from types import TracebackType
from typing import Protocol, runtime_checkable
from urllib.parse import urlsplit

import httpx

from faramir.connectors.registry import ConnectorRegistry, build_default_registry
from faramir.domain.contracts import DataContract
from faramir.domain.enums import ConnectorType, SelectorOrigin
from faramir.domain.models import ScrapeRun, SourceConfig
from faramir.domain.selectors import SelectorConfig, SelectorVersionRecord, build_versioned_id
from faramir.harness.fixture_runner import GoldenFixtureRunner
from faramir.harness.validator import DataContractValidator
from faramir.healing.loop import SelfHealingEngine
from faramir.healing.memory import FixtureCaseSpec, SelectorMemoryReplayer
from faramir.healing.replay import QuarantineReplayer
from faramir.infrastructure.alerts import LoggingAlertSink, WebhookAlertSink
from faramir.infrastructure.config import (
    AppConfig,
    load_app_config,
    load_data_contract,
    load_selector_config,
    parse_selector_yaml,
)
from faramir.infrastructure.db import (
    ConnectionPoolLike,
    PostgresCheckpointRepository,
    PostgresHttpCache,
    PostgresMentionRepository,
    PostgresQuarantineRepository,
    PostgresRunRepository,
    PostgresSelectorRepository,
    create_pool,
)
from faramir.infrastructure.http import (
    CompliantHttpFetcher,
    DomainRateLimiter,
    ProtegoRobotsPolicy,
)
from faramir.infrastructure.llm import OpenAICompatibleRepairer
from faramir.pipeline.deduplicator import TwoStageDeduplicator
from faramir.pipeline.normalizer import MentionNormalizer
from faramir.pipeline.orchestrator import PipelineOrchestrator
from faramir.pipeline.tagger import RuleBasedTagger, matches_source_keywords
from faramir.ports.fetching import Fetcher, HttpCache
from faramir.ports.quality import AlertSink
from faramir.ports.repositories import (
    CheckpointRepository,
    MentionRepository,
    QuarantineRepository,
    RunRepository,
    SelectorRepository,
)

logger = logging.getLogger(__name__)


@runtime_checkable
class ClosablePool(ConnectionPoolLike, Protocol):
    """Synchronous database connection pool contract supporting explicit shutdown."""

    def close(self) -> None:
        """Close all pooled connections and background pool workers."""
        ...


def resolve_source_specs(
    source: SourceConfig,
    registry: ConnectorRegistry,
) -> tuple[SelectorConfig, str, DataContract]:
    """Load selector YAML, raw spec text, and DataContract for a configured source."""
    selector_path = (
        Path(source.selector_path)
        if source.selector_path
        else registry.get_default_selector_path(source.connector_type)
    )
    contract_path = (
        Path(source.contract_path)
        if source.contract_path
        else registry.get_default_contract_path(source.connector_type)
    )
    selector_config, spec_yaml = load_selector_config(selector_path)
    contract = load_data_contract(contract_path, source_id=source.source_id)
    return selector_config, spec_yaml, contract


def format_selector_version(record: SelectorVersionRecord) -> str:
    """Return canonical `<base_version>+<spec_hash[:8]>` version identifier."""
    return build_versioned_id(record.version, record.spec_hash)


def _find_fixture_input(directory: Path) -> Path | None:
    candidates = sorted(
        path
        for path in directory.iterdir()
        if path.is_file() and path.name != "expected.json" and not path.name.startswith(".")
    )
    return candidates[0] if candidates else None


def discover_fixture_cases(
    connector_type: ConnectorType,
    fixtures_root: Path,
) -> tuple[FixtureCaseSpec, ...]:
    """Discover golden fixture (input, expected.json) pairs for connector_type."""
    connector_dir = fixtures_root / connector_type.value
    if not connector_dir.is_dir():
        return ()

    cases: list[FixtureCaseSpec] = []
    root_expected = connector_dir / "expected.json"
    if root_expected.is_file():
        root_input = _find_fixture_input(connector_dir)
        if root_input is not None:
            cases.append(
                FixtureCaseSpec(
                    name=connector_type.value,
                    input_path=root_input,
                    expected_path=root_expected,
                )
            )

    for sub in sorted(connector_dir.iterdir(), key=lambda p: p.name):
        if not sub.is_dir() or sub.name.startswith("."):
            continue
        sub_expected = sub / "expected.json"
        if not sub_expected.is_file():
            continue
        sub_input = _find_fixture_input(sub)
        if sub_input is not None:
            cases.append(
                FixtureCaseSpec(
                    name=f"{connector_type.value}/{sub.name}",
                    input_path=sub_input,
                    expected_path=sub_expected,
                )
            )

    return tuple(cases)


def derive_fixture_base_url(connector_type: ConnectorType, source_url: str) -> str:
    """Derive SourceConfig.base_url from a golden fixture manifest source_url."""
    if connector_type == ConnectorType.DISCOURSE:
        parsed = urlsplit(source_url)
        if parsed.scheme and parsed.netloc:
            return f"{parsed.scheme}://{parsed.netloc}"
    return source_url


def resolve_default_fixtures_dir(environ: Mapping[str, str] | None = None) -> Path:
    """Resolve golden fixtures root from env var, local repo, or container image."""
    env = os.environ if environ is None else environ
    configured = env.get("FARAMIR_FIXTURES_DIR", "").strip()
    if configured:
        return Path(configured)
    local_path = Path("tests/fixtures")
    if local_path.is_dir():
        return local_path
    container_path = Path("/app/fixtures")
    if container_path.is_dir():
        return container_path
    return local_path


def _parse_positive_int_env(env: Mapping[str, str], name: str, default: int) -> int:
    raw = env.get(name, "").strip()
    if not raw:
        return default
    try:
        value = int(raw)
    except ValueError as exc:
        raise ValueError(f"{name} must be a positive integer") from exc
    if value < 1:
        raise ValueError(f"{name} must be >= 1")
    return value


def _parse_positive_float_env(env: Mapping[str, str], name: str, default: float) -> float:
    raw = env.get(name, "").strip()
    if not raw:
        return default
    try:
        value = float(raw)
    except ValueError as exc:
        raise ValueError(f"{name} must be a positive number") from exc
    if not math.isfinite(value) or value <= 0.0:
        raise ValueError(f"{name} must be > 0")
    return value


def _close_quietly(resource: object | None, name: str) -> None:
    if resource is None:
        return
    close_fn = getattr(resource, "close", None)
    if callable(close_fn):
        try:
            close_fn()
        except Exception as exc:
            logger.warning("Error closing %s: %s", name, type(exc).__name__)


@dataclass
class DbReadContainer:
    """Lightweight DB-only container for read commands (zero HTTP/scheduler/LLM clients)."""

    config: AppConfig
    pool: ClosablePool
    mention_repo: MentionRepository
    run_repo: RunRepository
    selector_repo: SelectorRepository
    quarantine_repo: QuarantineRepository
    _closed: bool = field(default=False, init=False, repr=False)

    def __enter__(self) -> DbReadContainer:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        self.close()

    def close(self) -> None:
        """Idempotently close the database connection pool."""
        if self._closed:
            return
        self._closed = True
        _close_quietly(self.pool, "pool")


def build_db_container(config: AppConfig) -> DbReadContainer:
    """Wire a minimal DB-only container without HTTP, fetcher, scheduler, or LLM adapters."""
    pool: ClosablePool | None = None
    try:
        pool = create_pool(config.database_url, min_size=1, max_size=3)
        mention_repo = PostgresMentionRepository(pool)
        run_repo = PostgresRunRepository(pool)
        selector_repo = PostgresSelectorRepository(pool)
        quarantine_repo = PostgresQuarantineRepository(pool)
        return DbReadContainer(
            config=config,
            pool=pool,
            mention_repo=mention_repo,
            run_repo=run_repo,
            selector_repo=selector_repo,
            quarantine_repo=quarantine_repo,
        )
    except Exception:
        _close_quietly(pool, "pool")
        raise


_STARTER_SOURCES: dict[ConnectorType, tuple[str, str, dict[str, str]]] = {
    ConnectorType.DISCOURSE: (
        "discourse-community",
        "https://meta.discourse.org",
        {},
    ),
    ConnectorType.HACKER_NEWS: (
        "hn-search",
        "https://hn.algolia.com/api/v1/search_by_date",
        {"tags": "story,comment"},
    ),
    ConnectorType.RSS_ATOM: (
        "engineering-rss",
        "https://blog.example.com/feed.xml",
        {},
    ),
    ConnectorType.STATIC_HTML: (
        "product-directory",
        "https://reviews.example.com/directory",
        {},
    ),
}


def build_initial_config_yaml(
    *,
    connector_types: Sequence[ConnectorType],
    keywords: Sequence[str],
    schedule_interval_minutes: int = 360,
    include_webhook_comment: bool = True,
) -> str:
    """Generate clean, annotated starter YAML using ${DATABASE_URL} (zero plaintext secrets)."""
    if schedule_interval_minutes < 1:
        raise ValueError("schedule_interval_minutes must be >= 1")

    unique_types = tuple(dict.fromkeys(connector_types))
    if not unique_types:
        raise ValueError("At least one connector type must be selected")

    cleaned_keywords = tuple(dict.fromkeys(kw.strip() for kw in keywords if kw.strip()))

    lines: list[str] = [
        "# Faramir configuration (generated by `faramir init`)",
        "# Set DATABASE_URL in your environment before running migrations or scrapes.",
        "",
        'database_url: "${DATABASE_URL}"',
        f"schedule_interval_minutes: {schedule_interval_minutes}",
        "",
    ]

    if include_webhook_comment:
        lines.extend(
            [
                "# Optional webhook alerting (supported formats: generic, slack, discord)",
                '# alert_webhook_url: "${ALERT_WEBHOOK_URL}"',
                '# alert_webhook_format: "generic"',
                "",
            ]
        )

    lines.extend(
        [
            'user_agent: "FaramirBot/0.1 (+https://example.org/faramir)"',
            "default_rate_limit_seconds: 1.0",
            'health_host: "127.0.0.1"',
            "health_port: 8080",
            "",
            "# Deterministic keyword/regex enrichment rules (zero LLM calls)",
            "tag_rules:",
            "  - tag: bug_report",
            "    keywords:",
            '      - "bug"',
            '      - "regression"',
            '      - "crash"',
            "    patterns:",
            '      - "\\\\b(500|502|503)\\\\s+error\\\\b"',
            "  - tag: pricing",
            "    keywords:",
            '      - "pricing"',
            '      - "expensive"',
            '      - "billing"',
            "    patterns:",
            '      - "\\\\$\\\\d+(/mo|/month)?"',
            "  - tag: competitor",
            "    keywords:",
            '      - "alternative"',
            '      - "switched to"',
            '      - "migration"',
            "",
            "# Configured public ingestion sources",
            "sources:",
        ]
    )

    for connector_type in unique_types:
        source_id, base_url, extra_params = _STARTER_SOURCES[connector_type]
        lines.append(f"  - source_id: {source_id}")
        lines.append(f"    connector_type: {connector_type.value}")
        lines.append(f"    base_url: {json.dumps(base_url)}")
        if cleaned_keywords:
            lines.append("    keywords:")
            for keyword in cleaned_keywords:
                lines.append(f"      - {json.dumps(keyword)}")
        else:
            lines.append("    keywords: []")
        lines.append("    require_keyword_match: false")
        if extra_params:
            lines.append("    extra_params:")
            for key, value in extra_params.items():
                lines.append(f"      {key}: {json.dumps(value)}")
        lines.append("")

    return "\n".join(lines).rstrip() + "\n"


def write_config_safely(yaml_text: str, destination: Path, *, force: bool = False) -> Path:
    """Validate starter YAML via a temporary directory before writing destination."""
    if destination.exists() and not force:
        raise FileExistsError(f"Config file already exists: {destination}")

    with tempfile.TemporaryDirectory() as tmp_dir:
        tmp_path = Path(tmp_dir) / "config.yaml"
        tmp_path.write_text(yaml_text, encoding="utf-8")
        load_app_config(
            tmp_path,
            environ={"DATABASE_URL": "postgresql://faramir:faramir@localhost:5432/faramir"},
        )

    destination.parent.mkdir(parents=True, exist_ok=True)
    destination.write_text(yaml_text, encoding="utf-8")
    return destination


@dataclass
class AppContainer:
    """Composition root container managing synchronous adapters and lifecycle."""

    config: AppConfig
    pool: ClosablePool
    http_client: httpx.Client
    webhook_client: httpx.Client | None
    llm_client: httpx.Client | None
    registry: ConnectorRegistry
    mention_repo: MentionRepository
    run_repo: RunRepository
    checkpoint_repo: CheckpointRepository
    selector_repo: SelectorRepository
    quarantine_repo: QuarantineRepository
    http_cache: HttpCache
    fetcher: Fetcher
    alert_sink: AlertSink
    validator: DataContractValidator
    fixture_runner: GoldenFixtureRunner
    orchestrator: PipelineOrchestrator
    healing_engine: SelfHealingEngine | None = None
    replayer: QuarantineReplayer | None = None
    llm_enabled: bool = False
    _closed: bool = field(default=False, init=False, repr=False)

    def __enter__(self) -> AppContainer:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        self.close()

    def close(self) -> None:
        """Idempotently close all open HTTP clients and the database connection pool."""
        if self._closed:
            return
        self._closed = True
        _close_quietly(self.llm_client, "llm_client")
        _close_quietly(self.webhook_client, "webhook_client")
        _close_quietly(self.http_client, "http_client")
        _close_quietly(self.pool, "pool")


def build_container(
    config: AppConfig,
    *,
    include_healing: bool = False,
    enable_llm: bool = False,
    environ: Mapping[str, str] | None = None,
) -> AppContainer:
    """Wire all synchronous ports and adapters with cleanup on partial-init error."""
    pool: ClosablePool | None = None
    http_client: httpx.Client | None = None
    webhook_client: httpx.Client | None = None
    llm_client: httpx.Client | None = None

    try:
        pool_max_size = max(5, len(config.sources) + 2)
        pool = create_pool(config.database_url, min_size=1, max_size=pool_max_size)
        http_client = httpx.Client(timeout=30.0)
        if config.alert_webhook_url is not None:
            webhook_client = httpx.Client(timeout=10.0)

        registry = build_default_registry()
        mention_repo = PostgresMentionRepository(pool)
        run_repo = PostgresRunRepository(pool)
        checkpoint_repo = PostgresCheckpointRepository(pool)
        selector_repo = PostgresSelectorRepository(pool)
        quarantine_repo = PostgresQuarantineRepository(pool)
        http_cache = PostgresHttpCache(pool)

        robots = ProtegoRobotsPolicy(http_client, user_agent=config.user_agent)
        rate_limiter = DomainRateLimiter(
            default_interval_seconds=config.default_rate_limit_seconds
        )
        fetcher = CompliantHttpFetcher(
            http_client,
            robots,
            rate_limiter,
            http_cache=http_cache,
            user_agent=config.user_agent,
        )

        alert_sink: AlertSink
        if config.alert_webhook_url is not None and webhook_client is not None:
            alert_sink = WebhookAlertSink(
                config.alert_webhook_url,
                client=webhook_client,
                payload_format=config.alert_webhook_format,
            )
        else:
            alert_sink = LoggingAlertSink()

        validator = DataContractValidator()
        fixture_runner = GoldenFixtureRunner(validator=validator)
        normalizer = MentionNormalizer()
        deduplicator = TwoStageDeduplicator(mention_repo)
        tagger = RuleBasedTagger(tuple(rule.to_tag_rule() for rule in config.tag_rules))
        orchestrator = PipelineOrchestrator(
            run_repo=run_repo,
            mention_repo=mention_repo,
            checkpoint_repo=checkpoint_repo,
            quarantine_repo=quarantine_repo,
            contract_validator=validator,
            normalizer=normalizer,
            deduplicator=deduplicator,
            tagger=tagger,
            alert_sink=alert_sink,
        )

        healing_engine: SelfHealingEngine | None = None
        replayer: QuarantineReplayer | None = None
        llm_enabled = False

        if include_healing:
            repairer: OpenAICompatibleRepairer | None = None
            if enable_llm:
                env = os.environ if environ is None else environ
                llm_base_url = env.get("FARAMIR_LLM_BASE_URL", "").strip()
                llm_model = env.get("FARAMIR_LLM_MODEL", "").strip()
                llm_api_key = env.get("FARAMIR_LLM_API_KEY", "").strip() or None
                if llm_base_url and llm_model:
                    llm_max_tokens = _parse_positive_int_env(
                        env, "FARAMIR_LLM_MAX_TOKENS", 8192
                    )
                    llm_timeout_seconds = _parse_positive_float_env(
                        env, "FARAMIR_LLM_TIMEOUT_SECONDS", 90.0
                    )
                    llm_reasoning_effort = (
                        env.get("FARAMIR_LLM_REASONING_EFFORT", "").strip() or None
                    )
                    llm_client = httpx.Client(timeout=llm_timeout_seconds)
                    repairer = OpenAICompatibleRepairer(
                        base_url=llm_base_url,
                        model=llm_model,
                        client=llm_client,
                        api_key=llm_api_key,
                        max_tokens=llm_max_tokens,
                        timeout_seconds=llm_timeout_seconds,
                        reasoning_effort=llm_reasoning_effort,
                    )
                    llm_enabled = True

            memory_replayer = SelectorMemoryReplayer(
                selector_repo=selector_repo,
                spec_loader=parse_selector_yaml,
                validator=validator,
                fixture_runner=fixture_runner,
            )
            healing_engine = SelfHealingEngine(
                selector_repo=selector_repo,
                quarantine_repo=quarantine_repo,
                memory_replayer=memory_replayer,
                spec_loader=parse_selector_yaml,
                validator=validator,
                fixture_runner=fixture_runner,
                repairer=repairer,
            )
            replayer = QuarantineReplayer(
                mention_repo=mention_repo,
                quarantine_repo=quarantine_repo,
                validator=validator,
                normalizer=normalizer,
                deduplicator=deduplicator,
                tagger=tagger,
                keyword_matcher=matches_source_keywords,
            )

        return AppContainer(
            config=config,
            pool=pool,
            http_client=http_client,
            webhook_client=webhook_client,
            llm_client=llm_client,
            registry=registry,
            mention_repo=mention_repo,
            run_repo=run_repo,
            checkpoint_repo=checkpoint_repo,
            selector_repo=selector_repo,
            quarantine_repo=quarantine_repo,
            http_cache=http_cache,
            fetcher=fetcher,
            alert_sink=alert_sink,
            validator=validator,
            fixture_runner=fixture_runner,
            orchestrator=orchestrator,
            healing_engine=healing_engine,
            replayer=replayer,
            llm_enabled=llm_enabled,
        )
    except Exception:
        _close_quietly(llm_client, "llm_client")
        _close_quietly(webhook_client, "webhook_client")
        _close_quietly(http_client, "http_client")
        _close_quietly(pool, "pool")
        raise


def seed_source_selectors(
    container: AppContainer,
    *,
    force_activate: bool = False,
) -> dict[str, SelectorVersionRecord]:
    """Idempotently seed every configured source's selector YAML into selector_versions."""
    seeded: dict[str, SelectorVersionRecord] = {}
    for source in container.config.sources:
        selector_config, spec_yaml, _ = resolve_source_specs(source, container.registry)
        record = SelectorVersionRecord.from_spec(
            source_id=source.source_id,
            spec=selector_config,
            spec_yaml=spec_yaml,
            created_by=SelectorOrigin.GIT_SEED,
        )
        seeded[source.source_id] = container.selector_repo.seed_from_yaml(
            record,
            force_activate=force_activate,
        )
    return seeded


def run_single_source(container: AppContainer, source: SourceConfig) -> ScrapeRun:
    """Execute one scrape run using the freshest active selector version from DB."""
    selector_config, spec_yaml, contract = resolve_source_specs(source, container.registry)
    active_record = container.selector_repo.get_active(source.source_id)
    if active_record is None:
        seed_record = SelectorVersionRecord.from_spec(
            source_id=source.source_id,
            spec=selector_config,
            spec_yaml=spec_yaml,
            created_by=SelectorOrigin.GIT_SEED,
        )
        active_record = container.selector_repo.seed_from_yaml(seed_record)

    active_spec = parse_selector_yaml(active_record.spec_yaml)
    selector_version = format_selector_version(active_record)
    effective_spec = active_spec.model_copy(update={"version": selector_version})
    connector = container.registry.create(source.connector_type, container.fetcher)
    return container.orchestrator.run_source(
        source=source,
        connector=connector,
        selector_config=effective_spec,
        selector_version=selector_version,
        contract=contract,
    )


def run_configured_sources(
    container: AppContainer,
    *,
    source_id: str | None = None,
) -> tuple[ScrapeRun, ...]:
    """Seed selectors once and execute all enabled configured sources (or one source_id)."""
    seed_source_selectors(container)
    if source_id is not None:
        matched = next(
            (src for src in container.config.sources if src.source_id == source_id),
            None,
        )
        if matched is None:
            raise ValueError(f"Unknown source_id: {source_id}")
        targets: tuple[SourceConfig, ...] = (matched,)
    else:
        targets = tuple(
            src for src in container.config.sources if bool(getattr(src, "enabled", True))
        )

    return tuple(run_single_source(container, source) for source in targets)
