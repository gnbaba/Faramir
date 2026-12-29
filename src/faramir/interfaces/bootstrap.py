from __future__ import annotations

import concurrent.futures
import contextlib
import functools
import importlib.resources
import importlib.util
import inspect
import io
import json
import logging
import math
import os
import re
import shutil
import ssl
import sys
import tempfile
import threading
import time
from collections.abc import Callable, Collection, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import TracebackType
from typing import Any, Literal, Protocol, runtime_checkable
from urllib.parse import urlparse, urlsplit
from uuid import uuid4

import httpx
import yaml
from dotenv import dotenv_values

from faramir.connectors.discovery import (
    DiscoveryPreview,
    SelectorDrafter,
    SourceDiscoveryService,
)
from faramir.connectors.registry import ConnectorRegistry, build_default_registry
from faramir.connectors.structural_healer import DeterministicStructuralSynthesizer
from faramir.domain.cancellation import CancellationToken
from faramir.domain.changes import ChangeEvent
from faramir.domain.contracts import DataContract, HealthAlert, VolumeBaseline
from faramir.domain.enums import (
    AlertSeverity,
    AutoHealMode,
    ConnectorType,
    HttpProfile,
    QuarantineStatus,
    RunStatus,
    SelectorOrigin,
)
from faramir.domain.exceptions import (
    BrowserUnavailableError,
    FaramirError,
    JobCancelledError,
    SelectorConfigError,
)
from faramir.domain.healing import SourceVerificationContext
from faramir.domain.memory import (
    _NON_CONSUMING_AUTO_HEAL_STATUSES,
    AutoHealAttemptRecord,
    SitePlaybook,
    can_attempt_auto_heal,
    normalize_domain_key,
    update_auto_heal_attempt,
)
from faramir.domain.models import RawDocument, ScrapeRun, SourceConfig, validate_http_url
from faramir.domain.schemas import (
    ExtractionFieldSpec,
    ExtractionFieldType,
    ExtractionPreset,
    ExtractionSchema,
    resolve_extraction_schema,
)
from faramir.domain.selectors import SelectorConfig, SelectorVersionRecord, build_versioned_id
from faramir.harness.fixture_runner import GoldenFixtureRunner
from faramir.harness.validator import DataContractValidator
from faramir.healing.loop import HealOutcome, SelfHealingEngine, validate_repair_boundaries
from faramir.healing.memory import FixtureCaseSpec, SelectorMemoryReplayer
from faramir.healing.replay import QuarantineReplayer, ReplayOutcome
from faramir.infrastructure.alerts import (
    AppriseAlertSink,
    CompositeAlertSink,
    LoggingAlertSink,
    WebhookAlertSink,
)
from faramir.infrastructure.alerts.webhook_sink import (
    post_json_webhook,
    redact_webhook_text,
)
from faramir.infrastructure.browser import PlaywrightBrowserRenderer
from faramir.infrastructure.config import (
    AppConfig,
    load_app_config,
    load_data_contract,
    load_selector_config,
    parse_selector_yaml,
)
from faramir.infrastructure.db import (
    ConnectionPoolLike,
    PostgresChangeEventRepository,
    PostgresCheckpointRepository,
    PostgresHttpCache,
    PostgresMentionRepository,
    PostgresQuarantineRepository,
    PostgresRunRepository,
    PostgresSelectorRepository,
    create_pool,
    run_migrations,
)
from faramir.infrastructure.db.sqlite import (
    SqliteChangeEventRepository,
    SqliteCheckpointRepository,
    SqliteDatabase,
    SqliteHttpCache,
    SqliteMentionRepository,
    SqliteQuarantineRepository,
    SqliteRunRepository,
    SqliteSelectorRepository,
    run_sqlite_migrations,
)
from faramir.infrastructure.exports.compile_writers import write_compiled_dataset
from faramir.infrastructure.file_lock import (
    atomic_write_text_safe,
    cross_process_file_lock,
    read_text_with_retry,
)
from faramir.infrastructure.http import (
    CompliantHttpFetcher,
    DomainRateLimiter,
    FallbackBrowserFetcher,
    ProtegoRobotsPolicy,
    validate_public_http_url,
)
from faramir.infrastructure.http.curl_cffi_fetcher import (
    CurlCffiHttpFetcher,
    is_curl_cffi_available,
)
from faramir.infrastructure.llm import (
    LlmBudgetAndCircuitGuard,
    OpenAICompatibleRepairer,
    llm_usage_path_for_workspace,
)
from faramir.infrastructure.memory_store import FileSiteMemoryStore, split_markdown_frontmatter
from faramir.infrastructure.recipes import (
    load_recipe,
    resolve_recipe_output_path,
)
from faramir.pipeline.compiler import MentionCompiler
from faramir.pipeline.deduplicator import TwoStageDeduplicator
from faramir.pipeline.differ import ChangeDiffer
from faramir.pipeline.normalizer import MentionNormalizer
from faramir.pipeline.orchestrator import PipelineOrchestrator
from faramir.pipeline.tagger import RuleBasedTagger, matches_source_keywords
from faramir.ports.browser import BrowserRenderer
from faramir.ports.fetching import Fetcher, HttpCache, RateLimiter, RobotsPolicy
from faramir.ports.healing import SelectorRepairer
from faramir.ports.memory import SiteMemoryStore
from faramir.ports.quality import AlertSink
from faramir.ports.repositories import (
    ChangeEventRepository,
    CheckpointRepository,
    MentionRepository,
    QuarantineRepository,
    RunRepository,
    SelectorRepository,
)

logger = logging.getLogger(__name__)
_WAF_FAST_FAIL_STATUSES: frozenset[int] = frozenset({429, 430, 503})


@functools.lru_cache(maxsize=4)
def _cached_ssl_context(
    _cert_file: str | None,
    _cert_dir: str | None,
) -> ssl.SSLContext:
    return httpx.create_ssl_context()


def _default_ssl_context() -> ssl.SSLContext:
    return _cached_ssl_context(
        os.environ.get("SSL_CERT_FILE"),
        os.environ.get("SSL_CERT_DIR"),
    )


@runtime_checkable
class ClosablePool(ConnectionPoolLike, Protocol):
    """Synchronous database connection pool contract supporting explicit shutdown."""

    def close(self) -> None:
        """Close all pooled connections and background pool workers."""
        ...


def _resolve_optional_spec_path(
    raw_path: str | None,
    default_path: Path,
    base_dir: Path | None,
) -> Path:
    if not raw_path:
        return default_path
    candidate = Path(raw_path)
    if base_dir is not None and not candidate.is_absolute():
        return (base_dir / candidate).resolve()
    return candidate


def resolve_source_selector_path(
    source: SourceConfig,
    registry: ConnectorRegistry,
    *,
    base_dir: Path | None = None,
) -> Path:
    """Resolve the selector YAML path (custom or connector default) for a source."""
    return _resolve_optional_spec_path(
        source.selector_path,
        registry.get_default_selector_path(source.connector_type),
        base_dir,
    )


def resolve_source_contract(
    source: SourceConfig,
    registry: ConnectorRegistry,
    *,
    base_dir: Path | None = None,
) -> DataContract:
    """Load DataContract for a configured source without touching selector_path."""
    contract_path = _resolve_optional_spec_path(
        source.contract_path,
        registry.get_default_contract_path(source.connector_type),
        base_dir,
    )
    return load_data_contract(contract_path, source_id=source.source_id)


def resolve_source_specs(
    source: SourceConfig,
    registry: ConnectorRegistry,
    *,
    base_dir: Path | None = None,
) -> tuple[SelectorConfig, str, DataContract]:
    """Load selector YAML, raw spec text, and DataContract for a configured source."""
    selector_path = resolve_source_selector_path(source, registry, base_dir=base_dir)
    selector_config, spec_yaml = load_selector_config(selector_path)
    contract = resolve_source_contract(source, registry, base_dir=base_dir)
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


def resolve_default_fixtures_dir(
    environ: Mapping[str, str] | None = None,
    *,
    explicit: Path | None = None,
) -> Path:
    """Resolve golden fixtures root from explicit path, env, repo, container, or wheel."""
    if explicit is not None:
        return explicit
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
    for bundled_name in ("_fixtures", "fixtures"):
        resource = importlib.resources.files("faramir").joinpath(bundled_name)
        packaged_path = resource if isinstance(resource, Path) else Path(str(resource))
        if packaged_path.is_dir():
            return packaged_path
    repo_root_path = Path(__file__).resolve().parents[3] / "tests" / "fixtures"
    if repo_root_path.is_dir():
        return repo_root_path
    return local_path


def is_sqlite_url(database_url: str) -> bool:
    """Return True when database_url selects the local SQLite backend."""
    return database_url.startswith("sqlite:///")


def resolve_default_migrations_dir(
    explicit: Path | None = None,
    *,
    environ: Mapping[str, str] | None = None,
    dialect: Literal["postgres", "sqlite"] = "postgres",
) -> Path:
    """Resolve SQL migrations dir from explicit path, env, repo, container, or wheel."""
    if explicit is not None:
        return explicit
    env = os.environ if environ is None else environ
    configured = env.get("FARAMIR_MIGRATIONS_DIR", "").strip()
    if configured:
        env_path = Path(configured)
        if dialect == "sqlite" and (env_path / "sqlite").is_dir():
            return env_path / "sqlite"
        return env_path

    subparts = ("migrations", "sqlite") if dialect == "sqlite" else ("migrations",)
    local_path = Path(*subparts)
    if local_path.is_dir():
        return local_path
    container_path = Path("/app", *subparts)
    if container_path.is_dir():
        return container_path
    resource = importlib.resources.files("faramir").joinpath(*subparts)
    packaged_path = resource if isinstance(resource, Path) else Path(str(resource))
    if packaged_path.is_dir():
        return packaged_path
    repo_root_path = Path(__file__).resolve().parents[3].joinpath(*subparts)
    if repo_root_path.is_dir():
        return repo_root_path
    return local_path


def ensure_migrations_applied(
    pool: ConnectionPoolLike,
    migrations_dir: Path | None = None,
) -> tuple[str, ...]:
    """Idempotently apply pending SQL migrations using the resolved migrations directory."""
    if isinstance(pool, SqliteDatabase):
        return run_sqlite_migrations(
            pool,
            resolve_default_migrations_dir(migrations_dir, dialect="sqlite"),
        )
    return run_migrations(
        pool,
        resolve_default_migrations_dir(migrations_dir, dialect="postgres"),
    )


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


def _parse_bounded_int_env(
    env: Mapping[str, str],
    name: str,
    default: int,
    *,
    min_value: int,
    max_value: int,
) -> int:
    value = _parse_positive_int_env(env, name, default)
    if not (min_value <= value <= max_value):
        raise ValueError(f"{name} must be between {min_value} and {max_value}")
    return value


def _parse_bool_env(env: Mapping[str, str], name: str, default: bool = False) -> bool:
    raw = env.get(name, "").strip().lower()
    if not raw:
        return default
    return raw in {"1", "true", "yes"}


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
    change_repo: ChangeEventRepository | None = None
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
        mention_repo: MentionRepository
        run_repo: RunRepository
        selector_repo: SelectorRepository
        quarantine_repo: QuarantineRepository
        change_repo: ChangeEventRepository
        if is_sqlite_url(config.database_url):
            sqlite_db = SqliteDatabase(config.database_url)
            pool = sqlite_db
            mention_repo = SqliteMentionRepository(sqlite_db)
            run_repo = SqliteRunRepository(sqlite_db)
            selector_repo = SqliteSelectorRepository(sqlite_db)
            quarantine_repo = SqliteQuarantineRepository(sqlite_db)
            change_repo = SqliteChangeEventRepository(sqlite_db)
        else:
            pool = create_pool(config.database_url, min_size=1, max_size=3)
            mention_repo = PostgresMentionRepository(pool)
            run_repo = PostgresRunRepository(pool)
            selector_repo = PostgresSelectorRepository(pool)
            quarantine_repo = PostgresQuarantineRepository(pool)
            change_repo = PostgresChangeEventRepository(pool)
        return DbReadContainer(
            config=config,
            pool=pool,
            mention_repo=mention_repo,
            run_repo=run_repo,
            selector_repo=selector_repo,
            quarantine_repo=quarantine_repo,
            change_repo=change_repo,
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
        {"tags": "(story,comment)"},
    ),
    ConnectorType.JSON_API: (
        "public-json-api",
        "https://api.example.com/v1/items",
        {},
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
    """Generate clean, annotated starter YAML defaulting to local SQLite (zero secrets)."""
    if schedule_interval_minutes < 1:
        raise ValueError("schedule_interval_minutes must be >= 1")

    unique_types = tuple(dict.fromkeys(connector_types))
    if not unique_types:
        raise ValueError("At least one connector type must be selected")

    cleaned_keywords = tuple(dict.fromkeys(kw.strip() for kw in keywords if kw.strip()))

    lines: list[str] = [
        "# Faramir configuration (generated by `faramir init`)",
        "# Uses local SQLite (faramir.db) by default; set DATABASE_URL for PostgreSQL 16.",
        "",
        'database_url: "${DATABASE_URL:-sqlite:///faramir.db}"',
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
            'user_agent: "FaramirBot/0.6 (+https://github.com/gnbaba/Faramir)"',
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
    """Validate starter YAML via a temporary directory before atomically writing destination."""
    with cross_process_file_lock(destination):
        if destination.exists() and not force:
            raise FileExistsError(f"Config file already exists: {destination}")

        with tempfile.TemporaryDirectory() as tmp_dir:
            tmp_path = Path(tmp_dir) / "config.yaml"
            tmp_path.write_text(yaml_text, encoding="utf-8")
            load_app_config(
                tmp_path,
                environ={"DATABASE_URL": "postgresql://faramir:faramir@localhost:5432/faramir"},
            )

        _atomic_write_text(destination, yaml_text)
        return destination


_ENV_PLACEHOLDER_RE = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)(?::-(.*?))?\}")
_TOP_LEVEL_KEY_RE = re.compile(r"^[A-Za-z0-9_-]+:")
_SOURCES_HEADER_RE = re.compile(r"^sources:[ \t]*(?:#.*)?$")
_SOURCES_EMPTY_RE = re.compile(r"^sources:[ \t]*\[\][ \t]*(?:#.*)?$")


def _atomic_write_text(target: Path, content: str) -> None:
    atomic_write_text_safe(target, content, newline="")


def _dummy_env_for_yaml(yaml_text: str) -> dict[str, str]:
    dummy: dict[str, str] = {}
    for match in _ENV_PLACEHOLDER_RE.finditer(yaml_text):
        var_name = match.group(1)
        default_value = match.group(2)
        if default_value is not None:
            continue
        upper = var_name.upper()
        if var_name == "DATABASE_URL" or "DATABASE" in upper or "DSN" in upper:
            dummy[var_name] = "postgresql://faramir:faramir@localhost:5432/faramir"
        elif "URL" in upper or "WEBHOOK" in upper:
            dummy[var_name] = "https://example.invalid/placeholder"
        else:
            dummy[var_name] = "placeholder"
    return dummy


def _indent_yaml_block(dumped_block: str, indent: int) -> str:
    prefix = " " * indent
    return (
        "\n".join(f"{prefix}{line}" if line else "" for line in dumped_block.splitlines()).rstrip(
            "\n"
        )
        + "\n"
    )


def _line_indent(line: str) -> int:
    return len(line) - len(line.lstrip(" "))


def _is_sequence_item_line(stripped_line: str) -> bool:
    return stripped_line == "-" or stripped_line.startswith(("- ", "-\t"))


def _detect_sequence_indent(
    lines: Sequence[str],
    *,
    start: int,
    end: int,
    default_indent: int,
) -> int:
    for line in lines[start:end]:
        stripped_eol = line.rstrip("\r\n")
        trimmed = stripped_eol.lstrip(" \t")
        if not trimmed or trimmed.startswith("#"):
            continue
        indent = _line_indent(stripped_eol)
        if _is_sequence_item_line(stripped_eol[indent:]):
            return indent
    return default_indent


def _splice_source_block(raw_text: str, dumped_block: str) -> str:
    lines = raw_text.splitlines(keepends=True)
    for idx, line in enumerate(lines):
        stripped_eol = line.rstrip("\r\n")
        if _SOURCES_EMPTY_RE.match(stripped_eol):
            sources_indent = _line_indent(stripped_eol)
            indented_block = _indent_yaml_block(dumped_block, sources_indent + 2)
            lines[idx] = f"{' ' * sources_indent}sources:\n{indented_block}"
            return "".join(lines)
        if _SOURCES_HEADER_RE.match(stripped_eol):
            sources_indent = _line_indent(stripped_eol)
            end_idx = idx + 1
            while end_idx < len(lines):
                candidate = lines[end_idx].rstrip("\r\n")
                trimmed = candidate.lstrip(" \t")
                if not trimmed or trimmed.startswith("#"):
                    end_idx += 1
                    continue
                indent = _line_indent(candidate)
                if indent <= sources_indent and not (
                    indent == sources_indent and _is_sequence_item_line(candidate[indent:])
                ):
                    break
                end_idx += 1

            insert_at = end_idx
            if end_idx < len(lines):
                while insert_at > idx + 1:
                    prev_stripped = lines[insert_at - 1].strip()
                    if not prev_stripped or prev_stripped.startswith("#"):
                        insert_at -= 1
                    else:
                        break

            item_indent = _detect_sequence_indent(
                lines,
                start=idx + 1,
                end=insert_at,
                default_indent=sources_indent + 2,
            )
            indented_block = _indent_yaml_block(dumped_block, item_indent)

            prefix = "".join(lines[:insert_at])
            suffix = "".join(lines[insert_at:])
            if prefix and not prefix.endswith("\n"):
                prefix += "\n"
            if (
                suffix
                and not indented_block.endswith("\n\n")
                and not suffix.startswith(("\n", "\r\n"))
            ):
                return f"{prefix}{indented_block}\n{suffix}"
            return f"{prefix}{indented_block}{suffix}"

    indented_block = _indent_yaml_block(dumped_block, 2)
    prefix = raw_text
    if prefix and not prefix.endswith("\n"):
        prefix += "\n"
    separator = "\n" if prefix.strip() else ""
    return f"{prefix}{separator}sources:\n{indented_block}"


def _source_config_to_yaml_dict(
    source: SourceConfig,
    *,
    custom_selector_yaml: str | None = None,
) -> dict[str, Any]:
    effective_selector_path = (
        source.selector_path
        if source.selector_path is not None
        else (f"selectors/{source.source_id}.yaml" if custom_selector_yaml is not None else None)
    )
    source_dict: dict[str, Any] = {
        "source_id": source.source_id,
        "connector_type": source.connector_type.value,
        "base_url": source.base_url,
        "keywords": list(source.keywords),
        "require_keyword_match": source.require_keyword_match,
    }
    if effective_selector_path is not None:
        source_dict["selector_path"] = effective_selector_path
    if source.contract_path is not None:
        source_dict["contract_path"] = source.contract_path
    if source.preset != ExtractionPreset.MENTION:
        source_dict["preset"] = source.preset.value
    if source.fields:
        source_dict["fields"] = [
            spec.model_dump(mode="json", exclude_none=True) for spec in source.fields
        ]
    if source.allow_browser_fallback:
        source_dict["allow_browser_fallback"] = True
    if source.http_profile != HttpProfile.POLITE:
        source_dict["http_profile"] = source.http_profile.value
    if source.proxy_url is not None:
        source_dict["proxy_url"] = source.proxy_url
    if source.storage_state_path is not None:
        source_dict["storage_state_path"] = source.storage_state_path
    if source.auto_heal != AutoHealMode.OFF:
        source_dict["auto_heal"] = source.auto_heal.value
    if source.alert_rules:
        source_dict["alert_rules"] = [
            rule.model_dump(mode="json", exclude_none=True) for rule in source.alert_rules
        ]
    if source.post_run_recipes:
        source_dict["post_run_recipes"] = list(source.post_run_recipes)
    if source.post_run_webhooks:
        source_dict["post_run_webhooks"] = list(source.post_run_webhooks)
    if source.extra_params:
        source_dict["extra_params"] = dict(source.extra_params)
    return source_dict


def append_sources_to_config(
    config_path: Path,
    entries: Sequence[tuple[SourceConfig, str | None, bool]],
) -> AppConfig:
    """Atomically append one or more sources + selector YAMLs + JS site memory in one write."""
    with cross_process_file_lock(config_path):
        raw_text = read_text_with_retry(config_path, encoding="utf-8")
        raw = yaml.safe_load(raw_text)
        if not isinstance(raw, dict):
            raise ValueError(f"App config YAML must be a mapping: {config_path}")

        existing_ids: set[str] = set()
        existing_sources = raw.get("sources")
        if isinstance(existing_sources, list):
            for entry in existing_sources:
                if isinstance(entry, dict) and isinstance(entry.get("source_id"), str):
                    existing_ids.add(entry["source_id"])

        if not entries:
            return load_app_config(
                config_path,
                environ={**_dummy_env_for_yaml(raw_text), **os.environ},
            )

        seen_ids = set(existing_ids)
        source_dicts: list[dict[str, Any]] = []
        for source, selector_yaml, _rendered_by_browser in entries:
            if source.source_id in seen_ids:
                raise ValueError(f"Duplicate source_id in app config: {source.source_id}")
            seen_ids.add(source.source_id)
            if selector_yaml is not None:
                parse_selector_yaml(selector_yaml)
            source_dicts.append(
                _source_config_to_yaml_dict(source, custom_selector_yaml=selector_yaml)
            )

        dumped = yaml.safe_dump(source_dicts, sort_keys=False, allow_unicode=True)
        candidate_text = _splice_source_block(raw_text, dumped)

        with tempfile.TemporaryDirectory() as tmp_dir:
            tmp_root = Path(tmp_dir)
            tmp_cfg = tmp_root / "config.yaml"
            tmp_cfg.write_text(candidate_text, encoding="utf-8")

            existing_selectors_dir = config_path.parent / "selectors"
            tmp_selectors_dir = tmp_root / "selectors"
            if existing_selectors_dir.is_dir():
                tmp_selectors_dir.mkdir(parents=True, exist_ok=True)
                for sel_file in existing_selectors_dir.glob("*.yaml"):
                    if sel_file.is_file():
                        (tmp_selectors_dir / sel_file.name).write_text(
                            read_text_with_retry(sel_file, encoding="utf-8"),
                            encoding="utf-8",
                        )

            for source, selector_yaml, _rendered_by_browser in entries:
                if selector_yaml is not None:
                    tmp_selectors_dir.mkdir(parents=True, exist_ok=True)
                    (tmp_selectors_dir / f"{source.source_id}.yaml").write_text(
                        selector_yaml,
                        encoding="utf-8",
                    )

            load_app_config(tmp_cfg, environ=_dummy_env_for_yaml(candidate_text))

        for source, selector_yaml, _rendered_by_browser in entries:
            if selector_yaml is not None:
                selector_dest = config_path.parent / "selectors" / f"{source.source_id}.yaml"
                _atomic_write_text(selector_dest, selector_yaml)

        _atomic_write_text(config_path, candidate_text)

        memory_dir = config_path.resolve().parent / "memory"
        memory_store: FileSiteMemoryStore | None = None
        for source, _selector_yaml, rendered_by_browser in entries:
            if not rendered_by_browser or source.connector_type == ConnectorType.JSON_API:
                continue
            domain = normalize_domain_key(source.base_url)
            if domain is None:
                continue
            if memory_store is None:
                memory_store = FileSiteMemoryStore(memory_dir)
            try:
                memory_store.record_facts(domain, requires_js=True)
            except Exception as exc:
                logger.warning(
                    "Failed to persist requires_js site memory for %s: %s",
                    domain,
                    type(exc).__name__,
                )

        return load_app_config(
            config_path,
            environ={**_dummy_env_for_yaml(candidate_text), **os.environ},
        )


def append_source_to_config(
    *,
    config_path: Path,
    source: SourceConfig,
    custom_selector_yaml: str | None = None,
) -> Path:
    """Append source to config_path preserving comments, validated and written atomically."""
    with cross_process_file_lock(config_path):
        append_sources_to_config(config_path, ((source, custom_selector_yaml, False),))
    return config_path


_ANY_LIST_ITEM_RE = re.compile(r"^([ \t]*)-[ \t]+")


def _remove_source_block(raw_text: str, source_id: str) -> str:
    lines = raw_text.splitlines(keepends=True)
    sources_idx: int | None = None
    for idx, line in enumerate(lines):
        if _SOURCES_HEADER_RE.match(line.rstrip("\r\n")):
            sources_idx = idx
            break
    if sources_idx is None:
        raise ValueError(f"Unknown source_id: {source_id}")

    section_end = sources_idx + 1
    while section_end < len(lines):
        if _TOP_LEVEL_KEY_RE.match(lines[section_end].rstrip("\r\n")):
            break
        section_end += 1

    # Preserve comments/blank lines immediately preceding the next top-level key.
    items_end = section_end
    if section_end < len(lines):
        while items_end > sources_idx + 1:
            stripped = lines[items_end - 1].strip()
            if not stripped or stripped.startswith("#"):
                items_end -= 1
            else:
                break

    item_starts: list[int] = []
    item_indent: int | None = None
    for idx in range(sources_idx + 1, items_end):
        match = _ANY_LIST_ITEM_RE.match(lines[idx])
        if match is None:
            continue
        indent_len = len(match.group(1))
        if item_indent is None:
            item_indent = indent_len
        if indent_len == item_indent:
            item_starts.append(idx)

    if not item_starts:
        raise ValueError(f"Unknown source_id: {source_id}")

    target_span: tuple[int, int] | None = None
    for pos, start in enumerate(item_starts):
        next_boundary = item_starts[pos + 1] if pos + 1 < len(item_starts) else items_end
        block_end = next_boundary
        # Do not swallow comment lines belonging to the next source item.
        while block_end > start + 1:
            prev = lines[block_end - 1].strip()
            if prev.startswith("#"):
                block_end -= 1
            else:
                break
        parsed = yaml.safe_load("".join(lines[start:block_end]))
        if (
            isinstance(parsed, list)
            and len(parsed) == 1
            and isinstance(parsed[0], dict)
            and parsed[0].get("source_id") == source_id
        ):
            target_span = (start, block_end)
            break

    if target_span is None:
        raise ValueError(f"Unknown source_id: {source_id}")

    if len(item_starts) == 1:
        newline = "\r\n" if lines[sources_idx].endswith("\r\n") else "\n"
        new_lines = [*lines[:sources_idx], f"sources: []{newline}", *lines[items_end:]]
        return "".join(new_lines)

    remove_start, remove_end = target_span
    new_lines = [*lines[:remove_start], *lines[remove_end:]]
    return "".join(new_lines)


def remove_source_from_config(
    *,
    config_path: Path,
    source_id: str,
) -> Path:
    """Remove source_id from config_path preserving comments, validated and written atomically."""
    with cross_process_file_lock(config_path):
        raw_text = read_text_with_retry(config_path, encoding="utf-8")
        raw = yaml.safe_load(raw_text)
        if not isinstance(raw, dict):
            raise ValueError(f"App config YAML must be a mapping: {config_path}")

        existing_sources = raw.get("sources")
        found = isinstance(existing_sources, list) and any(
            isinstance(entry, dict) and entry.get("source_id") == source_id
            for entry in existing_sources
        )
        if not found:
            raise ValueError(f"Unknown source_id: {source_id}")

        candidate_text = _remove_source_block(raw_text, source_id)

        with tempfile.TemporaryDirectory() as tmp_dir:
            tmp_root = Path(tmp_dir)
            tmp_cfg = tmp_root / "config.yaml"
            tmp_cfg.write_text(candidate_text, encoding="utf-8")

            existing_selectors_dir = config_path.parent / "selectors"
            tmp_selectors_dir = tmp_root / "selectors"
            if existing_selectors_dir.is_dir():
                tmp_selectors_dir.mkdir(parents=True, exist_ok=True)
                for sel_file in existing_selectors_dir.glob("*.yaml"):
                    if sel_file.is_file():
                        (tmp_selectors_dir / sel_file.name).write_text(
                            read_text_with_retry(sel_file, encoding="utf-8"),
                            encoding="utf-8",
                        )

            validated = load_app_config(tmp_cfg, environ=_dummy_env_for_yaml(candidate_text))
            if any(src.source_id == source_id for src in validated.sources):
                raise ValueError(f"Failed to remove source_id from config: {source_id}")

        _atomic_write_text(config_path, candidate_text)
    return config_path


_AUTO_HEAL_KEY_RE = re.compile(r"^([ \t]*)auto_heal:[ \t]*.*$")


def _update_source_auto_heal_block(
    raw_text: str,
    source_id: str,
    mode: AutoHealMode,
) -> str:
    lines = raw_text.splitlines(keepends=True)
    sources_idx: int | None = None
    for idx, line in enumerate(lines):
        if _SOURCES_HEADER_RE.match(line.rstrip("\r\n")):
            sources_idx = idx
            break
    if sources_idx is None:
        raise ValueError(f"Unknown source_id: {source_id}")

    section_end = sources_idx + 1
    while section_end < len(lines):
        if _TOP_LEVEL_KEY_RE.match(lines[section_end].rstrip("\r\n")):
            break
        section_end += 1

    items_end = section_end
    if section_end < len(lines):
        while items_end > sources_idx + 1:
            stripped = lines[items_end - 1].strip()
            if not stripped or stripped.startswith("#"):
                items_end -= 1
            else:
                break

    item_starts: list[int] = []
    item_indent: int | None = None
    for idx in range(sources_idx + 1, items_end):
        match = _ANY_LIST_ITEM_RE.match(lines[idx])
        if match is None:
            continue
        indent_len = len(match.group(1))
        if item_indent is None:
            item_indent = indent_len
        if indent_len == item_indent:
            item_starts.append(idx)

    if not item_starts or item_indent is None:
        raise ValueError(f"Unknown source_id: {source_id}")

    target_span: tuple[int, int] | None = None
    for pos, start in enumerate(item_starts):
        next_boundary = item_starts[pos + 1] if pos + 1 < len(item_starts) else items_end
        block_end = next_boundary
        while block_end > start + 1:
            prev = lines[block_end - 1].strip()
            if prev.startswith("#"):
                block_end -= 1
            else:
                break
        parsed = yaml.safe_load("".join(lines[start:block_end]))
        if (
            isinstance(parsed, list)
            and len(parsed) == 1
            and isinstance(parsed[0], dict)
            and parsed[0].get("source_id") == source_id
        ):
            target_span = (start, block_end)
            break

    if target_span is None:
        raise ValueError(f"Unknown source_id: {source_id}")

    start, block_end = target_span
    newline = "\r\n" if lines[start].endswith("\r\n") else "\n"
    prop_indent = " " * (item_indent + 2)
    for idx in range(start + 1, block_end):
        line_stripped = lines[idx].rstrip("\r\n")
        trimmed = line_stripped.lstrip(" \t")
        if trimmed and not trimmed.startswith("#"):
            cand_indent = _line_indent(line_stripped)
            if cand_indent > item_indent:
                prop_indent = " " * cand_indent
                break

    prop_indent_len = len(prop_indent)
    existing_idx: int | None = None
    for idx in range(start + 1, block_end):
        line_no_eol = lines[idx].rstrip("\r\n")
        if _line_indent(line_no_eol) == prop_indent_len and _AUTO_HEAL_KEY_RE.match(line_no_eol):
            existing_idx = idx
            break

    if mode == AutoHealMode.OFF:
        if existing_idx is None:
            return raw_text
        new_lines = [*lines[:existing_idx], *lines[existing_idx + 1 :]]
        return "".join(new_lines)

    replacement_line = f"{prop_indent}auto_heal: {mode.value}{newline}"
    if existing_idx is not None:
        new_lines = [*lines[:existing_idx], replacement_line, *lines[existing_idx + 1 :]]
        return "".join(new_lines)

    insert_at = block_end
    while insert_at > start + 1 and not lines[insert_at - 1].strip():
        insert_at -= 1
    if insert_at > start and not lines[insert_at - 1].endswith(("\n", "\r\n")):
        lines[insert_at - 1] = f"{lines[insert_at - 1]}{newline}"
    new_lines = [*lines[:insert_at], replacement_line, *lines[insert_at:]]
    return "".join(new_lines)


def update_source_auto_heal_in_config(
    config_path: Path,
    source_id: str,
    mode: AutoHealMode,
) -> Path:
    """Atomically update a source's auto_heal mode in config.yaml while preserving comments."""
    with cross_process_file_lock(config_path):
        raw_text = read_text_with_retry(config_path, encoding="utf-8")
        raw = yaml.safe_load(raw_text)
        if not isinstance(raw, dict):
            raise ValueError(f"App config YAML must be a mapping: {config_path}")

        existing_sources = raw.get("sources")
        found = isinstance(existing_sources, list) and any(
            isinstance(entry, dict) and entry.get("source_id") == source_id
            for entry in existing_sources
        )
        if not found:
            raise ValueError(f"Unknown source_id: {source_id}")

        candidate_text = _update_source_auto_heal_block(raw_text, source_id, mode)

        with tempfile.TemporaryDirectory() as tmp_dir:
            tmp_root = Path(tmp_dir)
            tmp_cfg = tmp_root / "config.yaml"
            tmp_cfg.write_text(candidate_text, encoding="utf-8")

            existing_selectors_dir = config_path.parent / "selectors"
            tmp_selectors_dir = tmp_root / "selectors"
            if existing_selectors_dir.is_dir():
                tmp_selectors_dir.mkdir(parents=True, exist_ok=True)
                for sel_file in existing_selectors_dir.glob("*.yaml"):
                    if sel_file.is_file():
                        (tmp_selectors_dir / sel_file.name).write_text(
                            read_text_with_retry(sel_file, encoding="utf-8"),
                            encoding="utf-8",
                        )

            validated = load_app_config(tmp_cfg, environ=_dummy_env_for_yaml(candidate_text))
            matched = next((src for src in validated.sources if src.source_id == source_id), None)
            if matched is None or matched.auto_heal != mode:
                raise ValueError(
                    f"Failed to update auto_heal={mode.value!r} for source_id={source_id!r}"
                )

        _atomic_write_text(config_path, candidate_text)
    return config_path


_LOCAL_LLM_HOSTS = frozenset({"localhost", "127.0.0.1", "::1", "host.docker.internal"})


def is_byok_llm_configured(environ: Mapping[str, str] | None = None) -> tuple[bool, str]:
    """Validate BYOK LLM env config, requiring an API key for non-local endpoints."""
    env = os.environ if environ is None else environ
    base_url = env.get("FARAMIR_LLM_BASE_URL", "").strip()
    model = env.get("FARAMIR_LLM_MODEL", "").strip()
    if not base_url or not model:
        return False, "missing_base_url_or_model"
    parsed = urlparse(base_url)
    host = (parsed.hostname or "").strip().lower()
    if host not in _LOCAL_LLM_HOSTS:
        api_key = env.get("FARAMIR_LLM_API_KEY", "").strip()
        if not api_key:
            return False, "missing_api_key"
    return True, "ok"


@dataclass(frozen=True, slots=True)
class SelectorRollbackResult:
    """Outcome of reverting an active selector to its most recent prior version."""

    source_id: str
    previous_version: str
    previous_origin: SelectorOrigin
    restored_version: str
    restored_origin: SelectorOrigin
    restored_record: SelectorVersionRecord


_ROLLBACK_TRUSTED_ORIGINS = frozenset({SelectorOrigin.GIT_SEED, SelectorOrigin.HUMAN})


def rollback_source_selector(
    selector_repo: SelectorRepository,
    source_id: str,
) -> SelectorRollbackResult:
    """Activate the most recent prior selector version for source_id using existing repo ports."""
    active = selector_repo.get_active(source_id)
    if active is None:
        raise ValueError(f"No active selector found for source_id={source_id!r}")

    history = selector_repo.list_history(source_id, limit=50)
    different = [rec for rec in history if rec.spec_hash != active.spec_hash]
    if not different:
        raise ValueError(
            f"No prior selector version available to roll back for source_id={source_id!r}"
        )

    preferred = next(
        (
            rec
            for rec in different
            if rec.verified_at is not None or rec.created_by in _ROLLBACK_TRUSTED_ORIGINS
        ),
        different[0],
    )
    restored = selector_repo.save_version(
        preferred.model_copy(update={"is_active": True}),
        activate=True,
    )
    return SelectorRollbackResult(
        source_id=source_id,
        previous_version=format_selector_version(active),
        previous_origin=active.created_by,
        restored_version=format_selector_version(restored),
        restored_origin=restored.created_by,
        restored_record=restored,
    )


_LLM_ENV_KEYS: tuple[str, ...] = (
    "FARAMIR_LLM_BASE_URL",
    "FARAMIR_LLM_MODEL",
    "FARAMIR_LLM_API_KEY",
    "FARAMIR_LLM_MAX_TOKENS",
    "FARAMIR_LLM_DISABLE_THINKING",
)
_LLM_UNQUOTED_ENV_KEYS: frozenset[str] = frozenset(
    {"FARAMIR_LLM_MAX_TOKENS", "FARAMIR_LLM_DISABLE_THINKING"}
)
_LLM_OPTIONAL_ENV_KEYS: frozenset[str] = frozenset(
    {"FARAMIR_LLM_MAX_TOKENS", "FARAMIR_LLM_DISABLE_THINKING"}
)
_ENV_ASSIGN_RE = re.compile(r"^[ \t]*(?:#[ \t]*)?(?:export[ \t]+)?([A-Za-z_][A-Za-z0-9_]*)[ \t]*=")


def _reject_control_chars(value: str, field_name: str) -> None:
    if any(ord(ch) < 32 or ord(ch) == 127 for ch in value):
        raise ValueError(f"{field_name} must not contain newlines or control characters")


def _validate_llm_base_url(base_url: str) -> str:
    cleaned = base_url.strip()
    _reject_control_chars(cleaned, "FARAMIR_LLM_BASE_URL")
    if not cleaned:
        raise ValueError("FARAMIR_LLM_BASE_URL is required")
    parsed = urlsplit(cleaned)
    if parsed.scheme not in ("http", "https") or not parsed.hostname:
        raise ValueError("FARAMIR_LLM_BASE_URL must be a valid http:// or https:// URL")
    if parsed.username is not None or parsed.password is not None:
        raise ValueError("FARAMIR_LLM_BASE_URL must not embed username or password")
    return cleaned


def _format_dotenv_assignment(key: str, value: str) -> str:
    if key in _LLM_UNQUOTED_ENV_KEYS:
        return f"{key}={value}\n"
    escaped = value.replace("'", "\\'")
    return f"{key}='{escaped}'\n"


def _atomic_write_secret_text(target: Path, content: str) -> None:
    atomic_write_text_safe(target, content, newline="", mode=0o600)


def save_llm_env_settings(
    *,
    env_path: Path,
    base_url: str = "",
    model: str = "",
    api_key: str | None = None,
    keep_existing_key: bool = False,
    clear: bool = False,
    max_tokens: int | None = None,
    disable_thinking: bool | None = None,
) -> Path:
    """Atomically update BYOK FARAMIR_LLM_* keys in .env while preserving unrelated entries."""
    updates: dict[str, str | None]
    if clear:
        updates = {key: None for key in _LLM_ENV_KEYS}
    else:
        valid_url = _validate_llm_base_url(base_url)
        valid_model = model.strip()
        _reject_control_chars(valid_model, "FARAMIR_LLM_MODEL")
        if not valid_model:
            raise ValueError("FARAMIR_LLM_MODEL is required")
        updates = {
            "FARAMIR_LLM_BASE_URL": valid_url,
            "FARAMIR_LLM_MODEL": valid_model,
        }
        if not keep_existing_key:
            cleaned_key = (api_key or "").strip()
            _reject_control_chars(cleaned_key, "FARAMIR_LLM_API_KEY")
            updates["FARAMIR_LLM_API_KEY"] = cleaned_key if cleaned_key else None
        if max_tokens is not None:
            if (
                isinstance(max_tokens, bool)
                or not isinstance(max_tokens, int)
                or not (512 <= max_tokens <= 32768)
            ):
                raise ValueError(
                    "FARAMIR_LLM_MAX_TOKENS must be an integer between 512 and 32768"
                )
            updates["FARAMIR_LLM_MAX_TOKENS"] = str(max_tokens)
        else:
            updates["FARAMIR_LLM_MAX_TOKENS"] = None
        updates["FARAMIR_LLM_DISABLE_THINKING"] = "1" if disable_thinking is True else None

    with cross_process_file_lock(env_path):
        existing_lines = (
            read_text_with_retry(env_path, encoding="utf-8").splitlines(keepends=True)
            if env_path.is_file()
            else [
                "# Faramir local environment (auto-loaded from next to config.yaml)\n",
            ]
        )

        if not clear and keep_existing_key:
            parsed_existing = dotenv_values(stream=io.StringIO("".join(existing_lines)))
            preserved_key = str(parsed_existing.get("FARAMIR_LLM_API_KEY") or "").strip()
            if preserved_key:
                _reject_control_chars(preserved_key, "FARAMIR_LLM_API_KEY")
                updates["FARAMIR_LLM_API_KEY"] = preserved_key
            else:
                updates["FARAMIR_LLM_API_KEY"] = None

        seen_keys: set[str] = set()
        output_lines: list[str] = []
        for line in existing_lines:
            match = _ENV_ASSIGN_RE.match(line)
            if match is None:
                output_lines.append(line)
                continue
            key = match.group(1)
            if key not in updates:
                output_lines.append(line)
                continue
            if key in seen_keys:
                continue
            seen_keys.add(key)
            new_value = updates[key]
            if new_value is None:
                output_lines.append(f"# {key}=\n")
            else:
                output_lines.append(_format_dotenv_assignment(key, new_value))

        missing_keys = [
            key
            for key in _LLM_ENV_KEYS
            if key in updates
            and key not in seen_keys
            and (updates[key] is not None or key not in _LLM_OPTIONAL_ENV_KEYS)
        ]
        if missing_keys:
            if output_lines and not output_lines[-1].endswith("\n"):
                output_lines[-1] = f"{output_lines[-1]}\n"
            for key in missing_keys:
                new_value = updates[key]
                if new_value is None:
                    output_lines.append(f"# {key}=\n")
                else:
                    output_lines.append(_format_dotenv_assignment(key, new_value))

        _atomic_write_secret_text(env_path, "".join(output_lines))

    usage_path = llm_usage_path_for_workspace(config_dir=env_path.resolve().parent)
    if usage_path is not None:
        LlmBudgetAndCircuitGuard(usage_path).reset_circuit_breaker()
    return env_path


def build_source_config_from_preview(
    preview: DiscoveryPreview,
    *,
    keywords: Sequence[str] = (),
    preset: ExtractionPreset = ExtractionPreset.MENTION,
    fields: Sequence[ExtractionFieldSpec] = (),
    allow_browser_fallback: bool = False,
    http_profile: HttpProfile = HttpProfile.POLITE,
    proxy_url: str | None = None,
    auto_heal: AutoHealMode = AutoHealMode.OFF,
    selector_yaml_override: str | None = None,
) -> tuple[SourceConfig, str | None]:
    """Build a validated SourceConfig and optional custom selector YAML from a DiscoveryPreview."""
    selector_yaml = (
        selector_yaml_override
        if selector_yaml_override is not None
        else preview.custom_selector_yaml
    )
    effective_allow_browser = (
        False
        if preview.connector_type == ConnectorType.JSON_API
        else (allow_browser_fallback or preview.rendered_by_browser)
    )
    use_inferred = (
        (
            preview.connector_type == ConnectorType.JSON_API
            or (
                preview.connector_type == ConnectorType.STATIC_HTML
                and preview.custom_selector_config is not None
                and preview.custom_selector_config.embedded_state is not None
            )
        )
        and preset == ExtractionPreset.MENTION
        and not fields
    )
    effective_preset = preview.preset if use_inferred else preset
    effective_fields = preview.fields if use_inferred else tuple(fields)
    cleaned_keywords = tuple(kw.strip() for kw in keywords if kw.strip())
    source = SourceConfig(
        source_id=preview.source_id,
        connector_type=preview.connector_type,
        base_url=preview.base_url,
        keywords=cleaned_keywords,
        preset=effective_preset,
        fields=effective_fields,
        allow_browser_fallback=effective_allow_browser,
        http_profile=http_profile,
        proxy_url=proxy_url,
        auto_heal=auto_heal,
        selector_path=(
            f"selectors/{preview.source_id}.yaml" if selector_yaml is not None else None
        ),
    )
    return source, selector_yaml


def is_playwright_available() -> bool:
    """Return True when the optional playwright package is importable."""
    return importlib.util.find_spec("playwright") is not None


def persist_discovery_memory(
    preview: DiscoveryPreview,
    *,
    memory_dir: Path | None,
) -> SitePlaybook | None:
    """Persist requires_js=True into site memory when a saved source required browser rendering."""
    if (
        memory_dir is None
        or not preview.contract_passed
        or not preview.rendered_by_browser
        or preview.connector_type == ConnectorType.JSON_API
    ):
        return None
    domain = normalize_domain_key(preview.base_url)
    if domain is None:
        return None
    try:
        return FileSiteMemoryStore(memory_dir).record_facts(domain, requires_js=True)
    except Exception as exc:
        logger.warning(
            "Failed to persist requires_js site memory for %s: %s",
            domain,
            type(exc).__name__,
        )
        return None


def persist_discovery_playbook(
    preview: DiscoveryPreview,
    *,
    memory_dir: Path | None,
) -> SitePlaybook | None:
    """Persist verified discovery facts into FileSiteMemoryStore for same-domain reuse."""
    if memory_dir is None or not preview.contract_passed:
        return None
    domain = normalize_domain_key(preview.base_url)
    if domain is None:
        return None

    spec = preview.custom_selector_config
    requires_js: bool | None = (
        True
        if (preview.rendered_by_browser and preview.connector_type != ConnectorType.JSON_API)
        else None
    )
    verified_item_selector: str | None = None
    verified_detail_link_selector: str | None = None
    verified_pagination_mode: str | None = None
    verified_extra_fields: tuple[str, ...] | None = None

    if preview.connector_type == ConnectorType.STATIC_HTML and spec is not None:
        if spec.embedded_state is None and spec.item_selector.startswith(("css:", "xpath:")):
            verified_item_selector = spec.item_selector
        if spec.detail_page is not None:
            verified_detail_link_selector = spec.detail_page.link_selector
        verified_pagination_mode = spec.pagination.mode.value
        if spec.extra_fields:
            verified_extra_fields = tuple(sorted(spec.extra_fields.keys()))

    store = FileSiteMemoryStore(memory_dir)
    for attempt in range(3):
        try:
            return store.record_facts(
                domain,
                requires_js=requires_js,
                verified_preset=preview.preset.value,
                verified_item_selector=verified_item_selector,
                verified_detail_link_selector=verified_detail_link_selector,
                verified_pagination_mode=verified_pagination_mode,
                verified_extra_fields=verified_extra_fields,
                last_verified_at=datetime.now(UTC),
                last_status="succeeded",
            )
        except PermissionError as exc:
            if attempt < 2:
                time.sleep(0.025 * (attempt + 1))
                continue
            logger.warning(
                "Failed to persist discovery playbook for %s: %s",
                domain,
                type(exc).__name__,
            )
            return None
        except Exception as exc:
            logger.warning(
                "Failed to persist discovery playbook for %s: %s",
                domain,
                type(exc).__name__,
            )
            return None
    return None


_MINIMAL_WORKSPACE_CONFIG_YAML = (
    "# Faramir configuration (auto-initialized)\n"
    "# Uses local SQLite (faramir.db) by default; set DATABASE_URL for PostgreSQL 16.\n"
    "\n"
    'database_url: "${DATABASE_URL:-sqlite:///faramir.db}"\n'
    "schedule_interval_minutes: 360\n"
    'user_agent: "FaramirBot/0.6 (+https://github.com/gnbaba/Faramir)"\n'
    "default_rate_limit_seconds: 1.0\n"
    'health_host: "127.0.0.1"\n'
    "health_port: 8080\n"
    "tag_rules: []\n"
    "sources: []\n"
)


def ensure_minimal_workspace_config(config_path: Path) -> bool:
    """Create a minimal SQLite config.yaml atomically if absent without overwriting."""
    if config_path.exists():
        return False
    write_config_safely(_MINIMAL_WORKSPACE_CONFIG_YAML, config_path, force=False)
    return True


_MCP_STARTER_CONFIG_YAML = (
    "# Faramir configuration (auto-initialized by `faramir mcp --allow-writes --auto-init`)\n"
    "# Uses local SQLite (faramir.db) by default; set DATABASE_URL for PostgreSQL 16.\n"
    "\n"
    'database_url: "${DATABASE_URL:-sqlite:///faramir.db}"\n'
    "schedule_interval_minutes: 360\n"
    'user_agent: "FaramirBot/0.6 (+https://github.com/gnbaba/Faramir)"\n'
    "default_rate_limit_seconds: 1.0\n"
    'health_host: "127.0.0.1"\n'
    "health_port: 8080\n"
    "tag_rules: []\n"
    "sources: []\n"
)


def ensure_mcp_workspace_initialized(config_path: Path) -> bool:
    """Create a minimal SQLite starter config.yaml if absent without overwriting existing files."""
    if config_path.exists():
        return False

    with tempfile.TemporaryDirectory() as tmp_dir:
        check_path = Path(tmp_dir) / "config.yaml"
        check_path.write_text(_MCP_STARTER_CONFIG_YAML, encoding="utf-8")
        load_app_config(check_path, environ={})

    config_path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(
        dir=config_path.parent,
        prefix=f".{config_path.name}.",
        suffix=".tmp",
    )
    tmp_path = Path(tmp_name)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            handle.write(_MCP_STARTER_CONFIG_YAML)
        try:
            os.link(tmp_path, config_path)
            return True
        except FileExistsError:
            return False
        except OSError:
            if config_path.exists():
                return False
            os.replace(tmp_path, config_path)
            return True
    finally:
        if tmp_path.exists():
            with contextlib.suppress(OSError):
                tmp_path.unlink()


def build_mcp_client_config(
    config_path: Path,
    *,
    allow_writes: bool = False,
    auto_init: bool = False,
) -> dict[str, Any]:
    """Build a secret-free MCP client config snippet with Windows .venv shim resolution."""
    exe_name = "faramir.exe" if os.name == "nt" else "faramir"
    venv_shim = Path(sys.executable).with_name(exe_name)
    resolved_config = str(config_path.resolve())
    if venv_shim.is_file():
        command = str(venv_shim)
        args = ["mcp", "--config", resolved_config]
    elif (which_shim := shutil.which("faramir")) is not None:
        command = which_shim
        args = ["mcp", "--config", resolved_config]
    else:
        command = sys.executable
        args = ["-m", "faramir.interfaces.cli", "mcp", "--config", resolved_config]
    if allow_writes:
        args.append("--allow-writes")
    if auto_init:
        args.append("--auto-init")
    return {
        "mcpServers": {
            "faramir": {
                "command": command,
                "args": args,
            }
        }
    }


@dataclass
class DiscoveryContainer:
    """Context-managed HTTP-only container for SourceDiscoveryService (zero DB pool)."""

    service: SourceDiscoveryService
    http_client: httpx.Client
    llm_client: httpx.Client | None
    llm_enabled: bool
    cancel_token: CancellationToken | None = None
    probe_http_client: httpx.Client | None = None
    curl_fetcher: CurlCffiHttpFetcher | None = None
    _closed: bool = field(default=False, init=False, repr=False)

    def __enter__(self) -> DiscoveryContainer:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        self.close()

    def close(self) -> None:
        """Idempotently close all HTTP and optional LLM clients."""
        if self._closed:
            return
        self._closed = True
        if self.cancel_token is not None:
            if self.curl_fetcher is not None:
                self.cancel_token.unregister(self.curl_fetcher)
            if self.llm_client is not None:
                self.cancel_token.unregister(self.llm_client)
            if self.probe_http_client is not None:
                self.cancel_token.unregister(self.probe_http_client)
            self.cancel_token.unregister(self.http_client)
        _close_quietly(self.curl_fetcher, "curl_fetcher")
        _close_quietly(self.llm_client, "llm_client")
        _close_quietly(self.probe_http_client, "probe_http_client")
        _close_quietly(self.http_client, "http_client")


def _build_cookie_free_probe_client(
    *, timeout: float = 30.0, proxy_url: str | None = None
) -> httpx.Client:
    """Create an isolated httpx.Client that never sends or retains cookies/auth headers."""

    def _strip_auth_headers(request: httpx.Request) -> None:
        request.headers.pop("cookie", None)
        request.headers.pop("authorization", None)
        request.headers.pop("proxy-authorization", None)

    client: httpx.Client | None = None

    def _clear_cookies(_response: httpx.Response) -> None:
        if client is not None:
            client.cookies.clear()

    client_kwargs: dict[str, Any] = {
        "timeout": timeout,
        "verify": _default_ssl_context(),
        "event_hooks": {
            "request": [_strip_auth_headers],
            "response": [_clear_cookies],
        },
    }
    if proxy_url is not None:
        client_kwargs["proxy"] = proxy_url
    client = httpx.Client(**client_kwargs)
    return client


def build_discovery_service(
    *,
    user_agent: str = "FaramirBot/0.6 (+https://github.com/gnbaba/Faramir)",
    default_rate_limit_seconds: float = 1.0,
    enable_llm: bool = True,
    environ: Mapping[str, str] | None = None,
    cancel_token: CancellationToken | None = None,
    memory_dir: Path | None = None,
    allow_browser_fallback: bool = False,
    http_profile: HttpProfile = HttpProfile.POLITE,
    proxy_url: str | None = None,
    browser_semaphore: threading.Semaphore | None = None,
    llm_guard: LlmBudgetAndCircuitGuard | None = None,
) -> DiscoveryContainer:
    """Wire an HTTP-only SourceDiscoveryService with optional boundary-guarded LLM drafting."""
    http_client: httpx.Client | None = None
    probe_http_client: httpx.Client | None = None
    llm_client: httpx.Client | None = None
    curl_fetcher: CurlCffiHttpFetcher | None = None
    try:
        env = os.environ if environ is None else environ
        allow_private_hosts = _parse_bool_env(env, "FARAMIR_ALLOW_PRIVATE_HOSTS", False)
        url_validator = functools.partial(
            validate_public_http_url,
            allow_private_hosts=allow_private_hosts,
        )
        http_client = (
            httpx.Client(timeout=30.0, verify=_default_ssl_context(), proxy=proxy_url)
            if proxy_url is not None
            else httpx.Client(timeout=30.0, verify=_default_ssl_context())
        )
        if cancel_token is not None:
            cancel_token.register(http_client)
        probe_http_client = _build_cookie_free_probe_client(
            timeout=30.0, proxy_url=proxy_url
        )
        if cancel_token is not None:
            cancel_token.register(probe_http_client)
        robots = ProtegoRobotsPolicy(
            http_client, user_agent=user_agent, url_validator=url_validator
        )
        rate_limiter = DomainRateLimiter(default_interval_seconds=default_rate_limit_seconds)
        memory_store = FileSiteMemoryStore(memory_dir) if memory_dir is not None else None
        waf_fast_fail = _WAF_FAST_FAIL_STATUSES if allow_browser_fallback else frozenset()
        primary_fetcher: Fetcher
        if http_profile == HttpProfile.BROWSER or (
            allow_browser_fallback and is_curl_cffi_available()
        ):
            curl_fetcher = CurlCffiHttpFetcher(
                robots,
                rate_limiter,
                http_cache=None,
                proxy_url=proxy_url,
                cancel_token=cancel_token,
                url_validator=url_validator,
                fast_fail_waf_statuses=waf_fast_fail,
                robots_user_agent=user_agent,
            )
            primary_fetcher = curl_fetcher
        else:
            primary_fetcher = CompliantHttpFetcher(
                http_client,
                robots,
                rate_limiter,
                http_cache=None,
                user_agent=user_agent,
                cancel_token=cancel_token,
                url_validator=url_validator,
                proxy_url=proxy_url,
                fast_fail_waf_statuses=waf_fast_fail,
            )
        direct_http_fetcher = CompliantHttpFetcher(
            probe_http_client,
            robots,
            rate_limiter,
            http_cache=None,
            user_agent=user_agent,
            cancel_token=cancel_token,
            url_validator=url_validator,
            proxy_url=proxy_url,
        )
        browser_renderer: BrowserRenderer | None = (
            PlaywrightBrowserRenderer(
                browser_semaphore=browser_semaphore,
                allow_private_hosts=allow_private_hosts,
                proxy_url=proxy_url,
            )
            if allow_browser_fallback
            else None
        )
        fetcher: Fetcher = (
            FallbackBrowserFetcher(
                primary=primary_fetcher,
                browser_renderer=browser_renderer,
                robots_policy=robots,
                rate_limiter=rate_limiter,
                user_agent=user_agent,
                memory_store=memory_store,
                cancel_token=cancel_token,
                capture_json_responses=True,
            )
            if browser_renderer is not None
            else primary_fetcher
        )
        registry = build_default_registry()
        validator = DataContractValidator()

        def _default_spec_loader(
            connector_type: ConnectorType,
            source_id: str,
        ) -> tuple[SelectorConfig, DataContract]:
            spec, _ = load_selector_config(registry.get_default_selector_path(connector_type))
            contract = load_data_contract(
                registry.get_default_contract_path(connector_type),
                source_id=source_id,
            )
            return spec, contract

        selector_drafter: SelectorDrafter | None = None
        llm_enabled = False
        if enable_llm:
            env = os.environ if environ is None else environ
            llm_base_url = env.get("FARAMIR_LLM_BASE_URL", "").strip()
            llm_model = env.get("FARAMIR_LLM_MODEL", "").strip()
            llm_api_key = env.get("FARAMIR_LLM_API_KEY", "").strip() or None
            if llm_base_url and llm_model:
                llm_max_tokens = _parse_bounded_int_env(
                    env, "FARAMIR_LLM_MAX_TOKENS", 8192, min_value=512, max_value=32768
                )
                llm_timeout_seconds = _parse_positive_float_env(
                    env, "FARAMIR_LLM_TIMEOUT_SECONDS", 90.0
                )
                llm_reasoning_effort = (
                    env.get("FARAMIR_LLM_REASONING_EFFORT", "").strip() or None
                )
                llm_disable_thinking = _parse_bool_env(env, "FARAMIR_LLM_DISABLE_THINKING", False)
                llm_client = httpx.Client(timeout=llm_timeout_seconds)
                if cancel_token is not None:
                    cancel_token.register(llm_client)
                effective_guard = llm_guard or LlmBudgetAndCircuitGuard(
                    llm_usage_path_for_workspace(memory_dir=memory_dir),
                    environ=env,
                )
                repairer = OpenAICompatibleRepairer(
                    base_url=llm_base_url,
                    model=llm_model,
                    client=llm_client,
                    api_key=llm_api_key,
                    max_tokens=llm_max_tokens,
                    timeout_seconds=llm_timeout_seconds,
                    reasoning_effort=llm_reasoning_effort,
                    disable_thinking=llm_disable_thinking,
                    cancel_token=cancel_token,
                    guard=effective_guard,
                )

                def _guarded_drafter(
                    doc: RawDocument,
                    template_spec: SelectorConfig,
                    extraction_schema: ExtractionSchema | None = None,
                    site_playbook: str | None = None,
                    *,
                    detail_doc: RawDocument | None = None,
                ) -> tuple[SelectorConfig, str] | None:
                    proposal = repairer.draft_static_html_selectors(
                        doc,
                        template_spec,
                        extraction_schema=extraction_schema,
                        site_playbook=site_playbook,
                        detail_doc=detail_doc,
                    )
                    if proposal is None:
                        return None
                    try:
                        candidate_spec = parse_selector_yaml(proposal.proposed_yaml)
                    except SelectorConfigError as exc:
                        logger.warning("Rejected drafted selector YAML: %s", exc)
                        return None
                    boundary_err = validate_repair_boundaries(template_spec, candidate_spec)
                    if boundary_err is not None:
                        logger.warning("Rejected drafted selector boundary: %s", boundary_err)
                        return None
                    return candidate_spec, proposal.proposed_yaml

                selector_drafter = _guarded_drafter
                llm_enabled = True

        service = SourceDiscoveryService(
            fetcher=fetcher,
            registry=registry,
            validator=validator,
            default_spec_loader=_default_spec_loader,
            selector_drafter=selector_drafter,
            memory_store=memory_store,
            robots_policy=robots,
            url_validator=url_validator,
            direct_http_fetcher=direct_http_fetcher,
            user_agent=user_agent,
            browser_renderer=browser_renderer,
            cancel_token=cancel_token,
        )
        return DiscoveryContainer(
            service=service,
            http_client=http_client,
            llm_client=llm_client,
            llm_enabled=llm_enabled,
            cancel_token=cancel_token,
            probe_http_client=probe_http_client,
            curl_fetcher=curl_fetcher,
        )
    except Exception:
        if cancel_token is not None:
            if curl_fetcher is not None:
                cancel_token.unregister(curl_fetcher)
            if llm_client is not None:
                cancel_token.unregister(llm_client)
            if probe_http_client is not None:
                cancel_token.unregister(probe_http_client)
            if http_client is not None:
                cancel_token.unregister(http_client)
        _close_quietly(curl_fetcher, "curl_fetcher")
        _close_quietly(llm_client, "llm_client")
        _close_quietly(probe_http_client, "probe_http_client")
        _close_quietly(http_client, "http_client")
        raise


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
    cancel_token: CancellationToken | None = None
    robots: RobotsPolicy | None = None
    rate_limiter: RateLimiter | None = None
    memory_store: SiteMemoryStore | None = None
    browser_renderer: BrowserRenderer | None = None
    browser_semaphore: threading.Semaphore | None = None
    config_dir: Path | None = None
    change_repo: ChangeEventRepository | None = None
    allow_private_hosts: bool = False
    url_validator: Callable[[str], str] | None = None
    llm_guard: LlmBudgetAndCircuitGuard | None = None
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
        if self.cancel_token is not None:
            if self.llm_client is not None:
                self.cancel_token.unregister(self.llm_client)
            if self.webhook_client is not None:
                self.cancel_token.unregister(self.webhook_client)
            self.cancel_token.unregister(self.http_client)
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
    cancel_token: CancellationToken | None = None,
    memory_dir: Path | None = None,
    config_dir: Path | None = None,
    browser_semaphore: threading.Semaphore | None = None,
    rate_limiter: RateLimiter | None = None,
    llm_guard: LlmBudgetAndCircuitGuard | None = None,
) -> AppContainer:
    """Wire all synchronous ports and adapters with cleanup on partial-init error."""
    pool: ClosablePool | None = None
    http_client: httpx.Client | None = None
    webhook_client: httpx.Client | None = None
    llm_client: httpx.Client | None = None

    try:
        mention_repo: MentionRepository
        run_repo: RunRepository
        checkpoint_repo: CheckpointRepository
        selector_repo: SelectorRepository
        quarantine_repo: QuarantineRepository
        change_repo: ChangeEventRepository
        http_cache: HttpCache
        if is_sqlite_url(config.database_url):
            sqlite_db = SqliteDatabase(config.database_url)
            pool = sqlite_db
            mention_repo = SqliteMentionRepository(sqlite_db)
            run_repo = SqliteRunRepository(sqlite_db)
            checkpoint_repo = SqliteCheckpointRepository(sqlite_db)
            selector_repo = SqliteSelectorRepository(sqlite_db)
            quarantine_repo = SqliteQuarantineRepository(sqlite_db)
            change_repo = SqliteChangeEventRepository(sqlite_db)
            http_cache = SqliteHttpCache(sqlite_db)
        else:
            pool_max_size = max(5, len(config.sources) + 2)
            pool = create_pool(config.database_url, min_size=1, max_size=pool_max_size)
            mention_repo = PostgresMentionRepository(pool)
            run_repo = PostgresRunRepository(pool)
            checkpoint_repo = PostgresCheckpointRepository(pool)
            selector_repo = PostgresSelectorRepository(pool)
            quarantine_repo = PostgresQuarantineRepository(pool)
            change_repo = PostgresChangeEventRepository(pool)
            http_cache = PostgresHttpCache(pool)

        active_env = os.environ if environ is None else environ
        allow_private_hosts = _parse_bool_env(active_env, "FARAMIR_ALLOW_PRIVATE_HOSTS", False)
        url_validator = functools.partial(
            validate_public_http_url,
            allow_private_hosts=allow_private_hosts,
        )

        http_client = httpx.Client(timeout=30.0, verify=_default_ssl_context())
        if cancel_token is not None:
            cancel_token.register(http_client)
        if config.alert_webhook_url is not None:
            webhook_client = httpx.Client(timeout=10.0, verify=_default_ssl_context())
            if cancel_token is not None:
                cancel_token.register(webhook_client)

        registry = build_default_registry()

        robots = ProtegoRobotsPolicy(
            http_client, user_agent=config.user_agent, url_validator=url_validator
        )
        effective_rate_limiter: RateLimiter = (
            rate_limiter
            if rate_limiter is not None
            else DomainRateLimiter(default_interval_seconds=config.default_rate_limit_seconds)
        )
        fetcher = CompliantHttpFetcher(
            http_client,
            robots,
            effective_rate_limiter,
            http_cache=http_cache,
            user_agent=config.user_agent,
            url_validator=url_validator,
        )

        sinks: list[AlertSink] = []
        if config.alert_webhook_url is not None and webhook_client is not None:
            sinks.append(
                WebhookAlertSink(
                    config.alert_webhook_url,
                    client=webhook_client,
                    payload_format=config.alert_webhook_format,
                    url_validator=url_validator,
                )
            )
        if config.alert_apprise_urls:
            if importlib.util.find_spec("apprise") is not None:
                sinks.append(
                    AppriseAlertSink(
                        config.alert_apprise_urls,
                        url_validator=url_validator,
                    )
                )
            else:
                logger.warning(
                    "%d Apprise alert URL(s) configured, but 'apprise' is not installed. "
                    "Install optional alerts support with: "
                    "uv tool install --with apprise faramir-cli "
                    "(or pip install 'faramir-cli[alerts]').",
                    len(config.alert_apprise_urls),
                )

        alert_sink: AlertSink
        if not sinks:
            alert_sink = LoggingAlertSink()
        elif len(sinks) == 1:
            alert_sink = sinks[0]
        else:
            alert_sink = CompositeAlertSink(sinks)

        validator = DataContractValidator()
        fixture_runner = GoldenFixtureRunner(validator=validator)
        normalizer = MentionNormalizer()
        deduplicator = TwoStageDeduplicator(mention_repo)
        tagger = RuleBasedTagger(tuple(rule.to_tag_rule() for rule in config.tag_rules))
        memory_store = FileSiteMemoryStore(memory_dir) if memory_dir is not None else None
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
            memory_store=memory_store,
            change_repo=change_repo,
            url_validator=url_validator,
            sitemaps_lookup=robots.sitemaps,
        )

        healing_engine: SelfHealingEngine | None = None
        replayer: QuarantineReplayer | None = None
        llm_enabled = False
        effective_llm_guard = llm_guard or LlmBudgetAndCircuitGuard(
            llm_usage_path_for_workspace(memory_dir=memory_dir, config_dir=config_dir),
            environ=active_env,
        )

        if include_healing:
            repairer: OpenAICompatibleRepairer | None = None
            if enable_llm:
                env = os.environ if environ is None else environ
                llm_base_url = env.get("FARAMIR_LLM_BASE_URL", "").strip()
                llm_model = env.get("FARAMIR_LLM_MODEL", "").strip()
                llm_api_key = env.get("FARAMIR_LLM_API_KEY", "").strip() or None
                if llm_base_url and llm_model:
                    llm_max_tokens = _parse_bounded_int_env(
                        env, "FARAMIR_LLM_MAX_TOKENS", 8192, min_value=512, max_value=32768
                    )
                    llm_timeout_seconds = _parse_positive_float_env(
                        env, "FARAMIR_LLM_TIMEOUT_SECONDS", 90.0
                    )
                    llm_reasoning_effort = (
                        env.get("FARAMIR_LLM_REASONING_EFFORT", "").strip() or None
                    )
                    llm_disable_thinking = _parse_bool_env(
                        env, "FARAMIR_LLM_DISABLE_THINKING", False
                    )
                    llm_client = httpx.Client(timeout=llm_timeout_seconds)
                    if cancel_token is not None:
                        cancel_token.register(llm_client)
                    repairer = OpenAICompatibleRepairer(
                        base_url=llm_base_url,
                        model=llm_model,
                        client=llm_client,
                        api_key=llm_api_key,
                        max_tokens=llm_max_tokens,
                        timeout_seconds=llm_timeout_seconds,
                        reasoning_effort=llm_reasoning_effort,
                        disable_thinking=llm_disable_thinking,
                        cancel_token=cancel_token,
                        guard=effective_llm_guard,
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
                structural_synthesizer=DeterministicStructuralSynthesizer(),
                memory_store=memory_store,
            )
            replayer = QuarantineReplayer(
                mention_repo=mention_repo,
                quarantine_repo=quarantine_repo,
                validator=validator,
                normalizer=normalizer,
                deduplicator=deduplicator,
                tagger=tagger,
                keyword_matcher=matches_source_keywords,
                change_repo=change_repo,
                change_differ=ChangeDiffer(),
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
            cancel_token=cancel_token,
            robots=robots,
            rate_limiter=effective_rate_limiter,
            memory_store=memory_store,
            browser_renderer=PlaywrightBrowserRenderer(
                browser_semaphore=browser_semaphore,
                allow_private_hosts=allow_private_hosts,
            ),
            browser_semaphore=browser_semaphore,
            config_dir=config_dir,
            change_repo=change_repo,
            allow_private_hosts=allow_private_hosts,
            url_validator=url_validator,
            llm_guard=effective_llm_guard,
        )
    except Exception:
        if cancel_token is not None:
            if llm_client is not None:
                cancel_token.unregister(llm_client)
            if webhook_client is not None:
                cancel_token.unregister(webhook_client)
            if http_client is not None:
                cancel_token.unregister(http_client)
        _close_quietly(llm_client, "llm_client")
        _close_quietly(webhook_client, "webhook_client")
        _close_quietly(http_client, "http_client")
        _close_quietly(pool, "pool")
        raise


def build_healing_verification_inputs(
    container: AppContainer,
    source: SourceConfig,
    fixtures_dir: Path | None = None,
    *,
    contract: DataContract | None = None,
) -> tuple[tuple[FixtureCaseSpec, ...], SourceVerificationContext]:
    """Build fixture cases and source-scoped verification context for self-healing."""
    effective_contract = (
        contract
        if contract is not None
        else resolve_source_contract(
            source,
            container.registry,
            base_dir=container.config_dir,
        )
    )
    baseline = container.run_repo.get_volume_baseline(
        source.source_id,
        effective_contract.volume_rule.window_days,
    )
    is_builtin_template = (
        source.selector_path is None
        and source.preset == ExtractionPreset.MENTION
        and not source.fields
    )
    if is_builtin_template:
        resolved_fixtures_dir = (
            fixtures_dir if fixtures_dir is not None else resolve_default_fixtures_dir()
        )
        fixture_cases = discover_fixture_cases(source.connector_type, resolved_fixtures_dir)
        return (
            fixture_cases,
            SourceVerificationContext(
                volume_baseline=baseline,
                allow_activation_without_connector_fixtures=False,
            ),
        )

    recent = container.mention_repo.list_mentions(source_id=source.source_id, limit=5)
    anchor_urls = tuple(m.canonical_url for m in recent if m.canonical_url)
    anchor_titles = tuple(m.title for m in recent if m.title)

    schema = resolve_extraction_schema(source)
    numeric_fields: list[str] = []
    for field_spec in schema.fields:
        if field_spec.field_type not in (ExtractionFieldType.PRICE, ExtractionFieldType.NUMBER):
            continue
        if field_spec.required or any(
            (m.extra_fields.get(field_spec.name) is not None)
            or (getattr(m, field_spec.name, None) is not None)
            for m in recent
        ):
            numeric_fields.append(field_spec.name)

    return (
        (),
        SourceVerificationContext(
            volume_baseline=baseline,
            anchor_urls=anchor_urls,
            anchor_titles=anchor_titles,
            anchor_numeric_fields=tuple(numeric_fields),
            allow_activation_without_connector_fixtures=True,
        ),
    )


def resolve_or_seed_source_selector(
    container: AppContainer,
    source: SourceConfig,
    *,
    force_activate: bool = False,
) -> SelectorVersionRecord:
    """Seed selector YAML from disk when present, or fall back to an active DB selector."""
    selector_path = resolve_source_selector_path(
        source,
        container.registry,
        base_dir=container.config_dir,
    )
    if selector_path.exists():
        selector_config, spec_yaml = load_selector_config(selector_path)
        record = SelectorVersionRecord.from_spec(
            source_id=source.source_id,
            spec=selector_config,
            spec_yaml=spec_yaml,
            created_by=SelectorOrigin.GIT_SEED,
        )
        return container.selector_repo.seed_from_yaml(
            record,
            force_activate=force_activate,
        )

    active_record = container.selector_repo.get_active(source.source_id)
    if active_record is not None:
        logger.warning(
            "Selector file missing for source %s (%s); using active DB selector version %s",
            source.source_id,
            selector_path,
            format_selector_version(active_record),
        )
        parse_selector_yaml(active_record.spec_yaml)
        return active_record

    load_selector_config(selector_path)
    raise SelectorConfigError(f"Failed to read selector config {selector_path}")


def seed_source_selectors(
    container: AppContainer,
    *,
    source_ids: Collection[str] | None = None,
    force_activate: bool = False,
) -> dict[str, SelectorVersionRecord]:
    """Idempotently seed configured sources' selector YAML into selector_versions."""
    allowed_ids = set(source_ids) if source_ids is not None else None
    seeded: dict[str, SelectorVersionRecord] = {}
    for source in container.config.sources:
        if allowed_ids is not None and source.source_id not in allowed_ids:
            continue
        seeded[source.source_id] = resolve_or_seed_source_selector(
            container,
            source,
            force_activate=force_activate,
        )
    return seeded


_MIN_INLINE_LLM_DEADLINE_SECONDS = 5.0
_MAX_INLINE_LLM_TIMEOUT_SECONDS = 25.0


def _resolve_memory_dir_for_container(container: AppContainer) -> Path | None:
    if isinstance(container.memory_store, FileSiteMemoryStore):
        return container.memory_store.memory_dir
    if container.config_dir is not None:
        return container.config_dir / "memory"
    return None


def _iso_utc_str(ts: datetime) -> str:
    if ts.tzinfo is None or ts.utcoffset() is None:
        return ts.replace(tzinfo=UTC).isoformat()
    return ts.astimezone(UTC).isoformat()


def _serialize_auto_heal_record(record: AutoHealAttemptRecord) -> dict[str, Any]:
    out: dict[str, Any] = {
        "attempt_timestamps": [_iso_utc_str(ts) for ts in record.attempt_timestamps],
    }
    if record.spec_hash is not None:
        out["spec_hash"] = record.spec_hash
    if record.failed_spec_hash is not None:
        out["failed_spec_hash"] = record.failed_spec_hash
    if record.last_attempt_at is not None:
        out["last_attempt_at"] = _iso_utc_str(record.last_attempt_at)
    if record.last_status is not None:
        out["last_status"] = record.last_status
    return out


def _load_auto_heal_record(
    container: AppContainer,
    source: SourceConfig,
) -> AutoHealAttemptRecord | None:
    domain = normalize_domain_key(source.base_url)
    if domain is None:
        return None
    playbook: SitePlaybook | None = None
    if container.memory_store is not None:
        playbook = container.memory_store.load(domain)
    else:
        memory_dir = _resolve_memory_dir_for_container(container)
        if memory_dir is not None:
            playbook = FileSiteMemoryStore(memory_dir).load(domain)
    if playbook is None:
        return None
    return playbook.auto_heal_attempts.get(source.source_id)


def _save_auto_heal_record(
    container: AppContainer,
    source: SourceConfig,
    record: AutoHealAttemptRecord | None,
    *,
    outcome_status: str | None = None,
    auto_heal_status: str | None = None,
) -> None:
    if (
        outcome_status in _NON_CONSUMING_AUTO_HEAL_STATUSES
        or auto_heal_status in _NON_CONSUMING_AUTO_HEAL_STATUSES
    ):
        return
    domain = normalize_domain_key(source.base_url)
    if domain is None:
        return
    memory_dir = _resolve_memory_dir_for_container(container)
    if memory_dir is None:
        return

    base_dir = memory_dir.resolve()
    target = (base_dir / f"{domain}.md").resolve()
    if not target.is_relative_to(base_dir):
        return

    with cross_process_file_lock(target):
        existing_fm: dict[str, Any] = {"domain": domain, "requires_js": False}
        body = ""
        if target.is_file():
            try:
                raw_text = read_text_with_retry(target, encoding="utf-8")
            except (OSError, UnicodeDecodeError) as exc:
                logger.warning(
                    "Failed to read site memory %s for cooldown update: %s", target, exc
                )
                return
            status, parsed_fm, parsed_body = split_markdown_frontmatter(raw_text)
            if status == "corrupt":
                logger.warning(
                    "Refusing to update cooldown in corrupt site memory frontmatter: %s", target
                )
                return
            if status == "ok" and parsed_fm is not None:
                existing_fm = dict(parsed_fm)
            body = parsed_body

        raw_attempts = existing_fm.get("auto_heal_attempts")
        attempts_map: dict[str, Any] = (
            dict(raw_attempts) if isinstance(raw_attempts, dict) else {}
        )
        if record is None:
            attempts_map.pop(source.source_id, None)
        else:
            attempts_map[source.source_id] = _serialize_auto_heal_record(record)

        if attempts_map:
            existing_fm["auto_heal_attempts"] = attempts_map
        else:
            existing_fm.pop("auto_heal_attempts", None)

        existing_fm.setdefault("domain", domain)
        existing_fm.setdefault("requires_js", False)
        try:
            SitePlaybook.model_validate(
                {**existing_fm, "domain": domain, "operator_notes": body}
            )
        except Exception as exc:
            logger.warning(
                "Skipping invalid auto-heal cooldown serialization for %s: %s", domain, exc
            )
            return

        dumped = yaml.safe_dump(existing_fm, sort_keys=False, allow_unicode=True)
        atomic_write_text_safe(target, f"---\n{dumped}---\n{body}", newline="")


def _build_inline_llm_repairer(
    environ: Mapping[str, str] | None,
    *,
    cancel_token: CancellationToken | None,
    deadline_monotonic: float | None,
    llm_guard: LlmBudgetAndCircuitGuard | None = None,
) -> tuple[SelectorRepairer | None, httpx.Client | None, str | None]:
    byok_ok, byok_reason = is_byok_llm_configured(environ)
    if not byok_ok:
        return None, None, "skipped_byok_unconfigured"

    env = os.environ if environ is None else environ
    configured_timeout = _parse_positive_float_env(env, "FARAMIR_LLM_TIMEOUT_SECONDS", 90.0)
    effective_timeout = configured_timeout
    if deadline_monotonic is not None:
        remaining = deadline_monotonic - time.monotonic()
        if remaining < _MIN_INLINE_LLM_DEADLINE_SECONDS:
            return None, None, "skipped_deadline"
        effective_timeout = min(remaining, _MAX_INLINE_LLM_TIMEOUT_SECONDS)

    llm_base_url = env.get("FARAMIR_LLM_BASE_URL", "").strip()
    llm_model = env.get("FARAMIR_LLM_MODEL", "").strip()
    llm_api_key = env.get("FARAMIR_LLM_API_KEY", "").strip() or None
    llm_max_tokens = _parse_bounded_int_env(
        env, "FARAMIR_LLM_MAX_TOKENS", 8192, min_value=512, max_value=32768
    )
    llm_reasoning_effort = env.get("FARAMIR_LLM_REASONING_EFFORT", "").strip() or None
    llm_disable_thinking = _parse_bool_env(env, "FARAMIR_LLM_DISABLE_THINKING", False)

    llm_client = httpx.Client(timeout=effective_timeout)
    if cancel_token is not None:
        cancel_token.register(llm_client)
    try:
        repairer = OpenAICompatibleRepairer(
            base_url=llm_base_url,
            model=llm_model,
            client=llm_client,
            api_key=llm_api_key,
            max_tokens=llm_max_tokens,
            timeout_seconds=effective_timeout,
            reasoning_effort=llm_reasoning_effort,
            disable_thinking=llm_disable_thinking,
            cancel_token=cancel_token,
            deadline_monotonic=deadline_monotonic,
            guard=llm_guard,
        )
    except Exception:
        if cancel_token is not None:
            cancel_token.unregister(llm_client)
        _close_quietly(llm_client, "inline_llm_client")
        raise
    return repairer, llm_client, None


def promote_replayed_scrape_run(
    run_repo: RunRepository,
    run: ScrapeRun,
    *,
    outcome: HealOutcome,
    replay_outcome: ReplayOutcome | None,
    auto_heal_mode: str,
    auto_heal_status: str | None = None,
    extra_run_meta: Mapping[str, Any] | None = None,
) -> ScrapeRun:
    """Persist auto-heal metadata and promote a replayed quarantined run to SUCCEEDED."""
    resolved_status = auto_heal_status if auto_heal_status is not None else outcome.status
    auto_heal_replayed = bool(replay_outcome is not None and replay_outcome.replayed)
    auto_heal_replay_status = replay_outcome.status if replay_outcome is not None else None
    auto_heal_items_recovered = (
        replay_outcome.items_upserted if auto_heal_replayed and replay_outcome is not None else 0
    )
    replayed_deduped = (
        replay_outcome.items_deduped if auto_heal_replayed and replay_outcome is not None else 0
    )
    replayed_dropped = (
        replay_outcome.items_dropped if auto_heal_replayed and replay_outcome is not None else 0
    )
    repaired_version = (
        format_selector_version(outcome.activated_record)
        if outcome.activated and outcome.activated_record is not None
        else None
    )

    updated_meta: dict[str, Any] = {
        **run.run_meta,
        "auto_heal_mode": auto_heal_mode,
        "auto_heal_status": resolved_status,
        "auto_heal_activated": outcome.activated,
        "auto_heal_replayed": auto_heal_replayed,
        "auto_heal_replay_status": auto_heal_replay_status,
        "auto_heal_items_recovered": auto_heal_items_recovered,
    }
    if repaired_version is not None:
        updated_meta["auto_heal_selector_version"] = repaired_version
    if extra_run_meta:
        updated_meta.update(extra_run_meta)

    updates: dict[str, Any] = {"run_meta": updated_meta}
    if auto_heal_replayed:
        updates["status"] = RunStatus.SUCCEEDED
        updates["items_upserted"] = run.items_upserted + auto_heal_items_recovered
        updates["items_deduped"] = run.items_deduped + replayed_deduped
        updates["items_dropped"] = run.items_dropped + replayed_dropped
        updates["contract_passed"] = True
        updates["error_message"] = None
        if repaired_version is not None:
            updates["selector_version"] = repaired_version

    updated_run = run.model_copy(update=updates)
    run_repo.finish_run(updated_run)
    return updated_run


def _emit_deferred_quarantine_or_recovery_alert(
    container: AppContainer,
    source: SourceConfig,
    run: ScrapeRun,
    *,
    fallback_status: str | None = None,
) -> None:
    """Emit exactly one accurate alert after deferred quarantine auto-heal completes."""
    meta = run.run_meta
    raw_batch_id = meta.get("quarantine_batch_id")
    batch_id = str(raw_batch_id) if raw_batch_id is not None else None
    raw_status = meta.get("auto_heal_status")
    auto_heal_status = (
        str(raw_status)
        if raw_status is not None
        else (fallback_status or "unhealed")
    )
    activated = bool(meta.get("auto_heal_activated"))
    replayed = bool(meta.get("auto_heal_replayed"))
    replay_status = meta.get("auto_heal_replay_status")
    raw_recovered = meta.get("auto_heal_items_recovered", 0)
    items_recovered = int(raw_recovered) if isinstance(raw_recovered, int) else 0
    selector_version = str(meta.get("auto_heal_selector_version") or run.selector_version)

    severity: AlertSeverity
    title: str
    message: str
    details: dict[str, Any]

    if activated and (
        replayed or replay_status == "listing_stage_requires_live_crawl"
    ):
        severity = AlertSeverity.INFO
        title = f"Auto-healed source '{source.source_id}'"
        if replayed:
            message = (
                f"Auto-healed via {auto_heal_status} ({selector_version}); "
                f"recovered {items_recovered} item(s)."
            )
        else:
            message = (
                f"Auto-healed listing selector via {auto_heal_status} "
                f"({selector_version}); live crawl required on next run."
            )
        details = {
            "batch_id": batch_id,
            "auto_heal_status": auto_heal_status,
            "selector_version": selector_version,
            "items_recovered": items_recovered,
        }
    elif auto_heal_status == "skipped_interstitial":
        severity = AlertSeverity.WARNING
        title = f"Source '{source.source_id}' soft-blocked (interstitial)"
        message = (
            (run.error_message or "").strip()
            or f"Source '{source.source_id}' returned an interstitial soft-block page."
        )
        details = {
            "batch_id": batch_id,
            "interstitial_block": meta.get("interstitial_block"),
            "interstitial_evidence": meta.get("interstitial_evidence"),
        }
    else:
        severity = AlertSeverity.CRITICAL
        title = f"Quarantined: {source.source_id}"
        message = (run.error_message or "").strip() or "Contract failed"
        details = {
            "batch_id": batch_id,
            "auto_heal_status": auto_heal_status,
        }

    try:
        container.alert_sink.send(
            HealthAlert(
                source_id=source.source_id,
                severity=severity,
                title=title,
                message=message,
                created_at=datetime.now(UTC),
                run_id=run.run_id,
                details=details,
            )
        )
    except Exception as exc:
        logger.warning("Failed to dispatch deferred alert %s: %s", title, exc)


def _run_inline_auto_heal(
    container: AppContainer,
    source: SourceConfig,
    run: ScrapeRun,
    *,
    active_record: SelectorVersionRecord,
    connector: Any,
    contract: DataContract,
    cancel_token: CancellationToken | None,
    deadline_monotonic: float | None,
    environ: Mapping[str, str] | None,
) -> ScrapeRun:
    pending = container.quarantine_repo.list_pending(source_id=source.source_id)
    matching = [batch for batch in pending if batch.run_id == run.run_id]
    if not matching:
        return run
    batch = max(matching, key=lambda item: item.created_at)

    now = datetime.now(UTC)
    broken_spec_hash = active_record.spec_hash
    existing_attempt = _load_auto_heal_record(container, source)
    allowed, _skip_reason = can_attempt_auto_heal(
        existing_attempt,
        broken_spec_hash=broken_spec_hash,
        now=now,
    )
    if not allowed:
        cooldown_meta: dict[str, Any] = {
            **run.run_meta,
            "auto_heal_mode": source.auto_heal.value,
            "auto_heal_status": "skipped_cooldown",
            "auto_heal_activated": False,
            "auto_heal_replayed": False,
            "auto_heal_replay_status": None,
            "auto_heal_items_recovered": 0,
        }
        updated_run = run.model_copy(update={"run_meta": cooldown_meta})
        container.run_repo.finish_run(updated_run)
        return updated_run

    repairer: SelectorRepairer | None = None
    local_llm_client: httpx.Client | None = None
    byok_skipped_reason: str | None = None
    if source.auto_heal == AutoHealMode.FULL:
        repairer, local_llm_client, byok_skipped_reason = _build_inline_llm_repairer(
            environ,
            cancel_token=cancel_token,
            deadline_monotonic=deadline_monotonic,
            llm_guard=container.llm_guard,
        )

    try:
        memory_replayer = SelectorMemoryReplayer(
            selector_repo=container.selector_repo,
            spec_loader=parse_selector_yaml,
            validator=container.validator,
            fixture_runner=container.fixture_runner,
        )
        engine = SelfHealingEngine(
            selector_repo=container.selector_repo,
            quarantine_repo=container.quarantine_repo,
            memory_replayer=memory_replayer,
            spec_loader=parse_selector_yaml,
            validator=container.validator,
            fixture_runner=container.fixture_runner,
            repairer=repairer,
            structural_synthesizer=DeterministicStructuralSynthesizer(),
            memory_store=container.memory_store,
        )
        fixture_cases, source_verification = build_healing_verification_inputs(
            container,
            source,
            resolve_default_fixtures_dir(environ),
            contract=contract,
        )
        outcome = engine.heal_batch(
            batch=batch,
            parser=connector.parser,
            source=source,
            current_spec=parse_selector_yaml(active_record.spec_yaml),
            current_spec_yaml=active_record.spec_yaml,
            contract=contract,
            fixture_cases=fixture_cases,
            source_verification=source_verification,
            cancel_token=cancel_token,
        )
    finally:
        if local_llm_client is not None:
            if cancel_token is not None:
                cancel_token.unregister(local_llm_client)
            _close_quietly(local_llm_client, "inline_llm_client")

    auto_heal_status: str = outcome.status
    if (
        not outcome.activated
        and source.auto_heal == AutoHealMode.FULL
        and byok_skipped_reason is not None
        and outcome.status not in {"skipped_interstitial", "skipped"}
    ):
        auto_heal_status = byok_skipped_reason

    is_non_consuming = (
        outcome.status in _NON_CONSUMING_AUTO_HEAL_STATUSES
        or auto_heal_status in _NON_CONSUMING_AUTO_HEAL_STATUSES
    )
    if not is_non_consuming:
        is_transient = outcome.diagnostic is not None and not outcome.diagnostic.permanent
        updated_attempt = update_auto_heal_attempt(
            existing_attempt,
            broken_spec_hash=broken_spec_hash,
            outcome_status=auto_heal_status,
            activated=outcome.activated,
            now=now,
            is_transient=is_transient,
        )
        _save_auto_heal_record(
            container,
            source,
            updated_attempt,
            outcome_status=outcome.status,
            auto_heal_status=auto_heal_status,
        )

    replay_outcome: ReplayOutcome | None = None
    if outcome.activated and outcome.activated_record is not None:
        replayer = container.replayer or QuarantineReplayer(
            mention_repo=container.mention_repo,
            quarantine_repo=container.quarantine_repo,
            validator=container.validator,
            normalizer=MentionNormalizer(),
            deduplicator=TwoStageDeduplicator(container.mention_repo),
            tagger=RuleBasedTagger(
                tuple(rule.to_tag_rule() for rule in container.config.tag_rules)
            ),
            keyword_matcher=matches_source_keywords,
            change_repo=container.change_repo,
            change_differ=ChangeDiffer(),
        )
        repaired_spec = parse_selector_yaml(outcome.activated_record.spec_yaml)
        repaired_version = format_selector_version(outcome.activated_record)
        replay_outcome = replayer.replay_batch(
            batch=batch.model_copy(update={"status": QuarantineStatus.HEALED}),
            parser=connector.parser,
            source=source,
            selector_config=repaired_spec,
            contract=contract,
            selector_version=repaired_version,
        )

    extra_meta: dict[str, Any] | None = (
        {"auto_heal_tier1_status": outcome.status}
        if byok_skipped_reason is not None and not outcome.activated
        else None
    )
    return promote_replayed_scrape_run(
        container.run_repo,
        run,
        outcome=outcome,
        replay_outcome=replay_outcome,
        auto_heal_mode=source.auto_heal.value,
        auto_heal_status=auto_heal_status,
        extra_run_meta=extra_meta,
    )


def _resolve_source_storage_state_path(
    source: SourceConfig,
    config_dir: Path | None,
) -> Path | None:
    if source.storage_state_path is None:
        return None
    candidate = Path(source.storage_state_path)
    if config_dir is not None and not candidate.is_absolute():
        return (config_dir / candidate).resolve()
    return candidate


def _build_source_fetcher(
    container: AppContainer,
    source: SourceConfig,
    *,
    effective_spec: SelectorConfig,
    effective_token: CancellationToken | None,
    source_resources: list[object],
) -> Fetcher:
    waf_fast_fail = _WAF_FAST_FAIL_STATUSES if source.allow_browser_fallback else frozenset()
    can_build_custom = container.robots is not None and container.rate_limiter is not None

    primary_fetcher: Fetcher = container.fetcher
    if can_build_custom and container.robots is not None and container.rate_limiter is not None:
        if source.http_profile == HttpProfile.BROWSER or (
            source.allow_browser_fallback and is_curl_cffi_available()
        ):
            curl_fetcher = CurlCffiHttpFetcher(
                container.robots,
                container.rate_limiter,
                http_cache=container.http_cache,
                proxy_url=source.proxy_url,
                cancel_token=effective_token,
                url_validator=container.url_validator,
                fast_fail_waf_statuses=waf_fast_fail,
                robots_user_agent=container.config.user_agent,
            )
            source_resources.append(curl_fetcher)
            primary_fetcher = curl_fetcher
        elif source.proxy_url is not None:
            proxy_client = httpx.Client(timeout=30.0, proxy=source.proxy_url)
            if effective_token is not None:
                effective_token.register(proxy_client)
            source_resources.append(proxy_client)
            primary_fetcher = CompliantHttpFetcher(
                proxy_client,
                container.robots,
                container.rate_limiter,
                http_cache=container.http_cache,
                user_agent=container.config.user_agent,
                cancel_token=effective_token,
                url_validator=container.url_validator,
                proxy_url=source.proxy_url,
                fast_fail_waf_statuses=waf_fast_fail,
            )
        elif waf_fast_fail:
            primary_fetcher = CompliantHttpFetcher(
                container.http_client,
                container.robots,
                container.rate_limiter,
                http_cache=container.http_cache,
                user_agent=container.config.user_agent,
                cancel_token=effective_token,
                url_validator=container.url_validator,
                fast_fail_waf_statuses=waf_fast_fail,
            )

    if not (
        source.allow_browser_fallback
        and container.robots is not None
        and container.rate_limiter is not None
    ):
        return primary_fetcher

    resolved_storage_state = _resolve_source_storage_state_path(source, container.config_dir)
    effective_renderer: BrowserRenderer | None
    if source.proxy_url is not None or resolved_storage_state is not None:
        effective_renderer = PlaywrightBrowserRenderer(
            browser_semaphore=container.browser_semaphore,
            allow_private_hosts=container.allow_private_hosts,
            proxy_url=source.proxy_url,
            storage_state_path=resolved_storage_state,
        )
    else:
        effective_renderer = container.browser_renderer

    if effective_renderer is None:
        return primary_fetcher

    return FallbackBrowserFetcher(
        primary=primary_fetcher,
        browser_renderer=effective_renderer,
        robots_policy=container.robots,
        rate_limiter=container.rate_limiter,
        user_agent=container.config.user_agent,
        memory_store=container.memory_store,
        cancel_token=effective_token,
        load_more=effective_spec.load_more,
        load_more_url=(source.base_url if effective_spec.load_more is not None else None),
    )


_MIN_BASELINE_RUNS_FOR_RATIO = 3
_POST_RUN_WEBHOOK_MAX_CHANGES = 20


def _is_missing_change_table_error(exc: Exception) -> bool:
    msg = str(exc).lower()
    return (
        "no such table: change_events" in msg
        or 'relation "change_events" does not exist' in msg
        or ("change_events" in msg and "does not exist" in msg)
    )


def _extract_dropped_reasons(run_meta: Mapping[str, Any]) -> dict[str, int]:
    raw = run_meta.get("dropped_reasons")
    if not isinstance(raw, Mapping):
        return {}
    cleaned: dict[str, int] = {}
    for key, val in raw.items():
        if isinstance(key, str) and isinstance(val, int) and not isinstance(val, bool) and val > 0:
            cleaned[key] = val
    return cleaned


def _extract_near_duplicates_clustered(run_meta: Mapping[str, Any]) -> int:
    raw = run_meta.get("near_duplicates_clustered", 0)
    if isinstance(raw, int) and not isinstance(raw, bool) and raw >= 0:
        return raw
    return 0


@dataclass(frozen=True, slots=True)
class SourceTrustSnapshot:
    """Unified per-source operational trust metrics shared across CLI, TUI, and MCP."""

    source_id: str
    connector_type: ConnectorType
    latest_run: ScrapeRun | None
    last_status: str
    items_fetched: int | None
    items_upserted: int | None
    items_deduped: int | None
    items_dropped: int | None
    http_not_modified: int
    dropped_reasons: dict[str, int]
    near_duplicates_clustered: int
    total_mentions: int
    baseline_run_count: int
    baseline_raw_median: float
    baseline_median: float | None
    baseline_ratio: float | None
    field_fill_rates: dict[str, float]
    selector_version: str | None
    selector_origin: str | None
    recent_changes_24h: int
    pending_quarantine: int


def collect_source_trust_snapshots(
    db: DbReadContainer,
    sources: Sequence[SourceConfig],
    *,
    source_id: str | None = None,
    baseline_window_days: int = 7,
    now: datetime | None = None,
) -> tuple[SourceTrustSnapshot, ...]:
    """Aggregate unified per-source Trust Signals using existing read-only repository ports."""
    targets = (
        tuple(src for src in sources if src.source_id == source_id)
        if source_id is not None
        else tuple(sources)
    )
    if not targets:
        return ()

    latest_runs = db.run_repo.get_latest_runs_by_source(source_id=source_id)
    mention_counts = db.mention_repo.count_by_source(source_id=source_id)
    pending_counts = db.quarantine_repo.count_pending_by_source(source_id=source_id)
    effective_now = (now or datetime.now(UTC)).astimezone(UTC)
    since_24h = effective_now - timedelta(hours=24)
    target_ids = tuple(src.source_id for src in targets)

    batch_selectors_fn = getattr(db.selector_repo, "get_active_by_sources", None)
    active_selectors_by_source: Mapping[str, SelectorVersionRecord] | None = (
        batch_selectors_fn(target_ids) if callable(batch_selectors_fn) else None
    )

    batch_baselines_fn = getattr(db.run_repo, "get_volume_baselines_by_sources", None)
    baselines_by_source: Mapping[str, VolumeBaseline] | None = (
        batch_baselines_fn(target_ids, days=baseline_window_days)
        if callable(batch_baselines_fn)
        else None
    )

    recent_changes_by_source: Mapping[str, int] | None = None
    if db.change_repo is not None:
        batch_changes_fn = getattr(db.change_repo, "count_changes_by_sources", None)
        if callable(batch_changes_fn):
            try:
                recent_changes_by_source = batch_changes_fn(target_ids, since=since_24h)
            except Exception as exc:
                if not _is_missing_change_table_error(exc):
                    raise
                recent_changes_by_source = {}

    snapshots: list[SourceTrustSnapshot] = []
    for src in targets:
        sid = src.source_id
        latest = latest_runs.get(sid)
        active_sel = (
            active_selectors_by_source.get(sid)
            if active_selectors_by_source is not None
            else db.selector_repo.get_active(sid)
        )
        if baselines_by_source is not None:
            baseline = baselines_by_source.get(
                sid,
                VolumeBaseline(source_id=sid, window_days=baseline_window_days),
            )
        else:
            baseline_fn = getattr(db.run_repo, "get_volume_baseline", None)
            baseline = (
                baseline_fn(sid, baseline_window_days)
                if callable(baseline_fn)
                else VolumeBaseline(source_id=sid, window_days=baseline_window_days)
            )

        has_baseline = baseline.run_count >= _MIN_BASELINE_RUNS_FOR_RATIO
        baseline_median = float(baseline.median_items) if has_baseline else None
        is_304_noop = (
            latest is not None
            and latest.http_not_modified > 0
            and latest.items_fetched == 0
        )
        if (
            has_baseline
            and baseline.median_items > 0.0
            and latest is not None
            and not is_304_noop
        ):
            baseline_ratio: float | None = round(latest.items_fetched / baseline.median_items, 2)
        else:
            baseline_ratio = None

        field_fill_rates: dict[str, float] = {}
        if latest is not None and latest.null_rates:
            for field_name, null_rate in sorted(latest.null_rates.items()):
                clamped_null = max(0.0, min(1.0, float(null_rate)))
                field_fill_rates[field_name] = round(1.0 - clamped_null, 4)

        if recent_changes_by_source is not None:
            recent_changes = int(recent_changes_by_source.get(sid, 0))
        elif db.change_repo is not None:
            recent_changes = 0
            try:
                recent_changes = db.change_repo.count_changes(source_id=sid, since=since_24h)
            except Exception as exc:
                if not _is_missing_change_table_error(exc):
                    raise
        else:
            recent_changes = 0

        snapshots.append(
            SourceTrustSnapshot(
                source_id=sid,
                connector_type=src.connector_type,
                latest_run=latest,
                last_status=latest.status.value if latest is not None else "never",
                items_fetched=latest.items_fetched if latest is not None else None,
                items_upserted=latest.items_upserted if latest is not None else None,
                items_deduped=latest.items_deduped if latest is not None else None,
                items_dropped=latest.items_dropped if latest is not None else None,
                http_not_modified=latest.http_not_modified if latest is not None else 0,
                dropped_reasons=_extract_dropped_reasons(latest.run_meta)
                if latest is not None
                else {},
                near_duplicates_clustered=_extract_near_duplicates_clustered(latest.run_meta)
                if latest is not None
                else 0,
                total_mentions=mention_counts.get(sid, 0),
                baseline_run_count=baseline.run_count,
                baseline_raw_median=float(baseline.median_items),
                baseline_median=baseline_median,
                baseline_ratio=baseline_ratio,
                field_fill_rates=field_fill_rates,
                selector_version=(
                    format_selector_version(active_sel) if active_sel is not None else None
                ),
                selector_origin=active_sel.created_by.value if active_sel is not None else None,
                recent_changes_24h=recent_changes,
                pending_quarantine=pending_counts.get(sid, 0),
            )
        )
    return tuple(snapshots)


@dataclass(frozen=True, slots=True)
class PostRunDeliverySummary:
    """Fault-isolated outcome of post-run recipe exports and webhook deliveries."""

    skipped_reason: str | None = None
    exported_files: tuple[str, ...] = ()
    exported_paths: tuple[str, ...] = ()
    webhooks_sent: int = 0
    errors: tuple[str, ...] = ()


def dispatch_post_run_deliveries(
    config_path: Path | None,
    config: AppConfig,
    source: SourceConfig,
    run: ScrapeRun,
    container: AppContainer,
    *,
    webhook_client: httpx.Client | None = None,
    now: datetime | None = None,
) -> PostRunDeliverySummary:
    """Run post_run_recipes and post_run_webhooks for a succeeded run with strict isolation."""
    _ = config
    if not source.post_run_recipes and not source.post_run_webhooks:
        return PostRunDeliverySummary(skipped_reason="no_deliveries_configured")
    if run.status != RunStatus.SUCCEEDED:
        return PostRunDeliverySummary(skipped_reason=f"run_status_{run.status.value}")
    if run.http_not_modified > 0 and run.items_upserted == 0:
        return PostRunDeliverySummary(skipped_reason="http_not_modified")

    effective_now = (now or datetime.now(UTC)).astimezone(UTC)
    base_dir = (
        config_path.resolve().parent
        if config_path is not None
        else (container.config_dir.resolve() if container.config_dir is not None else None)
    )

    exported_files: list[str] = []
    exported_paths: list[str] = []
    errors: list[str] = []

    if source.post_run_recipes:
        if base_dir is None:
            err_msg = (
                f"Cannot execute post_run_recipes for {source.source_id}: "
                "workspace config_dir is not set"
            )
            logger.warning(err_msg)
            errors.append(err_msg)
        else:
            recipes_dir = base_dir / "recipes"
            exports_dir = base_dir / "exports"
            compiler = MentionCompiler(
                container.mention_repo,
                change_repo=container.change_repo,
                run_repo=container.run_repo,
            )
            for slug in source.post_run_recipes:
                try:
                    recipe = load_recipe(recipes_dir, slug)
                    if recipe.filters.changed_only:
                        dataset = compiler.preview(
                            recipe,
                            run_ids={source.source_id: run.run_id},
                        )
                        if not dataset.rows:
                            logger.info(
                                "Skipping empty changed_only post-run recipe '%s' for source=%s",
                                slug,
                                source.source_id,
                            )
                            continue
                    else:
                        dataset = compiler.preview(recipe)
                    destination = resolve_recipe_output_path(
                        exports_dir,
                        recipe,
                        now=effective_now,
                    )
                    result = write_compiled_dataset(
                        dataset,
                        recipe,
                        destination,
                        compiled_at=effective_now,
                    )
                    exported_paths.append(result.output_path)
                    exported_files.append(Path(result.output_path).name)
                except Exception as exc:
                    safe_err = redact_webhook_text(str(exc).strip() or type(exc).__name__)
                    msg = f"post_run_recipe '{slug}' failed: {safe_err}"
                    logger.warning("Post-run recipe failed source=%s: %s", source.source_id, msg)
                    errors.append(msg)

    webhooks_sent = 0
    if source.post_run_webhooks:
        run_changes: tuple[ChangeEvent, ...] = ()
        if container.change_repo is not None:
            try:
                run_changes = tuple(
                    container.change_repo.list_changes(
                        source_id=source.source_id,
                        run_id=run.run_id,
                        limit=_POST_RUN_WEBHOOK_MAX_CHANGES,
                    )
                )
            except Exception as exc:
                if not _is_missing_change_table_error(exc):
                    logger.warning(
                        "Failed to load change preview for post-run webhook source=%s: %s",
                        source.source_id,
                        type(exc).__name__,
                    )

        raw_added = run.run_meta.get("changes_added", 0)
        raw_changed = run.run_meta.get("changes_changed", 0)
        raw_removed = run.run_meta.get("changes_removed", 0)
        payload: dict[str, Any] = {
            "event": "faramir.run.succeeded",
            "source_id": source.source_id,
            "run_id": str(run.run_id),
            "status": run.status.value,
            "items_fetched": run.items_fetched,
            "items_upserted": run.items_upserted,
            "changes_added": raw_added if isinstance(raw_added, int) else 0,
            "changes_changed": raw_changed if isinstance(raw_changed, int) else 0,
            "changes_removed": raw_removed if isinstance(raw_removed, int) else 0,
            "changed_items": [
                {
                    "external_id": ev.external_id,
                    "canonical_url": ev.canonical_url,
                    "title": ev.title,
                    "event_type": ev.event_type.value,
                    "field_name": ev.field_name,
                    "old_value": ev.old_value,
                    "new_value": ev.new_value,
                    "delta_pct": ev.delta_pct,
                }
                for ev in run_changes[:_POST_RUN_WEBHOOK_MAX_CHANGES]
            ],
            "exported_files": list(exported_files),
        }

        active_client = webhook_client if webhook_client is not None else container.webhook_client
        for webhook_url in source.post_run_webhooks:
            try:
                post_json_webhook(
                    webhook_url,
                    payload,
                    client=active_client,
                    timeout_seconds=10.0,
                    url_validator=container.url_validator,
                )
                webhooks_sent += 1
            except Exception as exc:
                safe_err = redact_webhook_text(str(exc).strip() or type(exc).__name__)
                msg = f"post_run_webhook failed: {safe_err}"
                logger.warning("Post-run webhook failed source=%s: %s", source.source_id, msg)
                errors.append(msg)

    return PostRunDeliverySummary(
        skipped_reason=None,
        exported_files=tuple(exported_files),
        exported_paths=tuple(exported_paths),
        webhooks_sent=webhooks_sent,
        errors=tuple(errors),
    )


def _attach_post_run_delivery_meta(
    run: ScrapeRun,
    summary: PostRunDeliverySummary,
) -> ScrapeRun:
    if summary.skipped_reason is not None:
        return run
    extra: dict[str, Any] = {}
    if summary.exported_files:
        extra["post_run_exported_files"] = list(summary.exported_files)
    if summary.webhooks_sent:
        extra["post_run_webhooks_sent"] = summary.webhooks_sent
    if summary.errors:
        extra["post_run_errors"] = list(summary.errors)
    if not extra:
        return run
    return run.model_copy(update={"run_meta": {**run.run_meta, **extra}})


def run_single_source(
    container: AppContainer,
    source: SourceConfig,
    *,
    cancel_token: CancellationToken | None = None,
    deadline_monotonic: float | None = None,
    environ: Mapping[str, str] | None = None,
    defer_quarantine_alert: bool | None = None,
) -> ScrapeRun:
    """Execute one scrape run using the freshest active selector version from DB."""
    effective_token = cancel_token or container.cancel_token
    if effective_token is not None:
        effective_token.raise_if_cancelled()
    contract = resolve_source_contract(
        source,
        container.registry,
        base_dir=container.config_dir,
    )
    active_record = container.selector_repo.get_active(source.source_id)
    if active_record is None:
        active_record = resolve_or_seed_source_selector(container, source)

    active_spec = parse_selector_yaml(active_record.spec_yaml)
    selector_version = format_selector_version(active_record)
    effective_spec = active_spec.model_copy(update={"version": selector_version})
    if effective_spec.load_more is not None and not source.allow_browser_fallback:
        raise BrowserUnavailableError(
            source.base_url,
            "load_more requires allow_browser_fallback: true in source config",
        )
    source_resources: list[object] = []
    try:
        effective_fetcher = _build_source_fetcher(
            container,
            source,
            effective_spec=effective_spec,
            effective_token=effective_token,
            source_resources=source_resources,
        )
        connector = container.registry.create(source.connector_type, effective_fetcher)
        inline_auto_heal = source.auto_heal != AutoHealMode.OFF
        effective_defer = (
            inline_auto_heal if defer_quarantine_alert is None else defer_quarantine_alert
        )
        run = container.orchestrator.run_source(
            source=source,
            connector=connector,
            selector_config=effective_spec,
            selector_version=selector_version,
            contract=contract,
            cancel_token=effective_token,
            defer_quarantine_alert=effective_defer,
        )
        final_run: ScrapeRun = run
        if (
            inline_auto_heal
            and isinstance(run, ScrapeRun)
            and run.status == RunStatus.QUARANTINED
        ):
            deferred = bool(run.run_meta.get("quarantine_alert_deferred"))
            if effective_token is not None and effective_token.is_cancelled:
                if deferred:
                    _emit_deferred_quarantine_or_recovery_alert(
                        container,
                        source,
                        run,
                        fallback_status="cancelled",
                    )
                return run
            try:
                healed_run = _run_inline_auto_heal(
                    container,
                    source,
                    run,
                    active_record=active_record,
                    connector=connector,
                    contract=contract,
                    cancel_token=effective_token,
                    deadline_monotonic=deadline_monotonic,
                    environ=environ,
                )
            except BaseException as exc:
                if deferred:
                    fallback_status = (
                        "cancelled" if isinstance(exc, JobCancelledError) else "error"
                    )
                    _emit_deferred_quarantine_or_recovery_alert(
                        container,
                        source,
                        run,
                        fallback_status=fallback_status,
                    )
                raise
            if deferred:
                _emit_deferred_quarantine_or_recovery_alert(
                    container,
                    source,
                    healed_run,
                    fallback_status="missing_batch",
                )
            final_run = healed_run

        if (
            isinstance(final_run, ScrapeRun)
            and (source.post_run_recipes or source.post_run_webhooks)
        ):
            delivery_summary = dispatch_post_run_deliveries(
                config_path=None,
                config=container.config,
                source=source,
                run=final_run,
                container=container,
            )
            final_run = _attach_post_run_delivery_meta(final_run, delivery_summary)
        return final_run
    finally:
        for resource in reversed(source_resources):
            if effective_token is not None and hasattr(resource, "close"):
                effective_token.unregister(resource)
            _close_quietly(resource, type(resource).__name__)


def domain_lock_key(url: str) -> str:
    """Return a normalized lowercase host key for per-domain serialization locks."""
    parsed = urlsplit(url)
    return (parsed.netloc or parsed.path or url).strip().lower()


def can_spawn_isolated_container(container: AppContainer) -> bool:
    """Return True when concurrent worker threads can safely open isolated DB containers."""
    if isinstance(container.pool, SqliteDatabase):
        return container.pool.target != ":memory:"
    return type(container.pool).__module__.startswith("psycopg_pool")


def _build_failed_scrape_run(source: SourceConfig, error_message: str) -> ScrapeRun:
    now = datetime.now(UTC)
    return ScrapeRun(
        run_id=uuid4(),
        source_id=source.source_id,
        connector_type=source.connector_type,
        selector_version="unknown",
        status=RunStatus.FAILED,
        started_at=now,
        finished_at=now,
        contract_passed=False,
        error_message=redact_webhook_text(error_message),
    )


def _select_run_targets(
    container: AppContainer,
    *,
    source_id: str | None,
    source_ids: Sequence[str] | None,
) -> tuple[tuple[SourceConfig, ...], set[str] | None]:
    requested: list[str] = []
    if source_id is not None:
        requested.append(source_id)
    if source_ids is not None:
        for sid in source_ids:
            if sid not in requested:
                requested.append(sid)

    if requested:
        by_id = {src.source_id: src for src in container.config.sources}
        selected: list[SourceConfig] = []
        for sid in requested:
            matched = by_id.get(sid)
            if matched is None:
                raise ValueError(f"Unknown source_id: {sid}")
            selected.append(matched)
        return tuple(selected), set(requested)

    enabled = tuple(
        src for src in container.config.sources if bool(getattr(src, "enabled", True))
    )
    return enabled, None


def _group_by_domain_preserving_order(
    items: Sequence[tuple[int, str]],
) -> dict[str, list[int]]:
    grouped: dict[str, list[int]] = {}
    for idx, url in items:
        host = domain_lock_key(url)
        grouped.setdefault(host, []).append(idx)
    return grouped


def _invoke_worker_container_factory(
    factory: Callable[..., AppContainer],
    parent: AppContainer,
    *,
    environ: Mapping[str, str] | None,
    cancel_token: CancellationToken | None,
    browser_semaphore: threading.Semaphore,
) -> AppContainer:
    kwargs: dict[str, Any] = {
        "include_healing": parent.healing_engine is not None,
        "enable_llm": parent.llm_enabled,
        "environ": environ,
        "cancel_token": cancel_token,
        "memory_dir": _resolve_memory_dir_for_container(parent),
        "config_dir": parent.config_dir,
    }
    params = inspect.signature(factory).parameters
    has_varkw = any(p.kind == inspect.Parameter.VAR_KEYWORD for p in params.values())
    if has_varkw or "browser_semaphore" in params:
        kwargs["browser_semaphore"] = browser_semaphore
    if has_varkw or "rate_limiter" in params:
        kwargs["rate_limiter"] = parent.rate_limiter
    if has_varkw or "llm_guard" in params:
        kwargs["llm_guard"] = parent.llm_guard
    return factory(parent.config, **kwargs)


def run_configured_sources(
    container: AppContainer,
    *,
    source_id: str | None = None,
    source_ids: Sequence[str] | None = None,
    concurrency: int | None = None,
    browser_concurrency: int | None = None,
    cancel_token: CancellationToken | None = None,
    deadline_monotonic: float | None = None,
    environ: Mapping[str, str] | None = None,
    on_source_complete: Callable[[ScrapeRun], None] | None = None,
    worker_container_factory: Callable[..., AppContainer] | None = None,
) -> tuple[ScrapeRun, ...]:
    """Seed selectors once and execute selected configured sources sequentially or concurrently."""
    effective_token = cancel_token or container.cancel_token
    if effective_token is not None:
        effective_token.raise_if_cancelled()

    targets, explicit_ids = _select_run_targets(
        container,
        source_id=source_id,
        source_ids=source_ids,
    )
    if explicit_ids is not None:
        seed_source_selectors(container, source_ids=explicit_ids)
    else:
        seed_source_selectors(container)

    if not targets:
        return ()

    effective_concurrency = (
        container.config.max_concurrency if concurrency is None else concurrency
    )
    if not (1 <= effective_concurrency <= 8):
        raise ValueError("concurrency must be between 1 and 8")

    effective_browser_concurrency = (
        container.config.max_browser_concurrency
        if browser_concurrency is None
        else browser_concurrency
    )
    if not (1 <= effective_browser_concurrency <= 2):
        raise ValueError("browser_concurrency must be between 1 and 2")

    # Zero-overhead sequential fast path
    if effective_concurrency == 1 or len(targets) <= 1:
        runs: list[ScrapeRun] = []
        for source in targets:
            if effective_token is not None:
                effective_token.raise_if_cancelled()
            run = run_single_source(
                container,
                source,
                cancel_token=effective_token,
                deadline_monotonic=deadline_monotonic,
                environ=environ,
            )
            runs.append(run)
            if on_source_complete is not None:
                on_source_complete(run)
        return tuple(runs)

    # Bounded concurrent path with per-domain serialization, isolated DB containers,
    # shared Playwright semaphore, per-source fault isolation, and deterministic ordering.
    domain_groups = _group_by_domain_preserving_order(
        [(idx, src.base_url) for idx, src in enumerate(targets)]
    )
    domain_locks: dict[str, threading.Lock] = {
        host: threading.Lock() for host in domain_groups
    }
    browser_semaphore = threading.Semaphore(effective_browser_concurrency)
    callback_lock = threading.Lock()
    cancelled_event = threading.Event()
    results_by_index: dict[int, ScrapeRun] = {}
    use_isolated_worker = worker_container_factory is not None or can_spawn_isolated_container(
        container
    )
    factory_fn: Callable[..., AppContainer] = worker_container_factory or build_container

    def _run_domain_group(host: str, indices: list[int]) -> None:
        lock = domain_locks[host]
        for idx in indices:
            if effective_token is not None and effective_token.is_cancelled:
                cancelled_event.set()
                return
            source = targets[idx]
            with lock:
                if effective_token is not None and effective_token.is_cancelled:
                    cancelled_event.set()
                    return
                worker_container: AppContainer | None = None
                try:
                    active_container = container
                    if use_isolated_worker:
                        worker_container = _invoke_worker_container_factory(
                            factory_fn,
                            container,
                            environ=environ,
                            cancel_token=effective_token,
                            browser_semaphore=browser_semaphore,
                        )
                        active_container = worker_container
                    run = run_single_source(
                        active_container,
                        source,
                        cancel_token=effective_token,
                        deadline_monotonic=deadline_monotonic,
                        environ=environ,
                    )
                except JobCancelledError:
                    cancelled_event.set()
                    return
                except Exception as exc:
                    logger.warning(
                        "Concurrent run failed for source=%s (%s: %s)",
                        source.source_id,
                        type(exc).__name__,
                        exc,
                    )
                    run = _build_failed_scrape_run(
                        source,
                        f"{type(exc).__name__}: {exc}",
                    )
                finally:
                    if worker_container is not None:
                        worker_container.close()

            results_by_index[idx] = run
            if on_source_complete is not None:
                with callback_lock:
                    on_source_complete(run)

    max_workers = min(effective_concurrency, len(domain_groups), 8)
    with concurrent.futures.ThreadPoolExecutor(
        max_workers=max_workers,
        thread_name_prefix="faramir-run",
    ) as executor:
        futures = [
            executor.submit(_run_domain_group, host, indices)
            for host, indices in domain_groups.items()
        ]
        for future in futures:
            future.result()

    if cancelled_event.is_set() or (
        effective_token is not None and effective_token.is_cancelled
    ):
        raise JobCancelledError("Cancelled by operator")

    return tuple(results_by_index[idx] for idx in range(len(targets)))


@dataclass(frozen=True, slots=True)
class BulkDiscoveryItemResult:
    """Per-URL outcome produced by `discover_url_batch` in original file order."""

    index: int
    url: str
    preview: DiscoveryPreview | None = None
    error: str | None = None


def discover_url_batch(
    urls: Sequence[str],
    *,
    existing_source_ids: Sequence[str] = (),
    keywords: Sequence[str] = (),
    preset: ExtractionPreset = ExtractionPreset.MENTION,
    fields: Sequence[ExtractionFieldSpec] = (),
    allow_browser_fallback: bool = False,
    crawl_details: bool = False,
    http_profile: HttpProfile = HttpProfile.POLITE,
    proxy_url: str | None = None,
    enable_llm: bool = True,
    memory_dir: Path | None = None,
    concurrency: int = 3,
    browser_concurrency: int = 1,
    discovery_factory: Callable[..., Any] = build_discovery_service,
    cancel_token: CancellationToken | None = None,
) -> tuple[BulkDiscoveryItemResult, ...]:
    """Discover a URL batch concurrently across domains while serializing same-domain URLs."""
    if not (1 <= concurrency <= 8):
        raise ValueError("concurrency must be between 1 and 8")
    if not (1 <= browser_concurrency <= 2):
        raise ValueError("browser_concurrency must be between 1 and 2")
    if not urls:
        return ()

    results_by_index: dict[int, BulkDiscoveryItemResult] = {}
    valid_items: list[tuple[int, str]] = []
    for idx, candidate_url in enumerate(urls):
        try:
            validate_http_url(candidate_url)
        except ValueError as exc:
            results_by_index[idx] = BulkDiscoveryItemResult(
                index=idx,
                url=candidate_url,
                error=f"Invalid URL: {redact_webhook_text(str(exc))}",
            )
            continue
        valid_items.append((idx, candidate_url))

    if not valid_items:
        return tuple(results_by_index[i] for i in range(len(urls)))

    domain_groups = _group_by_domain_preserving_order(valid_items)
    domain_locks: dict[str, threading.Lock] = {
        host: threading.Lock() for host in domain_groups
    }
    browser_semaphore = threading.Semaphore(browser_concurrency)

    base_discovery_kwargs: dict[str, Any] = {
        "enable_llm": enable_llm,
        "memory_dir": memory_dir,
        "allow_browser_fallback": allow_browser_fallback,
    }
    if http_profile != HttpProfile.POLITE:
        base_discovery_kwargs["http_profile"] = http_profile
    if proxy_url is not None:
        base_discovery_kwargs["proxy_url"] = proxy_url

    factory_params = inspect.signature(discovery_factory).parameters
    factory_has_varkw = any(
        p.kind == inspect.Parameter.VAR_KEYWORD for p in factory_params.values()
    )
    if cancel_token is not None and (factory_has_varkw or "cancel_token" in factory_params):
        base_discovery_kwargs["cancel_token"] = cancel_token
    if "browser_semaphore" in factory_params:
        base_discovery_kwargs["browser_semaphore"] = browser_semaphore

    def _discover_single(discovery: Any, idx: int, candidate_url: str) -> None:
        if cancel_token is not None:
            cancel_token.raise_if_cancelled()
        try:
            preview = discovery.service.discover(
                candidate_url,
                existing_source_ids=tuple(existing_source_ids),
                keywords=keywords,
                preset=preset,
                fields=fields,
                allow_browser_fallback=allow_browser_fallback,
                crawl_details=crawl_details,
            )
        except (FaramirError, ValueError, RuntimeError) as exc:
            results_by_index[idx] = BulkDiscoveryItemResult(
                index=idx,
                url=candidate_url,
                error=redact_webhook_text(str(exc).strip() or type(exc).__name__),
            )
            return

        if preview.contract_passed and not preview.needs_manual_selectors:
            persist_discovery_playbook(preview, memory_dir=memory_dir)

        results_by_index[idx] = BulkDiscoveryItemResult(
            index=idx,
            url=candidate_url,
            preview=preview,
        )

    if concurrency == 1 or len(domain_groups) <= 1:
        with discovery_factory(**base_discovery_kwargs) as discovery:
            for idx, candidate_url in valid_items:
                _discover_single(discovery, idx, candidate_url)
        return tuple(results_by_index[i] for i in range(len(urls)))

    def _discover_domain_group(host: str, indices: list[int]) -> None:
        with domain_locks[host], discovery_factory(**base_discovery_kwargs) as discovery:
            for idx in indices:
                _discover_single(discovery, idx, urls[idx])

    max_workers = min(concurrency, len(domain_groups), 8)
    with concurrent.futures.ThreadPoolExecutor(
        max_workers=max_workers,
        thread_name_prefix="faramir-discover",
    ) as executor:
        futures = [
            executor.submit(_discover_domain_group, host, indices)
            for host, indices in domain_groups.items()
        ]
        for future in futures:
            future.result()

    return tuple(results_by_index[i] for i in range(len(urls)))
