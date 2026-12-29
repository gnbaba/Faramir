from __future__ import annotations

import contextlib
import importlib.util
import logging
import os
import re
import sqlite3
import sys
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal
from urllib.parse import quote, urlsplit

import yaml
from dotenv import dotenv_values
from pydantic import ValidationError

from faramir import __version__
from faramir.connectors.registry import ConnectorRegistry, build_default_registry
from faramir.domain.enums import ConnectorType
from faramir.domain.exceptions import SelectorConfigError
from faramir.domain.llm_catalog import (
    ModelTier,
    classify_llm_model,
    detect_key_provider_mismatch,
    mask_api_key,
    scrub_secrets,
)
from faramir.infrastructure.config import (
    AppConfig,
    detect_llm_env_shadowing,
    load_app_config,
    load_dotenv_if_present,
    load_selector_config,
    resolve_config_path,
)
from faramir.infrastructure.db.sqlite.database import parse_sqlite_url
from faramir.infrastructure.llm.llm_guard import (
    LlmBudgetAndCircuitGuard,
    llm_usage_path_for_workspace,
)
from faramir.infrastructure.llm.openai_repairer import (
    probe_llm_completion,
    probe_llm_endpoint,
)
from faramir.interfaces.bootstrap import (
    discover_fixture_cases,
    is_sqlite_url,
    resolve_default_fixtures_dir,
    resolve_default_migrations_dir,
    resolve_source_contract,
    resolve_source_selector_path,
)

CheckStatus = Literal["pass", "warn", "fail", "skip"]

_LOGGER = logging.getLogger(__name__)
_SECRET_URL_RE = re.compile(r"([a-zA-Z][a-zA-Z0-9+.-]*://)([^/\s@]+@)")
_BEARER_RE = re.compile(r"(Bearer\s+)\S+", re.IGNORECASE)
_TRUTHY_FLAG_VALUES = frozenset({"1", "true", "yes"})
_BUNDLED_CONNECTORS: tuple[ConnectorType, ...] = (
    ConnectorType.DISCOURSE,
    ConnectorType.HACKER_NEWS,
    ConnectorType.JSON_API,
    ConnectorType.RSS_ATOM,
    ConnectorType.STATIC_HTML,
)


@dataclass(frozen=True)
class DoctorCheck:
    """Single read-only diagnostic result for `faramir doctor`."""

    name: str
    status: CheckStatus
    summary: str
    remediation: str | None = None

    def to_dict(self) -> dict[str, Any]:
        """Serialize this diagnostic check into a JSON-safe dictionary."""
        return {
            "name": self.name,
            "status": self.status,
            "summary": self.summary,
            "remediation": self.remediation,
        }


@dataclass(frozen=True)
class DoctorReport:
    """Aggregated read-only environment and workspace diagnostic report."""

    version: str
    python_version: str
    config_path: str
    config_source: str
    checks: tuple[DoctorCheck, ...]

    @property
    def has_failures(self) -> bool:
        """Return True when one or more checks failed."""
        return any(check.status == "fail" for check in self.checks)

    def to_dict(self) -> dict[str, Any]:
        """Serialize the full diagnostic report into a JSON-safe dictionary."""
        return {
            "version": self.version,
            "python_version": self.python_version,
            "config_path": self.config_path,
            "config_source": self.config_source,
            "ok": not self.has_failures,
            "checks": [check.to_dict() for check in self.checks],
        }


def redact_database_url(url: str) -> str:
    """Mask embedded credentials in URLs while keeping sqlite:/// paths readable."""
    if url.startswith("sqlite:///"):
        return url
    return _SECRET_URL_RE.sub(r"\1***@", url)


def _sanitize_text(text: str, secret: str | None = None) -> str:
    cleaned = _SECRET_URL_RE.sub(r"\1***@", text.strip())
    cleaned = _BEARER_RE.sub(r"\1***", cleaned)
    secrets = (secret,) if secret else ()
    cleaned = scrub_secrets(cleaned, secrets)
    return cleaned


def _describe_config_source(
    explicit: Path | None,
    environ: Mapping[str, str],
) -> str:
    if explicit is not None:
        return "explicit --config"
    if environ.get("FARAMIR_CONFIG", "").strip():
        return "FARAMIR_CONFIG"
    if environ.get("FARAMIR_CONFIG_PATH", "").strip():
        return "FARAMIR_CONFIG_PATH"
    if Path("config.yaml").exists():
        return "local ./config.yaml"
    if environ.get("FARAMIR_HOME", "").strip():
        return "global via FARAMIR_HOME"
    return "global ~/.faramir/config.yaml"


def _load_effective_environ(
    resolved_config: Path,
    environ: Mapping[str, str] | None,
) -> tuple[dict[str, str], bool]:
    """Load sibling .env without mutating os.environ when an explicit environ is provided."""
    if environ is None:
        dotenv_loaded = load_dotenv_if_present(resolved_config)
        return dict(os.environ), dotenv_loaded is not None

    merged = dict(environ)
    no_dotenv = str(merged.get("FARAMIR_NO_DOTENV", "")).strip().lower() in _TRUTHY_FLAG_VALUES
    if no_dotenv:
        return merged, False

    candidate = resolved_config.resolve().parent / ".env"
    try:
        if not candidate.is_file():
            return merged, False
        parsed_values = dotenv_values(candidate)
    except OSError as exc:
        _LOGGER.warning("Skipping unreadable .env file %s (%s)", candidate, type(exc).__name__)
        return merged, False

    for key, val in parsed_values.items():
        if val is not None and key not in merged:
            merged[key] = val
    return merged, True


def _list_expected_migrations(migrations_dir: Path) -> tuple[str, ...]:
    if not migrations_dir.is_dir():
        return ()
    return tuple(
        sorted(
            (p.name for p in migrations_dir.iterdir() if p.is_file() and p.suffix == ".sql"),
        )
    )


def _check_workspace_config(
    resolved_config: Path,
    config_source: str,
    active_env: Mapping[str, str],
    dotenv_present: bool,
) -> tuple[DoctorCheck, AppConfig | None]:
    dotenv_note = ".env present" if dotenv_present else "no .env"
    if not resolved_config.is_file():
        return (
            DoctorCheck(
                name="workspace_config",
                status="fail",
                summary=f"Config file not found at {resolved_config} ({config_source}).",
                remediation="Run 'faramir init --global' or 'faramir init' to create a workspace.",
            ),
            None,
        )
    try:
        app_config = load_app_config(resolved_config, environ=active_env)
    except (OSError, ValueError, ValidationError, yaml.YAMLError) as exc:
        return (
            DoctorCheck(
                name="workspace_config",
                status="fail",
                summary=f"Invalid config at {resolved_config}: {_sanitize_text(str(exc))}",
                remediation="Fix syntax, schema, or missing environment variables in config.yaml.",
            ),
            None,
        )
    return (
        DoctorCheck(
            name="workspace_config",
            status="pass",
            summary=(
                f"Loaded {resolved_config} ({config_source}, "
                f"{len(app_config.sources)} source(s), {dotenv_note})."
            ),
        ),
        app_config,
    )


def _load_active_db_selector_source_ids(
    app_config: AppConfig,
    *,
    offline: bool,
) -> set[str]:
    if is_sqlite_url(app_config.database_url):
        try:
            target = parse_sqlite_url(app_config.database_url)
        except ValueError:
            return set()
        if target == ":memory:" or not target.is_file():
            return set()
        uri = f"{target.resolve().as_uri()}?mode=ro"
        try:
            with contextlib.closing(sqlite3.connect(uri, uri=True, timeout=3.0)) as conn:
                rows = conn.execute(
                    "SELECT DISTINCT source_id FROM selector_versions WHERE is_active = 1"
                ).fetchall()
                return {str(row[0]) for row in rows}
        except sqlite3.Error:
            return set()

    if offline:
        return set()

    try:
        import psycopg

        with (
            psycopg.connect(
                app_config.database_url,
                connect_timeout=5,
                autocommit=True,
            ) as pg_conn,
            pg_conn.cursor() as cur,
        ):
            cur.execute("SET SESSION CHARACTERISTICS AS TRANSACTION READ ONLY")
            cur.execute(
                "SELECT DISTINCT source_id FROM selector_versions WHERE is_active = TRUE"
            )
            return {str(row[0]) for row in cur.fetchall()}
    except Exception:
        return set()


def _check_source_specs(
    app_config: AppConfig | None,
    resolved_config: Path,
    registry: ConnectorRegistry,
    *,
    offline: bool = False,
) -> DoctorCheck:
    if app_config is None:
        return DoctorCheck(
            name="source_specs",
            status="skip",
            summary="Skipped because workspace config could not be loaded.",
        )
    base_dir = resolved_config.resolve().parent
    active_db_source_ids: set[str] | None = None
    broken: list[str] = []
    warnings: list[str] = []
    for source in app_config.sources:
        try:
            resolve_source_contract(source, registry, base_dir=base_dir)
            selector_path = resolve_source_selector_path(source, registry, base_dir=base_dir)
            if selector_path.exists():
                load_selector_config(selector_path)
            else:
                if active_db_source_ids is None:
                    active_db_source_ids = _load_active_db_selector_source_ids(
                        app_config,
                        offline=offline,
                    )
                if source.source_id in active_db_source_ids:
                    warnings.append(
                        f"{source.source_id} (missing {selector_path}; active DB selector in use)"
                    )
                else:
                    load_selector_config(selector_path)
        except (OSError, ValueError, ValidationError, SelectorConfigError, yaml.YAMLError) as exc:
            broken.append(f"{source.source_id} ({_sanitize_text(str(exc))})")
    if broken:
        return DoctorCheck(
            name="source_specs",
            status="fail",
            summary=f"{len(broken)} invalid source spec(s): {'; '.join(broken)}",
            remediation="Create or fix the referenced selector_path / contract_path YAML files.",
        )
    if warnings:
        return DoctorCheck(
            name="source_specs",
            status="warn",
            summary=f"{len(warnings)} source spec(s) using DB fallback: {'; '.join(warnings)}",
            remediation=(
                "Remove selector_path from config.yaml or restore the file; "
                "active DB selector is in use."
            ),
        )
    return DoctorCheck(
        name="source_specs",
        status="pass",
        summary=f"All {len(app_config.sources)} configured source spec(s) resolved cleanly.",
    )


def _check_sqlite_database(
    database_url: str,
    active_env: Mapping[str, str],
) -> DoctorCheck:
    safe_url = redact_database_url(database_url)
    try:
        target = parse_sqlite_url(database_url)
    except ValueError as exc:
        return DoctorCheck(
            name="database",
            status="fail",
            summary=f"Invalid SQLite URL ({safe_url}): {_sanitize_text(str(exc))}",
            remediation="Fix database_url in config.yaml.",
        )
    if target == ":memory:":
        return DoctorCheck(
            name="database",
            status="pass",
            summary="In-memory SQLite configured (sqlite:///:memory:).",
        )
    if not target.is_file():
        return DoctorCheck(
            name="database",
            status="warn",
            summary=f"SQLite database not created yet at {target}.",
            remediation="Run 'faramir migrate' or 'faramir run'.",
        )

    migrations_dir = resolve_default_migrations_dir(environ=active_env, dialect="sqlite")
    expected = _list_expected_migrations(migrations_dir)
    uri = f"file:{quote(target.resolve().as_posix(), safe='/:')}?mode=ro"
    try:
        conn = sqlite3.connect(uri, uri=True, timeout=3.0)
        try:
            conn.execute("SELECT 1").fetchone()
            table_row = conn.execute(
                "SELECT name FROM sqlite_master WHERE type='table' AND name='schema_migrations'"
            ).fetchone()
            if table_row is None:
                return DoctorCheck(
                    name="database",
                    status="warn",
                    summary=(
                        f"SQLite reachable ({safe_url}), but schema_migrations table is missing "
                        f"({len(expected)} pending migration(s))."
                    ),
                    remediation="Run 'faramir migrate'.",
                )
            applied = {
                str(row[0]) for row in conn.execute("SELECT filename FROM schema_migrations")
            }
        finally:
            conn.close()
    except sqlite3.Error as exc:
        return DoctorCheck(
            name="database",
            status="fail",
            summary=f"SQLite read-only probe failed ({safe_url}): {_sanitize_text(str(exc))}",
            remediation="Verify file permissions and SQLite database integrity.",
        )

    pending = [name for name in expected if name not in applied]
    if pending:
        return DoctorCheck(
            name="database",
            status="warn",
            summary=(
                f"SQLite reachable ({safe_url}); {len(pending)} pending migration(s): "
                f"{', '.join(pending)}."
            ),
            remediation="Run 'faramir migrate'.",
        )
    return DoctorCheck(
        name="database",
        status="pass",
        summary=f"SQLite reachable ({safe_url}); schema up to date ({len(applied)} applied).",
    )


def _check_postgres_database(
    database_url: str,
    active_env: Mapping[str, str],
) -> DoctorCheck:
    safe_url = redact_database_url(database_url)
    migrations_dir = resolve_default_migrations_dir(environ=active_env, dialect="postgres")
    expected = _list_expected_migrations(migrations_dir)
    try:
        import psycopg

        with (
            psycopg.connect(database_url, connect_timeout=5, autocommit=True) as conn,
            conn.cursor() as cur,
        ):
                cur.execute("SET SESSION CHARACTERISTICS AS TRANSACTION READ ONLY")
                cur.execute("SELECT 1")
                cur.execute("SELECT to_regclass('public.schema_migrations')")
                reg_row = cur.fetchone()
                if reg_row is None or reg_row[0] is None:
                    return DoctorCheck(
                        name="database",
                        status="warn",
                        summary=(
                            f"PostgreSQL reachable ({safe_url}), but schema_migrations table is "
                            f"missing ({len(expected)} pending migration(s))."
                        ),
                        remediation="Run 'faramir migrate'.",
                    )
                cur.execute("SELECT filename FROM schema_migrations")
                applied = {str(row[0]) for row in cur.fetchall()}
    except Exception as exc:
        return DoctorCheck(
            name="database",
            status="fail",
            summary=f"PostgreSQL unreachable ({safe_url}): {_sanitize_text(str(exc))}",
            remediation="Verify DATABASE_URL, server status, and network access.",
        )

    pending = [name for name in expected if name not in applied]
    if pending:
        return DoctorCheck(
            name="database",
            status="warn",
            summary=(
                f"PostgreSQL reachable ({safe_url}); {len(pending)} pending migration(s): "
                f"{', '.join(pending)}."
            ),
            remediation="Run 'faramir migrate'.",
        )
    return DoctorCheck(
        name="database",
        status="pass",
        summary=f"PostgreSQL reachable ({safe_url}); schema up to date ({len(applied)} applied).",
    )


def _check_database(
    app_config: AppConfig | None,
    active_env: Mapping[str, str],
) -> DoctorCheck:
    if app_config is None:
        return DoctorCheck(
            name="database",
            status="skip",
            summary="Skipped because workspace config could not be loaded.",
        )
    if is_sqlite_url(app_config.database_url):
        return _check_sqlite_database(app_config.database_url, active_env)
    return _check_postgres_database(app_config.database_url, active_env)


def _check_golden_fixtures(active_env: Mapping[str, str]) -> DoctorCheck:
    fixtures_root = resolve_default_fixtures_dir(active_env)
    missing: list[str] = []
    for connector_type in _BUNDLED_CONNECTORS:
        if not discover_fixture_cases(connector_type, fixtures_root):
            missing.append(connector_type.value)
    if missing:
        return DoctorCheck(
            name="golden_fixtures",
            status="warn",
            summary=(
                f"Missing golden fixtures for {', '.join(missing)} "
                f"(checked {fixtures_root})."
            ),
            remediation="Set FARAMIR_FIXTURES_DIR or reinstall faramir.",
        )
    return DoctorCheck(
        name="golden_fixtures",
        status="pass",
        summary=(
            f"Bundled golden fixtures ready for {len(_BUNDLED_CONNECTORS)}/"
            f"{len(_BUNDLED_CONNECTORS)} connectors at {fixtures_root}."
        ),
    )


def _chromium_binary_exists() -> bool:
    try:
        from playwright.sync_api import sync_playwright

        with sync_playwright() as pw:
            exe_path = str(pw.chromium.executable_path or "")
            return bool(exe_path) and Path(exe_path).is_file()
    except Exception:
        return False


def _check_browser_playwright(app_config: AppConfig | None) -> DoctorCheck:
    installed = importlib.util.find_spec("playwright") is not None
    needs_browser = bool(
        app_config is not None and any(s.allow_browser_fallback for s in app_config.sources)
    )
    if not installed:
        if needs_browser:
            return DoctorCheck(
                name="browser_playwright",
                status="warn",
                summary="Playwright extra not installed, but sources enable browser fallback.",
                remediation=(
                    'Run: pip install "faramir-cli[browser]" && playwright install chromium'
                ),
            )
        return DoctorCheck(
            name="browser_playwright",
            status="skip",
            summary="Optional Playwright extra not installed.",
        )

    if _chromium_binary_exists():
        return DoctorCheck(
            name="browser_playwright",
            status="pass",
            summary="Playwright installed and Chromium binary available.",
        )
    return DoctorCheck(
        name="browser_playwright",
        status="warn",
        summary="Playwright installed but Chromium binary missing.",
        remediation="Run 'playwright install chromium'.",
    )


def _check_alerts_apprise(app_config: AppConfig | None) -> DoctorCheck:
    installed = importlib.util.find_spec("apprise") is not None
    configured_count = (
        len(app_config.alert_apprise_urls) if app_config is not None else 0
    )
    if not installed:
        if configured_count > 0:
            return DoctorCheck(
                name="alerts_apprise",
                status="warn",
                summary=(
                    f"{configured_count} Apprise URL(s) configured, "
                    "but apprise is not installed."
                ),
                remediation=(
                    "Run: uv tool install --with apprise faramir-cli "
                    '(or pip install "faramir-cli[alerts]")'
                ),
            )
        return DoctorCheck(
            name="alerts_apprise",
            status="skip",
            summary="Optional Apprise alerts extra not installed.",
        )
    if configured_count > 0:
        return DoctorCheck(
            name="alerts_apprise",
            status="pass",
            summary=f"Apprise installed ({configured_count} alert target(s) configured).",
        )
    return DoctorCheck(
        name="alerts_apprise",
        status="pass",
        summary="Apprise installed (no alert_apprise_urls configured).",
    )


def _safe_host_label(base_url: str) -> str:
    redacted = redact_database_url(base_url)
    parsed = urlsplit(redacted)
    return parsed.netloc or redacted


def _check_llm_byok(
    active_env: Mapping[str, str],
    *,
    resolved_config: Path,
    offline: bool,
    probe_completion: bool,
    inherited_os_env: Mapping[str, str] | None = None,
) -> DoctorCheck:
    base_url = active_env.get("FARAMIR_LLM_BASE_URL", "").strip()
    model = active_env.get("FARAMIR_LLM_MODEL", "").strip()
    api_key = active_env.get("FARAMIR_LLM_API_KEY", "").strip() or None
    has_key = api_key is not None
    env_path = resolved_config.resolve().parent / ".env"
    shadowed = detect_llm_env_shadowing(env_path, inherited_os_env=inherited_os_env)
    usage_path = llm_usage_path_for_workspace(config_path=resolved_config)
    guard_snap = LlmBudgetAndCircuitGuard(usage_path, environ=active_env).snapshot()

    notes: list[str] = []
    remediations: list[str] = []
    if shadowed:
        notes.append(f"OS env shadows .env for {', '.join(shadowed)}")
        remediations.append(
            f"Unset {', '.join(shadowed)} in your shell or rely on OS env intentionally."
        )
    if guard_snap.breaker_tripped:
        cat = guard_snap.breaker_category.value if guard_snap.breaker_category else "open"
        notes.append(f"circuit breaker OPEN ({cat}: {guard_snap.breaker_reason})")
        remediations.append("Rotate or test key with 'faramir llm set' / 'faramir llm test'.")
    elif guard_snap.last_warning:
        notes.append(f"guard warning: {guard_snap.last_warning}")

    if not base_url or not model:
        if notes:
            return DoctorCheck(
                name="llm_byok",
                status="warn",
                summary=f"BYOK LLM not fully configured; {'; '.join(notes)}.",
                remediation=" ".join(remediations) if remediations else None,
            )
        return DoctorCheck(
            name="llm_byok",
            status="skip",
            summary=(
                "BYOK LLM not configured (optional for Tier-1 feeds); "
                "run 'faramir llm set' or press 'k' in 'faramir ui' to configure."
            ),
        )

    if api_key:
        mismatch = detect_key_provider_mismatch(api_key, base_url)
        if mismatch:
            notes.append(mismatch)
            remediations.append(
                "Verify API key matches the configured provider ('faramir llm set')."
            )

    host_label = _safe_host_label(base_url)
    rec = classify_llm_model(model)
    tier_note = (
        f"tier={rec.tier.value}: {rec.reason}"
        if rec.reason
        else f"tier={rec.tier.value}"
    )
    if rec.tier in {ModelTier.CAUTION, ModelTier.AVOID} and rec.reason:
        remediations.append(rec.reason)

    notes_suffix = f"; {'; '.join(notes)}" if notes else ""
    combined_remediation = " ".join(remediations) if remediations else None
    key_label = mask_api_key(api_key) if has_key else "no"
    has_mismatch = bool(api_key and detect_key_provider_mismatch(api_key, base_url))
    has_warning_condition = bool(shadowed or guard_snap.breaker_tripped or has_mismatch)

    if offline:
        return DoctorCheck(
            name="llm_byok",
            status="warn" if has_warning_condition else "skip",
            summary=(
                f"Configured ({host_label}, model={model}, "
                f"api_key={key_label}, {tier_note}){notes_suffix}; "
                "skipped live probe (--offline)."
            ),
            remediation=combined_remediation,
        )

    probe = probe_llm_endpoint(base_url, model, api_key, timeout_seconds=8.0)
    if not probe.ok or probe.model_found is False:
        return DoctorCheck(
            name="llm_byok",
            status="fail",
            summary=f"{_sanitize_text(probe.message, api_key)} [{tier_note}]{notes_suffix}",
            remediation=(
                "Verify FARAMIR_LLM_BASE_URL, FARAMIR_LLM_MODEL, and FARAMIR_LLM_API_KEY "
                "(run 'faramir llm set' or press 'k' in 'faramir ui')."
            ),
        )

    if probe.warning:
        notes.append(probe.warning)
        notes_suffix = f"; {'; '.join(notes)}"

    if not probe_completion:
        detail = (
            f"model={model} verified via /models"
            if probe.model_found is True
            else f"model={model}, /models catalog not listed"
        )
        return DoctorCheck(
            name="llm_byok",
            status="warn" if (has_warning_condition or probe.warning) else "pass",
            summary=(
                f"Reachable ({host_label}, {detail}, {tier_note}){notes_suffix}. "
                "Use --probe-completion to test live inference."
            ),
            remediation=combined_remediation,
        )

    completion = probe_llm_completion(base_url, model, api_key, timeout_seconds=15.0)
    if completion.ok:
        return DoctorCheck(
            name="llm_byok",
            status="warn" if (has_warning_condition or probe.warning) else "pass",
            summary=(
                f"Reachable and live completion succeeded "
                f"({host_label}, model={model}, {tier_note}){notes_suffix}."
            ),
            remediation=combined_remediation,
        )
    return DoctorCheck(
        name="llm_byok",
        status="fail",
        summary=f"{_sanitize_text(completion.message, api_key)} [{tier_note}]{notes_suffix}",
        remediation="Retry shortly or switch models ('faramir llm set' or 'k' in 'faramir ui').",
    )


def run_doctor(
    *,
    config: Path | None = None,
    offline: bool = False,
    probe_completion: bool = False,
    environ: Mapping[str, str] | None = None,
) -> DoctorReport:
    """Run all 7 strictly read-only environment, workspace, DB, alerts, and LLM diagnostics."""
    base_env: Mapping[str, str] = os.environ if environ is None else environ
    resolved_config = resolve_config_path(config, environ=base_env)
    config_source = _describe_config_source(config, base_env)
    active_env, dotenv_present = _load_effective_environ(resolved_config, environ)

    workspace_check, app_config = _check_workspace_config(
        resolved_config,
        config_source,
        active_env,
        dotenv_present,
    )
    registry = build_default_registry()
    checks = (
        workspace_check,
        _check_source_specs(app_config, resolved_config, registry, offline=offline),
        _check_database(app_config, active_env),
        _check_golden_fixtures(active_env),
        _check_browser_playwright(app_config),
        _check_alerts_apprise(app_config),
        _check_llm_byok(
            active_env,
            resolved_config=resolved_config,
            offline=offline,
            probe_completion=probe_completion,
            inherited_os_env=environ,
        ),
    )
    py_ver = f"{sys.version_info.major}.{sys.version_info.minor}.{sys.version_info.micro}"
    return DoctorReport(
        version=__version__,
        python_version=py_ver,
        config_path=str(resolved_config),
        config_source=config_source,
        checks=checks,
    )
