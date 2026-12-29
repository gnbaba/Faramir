from __future__ import annotations

import contextlib
import inspect as py_inspect
import json
import os
import re
import sys
import tempfile
import time
from collections.abc import Callable
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path
from typing import Annotated, Any
from uuid import UUID

import typer
import yaml
from dotenv import dotenv_values
from pydantic import ValidationError

from faramir import __version__
from faramir.connectors.discovery import slugify_source_id
from faramir.connectors.registry import build_default_registry
from faramir.domain.changes import ChangeEventType
from faramir.domain.compile import (
    CompileDedupeMode,
    CompileFilter,
    CompileFormat,
    CompileRecipe,
    CompileSortOrder,
)
from faramir.domain.enums import (
    AutoHealMode,
    ConnectorType,
    HttpProfile,
    QuarantineStatus,
    RunStatus,
)
from faramir.domain.exceptions import (
    BrowserUnavailableError,
    FaramirError,
    FetchError,
    NeedsPaidApiError,
    PolicyBlockedError,
    RecipeError,
    SelectorConfigError,
)
from faramir.domain.llm_catalog import (
    LLM_PROVIDER_PRESETS,
    classify_llm_model,
    detect_key_provider_mismatch,
    detect_provider_preset,
    get_provider_preset,
    mask_api_key,
    scrub_secrets,
)
from faramir.domain.models import (
    RawDocument,
    SourceConfig,
    validate_proxy_url,
)
from faramir.domain.schemas import (
    PRESET_SCHEMAS,
    CustomPresetTemplate,
    ExtractionFieldSpec,
    ExtractionPreset,
    ensure_canonical_url_field,
    merge_field_specs,
    parse_custom_fields_shorthand,
    validate_preset_slug,
)
from faramir.domain.selectors import SelectorVersionRecord
from faramir.harness.fixture_runner import (
    FixtureCaseResult,
    GoldenFixtureRunner,
    load_fixture_manifest,
)
from faramir.infrastructure.config import (
    AppConfig,
    default_global_config_path,
    detect_active_os_llm_overrides,
    detect_llm_env_shadowing,
    load_app_config,
    load_data_contract,
    load_dotenv_if_present,
    load_selector_config,
    parse_selector_yaml,
    resolve_config_path,
    resolve_llm_key_source,
)
from faramir.infrastructure.db import create_pool, run_migrations
from faramir.infrastructure.db.sqlite import SqliteDatabase, run_sqlite_migrations
from faramir.infrastructure.exports import CsvExporter, JsonlExporter, write_compiled_dataset
from faramir.infrastructure.exports.compile_writers import (
    STREAMABLE_COMPILE_FORMATS,
    render_compiled_text,
    write_compiled_stream,
)
from faramir.infrastructure.http.curl_cffi_fetcher import is_curl_cffi_available
from faramir.infrastructure.llm import (
    LlmBudgetAndCircuitGuard,
    llm_usage_path_for_workspace,
    probe_llm_endpoint,
)
from faramir.infrastructure.llm.openai_repairer import probe_llm_completion
from faramir.infrastructure.memory_store import FileSiteMemoryStore
from faramir.infrastructure.presets import (
    load_preset_template,
    presets_dir_for_config,
    save_preset_template,
)
from faramir.infrastructure.recipes import (
    exports_dir_for_config,
    list_recipes,
    load_recipe,
    recipes_dir_for_config,
    resolve_recipe_output_path,
    save_recipe,
)
from faramir.interfaces.bootstrap import (
    append_source_to_config,
    append_sources_to_config,
    build_container,
    build_db_container,
    build_discovery_service,
    build_healing_verification_inputs,
    build_initial_config_yaml,
    build_mcp_client_config,
    build_source_config_from_preview,
    collect_source_trust_snapshots,
    derive_fixture_base_url,
    discover_fixture_cases,
    discover_url_batch,
    ensure_mcp_workspace_initialized,
    ensure_migrations_applied,
    ensure_minimal_workspace_config,
    format_selector_version,
    is_playwright_available,
    is_sqlite_url,
    persist_discovery_memory,
    persist_discovery_playbook,
    remove_source_from_config,
    resolve_default_fixtures_dir,
    resolve_default_migrations_dir,
    resolve_source_contract,
    rollback_source_selector,
    run_configured_sources,
    save_llm_env_settings,
    seed_source_selectors,
    update_source_auto_heal_in_config,
    write_config_safely,
)
from faramir.interfaces.console import (
    BulkAddRow,
    LlmStatusView,
    SourceStatusRow,
    is_rich_enabled,
    render_bulk_add_summary,
    render_changes_table,
    render_compiled_dataset_table,
    render_discovery_preview,
    render_doctor_report,
    render_llm_status,
    render_memory_list,
    render_memory_show,
    render_mentions_table,
    render_runs_summary,
    render_self_manage_plan,
    render_status_dashboard,
    render_status_llm_guard_notice,
    render_update_check,
    render_verify_results,
    render_windows_self_lock_handoff,
    safe_echo,
    status_spinner,
)
from faramir.interfaces.doctor import run_doctor
from faramir.interfaces.scheduler import SourceScheduler
from faramir.interfaces.self_manage import (
    build_uninstall_plan,
    build_update_plan,
    check_latest_version,
    detect_install_info,
    execute_subprocess_plan,
    plan_workspace_purge,
    purge_workspace_files,
)
from faramir.pipeline.compiler import MentionCompiler, compile_mentions_in_memory
from faramir.pipeline.normalizer import MentionNormalizer

app = typer.Typer(name="faramir", no_args_is_help=False)
memory_app = typer.Typer(
    name="memory",
    help="Inspect offline per-domain scraping memory playbooks.",
)
app.add_typer(memory_app, name="memory")
llm_app = typer.Typer(
    name="llm",
    help="Manage BYOK LLM credentials, health probes, and daily budget guard.",
)
app.add_typer(llm_app, name="llm")

_ALL_CONNECTOR_TYPES: tuple[ConnectorType, ...] = (
    ConnectorType.DISCOURSE,
    ConnectorType.HACKER_NEWS,
    ConnectorType.JSON_API,
    ConnectorType.RSS_ATOM,
    ConnectorType.STATIC_HTML,
)

_SECRET_URL_RE = re.compile(r"([a-zA-Z][a-zA-Z0-9+.-]*://)([^/\s@]+@)")
_BEARER_RE = re.compile(r"(Bearer\s+)\S+", re.IGNORECASE)
_FAILED_RUN_STATUSES = frozenset({RunStatus.FAILED, RunStatus.QUARANTINED})
_REPLAY_STATUS_MAP: dict[str, QuarantineStatus] = {
    "healed": QuarantineStatus.HEALED,
    "pending_review": QuarantineStatus.PENDING_REVIEW,
}


class _OfflineFetcher:
    def fetch(self, url: str, *, headers: object = None) -> RawDocument:
        raise RuntimeError(f"faramir verify is strictly offline; attempted fetch: {url}")


_MISSING_CHANGE_TABLE_HINT = (
    "Change tracking table is not initialized yet. "
    "Run 'faramir migrate' to apply pending migrations."
)


def _is_missing_change_events_table(exc: Exception) -> bool:
    msg = str(exc).lower()
    return (
        "no such table: change_events" in msg
        or 'relation "change_events" does not exist' in msg
        or ("change_events" in msg and "does not exist" in msg)
    )


def _sanitize_error(exc: Exception) -> str:
    text = str(exc).strip() or type(exc).__name__
    text = _SECRET_URL_RE.sub(r"\1***@", text)
    text = _BEARER_RE.sub(r"\1***", text)
    active_key = os.environ.get("FARAMIR_LLM_API_KEY", "").strip()
    secrets = (active_key,) if active_key else ()
    return scrub_secrets(text, secrets)


_CONFIG_OPTION_HELP = (
    "Path to config.yaml (defaults to ./config.yaml if present, else ~/.faramir/config.yaml)."
)


def _load_config_or_exit(config_path: Path) -> AppConfig:
    if not config_path.is_file():
        typer.echo(
            f"Config file not found: {config_path}. "
            "Run 'faramir init --global' or 'faramir init' to create one.",
            err=True,
        )
        raise typer.Exit(code=2)
    load_dotenv_if_present(config_path)
    try:
        return load_app_config(config_path)
    except (OSError, ValueError, ValidationError) as exc:
        typer.echo(f"Invalid configuration ({config_path}): {_sanitize_error(exc)}", err=True)
        raise typer.Exit(code=2) from exc


def _resolve_migrate_database_url(config: Path | None, database_url: str | None) -> str:
    if config is not None:
        if not config.is_file():
            typer.echo(f"Config file not found: {config}", err=True)
            raise typer.Exit(code=2)
        app_config = _load_config_or_exit(config)
        return database_url or app_config.database_url

    if database_url:
        return database_url

    candidate = resolve_config_path(None)
    if candidate.is_file():
        return _load_config_or_exit(candidate).database_url

    load_dotenv_if_present(None)
    env_db = os.environ.get("DATABASE_URL", "").strip()
    if env_db:
        return env_db

    typer.echo(
        "No database URL configured. Provide --database-url, --config, or DATABASE_URL.",
        err=True,
    )
    raise typer.Exit(code=2)


def _read_existing_source_ids(config_path: Path) -> tuple[str, ...]:
    try:
        raw = yaml.safe_load(config_path.read_text(encoding="utf-8"))
    except (OSError, yaml.YAMLError):
        return ()
    if not isinstance(raw, dict):
        return ()
    sources = raw.get("sources")
    if not isinstance(sources, list):
        return ()
    ids: list[str] = []
    for item in sources:
        if isinstance(item, dict) and isinstance(item.get("source_id"), str):
            ids.append(item["source_id"])
    return tuple(ids)


def _read_existing_source_urls(config_path: Path) -> frozenset[str]:
    try:
        raw = yaml.safe_load(config_path.read_text(encoding="utf-8"))
    except (OSError, yaml.YAMLError):
        return frozenset()
    if not isinstance(raw, dict):
        return frozenset()
    sources = raw.get("sources")
    if not isinstance(sources, list):
        return frozenset()
    urls: set[str] = set()
    for item in sources:
        if isinstance(item, dict) and isinstance(item.get("base_url"), str):
            cleaned = item["base_url"].strip()
            if cleaned:
                urls.add(cleaned)
    return frozenset(urls)


_DOTENV_TEMPLATE = (
    "# Faramir local environment (auto-loaded from next to config.yaml)\n"
    "# Local SQLite (faramir.db) is used by default; uncomment to use PostgreSQL 16:\n"
    '# DATABASE_URL="postgresql://faramir:faramir@localhost:5432/faramir"\n'
    "# Optional BYOK LLM for self-healing and static_html selector drafting:\n"
    "# FARAMIR_LLM_BASE_URL=\n"
    "# FARAMIR_LLM_MODEL=\n"
    "# FARAMIR_LLM_API_KEY=\n"
)


def _parse_since_utc(raw_since: str | None) -> datetime | None:
    if raw_since is None:
        return None
    try:
        parsed = datetime.fromisoformat(raw_since.strip())
    except ValueError as exc:
        raise typer.BadParameter(f"Invalid ISO-8601 timestamp: {raw_since!r}") from exc
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        return parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


def _use_rich(ctx: typer.Context) -> bool:
    obj = ctx.obj if isinstance(ctx.obj, dict) else {}
    return is_rich_enabled(plain=bool(obj.get("plain", False)))


def _is_interactive_terminal() -> bool:
    return bool(sys.stdin.isatty() and sys.stdout.isatty())


def _load_tui_runner() -> Callable[..., None]:
    from faramir.interfaces.tui.app import run_tui

    return run_tui


def _write_starter_config_atomically(destination: Path) -> Path:
    yaml_text = build_initial_config_yaml(
        connector_types=_ALL_CONNECTOR_TYPES,
        keywords=("postgres", "reliability"),
    )
    with tempfile.TemporaryDirectory() as tmp_dir:
        check_path = Path(tmp_dir) / "config.yaml"
        check_path.write_text(yaml_text, encoding="utf-8")
        load_app_config(
            check_path,
            environ={"DATABASE_URL": "postgresql://faramir:faramir@localhost:5432/faramir"},
        )

    destination.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = destination.parent / f".{destination.name}.tmp"
    try:
        with tmp_path.open("w", encoding="utf-8") as handle:
            handle.write(yaml_text)
        os.replace(tmp_path, destination)
    except Exception:
        if tmp_path.exists():
            with contextlib.suppress(OSError):
                tmp_path.unlink()
        raise
    return destination


def _launch_tui_with_config(config_path: Path, run_tui_fn: Callable[..., None]) -> None:
    load_dotenv_if_present(config_path)
    try:
        app_config = load_app_config(config_path)
    except (OSError, ValueError, ValidationError) as exc:
        typer.echo(f"Invalid configuration ({config_path}): {_sanitize_error(exc)}", err=True)
        raise typer.Exit(code=2) from exc

    try:
        run_tui_fn(config_path=config_path, config=app_config)
    except Exception as exc:
        typer.echo(f"TUI failed: {_sanitize_error(exc)}", err=True)
        raise typer.Exit(code=1) from exc


def _parse_connector_types(raw_sources: str) -> tuple[ConnectorType, ...]:
    tokens = [token.strip().lower() for token in raw_sources.split(",") if token.strip()]
    if not tokens:
        raise typer.BadParameter("At least one connector type must be specified.")
    valid_by_value = {ct.value: ct for ct in _ALL_CONNECTOR_TYPES}
    parsed: list[ConnectorType] = []
    for token in tokens:
        connector = valid_by_value.get(token)
        if connector is None:
            valid_list = ", ".join(valid_by_value)
            raise typer.BadParameter(
                f"Unknown connector type {token!r}. Expected one of: {valid_list}."
            )
        if connector not in parsed:
            parsed.append(connector)
    return tuple(parsed)


def _version_callback(value: bool) -> None:
    if value:
        typer.echo(f"faramir {__version__}")
        raise typer.Exit(code=0)


@app.callback(invoke_without_command=True)
def main(
    ctx: typer.Context,
    plain: Annotated[
        bool,
        typer.Option("--plain", help="Disable Rich tables, colors, and spinners."),
    ] = False,
    version: Annotated[
        bool,
        typer.Option(
            "--version",
            "-V",
            callback=_version_callback,
            is_eager=True,
            help="Show Faramir version and exit.",
        ),
    ] = False,
) -> None:
    """Faramir - Public Signal Ingestion Engine."""
    _ = version
    ctx.obj = {"plain": plain}
    if ctx.invoked_subcommand is not None:
        return

    if plain or not _is_interactive_terminal():
        typer.echo(ctx.get_help())
        raise typer.Exit(code=0)

    try:
        run_tui_fn = _load_tui_runner()
    except ImportError as exc:
        typer.echo(ctx.get_help())
        typer.echo(
            'Tip: install the interactive UI with: pip install "faramir-cli[tui]"',
            err=True,
        )
        raise typer.Exit(code=0) from exc

    config_path = resolve_config_path(None)
    if not config_path.is_file():
        should_create = typer.confirm(
            f"No config.yaml found. Create starter workspace at {config_path}?",
            default=True,
        )
        if not should_create:
            typer.echo("Run 'faramir init --global' or 'faramir init' when ready.")
            raise typer.Exit(code=0)
        try:
            _write_starter_config_atomically(config_path)
        except (OSError, ValueError, ValidationError) as exc:
            typer.echo(f"Failed to write config: {_sanitize_error(exc)}", err=True)
            raise typer.Exit(code=1) from exc

    _launch_tui_with_config(config_path, run_tui_fn)


@app.command()
def init(
    output: Annotated[
        Path | None,
        typer.Option("--output", help="Destination path for the generated config YAML."),
    ] = None,
    global_workspace: Annotated[
        bool,
        typer.Option(
            "--global",
            "-g",
            help="Initialize the global workspace at ~/.faramir/config.yaml.",
        ),
    ] = False,
    force: Annotated[
        bool,
        typer.Option("--force", help="Overwrite an existing config file."),
    ] = False,
    non_interactive: Annotated[
        bool,
        typer.Option("--non-interactive", help="Generate starter config without prompting."),
    ] = False,
    sources: Annotated[
        str | None,
        typer.Option(
            "--sources",
            help=(
                "Comma-separated starter connectors "
                "(discourse,hacker_news,json_api,rss_atom,static_html)."
            ),
        ),
    ] = None,
) -> None:
    """Generate a validated starter config.yaml (local SQLite default, optional PostgreSQL)."""
    if global_workspace and output is not None:
        typer.echo("Cannot use --global and --output together; specify only one.", err=True)
        raise typer.Exit(code=2)

    target = (
        default_global_config_path()
        if global_workspace
        else (output if output is not None else Path("config.yaml"))
    )

    if target.exists() and not force:
        typer.echo(
            f"Config file already exists: {target} (use --force to overwrite)",
            err=True,
        )
        raise typer.Exit(code=1)

    default_sources_str = ",".join(ct.value for ct in _ALL_CONNECTOR_TYPES)
    if sources is not None:
        connector_types = _parse_connector_types(sources)
    elif non_interactive:
        connector_types = _ALL_CONNECTOR_TYPES
    else:
        raw_sources = typer.prompt(
            "Starter connectors (comma-separated)",
            default=default_sources_str,
        )
        connector_types = _parse_connector_types(raw_sources)

    if non_interactive:
        keywords: tuple[str, ...] = ("postgres", "reliability")
        interval = 360
        include_webhook = True
    else:
        raw_keywords = typer.prompt(
            "Watchlist keywords (comma-separated, optional)",
            default="postgres,reliability",
        )
        keywords = tuple(item.strip() for item in raw_keywords.split(",") if item.strip())
        interval = int(typer.prompt("Schedule interval in minutes", default=360, type=int))
        if interval < 1:
            raise typer.BadParameter("Schedule interval must be >= 1.")
        include_webhook = typer.confirm(
            "Include commented webhook alert configuration?",
            default=True,
        )

    yaml_text = build_initial_config_yaml(
        connector_types=connector_types,
        keywords=keywords,
        schedule_interval_minutes=interval,
        include_webhook_comment=include_webhook,
    )
    try:
        target.parent.mkdir(parents=True, exist_ok=True)
        written_path = write_config_safely(yaml_text, target, force=force)
    except FileExistsError as exc:
        typer.echo(_sanitize_error(exc), err=True)
        raise typer.Exit(code=1) from exc
    except (OSError, ValueError, ValidationError) as exc:
        typer.echo(f"Failed to write config: {_sanitize_error(exc)}", err=True)
        raise typer.Exit(code=1) from exc

    dotenv_path = written_path.resolve().parent / ".env"
    created_dotenv = False
    if not non_interactive and not dotenv_path.exists():
        try:
            create_dotenv = typer.confirm(
                f"Create a starter .env template at {dotenv_path}?",
                default=True,
            )
        except typer.Abort:
            create_dotenv = False
        if create_dotenv and not dotenv_path.exists():
            dotenv_path.write_text(_DOTENV_TEMPLATE, encoding="utf-8")
            created_dotenv = True

    typer.echo(f"Wrote starter configuration to {written_path}")
    if created_dotenv:
        typer.echo(f"Wrote starter .env template to {dotenv_path}")
    typer.echo("Storage: local SQLite (faramir.db) by default (zero Docker required).")
    typer.echo("Next steps:")
    typer.echo(f"  1. Add a source:  faramir add <url> --config {written_path}")
    typer.echo(f"  2. Run a scrape:  faramir run --config {written_path}")
    typer.echo(f"  3. View status:   faramir status --config {written_path}")
    typer.echo(f"  4. View mentions: faramir inspect --config {written_path}")
    typer.echo(
        "  Optional PostgreSQL 16 upgrade: set DATABASE_URL=postgresql://... "
        f"(or in {dotenv_path}) and run `faramir migrate --config {written_path}`."
    )


def _resolve_preset_option(
    raw_preset: str,
    config_path: Path,
) -> tuple[ExtractionPreset, tuple[ExtractionFieldSpec, ...]]:
    cleaned_lower = raw_preset.strip().lower()
    try:
        return ExtractionPreset(cleaned_lower), ()
    except ValueError:
        pass
    try:
        template = load_preset_template(presets_dir_for_config(config_path), raw_preset.strip())
    except (OSError, ValueError, ValidationError) as exc:
        valid = ", ".join(p.value for p in ExtractionPreset)
        raise typer.BadParameter(
            f"Unknown preset {raw_preset!r} (built-ins: {valid}): {_sanitize_error(exc)}"
        ) from exc
    return ExtractionPreset.CUSTOM, template.fields


def _parse_field_option(raw_field: str) -> tuple[ExtractionFieldSpec, ...]:
    try:
        return parse_custom_fields_shorthand(raw_field)
    except ValueError as exc:
        raise typer.BadParameter(f"Invalid --field {raw_field!r}: {exc}") from exc


_GRAB_SUFFIX_FORMATS: dict[str, CompileFormat] = {
    ".csv": CompileFormat.CSV,
    ".json": CompileFormat.JSON,
    ".jsonl": CompileFormat.JSONL,
    ".md": CompileFormat.MARKDOWN,
    ".markdown": CompileFormat.MARKDOWN,
    ".xlsx": CompileFormat.XLSX,
    ".rss": CompileFormat.RSS,
    ".xml": CompileFormat.RSS,
}
_GRAB_ALLOWED_FORMATS: frozenset[CompileFormat] = frozenset(
    {
        CompileFormat.CSV,
        CompileFormat.JSON,
        CompileFormat.JSONL,
        CompileFormat.MARKDOWN,
        CompileFormat.OBSIDIAN,
        CompileFormat.XLSX,
        CompileFormat.RSS,
    }
)


def _resolve_grab_format(fmt: str | None, out: Path | None) -> CompileFormat | None:
    if fmt is not None:
        cleaned = fmt.strip().lower()
        if cleaned == "table":
            if out is not None:
                raise typer.BadParameter("--format table cannot be combined with --out.")
            return None
        try:
            parsed = CompileFormat(cleaned)
        except ValueError as exc:
            raise typer.BadParameter(
                "Expected --format to be 'csv', 'json', 'jsonl', 'markdown', "
                "'obsidian', 'xlsx', 'rss', or 'table'."
            ) from exc
        if parsed not in _GRAB_ALLOWED_FORMATS:
            raise typer.BadParameter(
                f"Format {parsed.value!r} is not supported by 'faramir grab'."
            )
        if out is None and parsed == CompileFormat.XLSX:
            raise typer.BadParameter("--format xlsx requires --out <path>.xlsx.")
        return parsed

    if out is None:
        return None

    inferred = _GRAB_SUFFIX_FORMATS.get(out.suffix.lower())
    if inferred is None:
        raise typer.BadParameter(
            f"Cannot infer output format from {out.name!r}; "
            "pass --format (csv, json, jsonl, markdown, obsidian, xlsx, or rss)."
        )
    return inferred


def _parse_url_batch_file(file_path: Path) -> tuple[tuple[str, ...], int]:
    raw_text = file_path.read_text(encoding="utf-8-sig")
    urls: list[str] = []
    seen: set[str] = set()
    duplicate_count = 0
    for line in raw_text.splitlines():
        stripped = line.lstrip("\ufeff").strip()
        if not stripped or stripped.startswith("#"):
            continue
        if stripped in seen:
            duplicate_count += 1
            continue
        seen.add(stripped)
        urls.append(stripped)
    return tuple(urls), duplicate_count


@app.command()
def grab(
    ctx: typer.Context,
    url: Annotated[str, typer.Argument(help="Public URL to extract immediately with zero setup.")],
    out: Annotated[
        Path | None,
        typer.Option(
            "--out",
            "-o",
            help="Destination output file path (omitted prints table or JSON to stdout).",
        ),
    ] = None,
    fmt: Annotated[
        str | None,
        typer.Option(
            "--format",
            "-f",
            help=(
                "Output format: csv, json, jsonl, markdown, obsidian, xlsx, rss, or table "
                "(auto-inferred from --out extension)."
            ),
        ),
    ] = None,
    preset: Annotated[
        str,
        typer.Option(
            "--preset",
            help=(
                "Extraction schema preset "
                "(mention, article, product, job, custom, or saved preset slug)."
            ),
        ),
    ] = ExtractionPreset.MENTION.value,
    field: Annotated[
        list[str] | None,
        typer.Option(
            "--field",
            help="Repeatable custom field spec: name[:type[:required|optional]].",
        ),
    ] = None,
    http_profile: Annotated[
        str,
        typer.Option(
            "--http-profile",
            help="HTTP transport profile (browser or polite).",
        ),
    ] = HttpProfile.BROWSER.value,
    allow_browser: Annotated[
        bool | None,
        typer.Option(
            "--allow-browser/--no-allow-browser",
            help=(
                "Allow Playwright JS browser fallback "
                "(auto-enabled when Playwright is installed)."
            ),
        ),
    ] = None,
    crawl_details: Annotated[
        bool,
        typer.Option(
            "--crawl-details/--no-crawl-details",
            help="Draft 2-level listing-to-detail selectors from a sample detail page.",
        ),
    ] = False,
    proxy: Annotated[
        str | None,
        typer.Option(
            "--proxy",
            help="Optional HTTP/HTTPS/SOCKS5 proxy URL.",
        ),
    ] = None,
    limit: Annotated[
        int,
        typer.Option("--limit", help="Maximum items included in grab output (1..10000)."),
    ] = 200,
    columns: Annotated[
        str | None,
        typer.Option("--columns", help="Comma-separated explicit column override."),
    ] = None,
    no_llm: Annotated[
        bool,
        typer.Option("--no-llm", help="Disable optional LLM selector drafting."),
    ] = False,
    save: Annotated[
        bool,
        typer.Option("--save", help="Graduate this grab into a persistent Faramir workspace."),
    ] = False,
    config: Annotated[
        Path | None,
        typer.Option(
            "--config",
            help="Target config.yaml path (used only when --save or saved custom presets apply).",
        ),
    ] = None,
    source_id: Annotated[
        str | None,
        typer.Option("--source-id", help="Optional custom source_id slug when --save is passed."),
    ] = None,
    auto_heal: Annotated[
        str,
        typer.Option(
            "--auto-heal",
            help=(
                "Per-source inline auto-heal mode persisted with --save "
                "(off, deterministic, full)."
            ),
        ),
    ] = AutoHealMode.OFF.value,
) -> None:
    """Zero-ceremony extraction: grab structured data from a public URL with no workspace files."""
    if not (1 <= limit <= 10_000):
        raise typer.BadParameter("Expected --limit to be between 1 and 10000.")

    effective_format = _resolve_grab_format(fmt, out)

    try:
        parsed_auto_heal = AutoHealMode(auto_heal.strip().lower())
    except ValueError as exc:
        valid = ", ".join(m.value for m in AutoHealMode)
        raise typer.BadParameter(
            f"Invalid --auto-heal {auto_heal!r}. Expected one of: {valid}."
        ) from exc

    try:
        parsed_http_profile = HttpProfile(http_profile.strip().lower())
    except ValueError as exc:
        valid = ", ".join(p.value for p in HttpProfile)
        raise typer.BadParameter(
            f"Invalid --http-profile {http_profile!r}. Expected one of: {valid}."
        ) from exc

    parsed_proxy: str | None = None
    if proxy is not None:
        try:
            parsed_proxy = validate_proxy_url(proxy.strip())
        except ValueError as exc:
            raise typer.BadParameter(f"Invalid --proxy: {exc}") from exc

    effective_http_profile = (
        HttpProfile.POLITE
        if (parsed_http_profile == HttpProfile.BROWSER and not is_curl_cffi_available())
        else parsed_http_profile
    )

    if allow_browser is False:
        effective_allow_browser = False
    else:
        playwright_ready = is_playwright_available()
        effective_allow_browser = playwright_ready
        if allow_browser is True and not playwright_ready:
            typer.echo(
                "Note: Playwright is not installed; continuing without browser fallback.",
                err=True,
            )

    preset_lookup_config = resolve_config_path(config)
    parsed_preset, base_fields = _resolve_preset_option(preset, preset_lookup_config)
    cli_fields: tuple[ExtractionFieldSpec, ...] = ()
    for spec in field or ():
        cli_fields = merge_field_specs(cli_fields, _parse_field_option(spec))
    parsed_fields = merge_field_specs(base_fields, cli_fields)
    if parsed_fields and parsed_preset == ExtractionPreset.MENTION:
        parsed_preset = ExtractionPreset.CUSTOM

    parsed_columns = (
        tuple(col.strip() for col in columns.split(",") if col.strip())
        if columns is not None
        else ()
    )

    if save and preset_lookup_config.is_file():
        load_dotenv_if_present(preset_lookup_config)
    elif config is not None and config.is_file():
        load_dotenv_if_present(config)
    elif not no_llm:
        load_dotenv_if_present(None)

    existing_ids: tuple[str, ...] = (
        _read_existing_source_ids(preset_lookup_config)
        if (save and preset_lookup_config.is_file())
        else ()
    )
    rich_enabled = _use_rich(ctx) and (out is not None or effective_format is None)

    try:
        discovery_kwargs: dict[str, Any] = {
            "enable_llm": not no_llm,
            "memory_dir": None,
            "allow_browser_fallback": effective_allow_browser,
            "http_profile": effective_http_profile,
        }
        if parsed_proxy is not None:
            discovery_kwargs["proxy_url"] = parsed_proxy
        with (
            status_spinner("Grabbing public signal...", enabled=rich_enabled),
            build_discovery_service(**discovery_kwargs) as discovery,
        ):
            preview = discovery.service.discover(
                url,
                source_id=source_id,
                existing_source_ids=existing_ids,
                preset=parsed_preset,
                fields=parsed_fields,
                allow_browser_fallback=effective_allow_browser,
                crawl_details=crawl_details,
                max_sample_items=None,
            )
    except (
        BrowserUnavailableError,
        PolicyBlockedError,
        NeedsPaidApiError,
        FetchError,
        FaramirError,
        ValueError,
        RuntimeError,
    ) as exc:
        typer.echo(f"Grab failed: {_sanitize_error(exc)}", err=True)
        raise typer.Exit(code=1) from exc

    if not preview.contract_passed or not preview.sample_mentions:
        typer.echo(
            f"Grab failed: extracted {len(preview.sample_mentions)} item(s) "
            f"(contract_passed={preview.contract_passed}).",
            err=True,
        )
        for violation in preview.contract_violations:
            typer.echo(f"  Violation: {violation}", err=True)
        for note in preview.notes:
            typer.echo(f"  Note: {note}", err=True)
        raise typer.Exit(code=1)

    persisted_allow_browser = bool(allow_browser) or preview.rendered_by_browser
    try:
        temp_source, _ = build_source_config_from_preview(
            preview,
            preset=parsed_preset,
            fields=parsed_fields,
            allow_browser_fallback=persisted_allow_browser,
            http_profile=effective_http_profile,
            proxy_url=parsed_proxy,
            auto_heal=parsed_auto_heal,
        )
        normalized = MentionNormalizer().normalize(preview.sample_mentions, temp_source)
        recipe_fmt = effective_format or CompileFormat.JSON
        grab_recipe = CompileRecipe(
            name="faramir-grab",
            format=recipe_fmt,
            columns=parsed_columns,
            filters=CompileFilter(
                deduplicate=CompileDedupeMode.CANONICAL_URL,
                sort_order=CompileSortOrder.FETCHED_DESC,
                limit=limit,
            ),
        )
        dataset = compile_mentions_in_memory(normalized.mentions, grab_recipe)
    except (ValueError, ValidationError) as exc:
        typer.echo(f"Grab failed: {_sanitize_error(exc)}", err=True)
        raise typer.Exit(code=1) from exc

    if not dataset.rows:
        typer.echo(
            "Grab failed: 0 normalized items remained after filtering/deduplication.",
            err=True,
        )
        for note in preview.notes:
            typer.echo(f"  Note: {note}", err=True)
        raise typer.Exit(code=1)

    summary_stream_err = out is None and effective_format is not None
    try:
        if out is not None:
            result = write_compiled_dataset(dataset, grab_recipe, out)
            footer = (
                f"Grabbed {result.row_count} item(s) via {preview.connector_type.value} "
                f"(preset={temp_source.preset.value}) -> {result.output_path}"
            )
        elif effective_format is None:
            render_compiled_dataset_table(
                dataset,
                title=f"Grab: {preview.source_id} ({preview.connector_type.value})",
                rich_enabled=rich_enabled,
            )
            footer = (
                f"Grabbed {len(dataset.rows)} item(s) via {preview.connector_type.value} "
                f"(preset={temp_source.preset.value})"
            )
        else:
            rendered_text = render_compiled_text(dataset, grab_recipe)
            safe_echo(rendered_text, nl=False)
            footer = (
                f"Grabbed {len(dataset.rows)} item(s) via {preview.connector_type.value} "
                f"(preset={temp_source.preset.value}, format={effective_format.value})"
            )
    except Exception as exc:
        typer.echo(f"Grab export failed: {_sanitize_error(exc)}", err=True)
        raise typer.Exit(code=1) from exc

    safe_echo(footer, err=summary_stream_err)
    if not save:
        typer.echo("Tip: add --save to track changes on a schedule", err=summary_stream_err)
        return

    target_config = resolve_config_path(config)
    try:
        if not target_config.is_file():
            ensure_minimal_workspace_config(target_config)
        current_existing_ids = _read_existing_source_ids(target_config)
        final_source_id = source_id or slugify_source_id(url, existing_ids=current_existing_ids)
        save_preview = replace(preview, source_id=final_source_id)
        saved_source, saved_selector_yaml = build_source_config_from_preview(
            save_preview,
            preset=parsed_preset,
            fields=parsed_fields,
            allow_browser_fallback=persisted_allow_browser,
            http_profile=effective_http_profile,
            proxy_url=parsed_proxy,
            auto_heal=parsed_auto_heal,
        )
        append_sources_to_config(
            target_config,
            ((saved_source, saved_selector_yaml, preview.rendered_by_browser),),
        )
        persist_discovery_playbook(
            save_preview,
            memory_dir=target_config.resolve().parent / "memory",
        )
    except (OSError, ValueError, ValidationError) as exc:
        typer.echo(f"Failed to save grabbed source: {_sanitize_error(exc)}", err=True)
        raise typer.Exit(code=1) from exc

    typer.echo(
        f"Saved source '{saved_source.source_id}' ({saved_source.connector_type.value}, "
        f"auto_heal={saved_source.auto_heal.value}) to {target_config}",
        err=summary_stream_err,
    )
    typer.echo(
        f"Next: faramir run --config {target_config} --source {saved_source.source_id}",
        err=summary_stream_err,
    )


@app.command()
def add(
    ctx: typer.Context,
    url: Annotated[
        str | None,
        typer.Argument(help="Public URL to detect and add to config.yaml."),
    ] = None,
    from_file: Annotated[
        Path | None,
        typer.Option(
            "--from-file",
            help="Newline-delimited file of public URLs to onboard in one atomic batch.",
        ),
    ] = None,
    config: Annotated[
        Path | None,
        typer.Option("--config", help=_CONFIG_OPTION_HELP),
    ] = None,
    source_id: Annotated[
        str | None,
        typer.Option("--source-id", help="Explicit source_id slug override."),
    ] = None,
    keywords: Annotated[
        str | None,
        typer.Option("--keywords", help="Comma-separated watchlist keywords (optional)."),
    ] = None,
    preset: Annotated[
        str,
        typer.Option(
            "--preset",
            help=(
                "Extraction schema preset "
                "(mention, article, product, job, custom, or saved preset slug)."
            ),
        ),
    ] = ExtractionPreset.MENTION.value,
    field: Annotated[
        list[str] | None,
        typer.Option(
            "--field",
            help="Repeatable custom field spec: name[:type[:required|optional]].",
        ),
    ] = None,
    save_preset: Annotated[
        str | None,
        typer.Option(
            "--save-preset",
            help=(
                "Save effective fields as a reusable custom preset "
                "(<config_dir>/presets/<slug>.yaml)."
            ),
        ),
    ] = None,
    yes: Annotated[
        bool,
        typer.Option("--yes", "-y", help="Save discovered source without prompting."),
    ] = False,
    no_llm: Annotated[
        bool,
        typer.Option("--no-llm", help="Disable optional LLM selector drafting."),
    ] = False,
    allow_browser: Annotated[
        bool,
        typer.Option(
            "--allow-browser/--no-allow-browser",
            help="Allow optional Playwright JS browser fallback (requires faramir-cli\\[browser]).",
        ),
    ] = False,
    crawl_details: Annotated[
        bool,
        typer.Option(
            "--crawl-details/--no-crawl-details",
            help="Draft 2-level listing-to-detail selectors from a sample detail page.",
        ),
    ] = False,
    auto_heal: Annotated[
        str,
        typer.Option(
            "--auto-heal",
            help="Per-source inline auto-heal mode on quarantine (off, deterministic, full).",
        ),
    ] = AutoHealMode.OFF.value,
    http_profile: Annotated[
        str,
        typer.Option(
            "--http-profile",
            help="HTTP transport profile (polite or browser).",
        ),
    ] = HttpProfile.POLITE.value,
    proxy: Annotated[
        str | None,
        typer.Option(
            "--proxy",
            help="Optional HTTP/HTTPS/SOCKS5 proxy URL for this source.",
        ),
    ] = None,
    concurrency: Annotated[
        int,
        typer.Option(
            "--concurrency",
            "-j",
            min=1,
            max=8,
            help="Max concurrent domains during --from-file onboarding (1-8).",
        ),
    ] = 3,
) -> None:
    """Auto-detect one URL or a --from-file URL batch and append verified sources atomically."""
    if url is not None and from_file is not None:
        typer.echo("Cannot pass both a positional URL and --from-file; choose one.", err=True)
        raise typer.Exit(code=2)
    if url is None and from_file is None:
        typer.echo("Provide a public URL or --from-file <path>.", err=True)
        raise typer.Exit(code=2)
    if from_file is not None and source_id is not None:
        typer.echo("--source-id cannot be combined with --from-file.", err=True)
        raise typer.Exit(code=2)

    try:
        parsed_auto_heal = AutoHealMode(auto_heal.strip().lower())
    except ValueError as exc:
        valid = ", ".join(m.value for m in AutoHealMode)
        raise typer.BadParameter(
            f"Invalid --auto-heal {auto_heal!r}. Expected one of: {valid}."
        ) from exc

    try:
        parsed_http_profile = HttpProfile(http_profile.strip().lower())
    except ValueError as exc:
        valid = ", ".join(p.value for p in HttpProfile)
        raise typer.BadParameter(
            f"Invalid --http-profile {http_profile!r}. Expected one of: {valid}."
        ) from exc

    parsed_proxy: str | None = None
    if proxy is not None:
        try:
            parsed_proxy = validate_proxy_url(proxy.strip())
        except ValueError as exc:
            raise typer.BadParameter(f"Invalid --proxy: {exc}") from exc

    resolved_config = resolve_config_path(config)
    if from_file is None and not resolved_config.is_file():
        typer.echo(
            f"Config file not found: {resolved_config}. "
            "Run 'faramir init --global' or 'faramir init' to create one.",
            err=True,
        )
        raise typer.Exit(code=1)

    parsed_preset, base_fields = _resolve_preset_option(preset, resolved_config)
    cli_fields: tuple[ExtractionFieldSpec, ...] = ()
    for spec in field or ():
        cli_fields = merge_field_specs(cli_fields, _parse_field_option(spec))
    parsed_fields = merge_field_specs(base_fields, cli_fields)
    if parsed_fields and parsed_preset == ExtractionPreset.MENTION:
        parsed_preset = ExtractionPreset.CUSTOM

    template_to_save: CustomPresetTemplate | None = None
    if save_preset is not None:
        try:
            clean_save_slug = validate_preset_slug(save_preset)
            template_fields = (
                merge_field_specs(PRESET_SCHEMAS[parsed_preset].fields, parsed_fields)
                if parsed_preset != ExtractionPreset.CUSTOM
                else parsed_fields
            )
            if not template_fields:
                raise ValueError(
                    "--save-preset requires at least one field "
                    "(pass --field or a structured --preset like article, product, or job)."
                )
            ensured_fields, _ = ensure_canonical_url_field(template_fields)
            template_to_save = CustomPresetTemplate(
                slug=clean_save_slug,
                fields=ensured_fields,
            )
        except (ValueError, ValidationError) as exc:
            raise typer.BadParameter(f"Invalid --save-preset {save_preset!r}: {exc}") from exc

    if resolved_config.is_file():
        load_dotenv_if_present(resolved_config)
    else:
        load_dotenv_if_present(None)

    parsed_keywords = tuple(
        item.strip() for item in (keywords or "").split(",") if item.strip()
    )
    rich_enabled = _use_rich(ctx)
    memory_dir = resolved_config.resolve().parent / "memory"

    discovery_kwargs: dict[str, Any] = {
        "enable_llm": not no_llm,
        "memory_dir": memory_dir,
        "allow_browser_fallback": allow_browser,
    }
    if parsed_http_profile != HttpProfile.POLITE:
        discovery_kwargs["http_profile"] = parsed_http_profile
    if parsed_proxy is not None:
        discovery_kwargs["proxy_url"] = parsed_proxy

    if from_file is not None:
        if not from_file.is_file():
            typer.echo(f"URL batch file not found: {from_file}", err=True)
            raise typer.Exit(code=1)
        try:
            parsed_urls, in_file_duplicates = _parse_url_batch_file(from_file)
        except (OSError, UnicodeDecodeError) as exc:
            typer.echo(f"Failed to read {from_file}: {_sanitize_error(exc)}", err=True)
            raise typer.Exit(code=1) from exc
        if not parsed_urls:
            typer.echo(f"No URLs found in {from_file}.", err=True)
            raise typer.Exit(code=1)

        existing_urls = (
            _read_existing_source_urls(resolved_config)
            if resolved_config.is_file()
            else frozenset()
        )
        batch_urls = tuple(candidate for candidate in parsed_urls if candidate not in existing_urls)
        existing_duplicates = len(parsed_urls) - len(batch_urls)
        duplicates_skipped = in_file_duplicates + existing_duplicates

        if not batch_urls:
            render_bulk_add_summary(
                (),
                attempted=0,
                added=0,
                failed=0,
                duplicates_skipped=duplicates_skipped,
                rich_enabled=rich_enabled,
            )
            typer.echo("All URLs in batch file are already configured; nothing to add.")
            return

        running_ids: list[str] = (
            list(_read_existing_source_ids(resolved_config)) if resolved_config.is_file() else []
        )
        pending_entries: list[tuple[SourceConfig, str | None, bool]] = []
        summary_rows: list[BulkAddRow] = []

        with status_spinner(
            f"Discovering {len(batch_urls)} source(s) from {from_file.name}...",
            enabled=rich_enabled,
        ):
            batch_results = discover_url_batch(
                batch_urls,
                existing_source_ids=tuple(running_ids),
                keywords=parsed_keywords,
                preset=parsed_preset,
                fields=parsed_fields,
                allow_browser_fallback=allow_browser,
                crawl_details=crawl_details,
                http_profile=parsed_http_profile,
                proxy_url=parsed_proxy,
                enable_llm=not no_llm,
                memory_dir=memory_dir,
                concurrency=concurrency,
                browser_concurrency=1,
                discovery_factory=build_discovery_service,
            )

        for item in batch_results:
            candidate_url = item.url
            if item.error is not None or item.preview is None:
                summary_rows.append(
                    BulkAddRow(
                        url=candidate_url,
                        source_id="-",
                        connector="-",
                        items=0,
                        status="failed",
                        notes=item.error or "discovery failed",
                    )
                )
                continue

            preview = item.preview
            if not preview.contract_passed or preview.needs_manual_selectors:
                reason = (
                    "; ".join(preview.contract_violations[:2])
                    or "; ".join(preview.notes[:2])
                    or "contract validation failed"
                )
                summary_rows.append(
                    BulkAddRow(
                        url=candidate_url,
                        source_id=preview.source_id,
                        connector=preview.connector_type.value,
                        items=len(preview.sample_mentions),
                        status="failed",
                        notes=reason,
                    )
                )
                continue

            assigned_id = (
                preview.source_id
                if preview.source_id not in running_ids
                else slugify_source_id(candidate_url, existing_ids=running_ids)
            )
            effective_preview = (
                replace(preview, source_id=assigned_id)
                if assigned_id != preview.source_id
                else preview
            )
            try:
                new_source, effective_selector_yaml = build_source_config_from_preview(
                    effective_preview,
                    keywords=parsed_keywords,
                    preset=parsed_preset,
                    fields=parsed_fields,
                    allow_browser_fallback=allow_browser,
                    http_profile=parsed_http_profile,
                    proxy_url=parsed_proxy,
                    auto_heal=parsed_auto_heal,
                )
            except (ValueError, ValidationError) as exc:
                summary_rows.append(
                    BulkAddRow(
                        url=candidate_url,
                        source_id=assigned_id,
                        connector=preview.connector_type.value,
                        items=len(preview.sample_mentions),
                        status="failed",
                        notes=_sanitize_error(exc),
                    )
                )
                continue

            running_ids.append(new_source.source_id)
            pending_entries.append(
                (new_source, effective_selector_yaml, preview.rendered_by_browser)
            )
            note_text = effective_preview.notes[0] if effective_preview.notes else "ok"
            summary_rows.append(
                BulkAddRow(
                    url=candidate_url,
                    source_id=new_source.source_id,
                    connector=new_source.connector_type.value,
                    items=len(preview.sample_mentions),
                    status="ready" if not yes else "added",
                    notes=note_text,
                )
            )

        if not pending_entries:
            render_bulk_add_summary(
                summary_rows,
                attempted=len(batch_urls),
                added=0,
                failed=len(batch_urls),
                duplicates_skipped=duplicates_skipped,
                rich_enabled=rich_enabled,
            )
            raise typer.Exit(code=1)

        if not yes:
            render_bulk_add_summary(
                summary_rows,
                attempted=len(batch_urls),
                added=len(pending_entries),
                failed=len(batch_urls) - len(pending_entries),
                duplicates_skipped=duplicates_skipped,
                rich_enabled=rich_enabled,
            )
            should_save = typer.confirm(
                f"Add {len(pending_entries)} discovered source(s) to {resolved_config}?",
                default=True,
            )
            if not should_save:
                typer.echo("Cancelled; config.yaml was not modified.")
                return

        try:
            if not resolved_config.is_file():
                ensure_minimal_workspace_config(resolved_config)
            append_sources_to_config(resolved_config, pending_entries)
            saved_preset_path: Path | None = None
            if template_to_save is not None:
                saved_preset_path = save_preset_template(
                    presets_dir_for_config(resolved_config),
                    template_to_save,
                )
        except (OSError, ValueError, ValidationError) as exc:
            typer.echo(f"Failed to update config: {_sanitize_error(exc)}", err=True)
            raise typer.Exit(code=1) from exc

        if yes:
            render_bulk_add_summary(
                summary_rows,
                attempted=len(batch_urls),
                added=len(pending_entries),
                failed=len(batch_urls) - len(pending_entries),
                duplicates_skipped=duplicates_skipped,
                rich_enabled=rich_enabled,
            )
        typer.echo(
            f"Saved {len(pending_entries)} source(s) atomically to {resolved_config}"
        )
        if saved_preset_path is not None and template_to_save is not None:
            typer.echo(f"Saved custom preset '{template_to_save.slug}' to {saved_preset_path}")
        typer.echo(f"Next: faramir run --config {resolved_config}")
        return

    assert url is not None
    existing_ids = _read_existing_source_ids(resolved_config)

    try:
        with (
            status_spinner("Discovering public source...", enabled=rich_enabled),
            build_discovery_service(**discovery_kwargs) as discovery,
        ):
            preview = discovery.service.discover(
                url,
                source_id=source_id,
                existing_source_ids=existing_ids,
                keywords=parsed_keywords,
                preset=parsed_preset,
                fields=parsed_fields,
                allow_browser_fallback=allow_browser,
                crawl_details=crawl_details,
            )
    except (PolicyBlockedError, NeedsPaidApiError, FetchError, ValueError, RuntimeError) as exc:
        typer.echo(f"Discovery failed: {_sanitize_error(exc)}", err=True)
        raise typer.Exit(code=1) from exc

    render_discovery_preview(preview, rich_enabled=rich_enabled)

    selector_yaml_to_save: str | None = preview.custom_selector_yaml
    if preview.needs_manual_selectors:
        should_save = yes or typer.confirm(
            f"Save starter static_html entry and selectors/{preview.source_id}.yaml?",
            default=False,
        )
        if not should_save:
            typer.echo("Cancelled; config.yaml was not modified.")
            return
        registry = build_default_registry()
        starter_yaml = registry.get_default_selector_path(ConnectorType.STATIC_HTML).read_text(
            encoding="utf-8"
        )
        selector_yaml_to_save = (
            f"# Starter selectors for {preview.source_id} (customize expressions below)\n"
            f"{starter_yaml}"
        )
    elif not yes:
        should_save = typer.confirm(
            f"Add source '{preview.source_id}' ({preview.connector_type.value}) "
            f"to {resolved_config}?",
            default=True,
        )
        if not should_save:
            typer.echo("Cancelled; config.yaml was not modified.")
            return

    try:
        new_source, effective_selector_yaml = build_source_config_from_preview(
            preview,
            keywords=parsed_keywords,
            preset=parsed_preset,
            fields=parsed_fields,
            allow_browser_fallback=allow_browser,
            http_profile=parsed_http_profile,
            proxy_url=parsed_proxy,
            auto_heal=parsed_auto_heal,
            selector_yaml_override=selector_yaml_to_save,
        )
        append_source_to_config(
            config_path=resolved_config,
            source=new_source,
            custom_selector_yaml=effective_selector_yaml,
        )
        persist_discovery_memory(
            preview,
            memory_dir=memory_dir,
        )
        saved_preset_path = None
        if template_to_save is not None:
            saved_preset_path = save_preset_template(
                presets_dir_for_config(resolved_config),
                template_to_save,
            )
    except (OSError, ValueError, ValidationError) as exc:
        typer.echo(f"Failed to update config: {_sanitize_error(exc)}", err=True)
        raise typer.Exit(code=1) from exc

    typer.echo(
        f"Added source '{preview.source_id}' ({preview.connector_type.value}) to {resolved_config}"
    )
    if saved_preset_path is not None and template_to_save is not None:
        typer.echo(f"Saved custom preset '{template_to_save.slug}' to {saved_preset_path}")
    typer.echo(f"Next: faramir run --config {resolved_config} --source {preview.source_id}")


@app.command()
def remove(
    source_id: Annotated[
        str,
        typer.Argument(help="Configured source_id to remove from config.yaml."),
    ],
    config: Annotated[
        Path | None,
        typer.Option("--config", help=_CONFIG_OPTION_HELP),
    ] = None,
    yes: Annotated[
        bool,
        typer.Option("--yes", "-y", help="Remove source without interactive confirmation."),
    ] = False,
) -> None:
    """Remove a source from config.yaml atomically while preserving historical DB rows."""
    resolved_config = resolve_config_path(config)
    app_config = _load_config_or_exit(resolved_config)
    clean_id = source_id.strip()
    if not any(src.source_id == clean_id for src in app_config.sources):
        typer.echo(f"Unknown source_id: {clean_id}", err=True)
        raise typer.Exit(code=2)

    if not yes:
        confirmed = typer.confirm(
            f"Remove source '{clean_id}' from {resolved_config}? "
            "Historical mentions in the database will be preserved.",
            default=False,
        )
        if not confirmed:
            typer.echo("Cancelled; config.yaml was not modified.")
            return

    try:
        remove_source_from_config(config_path=resolved_config, source_id=clean_id)
    except (OSError, ValueError, ValidationError, yaml.YAMLError) as exc:
        typer.echo(f"Remove failed: {_sanitize_error(exc)}", err=True)
        raise typer.Exit(code=1) from exc

    typer.echo(
        f"Removed source '{clean_id}' from {resolved_config} (historical DB rows preserved)."
    )


@app.command(name="auto-heal")
def auto_heal_command(
    source_id: Annotated[
        str,
        typer.Argument(help="Configured source_id to update in config.yaml."),
    ],
    mode: Annotated[
        str,
        typer.Argument(help="Per-source inline auto-heal mode: off, deterministic, or full."),
    ],
    config: Annotated[
        Path | None,
        typer.Option("--config", help=_CONFIG_OPTION_HELP),
    ] = None,
) -> None:
    """Update a source's inline auto_heal mode in config.yaml atomically."""
    try:
        parsed_mode = AutoHealMode(mode.strip().lower())
    except ValueError as exc:
        valid = ", ".join(member.value for member in AutoHealMode)
        raise typer.BadParameter(
            f"Invalid auto-heal mode {mode!r}. Expected one of: {valid}."
        ) from exc

    resolved_config = resolve_config_path(config)
    app_config = _load_config_or_exit(resolved_config)
    clean_id = source_id.strip()
    if not any(src.source_id == clean_id for src in app_config.sources):
        typer.echo(f"Unknown source_id: {clean_id}", err=True)
        raise typer.Exit(code=2)

    try:
        update_source_auto_heal_in_config(resolved_config, clean_id, parsed_mode)
    except (OSError, ValueError, ValidationError, yaml.YAMLError) as exc:
        typer.echo(f"Auto-heal update failed: {_sanitize_error(exc)}", err=True)
        raise typer.Exit(code=1) from exc

    typer.echo(
        f"Updated auto_heal for '{clean_id}' to '{parsed_mode.value}' in {resolved_config}."
    )


@app.command()
def status(
    ctx: typer.Context,
    config: Annotated[
        Path | None,
        typer.Option("--config", help=_CONFIG_OPTION_HELP),
    ] = None,
    source: Annotated[
        str | None,
        typer.Option("--source", help="Show status only for the specified source_id."),
    ] = None,
    plain: Annotated[
        bool,
        typer.Option("--plain", help="Disable Rich tables, colors, and spinners."),
    ] = False,
) -> None:
    """Show per-source operational status and Trust Signals directly from the database."""
    resolved_config = resolve_config_path(config)
    app_config = _load_config_or_exit(resolved_config)
    if source is not None:
        matched = next((s for s in app_config.sources if s.source_id == source), None)
        if matched is None:
            typer.echo(f"Unknown source_id: {source}", err=True)
            raise typer.Exit(code=2)
        targets: tuple[SourceConfig, ...] = (matched,)
    else:
        targets = app_config.sources

    rich_enabled = _use_rich(ctx) and not plain
    try:
        with (
            status_spinner("Loading source status...", enabled=rich_enabled),
            build_db_container(app_config) as db,
        ):
            snapshots = collect_source_trust_snapshots(db, targets, source_id=source)
            rows: list[SourceStatusRow] = []
            for snap in snapshots:
                rows.append(
                    SourceStatusRow(
                        source_id=snap.source_id,
                        connector=snap.connector_type.value,
                        last_status=snap.last_status,
                        last_run=(
                            snap.latest_run.started_at.strftime("%Y-%m-%d %H:%M UTC")
                            if snap.latest_run is not None
                            else "never"
                        ),
                        mentions=snap.total_mentions,
                        active_selector=snap.selector_version or "unseeded",
                        pending_quarantine=snap.pending_quarantine,
                        items_fetched=snap.items_fetched,
                        baseline_ratio=snap.baseline_ratio,
                        baseline_run_count=snap.baseline_run_count,
                        field_fill_rates=snap.field_fill_rates,
                        selector_origin=snap.selector_origin,
                        recent_changes_24h=snap.recent_changes_24h,
                        dropped_reasons=snap.dropped_reasons,
                        near_duplicates_clustered=snap.near_duplicates_clustered,
                        http_not_modified=snap.http_not_modified,
                    )
                )
    except Exception as exc:
        typer.echo(f"Status failed: {_sanitize_error(exc)}", err=True)
        raise typer.Exit(code=1) from exc

    render_status_dashboard(rows, rich_enabled=rich_enabled)
    usage_path = llm_usage_path_for_workspace(config_path=resolved_config)
    if usage_path is not None:
        guard_snap = LlmBudgetAndCircuitGuard(usage_path).snapshot()
        render_status_llm_guard_notice(guard_snap, rich_enabled=rich_enabled)


@app.command()
def doctor(
    ctx: typer.Context,
    config: Annotated[
        Path | None,
        typer.Option("--config", help=_CONFIG_OPTION_HELP),
    ] = None,
    offline: Annotated[
        bool,
        typer.Option("--offline", help="Skip live network and BYOK LLM probes."),
    ] = False,
    probe_completion: Annotated[
        bool,
        typer.Option(
            "--probe-completion",
            help="Send a minimal 1-token chat completion probe to verify live LLM inference.",
        ),
    ] = False,
    json_output: Annotated[
        bool,
        typer.Option("--json", help="Emit machine-readable JSON diagnostics."),
    ] = False,
) -> None:
    """Run strictly read-only workspace, database, browser, and BYOK LLM diagnostics."""
    report = run_doctor(
        config=config,
        offline=offline,
        probe_completion=probe_completion,
    )
    if json_output:
        typer.echo(json.dumps(report.to_dict(), indent=2))
    else:
        render_doctor_report(report, use_rich=_use_rich(ctx))
    if report.has_failures:
        raise typer.Exit(code=1)


@app.command()
def inspect(
    ctx: typer.Context,
    config: Annotated[
        Path | None,
        typer.Option("--config", help=_CONFIG_OPTION_HELP),
    ] = None,
    source: Annotated[
        str | None,
        typer.Option("--source", help="Filter mentions by source_id."),
    ] = None,
    tag: Annotated[
        str | None,
        typer.Option("--tag", help="Filter mentions containing this tag."),
    ] = None,
    search: Annotated[
        str | None,
        typer.Option("--search", help="Case-insensitive text search over title and body."),
    ] = None,
    since: Annotated[
        str | None,
        typer.Option("--since", help="Filter mentions with fetched_at >= ISO-8601 timestamp."),
    ] = None,
    limit: Annotated[
        int,
        typer.Option("--limit", help="Maximum number of mentions to display (>= 1)."),
    ] = 20,
) -> None:
    """Inspect persisted mentions directly from the configured database."""
    if limit < 1:
        raise typer.BadParameter("Expected --limit to be >= 1.")
    since_utc = _parse_since_utc(since)

    resolved_config = resolve_config_path(config)
    app_config = _load_config_or_exit(resolved_config)
    rich_enabled = _use_rich(ctx)
    try:
        with (
            status_spinner("Querying mentions...", enabled=rich_enabled),
            build_db_container(app_config) as db,
        ):
            mentions = db.mention_repo.list_mentions(
                source_id=source,
                since=since_utc,
                tag=tag,
                search=search,
                limit=limit,
            )
    except Exception as exc:
        typer.echo(f"Inspect failed: {_sanitize_error(exc)}", err=True)
        raise typer.Exit(code=1) from exc

    render_mentions_table(mentions, rich_enabled=rich_enabled)


@app.command()
def changes(
    ctx: typer.Context,
    config: Annotated[
        Path | None,
        typer.Option("--config", help=_CONFIG_OPTION_HELP),
    ] = None,
    source: Annotated[
        str | None,
        typer.Option("--source", help="Filter change events by source_id."),
    ] = None,
    event_type: Annotated[
        str | None,
        typer.Option("--event-type", help="Filter by event type: added, changed, or removed."),
    ] = None,
    field: Annotated[
        str | None,
        typer.Option("--field", help="Filter changed events by exact field_name."),
    ] = None,
    run_id: Annotated[
        str | None,
        typer.Option("--run-id", help="Filter change events by scrape run UUID."),
    ] = None,
    since: Annotated[
        str | None,
        typer.Option("--since", help="Filter events with detected_at >= ISO-8601 timestamp."),
    ] = None,
    limit: Annotated[
        int,
        typer.Option("--limit", help="Maximum number of change events to display (1..500)."),
    ] = 50,
    output_format: Annotated[
        str,
        typer.Option("--format", help="Output format: table or json."),
    ] = "table",
) -> None:
    """List detected field-level and lifecycle changes from the configured database."""
    if limit < 1 or limit > 500:
        raise typer.BadParameter("Expected --limit to be between 1 and 500.")
    fmt = output_format.strip().lower()
    if fmt not in {"table", "json"}:
        raise typer.BadParameter("Expected --format to be 'table' or 'json'.")

    parsed_type: ChangeEventType | None = None
    if event_type is not None:
        try:
            parsed_type = ChangeEventType(event_type.strip().lower())
        except ValueError as exc:
            valid = ", ".join(member.value for member in ChangeEventType)
            raise typer.BadParameter(
                f"Invalid --event-type {event_type!r}. Expected one of: {valid}."
            ) from exc

    parsed_run_id: UUID | None = None
    if run_id is not None:
        try:
            parsed_run_id = UUID(run_id.strip())
        except ValueError as exc:
            raise typer.BadParameter(f"Invalid --run-id UUID: {run_id!r}") from exc

    since_utc = _parse_since_utc(since)
    resolved_config = resolve_config_path(config)
    app_config = _load_config_or_exit(resolved_config)
    rich_enabled = _use_rich(ctx) and fmt == "table"

    try:
        with (
            status_spinner("Querying change events...", enabled=rich_enabled),
            build_db_container(app_config) as db,
        ):
            if db.change_repo is None:
                raise RuntimeError("ChangeEventRepository is not configured.")
            events = db.change_repo.list_changes(
                source_id=source,
                event_type=parsed_type,
                field_name=field,
                run_id=parsed_run_id,
                since=since_utc,
                limit=limit,
            )
    except Exception as exc:
        if _is_missing_change_events_table(exc):
            typer.echo(_MISSING_CHANGE_TABLE_HINT, err=True)
            raise typer.Exit(code=1) from exc
        typer.echo(f"Changes failed: {_sanitize_error(exc)}", err=True)
        raise typer.Exit(code=1) from exc

    if fmt == "json":
        typer.echo(json.dumps([ev.model_dump(mode="json") for ev in events], indent=2))
        return
    render_changes_table(events, rich_enabled=rich_enabled)


@app.command()
def migrate(
    ctx: typer.Context,
    config: Annotated[
        Path | None,
        typer.Option("--config", help="Path to Faramir YAML config file."),
    ] = None,
    database_url: Annotated[
        str | None,
        typer.Option("--database-url", help="Database URL override (sqlite:/// or postgresql://)."),
    ] = None,
    migrations_dir: Annotated[
        Path | None,
        typer.Option("--migrations-dir", help="Directory containing SQL migrations."),
    ] = None,
) -> None:
    """Apply pending SQL migrations idempotently for SQLite or PostgreSQL."""
    resolved_db_url = _resolve_migrate_database_url(config, database_url)
    sqlite_backend = is_sqlite_url(resolved_db_url)
    resolved_migrations_dir = resolve_default_migrations_dir(
        migrations_dir,
        dialect="sqlite" if sqlite_backend else "postgres",
    )
    if not resolved_migrations_dir.is_dir():
        typer.echo(f"Migrations directory not found: {resolved_migrations_dir}", err=True)
        raise typer.Exit(code=2)

    try:
        if sqlite_backend:
            with (
                status_spinner("Applying database migrations...", enabled=_use_rich(ctx)),
                SqliteDatabase(resolved_db_url) as db,
            ):
                applied = run_sqlite_migrations(db, resolved_migrations_dir)
        else:
            with (
                status_spinner("Applying database migrations...", enabled=_use_rich(ctx)),
                create_pool(resolved_db_url, min_size=1, max_size=2) as pool,
            ):
                applied = run_migrations(pool, resolved_migrations_dir)
    except ValueError as exc:
        typer.echo(f"Migration parameter error: {_sanitize_error(exc)}", err=True)
        raise typer.Exit(code=2) from exc
    except Exception as exc:
        typer.echo(f"Migration failed: {_sanitize_error(exc)}", err=True)
        raise typer.Exit(code=1) from exc

    if not applied:
        typer.echo("Database schema is up to date (0 migrations applied).")
        return
    for filename in applied:
        typer.echo(f"Applied migration: {filename}")


@app.command()
def run(
    ctx: typer.Context,
    config: Annotated[
        Path | None,
        typer.Option("--config", help=_CONFIG_OPTION_HELP),
    ] = None,
    source: Annotated[
        list[str] | None,
        typer.Option(
            "--source",
            "-s",
            help="Run specific source_id(s) (repeatable or comma-separated, e.g. -s a,b -s c).",
        ),
    ] = None,
    concurrency: Annotated[
        int | None,
        typer.Option(
            "--concurrency",
            "-j",
            min=1,
            max=8,
            help=(
                "Max concurrent domains to scrape in parallel (1-8; "
                "defaults to config.max_concurrency for multi-source runs)."
            ),
        ),
    ] = None,
    browser_concurrency: Annotated[
        int | None,
        typer.Option(
            "--browser-concurrency",
            min=1,
            max=2,
            help=(
                "Max concurrent Playwright Chromium instances (1-2; "
                "defaults to config.max_browser_concurrency)."
            ),
        ),
    ] = None,
    no_auto_migrate: Annotated[
        bool,
        typer.Option(
            "--no-auto-migrate",
            help="Skip automatic idempotent SQL migrations before running.",
        ),
    ] = False,
) -> None:
    """Run configured sources once using the deterministic zero-LLM pipeline."""
    resolved_config = resolve_config_path(config)
    config_dir = resolved_config.resolve().parent
    app_config = _load_config_or_exit(resolved_config)
    selected_sources = _split_multi_flag(source)
    configured_ids = {s.source_id for s in app_config.sources}
    if selected_sources:
        for sid in selected_sources:
            if sid not in configured_ids:
                typer.echo(f"Unknown source_id: {sid}", err=True)
                raise typer.Exit(code=2)

    target_count = (
        len(selected_sources)
        if selected_sources
        else sum(1 for src in app_config.sources if bool(getattr(src, "enabled", True)))
    )
    effective_concurrency = (
        concurrency
        if concurrency is not None
        else (1 if target_count <= 1 else app_config.max_concurrency)
    )
    effective_browser_concurrency = (
        browser_concurrency
        if browser_concurrency is not None
        else app_config.max_browser_concurrency
    )

    rich_enabled = _use_rich(ctx)
    started_monotonic = time.monotonic()
    try:
        with (
            status_spinner("Running configured sources...", enabled=rich_enabled),
            build_container(
                app_config,
                include_healing=False,
                enable_llm=False,
                memory_dir=config_dir / "memory",
                config_dir=config_dir,
            ) as container,
        ):
            if not no_auto_migrate:
                ensure_migrations_applied(container.pool)
            run_sig = py_inspect.signature(run_configured_sources).parameters
            run_kwargs: dict[str, Any] = {}
            if selected_sources and len(selected_sources) > 1:
                if "source_ids" in run_sig:
                    run_kwargs["source_ids"] = selected_sources
                else:
                    run_kwargs["source_id"] = selected_sources[0]
            else:
                run_kwargs["source_id"] = selected_sources[0] if selected_sources else None
            if "concurrency" in run_sig:
                run_kwargs["concurrency"] = effective_concurrency
            if "browser_concurrency" in run_sig:
                run_kwargs["browser_concurrency"] = effective_browser_concurrency
            runs = run_configured_sources(container, **run_kwargs)
    except Exception as exc:
        typer.echo(f"Run failed: {_sanitize_error(exc)}", err=True)
        raise typer.Exit(code=1) from exc
    elapsed_seconds = time.monotonic() - started_monotonic

    render_runs_summary(runs, rich_enabled=rich_enabled)
    if effective_concurrency > 1 and len(runs) > 1:
        safe_echo(
            f"Completed {len(runs)} source(s) in {elapsed_seconds:.2f}s "
            f"(concurrency={effective_concurrency})"
        )

    for scrape_run in runs:
        ah_mode = scrape_run.run_meta.get("auto_heal_mode")
        if not ah_mode:
            continue
        ah_status = str(scrape_run.run_meta.get("auto_heal_status") or "unknown")
        ah_activated = bool(scrape_run.run_meta.get("auto_heal_activated", False))
        ah_replayed = bool(scrape_run.run_meta.get("auto_heal_replayed", False))
        ah_replay_status = scrape_run.run_meta.get("auto_heal_replay_status")
        ah_recovered = scrape_run.run_meta.get("auto_heal_items_recovered", 0)
        if ah_activated and ah_replayed:
            typer.echo(
                f"  auto-heal ({scrape_run.source_id}, mode={ah_mode}): "
                f"{ah_status} -> recovered {ah_recovered} item(s)"
            )
        elif ah_activated and ah_replay_status == "listing_stage_requires_live_crawl":
            typer.echo(
                f"  auto-heal ({scrape_run.source_id}, mode={ah_mode}): "
                f"{ah_status} -> listing links verified (live crawl required)"
            )
        else:
            typer.echo(
                f"  auto-heal ({scrape_run.source_id}, mode={ah_mode}): {ah_status}"
            )

    for scrape_run in runs:
        exported = scrape_run.run_meta.get("post_run_exported_files")
        webhooks_sent = scrape_run.run_meta.get("post_run_webhooks_sent")
        delivery_errors = scrape_run.run_meta.get("post_run_errors")
        if exported or webhooks_sent or delivery_errors:
            parts: list[str] = []
            if isinstance(exported, list) and exported:
                parts.append(f"exported={','.join(str(x) for x in exported)}")
            if isinstance(webhooks_sent, int) and webhooks_sent > 0:
                parts.append(f"webhooks_sent={webhooks_sent}")
            if isinstance(delivery_errors, list) and delivery_errors:
                parts.append(f"errors={len(delivery_errors)}")
            if parts:
                typer.echo(f"  post-run ({scrape_run.source_id}): {' '.join(parts)}")
            if isinstance(delivery_errors, list):
                for err_line in delivery_errors:
                    typer.echo(f"    post-run warning: {err_line}", err=True)

    if any(scrape_run.status in _FAILED_RUN_STATUSES for scrape_run in runs):
        raise typer.Exit(code=1)


@app.command()
def verify(
    ctx: typer.Context,
    fixtures_dir: Annotated[
        Path | None,
        typer.Option("--fixtures-dir", help="Root directory containing golden fixtures."),
    ] = None,
) -> None:
    """Verify all registered connectors offline against golden fixtures (zero DB/network)."""
    fixtures_root = fixtures_dir if fixtures_dir is not None else resolve_default_fixtures_dir()
    registry = build_default_registry()
    runner = GoldenFixtureRunner()
    offline_fetcher = _OfflineFetcher()
    results: list[FixtureCaseResult] = []
    rich_enabled = _use_rich(ctx)

    with status_spinner("Verifying connectors against golden fixtures...", enabled=rich_enabled):
        for connector_type in registry.registered_types():
            cases = discover_fixture_cases(connector_type, fixtures_root)
            if not cases:
                results.append(
                    FixtureCaseResult(
                        name=connector_type.value,
                        passed=False,
                        structural_passed=False,
                        contract_passed=False,
                        semantic_passed=False,
                        item_count=0,
                        errors=(f"missing_fixtures:{fixtures_root / connector_type.value}",),
                    )
                )
                continue

            selector_config, _ = load_selector_config(
                registry.get_default_selector_path(connector_type)
            )
            contract = load_data_contract(registry.get_default_contract_path(connector_type))
            connector = registry.create(connector_type, offline_fetcher)

            for case in cases:
                try:
                    manifest = load_fixture_manifest(case.expected_path)
                    base_url = derive_fixture_base_url(connector_type, manifest.source_url)
                    source_cfg = SourceConfig(
                        source_id=contract.source_id,
                        connector_type=connector_type,
                        base_url=base_url,
                    )
                    result = runner.verify_case(
                        name=case.name,
                        input_path=case.input_path,
                        expected_path=case.expected_path,
                        parser=connector.parser,
                        source=source_cfg,
                        selector_config=selector_config,
                        contract=contract,
                    )
                except Exception as exc:
                    result = FixtureCaseResult(
                        name=case.name,
                        passed=False,
                        structural_passed=False,
                        contract_passed=False,
                        semantic_passed=False,
                        item_count=0,
                        errors=(f"verification_error:{_sanitize_error(exc)}",),
                    )
                results.append(result)

    suite = runner.verify_suite(results)
    render_verify_results(suite.results, rich_enabled=rich_enabled)

    if not suite.passed:
        raise typer.Exit(code=1)


@app.command()
def heal(
    config: Annotated[
        Path | None,
        typer.Option("--config", help=_CONFIG_OPTION_HELP),
    ] = None,
    source: Annotated[
        str | None,
        typer.Option("--source", help="Heal pending batches only for source_id."),
    ] = None,
    fixtures_dir: Annotated[
        Path | None,
        typer.Option("--fixtures-dir", help="Root directory containing golden fixtures."),
    ] = None,
    use_llm: Annotated[
        bool,
        typer.Option("--use-llm/--no-llm", help="Enable opt-in OpenAI-compatible LLM repair."),
    ] = False,
    replay: Annotated[
        bool,
        typer.Option("--replay", help="Replay batches immediately after selector activation."),
    ] = False,
    allow_truncated: Annotated[
        bool,
        typer.Option("--allow-truncated", help="Allow replaying truncated raw payloads."),
    ] = False,
    rollback: Annotated[
        bool,
        typer.Option(
            "--rollback",
            help="Revert the active selector for --source back to its prior version.",
        ),
    ] = False,
) -> None:
    """Run bounded self-healing on pending quarantined batches (memory first, optional LLM)."""
    resolved_config = resolve_config_path(config)
    config_dir = resolved_config.resolve().parent
    app_config = _load_config_or_exit(resolved_config)

    if rollback:
        if not source:
            typer.echo("--rollback requires --source <source_id>.", err=True)
            raise typer.Exit(code=1)
        try:
            with build_db_container(app_config) as db:
                result = rollback_source_selector(db.selector_repo, source)
        except ValueError as exc:
            typer.echo(f"Rollback failed: {_sanitize_error(exc)}", err=True)
            raise typer.Exit(code=1) from exc
        except Exception as exc:
            typer.echo(f"Rollback failed: {_sanitize_error(exc)}", err=True)
            raise typer.Exit(code=1) from exc
        typer.echo(
            f"Rolled back selector for '{result.source_id}': "
            f"{result.previous_version} ({result.previous_origin.value}) -> "
            f"{result.restored_version} ({result.restored_origin.value})"
        )
        return

    fixtures_root = fixtures_dir if fixtures_dir is not None else resolve_default_fixtures_dir()

    if use_llm:
        llm_url = os.environ.get("FARAMIR_LLM_BASE_URL", "").strip()
        llm_model = os.environ.get("FARAMIR_LLM_MODEL", "").strip()
        if not llm_url or not llm_model:
            typer.echo(
                "Warning: --use-llm requested but FARAMIR_LLM_BASE_URL or "
                "FARAMIR_LLM_MODEL is not set; falling back to memory-only healing.",
                err=True,
            )

    sources_by_id = {src.source_id: src for src in app_config.sources}
    healed_records_by_source: dict[str, SelectorVersionRecord] = {}
    had_failure = False

    try:
        with build_container(
            app_config,
            include_healing=True,
            enable_llm=use_llm,
            memory_dir=config_dir / "memory",
            config_dir=config_dir,
        ) as container:
            assert container.healing_engine is not None
            assert container.replayer is not None
            batches = container.quarantine_repo.list_pending(source_id=source)
            if not batches:
                typer.echo("No pending quarantined batches found.")
                return
            seed_source_selectors(
                container,
                source_ids={batch.source_id for batch in batches},
            )

            for batch in batches:
                src = sources_by_id.get(batch.source_id)
                if src is None:
                    typer.echo(
                        f"Warning: skipping orphaned quarantined batch {batch.batch_id} "
                        f"for unknown source_id={batch.source_id}",
                        err=True,
                    )
                    continue

                connector = container.registry.create(src.connector_type, container.fetcher)
                contract = resolve_source_contract(
                    src,
                    container.registry,
                    base_dir=config_dir,
                )

                prior_record = healed_records_by_source.get(batch.source_id)
                if prior_record is not None:
                    typer.echo(
                        f"{batch.batch_id} ({batch.source_id}): reused_healed_selector="
                        f"{format_selector_version(prior_record)}"
                    )
                    if replay:
                        replay_outcome = container.replayer.replay_batch(
                            batch=batch,
                            parser=connector.parser,
                            source=src,
                            selector_config=parse_selector_yaml(prior_record.spec_yaml),
                            contract=contract,
                            selector_version=format_selector_version(prior_record),
                            allow_truncated_replay=allow_truncated,
                        )
                        if replay_outcome.status == "listing_stage_requires_live_crawl":
                            hint = (
                                replay_outcome.message
                                or "Run a live scrape to fetch detail pages."
                            )
                            typer.echo(
                                f"  replay=skipped (listing_stage_requires_live_crawl): {hint}"
                            )
                        else:
                            typer.echo(
                                f"  replay={replay_outcome.replayed} "
                                f"upserted={replay_outcome.items_upserted}"
                            )
                            if not replay_outcome.replayed:
                                had_failure = True
                    continue

                active_record = container.selector_repo.get_active(batch.source_id)
                if active_record is None:
                    typer.echo(
                        f"Warning: no active selector found for source_id={batch.source_id}",
                        err=True,
                    )
                    had_failure = True
                    continue

                fixture_cases, source_verification = build_healing_verification_inputs(
                    container,
                    src,
                    fixtures_root,
                    contract=contract,
                )
                outcome = container.healing_engine.heal_batch(
                    batch=batch,
                    parser=connector.parser,
                    source=src,
                    current_spec=parse_selector_yaml(active_record.spec_yaml),
                    current_spec_yaml=active_record.spec_yaml,
                    contract=contract,
                    fixture_cases=fixture_cases,
                    source_verification=source_verification,
                )
                typer.echo(
                    f"{batch.batch_id} ({batch.source_id}): status={outcome.status} "
                    f"attempts={outcome.attempts_used}"
                )
                if outcome.status == "skipped_interstitial":
                    typer.echo(
                        "  interstitial soft-block detected; active selector left untouched."
                    )
                    continue
                if outcome.status in {"unhealed", "needs_human_review"}:
                    had_failure = True
                    continue

                if outcome.activated_record is not None:
                    healed_records_by_source[batch.source_id] = outcome.activated_record
                    if replay:
                        repaired_spec = parse_selector_yaml(outcome.activated_record.spec_yaml)
                        repaired_version = format_selector_version(outcome.activated_record)
                        replay_outcome = container.replayer.replay_batch(
                            batch=batch.model_copy(update={"status": QuarantineStatus.HEALED}),
                            parser=connector.parser,
                            source=src,
                            selector_config=repaired_spec,
                            contract=contract,
                            selector_version=repaired_version,
                            allow_truncated_replay=allow_truncated,
                        )
                        if replay_outcome.status == "listing_stage_requires_live_crawl":
                            hint = (
                                replay_outcome.message
                                or "Run a live scrape to fetch detail pages."
                            )
                            typer.echo(
                                f"  replay=skipped (listing_stage_requires_live_crawl): {hint}"
                            )
                        else:
                            typer.echo(
                                f"  replay={replay_outcome.replayed} "
                                f"upserted={replay_outcome.items_upserted}"
                            )
                            if not replay_outcome.replayed:
                                had_failure = True
    except SelectorConfigError as exc:
        typer.echo(f"Heal failed: {_sanitize_error(exc)}", err=True)
        raise typer.Exit(code=1) from exc

    if had_failure:
        raise typer.Exit(code=1)


@app.command()
def replay(
    config: Annotated[
        Path | None,
        typer.Option("--config", help=_CONFIG_OPTION_HELP),
    ] = None,
    source: Annotated[
        str | None,
        typer.Option("--source", help="Replay batches only for source_id."),
    ] = None,
    status: Annotated[
        str,
        typer.Option("--status", help="Quarantine status to replay (healed|pending_review)."),
    ] = "healed",
    allow_truncated: Annotated[
        bool,
        typer.Option("--allow-truncated", help="Allow replaying truncated raw payloads."),
    ] = False,
) -> None:
    """Replay quarantined batches offline against the current active selector version."""
    target_status = _REPLAY_STATUS_MAP.get(status.strip().lower())
    if target_status is None:
        raise typer.BadParameter("Expected --status to be 'healed' or 'pending_review'.")

    resolved_config = resolve_config_path(config)
    config_dir = resolved_config.resolve().parent
    app_config = _load_config_or_exit(resolved_config)
    sources_by_id = {src.source_id: src for src in app_config.sources}
    had_failure = False

    try:
        with build_container(
            app_config,
            include_healing=True,
            enable_llm=False,
            memory_dir=config_dir / "memory",
            config_dir=config_dir,
        ) as container:
            assert container.replayer is not None
            batches = container.quarantine_repo.list_by_status(target_status, source_id=source)
            if not batches:
                typer.echo(f"No quarantined batches with status={target_status.value}.")
                return

            for batch in batches:
                src = sources_by_id.get(batch.source_id)
                if src is None:
                    typer.echo(
                        f"Warning: skipping orphaned quarantined batch {batch.batch_id} "
                        f"for unknown source_id={batch.source_id}",
                        err=True,
                    )
                    continue

                active_record = container.selector_repo.get_active(batch.source_id)
                if active_record is None:
                    typer.echo(
                        f"Warning: skipping batch {batch.batch_id}; no active selector for "
                        f"source_id={batch.source_id}",
                        err=True,
                    )
                    continue

                connector = container.registry.create(src.connector_type, container.fetcher)
                contract = resolve_source_contract(
                    src,
                    container.registry,
                    base_dir=config_dir,
                )
                outcome = container.replayer.replay_batch(
                    batch=batch,
                    parser=connector.parser,
                    source=src,
                    selector_config=parse_selector_yaml(active_record.spec_yaml),
                    contract=contract,
                    selector_version=format_selector_version(active_record),
                    allow_truncated_replay=allow_truncated,
                )
                if outcome.status == "listing_stage_requires_live_crawl":
                    hint = (
                        outcome.message
                        or "Run a live scrape to fetch detail pages."
                    )
                    typer.echo(
                        f"{batch.batch_id} ({batch.source_id}): "
                        f"replay=skipped (listing_stage_requires_live_crawl): {hint}"
                    )
                else:
                    typer.echo(
                        f"{batch.batch_id} ({batch.source_id}): replayed={outcome.replayed} "
                        f"upserted={outcome.items_upserted} reason={outcome.reason or 'ok'}"
                    )
                    if not outcome.replayed:
                        had_failure = True
    except SelectorConfigError as exc:
        typer.echo(f"Replay failed: {_sanitize_error(exc)}", err=True)
        raise typer.Exit(code=1) from exc

    if had_failure:
        raise typer.Exit(code=1)


@app.command()
def export(
    output: Annotated[
        Path,
        typer.Option("--output", help="Destination file path for exported mentions."),
    ],
    fmt: Annotated[
        str,
        typer.Option("--format", help="Output format: jsonl or csv."),
    ] = "jsonl",
    config: Annotated[
        Path | None,
        typer.Option("--config", help=_CONFIG_OPTION_HELP),
    ] = None,
    source: Annotated[
        str | None,
        typer.Option("--source", help="Filter exported mentions by source_id."),
    ] = None,
    since: Annotated[
        str | None,
        typer.Option("--since", help="Filter mentions with fetched_at >= ISO-8601 timestamp."),
    ] = None,
    limit: Annotated[
        int,
        typer.Option("--limit", help="Maximum number of mentions to export (>= 1)."),
    ] = 10_000,
) -> None:
    """Export persisted mentions to JSONL or formula-safe CSV."""
    normalized_fmt = fmt.strip().lower()
    if normalized_fmt not in {"jsonl", "csv"}:
        raise typer.BadParameter("Expected --format to be 'jsonl' or 'csv'.")
    if limit < 1:
        raise typer.BadParameter("Expected --limit to be >= 1.")
    since_utc = _parse_since_utc(since)

    resolved_config = resolve_config_path(config)
    config_dir = resolved_config.resolve().parent
    app_config = _load_config_or_exit(resolved_config)
    try:
        with build_container(
            app_config,
            include_healing=False,
            enable_llm=False,
            memory_dir=config_dir / "memory",
            config_dir=config_dir,
        ) as container:
            mentions = container.mention_repo.list_mentions(
                source_id=source,
                since=since_utc,
                limit=limit,
            )
            exporter = JsonlExporter() if normalized_fmt == "jsonl" else CsvExporter()
            written = exporter.export(mentions, str(output))
    except Exception as exc:
        typer.echo(f"Export failed: {_sanitize_error(exc)}", err=True)
        raise typer.Exit(code=1) from exc

    typer.echo(f"Exported {written} mentions ({normalized_fmt}) to {output}")


def _split_multi_flag(values: list[str] | None) -> tuple[str, ...] | None:
    if values is None:
        return None
    parsed: list[str] = []
    seen: set[str] = set()
    for raw in values:
        for part in raw.split(","):
            cleaned = part.strip()
            if cleaned and cleaned not in seen:
                seen.add(cleaned)
                parsed.append(cleaned)
    return tuple(parsed)


@app.command(name="compile")
def compile_mentions(
    config: Annotated[
        Path | None,
        typer.Option("--config", help=_CONFIG_OPTION_HELP),
    ] = None,
    recipe: Annotated[
        str | None,
        typer.Option("--recipe", help="Load a saved compile recipe slug from recipes/<slug>.yaml."),
    ] = None,
    list_recipes_flag: Annotated[
        bool,
        typer.Option(
            "--list-recipes",
            help="List saved compile recipes offline without opening any DB connection.",
        ),
    ] = False,
    sources: Annotated[
        list[str] | None,
        typer.Option("--sources", help="Source IDs to include (comma-separated or repeatable)."),
    ] = None,
    preset: Annotated[
        list[str] | None,
        typer.Option("--preset", help="Schema presets to include (repeatable or comma-separated)."),
    ] = None,
    tag: Annotated[
        list[str] | None,
        typer.Option("--tag", help="Tags to match with OR semantics (repeatable)."),
    ] = None,
    since: Annotated[
        str | None,
        typer.Option("--since", help="Filter mentions with fetched_at >= ISO-8601 timestamp."),
    ] = None,
    until: Annotated[
        str | None,
        typer.Option("--until", help="Filter mentions with fetched_at <= ISO-8601 timestamp."),
    ] = None,
    search: Annotated[
        str | None,
        typer.Option("--search", help="Case-insensitive text search over title and body."),
    ] = None,
    columns: Annotated[
        str | None,
        typer.Option("--columns", help="Comma-separated core or extra.<key> columns."),
    ] = None,
    dedupe: Annotated[
        str | None,
        typer.Option(
            "--dedupe",
            help="Deduplication mode: none, canonical_url, or near_dup_cluster_id.",
        ),
    ] = None,
    sort: Annotated[
        str | None,
        typer.Option(
            "--sort",
            help="Sort order: published_desc, fetched_desc, or source_asc.",
        ),
    ] = None,
    limit: Annotated[
        int | None,
        typer.Option("--limit", help="Maximum compiled rows (1..250000)."),
    ] = None,
    fmt: Annotated[
        str | None,
        typer.Option(
            "--format",
            help=(
                "Output format: csv, json, jsonl, markdown, obsidian, "
                "obsidian_vault, xlsx, or rss."
            ),
        ),
    ] = None,
    output: Annotated[
        Path | None,
        typer.Option(
            "--output",
            help="Explicit output file or vault directory path (defaults under exports/).",
        ),
    ] = None,
    save_recipe_slug: Annotated[
        str | None,
        typer.Option("--save-recipe", help="Save effective settings as recipes/<slug>.yaml."),
    ] = None,
    changed_only: Annotated[
        bool | None,
        typer.Option(
            "--changed-only/--no-changed-only",
            help="Export only items with detected change events (delta compile).",
        ),
    ] = None,
    change_type: Annotated[
        list[str] | None,
        typer.Option(
            "--change-type",
            help="Filter changed-only events by type: added, changed, or removed (repeatable).",
        ),
    ] = None,
) -> None:
    """Compile multi-source mentions into CSV, JSON, JSONL, Markdown, Obsidian, Excel, or RSS."""
    resolved_config = resolve_config_path(config)
    recipes_dir = recipes_dir_for_config(resolved_config)
    if list_recipes_flag:
        saved = list_recipes(recipes_dir)
        if not saved:
            typer.echo("No saved compile recipes found.")
            return
        for item in saved:
            src_label = ",".join(item.filters.source_ids) if item.filters.source_ids else "all"
            col_label = str(len(item.columns)) if item.columns else "default"
            delta_suffix = " changed_only=true" if item.filters.changed_only else ""
            desc_suffix = f" - {item.description}" if item.description else ""
            typer.echo(
                f"{item.name}: format={item.format.value} sources={src_label} "
                f"columns={col_label} dedupe={item.filters.deduplicate.value} "
                f"limit={item.filters.limit}{delta_suffix}{desc_suffix}"
            )
        return

    base_recipe: CompileRecipe | None = None
    if recipe is not None:
        try:
            base_recipe = load_recipe(recipes_dir, recipe.strip())
        except RecipeError as exc:
            typer.echo(f"Compile failed: {_sanitize_error(exc)}", err=True)
            raise typer.Exit(code=2) from exc

    base_filter = base_recipe.filters if base_recipe is not None else CompileFilter()

    try:
        effective_format = (
            CompileFormat(fmt.strip().lower())
            if fmt is not None
            else (base_recipe.format if base_recipe is not None else CompileFormat.CSV)
        )
    except ValueError as exc:
        raise typer.BadParameter(
            "Expected --format to be 'csv', 'json', 'jsonl', 'markdown', 'obsidian', "
            "'obsidian_vault', 'xlsx', or 'rss'."
        ) from exc

    try:
        effective_dedupe = (
            CompileDedupeMode(dedupe.strip().lower())
            if dedupe is not None
            else base_filter.deduplicate
        )
    except ValueError as exc:
        raise typer.BadParameter(
            "Expected --dedupe to be 'none', 'canonical_url', or 'near_dup_cluster_id'."
        ) from exc

    try:
        effective_sort = (
            CompileSortOrder(sort.strip().lower())
            if sort is not None
            else base_filter.sort_order
        )
    except ValueError as exc:
        raise typer.BadParameter(
            "Expected --sort to be 'published_desc', 'fetched_desc', or 'source_asc'."
        ) from exc

    if limit is not None and not (1 <= limit <= 250_000):
        raise typer.BadParameter("Expected --limit to be between 1 and 250000.")

    parsed_change_tokens = _split_multi_flag(change_type)
    parsed_change_types: tuple[ChangeEventType, ...] | None = None
    if parsed_change_tokens is not None:
        validated_types: list[ChangeEventType] = []
        for token in parsed_change_tokens:
            try:
                validated_types.append(ChangeEventType(token.lower()))
            except ValueError as exc:
                valid = ", ".join(member.value for member in ChangeEventType)
                raise typer.BadParameter(
                    f"Invalid --change-type {token!r}. Expected one of: {valid}."
                ) from exc
        parsed_change_types = tuple(dict.fromkeys(validated_types))

    effective_changed_only = (
        changed_only
        if changed_only is not None
        else (True if parsed_change_types else base_filter.changed_only)
    )
    effective_change_types = (
        parsed_change_types
        if parsed_change_types is not None
        else base_filter.change_event_types
    )

    since_utc = _parse_since_utc(since) if since is not None else base_filter.since
    until_utc = _parse_since_utc(until) if until is not None else base_filter.until
    parsed_sources = _split_multi_flag(sources)
    parsed_presets = _split_multi_flag(preset)
    parsed_tags = _split_multi_flag(tag)
    parsed_columns = (
        tuple(col.strip() for col in columns.split(",") if col.strip())
        if columns is not None
        else (base_recipe.columns if base_recipe is not None else ())
    )

    recipe_name = (
        save_recipe_slug.strip()
        if save_recipe_slug is not None
        else (base_recipe.name if base_recipe is not None else "adhoc-compile")
    )
    # Never persist an arbitrary CLI --output path into a saved recipe.
    safe_output_filename = (
        base_recipe.output_filename
        if (base_recipe is not None and output is None)
        else None
    )

    try:
        effective_recipe = CompileRecipe(
            name=recipe_name,
            description=base_recipe.description if base_recipe is not None else "",
            format=effective_format,
            columns=parsed_columns,
            filters=CompileFilter(
                source_ids=(
                    parsed_sources if parsed_sources is not None else base_filter.source_ids
                ),
                presets=(
                    parsed_presets if parsed_presets is not None else base_filter.presets
                ),
                tags=(parsed_tags if parsed_tags is not None else base_filter.tags),
                since=since_utc,
                until=until_utc,
                search=search if search is not None else base_filter.search,
                deduplicate=effective_dedupe,
                sort_order=effective_sort,
                limit=limit if limit is not None else base_filter.limit,
                changed_only=effective_changed_only,
                change_event_types=effective_change_types,
            ),
            output_filename=safe_output_filename,
        )
    except ValidationError as exc:
        typer.echo(f"Invalid compile options: {_sanitize_error(exc)}", err=True)
        raise typer.Exit(code=2) from exc

    app_config = _load_config_or_exit(resolved_config)
    exports_dir = exports_dir_for_config(resolved_config)
    try:
        destination = (
            output
            if output is not None
            else resolve_recipe_output_path(exports_dir, effective_recipe)
        )
        with build_db_container(app_config) as db:
            compiler = MentionCompiler(
                db.mention_repo,
                change_repo=db.change_repo,
                run_repo=db.run_repo,
            )
            if (
                effective_recipe.format in STREAMABLE_COMPILE_FORMATS
                and not effective_recipe.filters.changed_only
            ):
                stream = compiler.stream(effective_recipe)
                result = write_compiled_stream(
                    stream.columns,
                    stream.rows,
                    effective_recipe,
                    destination,
                    sources_fn=lambda: tuple(stream.sources_included),
                    duplicates_removed_fn=lambda: stream.duplicates_removed,
                    warnings=stream.warnings,
                )
            else:
                dataset = compiler.preview(effective_recipe)
                result = write_compiled_dataset(dataset, effective_recipe, destination)
        saved_recipe_path: Path | None = None
        if save_recipe_slug is not None:
            saved_recipe_path = save_recipe(recipes_dir, effective_recipe)
    except Exception as exc:
        typer.echo(f"Compile failed: {_sanitize_error(exc)}", err=True)
        raise typer.Exit(code=1) from exc

    if result.format == CompileFormat.OBSIDIAN_VAULT:
        typer.echo(
            f"Compiled {result.row_count} row(s) ({result.format.value}, "
            f"written={result.notes_written}, unchanged={result.notes_unchanged}, "
            f"skipped_unmanaged={result.notes_skipped_unmanaged}, "
            f"dupes_removed={result.duplicates_removed}) to {result.output_path}"
        )
    else:
        typer.echo(
            f"Compiled {result.row_count} row(s) ({result.format.value}, "
            f"dupes_removed={result.duplicates_removed}) to {result.output_path}"
        )
    if saved_recipe_path is not None:
        typer.echo(f"Saved recipe '{effective_recipe.name}' to {saved_recipe_path}")
    for warning in result.warnings:
        typer.echo(f"Warning: {warning}", err=True)


@app.command()
def schedule(
    config: Annotated[
        Path | None,
        typer.Option("--config", help=_CONFIG_OPTION_HELP),
    ] = None,
    health_host: Annotated[
        str | None,
        typer.Option("--health-host", help="Bind host for /health HTTP server."),
    ] = None,
    health_port: Annotated[
        int | None,
        typer.Option("--health-port", help="Bind port for /health HTTP server."),
    ] = None,
    run_on_start: Annotated[
        bool,
        typer.Option("--run-on-start", help="Execute one immediate pass before interval loop."),
    ] = False,
    no_auto_migrate: Annotated[
        bool,
        typer.Option(
            "--no-auto-migrate",
            help="Skip automatic idempotent SQL migrations before scheduling.",
        ),
    ] = False,
    auto_heal: Annotated[
        bool,
        typer.Option(
            "--auto-heal/--no-auto-heal",
            help=(
                "Automatically attempt self-healing ($0 replay first, then BYOK LLM if "
                "configured) and replay when a scheduled run quarantines."
            ),
        ),
    ] = False,
) -> None:
    """Run the unattended APScheduler loop with /health endpoint (zero-LLM default path)."""
    if health_port is not None and not (1 <= health_port <= 65535):
        raise typer.BadParameter("Expected --health-port between 1 and 65535.")

    resolved_config = resolve_config_path(config)
    config_dir = resolved_config.resolve().parent
    app_config = _load_config_or_exit(resolved_config)
    with build_container(
        app_config,
        include_healing=auto_heal,
        enable_llm=auto_heal,
        memory_dir=config_dir / "memory",
        config_dir=config_dir,
    ) as container:
        if not no_auto_migrate:
            ensure_migrations_applied(container.pool)
        runner = SourceScheduler(
            container,
            health_host=health_host,
            health_port=health_port,
            run_on_start=run_on_start,
            auto_heal=auto_heal,
            max_concurrency=app_config.max_concurrency,
            max_browser_concurrency=app_config.max_browser_concurrency,
        )
        runner.start()


def _parse_process_env_bool(env: dict[str, str], name: str) -> bool:
    return env.get(name, "").strip().lower() in {"1", "true", "yes"}


@app.command()
def mcp(
    config: Annotated[
        Path | None,
        typer.Option("--config", help=_CONFIG_OPTION_HELP),
    ] = None,
    print_config: Annotated[
        bool,
        typer.Option(
            "--print-config",
            help="Print a secret-free MCP client JSON config snippet and exit.",
        ),
    ] = False,
    allow_writes: Annotated[
        bool | None,
        typer.Option(
            "--allow-writes/--no-allow-writes",
            help=(
                "Enable guarded write-capable MCP tools "
                "(propose_source, save_source, run_source, compile_export)."
            ),
        ),
    ] = None,
    auto_init: Annotated[
        bool | None,
        typer.Option(
            "--auto-init/--no-auto-init",
            help=(
                "Auto-create starter SQLite config.yaml and apply pending migrations "
                "on startup (requires --allow-writes)."
            ),
        ),
    ] = None,
) -> None:
    r"""Run the Faramir MCP server over stdio (requires faramir-cli\[mcp])."""
    # Resolve opt-in flags from CLI or process env BEFORE any .env file is loaded.
    process_environ = dict(os.environ)
    effective_allow_writes = (
        allow_writes
        if allow_writes is not None
        else _parse_process_env_bool(process_environ, "FARAMIR_MCP_ALLOW_WRITES")
    )
    effective_auto_init = (
        auto_init
        if auto_init is not None
        else _parse_process_env_bool(process_environ, "FARAMIR_MCP_AUTO_INIT")
    )

    if effective_auto_init and not effective_allow_writes:
        typer.echo("--auto-init requires --allow-writes", err=True)
        raise typer.Exit(code=2)

    resolved_config = resolve_config_path(config)
    if print_config:
        typer.echo(
            json.dumps(
                build_mcp_client_config(
                    resolved_config,
                    allow_writes=effective_allow_writes,
                    auto_init=effective_auto_init,
                ),
                indent=2,
            )
        )
        typer.echo(
            f"Note: Faramir auto-loads .env next to {resolved_config.resolve()} at runtime.",
            err=True,
        )
        return

    try:
        from faramir.interfaces.mcp_server import run_mcp_stdio
    except ImportError as exc:
        typer.echo(
            'MCP extra is not installed. Install with: pip install "faramir-cli[mcp]"',
            err=True,
        )
        raise typer.Exit(code=1) from exc

    if effective_allow_writes and effective_auto_init:
        try:
            ensure_mcp_workspace_initialized(resolved_config)
        except (OSError, ValueError, ValidationError) as exc:
            typer.echo(f"Auto-init failed: {_sanitize_error(exc)}", err=True)
            raise typer.Exit(code=1) from exc

    app_config = _load_config_or_exit(resolved_config)
    try:
        if effective_allow_writes:
            run_mcp_stdio(
                app_config,
                config_path=resolved_config,
                allow_writes=True,
                auto_migrate=effective_auto_init,
                environ=process_environ,
            )
        else:
            run_mcp_stdio(app_config)
    except Exception as exc:
        typer.echo(f"MCP server failed: {_sanitize_error(exc)}", err=True)
        raise typer.Exit(code=1) from exc


@app.command()
def ui(
    config: Annotated[
        Path | None,
        typer.Option("--config", help=_CONFIG_OPTION_HELP),
    ] = None,
) -> None:
    r"""Launch the optional calm, keyboard-first Faramir TUI (requires faramir-cli\[tui])."""
    try:
        run_tui_fn = _load_tui_runner()
    except ImportError as exc:
        typer.echo(
            'TUI extra is not installed. Install with: pip install "faramir-cli[tui]"',
            err=True,
        )
        raise typer.Exit(code=1) from exc

    resolved_config = resolve_config_path(config)
    if not resolved_config.is_file():
        typer.echo(
            f"Config file not found: {resolved_config}. "
            "Run 'faramir init --global' or 'faramir init' to create one.",
            err=True,
        )
        raise typer.Exit(code=1)

    _launch_tui_with_config(resolved_config, run_tui_fn)


def _resolve_memory_dir(config: Path | None, memory_dir: Path | None) -> Path:
    if memory_dir is not None:
        return memory_dir
    if config is not None:
        return config.resolve().parent / "memory"
    auto_cfg = resolve_config_path(None)
    if auto_cfg.exists():
        return auto_cfg.resolve().parent / "memory"
    return Path("memory")


@memory_app.command(name="list")
def memory_list(
    ctx: typer.Context,
    config: Annotated[
        Path | None,
        typer.Option("--config", help="Optional config.yaml path to resolve sibling memory/ dir."),
    ] = None,
    memory_dir: Annotated[
        Path | None,
        typer.Option("--memory-dir", help="Explicit memory/ directory override."),
    ] = None,
) -> None:
    """List per-domain scraping memory playbooks offline (zero DB connection)."""
    store = FileSiteMemoryStore(_resolve_memory_dir(config, memory_dir))
    playbooks = [
        pb
        for domain in store.list_domains()
        if (pb := store.load(domain)) is not None
    ]
    render_memory_list(playbooks, rich_enabled=_use_rich(ctx))


@memory_app.command(name="show")
def memory_show(
    ctx: typer.Context,
    domain: Annotated[str, typer.Argument(help="Domain or URL to display scraping memory for.")],
    config: Annotated[
        Path | None,
        typer.Option("--config", help="Optional config.yaml path to resolve sibling memory/ dir."),
    ] = None,
    memory_dir: Annotated[
        Path | None,
        typer.Option("--memory-dir", help="Explicit memory/ directory override."),
    ] = None,
) -> None:
    """Display structured facts and operator notes for one domain playbook offline."""
    store = FileSiteMemoryStore(_resolve_memory_dir(config, memory_dir))
    playbook = store.load(domain)
    if playbook is None:
        typer.echo(f"No site memory playbook found for: {domain}", err=True)
        raise typer.Exit(code=1)
    render_memory_show(playbook, rich_enabled=_use_rich(ctx))


@app.command()
def update(
    ctx: typer.Context,
    check: Annotated[
        bool,
        typer.Option(
            "--check",
            help="Check PyPI or GitHub Releases for a newer version without mutating anything.",
        ),
    ] = False,
    ref: Annotated[
        str | None,
        typer.Option(
            "--ref",
            help="Upgrade to a specific Git tag/branch (e.g. v0.6.1).",
        ),
    ] = None,
    source: Annotated[
        str | None,
        typer.Option(
            "--source",
            help="Explicit GitHub URL or local path to upgrade from.",
        ),
    ] = None,
    dry_run: Annotated[
        bool,
        typer.Option(
            "--dry-run",
            help="Print install method, origin, and exact upgrade command without running.",
        ),
    ] = False,
    yes: Annotated[
        bool,
        typer.Option("--yes", "-y", help="Skip confirmation prompt."),
    ] = False,
) -> None:
    """Check for updates or safely upgrade the installed Faramir CLI."""
    rich_enabled = _use_rich(ctx)
    info = detect_install_info()
    try:
        plan = build_update_plan(info, ref=ref, source=source)
    except ValueError as exc:
        raise typer.BadParameter(str(exc)) from exc

    if check:
        with status_spinner("Checking latest Faramir version...", enabled=rich_enabled):
            result = check_latest_version(info, ref=ref, source=source)
        render_update_check(result, rich_enabled=rich_enabled)
        if result.status == "error":
            raise typer.Exit(code=1)
        return

    if plan.refused_reason:
        render_self_manage_plan(plan, dry_run=dry_run, rich_enabled=rich_enabled)
        if not dry_run:
            raise typer.Exit(code=1)
        return

    if dry_run:
        render_self_manage_plan(plan, dry_run=True, rich_enabled=rich_enabled)
        return

    if plan.windows_self_locked:
        render_self_manage_plan(plan, dry_run=False, rich_enabled=rich_enabled)
        render_windows_self_lock_handoff(plan, rich_enabled=rich_enabled)
        return

    render_self_manage_plan(plan, dry_run=False, rich_enabled=rich_enabled)
    if not yes:
        confirmed = typer.confirm(
            f"Run upgrade command ({plan.command_str})?",
            default=True,
        )
        if not confirmed:
            safe_echo("Cancelled; Faramir was not modified.")
            return

    exit_code = execute_subprocess_plan(plan)
    if exit_code != 0:
        raise typer.Exit(code=exit_code)


@app.command()
def uninstall(
    ctx: typer.Context,
    yes: Annotated[
        bool,
        typer.Option("--yes", "-y", help="Skip confirmation prompt."),
    ] = False,
    dry_run: Annotated[
        bool,
        typer.Option(
            "--dry-run",
            help="Print detected install method, exact uninstall command, and workspace status.",
        ),
    ] = False,
    purge_workspace: Annotated[
        bool,
        typer.Option(
            "--purge-workspace",
            help="Also remove explicit Faramir workspace files in --config's directory.",
        ),
    ] = False,
    config: Annotated[
        Path | None,
        typer.Option(
            "--config",
            help="Workspace config.yaml path (used only with --purge-workspace).",
        ),
    ] = None,
) -> None:
    """Safely uninstall Faramir with optional explicit workspace cleanup."""
    rich_enabled = _use_rich(ctx)
    info = detect_install_info()
    plan = build_uninstall_plan(info)
    purge_plan = (
        plan_workspace_purge(resolve_config_path(config)) if purge_workspace else None
    )

    if dry_run:
        render_self_manage_plan(
            plan,
            dry_run=True,
            purge_plan=purge_plan,
            purge_workspace=purge_workspace,
            rich_enabled=rich_enabled,
        )
        return

    render_self_manage_plan(
        plan,
        dry_run=False,
        purge_plan=purge_plan,
        purge_workspace=purge_workspace,
        rich_enabled=rich_enabled,
    )
    if not yes:
        prompt_text = (
            f"Purge explicit Faramir workspace files in {purge_plan.workspace_dir} "
            f"and uninstall Faramir?"
            if (purge_workspace and purge_plan is not None and purge_plan.has_targets)
            else f"Uninstall Faramir ({info.method})?"
        )
        confirmed = typer.confirm(prompt_text, default=False)
        if not confirmed:
            safe_echo("Cancelled; nothing was removed.")
            return

    if purge_workspace and purge_plan is not None:
        purge_result = purge_workspace_files(purge_plan)
        if purge_result.removed_paths:
            removed_names = ", ".join(p.name for p in purge_result.removed_paths)
            safe_echo(
                f"Purged workspace items in {purge_result.workspace_dir}: {removed_names}"
            )
        else:
            safe_echo(f"No Faramir workspace files found to purge in {purge_result.workspace_dir}.")
        if purge_result.errors:
            for err_msg in purge_result.errors:
                safe_echo(f"Purge error: {err_msg}", err=True)
            raise typer.Exit(code=1)

    if plan.windows_self_locked:
        render_windows_self_lock_handoff(plan, rich_enabled=rich_enabled)
        return

    exit_code = execute_subprocess_plan(plan)
    if exit_code != 0:
        raise typer.Exit(code=exit_code)


def _resolve_llm_env_and_guard(
    config: Path | None,
) -> tuple[Path, Path, LlmBudgetAndCircuitGuard]:
    resolved_config = resolve_config_path(config)
    load_dotenv_if_present(resolved_config)
    env_path = resolved_config.resolve().parent / ".env"
    usage_path = llm_usage_path_for_workspace(config_path=resolved_config)
    guard = LlmBudgetAndCircuitGuard(usage_path)
    return resolved_config, env_path, guard


@llm_app.command("status")
def llm_status(
    ctx: typer.Context,
    config: Annotated[
        Path | None,
        typer.Option("--config", help=_CONFIG_OPTION_HELP),
    ] = None,
    plain: Annotated[
        bool,
        typer.Option("--plain", help="Disable Rich formatting."),
    ] = False,
) -> None:
    """Show BYOK LLM provider, masked key, OS shadowing, daily budget, and circuit breaker."""
    _, env_path, guard = _resolve_llm_env_and_guard(config)
    base_url = os.environ.get("FARAMIR_LLM_BASE_URL", "").strip()
    model = os.environ.get("FARAMIR_LLM_MODEL", "").strip()
    api_key = os.environ.get("FARAMIR_LLM_API_KEY", "").strip() or None

    preset_key = detect_provider_preset(base_url)
    preset = get_provider_preset(preset_key)
    provider_label = preset.label if preset is not None and base_url else "(not configured)"
    rec = classify_llm_model(model) if model else None
    shadowed = tuple(detect_llm_env_shadowing(env_path))
    mismatch = detect_key_provider_mismatch(api_key, base_url) if (api_key and base_url) else None
    key_source = resolve_llm_key_source(env_path)
    view = LlmStatusView(
        provider_label=provider_label,
        base_url=base_url,
        model=model,
        model_tier=rec.tier.value if rec is not None else "",
        model_advisory=rec.reason if rec is not None else "",
        masked_key=mask_api_key(api_key),
        key_source=key_source,
        env_path=str(env_path),
        shadowed_vars=shadowed,
        mismatch_warning=mismatch,
        guard=guard.snapshot(),
    )
    render_llm_status(view, rich_enabled=_use_rich(ctx) and not plain)


@llm_app.command("set")
def llm_set(
    provider: Annotated[
        str | None,
        typer.Option(
            "--provider",
            help=(
                "Built-in provider preset (nvidia, openrouter, openai, "
                "groq, deepseek, gemini, ollama, custom)."
            ),
        ),
    ] = None,
    base_url: Annotated[
        str | None,
        typer.Option("--base-url", help="OpenAI-compatible API base URL."),
    ] = None,
    model: Annotated[
        str | None,
        typer.Option("--model", help="Model identifier."),
    ] = None,
    api_key: Annotated[
        str | None,
        typer.Option(
            "--api-key",
            help="API key value (prefer --api-key-stdin or interactive prompt).",
        ),
    ] = None,
    api_key_stdin: Annotated[
        bool,
        typer.Option("--api-key-stdin", help="Read API key securely from stdin."),
    ] = False,
    config: Annotated[
        Path | None,
        typer.Option("--config", help=_CONFIG_OPTION_HELP),
    ] = None,
    test: Annotated[
        bool,
        typer.Option("--test", help="Run a live /models endpoint probe after saving."),
    ] = False,
    yes: Annotated[
        bool,
        typer.Option(
            "--yes",
            "-y",
            help="Skip overwrite and provider-mismatch confirmation prompts.",
        ),
    ] = False,
    plain: Annotated[
        bool,
        typer.Option("--plain", help="Disable Rich formatting."),
    ] = False,
) -> None:
    """Save BYOK LLM settings to sibling .env with validation, masking, and breaker reset."""
    _ = plain
    if api_key is not None and api_key_stdin:
        safe_echo("Specify either --api-key or --api-key-stdin, not both.", err=True)
        raise typer.Exit(code=2)

    _, env_path, guard = _resolve_llm_env_and_guard(config)
    existing_dotenv = dotenv_values(env_path) if env_path.is_file() else {}
    existing_url = str(
        existing_dotenv.get("FARAMIR_LLM_BASE_URL")
        or os.environ.get("FARAMIR_LLM_BASE_URL")
        or ""
    ).strip()
    existing_model = str(
        existing_dotenv.get("FARAMIR_LLM_MODEL")
        or os.environ.get("FARAMIR_LLM_MODEL")
        or ""
    ).strip()
    existing_key = str(existing_dotenv.get("FARAMIR_LLM_API_KEY") or "").strip() or None

    chosen_preset = None
    if provider is not None:
        chosen_preset = get_provider_preset(provider.strip().lower())
        if chosen_preset is None:
            valid = ", ".join(p.key for p in LLM_PROVIDER_PRESETS)
            safe_echo(f"Unknown --provider {provider!r}. Valid presets: {valid}.", err=True)
            raise typer.Exit(code=2)

    effective_url = (
        base_url.strip()
        if base_url is not None
        else (
            chosen_preset.base_url
            if (chosen_preset is not None and chosen_preset.base_url)
            else existing_url
        )
    )
    effective_model = (
        model.strip()
        if model is not None
        else (
            chosen_preset.default_model
            if (chosen_preset is not None and chosen_preset.default_model)
            else existing_model
        )
    )
    if not effective_url:
        safe_echo(
            "Base URL is required. Pass --provider or --base-url.",
            err=True,
        )
        raise typer.Exit(code=2)
    if not effective_model:
        safe_echo(
            "Model is required. Pass --model or choose a --provider preset.",
            err=True,
        )
        raise typer.Exit(code=2)

    new_key: str | None = None
    key_supplied = False
    if api_key_stdin:
        new_key = sys.stdin.read().strip() or None
        key_supplied = True
    elif api_key is not None:
        new_key = api_key.strip() or None
        key_supplied = True
    elif (
        not yes
        and sys.stdin.isatty()
        and (chosen_preset is None or chosen_preset.requires_api_key)
    ):
        prompt_label = (
            f"API Key (leave blank to keep {mask_api_key(existing_key)})"
            if existing_key
            else "API Key (leave blank for local no-key endpoint)"
        )
        entered = typer.prompt(
            prompt_label,
            default="",
            show_default=False,
            hide_input=True,
        )
        if entered.strip():
            new_key = entered.strip()
            key_supplied = True

    keep_existing_key = bool(existing_key and not key_supplied)
    effective_key = new_key if key_supplied else existing_key
    mismatch = (
        detect_key_provider_mismatch(effective_key, effective_url)
        if effective_key
        else None
    )

    confirm_reasons: list[str] = []
    if existing_key and key_supplied and new_key != existing_key:
        confirm_reasons.append(
            f"Existing key ({mask_api_key(existing_key)}) will be overwritten"
        )
    if mismatch:
        safe_echo(f"Warning: {mismatch}", err=True)
        confirm_reasons.append("API key prefix conflicts with provider host")

    if confirm_reasons and not yes:
        summary_prompt = "; ".join(confirm_reasons) + ". Continue?"
        try:
            confirmed = typer.confirm(summary_prompt, default=False)
        except typer.Abort:
            confirmed = False
        if not confirmed:
            safe_echo("Cancelled; .env was not modified.")
            raise typer.Exit(code=1)

    try:
        save_llm_env_settings(
            env_path=env_path,
            base_url=effective_url,
            model=effective_model,
            api_key=new_key,
            keep_existing_key=keep_existing_key,
        )
    except ValueError as exc:
        safe_echo(f"Invalid LLM settings: {_sanitize_error(exc)}", err=True)
        raise typer.Exit(code=2) from exc

    os.environ["FARAMIR_LLM_BASE_URL"] = effective_url
    os.environ["FARAMIR_LLM_MODEL"] = effective_model
    if effective_key:
        os.environ["FARAMIR_LLM_API_KEY"] = effective_key
    else:
        os.environ.pop("FARAMIR_LLM_API_KEY", None)

    safe_echo(
        f"Saved LLM settings to {env_path} "
        f"(base_url={effective_url}, model={effective_model}, key={mask_api_key(effective_key)})."
    )
    shadowed = detect_llm_env_shadowing(env_path)
    if shadowed:
        safe_echo(
            "Warning: OS environment shadows .env for: " + ", ".join(shadowed),
            err=True,
        )

    if test:
        probe = probe_llm_endpoint(effective_url, effective_model, effective_key, guard=guard)
        secrets = (effective_key,) if effective_key else ()
        safe_msg = scrub_secrets(probe.message, secrets)
        if probe.ok and probe.model_found is not False:
            safe_echo(f"Probe PASS: {safe_msg}")
            if probe.warning:
                safe_echo(f"Warning: {scrub_secrets(probe.warning, secrets)}", err=True)
        else:
            cat_label = probe.category.value.upper() if probe.category else "FAILED"
            safe_echo(f"Probe FAIL [{cat_label}]: {safe_msg}", err=True)
            raise typer.Exit(code=1)


@llm_app.command("test")
def llm_test(
    config: Annotated[
        Path | None,
        typer.Option("--config", help=_CONFIG_OPTION_HELP),
    ] = None,
    completion: Annotated[
        bool,
        typer.Option("--completion", help="Also send a 1-token chat completion probe."),
    ] = False,
    plain: Annotated[
        bool,
        typer.Option("--plain", help="Disable Rich formatting."),
    ] = False,
) -> None:
    """Probe the configured BYOK LLM endpoint, rate-limit headers, and OpenRouter credits."""
    _ = plain
    _, _, guard = _resolve_llm_env_and_guard(config)
    base_url = os.environ.get("FARAMIR_LLM_BASE_URL", "").strip()
    model = os.environ.get("FARAMIR_LLM_MODEL", "").strip()
    api_key = os.environ.get("FARAMIR_LLM_API_KEY", "").strip() or None
    secrets = (api_key,) if api_key else ()

    if not base_url or not model:
        safe_echo(
            "BYOK LLM is not configured (set FARAMIR_LLM_BASE_URL and FARAMIR_LLM_MODEL "
            "or run 'faramir llm set').",
            err=True,
        )
        raise typer.Exit(code=1)

    probe = probe_llm_endpoint(base_url, model, api_key, guard=guard)
    safe_msg = scrub_secrets(probe.message, secrets)
    if not probe.ok or probe.model_found is False:
        cat_label = probe.category.value.upper() if probe.category else "FAILED"
        safe_echo(f"FAIL [{cat_label}]: {safe_msg}", err=True)
        raise typer.Exit(code=1)

    safe_echo(f"PASS: {safe_msg} (key={mask_api_key(api_key)})")
    if probe.warning:
        safe_echo(f"Warning: {scrub_secrets(probe.warning, secrets)}", err=True)

    if completion:
        comp = probe_llm_completion(base_url, model, api_key)
        safe_comp_msg = scrub_secrets(comp.message, secrets)
        if not comp.ok:
            cat_label = comp.category.value.upper() if comp.category else "FAILED"
            safe_echo(f"FAIL [{cat_label}]: {safe_comp_msg}", err=True)
            raise typer.Exit(code=1)
        safe_echo(f"PASS: {safe_comp_msg}")


@llm_app.command("clear")
def llm_clear(
    config: Annotated[
        Path | None,
        typer.Option("--config", help=_CONFIG_OPTION_HELP),
    ] = None,
    yes: Annotated[
        bool,
        typer.Option("--yes", "-y", help="Skip confirmation prompt."),
    ] = False,
    plain: Annotated[
        bool,
        typer.Option("--plain", help="Disable Rich formatting."),
    ] = False,
) -> None:
    """Remove saved BYOK LLM keys from sibling .env and reset circuit breaker."""
    _ = plain
    _, env_path, _ = _resolve_llm_env_and_guard(config)
    existing_dotenv = dotenv_values(env_path) if env_path.is_file() else {}
    existing_key = str(existing_dotenv.get("FARAMIR_LLM_API_KEY") or "").strip() or None
    has_saved = any(
        str(existing_dotenv.get(k) or "").strip()
        for k in ("FARAMIR_LLM_BASE_URL", "FARAMIR_LLM_MODEL", "FARAMIR_LLM_API_KEY")
    )

    if has_saved and not yes:
        masked = mask_api_key(existing_key)
        try:
            confirmed = typer.confirm(
                f"Clear saved LLM settings (key={masked}) from {env_path}?",
                default=False,
            )
        except typer.Abort:
            confirmed = False
        if not confirmed:
            safe_echo("Cancelled; .env was not modified.")
            raise typer.Exit(code=1)

    save_llm_env_settings(env_path=env_path, clear=True)
    for key in (
        "FARAMIR_LLM_BASE_URL",
        "FARAMIR_LLM_MODEL",
        "FARAMIR_LLM_API_KEY",
        "FARAMIR_LLM_MAX_TOKENS",
        "FARAMIR_LLM_DISABLE_THINKING",
    ):
        os.environ.pop(key, None)

    safe_echo(f"Cleared BYOK LLM settings from {env_path} and reset LLM circuit breaker.")
    os_overrides = detect_active_os_llm_overrides()
    if os_overrides:
        safe_echo(
            "Warning: OS environment still shadows .env for: "
            + ", ".join(os_overrides)
            + " (unset in your shell to fully disable).",
            err=True,
        )


if __name__ == "__main__":
    app()
