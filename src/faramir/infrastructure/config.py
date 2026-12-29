from __future__ import annotations

import logging
import os
import re
from collections.abc import Mapping
from pathlib import Path
from typing import Any, Literal

import yaml
from dotenv import dotenv_values, load_dotenv
from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator, model_validator

from faramir.domain.contracts import DataContract
from faramir.domain.exceptions import SelectorConfigError
from faramir.domain.models import HttpUrlStr, SourceConfig
from faramir.domain.selectors import SelectorConfig
from faramir.infrastructure.db.sqlite.database import parse_sqlite_url
from faramir.pipeline.tagger import TagRule

DEFAULT_USER_AGENT = "FaramirBot/0.6 (+https://github.com/gnbaba/Faramir)"
_LOGGER = logging.getLogger(__name__)
_ENV_VAR_RE = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)(?::-(.*?))?\}")
_TRUTHY_FLAG_VALUES = frozenset({"1", "true", "yes"})

LLM_SHADOW_ENV_KEYS: tuple[str, ...] = (
    "FARAMIR_LLM_API_KEY",
    "FARAMIR_LLM_BASE_URL",
    "FARAMIR_LLM_MODEL",
)

# Captured at import time before load_dotenv_if_present() mutates os.environ.
_INHERITED_OS_LLM_ENV: dict[str, str] = {
    key: os.environ[key]
    for key in LLM_SHADOW_ENV_KEYS
    if os.environ.get(key, "").strip()
}


def get_inherited_os_llm_env() -> dict[str, str]:
    """Return a copy of the LLM env vars inherited from the parent OS environment."""
    return dict(_INHERITED_OS_LLM_ENV)


def set_inherited_os_llm_env_for_test(snapshot: Mapping[str, str] | None) -> dict[str, str]:
    """Replace the inherited OS LLM env snapshot (for deterministic tests), returning previous."""
    previous = dict(_INHERITED_OS_LLM_ENV)
    _INHERITED_OS_LLM_ENV.clear()
    if snapshot is not None:
        for key in LLM_SHADOW_ENV_KEYS:
            val = snapshot.get(key, "")
            if val.strip():
                _INHERITED_OS_LLM_ENV[key] = val
    return previous


def detect_llm_env_shadowing(
    env_path: Path | None,
    *,
    inherited_os_env: Mapping[str, str] | None = None,
) -> list[str]:
    """Return FARAMIR_LLM_* variable names where parent OS env shadows a sibling .env file.

    Never returns raw secret values.
    """
    if env_path is None or not env_path.is_file():
        return []
    try:
        parsed_dotenv = dotenv_values(env_path)
    except OSError as exc:
        _LOGGER.warning("Skipping unreadable .env file %s (%s)", env_path, type(exc).__name__)
        return []

    os_source: Mapping[str, str] = (
        _INHERITED_OS_LLM_ENV if inherited_os_env is None else inherited_os_env
    )
    shadowed: list[str] = []
    for key in LLM_SHADOW_ENV_KEYS:
        os_val = str(os_source.get(key, "") or "").strip()
        dotenv_val = str(parsed_dotenv.get(key, "") or "").strip()
        if os_val and dotenv_val:
            shadowed.append(key)
    return shadowed


def detect_active_os_llm_overrides(
    *,
    inherited_os_env: Mapping[str, str] | None = None,
) -> list[str]:
    """Return FARAMIR_LLM_* variable names currently set in the inherited OS environment."""
    os_source: Mapping[str, str] = (
        _INHERITED_OS_LLM_ENV if inherited_os_env is None else inherited_os_env
    )
    return [
        key
        for key in LLM_SHADOW_ENV_KEYS
        if str(os_source.get(key, "") or "").strip()
    ]


def resolve_llm_key_source(
    env_path: Path | None,
    *,
    active_environ: Mapping[str, str] | None = None,
    inherited_os_env: Mapping[str, str] | None = None,
) -> Literal["os_env", ".env", "unset"]:
    """Determine whether FARAMIR_LLM_API_KEY comes from os_env, .env, or is unset."""
    env = os.environ if active_environ is None else active_environ
    active_key = str(env.get("FARAMIR_LLM_API_KEY", "") or "").strip()
    if not active_key:
        return "unset"
    os_source: Mapping[str, str] = (
        _INHERITED_OS_LLM_ENV if inherited_os_env is None else inherited_os_env
    )
    if str(os_source.get("FARAMIR_LLM_API_KEY", "") or "").strip():
        return "os_env"
    if env_path is not None and env_path.is_file():
        try:
            dotenv_key = str(dotenv_values(env_path).get("FARAMIR_LLM_API_KEY", "") or "").strip()
            if dotenv_key:
                return ".env"
        except OSError:
            pass
    return "os_env"


def get_faramir_home(*, environ: Mapping[str, str] | None = None) -> Path:
    """Return the global Faramir workspace directory ($FARAMIR_HOME or ~/.faramir)."""
    env = os.environ if environ is None else environ
    raw_home = env.get("FARAMIR_HOME", "").strip()
    if raw_home:
        return Path(raw_home).expanduser()
    return Path.home() / ".faramir"


def default_global_config_path(*, environ: Mapping[str, str] | None = None) -> Path:
    """Return the global workspace config.yaml path ($FARAMIR_HOME/config.yaml)."""
    return get_faramir_home(environ=environ) / "config.yaml"


def resolve_config_path(
    explicit: Path | None = None,
    *,
    cwd: Path | None = None,
    environ: Mapping[str, str] | None = None,
) -> Path:
    """Resolve config.yaml via --config > FARAMIR_CONFIG(_PATH) > ./config.yaml > global."""
    if explicit is not None:
        return explicit

    env = os.environ if environ is None else environ
    for env_key in ("FARAMIR_CONFIG", "FARAMIR_CONFIG_PATH"):
        raw_cfg = env.get(env_key, "").strip()
        if raw_cfg:
            return Path(raw_cfg).expanduser()

    local_path = Path("config.yaml") if cwd is None else cwd / "config.yaml"
    if local_path.exists():
        return local_path

    return default_global_config_path(environ=env)


def load_dotenv_if_present(
    config_path: Path | None = None,
    *,
    environ: Mapping[str, str] | None = None,
) -> Path | None:
    """Silently load a sibling .env file with override=False unless disabled."""
    active_environ = os.environ if environ is None else environ
    if str(active_environ.get("FARAMIR_NO_DOTENV", "")).strip().lower() in _TRUTHY_FLAG_VALUES:
        return None

    candidate = (
        config_path.resolve().parent / ".env"
        if config_path is not None
        else Path.cwd() / ".env"
    )
    try:
        if not candidate.is_file():
            return None
        load_dotenv(dotenv_path=candidate, override=False)
    except OSError as exc:
        _LOGGER.warning("Skipping unreadable .env file %s (%s)", candidate, type(exc).__name__)
        return None
    return candidate


def _expand_str(text: str, environ: Mapping[str, str]) -> str:
    def _replace(match: re.Match[str]) -> str:
        var_name = match.group(1)
        default_value = match.group(2)
        env_value = environ.get(var_name)
        if default_value is not None:
            return env_value if env_value else default_value
        if var_name not in environ:
            raise ValueError(f"Missing required environment variable: {var_name}")
        return environ[var_name]

    return _ENV_VAR_RE.sub(_replace, text)


def _is_absolute_sqlite_target(raw_target: str) -> bool:
    if raw_target.startswith("/") or raw_target.startswith("\\\\"):
        return True
    return (
        len(raw_target) >= 3
        and raw_target[0].isalpha()
        and raw_target[1] == ":"
        and raw_target[2] in ("/", "\\")
    )


def _resolve_relative_sqlite_url(database_url: str, base_dir: Path) -> str:
    if not database_url.startswith("sqlite:///"):
        return database_url
    raw_target = database_url[len("sqlite:///") :]
    if not raw_target or raw_target == ":memory:" or "?" in raw_target or "#" in raw_target:
        return database_url
    if _is_absolute_sqlite_target(raw_target):
        return database_url
    resolved_path = (base_dir / raw_target).resolve()
    return f"sqlite:///{resolved_path.as_posix()}"


def expand_env_vars(value: Any, environ: Mapping[str, str]) -> Any:
    """Recursively resolve ${VAR_NAME} placeholders in strings, lists, and dicts."""
    if isinstance(value, str):
        return _expand_str(value, environ)
    if not isinstance(value, (list, dict)):
        return value
    if isinstance(value, list):
        return [expand_env_vars(item, environ) for item in value]
    return {key: expand_env_vars(val, environ) for key, val in value.items()}


class TagRuleConfig(BaseModel):
    """Declarative YAML configuration for a deterministic tagger rule."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    tag: str = Field(min_length=1)
    keywords: tuple[str, ...] = ()
    patterns: tuple[str, ...] = ()

    def to_tag_rule(self) -> TagRule:
        """Convert this config entry into a domain pipeline TagRule."""
        return TagRule(tag=self.tag, keywords=self.keywords, patterns=self.patterns)


class AppConfig(BaseModel):
    """Top-level validated application configuration loaded from YAML."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    database_url: str = Field(min_length=1)
    schedule_interval_minutes: int = Field(default=360, ge=1)
    alert_webhook_url: HttpUrlStr | None = None
    alert_webhook_format: Literal["generic", "slack", "discord"] = "generic"
    alert_apprise_urls: tuple[str, ...] = ()
    cycle_digest: bool = False
    user_agent: str = DEFAULT_USER_AGENT
    default_rate_limit_seconds: float = Field(default=1.0, ge=0.0)
    max_concurrency: int = Field(default=3, ge=1, le=8)
    max_browser_concurrency: int = Field(default=1, ge=1, le=2)
    health_host: str = "127.0.0.1"
    health_port: int = Field(default=8080, ge=1, le=65535)
    tag_rules: tuple[TagRuleConfig, ...] = ()
    sources: tuple[SourceConfig, ...] = ()

    @field_validator("alert_apprise_urls")
    @classmethod
    def _validate_alert_apprise_urls(cls, value: tuple[str, ...]) -> tuple[str, ...]:
        cleaned: list[str] = []
        for item in value:
            trimmed = item.strip()
            if not trimmed:
                raise ValueError("alert_apprise_urls must not contain blank entries")
            cleaned.append(trimmed)
        return tuple(cleaned)

    @field_validator("database_url")
    @classmethod
    def _validate_database_url(cls, value: str) -> str:
        if not value.startswith(("postgresql://", "postgres://", "sqlite:///")):
            raise ValueError(
                "database_url must start with postgresql://, postgres://, or sqlite:///"
            )
        if value.startswith("sqlite:///"):
            parse_sqlite_url(value)
        return value

    @model_validator(mode="after")
    def _validate_unique_source_ids(self) -> AppConfig:
        seen: set[str] = set()
        for source in self.sources:
            if source.source_id in seen:
                raise ValueError(f"Duplicate source_id in app config: {source.source_id}")
            seen.add(source.source_id)
        return self


def load_app_config(path: Path, *, environ: Mapping[str, str] | None = None) -> AppConfig:
    """Load, env-expand, and validate an AppConfig YAML file."""
    raw_text = path.read_text(encoding="utf-8")
    try:
        raw = yaml.safe_load(raw_text)
    except yaml.YAMLError as exc:
        raise ValueError(f"Malformed YAML in {path}: {exc}") from exc
    if not isinstance(raw, dict):
        raise ValueError(f"App config YAML must be a mapping: {path}")
    active_environ = os.environ if environ is None else environ
    expanded = expand_env_vars(raw, active_environ)
    if isinstance(expanded, dict) and isinstance(expanded.get("database_url"), str):
        expanded = {
            **expanded,
            "database_url": _resolve_relative_sqlite_url(
                expanded["database_url"],
                path.resolve().parent,
            ),
        }
    return AppConfig.model_validate(expanded)


def parse_selector_yaml(raw_yaml: str) -> SelectorConfig:
    """Parse and validate raw selector YAML text into a SelectorConfig model."""
    try:
        raw = yaml.safe_load(raw_yaml)
    except yaml.YAMLError as exc:
        raise SelectorConfigError(f"Malformed selector YAML: {exc}") from exc

    if not isinstance(raw, dict):
        raise SelectorConfigError("Selector YAML must be a mapping")

    try:
        return SelectorConfig.model_validate(raw)
    except ValidationError as exc:
        raise SelectorConfigError(f"Invalid selector config: {exc}") from exc


def load_selector_config(path: Path) -> tuple[SelectorConfig, str]:
    """Load and validate a selector YAML file, returning the model and untouched raw text."""
    try:
        raw_text = path.read_text(encoding="utf-8")
    except OSError as exc:
        raise SelectorConfigError(f"Failed to read selector config {path}: {exc}") from exc

    return parse_selector_yaml(raw_text), raw_text


def load_data_contract(path: Path, *, source_id: str | None = None) -> DataContract:
    """Load and validate a DataContract YAML file with optional source_id override."""
    raw_text = path.read_text(encoding="utf-8")
    try:
        raw = yaml.safe_load(raw_text)
    except yaml.YAMLError as exc:
        raise ValueError(f"Malformed YAML in {path}: {exc}") from exc
    if not isinstance(raw, dict):
        raise ValueError(f"Data contract YAML must be a mapping: {path}")
    payload = {**raw, "source_id": source_id} if source_id is not None else raw
    return DataContract.model_validate(payload)
