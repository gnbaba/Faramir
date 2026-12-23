from __future__ import annotations

import os
import subprocess
from pathlib import Path

import pytest
from pydantic import ValidationError

from faramir.domain.contracts import DataContract
from faramir.domain.enums import (
    ConnectorTier,
    ConnectorType,
    ExpectedFieldType,
    PaginationMode,
    ParserEngine,
)
from faramir.domain.exceptions import SelectorConfigError
from faramir.domain.selectors import SelectorConfig
from faramir.infrastructure.config import (
    AppConfig,
    TagRuleConfig,
    default_global_config_path,
    expand_env_vars,
    get_faramir_home,
    load_app_config,
    load_data_contract,
    load_dotenv_if_present,
    load_selector_config,
    resolve_config_path,
)
from faramir.infrastructure.db.sqlite import parse_sqlite_url
from faramir.pipeline.tagger import TagRule


def test_expand_env_vars_resolves_nested_values_and_preserves_non_matches() -> None:
    environ = {"HOST": "db.internal", "PORT": "5432", "TOKEN": "secret-123"}
    raw: dict[str, object] = {
        "dsn": "postgresql://${HOST}:${PORT}/faramir",
        "untouched_dollar": "$HOST",
        "untouched_digits": "${123}",
        "items": ["prefix-${TOKEN}", 42, 3.14, True, None, {"nested": "${HOST}"}],
    }

    expanded = expand_env_vars(raw, environ)

    assert expanded == {
        "dsn": "postgresql://db.internal:5432/faramir",
        "untouched_dollar": "$HOST",
        "untouched_digits": "${123}",
        "items": ["prefix-secret-123", 42, 3.14, True, None, {"nested": "db.internal"}],
    }


def test_expand_env_vars_missing_var_raises_value_error_naming_var() -> None:
    with pytest.raises(ValueError, match="MISSING_DB_PASS"):
        expand_env_vars({"url": "postgresql://user:${MISSING_DB_PASS}@localhost/db"}, {})


def test_tag_rule_config_to_tag_rule() -> None:
    cfg = TagRuleConfig(
        tag="incident",
        keywords=("outage", "downtime"),
        patterns=(r"sev-[01]",),
    )
    assert cfg.to_tag_rule() == TagRule(
        tag="incident",
        keywords=("outage", "downtime"),
        patterns=(r"sev-[01]",),
    )


def test_load_app_config_expands_env_vars_and_validates_fields(tmp_path: Path) -> None:
    config_file = tmp_path / "config.yaml"
    config_file.write_text(
        """
database_url: "postgresql://faramir:${DB_PASSWORD}@localhost:5432/faramir"
schedule_interval_minutes: 120
alert_webhook_url: "https://hooks.example.com/services/${WEBHOOK_TOKEN}"
alert_webhook_format: slack
tag_rules:
  - tag: reliability
    keywords: ["outage"]
    patterns: ["5xx"]
sources:
  - source_id: hn-main
    connector_type: hacker_news
    base_url: "https://${HN_HOST}/v0"
    keywords: ["faramir"]
    extra_params:
      api_key: "${API_KEY}"
""".lstrip(),
        encoding="utf-8",
    )

    cfg = load_app_config(
        config_file,
        environ={
            "DB_PASSWORD": "pw",
            "WEBHOOK_TOKEN": "abc/xyz",
            "HN_HOST": "hacker-news.firebaseio.com",
            "API_KEY": "k123",
        },
    )

    assert isinstance(cfg, AppConfig)
    assert cfg.database_url == "postgresql://faramir:pw@localhost:5432/faramir"
    assert cfg.schedule_interval_minutes == 120
    assert cfg.alert_webhook_url == "https://hooks.example.com/services/abc/xyz"
    assert cfg.alert_webhook_format == "slack"
    assert cfg.tag_rules[0].to_tag_rule() == TagRule(
        tag="reliability",
        keywords=("outage",),
        patterns=("5xx",),
    )
    assert cfg.sources[0].source_id == "hn-main"
    assert cfg.sources[0].base_url == "https://hacker-news.firebaseio.com/v0"
    assert cfg.sources[0].extra_params == {"api_key": "k123"}


def test_load_app_config_rejects_missing_env_var(tmp_path: Path) -> None:
    config_file = tmp_path / "config.yaml"
    config_file.write_text('database_url: "${REQUIRED_DSN}"\n', encoding="utf-8")

    with pytest.raises(ValueError, match="REQUIRED_DSN"):
        load_app_config(config_file, environ={})


@pytest.mark.parametrize("yaml_text", ["- item1\n- item2\n", "just a scalar\n", ""])
def test_load_app_config_rejects_non_dict_yaml(tmp_path: Path, yaml_text: str) -> None:
    config_file = tmp_path / "bad.yaml"
    config_file.write_text(yaml_text, encoding="utf-8")

    with pytest.raises(ValueError):
        load_app_config(config_file, environ={})


def test_load_app_config_rejects_invalid_webhook_url(tmp_path: Path) -> None:
    config_file = tmp_path / "config.yaml"
    config_file.write_text(
        """
database_url: "postgresql://localhost/faramir"
alert_webhook_url: "ftp://hooks.example.com/alert"
""".lstrip(),
        encoding="utf-8",
    )

    with pytest.raises(ValidationError):
        load_app_config(config_file, environ={})


def test_load_app_config_rejects_duplicate_source_ids(tmp_path: Path) -> None:
    config_file = tmp_path / "config.yaml"
    config_file.write_text(
        """
database_url: "postgresql://localhost/faramir"
sources:
  - source_id: hn-dup
    connector_type: hacker_news
    base_url: "https://news.ycombinator.com"
  - source_id: hn-dup
    connector_type: rss_atom
    base_url: "https://example.com/feed.xml"
""".lstrip(),
        encoding="utf-8",
    )

    with pytest.raises(ValidationError, match="hn-dup"):
        load_app_config(config_file, environ={})


def test_load_app_config_uses_os_environ_when_environ_is_none(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("FARAMIR_TEST_DSN", "postgresql://localhost:5432/faramir")
    config_file = tmp_path / "config.yaml"
    config_file.write_text('database_url: "${FARAMIR_TEST_DSN}"\n', encoding="utf-8")

    cfg = load_app_config(config_file)
    assert cfg.database_url == "postgresql://localhost:5432/faramir"


def test_load_selector_config_returns_validated_model_and_untouched_raw_text(
    tmp_path: Path,
) -> None:
    raw_yaml = (
        "version: '1.0.0'\n"
        "connector_type: static_html\n"
        "engine: parsel_html\n"
        "tier: 2\n"
        "item_selector: 'css:article.post'\n"
        "fields:\n"
        "  title:\n"
        "    expr:\n"
        "      - 'css:h2::text'\n"
        "    required: true\n"
        "  body:\n"
        "    expr:\n"
        "      - 'json:$.raw_${UNTOUCHED}'\n"
        "pagination:\n"
        "  mode: next_link\n"
        "  next_selector: 'css:a.next::attr(href)'\n"
        "  max_pages: 3\n"
    )
    selector_file = tmp_path / "selectors.yaml"
    selector_file.write_text(raw_yaml, encoding="utf-8")

    spec, returned_raw = load_selector_config(selector_file)

    assert isinstance(spec, SelectorConfig)
    assert spec.version == "1.0.0"
    assert spec.connector_type == ConnectorType.STATIC_HTML
    assert spec.engine == ParserEngine.PARSEL_HTML
    assert spec.tier == ConnectorTier.STATIC_HTML
    assert spec.item_selector == "css:article.post"
    assert spec.fields["title"].required is True
    assert spec.fields["body"].expr == ("json:$.raw_${UNTOUCHED}",)
    assert spec.pagination.mode == PaginationMode.NEXT_LINK
    assert spec.pagination.max_pages == 3
    assert returned_raw == raw_yaml


def test_load_selector_config_error_cases(tmp_path: Path) -> None:
    missing = tmp_path / "does_not_exist.yaml"
    with pytest.raises(SelectorConfigError):
        load_selector_config(missing)

    malformed = tmp_path / "malformed.yaml"
    malformed.write_text("version: [unclosed\n", encoding="utf-8")
    with pytest.raises(SelectorConfigError):
        load_selector_config(malformed)

    non_dict = tmp_path / "list.yaml"
    non_dict.write_text("- css:div\n", encoding="utf-8")
    with pytest.raises(SelectorConfigError):
        load_selector_config(non_dict)

    invalid_schema = tmp_path / "invalid_schema.yaml"
    invalid_schema.write_text(
        """
version: "1.0.0"
connector_type: static_html
engine: parsel_html
item_selector: "article.post"
""".lstrip(),
        encoding="utf-8",
    )
    with pytest.raises(SelectorConfigError):
        load_selector_config(invalid_schema)


def test_load_data_contract_loads_and_applies_source_id_override(tmp_path: Path) -> None:
    with_id = tmp_path / "contract_with_id.yaml"
    with_id.write_text(
        """
source_id: original-source
version: "2.0.0"
field_rules:
  - field_name: body
    expected_type: str
    required: true
    max_null_rate: 0.05
volume_rule:
  window_days: 14
  min_baseline_runs: 5
  min_ratio_to_baseline: 0.3
  allow_zero_items: false
quarantine_policy:
  max_raw_payload_bytes: 65536
  max_dom_snippet_bytes: 4096
  sample_size: 5
""".lstrip(),
        encoding="utf-8",
    )

    loaded = load_data_contract(with_id)
    assert isinstance(loaded, DataContract)
    assert loaded.source_id == "original-source"
    assert loaded.version == "2.0.0"
    assert loaded.field_rules[0].expected_type == ExpectedFieldType.STR
    assert loaded.volume_rule.window_days == 14
    assert loaded.quarantine_policy.sample_size == 5

    overridden = load_data_contract(with_id, source_id="override-source")
    assert overridden.source_id == "override-source"

    without_id = tmp_path / "contract_without_id.yaml"
    without_id.write_text('version: "1.1.0"\n', encoding="utf-8")
    supplied = load_data_contract(without_id, source_id="supplied-source")
    assert supplied.source_id == "supplied-source"
    assert supplied.version == "1.1.0"


def test_load_data_contract_rejects_non_dict_yaml(tmp_path: Path) -> None:
    bad_contract = tmp_path / "bad_contract.yaml"
    bad_contract.write_text("- not_a_dict\n", encoding="utf-8")

    with pytest.raises(ValueError):
        load_data_contract(bad_contract)


def test_load_dotenv_if_present_isolation_override_kill_switch_and_silent_stdout(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    cwd_dir = tmp_path / "cwd_dir"
    cfg_dir = tmp_path / "cfg_dir"
    isolated_dir = tmp_path / "isolated_dir"
    cwd_dir.mkdir()
    cfg_dir.mkdir()
    isolated_dir.mkdir()

    (cwd_dir / ".env").write_text("FARAMIR_CWD_LEAK_TEST=from_cwd\n", encoding="utf-8")
    (cfg_dir / ".env").write_text(
        "FARAMIR_DOTENV_LOADED=from_sibling\nFARAMIR_EXISTING_VAR=from_dotenv\n",
        encoding="utf-8",
    )
    cfg_file = cfg_dir / "config.yaml"
    cfg_file.write_text("database_url: x\n", encoding="utf-8")
    isolated_cfg = isolated_dir / "config.yaml"
    isolated_cfg.write_text("database_url: x\n", encoding="utf-8")

    monkeypatch.chdir(cwd_dir)
    monkeypatch.delenv("FARAMIR_CWD_LEAK_TEST", raising=False)
    monkeypatch.delenv("FARAMIR_DOTENV_LOADED", raising=False)
    monkeypatch.setenv("FARAMIR_EXISTING_VAR", "from_shell")
    monkeypatch.delenv("FARAMIR_NO_DOTENV", raising=False)

    # 1. Config in isolated_dir MUST NOT fall back to CWD .env
    assert load_dotenv_if_present(isolated_cfg) is None
    assert "FARAMIR_CWD_LEAK_TEST" not in os.environ

    # 2. Kill switch disables loading completely
    assert load_dotenv_if_present(cfg_file, environ={"FARAMIR_NO_DOTENV": "1"}) is None
    assert "FARAMIR_DOTENV_LOADED" not in os.environ

    # 3. Sibling .env loads with override=False (existing shell var wins) and zero stdout
    loaded_path = load_dotenv_if_present(cfg_file)
    assert loaded_path == (cfg_dir / ".env").resolve()
    assert os.environ.get("FARAMIR_DOTENV_LOADED") == "from_sibling"
    assert os.environ.get("FARAMIR_EXISTING_VAR") == "from_shell"

    # 4. config_path=None checks CWD .env
    cwd_loaded = load_dotenv_if_present(None)
    assert cwd_loaded == (cwd_dir / ".env")
    assert os.environ.get("FARAMIR_CWD_LEAK_TEST") == "from_cwd"

    captured = capsys.readouterr()
    assert captured.out == ""


def test_load_dotenv_if_present_handles_os_error_and_permission_error_safely(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    import logging

    import faramir.infrastructure.config as cfg_mod

    secret_val = "sk-never-log-this-secret"
    cfg_file = tmp_path / "config.yaml"
    cfg_file.write_text("database_url: sqlite:///faramir.db\n", encoding="utf-8")
    env_file = tmp_path / ".env"
    env_file.write_text(f"FARAMIR_SECRET_TEST={secret_val}\n", encoding="utf-8")
    monkeypatch.delenv("FARAMIR_NO_DOTENV", raising=False)

    # 1. PermissionError during load_dotenv() logs WARNING (path + exception type), returns None
    def _deny_load(*_args: object, **_kwargs: object) -> bool:
        raise PermissionError(f"denied reading {secret_val}")

    monkeypatch.setattr(cfg_mod, "load_dotenv", _deny_load)
    with caplog.at_level(logging.WARNING, logger="faramir.infrastructure.config"):
        result = load_dotenv_if_present(cfg_file)
    assert result is None
    assert len(caplog.records) == 1
    msg = caplog.records[0].getMessage()
    assert str(env_file.resolve()) in msg
    assert "PermissionError" in msg
    assert secret_val not in msg

    # 2. OSError during candidate.is_file() also fails safely
    caplog.clear()
    orig_is_file = Path.is_file

    def _boom_is_file(self: Path) -> bool:
        if self.name == ".env":
            raise OSError(f"stat failed {secret_val}")
        return orig_is_file(self)

    monkeypatch.setattr(Path, "is_file", _boom_is_file)
    with caplog.at_level(logging.WARNING, logger="faramir.infrastructure.config"):
        result_stat = load_dotenv_if_present(cfg_file)
    assert result_stat is None
    assert len(caplog.records) == 1
    stat_msg = caplog.records[0].getMessage()
    assert str(env_file.resolve()) in stat_msg
    assert "OSError" in stat_msg
    assert secret_val not in stat_msg


def test_gitignore_ignores_dotenv() -> None:
    repo_root = Path(__file__).resolve().parents[2]
    gitignore_lines = {
        line.strip()
        for line in (repo_root / ".gitignore").read_text(encoding="utf-8").splitlines()
        if line.strip() and not line.strip().startswith("#")
    }
    assert ".env" in gitignore_lines
    ignored = subprocess.run(
        ["git", "check-ignore", "-q", ".env"],
        cwd=repo_root,
        check=False,
    )
    assert ignored.returncode == 0


def test_expand_env_vars_supports_posix_defaults_while_bare_missing_still_raises() -> None:
    assert (
        expand_env_vars("${DATABASE_URL:-sqlite:///faramir.db}", {}) == "sqlite:///faramir.db"
    )
    assert (
        expand_env_vars("${DATABASE_URL:-sqlite:///faramir.db}", {"DATABASE_URL": ""})
        == "sqlite:///faramir.db"
    )
    assert (
        expand_env_vars(
            "${DATABASE_URL:-sqlite:///faramir.db}",
            {"DATABASE_URL": "postgresql://u:p@localhost/db"},
        )
        == "postgresql://u:p@localhost/db"
    )
    assert expand_env_vars("prefix-${OPTIONAL_FLAG:-}-suffix", {}) == "prefix--suffix"
    assert (
        expand_env_vars("${HOST:-localhost}:${PORT:-5432}", {"HOST": "db.internal"})
        == "db.internal:5432"
    )
    with pytest.raises(ValueError, match="STILL_REQUIRED"):
        expand_env_vars("${STILL_REQUIRED}", {})


def test_parse_sqlite_url_and_app_config_relative_path_resolution(tmp_path: Path) -> None:
    assert parse_sqlite_url("sqlite:///:memory:") == ":memory:"
    assert parse_sqlite_url("sqlite:///faramir.db") == Path("faramir.db")
    assert parse_sqlite_url("sqlite:////tmp/a.db") == Path("/tmp/a.db")
    assert parse_sqlite_url("sqlite:///C:/data/faramir.db") == Path("C:/data/faramir.db")
    assert parse_sqlite_url("sqlite:////C:/data/faramir.db") == Path("C:/data/faramir.db")

    for bad_url in (
        "postgresql://localhost/db",
        "sqlite:///",
        "sqlite:///   ",
        "sqlite://localhost/faramir.db",
        "sqlite:///faramir.db?mode=ro",
        "sqlite:///:memory:#frag",
    ):
        with pytest.raises(ValueError):
            parse_sqlite_url(bad_url)

    # AppConfig validates allowed schemes
    assert AppConfig(database_url="sqlite:///:memory:").database_url == "sqlite:///:memory:"
    assert AppConfig(database_url="postgres://localhost/db").database_url == (
        "postgres://localhost/db"
    )
    with pytest.raises(ValidationError, match="database_url"):
        AppConfig(database_url="mysql://localhost/db")
    with pytest.raises(ValidationError):
        AppConfig(database_url="sqlite:///")

    nested_dir = tmp_path / "workspace" / "cfg"
    nested_dir.mkdir(parents=True)

    # Relative sqlite URL resolves against config_path.resolve().parent
    rel_cfg = nested_dir / "config.yaml"
    rel_cfg.write_text('database_url: "${DATABASE_URL:-sqlite:///faramir.db}"\n', encoding="utf-8")
    loaded_rel = load_app_config(rel_cfg, environ={})
    expected_db = (nested_dir / "faramir.db").resolve()
    assert loaded_rel.database_url == f"sqlite:///{expected_db.as_posix()}"
    assert parse_sqlite_url(loaded_rel.database_url) == expected_db

    # Subdirectory relative path resolves against config directory too
    sub_cfg = nested_dir / "sub.yaml"
    sub_cfg.write_text('database_url: "sqlite:///./data/local.db"\n', encoding="utf-8")
    loaded_sub = load_app_config(sub_cfg, environ={})
    expected_sub = (nested_dir / "data" / "local.db").resolve()
    assert loaded_sub.database_url == f"sqlite:///{expected_sub.as_posix()}"

    # :memory:, Windows absolute, and POSIX absolute remain unchanged
    for unchanged_url in (
        "sqlite:///:memory:",
        "sqlite:///C:/data/faramir.db",
        "sqlite:////tmp/faramir.db",
    ):
        abs_cfg = nested_dir / "abs.yaml"
        abs_cfg.write_text(f'database_url: "{unchanged_url}"\n', encoding="utf-8")
        assert load_app_config(abs_cfg, environ={}).database_url == unchanged_url


def test_gitignore_ignores_sqlite_database_files() -> None:
    repo_root = Path(__file__).resolve().parents[2]
    for sample in ("faramir.db", "faramir.db-wal", "faramir.db-shm"):
        ignored = subprocess.run(
            ["git", "check-ignore", "-q", sample],
            cwd=repo_root,
            check=False,
        )
        assert ignored.returncode == 0, f"{sample} should be ignored by .gitignore"


def test_workspace_config_path_resolution_precedence_and_faramir_home(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    custom_home = tmp_path / "custom_home"
    assert get_faramir_home(environ={"FARAMIR_HOME": f"  {custom_home}  "}) == custom_home
    assert default_global_config_path(environ={"FARAMIR_HOME": str(custom_home)}) == (
        custom_home / "config.yaml"
    )
    assert get_faramir_home(environ={}) == Path.home() / ".faramir"
    assert default_global_config_path(environ={}) == Path.home() / ".faramir" / "config.yaml"

    local_dir = tmp_path / "project"
    local_dir.mkdir()
    local_cfg = local_dir / "config.yaml"
    local_cfg.write_text('database_url: "sqlite:///faramir.db"\n', encoding="utf-8")

    empty_dir = tmp_path / "empty"
    empty_dir.mkdir()

    explicit_cfg = tmp_path / "explicit.yaml"
    env_cfg = tmp_path / "env_primary.yaml"
    env_legacy_cfg = tmp_path / "env_legacy.yaml"

    full_env = {
        "FARAMIR_CONFIG": str(env_cfg),
        "FARAMIR_CONFIG_PATH": str(env_legacy_cfg),
        "FARAMIR_HOME": str(custom_home),
    }

    # 1. Explicit --config wins over everything
    assert resolve_config_path(explicit_cfg, cwd=local_dir, environ=full_env) == explicit_cfg

    # 2. FARAMIR_CONFIG wins over FARAMIR_CONFIG_PATH, local ./config.yaml, and global home
    assert resolve_config_path(None, cwd=local_dir, environ=full_env) == env_cfg

    # 3. FARAMIR_CONFIG_PATH wins when FARAMIR_CONFIG is absent or blank
    legacy_env = {
        "FARAMIR_CONFIG": "   ",
        "FARAMIR_CONFIG_PATH": str(env_legacy_cfg),
        "FARAMIR_HOME": str(custom_home),
    }
    assert resolve_config_path(None, cwd=local_dir, environ=legacy_env) == env_legacy_cfg

    # 4. Local ./config.yaml wins over global home when present
    home_only_env = {"FARAMIR_HOME": str(custom_home)}
    assert resolve_config_path(None, cwd=local_dir, environ=home_only_env) == local_cfg

    # Preserves relative Path("config.yaml") when cwd=None and ./config.yaml exists
    monkeypatch.chdir(local_dir)
    assert resolve_config_path(None, environ=home_only_env) == Path("config.yaml")

    # 5. Falls back to $FARAMIR_HOME/config.yaml when CWD has no config.yaml
    assert resolve_config_path(None, cwd=empty_dir, environ=home_only_env) == (
        custom_home / "config.yaml"
    )
    monkeypatch.chdir(empty_dir)
    assert resolve_config_path(None, environ=home_only_env) == custom_home / "config.yaml"
