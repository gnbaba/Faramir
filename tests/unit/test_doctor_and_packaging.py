from __future__ import annotations

import importlib.metadata
import importlib.resources
import io
import json
import tomllib
from pathlib import Path
from typing import Any

import httpx
import pytest
from typer.testing import CliRunner

from faramir import __version__
from faramir.domain.enums import LlmErrorCategory
from faramir.domain.healing import LlmProbeResult
from faramir.infrastructure.db.sqlite import SqliteDatabase, run_sqlite_migrations
from faramir.infrastructure.llm.openai_repairer import probe_llm_completion
from faramir.interfaces import doctor as doctor_mod
from faramir.interfaces.bootstrap import (
    resolve_default_fixtures_dir,
    resolve_default_migrations_dir,
)
from faramir.interfaces.cli import app
from faramir.interfaces.console import render_doctor_report
from faramir.interfaces.doctor import (
    DoctorCheck,
    DoctorReport,
    redact_database_url,
    run_doctor,
)

_REPO_ROOT = Path(__file__).resolve().parents[2]
_SQLITE_MIGRATIONS = _REPO_ROOT / "migrations" / "sqlite"


def _write_minimal_config(
    config_path: Path,
    *,
    database_url: str = "sqlite:///faramir.db",
    extra_source_yaml: str = "",
) -> Path:
    body = (
        f"database_url: {database_url}\n"
        "sources:\n"
        "  - source_id: hn-test\n"
        "    connector_type: hacker_news\n"
        "    base_url: https://hn.algolia.com/api/v1/search_by_date\n"
        f"{extra_source_yaml}"
    )
    config_path.write_text(body, encoding="utf-8")
    return config_path


def _check_by_name(report: DoctorReport, name: str) -> DoctorCheck:
    for check in report.checks:
        if check.name == name:
            return check
    raise AssertionError(f"Check not found: {name}")


def test_cli_version_flags_work_in_empty_directory(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("FARAMIR_HOME", str(tmp_path / "home"))
    runner = CliRunner()

    for flag in ("--version", "-V"):
        result = runner.invoke(app, [flag])
        assert result.exit_code == 0, result.output
        assert result.stdout.strip() == f"faramir {__version__}"
        assert __version__ == "0.6.1"


def test_packaging_metadata_license_readme_and_packaged_fixtures(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import re

    pyproject = tomllib.loads((_REPO_ROOT / "pyproject.toml").read_text(encoding="utf-8"))
    project = pyproject["project"]
    assert project["name"] == "faramir-cli"
    assert project["version"] == "0.6.1"
    assert project["license"] == "MIT"
    assert project["license-files"] == ["LICENSE"]
    assert project["scripts"] == {"faramir": "faramir.interfaces.cli:app"}
    assert any(dep.startswith("textual") for dep in project["dependencies"])
    assert any(dep.startswith("openpyxl") for dep in project["dependencies"])
    assert "tui" in project["optional-dependencies"]
    assert "alerts" in project["optional-dependencies"]
    assert any(dep.startswith("apprise") for dep in project["optional-dependencies"]["alerts"])
    assert not any(dep.startswith("apprise") for dep in project["optional-dependencies"]["dev"])
    assert project["authors"] == [{"name": "Gian Baba"}]
    assert project["urls"]["Homepage"] == "https://github.com/gnbaba/Faramir"
    assert project["urls"]["Repository"] == "https://github.com/gnbaba/Faramir"
    assert project["urls"]["Issues"] == "https://github.com/gnbaba/Faramir/issues"
    wheel_cfg = pyproject["tool"]["hatch"]["build"]["targets"]["wheel"]
    assert wheel_cfg["packages"] == ["src/faramir"]
    force_include = wheel_cfg["force-include"]
    assert force_include["migrations"] == "faramir/migrations"
    assert force_include["tests/fixtures"] == "faramir/fixtures"
    sdist_include = pyproject["tool"]["hatch"]["build"]["targets"]["sdist"]["include"]
    assert "/src/faramir" in sdist_include
    assert "/migrations" in sdist_include
    assert "/tests/fixtures" in sdist_include
    assert "/tests/unit" not in sdist_include

    dist = importlib.metadata.distribution("faramir-cli")
    assert dist.version == "0.6.1"
    assert any(ep.name == "faramir" and ep.group == "console_scripts" for ep in dist.entry_points)
    dist_files = {p.as_posix() for p in (dist.files or ())}
    assert "faramir_cli-0.6.1.dist-info/licenses/LICENSE" in dist_files

    license_path = _REPO_ROOT / "LICENSE"
    assert license_path.is_file()
    license_text = license_path.read_text(encoding="utf-8")
    assert "MIT License" in license_text
    assert "Gian Baba" in license_text

    readme_text = (_REPO_ROOT / "README.md").read_text(encoding="utf-8")
    assert "v0.6.1" in readme_text
    assert "uv tool install faramir-cli" in readme_text
    assert "uv tool install --with playwright faramir-cli" in readme_text
    assert "pipx install faramir-cli" in readme_text
    assert "faramir doctor" in readme_text
    assert "faramir init --global" in readme_text
    assert 'src="docs/' not in readme_text
    img_srcs = re.findall(r'<img\b[^>]*\bsrc="([^"]+)"', readme_text)
    assert img_srcs
    assert all(src.startswith("https://") for src in img_srcs)
    assert "## Developer" in readme_text
    assert "## Creator" not in readme_text
    assert "[MIT](https://github.com/gnbaba/Faramir/blob/main/LICENSE)" in readme_text

    # Simulate an isolated wheel install run from an empty directory without tests/fixtures/.
    fake_pkg = tmp_path / "site_pkg" / "faramir"
    fake_fixtures = fake_pkg / "fixtures"
    (fake_fixtures / "discourse").mkdir(parents=True)
    empty_cwd = tmp_path / "empty_cwd"
    empty_cwd.mkdir()

    monkeypatch.chdir(empty_cwd)
    monkeypatch.delenv("FARAMIR_FIXTURES_DIR", raising=False)
    monkeypatch.setattr(importlib.resources, "files", lambda _name: fake_pkg)

    assert resolve_default_fixtures_dir(None) == fake_fixtures


def test_redact_database_url_and_secret_never_leaks_in_outputs(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    assert (
        redact_database_url("postgresql://user:supersecret@db.internal:5432/faramir")
        == "postgresql://***@db.internal:5432/faramir"
    )
    assert redact_database_url("sqlite:///C:/tmp/faramir.db") == "sqlite:///C:/tmp/faramir.db"

    secret_key = "nvapi-super-secret-value"
    cfg = _write_minimal_config(tmp_path / "config.yaml")

    def _leaky_probe(
        base_url: str,
        model: str,
        api_key: str | None = None,
        *,
        timeout_seconds: float = 8.0,
    ) -> LlmProbeResult:
        _ = (base_url, model, timeout_seconds)
        return LlmProbeResult(
            ok=False,
            message=f"API key rejected (HTTP 401): bad token {api_key}",
            status_code=401,
            category=LlmErrorCategory.AUTH_FAILED,
        )

    monkeypatch.setattr(doctor_mod, "probe_llm_endpoint", _leaky_probe)
    env = {
        "FARAMIR_LLM_BASE_URL": "https://integrate.api.nvidia.com/v1",
        "FARAMIR_LLM_MODEL": "meta/llama-3.1-8b-instruct",
        "FARAMIR_LLM_API_KEY": secret_key,
    }
    report = run_doctor(config=cfg, offline=False, environ=env)
    assert report.has_failures
    llm_check = _check_by_name(report, "llm_byok")
    assert llm_check.status == "fail"
    assert secret_key not in json.dumps(report.to_dict())

    # Render in plain, Rich, and strict CP1252 streams and verify zero secret exposure.
    plain_buf = io.StringIO()
    render_doctor_report(report, use_rich=False, stream=plain_buf)
    assert secret_key not in plain_buf.getvalue()

    rich_buf = io.StringIO()
    render_doctor_report(report, use_rich=True, stream=rich_buf)
    assert secret_key not in rich_buf.getvalue()

    cp_raw = io.BytesIO()
    cp_stream = io.TextIOWrapper(cp_raw, encoding="cp1252", errors="strict")
    render_doctor_report(report, use_rich=True, stream=cp_stream)
    cp_stream.flush()
    assert secret_key not in cp_raw.getvalue().decode("cp1252")

    # Also test via CLI `--json`.
    monkeypatch.setenv("FARAMIR_LLM_BASE_URL", env["FARAMIR_LLM_BASE_URL"])
    monkeypatch.setenv("FARAMIR_LLM_MODEL", env["FARAMIR_LLM_MODEL"])
    monkeypatch.setenv("FARAMIR_LLM_API_KEY", secret_key)
    runner = CliRunner()
    res = runner.invoke(app, ["doctor", "--config", str(cfg), "--json"])
    assert res.exit_code == 1
    assert secret_key not in res.output
    parsed = json.loads(res.stdout)
    assert parsed["ok"] is False


def test_sqlite_doctor_is_strictly_read_only_across_migration_states(
    tmp_path: Path,
) -> None:
    cfg = _write_minimal_config(tmp_path / "config.yaml")
    db_path = tmp_path / "faramir.db"
    env = {"FARAMIR_MIGRATIONS_DIR": str(_SQLITE_MIGRATIONS)}

    # 1. Missing faramir.db -> warn and ZERO file creation.
    assert not db_path.exists()
    report_missing = run_doctor(config=cfg, offline=True, environ=env)
    db_check_missing = _check_by_name(report_missing, "database")
    assert db_check_missing.status == "warn"
    assert not db_path.exists()

    # 2. Existing faramir.db with only 001 applied -> warn with exact pending count, untouched file.
    expected_sql = sorted(
        p.name for p in resolve_default_migrations_dir(environ=env, dialect="sqlite").iterdir()
        if p.is_file() and p.suffix == ".sql"
    )
    assert len(expected_sql) >= 2

    partial_dir = tmp_path / "partial_migrations"
    partial_dir.mkdir()
    (partial_dir / expected_sql[0]).write_text(
        (_SQLITE_MIGRATIONS / expected_sql[0]).read_text(encoding="utf-8"),
        encoding="utf-8",
    )
    with SqliteDatabase(f"sqlite:///{db_path.as_posix()}") as db:
        run_sqlite_migrations(db, partial_dir)

    before_bytes = db_path.read_bytes()
    before_mtime_ns = db_path.stat().st_mtime_ns
    report_partial = run_doctor(config=cfg, offline=True, environ=env)
    db_check_partial = _check_by_name(report_partial, "database")
    assert db_check_partial.status == "warn"
    assert f"{len(expected_sql) - 1} pending migration" in db_check_partial.summary
    assert db_path.read_bytes() == before_bytes
    assert db_path.stat().st_mtime_ns == before_mtime_ns

    # 3. Fully migrated faramir.db -> pass.
    with SqliteDatabase(f"sqlite:///{db_path.as_posix()}") as db:
        run_sqlite_migrations(db, _SQLITE_MIGRATIONS)
    report_ready = run_doctor(config=cfg, offline=True, environ=env)
    db_check_ready = _check_by_name(report_ready, "database")
    assert db_check_ready.status == "pass"
    fixtures_check = _check_by_name(report_ready, "golden_fixtures")
    assert fixtures_check.status == "pass"
    assert "5/5" in fixtures_check.summary


def test_doctor_fails_on_missing_config_and_missing_selector_spec(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    runner = CliRunner()
    missing_cfg = tmp_path / "does-not-exist.yaml"
    res_missing = runner.invoke(app, ["doctor", "--config", str(missing_cfg), "--offline"])
    assert res_missing.exit_code == 1
    assert "faramir init" in res_missing.output

    # Valid config referencing missing selectors/missing.yaml -> source_specs fails.
    broken_cfg = _write_minimal_config(
        tmp_path / "broken.yaml",
        extra_source_yaml=(
            "  - source_id: broken-html\n"
            "    connector_type: static_html\n"
            "    base_url: https://example.com/list\n"
            "    selector_path: selectors/missing.yaml\n"
        ),
    )
    monkeypatch.chdir(tmp_path)
    res_broken = runner.invoke(app, ["doctor", "--config", str(broken_cfg), "--offline", "--json"])
    assert res_broken.exit_code == 1
    payload = json.loads(res_broken.stdout)
    spec_check = next(c for c in payload["checks"] if c["name"] == "source_specs")
    assert spec_check["status"] == "fail"
    assert "broken-html" in spec_check["summary"]


def test_doctor_llm_probe_offline_models_and_completion_degraded(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cfg = _write_minimal_config(tmp_path / "config.yaml")
    env = {
        "FARAMIR_LLM_BASE_URL": "https://api.example.test/v1",
        "FARAMIR_LLM_MODEL": "demo/model-a",
        "FARAMIR_LLM_API_KEY": "secret-token-xyz",
    }

    # 1. --offline skips network calls completely.
    def _boom(*_args: Any, **_kwargs: Any) -> Any:
        raise AssertionError("Network probe must not be called in --offline mode")

    monkeypatch.setattr(doctor_mod, "probe_llm_endpoint", _boom)
    monkeypatch.setattr(doctor_mod, "probe_llm_completion", _boom)
    offline_report = run_doctor(config=cfg, offline=True, environ=env)
    assert _check_by_name(offline_report, "llm_byok").status == "skip"

    # 2. Default mode: /models 200 model found -> pass; model missing -> fail.
    monkeypatch.setattr(
        doctor_mod,
        "probe_llm_endpoint",
        lambda *_a, **_kw: LlmProbeResult(
            ok=True,
            message="Connected (model found in catalog)",
            model_found=True,
            status_code=200,
        ),
    )
    ok_report = run_doctor(config=cfg, offline=False, environ=env)
    assert _check_by_name(ok_report, "llm_byok").status == "pass"

    monkeypatch.setattr(
        doctor_mod,
        "probe_llm_endpoint",
        lambda *_a, **_kw: LlmProbeResult(
            ok=True,
            message="Connected (warning: model 'demo/model-a' not listed in /models)",
            model_found=False,
            status_code=200,
        ),
    )
    missing_model_report = run_doctor(config=cfg, offline=False, environ=env)
    assert _check_by_name(missing_model_report, "llm_byok").status == "fail"

    # 3. --probe-completion catches HTTP 400 DEGRADED via real probe_llm_completion logic.
    def _degraded_handler(request: httpx.Request) -> httpx.Response:
        assert request.url.path.endswith("/chat/completions")
        body = json.loads(request.content.decode("utf-8"))
        assert body["max_tokens"] == 1
        return httpx.Response(
            400,
            json={"detail": "DEGRADED function cannot be invoked (secret-token-xyz)"},
        )

    transport = httpx.MockTransport(_degraded_handler)
    with httpx.Client(transport=transport) as mock_client:
        comp_res = probe_llm_completion(
            env["FARAMIR_LLM_BASE_URL"],
            env["FARAMIR_LLM_MODEL"],
            env["FARAMIR_LLM_API_KEY"],
            client=mock_client,
        )
    assert comp_res.ok is False
    assert comp_res.status_code == 400
    assert "DEGRADED" in comp_res.message
    assert "secret-token-xyz" not in comp_res.message

    monkeypatch.setattr(
        doctor_mod,
        "probe_llm_endpoint",
        lambda *_a, **_kw: LlmProbeResult(
            ok=True,
            message="Connected (model found in catalog)",
            model_found=True,
            status_code=200,
        ),
    )
    monkeypatch.setattr(doctor_mod, "probe_llm_completion", lambda *_a, **_kw: comp_res)
    degraded_report = run_doctor(
        config=cfg,
        offline=False,
        probe_completion=True,
        environ=env,
    )
    degraded_check = _check_by_name(degraded_report, "llm_byok")
    assert degraded_check.status == "fail"
    assert "DEGRADED" in degraded_check.summary
    assert "secret-token-xyz" not in degraded_check.summary


def test_doctor_cp1252_rendering_and_cli_json_output(tmp_path: Path) -> None:
    report = DoctorReport(
        version="0.6.1",
        python_version="3.11.9",
        config_path=str(tmp_path / "config.yaml"),
        config_source="explicit --config",
        checks=(
            DoctorCheck(
                name="workspace_config",
                status="pass",
                summary="Loaded config ✓ — 日本語 🚀",
            ),
            DoctorCheck(
                name="database",
                status="warn",
                summary="Pending migrations ⚠️",
                remediation="Run 'faramir migrate' → check status",
            ),
        ),
    )

    for use_rich in (False, True):
        raw_buf = io.BytesIO()
        cp_stream = io.TextIOWrapper(raw_buf, encoding="cp1252", errors="strict")
        render_doctor_report(report, use_rich=use_rich, stream=cp_stream)
        cp_stream.flush()
        rendered = raw_buf.getvalue().decode("cp1252")
        rendered.encode("cp1252", errors="strict")
        assert "workspace_config" in rendered
        assert "database" in rendered

    cfg = _write_minimal_config(tmp_path / "config.yaml")
    runner = CliRunner()
    res = runner.invoke(app, ["doctor", "--config", str(cfg), "--offline", "--json"])
    assert res.exit_code == 0, res.output
    data = json.loads(res.stdout)
    assert data["version"] == "0.6.1"
    assert data["ok"] is True
    assert len(data["checks"]) == 7


def test_doctor_missing_selector_path_db_fallback_warn_and_space_path_readonly(
    tmp_path: Path,
) -> None:
    from faramir.connectors.registry import build_default_registry
    from faramir.domain.enums import ConnectorType, SelectorOrigin
    from faramir.domain.selectors import SelectorVersionRecord
    from faramir.infrastructure.config import load_selector_config
    from faramir.infrastructure.db.sqlite import SqliteSelectorRepository

    ws = tmp_path / "my workspace"
    ws.mkdir(parents=True)
    cfg = _write_minimal_config(
        ws / "config.yaml",
        extra_source_yaml=(
            "  - source_id: demo-site\n"
            "    connector_type: static_html\n"
            "    base_url: https://demo.example.com/changelog\n"
            "    selector_path: selectors/demo-site.yaml\n"
        ),
    )
    db_path = ws / "faramir.db"
    registry = build_default_registry()
    spec, spec_yaml = load_selector_config(
        registry.get_default_selector_path(ConnectorType.STATIC_HTML)
    )
    with SqliteDatabase(f"sqlite:///{db_path.as_posix()}") as db:
        run_sqlite_migrations(db, _SQLITE_MIGRATIONS)
        SqliteSelectorRepository(db).seed_from_yaml(
            SelectorVersionRecord.from_spec(
                source_id="demo-site",
                spec=spec,
                spec_yaml=spec_yaml,
                created_by=SelectorOrigin.GIT_SEED,
            )
        )

    before_bytes = db_path.read_bytes()
    before_mtime_ns = db_path.stat().st_mtime_ns
    env = {"FARAMIR_MIGRATIONS_DIR": str(_SQLITE_MIGRATIONS), "FARAMIR_NO_DOTENV": "1"}

    report = run_doctor(config=cfg, offline=True, environ=env)
    assert not report.has_failures
    spec_check = _check_by_name(report, "source_specs")
    assert spec_check.status == "warn"
    assert "demo-site" in spec_check.summary
    assert spec_check.remediation is not None
    assert "active DB selector" in spec_check.remediation
    assert db_path.read_bytes() == before_bytes
    assert db_path.stat().st_mtime_ns == before_mtime_ns

    runner = CliRunner()
    res = runner.invoke(
        app,
        ["doctor", "--config", str(cfg), "--offline", "--json"],
        env=env,
    )
    assert res.exit_code == 0, res.output
    payload = json.loads(res.stdout)
    assert payload["ok"] is True
    cli_spec = next(c for c in payload["checks"] if c["name"] == "source_specs")
    assert cli_spec["status"] == "warn"


def test_doctor_selector_path_guardrails_missing_no_db_dir_corrupt_and_pg_offline(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import psycopg

    from faramir.connectors.registry import build_default_registry
    from faramir.domain.enums import ConnectorType, SelectorOrigin
    from faramir.domain.selectors import SelectorVersionRecord
    from faramir.infrastructure.config import load_app_config, load_selector_config
    from faramir.infrastructure.db.sqlite import SqliteSelectorRepository

    env = {"FARAMIR_MIGRATIONS_DIR": str(_SQLITE_MIGRATIONS), "FARAMIR_NO_DOTENV": "1"}

    # 1. Missing selector_path + no DB file -> fail & creates zero .db files.
    ws_new = tmp_path / "brand_new"
    ws_new.mkdir()
    new_cfg = _write_minimal_config(
        ws_new / "config.yaml",
        extra_source_yaml=(
            "  - source_id: typo-site\n"
            "    connector_type: static_html\n"
            "    base_url: https://typo.example.com/\n"
            "    selector_path: selectors/typo.yaml\n"
        ),
    )
    report_new = run_doctor(config=new_cfg, offline=True, environ=env)
    assert report_new.has_failures
    assert _check_by_name(report_new, "source_specs").status == "fail"
    assert not (ws_new / "faramir.db").exists()

    # 2. Seed DB active selector, then test directory selector_path & corrupt YAML -> both fail.
    ws_guard = tmp_path / "guardrails"
    ws_guard.mkdir()
    sel_dir = ws_guard / "selectors"
    sel_dir.mkdir()
    db_path = ws_guard / "faramir.db"
    registry = build_default_registry()
    spec, spec_yaml = load_selector_config(
        registry.get_default_selector_path(ConnectorType.STATIC_HTML)
    )
    with SqliteDatabase(f"sqlite:///{db_path.as_posix()}") as db:
        run_sqlite_migrations(db, _SQLITE_MIGRATIONS)
        SqliteSelectorRepository(db).seed_from_yaml(
            SelectorVersionRecord.from_spec(
                source_id="demo-site",
                spec=spec,
                spec_yaml=spec_yaml,
                created_by=SelectorOrigin.GIT_SEED,
            )
        )

    dir_cfg = _write_minimal_config(
        ws_guard / "dir_config.yaml",
        extra_source_yaml=(
            "  - source_id: demo-site\n"
            "    connector_type: static_html\n"
            "    base_url: https://demo.example.com/\n"
            "    selector_path: selectors/\n"
        ),
    )
    report_dir = run_doctor(config=dir_cfg, offline=True, environ=env)
    assert _check_by_name(report_dir, "source_specs").status == "fail"

    (sel_dir / "corrupt.yaml").write_text(":::bad_yaml:\n  [", encoding="utf-8")
    corrupt_cfg = _write_minimal_config(
        ws_guard / "corrupt_config.yaml",
        extra_source_yaml=(
            "  - source_id: demo-site\n"
            "    connector_type: static_html\n"
            "    base_url: https://demo.example.com/\n"
            "    selector_path: selectors/corrupt.yaml\n"
        ),
    )
    report_corrupt = run_doctor(config=corrupt_cfg, offline=True, environ=env)
    assert _check_by_name(report_corrupt, "source_specs").status == "fail"

    # 3. PostgreSQL + offline=True -> zero psycopg.connect call attempted.
    pg_cfg_path = _write_minimal_config(
        tmp_path / "pg_config.yaml",
        database_url="postgresql://user:pass@db.example.invalid:5432/faramir",
        extra_source_yaml=(
            "  - source_id: pg-site\n"
            "    connector_type: static_html\n"
            "    base_url: https://pg.example.com/\n"
            "    selector_path: selectors/missing.yaml\n"
        ),
    )

    def _forbid_pg_connect(*_args: Any, **_kwargs: Any) -> Any:
        raise AssertionError("psycopg.connect must not be called when offline=True")

    monkeypatch.setattr(psycopg, "connect", _forbid_pg_connect)
    pg_app_cfg = load_app_config(pg_cfg_path, environ={})
    assert doctor_mod._load_active_db_selector_source_ids(pg_app_cfg, offline=True) == set()
    pg_check = doctor_mod._check_source_specs(
        pg_app_cfg,
        pg_cfg_path,
        registry,
        offline=True,
    )
    assert pg_check.status == "fail"


def test_doctor_alerts_apprise_skip_warn_no_secret_leak_and_pass(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import importlib.util

    real_find_spec = importlib.util.find_spec
    env = {"FARAMIR_MIGRATIONS_DIR": str(_SQLITE_MIGRATIONS), "FARAMIR_NO_DOTENV": "1"}

    # 1. Missing apprise + no alert_apprise_urls -> skip
    monkeypatch.setattr(
        importlib.util,
        "find_spec",
        lambda name, *a, **kw: None if name == "apprise" else real_find_spec(name, *a, **kw),
    )
    cfg_none = _write_minimal_config(tmp_path / "none.yaml")
    rep_skip = run_doctor(config=cfg_none, offline=True, environ=env)
    chk_skip = _check_by_name(rep_skip, "alerts_apprise")
    assert chk_skip.status == "skip"

    # 2. Missing apprise + configured alert_apprise_urls -> warn with ZERO secret leakage
    secret_url = "tgram://DOCTOR_SECRET_TOKEN/98765"
    cfg_urls = tmp_path / "apprise.yaml"
    cfg_urls.write_text(
        "database_url: sqlite:///faramir.db\n"
        "alert_apprise_urls:\n"
        f'  - "{secret_url}"\n'
        "sources:\n"
        "  - source_id: hn-test\n"
        "    connector_type: hacker_news\n"
        "    base_url: https://hn.algolia.com/api/v1/search_by_date\n",
        encoding="utf-8",
    )
    rep_warn = run_doctor(config=cfg_urls, offline=True, environ=env)
    chk_warn = _check_by_name(rep_warn, "alerts_apprise")
    assert chk_warn.status == "warn"
    assert "1 Apprise URL(s) configured" in chk_warn.summary
    assert chk_warn.remediation is not None and "faramir-cli[alerts]" in chk_warn.remediation
    assert secret_url not in json.dumps(rep_warn.to_dict())
    assert "DOCTOR_SECRET_TOKEN" not in json.dumps(rep_warn.to_dict())

    # 3. Apprise installed -> pass (still zero secret leakage)
    monkeypatch.setattr(
        importlib.util,
        "find_spec",
        lambda name, *a, **kw: object() if name == "apprise" else real_find_spec(name, *a, **kw),
    )
    rep_pass = run_doctor(config=cfg_urls, offline=True, environ=env)
    chk_pass = _check_by_name(rep_pass, "alerts_apprise")
    assert chk_pass.status == "pass"
    assert "DOCTOR_SECRET_TOKEN" not in json.dumps(rep_pass.to_dict())


def test_doctor_dotenv_respects_kill_switch_and_handles_os_error_safely(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    import logging

    secret_val = "sk-doctor-secret-never-logged"
    cfg = _write_minimal_config(tmp_path / "config.yaml")
    env_file = tmp_path / ".env"
    env_file.write_text(f"FARAMIR_DOCTOR_DOTENV_TEST={secret_val}\n", encoding="utf-8")

    # 1. FARAMIR_NO_DOTENV=1 skips reading .env even when explicit environ is provided
    merged_skip, loaded_skip = doctor_mod._load_effective_environ(
        cfg,
        {"FARAMIR_NO_DOTENV": "1"},
    )
    assert loaded_skip is False
    assert "FARAMIR_DOCTOR_DOTENV_TEST" not in merged_skip

    # 2. PermissionError during dotenv_values logs WARNING without secret and returns cleanly
    def _deny_dotenv_values(*_args: object, **_kwargs: object) -> dict[str, str | None]:
        raise PermissionError(f"cannot read {secret_val}")

    monkeypatch.setattr(doctor_mod, "dotenv_values", _deny_dotenv_values)
    with caplog.at_level(logging.WARNING, logger="faramir.interfaces.doctor"):
        merged_err, loaded_err = doctor_mod._load_effective_environ(cfg, {})
    assert loaded_err is False
    assert "FARAMIR_DOCTOR_DOTENV_TEST" not in merged_err
    assert len(caplog.records) == 1
    warn_msg = caplog.records[0].getMessage()
    assert str(env_file.resolve()) in warn_msg
    assert "PermissionError" in warn_msg
    assert secret_val not in warn_msg

    # run_doctor itself completes cleanly without crashing when .env raises PermissionError
    caplog.clear()
    with caplog.at_level(logging.WARNING, logger="faramir.interfaces.doctor"):
        report = run_doctor(config=cfg, offline=True, environ={})
    assert not report.has_failures
    assert _check_by_name(report, "workspace_config").status == "pass"
    assert secret_val not in json.dumps(report.to_dict())


