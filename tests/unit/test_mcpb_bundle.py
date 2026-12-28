from __future__ import annotations

import ast
import importlib.util
import os
import tomllib
import zipfile
from pathlib import Path
from types import ModuleType
from typing import Any

import pytest

import faramir
from faramir.interfaces import cli as cli_mod

_REPO_ROOT = Path(__file__).resolve().parents[2]


def _load_module(module_name: str, file_path: Path) -> ModuleType:
    spec = importlib.util.spec_from_file_location(module_name, file_path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _load_builder() -> ModuleType:
    return _load_module("faramir_build_mcpb_test", _REPO_ROOT / "scripts" / "build_mcpb.py")


def _load_entrypoint() -> ModuleType:
    return _load_module("faramir_mcpb_entrypoint_test", _REPO_ROOT / "mcpb" / "server" / "main.py")


def _clone_zip_with_modifications(
    src_zip: Path,
    dest_zip: Path,
    *,
    extra_files: dict[str, bytes] | None = None,
    replace_files: dict[str, bytes] | None = None,
) -> Path:
    replacements = replace_files or {}
    additions = extra_files or {}
    with (
        zipfile.ZipFile(src_zip, mode="r") as zin,
        zipfile.ZipFile(dest_zip, mode="w", compression=zipfile.ZIP_DEFLATED) as zout,
    ):
        for info in zin.infolist():
            payload = replacements.get(info.filename, zin.read(info.filename))
            zout.writestr(info, payload)
        for arcname, payload in additions.items():
            zout.writestr(arcname, payload)
    return dest_zip


def test_build_and_validate_mcpb_bundle_end_to_end(tmp_path: Path) -> None:
    builder = _load_builder()
    out_a = tmp_path / "build_a"
    out_b = tmp_path / "build_b"

    bundle_path = Path(builder.build_mcpb(out_a))
    second_bundle_path = Path(builder.build_mcpb(out_b))

    assert bundle_path.name == f"faramir-mcp-{faramir.__version__}.mcpb"
    assert bundle_path.is_file()
    # Deterministic ZIP timestamps, permissions, and entry ordering
    assert bundle_path.read_bytes() == second_bundle_path.read_bytes()

    manifest: dict[str, Any] = builder.validate_mcpb(bundle_path)
    assert manifest["manifest_version"] == "0.4"
    assert manifest["name"] == "faramir"
    assert manifest["display_name"] == "Faramir"
    assert manifest["version"] == faramir.__version__
    assert manifest["license"] == "MIT"
    assert manifest["icon"] == "icon.png"
    assert manifest["tools_generated"] is True

    server = manifest["server"]
    assert server["type"] == "uv"
    assert server["entry_point"] == "server/main.py"
    assert server["mcp_config"] == {
        "command": "uv",
        "args": [
            "run",
            "--quiet",
            "--directory",
            "${__dirname}",
            "python",
            "${__dirname}/server/main.py",
        ],
        "env": {
            "FARAMIR_HOME": "${user_config.workspace_dir}",
            "FARAMIR_MCP_ALLOW_WRITES": "${user_config.allow_writes}",
            "FARAMIR_MCP_AUTO_INIT": "${user_config.allow_writes}",
        },
    }

    user_config = manifest["user_config"]
    assert user_config["workspace_dir"]["type"] == "directory"
    assert user_config["workspace_dir"]["default"] == "${HOME}/.faramir"
    assert user_config["workspace_dir"]["required"] is False
    assert user_config["allow_writes"]["type"] == "boolean"
    assert user_config["allow_writes"]["default"] is True
    assert user_config["allow_writes"]["required"] is False

    tool_names = [entry["name"] for entry in manifest["tools"]]
    assert tool_names == [
        "search_mentions",
        "get_mention",
        "get_source_health",
        "list_quarantined_batches",
        "list_changes",
        "propose_source",
        "save_source",
        "run_source",
        "compile_export",
    ]

    with zipfile.ZipFile(bundle_path, mode="r") as zf:
        names = set(zf.namelist())
        assert "manifest.json" in names
        assert "pyproject.toml" in names
        assert "server/main.py" in names
        assert "icon.png" in names
        assert "LICENSE" in names

        for migration in (
            "src/faramir/migrations/sqlite/001_initial_schema.sql",
            "src/faramir/migrations/sqlite/002_extraction_schemas.sql",
            "src/faramir/migrations/sqlite/003_change_events.sql",
            "src/faramir/migrations/sqlite/004_healing_structural_and_quarantine_context.sql",
            "src/faramir/migrations/sqlite/005_scale_indexes.sql",
        ):
            assert migration in names

        for connector in ("discourse", "hacker_news", "json_api", "rss_atom", "static_html"):
            assert f"src/faramir/connectors/{connector}/selectors.yaml" in names
            assert f"src/faramir/connectors/{connector}/contract.yaml" in names

        for arcname in names:
            assert "\\" not in arcname
            parts = arcname.split("/")
            assert ".venv" not in parts
            assert "__pycache__" not in parts
            assert not arcname.startswith(("server/lib/", "server/venv/", "tests/"))
            assert parts[-1] != ".env"
            assert not parts[-1].startswith(".env.")
            assert not parts[-1].endswith((".db", ".db-wal", ".db-shm"))

        staged = tomllib.loads(zf.read("pyproject.toml").decode("utf-8"))
        deps = [str(dep) for dep in staged["project"]["dependencies"]]
        dep_prefixes = [dep.split(">")[0].split("<")[0].split("=")[0].strip() for dep in deps]
        assert "mcp" in dep_prefixes
        assert "openpyxl" in dep_prefixes
        assert "playwright" not in dep_prefixes
        assert staged["build-system"]["build-backend"] == "hatchling.build"
        assert staged["tool"]["hatch"]["build"]["targets"]["wheel"]["packages"] == ["src/faramir"]


def test_validate_mcpb_rejects_forbidden_and_tampered_archives(tmp_path: Path) -> None:
    builder = _load_builder()
    clean_bundle = Path(builder.build_mcpb(tmp_path / "clean"))

    # 1) Vendored server/lib/ must fail loudly
    vendored_zip = _clone_zip_with_modifications(
        clean_bundle,
        tmp_path / "with_server_lib.mcpb",
        extra_files={"server/lib/vendored.py": b"# forbidden\n"},
    )
    with pytest.raises(ValueError, match="server/lib"):
        builder.validate_mcpb(vendored_zip)

    # 2) Leaked .env secret file must fail loudly
    env_zip = _clone_zip_with_modifications(
        clean_bundle,
        tmp_path / "with_env.mcpb",
        extra_files={".env": b"FARAMIR_LLM_API_KEY=secret\n"},
    )
    with pytest.raises(ValueError, match=r"\.env"):
        builder.validate_mcpb(env_zip)

    # 3) Playwright in staged pyproject.toml must fail loudly
    with zipfile.ZipFile(clean_bundle, mode="r") as zf:
        orig_pyproject = zf.read("pyproject.toml").decode("utf-8")
    tampered_pyproject = orig_pyproject.replace(
        "dependencies = [\n",
        'dependencies = [\n    "playwright>=1.49,<2.0",\n',
        1,
    )
    playwright_zip = _clone_zip_with_modifications(
        clean_bundle,
        tmp_path / "with_playwright.mcpb",
        replace_files={"pyproject.toml": tampered_pyproject.encode("utf-8")},
    )
    with pytest.raises(ValueError, match="playwright"):
        builder.validate_mcpb(playwright_zip)


def test_mcpb_entrypoint_sanitizes_faramir_home_and_invokes_mcp_subcommand(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    entrypoint_path = _REPO_ROOT / "mcpb" / "server" / "main.py"
    source = entrypoint_path.read_text(encoding="utf-8")
    tree = ast.parse(source)

    # Must not eagerly import mcp or write to stdout via print()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                assert alias.name != "mcp" and not alias.name.startswith("mcp.")
        elif isinstance(node, ast.ImportFrom):
            module = node.module or ""
            assert module != "mcp" and not module.startswith("mcp.")
        elif isinstance(node, ast.Call) and isinstance(node.func, ast.Name):
            assert node.func.id != "print"

    entrypoint = _load_entrypoint()

    env_empty = {"FARAMIR_HOME": ""}
    entrypoint.sanitize_environment(env_empty)
    assert "FARAMIR_HOME" not in env_empty

    env_spaces = {"FARAMIR_HOME": "   \t "}
    entrypoint.sanitize_environment(env_spaces)
    assert "FARAMIR_HOME" not in env_spaces

    env_placeholder = {"FARAMIR_HOME": "${user_config.workspace_dir}"}
    entrypoint.sanitize_environment(env_placeholder)
    assert "FARAMIR_HOME" not in env_placeholder

    env_real = {"FARAMIR_HOME": "/custom/faramir-workspace"}
    entrypoint.sanitize_environment(env_real)
    assert env_real["FARAMIR_HOME"] == "/custom/faramir-workspace"

    recorded_calls: list[tuple[list[str] | None, bool]] = []

    def _fake_app(*, args: list[str] | None = None, standalone_mode: bool = True) -> None:
        recorded_calls.append((args, standalone_mode))

    monkeypatch.setenv("FARAMIR_HOME", "${user_config.workspace_dir}")
    monkeypatch.setattr(cli_mod, "app", _fake_app)

    entrypoint.main()
    assert "FARAMIR_HOME" not in os.environ
    assert recorded_calls == [(["mcp"], True)]
