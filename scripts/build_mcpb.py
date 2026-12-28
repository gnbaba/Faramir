from __future__ import annotations

import argparse
import json
import re
import sys
import tomllib
import zipfile
from pathlib import Path
from typing import Any

_DEFAULT_REPO_ROOT = Path(__file__).resolve().parents[1]
_FIXED_ZIP_TIMESTAMP = (2026, 1, 1, 0, 0, 0)
_MAX_BUNDLE_BYTES = 2 * 1024 * 1024
_PNG_SIGNATURE = b"\x89PNG\r\n\x1a\n"
_DEP_NAME_RE = re.compile(r"^\s*([A-Za-z0-9][A-Za-z0-9._-]*)")

_CONNECTOR_NAMES: tuple[str, ...] = (
    "discourse",
    "hacker_news",
    "json_api",
    "rss_atom",
    "static_html",
)

_REQUIRED_SQLITE_MIGRATIONS: tuple[str, ...] = (
    "src/faramir/migrations/sqlite/001_initial_schema.sql",
    "src/faramir/migrations/sqlite/002_extraction_schemas.sql",
    "src/faramir/migrations/sqlite/003_change_events.sql",
    "src/faramir/migrations/sqlite/004_healing_structural_and_quarantine_context.sql",
    "src/faramir/migrations/sqlite/005_scale_indexes.sql",
)

_MANIFEST_TOOLS: tuple[dict[str, str], ...] = (
    {
        "name": "search_mentions",
        "description": (
            "Search persisted mentions with bounded pagination and truncated body excerpts."
        ),
    },
    {
        "name": "get_mention",
        "description": "Fetch one full persisted mention by natural key (source_id, external_id).",
    },
    {
        "name": "get_source_health",
        "description": (
            "Inspect operational health, active selectors, and 7-day baselines for sources."
        ),
    },
    {
        "name": "list_quarantined_batches",
        "description": "List compact quarantined batch metadata and contract violations.",
    },
    {
        "name": "list_changes",
        "description": (
            "List detected field-level and lifecycle changes with bounded pagination."
        ),
    },
    {
        "name": "propose_source",
        "description": (
            "Probe a public URL (zero LLM, no browser) and return a single-use proposal token."
        ),
    },
    {
        "name": "save_source",
        "description": (
            "Persist a previously approved source proposal using its single-use token."
        ),
    },
    {
        "name": "run_source",
        "description": "Run one configured source synchronously with bounded timeout.",
    },
    {
        "name": "compile_export",
        "description": (
            "Compile mentions to a file strictly inside the workspace exports/ directory."
        ),
    },
)

_EXPECTED_TOOL_NAMES: frozenset[str] = frozenset(tool["name"] for tool in _MANIFEST_TOOLS)


def _normalize_dep_name(requirement: str) -> str:
    match = _DEP_NAME_RE.match(requirement)
    if match is None:
        return ""
    return re.sub(r"[-_.]+", "-", match.group(1)).lower()


def _load_root_pyproject(repo_root: Path) -> dict[str, Any]:
    pyproject_path = repo_root / "pyproject.toml"
    with pyproject_path.open("rb") as handle:
        data = tomllib.load(handle)
    if not isinstance(data, dict):
        raise ValueError(f"Invalid pyproject.toml structure in {pyproject_path}")
    return data


def _merge_bundle_dependencies(root_pyproject: dict[str, Any]) -> list[str]:
    project = root_pyproject["project"]
    base_deps = list(project.get("dependencies", []))
    optional_deps = project.get("optional-dependencies", {})
    mcp_deps = list(optional_deps.get("mcp", []))

    extra_openpyxl_deps: list[str] = []
    for extra_reqs in optional_deps.values():
        for req in extra_reqs:
            if _normalize_dep_name(str(req)) == "openpyxl":
                extra_openpyxl_deps.append(str(req))

    merged: list[str] = []
    seen: set[str] = set()
    for req in [*base_deps, *mcp_deps, *extra_openpyxl_deps]:
        req_str = str(req).strip()
        dep_name = _normalize_dep_name(req_str)
        if not dep_name or dep_name == "playwright" or dep_name in seen:
            continue
        seen.add(dep_name)
        merged.append(req_str)

    if "mcp" not in seen:
        raise ValueError("Root pyproject.toml is missing required 'mcp' dependency.")
    if "openpyxl" not in seen:
        raise ValueError("Root pyproject.toml is missing required 'openpyxl' dependency.")
    return merged


def _render_staged_pyproject(root_pyproject: dict[str, Any]) -> str:
    project = root_pyproject["project"]
    name = str(project["name"])
    version = str(project["version"])
    description = str(project["description"])
    requires_python = str(project.get("requires-python", ">=3.11"))
    dependencies = _merge_bundle_dependencies(root_pyproject)

    dep_lines = "\n".join(f"    {json.dumps(dep)}," for dep in dependencies)
    return (
        "[build-system]\n"
        'requires = ["hatchling"]\n'
        'build-backend = "hatchling.build"\n'
        "\n"
        "[project]\n"
        f"name = {json.dumps(name)}\n"
        f"version = {json.dumps(version)}\n"
        f"description = {json.dumps(description)}\n"
        f"requires-python = {json.dumps(requires_python)}\n"
        "dependencies = [\n"
        f"{dep_lines}\n"
        "]\n"
        "\n"
        "[tool.hatch.build.targets.wheel]\n"
        'packages = ["src/faramir"]\n'
        "\n"
        "[tool.hatch.build.targets.wheel.force-include]\n"
        '"src/faramir/migrations" = "faramir/migrations"\n'
    )


def _build_manifest(root_pyproject: dict[str, Any]) -> dict[str, Any]:
    project = root_pyproject["project"]
    urls = project.get("urls", {})
    version = str(project["version"])
    description = str(project["description"])
    raw_license = project.get("license", "MIT")
    license_id = (
        str(raw_license.get("text", "MIT"))
        if isinstance(raw_license, dict)
        else str(raw_license)
    )
    homepage = str(urls.get("Homepage", "https://github.com/gnbaba/Faramir"))
    repo_base = str(urls.get("Repository", homepage)).rstrip("/")
    repo_git_url = repo_base if repo_base.endswith(".git") else f"{repo_base}.git"

    return {
        "manifest_version": "0.4",
        "name": "faramir",
        "display_name": "Faramir",
        "version": version,
        "description": description,
        "author": {
            "name": "Gian Baba",
            "url": "https://github.com/gnbaba",
        },
        "repository": {
            "type": "git",
            "url": repo_git_url,
        },
        "homepage": homepage,
        "documentation": f"{homepage.rstrip('/')}#readme",
        "license": license_id,
        "icon": "icon.png",
        "compatibility": {
            "platforms": ["darwin", "win32", "linux"],
            "runtimes": {
                "python": ">=3.11",
            },
        },
        "server": {
            "type": "uv",
            "entry_point": "server/main.py",
            "mcp_config": {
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
            },
        },
        "user_config": {
            "workspace_dir": {
                "type": "directory",
                "title": "Workspace Directory",
                "description": (
                    "Folder where Faramir stores config.yaml, faramir.db, selectors, and exports."
                ),
                "default": "${HOME}/.faramir",
                "required": False,
            },
            "allow_writes": {
                "type": "boolean",
                "title": "Enable Guarded Write Tools",
                "description": (
                    "Allows proposing and saving sources, running scrapes, and exporting files "
                    "with approval prompts. Turn off for strict read-only mode."
                ),
                "default": True,
                "required": False,
            },
        },
        "tools": [dict(tool) for tool in _MANIFEST_TOOLS],
        "tools_generated": True,
    }


def _is_skipped_source_file(rel_path: Path) -> bool:
    parts = rel_path.parts
    if any(
        part in {"__pycache__", ".venv", "venv", ".pytest_cache", ".mypy_cache", ".ruff_cache"}
        or part.endswith(".egg-info")
        for part in parts
    ):
        return True
    name = rel_path.name
    if name in {".DS_Store", ".env"} or name.startswith(".env."):
        return True
    return name.endswith((".pyc", ".pyo", ".pyd", ".db", ".db-wal", ".db-shm"))


def _collect_archive_entries(
    repo_root: Path,
    root_pyproject: dict[str, Any],
) -> list[tuple[str, bytes]]:
    entries: dict[str, bytes] = {}

    manifest_bytes = (
        json.dumps(_build_manifest(root_pyproject), indent=2, ensure_ascii=False) + "\n"
    ).encode("utf-8")
    entries["manifest.json"] = manifest_bytes
    entries["pyproject.toml"] = _render_staged_pyproject(root_pyproject).encode("utf-8")

    entrypoint_path = repo_root / "mcpb" / "server" / "main.py"
    if not entrypoint_path.is_file():
        raise FileNotFoundError(f"Missing MCPB entrypoint: {entrypoint_path}")
    entries["server/main.py"] = entrypoint_path.read_bytes()

    icon_path = repo_root / "docs" / "assets" / "avatar.png"
    if not icon_path.is_file():
        raise FileNotFoundError(f"Missing bundle icon: {icon_path}")
    entries["icon.png"] = icon_path.read_bytes()

    license_path = repo_root / "LICENSE"
    if not license_path.is_file():
        raise FileNotFoundError(f"Missing LICENSE file: {license_path}")
    entries["LICENSE"] = license_path.read_bytes()

    src_pkg_dir = repo_root / "src" / "faramir"
    if not src_pkg_dir.is_dir():
        raise FileNotFoundError(f"Missing source package directory: {src_pkg_dir}")
    for file_path in sorted(src_pkg_dir.rglob("*")):
        if not file_path.is_file():
            continue
        rel = file_path.relative_to(repo_root)
        if _is_skipped_source_file(rel):
            continue
        entries[rel.as_posix()] = file_path.read_bytes()

    migrations_dir = repo_root / "migrations"
    if not migrations_dir.is_dir():
        raise FileNotFoundError(f"Missing migrations directory: {migrations_dir}")
    for sql_path in sorted(migrations_dir.rglob("*.sql")):
        if not sql_path.is_file():
            continue
        rel_sql = sql_path.relative_to(migrations_dir)
        arcname = (Path("src/faramir/migrations") / rel_sql).as_posix()
        entries[arcname] = sql_path.read_bytes()

    return sorted(entries.items(), key=lambda item: item[0])


def build_mcpb(outdir: Path, *, repo_root: Path = _DEFAULT_REPO_ROOT) -> Path:
    """Build a deterministic Spec v0.4 .mcpb bundle and return the created archive path."""
    root_pyproject = _load_root_pyproject(repo_root)
    version = str(root_pyproject["project"]["version"])
    outdir.mkdir(parents=True, exist_ok=True)
    bundle_path = outdir / f"faramir-mcp-{version}.mcpb"

    entries = _collect_archive_entries(repo_root, root_pyproject)
    with zipfile.ZipFile(bundle_path, mode="w", compression=zipfile.ZIP_DEFLATED) as zf:
        for arcname, payload in entries:
            info = zipfile.ZipInfo(filename=arcname, date_time=_FIXED_ZIP_TIMESTAMP)
            info.compress_type = zipfile.ZIP_DEFLATED
            info.create_system = 3  # Unix permissions
            info.external_attr = 0o100644 << 16
            zf.writestr(info, payload)

    return bundle_path


def _check_forbidden_arcname(arcname: str) -> str | None:
    if "\\" in arcname or arcname.startswith("/"):
        return f"Non-POSIX archive path: {arcname}"
    parts = [part for part in arcname.split("/") if part]
    if any(part == ".." for part in parts):
        return f"Path traversal entry: {arcname}"
    if any(part in {".venv", "__pycache__"} for part in parts):
        return f"Forbidden virtual environment or bytecode path: {arcname}"
    if len(parts) >= 2 and parts[0] == "server" and parts[1] in {"lib", "venv"}:
        return f"Forbidden vendored runtime path: {arcname}"
    if parts and parts[0] == "tests":
        return f"Forbidden tests path in bundle: {arcname}"
    filename = parts[-1] if parts else ""
    if filename == ".env" or filename.startswith(".env."):
        return f"Forbidden secret env file in bundle: {arcname}"
    if filename.endswith((".db", ".db-wal", ".db-shm", ".pyc", ".pyo")):
        return f"Forbidden database or bytecode artifact in bundle: {arcname}"
    return None


def validate_mcpb(bundle_path: Path) -> dict[str, Any]:
    """Validate a built .mcpb archive against Spec v0.4 layout, metadata, and safety rules."""
    if not bundle_path.is_file():
        raise ValueError(f"Bundle file does not exist: {bundle_path}")

    size_bytes = bundle_path.stat().st_size
    if size_bytes >= _MAX_BUNDLE_BYTES:
        raise ValueError(
            f"Bundle exceeds 2 MB compact size limit: {size_bytes} bytes ({bundle_path})"
        )

    if not zipfile.is_zipfile(bundle_path):
        raise ValueError(f"Bundle is not a valid ZIP archive: {bundle_path}")

    with zipfile.ZipFile(bundle_path, mode="r") as zf:
        bad_member = zf.testzip()
        if bad_member is not None:
            raise ValueError(f"Corrupted ZIP member: {bad_member}")

        names = zf.namelist()
        name_set = set(names)
        for arcname in names:
            reason = _check_forbidden_arcname(arcname)
            if reason is not None:
                raise ValueError(reason)

        for required_root in ("manifest.json", "pyproject.toml", "LICENSE"):
            if required_root not in name_set:
                raise ValueError(f"Missing required root file in bundle: {required_root}")

        manifest = json.loads(zf.read("manifest.json").decode("utf-8"))
        if not isinstance(manifest, dict):
            raise ValueError("manifest.json must decode to a JSON object.")

        if manifest.get("manifest_version") != "0.4":
            raise ValueError(
                f"Expected manifest_version '0.4', got {manifest.get('manifest_version')!r}"
            )

        required_manifest_fields = (
            "manifest_version",
            "name",
            "display_name",
            "version",
            "description",
            "author",
            "repository",
            "homepage",
            "documentation",
            "license",
            "icon",
            "compatibility",
            "server",
            "user_config",
            "tools",
            "tools_generated",
        )
        for field in required_manifest_fields:
            if field not in manifest:
                raise ValueError(f"manifest.json missing required field: {field}")

        server = manifest["server"]
        if not isinstance(server, dict) or server.get("type") != "uv":
            raise ValueError("manifest.json server.type must be 'uv'.")

        entry_point = server.get("entry_point")
        if not isinstance(entry_point, str) or entry_point not in name_set:
            raise ValueError(
                f"manifest.json server.entry_point missing from archive: {entry_point}"
            )

        mcp_config = server.get("mcp_config")
        if not isinstance(mcp_config, dict) or mcp_config.get("command") != "uv":
            raise ValueError("manifest.json server.mcp_config must specify command 'uv'.")
        if not isinstance(mcp_config.get("args"), list) or not mcp_config["args"]:
            raise ValueError("manifest.json server.mcp_config.args must be a non-empty list.")
        if not isinstance(mcp_config.get("env"), dict):
            raise ValueError("manifest.json server.mcp_config.env must be an object.")

        icon_name = manifest["icon"]
        if not isinstance(icon_name, str) or icon_name not in name_set:
            raise ValueError(f"manifest.json icon missing from archive: {icon_name}")
        if not zf.read(icon_name).startswith(_PNG_SIGNATURE):
            raise ValueError(f"Bundle icon is not a valid PNG file: {icon_name}")

        tools = manifest["tools"]
        if not isinstance(tools, list):
            raise ValueError("manifest.json tools must be a list.")
        tool_names = {
            str(entry["name"])
            for entry in tools
            if isinstance(entry, dict) and isinstance(entry.get("name"), str)
        }
        if tool_names != _EXPECTED_TOOL_NAMES:
            raise ValueError(
                f"manifest.json tools mismatch: expected {sorted(_EXPECTED_TOOL_NAMES)}, "
                f"got {sorted(tool_names)}"
            )
        if manifest.get("tools_generated") is not True:
            raise ValueError("manifest.json tools_generated must be true.")

        staged_pyproject = tomllib.loads(zf.read("pyproject.toml").decode("utf-8"))
        project = staged_pyproject.get("project")
        if not isinstance(project, dict):
            raise ValueError("Staged pyproject.toml missing [project] table.")
        deps = project.get("dependencies")
        if not isinstance(deps, list):
            raise ValueError("Staged pyproject.toml missing [project].dependencies list.")
        dep_names = {_normalize_dep_name(str(dep)) for dep in deps}
        if "mcp" not in dep_names:
            raise ValueError("Staged pyproject.toml missing required 'mcp' dependency.")
        if "openpyxl" not in dep_names:
            raise ValueError("Staged pyproject.toml missing required 'openpyxl' dependency.")
        if "playwright" in dep_names:
            raise ValueError("Staged pyproject.toml must not include 'playwright'.")

        for migration_path in _REQUIRED_SQLITE_MIGRATIONS:
            if migration_path not in name_set:
                raise ValueError(f"Missing bundled SQLite migration: {migration_path}")

        for connector in _CONNECTOR_NAMES:
            selectors_arc = f"src/faramir/connectors/{connector}/selectors.yaml"
            contract_arc = f"src/faramir/connectors/{connector}/contract.yaml"
            if selectors_arc not in name_set:
                raise ValueError(f"Missing bundled connector selectors YAML: {selectors_arc}")
            if contract_arc not in name_set:
                raise ValueError(f"Missing bundled connector contract YAML: {contract_arc}")

    return manifest


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Build and validate the Faramir Spec v0.4 .mcpb bundle."
    )
    parser.add_argument(
        "--outdir",
        type=Path,
        default=Path("dist"),
        help="Output directory for faramir-mcp-<version>.mcpb (default: dist).",
    )
    parser.add_argument(
        "--validate",
        action="store_true",
        help="Validate the generated bundle immediately after building.",
    )
    parser.add_argument(
        "--validate-only",
        type=Path,
        default=None,
        help="Validate an existing .mcpb file without rebuilding.",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = _parse_args(argv)
    if args.validate_only is not None:
        validate_mcpb(args.validate_only)
        print(f"Validated {args.validate_only}")
        return 0

    bundle_path = build_mcpb(args.outdir)
    if args.validate:
        validate_mcpb(bundle_path)
    size_kb = bundle_path.stat().st_size / 1024.0
    print(f"Built {bundle_path} ({size_kb:.1f} KB)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
