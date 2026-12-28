from __future__ import annotations

import importlib.metadata
import json
import os
import re
import shlex
import shutil
import subprocess
import sys
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal
from urllib.parse import unquote, urlsplit, urlunsplit

import httpx

from faramir import __version__

PACKAGE_NAME = "faramir-cli"
DEFAULT_GITHUB_REPO = "https://github.com/gnbaba/Faramir"
PYPI_JSON_URL = f"https://pypi.org/pypi/{PACKAGE_NAME}/json"

WORKSPACE_PURGE_FILES: tuple[str, ...] = (
    "config.yaml",
    "faramir.db",
    "faramir.db-wal",
    "faramir.db-shm",
)
WORKSPACE_PURGE_DIRS: tuple[str, ...] = (
    "selectors",
    "memory",
    "recipes",
    "exports",
)

InstallMethod = Literal["uv_tool", "pipx", "editable_dev", "pip", "unknown"]
InstallOriginKind = Literal["pypi", "git", "local_path"]

_GIT_REF_RE = re.compile(r"^[A-Za-z0-9._/\-]{1,100}$")
_GITHUB_PATH_RE = re.compile(r"^/([A-Za-z0-9_.\-]+)/([A-Za-z0-9_.\-]+?)(?:\.git)?/?$")
_VERSION_TOKEN_RE = re.compile(r"(\d+|[A-Za-z]+)")
_SHELL_SAFE_WIN_RE = re.compile(r"^[A-Za-z0-9_.:/\\@+=,\-]+$")


@dataclass(frozen=True, slots=True)
class InstallInfo:
    """Detected installation method, distribution origin, and runtime environment."""

    method: InstallMethod
    origin_kind: InstallOriginKind
    origin_url: str | None
    requested_revision: str | None
    editable: bool
    executable: Path
    env_root: Path | None
    current_version: str
    uv_bin: str | None
    pipx_bin: str | None
    package_name: str = PACKAGE_NAME


@dataclass(frozen=True, slots=True)
class UpdateCheckResult:
    """Result of a strictly read-only latest-version check against PyPI or GitHub."""

    current_version: str
    latest_version: str | None
    update_available: bool | None
    status: Literal["up_to_date", "update_available", "error"]
    source_label: str
    upgrade_command: str | None
    error: str | None = None


@dataclass(frozen=True, slots=True)
class CommandExecutionPlan:
    """Validated subprocess execution plan for `faramir update` or `faramir uninstall`."""

    action: Literal["update", "uninstall"]
    install_info: InstallInfo
    argv: tuple[str, ...]
    command_str: str
    refused_reason: str | None = None
    guidance: tuple[str, ...] = ()
    windows_self_locked: bool = False


@dataclass(frozen=True, slots=True)
class WorkspacePurgePlan:
    """Explicit allowlisted Faramir workspace paths targeted by `--purge-workspace`."""

    workspace_dir: Path
    existing_files: tuple[Path, ...]
    existing_dirs: tuple[Path, ...]

    @property
    def has_targets(self) -> bool:
        return bool(self.existing_files or self.existing_dirs)

    @property
    def all_targets(self) -> tuple[Path, ...]:
        return (*self.existing_files, *self.existing_dirs)


@dataclass(frozen=True, slots=True)
class WorkspacePurgeResult:
    """Outcome of purging explicit allowlisted Faramir workspace files and directories."""

    workspace_dir: Path
    removed_paths: tuple[Path, ...]
    errors: tuple[str, ...]


def validate_git_ref(ref: str) -> str:
    """Validate an optional Git tag/branch ref strictly against safe characters."""
    if not ref or any(ch.isspace() or ord(ch) < 32 or ord(ch) == 127 for ch in ref):
        raise ValueError(
            f"Invalid --ref {ref!r}: must not contain whitespace or control characters."
        )
    if ref.startswith("-") or ".." in ref or not _GIT_REF_RE.fullmatch(ref):
        raise ValueError(
            f"Invalid --ref {ref!r}: expected 1-100 safe ref characters [A-Za-z0-9._/-] "
            "without leading '-' or '..'."
        )
    return ref


def sanitize_repo_url(raw_url: str) -> str:
    """Strip embedded credentials from HTTP(S)/git+HTTP(S) URLs and reject unsafe strings."""
    cleaned = raw_url.strip()
    if not cleaned or any(ch.isspace() or ord(ch) < 32 or ord(ch) == 127 for ch in cleaned):
        raise ValueError("Repository URL must not be blank or contain whitespace/control chars.")
    if cleaned.startswith("-"):
        raise ValueError("Repository URL must not start with '-'.")

    has_git_prefix = cleaned.lower().startswith("git+")
    inner = cleaned[4:] if has_git_prefix else cleaned
    parsed = urlsplit(inner)
    if parsed.scheme.lower() not in {"http", "https"} or not parsed.hostname:
        raise ValueError(f"Unsupported repository URL scheme: {parsed.scheme or 'unknown'}")

    host = parsed.hostname
    host_part = f"[{host}]" if ":" in host else host
    port_part = f":{parsed.port}" if parsed.port is not None else ""
    safe_netloc = f"{host_part}{port_part}"
    sanitized = urlunsplit((parsed.scheme.lower(), safe_netloc, parsed.path, "", ""))
    return f"git+{sanitized}" if has_git_prefix else sanitized


def _file_url_to_local_path(raw_url: str) -> str | None:
    parsed = urlsplit(raw_url)
    if parsed.scheme.lower() != "file":
        return None
    raw_path = unquote(parsed.path)
    if (
        len(raw_path) >= 3
        and raw_path[0] == "/"
        and raw_path[1].isalpha()
        and raw_path[2] == ":"
    ):
        raw_path = raw_path[1:]
    if parsed.netloc and parsed.netloc.lower() != "localhost":
        return f"//{parsed.netloc}{raw_path}"
    return raw_path or None


def parse_direct_url_json(
    raw_json: str,
) -> tuple[InstallOriginKind, str | None, str | None, bool]:
    """Parse PEP 610 direct_url.json into (origin_kind, origin_url, revision, editable)."""
    try:
        data = json.loads(raw_json)
    except json.JSONDecodeError:
        return "pypi", None, None, False
    if not isinstance(data, dict):
        return "pypi", None, None, False

    raw_url = str(data.get("url") or "").strip()
    dir_info = data.get("dir_info")
    if isinstance(dir_info, dict):
        editable = bool(dir_info.get("editable", False))
        local_path = _file_url_to_local_path(raw_url) if raw_url else None
        return "local_path", local_path or raw_url or None, None, editable

    vcs_info = data.get("vcs_info")
    if isinstance(vcs_info, dict) and str(vcs_info.get("vcs") or "").lower() == "git":
        sanitized: str | None = None
        if raw_url:
            try:
                sanitized = sanitize_repo_url(raw_url)
                if sanitized.startswith("git+"):
                    sanitized = sanitized[4:]
            except ValueError:
                sanitized = None
        req_rev = str(vcs_info.get("requested_revision") or "").strip() or None
        return "git", sanitized, req_rev, False

    return "pypi", None, None, False


def _has_consecutive_parts(parts: Sequence[str], first: str, second: str) -> bool:
    return any(
        parts[idx] == first and parts[idx + 1] == second for idx in range(len(parts) - 1)
    )


def _normalize_path_parts(path: Path) -> tuple[str, ...]:
    raw = str(path).replace("\\", "/")
    return tuple(part.lower() for part in raw.split("/") if part)


def _path_is_within(candidate: Path, parent: Path) -> bool:
    try:
        candidate.resolve(strict=False).relative_to(parent.resolve(strict=False))
        return True
    except (OSError, ValueError):
        c_parts = _normalize_path_parts(candidate)
        p_parts = _normalize_path_parts(parent)
        return bool(p_parts) and len(c_parts) >= len(p_parts) and c_parts[: len(p_parts)] == p_parts


def _derive_env_root(exe_path: Path) -> Path | None:
    parent = exe_path.parent
    if parent.name.lower() in {"scripts", "bin"}:
        return parent.parent
    return parent if parent != exe_path else None


def detect_install_info(
    *,
    executable: str | Path | None = None,
    distribution_fn: Callable[[str], Any] | None = None,
    which_fn: Callable[[str], str | None] | None = None,
    environ: Mapping[str, str] | None = None,
    current_version: str | None = None,
) -> InstallInfo:
    """Detect how Faramir was installed (`uv_tool`, `pipx`, `editable_dev`, `pip`, `unknown`)."""
    env = os.environ if environ is None else environ
    exe_path = Path(sys.executable if executable is None else executable)
    env_root = _derive_env_root(exe_path)
    which = shutil.which if which_fn is None else which_fn
    dist_lookup = importlib.metadata.distribution if distribution_fn is None else distribution_fn

    uv_bin = which("uv")
    pipx_bin = which("pipx")

    dist: Any = None
    try:
        dist = dist_lookup(PACKAGE_NAME)
    except importlib.metadata.PackageNotFoundError:
        dist = None
    except Exception:
        dist = None

    origin_kind: InstallOriginKind = "pypi"
    origin_url: str | None = None
    requested_revision: str | None = None
    editable = False

    if dist is not None:
        direct_url_text: str | None = None
        try:
            read_text = getattr(dist, "read_text", None)
            if callable(read_text):
                raw_text = read_text("direct_url.json")
                if isinstance(raw_text, str):
                    direct_url_text = raw_text
        except (FileNotFoundError, OSError):
            direct_url_text = None
        if direct_url_text:
            origin_kind, origin_url, requested_revision, editable = parse_direct_url_json(
                direct_url_text
            )

    parts = _normalize_path_parts(exe_path)
    uv_tool_dir = env.get("UV_TOOL_DIR", "").strip()
    pipx_home = env.get("PIPX_HOME", "").strip()

    has_uv_receipt = False
    if env_root is not None:
        try:
            has_uv_receipt = (env_root / "uv-receipt.toml").is_file()
        except OSError:
            has_uv_receipt = False

    method: InstallMethod
    if editable:
        method = "editable_dev"
    elif (
        _has_consecutive_parts(parts, "uv", "tools")
        or (bool(uv_tool_dir) and _path_is_within(exe_path, Path(uv_tool_dir)))
        or has_uv_receipt
    ):
        method = "uv_tool"
    elif _has_consecutive_parts(parts, "pipx", "venvs") or (
        bool(pipx_home) and _path_is_within(exe_path, Path(pipx_home))
    ):
        method = "pipx"
    elif dist is not None:
        method = "pip"
    else:
        method = "unknown"

    resolved_version = (
        current_version
        if current_version is not None
        else (str(getattr(dist, "version", "") or "") or __version__)
    )
    return InstallInfo(
        method=method,
        origin_kind=origin_kind,
        origin_url=origin_url,
        requested_revision=requested_revision,
        editable=editable,
        executable=exe_path,
        env_root=env_root,
        current_version=resolved_version,
        uv_bin=uv_bin,
        pipx_bin=pipx_bin,
    )


def is_windows_self_locked(
    info: InstallInfo,
    *,
    platform: str | None = None,
    action: Literal["update", "uninstall"] = "update",
) -> bool:
    """Return True on Windows when mutating the exact environment hosting the running .exe."""
    effective_platform = sys.platform if platform is None else platform
    if effective_platform != "win32":
        return False
    locked_methods: frozenset[InstallMethod] = (
        frozenset({"uv_tool", "pipx", "pip", "editable_dev"})
        if action == "uninstall"
        else frozenset({"uv_tool", "pipx", "pip"})
    )
    if info.method not in locked_methods:
        return False
    if info.env_root is None:
        return True
    return _path_is_within(info.executable, info.env_root)


def format_shell_command(argv: Sequence[str], *, platform: str | None = None) -> str:
    """Format a subprocess argv list into a copy-pasteable single shell command."""
    if not argv:
        return ""
    effective_platform = sys.platform if platform is None else platform
    if effective_platform == "win32":
        parts: list[str] = []
        for token in argv:
            if token and _SHELL_SAFE_WIN_RE.fullmatch(token):
                parts.append(token)
            else:
                escaped = token.replace('"', '\\"')
                parts.append(f'"{escaped}"')
        return " ".join(parts)
    return shlex.join(argv)


def _resolve_update_target(
    info: InstallInfo,
    *,
    ref: str | None,
    source: str | None,
) -> str | None:
    clean_ref = validate_git_ref(ref) if ref is not None else None

    if source is not None:
        raw_source = source.strip()
        if not raw_source or any(ord(ch) < 32 or ord(ch) == 127 for ch in raw_source):
            raise ValueError("Invalid --source: must not be blank or contain control characters.")
        if raw_source.startswith("-"):
            raise ValueError("Invalid --source: must not start with '-'.")
        lower_source = raw_source.lower()
        if lower_source.startswith(("http://", "https://", "git+http://", "git+https://")):
            sanitized = sanitize_repo_url(raw_source)
            git_base = sanitized if sanitized.startswith("git+") else f"git+{sanitized}"
            if clean_ref is not None:
                if "@" in git_base.split("://", 1)[1]:
                    scheme_part, rest = git_base.split("://", 1)
                    rest = rest.rsplit("@", 1)[0]
                    git_base = f"{scheme_part}://{rest}"
                return f"{git_base}@{clean_ref}"
            return git_base
        if clean_ref is not None:
            raise ValueError("--ref cannot be combined with a local path --source.")
        return raw_source

    if clean_ref is not None:
        base_repo = (
            info.origin_url
            if (info.origin_kind == "git" and info.origin_url)
            else DEFAULT_GITHUB_REPO
        )
        sanitized_base = sanitize_repo_url(base_repo)
        if sanitized_base.startswith("git+"):
            sanitized_base = sanitized_base[4:]
        return f"git+{sanitized_base}@{clean_ref}"

    if info.origin_kind == "git" and info.origin_url:
        sanitized_origin = sanitize_repo_url(info.origin_url)
        if sanitized_origin.startswith("git+"):
            return sanitized_origin
        return f"git+{sanitized_origin}"

    if info.origin_kind == "local_path" and info.origin_url:
        return info.origin_url

    return None


def build_update_plan(
    info: InstallInfo,
    *,
    ref: str | None = None,
    source: str | None = None,
    platform: str | None = None,
) -> CommandExecutionPlan:
    """Build a safe, shell-free update execution plan for the detected install method."""
    install_target = _resolve_update_target(info, ref=ref, source=source)

    if info.method == "editable_dev":
        return CommandExecutionPlan(
            action="update",
            install_info=info,
            argv=(),
            command_str="",
            refused_reason=(
                "Editable development install detected; refusing to overwrite your local repo."
            ),
            guidance=(
                "git pull && uv sync",
                "uv tool install --reinstall .",
            ),
            windows_self_locked=False,
        )

    argv: tuple[str, ...]
    if info.method == "uv_tool":
        argv = (
            ("uv", "tool", "upgrade", info.package_name)
            if install_target is None
            else ("uv", "tool", "install", "--force", install_target)
        )
    elif info.method == "pipx":
        argv = (
            ("pipx", "upgrade", info.package_name)
            if install_target is None
            else ("pipx", "install", "--force", install_target)
        )
    elif info.method == "pip":
        target = install_target or info.package_name
        argv = (str(info.executable), "-m", "pip", "install", "--upgrade", target)
    else:
        if info.uv_bin:
            argv = (
                ("uv", "tool", "upgrade", info.package_name)
                if install_target is None
                else ("uv", "tool", "install", "--force", install_target)
            )
        else:
            target = install_target or info.package_name
            argv = (str(info.executable), "-m", "pip", "install", "--upgrade", target)

    return CommandExecutionPlan(
        action="update",
        install_info=info,
        argv=argv,
        command_str=format_shell_command(argv, platform=platform),
        windows_self_locked=is_windows_self_locked(info, platform=platform, action="update"),
    )


def build_uninstall_plan(
    info: InstallInfo,
    *,
    platform: str | None = None,
) -> CommandExecutionPlan:
    """Build a safe, shell-free uninstall execution plan for the detected install method."""
    argv: tuple[str, ...]
    if info.method == "uv_tool":
        argv = ("uv", "tool", "uninstall", info.package_name)
    elif info.method == "pipx":
        argv = ("pipx", "uninstall", info.package_name)
    else:
        argv = (str(info.executable), "-m", "pip", "uninstall", "-y", info.package_name)

    return CommandExecutionPlan(
        action="uninstall",
        install_info=info,
        argv=argv,
        command_str=format_shell_command(argv, platform=platform),
        windows_self_locked=is_windows_self_locked(info, platform=platform, action="uninstall"),
    )


def _extract_github_owner_repo(repo_url: str | None) -> tuple[str, str] | None:
    if not repo_url:
        return None
    inner = repo_url[4:] if repo_url.lower().startswith("git+") else repo_url
    parsed = urlsplit(inner)
    if (parsed.hostname or "").lower() != "github.com":
        return None
    match = _GITHUB_PATH_RE.fullmatch(parsed.path)
    if match is None:
        return None
    return match.group(1), match.group(2)


def _parse_version_key(raw_version: str) -> tuple[tuple[int, ...], int, str]:
    cleaned = raw_version.strip().lstrip("vV")
    core, sep, suffix = cleaned.partition("-")
    tokens = _VERSION_TOKEN_RE.findall(core)
    nums: list[int] = []
    extra_parts: list[str] = []
    for token in tokens:
        if token.isdigit() and not extra_parts:
            nums.append(int(token))
        else:
            extra_parts.append(token.lower())
    if sep and suffix:
        extra_parts.append(suffix.lower())
    is_final = 1 if not extra_parts else 0
    return (tuple(nums) or (0,), is_final, ".".join(extra_parts))


def is_newer_version(latest: str, current: str) -> bool:
    """Compare semantic version strings cleanly without external packaging dependencies."""
    latest_nums, latest_final, latest_suffix = _parse_version_key(latest)
    curr_nums, curr_final, curr_suffix = _parse_version_key(current)
    max_len = max(len(latest_nums), len(curr_nums))
    l_pad = latest_nums + (0,) * (max_len - len(latest_nums))
    c_pad = curr_nums + (0,) * (max_len - len(curr_nums))
    if l_pad != c_pad:
        return l_pad > c_pad
    if latest_final != curr_final:
        return latest_final > curr_final
    return latest_suffix > curr_suffix


def check_latest_version(
    info: InstallInfo,
    *,
    ref: str | None = None,
    source: str | None = None,
    client: httpx.Client | None = None,
    timeout_seconds: float = 5.0,
    platform: str | None = None,
) -> UpdateCheckResult:
    """Query PyPI or GitHub Releases with a strict timeout without mutating the environment."""
    plan = build_update_plan(info, ref=ref, source=source, platform=platform)
    upgrade_cmd = plan.command_str or (plan.guidance[0] if plan.guidance else None)

    github_pair = (
        _extract_github_owner_repo(info.origin_url)
        if info.origin_kind == "git"
        else None
    )
    if github_pair is not None:
        owner, repo = github_pair
        url = f"https://api.github.com/repos/{owner}/{repo}/releases/latest"
        source_label = f"GitHub Releases ({owner}/{repo})"
        headers = {
            "Accept": "application/vnd.github+json",
            "User-Agent": f"{PACKAGE_NAME}/{info.current_version}",
        }
    else:
        url = PYPI_JSON_URL
        source_label = f"PyPI ({PACKAGE_NAME})"
        headers = {"User-Agent": f"{PACKAGE_NAME}/{info.current_version}"}

    owns_client = client is None
    active_client = client or httpx.Client(timeout=timeout_seconds)
    try:
        response = active_client.get(url, headers=headers, timeout=timeout_seconds)
        response.raise_for_status()
        payload = response.json()
    except (httpx.HTTPError, ValueError, OSError) as exc:
        return UpdateCheckResult(
            current_version=info.current_version,
            latest_version=None,
            update_available=None,
            status="error",
            source_label=source_label,
            upgrade_command=upgrade_cmd,
            error=f"Unable to reach {source_label}: {type(exc).__name__}: {exc}",
        )
    finally:
        if owns_client:
            active_client.close()

    latest_raw: str | None = None
    if isinstance(payload, dict):
        if github_pair is not None:
            raw_tag = payload.get("tag_name")
            if isinstance(raw_tag, str) and raw_tag.strip():
                latest_raw = raw_tag.strip().lstrip("vV")
        else:
            pkg_info = payload.get("info")
            if isinstance(pkg_info, dict):
                raw_ver = pkg_info.get("version")
                if isinstance(raw_ver, str) and raw_ver.strip():
                    latest_raw = raw_ver.strip()

    if not latest_raw:
        return UpdateCheckResult(
            current_version=info.current_version,
            latest_version=None,
            update_available=None,
            status="error",
            source_label=source_label,
            upgrade_command=upgrade_cmd,
            error=f"Unexpected response payload from {source_label} (missing version).",
        )

    available = is_newer_version(latest_raw, info.current_version)
    return UpdateCheckResult(
        current_version=info.current_version,
        latest_version=latest_raw,
        update_available=available,
        status="update_available" if available else "up_to_date",
        source_label=source_label,
        upgrade_command=upgrade_cmd,
    )


def plan_workspace_purge(config_path: Path) -> WorkspacePurgePlan:
    """List ONLY explicit allowlisted Faramir workspace paths currently present on disk."""
    workspace_dir = config_path.resolve().parent
    existing_files: list[Path] = []
    existing_dirs: list[Path] = []

    if workspace_dir.is_dir():
        for filename in WORKSPACE_PURGE_FILES:
            candidate = workspace_dir / filename
            if candidate.is_symlink() or not candidate.is_file():
                continue
            if candidate.resolve().parent != workspace_dir:
                continue
            existing_files.append(candidate)

        for dirname in WORKSPACE_PURGE_DIRS:
            candidate = workspace_dir / dirname
            if candidate.is_symlink() or not candidate.is_dir():
                continue
            resolved_candidate = candidate.resolve()
            if not resolved_candidate.is_relative_to(workspace_dir):
                continue
            existing_dirs.append(candidate)

    return WorkspacePurgePlan(
        workspace_dir=workspace_dir,
        existing_files=tuple(existing_files),
        existing_dirs=tuple(existing_dirs),
    )


def purge_workspace_files(plan: WorkspacePurgePlan) -> WorkspacePurgeResult:
    """Delete ONLY explicit allowlisted Faramir workspace files and directories safely."""
    workspace_dir = plan.workspace_dir.resolve()
    allowed_files = frozenset(WORKSPACE_PURGE_FILES)
    allowed_dirs = frozenset(WORKSPACE_PURGE_DIRS)
    removed: list[Path] = []
    errors: list[str] = []

    for file_path in plan.existing_files:
        if (
            file_path.name not in allowed_files
            or file_path.is_symlink()
            or file_path.parent.resolve() != workspace_dir
        ):
            errors.append(f"Refused non-allowlisted file path: {file_path}")
            continue
        if not file_path.exists():
            continue
        try:
            file_path.unlink()
            removed.append(file_path)
        except OSError as exc:
            errors.append(f"Failed to delete {file_path}: {exc}")

    for dir_path in plan.existing_dirs:
        if (
            dir_path.name not in allowed_dirs
            or dir_path.is_symlink()
            or dir_path.parent.resolve() != workspace_dir
            or not dir_path.resolve().is_relative_to(workspace_dir)
        ):
            errors.append(f"Refused non-allowlisted directory path: {dir_path}")
            continue
        if not dir_path.exists():
            continue
        try:
            shutil.rmtree(dir_path)
            removed.append(dir_path)
        except OSError as exc:
            errors.append(f"Failed to delete {dir_path}: {exc}")

    return WorkspacePurgeResult(
        workspace_dir=workspace_dir,
        removed_paths=tuple(removed),
        errors=tuple(errors),
    )


def execute_subprocess_plan(
    plan: CommandExecutionPlan,
    *,
    runner: Callable[..., Any] | None = None,
) -> int:
    """Execute a validated subprocess plan without shell=True and return its exit code."""
    if plan.refused_reason or not plan.argv or plan.windows_self_locked:
        return 0
    exec_fn = subprocess.run if runner is None else runner
    completed = exec_fn(list(plan.argv), check=False)
    return int(getattr(completed, "returncode", 0))
