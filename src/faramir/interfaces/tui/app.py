from __future__ import annotations

import contextlib
import ctypes
import logging
import os
import shlex
import shutil
import subprocess
import sys
import threading
import time
from collections import deque
from collections.abc import Callable, Mapping
from datetime import datetime
from pathlib import Path
from typing import Literal

from textual import events, on, work
from textual.app import App, ComposeResult
from textual.binding import Binding
from textual.containers import Container, Horizontal, Vertical, VerticalScroll
from textual.content import Content
from textual.markup import escape
from textual.timer import Timer
from textual.widgets import Button, DataTable, Footer, Input, Select, Static

from faramir.domain.cancellation import CancellationToken
from faramir.domain.compile import CompileFormat, CompileResult
from faramir.domain.enums import AutoHealMode, QuarantineStatus
from faramir.domain.exceptions import JobCancelledError
from faramir.domain.healing import QuarantinedBatch
from faramir.domain.llm_catalog import mask_api_key, scrub_secrets
from faramir.domain.models import Mention, ScrapeRun, SourceConfig
from faramir.infrastructure.config import (
    AppConfig,
    load_app_config,
    load_dotenv_if_present,
    parse_selector_yaml,
)
from faramir.infrastructure.db.sqlite.database import SqliteDatabase
from faramir.infrastructure.llm import (
    LlmBudgetAndCircuitGuard,
    LlmGuardSnapshot,
    llm_usage_path_for_workspace,
)
from faramir.interfaces.bootstrap import (
    AppContainer,
    DbReadContainer,
    SelectorRollbackResult,
    SourceTrustSnapshot,
    build_container,
    build_db_container,
    build_discovery_service,
    build_healing_verification_inputs,
    collect_source_trust_snapshots,
    ensure_migrations_applied,
    format_selector_version,
    is_sqlite_url,
    remove_source_from_config,
    resolve_default_fixtures_dir,
    resolve_source_contract,
    rollback_source_selector,
    run_configured_sources,
    run_single_source,
    seed_source_selectors,
    update_source_auto_heal_in_config,
)
from faramir.interfaces.tui.commands import FaramirCommandProvider
from faramir.interfaces.tui.compile_modal import CompileStudioModal
from faramir.interfaces.tui.formatters import build_reading_content as _build_reading_content
from faramir.interfaces.tui.modals import (
    AddSourceModal,
    ChangesModal,
    ConfirmRemoveModal,
    DiscoveryFactory,
    ExportMentionsModal,
    LlmListModelsFn,
    LlmProbeFn,
    LlmSettingsModal,
    LlmSettingsResult,
)

PaneName = Literal["status", "sources", "mentions", "quarantine"]
SeverityLevel = Literal["information", "warning", "error"]
LogLevel = Literal["ok", "info", "warn", "err"]

DbFactory = Callable[[AppConfig], DbReadContainer]
ContainerFactory = Callable[..., AppContainer]
ClipboardReader = Callable[[], str | None]

_ALL_FILTER = ""
_NARROW_BREAKPOINT = 100
logger = logging.getLogger(__name__)

_CONNECTOR_SHORT: dict[str, str] = {
    "rss_atom": "rss",
    "discourse": "disc",
    "hacker_news": "hn",
    "json_api": "json",
    "static_html": "html",
}

_STATUS_DOTS: dict[str, tuple[str, str]] = {
    "succeeded": ("#a6e3a1", "●"),
    "running": ("#89b4fa", "◌"),
    "quarantined": ("#f9e2af", "▲"),
    "blocked_by_policy": ("#f38ba8", "✕"),
    "needs_paid_api": ("#f38ba8", "✕"),
    "failed": ("#f38ba8", "✕"),
    "never": ("#6c7086", "○"),
}

_LOG_BADGE_STYLES: dict[LogLevel, tuple[str, str]] = {
    "ok": ("[ok]  ", "bold #a6e3a1"),
    "info": ("[info]", "#89b4fa"),
    "warn": ("[warn]", "bold #f9e2af"),
    "err": ("[err] ", "bold #f38ba8"),
}

_PANE_TIPS: dict[PaneName, str] = {
    "status": (
        "Tip: Press 1-4 or click any panel to navigate, 'a' to add a site, "
        "or 'Ctrl+P' / '?' for all commands."
    ),
    "sources": (
        "Tip: Press 'r' to scrape, 'R' for all, 'v' for changes, 'u' to rollback selector, "
        "'H' to cycle auto-heal, 'Enter' to filter mentions, 'a' to add, or 'd' to remove."
    ),
    "mentions": (
        "Tip: Press '/' to search mentions, 'c' to clear filters, "
        "'x' to export filtered rows, or 'Esc' to leave inputs."
    ),
    "quarantine": (
        "Tip: Press 'h' to heal highlighted batch (memory first, optional BYOK LLM), "
        "or 'k' to configure your LLM API key."
    ),
}

_PANE_IDS: dict[PaneName, str] = {
    "status": "#pane-status",
    "sources": "#pane-sources",
    "mentions": "#pane-mentions",
    "quarantine": "#pane-quarantine",
}


def _truncate_text(text: str, max_len: int = 44) -> str:
    collapsed = " ".join(text.split())
    if not collapsed:
        return "-"
    if len(collapsed) <= max_len:
        return collapsed
    return f"{collapsed[: max_len - 3].rstrip()}..."


def _truncate_toast(message: str, max_len: int = 220) -> str:
    collapsed = " ".join(message.split())
    if len(collapsed) <= max_len:
        return collapsed
    return f"{collapsed[: max_len - 3].rstrip()}..."


def _format_source_cell(source_id: str, status: str) -> str:
    color, dot = _STATUS_DOTS.get(status, ("#a6adc8", "○"))
    return f"[{color}]{dot}[/] {escape(source_id)}"


def _format_fill_rates(
    rates: Mapping[str, float],
    *,
    max_fields: int = 6,
) -> str:
    if not rates:
        return "-"
    ordered = sorted(
        rates.items(),
        key=lambda kv: (0 if kv[1] > 0.0 else 1, -kv[1], kv[0]),
    )
    shown = ordered[:max_fields]
    parts = [f"{name} {round(rate * 100)}%" for name, rate in shown]
    if len(ordered) > max_fields:
        parts.append(f"+{len(ordered) - max_fields}")
    return ", ".join(parts)


def _counter_subtitle(cursor_idx: int, total: int) -> str:
    if total <= 0:
        return "0 of 0"
    display_idx = min(max(cursor_idx + 1, 1), total)
    return f"{display_idx} of {total}"


def _read_windows_clipboard() -> str | None:
    windll = getattr(ctypes, "windll", None)
    if windll is None:
        return None
    user32 = windll.user32
    kernel32 = windll.kernel32
    user32.OpenClipboard.argtypes = [ctypes.c_void_p]
    user32.OpenClipboard.restype = ctypes.c_int
    user32.IsClipboardFormatAvailable.argtypes = [ctypes.c_uint]
    user32.IsClipboardFormatAvailable.restype = ctypes.c_int
    user32.GetClipboardData.argtypes = [ctypes.c_uint]
    user32.GetClipboardData.restype = ctypes.c_void_p
    user32.CloseClipboard.argtypes = []
    user32.CloseClipboard.restype = ctypes.c_int
    kernel32.GlobalLock.argtypes = [ctypes.c_void_p]
    kernel32.GlobalLock.restype = ctypes.c_void_p
    kernel32.GlobalUnlock.argtypes = [ctypes.c_void_p]
    kernel32.GlobalUnlock.restype = ctypes.c_int

    if not user32.OpenClipboard(None):
        return None
    try:
        if not user32.IsClipboardFormatAvailable(13):
            return None
        handle = user32.GetClipboardData(13)
        if not handle:
            return None
        ptr = kernel32.GlobalLock(handle)
        if not ptr:
            return None
        try:
            return ctypes.wstring_at(ptr)
        finally:
            kernel32.GlobalUnlock(handle)
    finally:
        user32.CloseClipboard()


def _read_system_clipboard() -> str | None:
    """Read plain text from the OS clipboard (Windows ctypes, macOS pbpaste, Linux tools)."""
    try:
        if sys.platform == "win32":
            return _read_windows_clipboard()
        if sys.platform == "darwin":
            if shutil.which("pbpaste") is None:
                return None
            res = subprocess.run(
                ["pbpaste"],
                capture_output=True,
                text=True,
                timeout=1.5,
                check=False,
            )
            return res.stdout if res.returncode == 0 else None
        for cmd in (
            ["wl-paste", "--no-newline"],
            ["xclip", "-o", "-selection", "clipboard"],
            ["xsel", "--clipboard", "--output"],
        ):
            if shutil.which(cmd[0]) is None:
                continue
            res = subprocess.run(
                cmd,
                capture_output=True,
                text=True,
                timeout=1.5,
                check=False,
            )
            if res.returncode == 0:
                return res.stdout
    except (OSError, subprocess.SubprocessError, AttributeError, ctypes.ArgumentError):
        return None
    return None


def _is_console_stream_handler(handler: logging.Handler) -> bool:
    if isinstance(handler, (logging.FileHandler, _TuiLogHandler)):
        return False
    if type(handler) is logging.StreamHandler:
        return True
    if isinstance(handler, logging.StreamHandler):
        stream = getattr(handler, "stream", None)
        return stream in (None, sys.stdout, sys.stderr, sys.__stdout__, sys.__stderr__)
    return False


class _TuiLogHandler(logging.Handler):
    """Captures logs into a bounded ring buffer and surfaces warnings/errors in the TUI."""

    def __init__(
        self,
        *,
        ring_buffer: deque[tuple[int, str]],
        forward_warning: Callable[[str, SeverityLevel], None],
    ) -> None:
        super().__init__(level=logging.INFO)
        self._ring_buffer = ring_buffer
        self._forward_warning = forward_warning

    def emit(self, record: logging.LogRecord) -> None:
        try:
            message = record.getMessage().strip()
        except Exception:
            message = str(record.msg)
        if not message:
            return
        entry = f"{record.name}: {message}"
        self._ring_buffer.append((record.levelno, entry))
        if record.levelno >= logging.WARNING:
            severity: SeverityLevel = "error" if record.levelno >= logging.ERROR else "warning"
            self._forward_warning(entry, severity)


class _LoggingSilencer:
    """Temporarily detaches console StreamHandlers so background logs never shred the TUI."""

    def __init__(self, handler: _TuiLogHandler) -> None:
        self._handler = handler
        self._detached: list[tuple[logging.Logger, logging.Handler]] = []
        self._installed = False

    def install(self) -> None:
        if self._installed:
            return
        self._installed = True
        root_logger = logging.getLogger()
        faramir_logger = logging.getLogger("faramir")
        for target_logger in (root_logger, faramir_logger):
            for existing in list(target_logger.handlers):
                if _is_console_stream_handler(existing):
                    target_logger.removeHandler(existing)
                    self._detached.append((target_logger, existing))
        root_logger.addHandler(self._handler)

    def restore(self) -> None:
        if not self._installed:
            return
        self._installed = False
        root_logger = logging.getLogger()
        if self._handler in root_logger.handlers:
            root_logger.removeHandler(self._handler)
        for target_logger, existing in self._detached:
            if existing not in target_logger.handlers:
                target_logger.addHandler(existing)
        self._detached.clear()


def _build_status_overview(
    *,
    config_path: Path,
    backend: str,
    source_count: int,
    mention_count: int,
    quarantine_count: int,
    llm_model: str | None,
    has_llm_key: bool,
    llm_key_preview: str | None = None,
    llm_guard_snapshot: LlmGuardSnapshot | None = None,
) -> Content:
    key_desc = (
        llm_key_preview
        if (has_llm_key and llm_key_preview)
        else ("key set" if has_llm_key else "no key")
    )
    llm_label = (
        f"{llm_model} ({key_desc})"
        if llm_model
        else "not configured (press 'k' for BYOK)"
    )
    parts: list[str | tuple[str, str]] = [
        ("Faramir Workspace Overview", "bold #f5e0dc"),
        "\n\n",
        ("Config:      ", "#6c7086"),
        (str(config_path.resolve()), "#cdd6f4"),
        "\n",
        ("Storage:     ", "#6c7086"),
        (f" {backend} ", "bold #11111b on #89b4fa"),
        "\n",
        ("BYOK LLM:    ", "#6c7086"),
        (llm_label, "#a6e3a1" if llm_model else "#a6adc8"),
        "\n",
    ]
    if llm_guard_snapshot is not None:
        if llm_guard_snapshot.breaker_tripped:
            cat = (
                llm_guard_snapshot.breaker_category.value
                if llm_guard_snapshot.breaker_category
                else "open"
            )
            parts.extend(
                [
                    ("LLM Guard:   ", "#6c7086"),
                    (
                        f"OPEN ({cat}: {llm_guard_snapshot.breaker_reason})",
                        "bold #f38ba8",
                    ),
                    "\n",
                ]
            )
        elif llm_guard_snapshot.last_warning or llm_guard_snapshot.calls > 0:
            calls_cap = (
                str(llm_guard_snapshot.max_daily_calls)
                if llm_guard_snapshot.max_daily_calls > 0
                else "unlimited"
            )
            guard_line = f"{llm_guard_snapshot.calls}/{calls_cap} calls today" + (
                f" — {llm_guard_snapshot.last_warning}"
                if llm_guard_snapshot.last_warning
                else ""
            )
            parts.extend(
                [
                    ("LLM Guard:   ", "#6c7086"),
                    (
                        guard_line,
                        "#f9e2af" if llm_guard_snapshot.last_warning else "#a6adc8",
                    ),
                    "\n",
                ]
            )
    parts.extend(
        [
            ("Sources:     ", "#6c7086"),
            (str(source_count), "bold #cdd6f4"),
            ("   Mentions: ", "#6c7086"),
            (str(mention_count), "bold #a6e3a1"),
            ("   Quarantine: ", "#6c7086"),
            (
                str(quarantine_count),
                "bold #f9e2af" if quarantine_count > 0 else "bold #a6e3a1",
            ),
            "\n",
            ("─" * 52, "#45475a"),
            "\n\n",
            ("Quick Navigation", "bold #89b4fa"),
            "\n",
            ("  1 - 4       ", "bold #a6e3a1"),
            ("Jump between Status, Sources, Mentions, and Quarantine\n", "#cdd6f4"),
            ("  a           ", "bold #a6e3a1"),
            ("Auto-detect and add a new public site URL\n", "#cdd6f4"),
            ("  r / R       ", "bold #a6e3a1"),
            ("Scrape highlighted source or all configured sources\n", "#cdd6f4"),
            ("  d           ", "bold #a6e3a1"),
            ("Remove highlighted source from config.yaml\n", "#cdd6f4"),
            ("  /  and  c   ", "bold #a6e3a1"),
            ("Search mentions inline or clear active filters\n", "#cdd6f4"),
            ("  x           ", "bold #a6e3a1"),
            ("Export currently filtered mentions to JSONL or CSV\n", "#cdd6f4"),
            ("  h  and  k   ", "bold #a6e3a1"),
            ("Heal quarantined batch or configure BYOK LLM API key\n", "#cdd6f4"),
            ("  Ctrl+P / ?  ", "bold #a6e3a1"),
            ("Open floating Command Palette\n", "#cdd6f4"),
        ]
    )
    return Content.assemble(*parts)


def _build_source_inspector(
    *,
    source: SourceConfig,
    latest_run: ScrapeRun | None,
    mention_count: int,
    pending_quarantine: int,
    selector_version: str,
    trust: SourceTrustSnapshot | None = None,
) -> Content:
    status_str = latest_run.status.value if latest_run is not None else "never"
    dot_color, dot = _STATUS_DOTS.get(status_str, ("#a6adc8", "○"))
    last_run_str = (
        latest_run.started_at.strftime("%Y-%m-%d %H:%M:%S UTC")
        if latest_run is not None
        else "never"
    )
    keywords = ", ".join(source.keywords) if source.keywords else "(none — ingest all)"
    selector_label = (
        f"{selector_version} ({trust.selector_origin})"
        if trust is not None and trust.selector_origin
        else selector_version
    )
    parts: list[str | tuple[str, str]] = [
        (source.source_id, "bold #f5e0dc"),
        "\n\n",
        (f" {source.connector_type.value} ", "bold #11111b on #89b4fa"),
        "  ",
        (f"{dot} {status_str}", f"bold {dot_color}"),
        ("  ·  ", "#585b70"),
        (f"{mention_count} mention(s)", "#cdd6f4"),
        "\n\n",
        ("Base URL:    ", "#6c7086"),
        (source.base_url, "#89b4fa"),
        "\n",
        ("Last Run:    ", "#6c7086"),
        (last_run_str, "#cdd6f4"),
        "\n",
        ("Selector:    ", "#6c7086"),
        (selector_label, "#b4befe"),
        "\n",
        ("Quarantine:  ", "#6c7086"),
        (
            f"{pending_quarantine} pending",
            "bold #f9e2af" if pending_quarantine > 0 else "#a6e3a1",
        ),
        "\n",
        ("Keywords:    ", "#6c7086"),
        (keywords, "#cdd6f4"),
        "\n",
        ("Auto-Heal:   ", "#6c7086"),
        (
            source.auto_heal.value,
            "bold #a6e3a1"
            if source.auto_heal == AutoHealMode.DETERMINISTIC
            else ("bold #89b4fa" if source.auto_heal == AutoHealMode.FULL else "#6c7086"),
        ),
        "\n",
    ]
    if latest_run is not None:
        parts.extend(
            [
                ("Last Metrics:", "#6c7086"),
                (
                    f" fetched={latest_run.items_fetched}  "
                    f"upserted={latest_run.items_upserted}  "
                    f"deduped={latest_run.items_deduped}  "
                    f"dropped={latest_run.items_dropped}",
                    "#a6adc8",
                ),
                "\n",
            ]
        )
        ah_status = latest_run.run_meta.get("auto_heal_status")
        if ah_status is not None:
            recovered = latest_run.run_meta.get("auto_heal_items_recovered", 0)
            parts.extend(
                [
                    ("Last Heal:   ", "#6c7086"),
                    (f"{ah_status} (recovered={recovered})", "#a6e3a1"),
                    "\n",
                ]
            )
    if trust is not None:
        parts.extend(["\n", ("Trust Signals", "bold #89b4fa"), "\n"])
        if trust.http_not_modified > 0 and (trust.items_fetched or 0) == 0:
            baseline_text = "304 Not Modified (no-op)"
        elif trust.baseline_ratio is not None and trust.baseline_median is not None:
            baseline_text = (
                f"{trust.items_fetched} vs {trust.baseline_median:.1f} median "
                f"({trust.baseline_ratio:.2f}x, {trust.baseline_run_count} runs)"
            )
        elif trust.items_fetched is not None:
            baseline_text = (
                f"{trust.items_fetched} items "
                f"(building baseline: {trust.baseline_run_count}/3 runs)"
            )
        else:
            baseline_text = "(no runs yet)"
        parts.extend([("  Baseline:  ", "#6c7086"), (baseline_text, "#cdd6f4"), "\n"])

        fill_items = _format_fill_rates(trust.field_fill_rates, max_fields=6)
        parts.extend([("  Fill Rate: ", "#6c7086"), (fill_items, "#a6e3a1"), "\n"])

        parts.extend(
            [
                ("  Changes:   ", "#6c7086"),
                (
                    f"{trust.recent_changes_24h} in last 24h",
                    "#f9e2af" if trust.recent_changes_24h > 0 else "#a6adc8",
                ),
                ("  ·  Near-Dup Clusters: ", "#6c7086"),
                (str(trust.near_duplicates_clustered), "#cdd6f4"),
                "\n",
            ]
        )
        if trust.dropped_reasons:
            dropped_str = ", ".join(
                f"{reason}={count}" for reason, count in sorted(trust.dropped_reasons.items())
            )
            parts.extend([("  Dropped:   ", "#6c7086"), (dropped_str, "#f9e2af"), "\n"])

    parts.extend(
        [
            "\n",
            ("─" * 52, "#45475a"),
            "\n\n",
            ("Actions:  ", "#6c7086"),
            ("[r]", "bold #89b4fa"),
            (" Run   ", "#a6adc8"),
            ("[R]", "bold #89b4fa"),
            (" Run All   ", "#a6adc8"),
            ("[v]", "bold #f9e2af"),
            (" Changes   ", "#a6adc8"),
            ("[u]", "bold #f9e2af"),
            (" Rollback   ", "#a6adc8"),
            ("[H]", "bold #a6e3a1"),
            (" Auto-Heal   ", "#a6adc8"),
            ("[Enter]", "bold #89b4fa"),
            (" Filter Mentions   ", "#a6adc8"),
            ("[a]", "bold #a6e3a1"),
            (" Add Site   ", "#a6adc8"),
            ("[d]", "bold #f38ba8"),
            (" Remove", "#a6adc8"),
        ]
    )
    return Content.assemble(*parts)


def _build_violations_content(
    batch: QuarantinedBatch,
    *,
    llm_model: str | None = None,
) -> Content:
    """Build a styled, markup-safe Violations Inspector (NEVER renders raw_payload/dom_snippet)."""
    created = batch.created_at.strftime("%Y-%m-%d %H:%M:%S UTC")
    llm_hint = (
        f"LLM ready: {llm_model}"
        if llm_model
        else "LLM not configured (press [k] to add BYOK API key)"
    )
    parts: list[str | tuple[str, str]] = [
        (f"Quarantined Batch · {batch.source_id}", "bold #f5e0dc"),
        "\n\n",
        ("Batch:     ", "#6c7086"),
        (str(batch.batch_id), "#cdd6f4"),
        "\n",
        ("Selector:  ", "#6c7086"),
        (batch.selector_version, "#89b4fa"),
        "\n",
        ("Items:     ", "#6c7086"),
        (str(batch.item_count), "#cdd6f4"),
        ("   Created: ", "#6c7086"),
        (created, "#a6adc8"),
        ("   Truncated: ", "#6c7086"),
        (
            "yes" if batch.raw_payload_truncated else "no",
            "#f9e2af" if batch.raw_payload_truncated else "#a6e3a1",
        ),
        "\n",
        ("BYOK LLM:  ", "#6c7086"),
        (llm_hint, "#a6e3a1" if llm_model else "#f9e2af"),
        "\n",
        ("─" * 52, "#45475a"),
        "\n\n",
        ("Contract Violations", "bold #f9e2af"),
        "\n",
    ]
    if not batch.violations:
        parts.append(("  (none recorded)\n", "#6c7086"))
    else:
        for violation in batch.violations:
            sev = violation.severity.value
            sev_style = "bold #f38ba8" if sev == "critical" else "bold #f9e2af"
            parts.extend(
                [
                    "  • ",
                    (f"[{sev}]", sev_style),
                    " ",
                    (violation.rule_name, "bold #f5e0dc"),
                    ": ",
                    (violation.message, "#cdd6f4"),
                    "\n",
                ]
            )
    parts.extend(
        [
            "\n",
            ("Actions:  ", "#6c7086"),
            ("[h]", "bold #a6e3a1"),
            (" Heal Selected   ", "#a6adc8"),
            ("[k]", "bold #89b4fa"),
            (" Configure BYOK LLM Key", "#a6adc8"),
        ]
    )
    return Content.assemble(*parts)


class FaramirTuiApp(App[None]):
    """Lazygit-inspired, rounded-border multi-pane terminal app for Faramir."""

    CSS_PATH = "styles.tcss"
    TITLE = "Faramir"
    ENABLE_COMMAND_PALETTE = True
    COMMANDS = {FaramirCommandProvider}

    BINDINGS = [
        Binding("1", "focus_pane('status')", "Status", show=False),
        Binding("2", "focus_pane('sources')", "Sources", show=False),
        Binding("3", "focus_pane('mentions')", "Mentions", show=False),
        Binding("4", "focus_pane('quarantine')", "Quarantine", show=False),
        Binding("a", "add_source", "Add"),
        Binding("r", "run_selected", "Run"),
        Binding("R", "run_all", "Run All"),
        Binding("d", "remove_selected", "Remove"),
        Binding("H", "cycle_auto_heal", "Auto-Heal"),
        Binding("v", "view_changes", "Changes"),
        Binding("u", "rollback_selector", "Rollback"),
        Binding("slash", "focus_search", "Search"),
        Binding("c", "clear_filters", "Clear", show=False),
        Binding("C", "compile_studio", "Compile"),
        Binding("x", "export_mentions", "Export"),
        Binding("h", "heal_selected", "Heal"),
        Binding("k", "configure_llm", "LLM Key"),
        Binding("e", "edit_config", "Edit"),
        Binding("ctrl+r", "reload_config", "Reload"),
        Binding("ctrl+p", "command_palette", "Commands", priority=True),
        Binding("ctrl+k", "command_palette", "Commands", show=False, priority=True),
        Binding("f1", "command_palette", "Commands", show=False, priority=True),
        Binding("question_mark", "command_palette", "Commands", show=False),
        Binding("ctrl+v", "paste_clipboard", "Paste", show=False, priority=True),
        Binding("ctrl+x", "cancel_active_job", "Cancel", show=False, priority=True),
        Binding("escape", "unfocus_input", "Back", show=False, priority=True),
        Binding("q", "quit", "Quit"),
    ]

    def __init__(
        self,
        *,
        config_path: Path,
        config: AppConfig,
        db_factory: DbFactory | None = None,
        container_factory: ContainerFactory | None = None,
        discovery_factory: DiscoveryFactory | None = None,
        environ: Mapping[str, str] | None = None,
        clipboard_reader: ClipboardReader | None = None,
        probe_fn: LlmProbeFn | None = None,
        list_models_fn: LlmListModelsFn | None = None,
        inherited_os_env: Mapping[str, str] | None = None,
    ) -> None:
        super().__init__()
        self._config_path = config_path
        self._config = config
        self._db_factory: DbFactory = db_factory or build_db_container
        self._container_factory: ContainerFactory = container_factory or build_container
        self._discovery_factory: DiscoveryFactory = discovery_factory or build_discovery_service
        self._owns_process_env = environ is None
        self._environ: dict[str, str] = dict(os.environ if environ is None else environ)
        self._clipboard_reader: ClipboardReader = clipboard_reader or _read_system_clipboard
        self._probe_fn: LlmProbeFn | None = probe_fn
        self._list_models_fn: LlmListModelsFn | None = list_models_fn
        self._inherited_os_env: Mapping[str, str] | None = inherited_os_env

        self._db: DbReadContainer | None = None
        self._active_pane: PaneName = "sources"
        self._ui_thread_id: int | None = None
        self._syncing_filters = False
        self._last_source_options: tuple[tuple[str, str], ...] = ()
        self._last_tag_options: tuple[tuple[str, str], ...] = ()
        self._active_cancel_token: CancellationToken | None = None
        self._active_job_label: str | None = None
        self._active_job_started_at: float | None = None
        self._progress_timer: Timer | None = None
        self._mentions_search_timer: Timer | None = None
        self._mentions_search_gen: int = 0

        self._latest_runs: dict[str, ScrapeRun] = {}
        self._mention_counts: dict[str, int] = {}
        self._pending_counts: dict[str, int] = {}
        self._active_selectors: dict[str, str] = {}
        self._trust_snapshots: dict[str, SourceTrustSnapshot] = {}

        self._source_ids_by_row: dict[str, str] = {}
        self._mention_keys_by_row: dict[str, tuple[str, str]] = {}
        self._current_mentions: tuple[Mention, ...] = ()
        self._quarantine_by_row: dict[str, QuarantinedBatch] = {}

        self.log_buffer: deque[tuple[int, str]] = deque(maxlen=200)
        self.recent_notifications: deque[str] = deque(maxlen=50)
        self._activity_entries: deque[tuple[str, LogLevel, str]] = deque(maxlen=80)
        self._log_handler = _TuiLogHandler(
            ring_buffer=self.log_buffer,
            forward_warning=self._forward_log_notification,
        )
        self._log_silencer = _LoggingSilencer(self._log_handler)

    def compose(self) -> ComposeResult:
        with Container(id="main-grid"):
            with Vertical(id="left-col"):
                status_pane = Vertical(id="pane-status", classes="pane")
                status_pane.border_title = "1 Status"
                status_pane.can_focus = True
                with status_pane:
                    yield Static("", id="status-line")

                sources_pane = Vertical(id="pane-sources", classes="pane active-pane")
                sources_pane.border_title = "2 Sources"
                sources_pane.border_subtitle = "0 of 0"
                with sources_pane:
                    sources_table: DataTable[str] = DataTable(
                        id="sources-table",
                        cursor_type="row",
                        zebra_stripes=True,
                    )
                    yield sources_table

                mentions_pane = Vertical(id="pane-mentions", classes="pane")
                mentions_pane.border_title = "3 Mentions"
                mentions_pane.border_subtitle = "0 of 0"
                with mentions_pane:
                    with Horizontal(id="mentions-filters"):
                        yield Input(
                            placeholder="[/] search...",
                            id="mentions-search",
                            compact=True,
                        )
                        source_select: Select[str] = Select(
                            (("All", _ALL_FILTER),),
                            value=_ALL_FILTER,
                            allow_blank=False,
                            id="mentions-source-select",
                            compact=True,
                        )
                        yield source_select
                        tag_select: Select[str] = Select(
                            (("#All (0 tags)", _ALL_FILTER),),
                            value=_ALL_FILTER,
                            allow_blank=False,
                            id="mentions-tag-select",
                            compact=True,
                            disabled=True,
                        )
                        yield tag_select
                        yield Button("Clr", id="btn-clear-filters", compact=True)
                    mentions_table: DataTable[str] = DataTable(
                        id="mentions-table",
                        cursor_type="row",
                        zebra_stripes=True,
                    )
                    yield mentions_table

                quarantine_pane = Vertical(id="pane-quarantine", classes="pane")
                quarantine_pane.border_title = "4 Quarantine"
                quarantine_pane.border_subtitle = "0 of 0"
                quarantine_pane.can_focus = True
                with quarantine_pane:
                    yield Static(
                        "✓ All data contracts healthy",
                        id="quarantine-empty",
                        markup=False,
                    )
                    quarantine_table: DataTable[str] = DataTable(
                        id="quarantine-table",
                        cursor_type="row",
                        zebra_stripes=True,
                    )
                    yield quarantine_table

            with Vertical(id="right-col"):
                inspector_pane = Vertical(id="pane-inspector", classes="pane")
                inspector_pane.border_title = "Inspector"
                with inspector_pane, VerticalScroll(id="inspector-scroll"):
                    yield Static(
                        Content.styled("Loading workspace...", "#6c7086"),
                        id="inspector-content",
                    )

                log_pane = Vertical(id="pane-log", classes="pane")
                log_pane.border_title = "Activity Log"
                with log_pane:
                    yield Static(_PANE_TIPS["sources"], id="activity-tip", markup=False)
                    with VerticalScroll(id="activity-scroll"):
                        yield Static(Content(), id="activity-log")

        yield Footer(show_command_palette=False, compact=False)

    def on_mount(self) -> None:
        self._ui_thread_id = threading.get_ident()
        self._log_silencer.install()
        self._configure_tables()
        self._apply_responsive_layout()
        self._open_db_container()
        self._refresh_all_panels()
        self._append_activity(
            "info",
            f"loaded {self._config_path.name} "
            f"({len(self._config.sources)} sources, backend={self._backend_label()})",
        )
        self._set_active_pane("sources", focus_widget=True)

    def on_resize(self, event: events.Resize) -> None:
        self._apply_responsive_layout(width=event.size.width)

    def on_unmount(self) -> None:
        if self._active_cancel_token is not None:
            self._active_cancel_token.cancel()
        if self._progress_timer is not None:
            self._progress_timer.stop()
            self._progress_timer = None
        if self._mentions_search_timer is not None:
            self._mentions_search_timer.stop()
            self._mentions_search_timer = None
        self._mentions_search_gen += 1
        self._log_silencer.restore()
        self._close_db_container()

    def check_action(self, action: str, parameters: tuple[object, ...]) -> bool | None:
        """Gate Esc focus-escape and Ctrl+V paste cleanly, and show contextual Footer bindings."""
        if action == "paste_clipboard":
            return isinstance(self.focused, Input)
        if action == "cancel_active_job":
            return self._active_cancel_token is not None
        if action == "unfocus_input":
            if len(self.screen_stack) != 1:
                return False
            focused = self.focused
            if isinstance(focused, Input) or (
                isinstance(focused, Select) and not focused.expanded
            ):
                return True
            return self._active_cancel_token is not None
        if action in {"run_selected", "run_all", "remove_selected"}:
            return self._active_pane in {"sources", "status"}
        if action in {"cycle_auto_heal", "rollback_selector"}:
            return self._active_pane == "sources"
        if action == "view_changes":
            return self._active_pane in {"status", "sources", "mentions"}
        if action in {"focus_search", "export_mentions", "clear_filters"}:
            return self._active_pane == "mentions"
        if action == "heal_selected":
            return self._active_pane == "quarantine"
        return True

    def _apply_responsive_layout(self, *, width: int | None = None) -> None:
        effective_width = self.size.width if width is None else width
        grid = self.query_one("#main-grid", Container)
        grid.set_class(effective_width < _NARROW_BREAKPOINT, "narrow")
        grid.refresh(layout=True)

    def _configure_tables(self) -> None:
        sources_table = self.query_one("#sources-table", DataTable)
        sources_table.add_columns("Source", "Type", "Cnt")

        mentions_table = self.query_one("#mentions-table", DataTable)
        mentions_table.add_columns("Date", "Source", "Title / Excerpt", "Tags")

        quarantine_table = self.query_one("#quarantine-table", DataTable)
        quarantine_table.add_columns("Source", "Items", "Created")

    def _open_db_container(self) -> None:
        self._close_db_container()
        db = self._db_factory(self._config)
        try:
            if isinstance(db.pool, SqliteDatabase):
                ensure_migrations_applied(db.pool)
        except Exception:
            db.close()
            raise
        self._db = db

    def _close_db_container(self) -> None:
        if self._db is not None:
            self._db.close()
            self._db = None

    def _backend_label(self) -> str:
        return "sqlite" if is_sqlite_url(self._config.database_url) else "postgres"

    def _scrub_tui_text(self, message: str) -> str:
        secrets: list[str] = []
        env_key = self._environ.get("FARAMIR_LLM_API_KEY", "").strip()
        if env_key:
            secrets.append(env_key)
        os_key = os.environ.get("FARAMIR_LLM_API_KEY", "").strip()
        if os_key:
            secrets.append(os_key)
        return scrub_secrets(message, secrets)

    def _append_activity(self, level: LogLevel, message: str) -> None:
        safe_message = self._scrub_tui_text(message)
        stamp = datetime.now().strftime("%H:%M:%S")
        self._activity_entries.append((stamp, level, safe_message))
        if not self.is_running:
            return
        parts: list[str | tuple[str, str]] = []
        for idx, (ts, lvl, msg) in enumerate(self._activity_entries):
            if idx > 0:
                parts.append("\n")
            badge_text, badge_style = _LOG_BADGE_STYLES[lvl]
            parts.extend(
                [
                    (ts, "#6c7086"),
                    "  ",
                    (badge_text, badge_style),
                    " ",
                    (msg, "#cdd6f4"),
                ]
            )
        self.query_one("#activity-log", Static).update(Content.assemble(*parts))
        self.query_one("#activity-scroll", VerticalScroll).scroll_end(animate=False)

    def _notify_safe(
        self,
        message: str,
        *,
        title: str = "",
        severity: SeverityLevel = "information",
    ) -> None:
        safe_message = self._scrub_tui_text(message)
        self.recent_notifications.append(safe_message)
        level: LogLevel = (
            "err"
            if severity == "error"
            else ("warn" if severity == "warning" else "info")
        )
        self._append_activity(level, safe_message)
        self.notify(_truncate_toast(safe_message), title=title, severity=severity, markup=False)

    def _forward_log_notification(self, message: str, severity: SeverityLevel) -> None:
        if not self.is_running:
            return
        try:
            if threading.get_ident() == self._ui_thread_id:
                self._notify_safe(message, severity=severity)
            else:
                self.call_from_thread(self._notify_safe, message, severity=severity)
        except Exception:
            return

    def _set_active_pane(self, pane: PaneName, *, focus_widget: bool) -> None:
        self._active_pane = pane
        for name, selector in _PANE_IDS.items():
            self.query_one(selector, Vertical).set_class(name == pane, "active-pane")

        if self._active_cancel_token is None:
            self.query_one("#activity-tip", Static).update(_PANE_TIPS[pane])

        if focus_widget:
            if pane == "status":
                self.query_one("#pane-status", Vertical).focus()
            elif pane == "sources":
                self.query_one("#sources-table", DataTable).focus()
            elif pane == "mentions":
                self.query_one("#mentions-table", DataTable).focus()
            else:
                q_table = self.query_one("#quarantine-table", DataTable)
                if q_table.display:
                    q_table.focus()
                else:
                    self.query_one("#pane-quarantine", Vertical).focus()

        self._refresh_inspector_for_active_pane()
        self.refresh_bindings()

    def _refresh_all_panels(self) -> None:
        self._refresh_sources_panel()
        self._sync_mention_filter_options()
        self._refresh_mentions_panel()
        self._refresh_quarantine_panel()
        self._refresh_inspector_for_active_pane()

    def _refresh_status_line(self) -> None:
        source_count = len(self._config.sources)
        mention_count = sum(self._mention_counts.values())
        pending_count = sum(self._pending_counts.values())
        parts: list[str | tuple[str, str]] = [
            ("◆ faramir", "bold #a6e3a1"),
            (" · ", "#585b70"),
            (self._backend_label(), "#89b4fa"),
            (" · ", "#585b70"),
            (f"{source_count} src", "#cdd6f4"),
            (" · ", "#585b70"),
            (f"{mention_count} items", "#cdd6f4"),
        ]
        if pending_count > 0:
            parts.extend([(" · ", "#585b70"), (f"{pending_count} quar", "bold #f9e2af")])
        self.query_one("#status-line", Static).update(Content.assemble(*parts))

    def _refresh_sources_panel(self) -> None:
        if self._db is None:
            return
        snapshots = collect_source_trust_snapshots(self._db, self._config.sources)
        self._trust_snapshots = {snap.source_id: snap for snap in snapshots}
        self._latest_runs = {
            snap.source_id: snap.latest_run
            for snap in snapshots
            if snap.latest_run is not None
        }
        self._mention_counts = dict(self._db.mention_repo.count_by_source())
        self._pending_counts = dict(self._db.quarantine_repo.count_pending_by_source())
        self._active_selectors = {
            snap.source_id: snap.selector_version or "unseeded"
            for snap in snapshots
        }

        self._refresh_status_line()

        table = self.query_one("#sources-table", DataTable)
        prior_row = table.cursor_row
        table.clear()
        self._source_ids_by_row.clear()

        for src in self._config.sources:
            snap = self._trust_snapshots.get(src.source_id)
            status_str = snap.last_status if snap is not None else "never"
            short_type = _CONNECTOR_SHORT.get(src.connector_type.value, src.connector_type.value)
            table.add_row(
                _format_source_cell(src.source_id, status_str),
                escape(short_type),
                str(self._mention_counts.get(src.source_id, 0)),
                key=src.source_id,
            )
            self._source_ids_by_row[src.source_id] = src.source_id

        if table.row_count > 0:
            clamped = min(max(prior_row, 0), table.row_count - 1)
            table.move_cursor(row=clamped)
        self.query_one("#pane-sources", Vertical).border_subtitle = _counter_subtitle(
            table.cursor_row, table.row_count
        )

    def _sync_mention_filter_options(self) -> None:
        """Populate Source and Tag Select dropdowns only when options actually change."""
        if self._db is None:
            return
        source_ids = sorted(
            {src.source_id for src in self._config.sources}
            | set(self._mention_counts.keys())
        )
        all_mentions = self._db.mention_repo.list_mentions(limit=500)
        distinct_tags = sorted({tag for mention in all_mentions for tag in mention.tags if tag})

        source_select = self.query_one("#mentions-source-select", Select)
        tag_select = self.query_one("#mentions-tag-select", Select)

        current_source = str(source_select.value) if isinstance(source_select.value, str) else ""
        current_tag = str(tag_select.value) if isinstance(tag_select.value, str) else ""

        source_options_tuple = (
            ("All", _ALL_FILTER),
            *((sid, sid) for sid in source_ids),
        )
        if distinct_tags:
            tag_options_tuple: tuple[tuple[str, str], ...] = (
                ("#All", _ALL_FILTER),
                *((f"#{tag}", tag) for tag in distinct_tags),
            )
        else:
            tag_options_tuple = (("#All (0 tags)", _ALL_FILTER),)

        self._syncing_filters = True
        try:
            if source_options_tuple != self._last_source_options:
                with source_select.prevent(Select.Changed):
                    source_select.set_options(source_options_tuple)
                    source_select.value = (
                        current_source if current_source in source_ids else _ALL_FILTER
                    )
                self._last_source_options = source_options_tuple
            if tag_options_tuple != self._last_tag_options:
                with tag_select.prevent(Select.Changed):
                    tag_select.set_options(tag_options_tuple)
                    tag_select.value = (
                        current_tag if current_tag in distinct_tags else _ALL_FILTER
                    )
                self._last_tag_options = tag_options_tuple
            tag_select.disabled = not distinct_tags
        finally:
            self._syncing_filters = False

    def _selected_filter_value(self, select_id: str) -> str | None:
        select = self.query_one(select_id, Select)
        value = select.value
        if isinstance(value, str) and value.strip():
            return value.strip()
        return None

    def _apply_mentions_rows(
        self,
        generation: int,
        mentions: tuple[Mention, ...],
    ) -> None:
        if generation != self._mentions_search_gen:
            return
        self._current_mentions = mentions

        table = self.query_one("#mentions-table", DataTable)
        table.clear()
        self._mention_keys_by_row.clear()

        for idx, mention in enumerate(mentions):
            row_key = str(idx)
            published = (
                mention.published_at.strftime("%m-%d")
                if mention.published_at is not None
                else "--"
            )
            excerpt = _truncate_text(mention.title or mention.body or "", 30)
            tags = f"#{mention.tags[0]}" if mention.tags else ""
            table.add_row(
                escape(published),
                escape(mention.source_id),
                escape(excerpt),
                f"[#a6e3a1]{escape(tags)}[/]" if tags else "",
                key=row_key,
            )
            self._mention_keys_by_row[row_key] = (mention.source_id, mention.external_id)

        self.query_one("#pane-mentions", Vertical).border_subtitle = _counter_subtitle(
            table.cursor_row, table.row_count
        )
        if self._active_pane == "mentions":
            self._render_mention_inspector()

    def _cancel_pending_mentions_search(self) -> None:
        if self._mentions_search_timer is not None:
            self._mentions_search_timer.stop()
            self._mentions_search_timer = None

    def _dispatch_mentions_search(self) -> None:
        self._mentions_search_timer = None
        if self._db is None:
            return
        self._mentions_search_gen += 1
        generation = self._mentions_search_gen
        search_val = self.query_one("#mentions-search", Input).value.strip() or None
        source_val = self._selected_filter_value("#mentions-source-select")
        tag_val = self._selected_filter_value("#mentions-tag-select")
        self._mentions_search_worker(generation, search_val, source_val, tag_val)

    @work(thread=True, exclusive=True, group="mentions-search")
    def _mentions_search_worker(
        self,
        generation: int,
        search_val: str | None,
        source_val: str | None,
        tag_val: str | None,
    ) -> None:
        db = self._db
        if db is None or generation != self._mentions_search_gen:
            return
        try:
            mentions = tuple(
                db.mention_repo.list_mentions(
                    source_id=source_val,
                    tag=tag_val,
                    search=search_val,
                    limit=100,
                )
            )
        except Exception as exc:
            logger.debug("Background mention search aborted: %s", type(exc).__name__)
            return
        if generation != self._mentions_search_gen:
            return
        with contextlib.suppress(Exception):
            self.call_from_thread(self._apply_mentions_rows, generation, mentions)

    def _refresh_mentions_panel(self) -> None:
        if self._db is None:
            return
        self._cancel_pending_mentions_search()
        self._mentions_search_gen += 1
        generation = self._mentions_search_gen
        search_val = self.query_one("#mentions-search", Input).value.strip() or None
        source_val = self._selected_filter_value("#mentions-source-select")
        tag_val = self._selected_filter_value("#mentions-tag-select")

        mentions = tuple(
            self._db.mention_repo.list_mentions(
                source_id=source_val,
                tag=tag_val,
                search=search_val,
                limit=100,
            )
        )
        self._apply_mentions_rows(generation, mentions)

    def _refresh_quarantine_panel(self) -> None:
        if self._db is None:
            return
        batches = tuple(self._db.quarantine_repo.list_pending())
        table = self.query_one("#quarantine-table", DataTable)
        empty_label = self.query_one("#quarantine-empty", Static)
        pane = self.query_one("#pane-quarantine", Vertical)

        table.clear()
        self._quarantine_by_row.clear()

        for batch in batches:
            row_key = str(batch.batch_id)
            created = batch.created_at.strftime("%m-%d %H:%M")
            table.add_row(
                f"[#f9e2af]▲[/] {escape(batch.source_id)}",
                str(batch.item_count),
                escape(created),
                key=row_key,
            )
            self._quarantine_by_row[row_key] = batch

        has_batches = len(batches) > 0
        table.display = has_batches
        empty_label.display = not has_batches
        pane.set_class(has_batches, "has-pending")
        pane.border_subtitle = _counter_subtitle(table.cursor_row, table.row_count)

        if self._active_pane == "quarantine":
            self._render_quarantine_inspector()

    # --- Context-Aware Right Inspector ---

    def _refresh_inspector_for_active_pane(self) -> None:
        if self._active_pane == "status":
            self._render_status_inspector()
        elif self._active_pane == "sources":
            self._render_source_inspector()
        elif self._active_pane == "mentions":
            self._render_mention_inspector()
        else:
            self._render_quarantine_inspector()

    def _set_inspector(self, title: str, content: Content) -> None:
        pane = self.query_one("#pane-inspector", Vertical)
        pane.border_title = escape(title)
        self.query_one("#inspector-content", Static).update(content)

    def _configured_llm_model(self) -> str | None:
        url = self._environ.get("FARAMIR_LLM_BASE_URL", "").strip()
        model = self._environ.get("FARAMIR_LLM_MODEL", "").strip()
        return model if (url and model) else None

    def _render_status_inspector(self) -> None:
        api_key = self._environ.get("FARAMIR_LLM_API_KEY", "").strip() or None
        usage_path = llm_usage_path_for_workspace(config_path=self._config_path)
        guard_snap = (
            LlmBudgetAndCircuitGuard(usage_path, environ=self._environ).snapshot()
            if usage_path is not None
            else None
        )
        self._set_inspector(
            "Overview",
            _build_status_overview(
                config_path=self._config_path,
                backend=self._backend_label(),
                source_count=len(self._config.sources),
                mention_count=sum(self._mention_counts.values()),
                quarantine_count=sum(self._pending_counts.values()),
                llm_model=self._configured_llm_model(),
                has_llm_key=bool(api_key),
                llm_key_preview=mask_api_key(api_key) if api_key else None,
                llm_guard_snapshot=guard_snap,
            ),
        )

    def _render_source_inspector(self) -> None:
        source_id = self._selected_row_key("#sources-table")
        target = next((s for s in self._config.sources if s.source_id == source_id), None)
        if target is None:
            self._set_inspector(
                "Source Detail",
                Content.styled(
                    "No sources configured. Press 'a' to auto-detect and add a public URL.",
                    "#6c7086",
                ),
            )
            return
        self._set_inspector(
            f"Source — {target.source_id}",
            _build_source_inspector(
                source=target,
                latest_run=self._latest_runs.get(target.source_id),
                mention_count=self._mention_counts.get(target.source_id, 0),
                pending_quarantine=self._pending_counts.get(target.source_id, 0),
                selector_version=self._active_selectors.get(target.source_id, "unseeded"),
                trust=self._trust_snapshots.get(target.source_id),
            ),
        )

    def _render_mention_inspector(self) -> None:
        row_key = self._selected_row_key("#mentions-table")
        natural_key = self._mention_keys_by_row.get(row_key) if row_key is not None else None
        if natural_key is None and self._current_mentions:
            first = self._current_mentions[0]
            natural_key = (first.source_id, first.external_id)

        if natural_key is None:
            self._set_inspector(
                "Reader — Mention Detail",
                Content.styled("No mentions match the current filters.", "#6c7086"),
            )
            return

        mention: Mention | None = None
        if self._db is not None:
            mention = self._db.mention_repo.get_by_key(natural_key[0], natural_key[1])
        if mention is None:
            mention = next(
                (
                    item
                    for item in self._current_mentions
                    if item.source_id == natural_key[0] and item.external_id == natural_key[1]
                ),
                None,
            )
        if mention is None:
            self._set_inspector(
                "Reader — Mention Detail",
                Content.styled("Select a mention to read full details.", "#6c7086"),
            )
            return

        short_title = _truncate_text(mention.title or mention.source_id, 46)
        self._set_inspector(f"Reader — {short_title}", _build_reading_content(mention))

    def _render_quarantine_inspector(self) -> None:
        row_key = self._selected_row_key("#quarantine-table")
        batch = self._quarantine_by_row.get(row_key) if row_key is not None else None
        if batch is None and self._quarantine_by_row:
            batch = next(iter(self._quarantine_by_row.values()))
        if batch is None:
            self._set_inspector(
                "Quarantine — Contract Health",
                Content.styled(
                    "✓ No pending quarantined batches. All data contracts are healthy.",
                    "#a6e3a1",
                ),
            )
            return
        self._set_inspector(
            f"Violations — {batch.source_id}",
            _build_violations_content(batch, llm_model=self._configured_llm_model()),
        )

    def _selected_row_key(self, table_id: str) -> str | None:
        table = self.query_one(table_id, DataTable)
        if table.row_count == 0:
            return None
        row_idx = table.cursor_row
        if row_idx < 0 or row_idx >= table.row_count:
            return None
        cell_key = table.coordinate_to_cell_key(table.cursor_coordinate)
        return str(cell_key.row_key.value) if cell_key.row_key.value is not None else None

    # --- Navigation, Mouse Focus, & Widget Events ---

    def _pane_for_widget(self, widget: object) -> PaneName | None:
        node = widget
        while node is not None:
            node_id = getattr(node, "id", None)
            if node_id == "pane-status":
                return "status"
            if node_id == "pane-sources":
                return "sources"
            if node_id == "pane-mentions":
                return "mentions"
            if node_id == "pane-quarantine":
                return "quarantine"
            node = getattr(node, "parent", None)
        return None

    def on_descendant_focus(self, event: events.DescendantFocus) -> None:
        pane = self._pane_for_widget(event.widget)
        if pane is not None and pane != self._active_pane:
            self._set_active_pane(pane, focus_widget=False)

    def on_click(self, event: events.Click) -> None:
        pane = self._pane_for_widget(event.widget)
        if pane is None:
            return
        # Allow Inputs, Selects, and Buttons inside #pane-mentions to keep their own focus.
        if isinstance(event.widget, (Input, Select, Button)):
            if pane != self._active_pane:
                self._set_active_pane(pane, focus_widget=False)
            return
        self._set_active_pane(pane, focus_widget=True)

    def action_focus_pane(self, pane_name: str) -> None:
        if pane_name not in ("status", "sources", "mentions", "quarantine"):
            return
        target: PaneName = pane_name  # type: ignore[assignment]
        self._set_active_pane(target, focus_widget=True)

    def action_paste_clipboard(self) -> None:
        """Paste first line from OS clipboard (or in-app fallback) into the focused Input."""
        focused = self.focused
        if not isinstance(focused, Input):
            return
        raw = self._clipboard_reader()
        text = raw if raw else self.clipboard
        if not text:
            return
        lines = text.splitlines()
        pasted = lines[0] if lines else ""
        if not pasted:
            return
        start, end = focused.selection
        focused.replace(pasted, start, end)

    def action_unfocus_input(self) -> None:
        """Escape focus traps or cancel an active worker when no modal/input is focused."""
        if len(self.screen_stack) != 1:
            return
        focused = self.focused
        if isinstance(focused, Select) and focused.expanded:
            focused.expanded = False
            return
        if isinstance(focused, (Input, Select)):
            self._set_active_pane("mentions", focus_widget=True)
            return
        if self._active_cancel_token is not None:
            self.action_cancel_active_job()

    def _begin_active_job(self, label: str) -> CancellationToken:
        if self._progress_timer is not None:
            self._progress_timer.stop()
            self._progress_timer = None
        if self._mentions_search_timer is not None:
            self._mentions_search_timer.stop()
            self._mentions_search_timer = None
        self._mentions_search_gen += 1
        token = CancellationToken()
        self._active_cancel_token = token
        self._active_job_label = label
        self._active_job_started_at = time.monotonic()
        self._progress_timer = self.set_interval(1.0, self._tick_active_job_progress)
        self._tick_active_job_progress()
        self.refresh_bindings()
        return token

    def _tick_active_job_progress(self) -> None:
        if (
            not self.is_running
            or self._active_cancel_token is None
            or self._active_job_label is None
            or self._active_job_started_at is None
        ):
            return
        elapsed = max(0, int(time.monotonic() - self._active_job_started_at))
        if self._active_cancel_token.is_cancelled:
            text = f"Cancelling: {self._active_job_label} ({elapsed}s)..."
        else:
            text = f"Working: {self._active_job_label} ({elapsed}s) — Ctrl+X to cancel"
        self.query_one("#activity-tip", Static).update(text)

    def _end_active_job(self, token: CancellationToken) -> None:
        if self._active_cancel_token is not token:
            return
        if self._progress_timer is not None:
            self._progress_timer.stop()
            self._progress_timer = None
        if self._mentions_search_timer is not None:
            self._mentions_search_timer.stop()
            self._mentions_search_timer = None
        self._mentions_search_gen += 1
        self._active_cancel_token = None
        self._active_job_label = None
        self._active_job_started_at = None
        if self.is_running:
            self.query_one("#activity-tip", Static).update(_PANE_TIPS[self._active_pane])
            self.refresh_bindings()

    def _end_active_job_from_thread(self, token: CancellationToken) -> None:
        try:
            self.call_from_thread(self._end_active_job, token)
        except Exception:
            return

    def action_cancel_active_job(self) -> None:
        if self._active_cancel_token is None:
            return
        self._active_cancel_token.cancel()
        self._tick_active_job_progress()

    def _on_job_cancelled(self) -> None:
        self._refresh_all_panels()
        self._notify_safe("Cancelled active job.", severity="warning")

    def action_focus_search(self) -> None:
        self._set_active_pane("mentions", focus_widget=False)
        self.query_one("#mentions-search", Input).focus()

    def action_clear_filters(self) -> None:
        search_input = self.query_one("#mentions-search", Input)
        source_select = self.query_one("#mentions-source-select", Select)
        tag_select = self.query_one("#mentions-tag-select", Select)
        self._syncing_filters = True
        try:
            with search_input.prevent(Input.Changed):
                search_input.value = ""
            with source_select.prevent(Select.Changed):
                source_select.value = _ALL_FILTER
            with tag_select.prevent(Select.Changed):
                tag_select.value = _ALL_FILTER
        finally:
            self._syncing_filters = False
        self._refresh_mentions_panel()
        self._append_activity("info", "cleared mention filters")
        self._set_active_pane("mentions", focus_widget=True)

    @on(Button.Pressed, "#btn-clear-filters")
    def _on_clear_filters_clicked(self) -> None:
        self.action_clear_filters()

    @on(Input.Changed, "#mentions-search")
    def _on_mentions_search_changed(self) -> None:
        if self._syncing_filters:
            return
        self._cancel_pending_mentions_search()
        self._mentions_search_timer = self.set_timer(0.15, self._dispatch_mentions_search)

    @on(Input.Submitted, "#mentions-search")
    def _on_mentions_search_submitted(self) -> None:
        if self._syncing_filters:
            return
        self._cancel_pending_mentions_search()
        self._dispatch_mentions_search()

    @on(Select.Changed, "#mentions-source-select")
    @on(Select.Changed, "#mentions-tag-select")
    def _on_mentions_dropdown_changed(self) -> None:
        if self._syncing_filters:
            return
        self._refresh_mentions_panel()

    @on(DataTable.RowHighlighted, "#sources-table")
    def _on_source_row_highlighted(self, event: DataTable.RowHighlighted) -> None:
        table = self.query_one("#sources-table", DataTable)
        self.query_one("#pane-sources", Vertical).border_subtitle = _counter_subtitle(
            event.cursor_row, table.row_count
        )
        if self._active_pane == "sources":
            self._render_source_inspector()

    def _filter_mentions_to_source(self, source_id: str) -> None:
        source_select = self.query_one("#mentions-source-select", Select)
        valid_values = {val for _, val in self._last_source_options}
        if source_id in valid_values:
            self._syncing_filters = True
            try:
                with source_select.prevent(Select.Changed):
                    source_select.value = source_id
            finally:
                self._syncing_filters = False
            self._refresh_mentions_panel()
            self._append_activity("info", f"filtered mentions to source '{source_id}'")
            self._set_active_pane("mentions", focus_widget=True)

    def action_filter_selected_source(self) -> None:
        source_id = self._selected_row_key("#sources-table")
        if source_id is None:
            self._notify_safe("No source selected to filter.", severity="warning")
            return
        self._filter_mentions_to_source(source_id)

    @on(DataTable.RowSelected, "#sources-table")
    def _on_source_row_selected(self, event: DataTable.RowSelected) -> None:
        source_id = str(event.row_key.value) if event.row_key.value is not None else ""
        if not source_id:
            return
        self._filter_mentions_to_source(source_id)

    @on(DataTable.RowHighlighted, "#mentions-table")
    @on(DataTable.RowSelected, "#mentions-table")
    def _on_mention_row_active(
        self,
        event: DataTable.RowHighlighted | DataTable.RowSelected,
    ) -> None:
        table = self.query_one("#mentions-table", DataTable)
        self.query_one("#pane-mentions", Vertical).border_subtitle = _counter_subtitle(
            event.cursor_row, table.row_count
        )
        if self._active_pane == "mentions":
            self._render_mention_inspector()

    @on(DataTable.RowHighlighted, "#quarantine-table")
    @on(DataTable.RowSelected, "#quarantine-table")
    def _on_quarantine_row_active(
        self,
        event: DataTable.RowHighlighted | DataTable.RowSelected,
    ) -> None:
        table = self.query_one("#quarantine-table", DataTable)
        self.query_one("#pane-quarantine", Vertical).border_subtitle = _counter_subtitle(
            event.cursor_row, table.row_count
        )
        if self._active_pane == "quarantine":
            self._render_quarantine_inspector()

    # --- Actions & Non-Blocking Worker Threads ---

    def action_reload_config(self) -> None:
        try:
            load_dotenv_if_present(self._config_path)
            new_config = load_app_config(self._config_path, environ=self._environ)
        except Exception as exc:
            self._notify_safe(
                f"Failed to reload config: {type(exc).__name__}: {exc}",
                severity="error",
            )
            return

        db_changed = new_config.database_url != self._config.database_url
        self._config = new_config
        if db_changed or self._db is None:
            try:
                self._open_db_container()
            except Exception as exc:
                self._notify_safe(
                    f"Database reconnect failed: {type(exc).__name__}: {exc}",
                    severity="error",
                )
                return

        self._refresh_all_panels()
        self._append_activity(
            "ok",
            f"reloaded {self._config_path.name} "
            f"({len(self._config.sources)} sources, backend={self._backend_label()})",
        )
        self.recent_notifications.append(f"Reloaded {self._config_path.name}")
        self.notify(f"Reloaded {self._config_path.name}", markup=False)

    def action_configure_llm(self) -> None:
        env_path = self._config_path.resolve().parent / ".env"
        existing_key = self._environ.get("FARAMIR_LLM_API_KEY", "").strip() or None
        raw_max_tokens = self._environ.get("FARAMIR_LLM_MAX_TOKENS", "").strip()
        current_max_tokens: int | None = None
        if raw_max_tokens:
            with contextlib.suppress(ValueError):
                parsed = int(raw_max_tokens)
                if 512 <= parsed <= 32768:
                    current_max_tokens = parsed
        current_disable_thinking = self._environ.get(
            "FARAMIR_LLM_DISABLE_THINKING", ""
        ).strip().lower() in {"1", "true", "yes"}
        modal = LlmSettingsModal(
            env_path=env_path,
            current_base_url=self._environ.get("FARAMIR_LLM_BASE_URL", ""),
            current_model=self._environ.get("FARAMIR_LLM_MODEL", ""),
            has_api_key=bool(existing_key),
            existing_api_key=existing_key,
            probe_fn=self._probe_fn,
            current_max_tokens=current_max_tokens,
            current_disable_thinking=current_disable_thinking,
            list_models_fn=self._list_models_fn,
            inherited_os_env=self._inherited_os_env,
        )
        self.push_screen(modal, callback=self._on_llm_settings_dismissed)

    def _on_llm_settings_dismissed(self, result: LlmSettingsResult | None) -> None:
        if result is None:
            return
        if result.cleared:
            for key in (
                "FARAMIR_LLM_BASE_URL",
                "FARAMIR_LLM_MODEL",
                "FARAMIR_LLM_API_KEY",
                "FARAMIR_LLM_MAX_TOKENS",
                "FARAMIR_LLM_DISABLE_THINKING",
            ):
                self._environ.pop(key, None)
                if self._owns_process_env:
                    os.environ.pop(key, None)
            msg = "Cleared BYOK LLM settings (memory-only healing active)."
            self._append_activity("info", msg)
            self.recent_notifications.append(msg)
            self.notify(msg, markup=False)
            self._refresh_inspector_for_active_pane()
            return

        self._environ["FARAMIR_LLM_BASE_URL"] = result.base_url
        self._environ["FARAMIR_LLM_MODEL"] = result.model
        if self._owns_process_env:
            os.environ["FARAMIR_LLM_BASE_URL"] = result.base_url
            os.environ["FARAMIR_LLM_MODEL"] = result.model
        if not result.keep_existing_key:
            if result.api_key:
                self._environ["FARAMIR_LLM_API_KEY"] = result.api_key
                if self._owns_process_env:
                    os.environ["FARAMIR_LLM_API_KEY"] = result.api_key
            else:
                self._environ.pop("FARAMIR_LLM_API_KEY", None)
                if self._owns_process_env:
                    os.environ.pop("FARAMIR_LLM_API_KEY", None)
        if result.max_tokens is not None:
            self._environ["FARAMIR_LLM_MAX_TOKENS"] = str(result.max_tokens)
            if self._owns_process_env:
                os.environ["FARAMIR_LLM_MAX_TOKENS"] = str(result.max_tokens)
        else:
            self._environ.pop("FARAMIR_LLM_MAX_TOKENS", None)
            if self._owns_process_env:
                os.environ.pop("FARAMIR_LLM_MAX_TOKENS", None)
        if result.disable_thinking:
            self._environ["FARAMIR_LLM_DISABLE_THINKING"] = "1"
            if self._owns_process_env:
                os.environ["FARAMIR_LLM_DISABLE_THINKING"] = "1"
        else:
            self._environ.pop("FARAMIR_LLM_DISABLE_THINKING", None)
            if self._owns_process_env:
                os.environ.pop("FARAMIR_LLM_DISABLE_THINKING", None)

        has_key = bool(self._environ.get("FARAMIR_LLM_API_KEY", "").strip())
        msg = (
            f"Saved BYOK LLM settings (model={result.model}, "
            f"key={'set' if has_key else 'unset'})."
        )
        self._append_activity("ok", msg)
        self.recent_notifications.append(msg)
        self.notify(msg, markup=False)
        self._refresh_inspector_for_active_pane()

    def action_edit_config(self) -> None:
        editor = (self._environ.get("VISUAL") or self._environ.get("EDITOR") or "").strip()
        if not editor:
            self._notify_safe(
                f"Config path: {self._config_path.resolve()} (set $EDITOR to edit inline)"
            )
            return
        command = shlex.split(editor, posix=(os.name != "nt"))
        if not command:
            self._notify_safe(
                f"Config path: {self._config_path.resolve()} (set $EDITOR to edit inline)"
            )
            return
        try:
            with self.suspend():
                subprocess.run([*command, str(self._config_path)], check=False)
        except Exception as exc:
            self._notify_safe(
                f"Failed to launch editor: {type(exc).__name__}: {exc}",
                severity="error",
            )
            return
        self.action_reload_config()

    def action_add_source(self) -> None:
        existing_ids = tuple(src.source_id for src in self._config.sources)
        modal = AddSourceModal(
            config_path=self._config_path,
            existing_source_ids=existing_ids,
            user_agent=self._config.user_agent,
            default_rate_limit_seconds=self._config.default_rate_limit_seconds,
            discovery_factory=self._discovery_factory,
            environ=self._environ,
        )
        self.push_screen(modal, callback=self._on_add_source_dismissed)

    def _on_add_source_dismissed(self, saved: bool | None) -> None:
        if saved:
            self.action_reload_config()

    def action_remove_selected(self) -> None:
        source_id = self._selected_row_key("#sources-table")
        if source_id is None:
            self._notify_safe("No source selected to remove.", severity="warning")
            return
        self.push_screen(
            ConfirmRemoveModal(source_id=source_id),
            callback=lambda confirmed: self._on_remove_confirmed(source_id, confirmed),
        )

    def _on_remove_confirmed(self, source_id: str, confirmed: bool | None) -> None:
        if not confirmed:
            return
        self._remove_source_worker(source_id)

    @work(thread=True, exclusive=True, group="remove-source")
    def _remove_source_worker(self, source_id: str) -> None:
        try:
            remove_source_from_config(config_path=self._config_path, source_id=source_id)
        except Exception as exc:
            self.call_from_thread(
                self._notify_safe,
                f"Remove failed: {type(exc).__name__}: {exc}",
                severity="error",
            )
            return
        self.call_from_thread(self._after_source_removed, source_id)

    def _after_source_removed(self, source_id: str) -> None:
        try:
            load_dotenv_if_present(self._config_path)
            self._config = load_app_config(self._config_path, environ=self._environ)
        except Exception as exc:
            self._notify_safe(
                f"Removed '{source_id}', but reload failed: {type(exc).__name__}: {exc}",
                severity="warning",
            )
            return
        self._refresh_all_panels()
        msg = f"Removed source '{source_id}' from {self._config_path.name}"
        self._append_activity("ok", msg)
        self.recent_notifications.append(msg)
        self.notify(msg, markup=False)

    def action_export_mentions(self) -> None:
        default_path = self._config_path.parent / "mentions_export.jsonl"
        modal = ExportMentionsModal(
            mentions=self._current_mentions,
            default_path=default_path,
        )
        self.push_screen(modal, callback=self._on_export_dismissed)

    def _on_export_dismissed(self, exported: bool | None) -> None:
        if exported:
            self._append_activity(
                "ok",
                f"exported {len(self._current_mentions)} filtered mention(s)",
            )

    def action_compile_studio(self) -> None:
        if self._db is None:
            self._notify_safe("Database connection is not open.", severity="error")
            return
        modal = CompileStudioModal(
            mention_repo=self._db.mention_repo,
            config_path=self._config_path,
            configured_source_ids=tuple(src.source_id for src in self._config.sources),
            change_repo=self._db.change_repo,
            run_repo=self._db.run_repo,
        )
        self.push_screen(modal, callback=self._on_compile_dismissed)

    def action_view_changes(self) -> None:
        if self._db is None:
            self._notify_safe("Database connection is not open.", severity="error")
            return
        if self._db.change_repo is None:
            self._notify_safe("Change tracking repository is not configured.", severity="warning")
            return
        selected_source = (
            self._selected_row_key("#sources-table")
            if self._active_pane == "sources"
            else None
        )
        try:
            events = tuple(
                self._db.change_repo.list_changes(
                    source_id=selected_source,
                    limit=100,
                )
            )
        except Exception as exc:
            self._notify_safe(
                f"Failed to load change events: {type(exc).__name__}: {exc}",
                severity="error",
            )
            return
        self.push_screen(ChangesModal(events=events, source_id=selected_source))

    def action_rollback_selector(self) -> None:
        if self._db is None:
            self._notify_safe("Database connection is not open.", severity="error")
            return
        source_id = self._selected_row_key("#sources-table")
        if source_id is None:
            self._notify_safe("No source selected to roll back.", severity="warning")
            return
        self._rollback_selector_worker(source_id)

    @work(thread=True, exclusive=True, group="rollback-selector")
    def _rollback_selector_worker(self, source_id: str) -> None:
        if self._db is None:
            return
        try:
            result = rollback_source_selector(self._db.selector_repo, source_id)
        except ValueError as exc:
            self.call_from_thread(
                self._notify_safe,
                f"Rollback skipped: {exc}",
                severity="warning",
            )
            return
        except Exception as exc:
            self.call_from_thread(
                self._notify_safe,
                f"Rollback failed: {type(exc).__name__}: {exc}",
                severity="error",
            )
            return
        self.call_from_thread(self._after_selector_rolled_back, result)

    def _after_selector_rolled_back(self, result: SelectorRollbackResult) -> None:
        self._refresh_all_panels()
        msg = (
            f"Rolled back selector for '{result.source_id}': "
            f"{result.previous_version} ({result.previous_origin.value}) -> "
            f"{result.restored_version} ({result.restored_origin.value})"
        )
        self._append_activity("ok", msg)
        self.recent_notifications.append(msg)
        self.notify(msg, markup=False)

    def _on_compile_dismissed(self, result: CompileResult | None) -> None:
        if result is not None:
            w, u, s = result.notes_written, result.notes_unchanged, result.notes_skipped_unmanaged
            extra = (
                f", written={w}, unchanged={u}, skipped={s}"
                if result.format == CompileFormat.OBSIDIAN_VAULT
                else ""
            )
            self._append_activity(
                "ok",
                f"compiled {result.row_count} row(s) ({result.format.value}{extra}) "
                f"-> {result.output_path}",
            )

    def action_cycle_auto_heal(self) -> None:
        source_id = self._selected_row_key("#sources-table")
        if source_id is None:
            self._notify_safe("No source selected.", severity="warning")
            return
        target = next((s for s in self._config.sources if s.source_id == source_id), None)
        if target is None:
            self._notify_safe(f"Unknown source: {source_id}", severity="error")
            return
        cycle = (AutoHealMode.OFF, AutoHealMode.DETERMINISTIC, AutoHealMode.FULL)
        next_mode = cycle[(cycle.index(target.auto_heal) + 1) % len(cycle)]
        self._update_auto_heal_worker(source_id, next_mode)

    @work(thread=True, exclusive=True, group="update-auto-heal")
    def _update_auto_heal_worker(self, source_id: str, next_mode: AutoHealMode) -> None:
        try:
            update_source_auto_heal_in_config(self._config_path, source_id, next_mode)
        except Exception as exc:
            self.call_from_thread(
                self._notify_safe,
                f"Auto-heal update failed: {type(exc).__name__}: {exc}",
                severity="error",
            )
            return
        self.call_from_thread(self._after_auto_heal_updated, source_id, next_mode)

    def _after_auto_heal_updated(self, source_id: str, next_mode: AutoHealMode) -> None:
        try:
            load_dotenv_if_present(self._config_path)
            self._config = load_app_config(self._config_path, environ=self._environ)
        except Exception as exc:
            self._notify_safe(
                f"Updated auto_heal for '{source_id}', but reload failed: "
                f"{type(exc).__name__}: {exc}",
                severity="warning",
            )
            return
        self._refresh_all_panels()
        msg = f"Auto-heal for '{source_id}' set to {next_mode.value}"
        self._append_activity("ok", msg)
        self.recent_notifications.append(msg)
        self.notify(msg, markup=False)

    def action_run_selected(self) -> None:
        source_id = self._selected_row_key("#sources-table")
        if source_id is None:
            self._notify_safe("No source selected.", severity="warning")
            return
        target = next((s for s in self._config.sources if s.source_id == source_id), None)
        if target is None:
            self._notify_safe(f"Unknown source: {source_id}", severity="error")
            return
        self._notify_safe(f"Starting deterministic scrape for {target.source_id}...")
        token = self._begin_active_job(f"scraping {target.source_id}")
        self._run_sources_worker((target,), token)

    def action_run_all(self) -> None:
        if not self._config.sources:
            self._notify_safe("No sources configured.", severity="warning")
            return
        total = len(self._config.sources)
        eff_conc = min(self._config.max_concurrency, total)
        conc_suffix = f" (concurrency={eff_conc})" if eff_conc > 1 else ""
        self._notify_safe(f"Running {total} configured source(s){conc_suffix}...")
        token = self._begin_active_job(f"scraping {total} sources{conc_suffix}")
        self._run_sources_worker(None, token)

    @staticmethod
    def _format_run_activity_line(
        run: ScrapeRun,
        *,
        progress_prefix: str = "",
    ) -> tuple[LogLevel, str]:
        lvl: LogLevel = "ok" if run.status.value == "succeeded" else "warn"
        ah_suffix = ""
        if run.run_meta.get("auto_heal_mode"):
            ah_status = run.run_meta.get("auto_heal_status") or "unknown"
            ah_rec = run.run_meta.get("auto_heal_items_recovered", 0)
            ah_suffix = f" auto_heal={ah_status} recovered={ah_rec}"
        line = (
            f"{progress_prefix}{run.source_id}: status={run.status.value} "
            f"fetched={run.items_fetched} upserted={run.items_upserted} "
            f"deduped={run.items_deduped} dropped={run.items_dropped}{ah_suffix}"
        )
        return lvl, line

    @work(thread=True, exclusive=True, group="scrape")
    def _run_sources_worker(
        self,
        targets: tuple[SourceConfig, ...] | None,
        cancel_token: CancellationToken,
    ) -> None:
        streamed_progress = False
        try:
            with self._container_factory(
                self._config,
                include_healing=False,
                enable_llm=False,
                environ=self._environ,
                cancel_token=cancel_token,
                memory_dir=self._config_path.resolve().parent / "memory",
                config_dir=self._config_path.resolve().parent,
            ) as container:
                ensure_migrations_applied(container.pool)
                runs: tuple[ScrapeRun, ...]
                if targets is not None and len(targets) == 1:
                    runs = (
                        run_single_source(
                            container,
                            targets[0],
                            cancel_token=cancel_token,
                            environ=self._environ,
                        ),
                    )
                else:
                    enabled_count = sum(
                        1 for src in self._config.sources if bool(getattr(src, "enabled", True))
                    )
                    effective_concurrency = (
                        min(self._config.max_concurrency, enabled_count)
                        if enabled_count > 1
                        else 1
                    )
                    progress_lock = threading.Lock()
                    completed = 0
                    streamed_progress = enabled_count > 1

                    def _on_source_complete(run: ScrapeRun) -> None:
                        nonlocal completed
                        with progress_lock:
                            completed += 1
                            prefix = f"[{completed}/{enabled_count}] "
                            lvl, msg = self._format_run_activity_line(
                                run,
                                progress_prefix=prefix,
                            )
                            with contextlib.suppress(Exception):
                                self.call_from_thread(self._append_activity, lvl, msg)

                    worker_factory = (
                        self._container_factory
                        if self._container_factory is not build_container
                        else None
                    )
                    runs = run_configured_sources(
                        container,
                        concurrency=effective_concurrency,
                        browser_concurrency=self._config.max_browser_concurrency,
                        cancel_token=cancel_token,
                        environ=self._environ,
                        on_source_complete=_on_source_complete if streamed_progress else None,
                        worker_container_factory=worker_factory,
                    )
        except JobCancelledError:
            self.call_from_thread(self._on_job_cancelled)
            return
        except Exception as exc:
            self.call_from_thread(
                self._notify_safe,
                f"Run failed: {type(exc).__name__}: {exc}",
                severity="error",
            )
            return
        finally:
            self._end_active_job_from_thread(cancel_token)

        self.call_from_thread(
            self._after_runs_completed,
            runs,
            already_logged=streamed_progress,
        )

    def _after_runs_completed(
        self,
        runs: tuple[ScrapeRun, ...],
        *,
        already_logged: bool = False,
    ) -> None:
        self._refresh_all_panels()
        if not already_logged:
            for run in runs:
                lvl, msg = self._format_run_activity_line(run)
                self._append_activity(lvl, msg)
        total_upserted = sum(run.items_upserted for run in runs)
        summary = f"Completed {len(runs)} run(s), upserted {total_upserted}"
        self.recent_notifications.append(summary)
        self.notify(summary, markup=False)

    def action_heal_selected(self) -> None:
        row_key = self._selected_row_key("#quarantine-table")
        batch = self._quarantine_by_row.get(row_key) if row_key is not None else None
        if batch is None:
            self._notify_safe("No pending quarantined batch selected.", severity="warning")
            return
        target = next((s for s in self._config.sources if s.source_id == batch.source_id), None)
        if target is None:
            self._notify_safe(
                f"Source '{batch.source_id}' is not present in config.yaml.",
                severity="warning",
            )
            return
        self._notify_safe(f"Attempting self-healing for {batch.source_id}...")
        token = self._begin_active_job(f"healing {batch.source_id}")
        self._heal_batch_worker(batch, target, token)

    @work(thread=True, exclusive=True, group="heal")
    def _heal_batch_worker(
        self,
        batch: QuarantinedBatch,
        source: SourceConfig,
        cancel_token: CancellationToken,
    ) -> None:
        has_llm_env = bool(
            self._environ.get("FARAMIR_LLM_BASE_URL", "").strip()
            and self._environ.get("FARAMIR_LLM_MODEL", "").strip()
        )
        fixtures_root = resolve_default_fixtures_dir(self._environ)
        try:
            with self._container_factory(
                self._config,
                include_healing=True,
                enable_llm=has_llm_env,
                environ=self._environ,
                cancel_token=cancel_token,
                memory_dir=self._config_path.resolve().parent / "memory",
                config_dir=self._config_path.resolve().parent,
            ) as container:
                if container.healing_engine is None:
                    raise RuntimeError("Healing engine is not configured on container.")
                seed_source_selectors(container, source_ids={source.source_id})
                active_record = container.selector_repo.get_active(batch.source_id)
                if active_record is None:
                    self.call_from_thread(
                        self._notify_safe,
                        f"No active selector found for {batch.source_id}.",
                        severity="warning",
                    )
                    return

                connector = container.registry.create(source.connector_type, container.fetcher)
                contract = resolve_source_contract(
                    source,
                    container.registry,
                    base_dir=container.config_dir or self._config_path.resolve().parent,
                )
                fixture_cases, source_verification = build_healing_verification_inputs(
                    container,
                    source,
                    fixtures_root,
                    contract=contract,
                )
                outcome = container.healing_engine.heal_batch(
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

                replayed_upserted = 0
                replay_status: str | None = None
                replay_message: str | None = None
                if outcome.activated_record is not None and container.replayer is not None:
                    repaired_spec = parse_selector_yaml(outcome.activated_record.spec_yaml)
                    repaired_version = format_selector_version(outcome.activated_record)
                    replay_outcome = container.replayer.replay_batch(
                        batch=batch.model_copy(update={"status": QuarantineStatus.HEALED}),
                        parser=connector.parser,
                        source=source,
                        selector_config=repaired_spec,
                        contract=contract,
                        selector_version=repaired_version,
                    )
                    replayed_upserted = replay_outcome.items_upserted
                    replay_status = replay_outcome.status
                    replay_message = replay_outcome.message
        except JobCancelledError:
            self.call_from_thread(self._on_job_cancelled)
            return
        except Exception as exc:
            self.call_from_thread(
                self._notify_safe,
                f"Healing failed: {type(exc).__name__}: {exc}",
                severity="error",
            )
            return
        finally:
            self._end_active_job_from_thread(cancel_token)

        severity: SeverityLevel = "information"
        if outcome.status in {"healed_from_memory", "healed_by_structural", "healed_by_llm"}:
            if replay_status == "listing_stage_requires_live_crawl":
                hint = (
                    replay_message
                    or "listing links verified; run a live scrape to fetch detail pages."
                )
                message = f"{outcome.status}: {batch.source_id} ({hint})"
            else:
                message = (
                    f"{outcome.status}: {batch.source_id} "
                    f"(replayed {replayed_upserted} mention(s))."
                )
        elif outcome.status == "skipped_interstitial":
            severity = "warning"
            message = (
                f"skipped_interstitial: {batch.source_id} hit a bot/challenge/login wall; "
                "active selector left untouched."
            )
        elif outcome.diagnostic is not None:
            severity = "error" if outcome.diagnostic.permanent else "warning"
            message = f"{batch.source_id}: {outcome.diagnostic.action_hint}"
        elif not has_llm_env:
            severity = "warning"
            message = (
                f"Selector memory did not heal {batch.source_id} ({outcome.status}). "
                "Set FARAMIR_LLM_BASE_URL and FARAMIR_LLM_MODEL to enable BYOK LLM repair."
            )
        else:
            severity = "warning"
            detail = f" — {outcome.errors[0]}" if outcome.errors else ""
            message = (
                f"{outcome.status}: {batch.source_id} "
                f"(attempts={outcome.attempts_used}){detail}"
            )

        self.call_from_thread(self._refresh_all_panels)
        self.call_from_thread(self._notify_safe, message, severity=severity)


def run_tui(config_path: Path, config: AppConfig) -> None:
    """Run the interactive Faramir TUI and guarantee logging/DB teardown."""
    tui_app = FaramirTuiApp(config_path=config_path, config=config)
    try:
        tui_app.run()
    finally:
        tui_app._log_silencer.restore()
        tui_app._close_db_container()
