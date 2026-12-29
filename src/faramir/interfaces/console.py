from __future__ import annotations

import os
import sys
import threading
from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, field
from typing import IO, Any, TextIO

import typer
from rich import box
from rich.console import Console
from rich.markup import escape
from rich.panel import Panel
from rich.table import Table

from faramir.connectors.discovery import DiscoveryPreview
from faramir.domain.changes import ChangeEvent, ChangeEventType
from faramir.domain.compile import CompiledDataset
from faramir.domain.memory import SitePlaybook
from faramir.domain.models import Mention, ScrapeRun
from faramir.harness.fixture_runner import FixtureCaseResult
from faramir.infrastructure.llm.llm_guard import LlmGuardSnapshot
from faramir.interfaces.doctor import DoctorReport
from faramir.interfaces.self_manage import (
    CommandExecutionPlan,
    UpdateCheckResult,
    WorkspacePurgePlan,
)

_CONSOLE_LOCK = threading.Lock()

_STATUS_STYLES: dict[str, str] = {
    "succeeded": "bold green",
    "running": "cyan",
    "blocked_by_policy": "yellow",
    "needs_paid_api": "yellow",
    "quarantined": "bold red",
    "failed": "bold red",
    "never": "dim",
}


@dataclass(frozen=True)
class SourceStatusRow:
    """Presentation model for one row in the `faramir status` dashboard."""

    source_id: str
    connector: str
    last_status: str
    last_run: str
    mentions: int
    active_selector: str
    pending_quarantine: int
    items_fetched: int | None = None
    baseline_ratio: float | None = None
    baseline_run_count: int = 0
    field_fill_rates: Mapping[str, float] = field(default_factory=dict)
    selector_origin: str | None = None
    recent_changes_24h: int = 0
    dropped_reasons: Mapping[str, int] = field(default_factory=dict)
    near_duplicates_clustered: int = 0
    http_not_modified: int = 0


def _format_items_baseline(row: SourceStatusRow) -> str:
    if row.items_fetched is None:
        return "-"
    if row.http_not_modified > 0 and row.items_fetched == 0:
        return "0 (304)"
    if row.baseline_ratio is not None:
        return f"{row.items_fetched} ({row.baseline_ratio:.1f}x)"
    return f"{row.items_fetched} (new)"


def _format_fill_rates(
    rates: Mapping[str, float],
    *,
    max_fields: int = 4,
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


def _format_dropped_reasons(reasons: Mapping[str, int]) -> str:
    if not reasons:
        return ""
    return ",".join(f"{key}:{val}" for key, val in sorted(reasons.items()))


def is_rich_enabled(
    *,
    plain: bool = False,
    environ: Mapping[str, str] | None = None,
    is_tty: bool | None = None,
) -> bool:
    """Return True only when Rich output is permitted by flags, NO_COLOR, and TTY."""
    if plain:
        return False
    env = os.environ if environ is None else environ
    if env.get("NO_COLOR"):
        return False
    tty = sys.stdout.isatty() if is_tty is None else is_tty
    return bool(tty)


def build_console(
    *,
    stderr: bool = False,
    plain: bool = False,
    file: IO[str] | None = None,
) -> Console:
    """Build a Windows-safe Rich Console respecting plain/NO_COLOR/TTY settings."""
    enabled = is_rich_enabled(plain=plain)
    return Console(
        stderr=stderr,
        safe_box=True,
        no_color=not enabled,
        highlight=False,
        file=file,
    )


@contextmanager
def status_spinner(message: str, *, enabled: bool) -> Iterator[None]:
    """Run a transient ASCII-safe stderr spinner only when Rich mode is active."""
    if not enabled:
        yield
        return
    err_console = Console(stderr=True, safe_box=True)
    with err_console.status(message, spinner="line"):
        yield


def _format_status_badge(status: str) -> str:
    style = _STATUS_STYLES.get(status, "white")
    return f"[{style}]{escape(status)}[/{style}]"


def _truncate_excerpt(text: str, max_length: int = 100) -> str:
    collapsed = " ".join(text.split())
    if not collapsed:
        return "-"
    if len(collapsed) <= max_length:
        return collapsed
    if max_length <= 3:
        return collapsed[:max_length]
    return f"{collapsed[: max_length - 3].rstrip()}..."


def _resolve_rich_console(console: Console | None) -> Console:
    if console is not None:
        return console
    return Console(safe_box=True, no_color=False, highlight=False)


def _print(out: Console, *objects: object, **kwargs: Any) -> None:
    """Print via Rich Console with automatic ReprHighlighter disabled by default."""
    kwargs.setdefault("highlight", False)
    out.print(*objects, **kwargs)


def safe_echo(message: str, *, err: bool = False, nl: bool = True) -> None:
    """Thread-safe, CP1252-safe console echo helper for concurrent workers."""
    stream = sys.stderr if err else sys.stdout
    with _CONSOLE_LOCK:
        typer.echo(_sanitize_for_stream(message, stream), err=err, nl=nl)


def render_runs_summary(
    runs: Sequence[ScrapeRun],
    *,
    rich_enabled: bool = False,
    console: Console | None = None,
) -> None:
    """Render `faramir run` outcomes as exact plain text or a Rich table."""
    with _CONSOLE_LOCK:
        if not rich_enabled:
            for scrape_run in runs:
                typer.echo(
                    f"{scrape_run.source_id}: status={scrape_run.status.value} "
                    f"fetched={scrape_run.items_fetched} upserted={scrape_run.items_upserted} "
                    f"deduped={scrape_run.items_deduped} dropped={scrape_run.items_dropped}"
                )
            return

        table = Table(title="Scrape Run Summary", box=box.ROUNDED)
        table.add_column("source_id", style="bold")
        table.add_column("status")
        table.add_column("fetched", justify="right")
        table.add_column("upserted", justify="right")
        table.add_column("deduped", justify="right")
        table.add_column("dropped", justify="right")

        for scrape_run in runs:
            table.add_row(
                escape(scrape_run.source_id),
                _format_status_badge(scrape_run.status.value),
                str(scrape_run.items_fetched),
                str(scrape_run.items_upserted),
                str(scrape_run.items_deduped),
                str(scrape_run.items_dropped),
            )
        _print(_resolve_rich_console(console), table)


def render_verify_results(
    results: Sequence[FixtureCaseResult],
    *,
    rich_enabled: bool = False,
    console: Console | None = None,
) -> None:
    """Render `faramir verify` fixture results as exact plain text or a Rich table."""
    if not rich_enabled:
        for res in results:
            label = "PASS" if res.passed else "FAIL"
            typer.echo(f"[{label}] {res.name}: items={res.item_count}")
            for err in res.errors:
                typer.echo(f"  - {err}", err=True)
        return

    table = Table(title="Connector Verification", box=box.ROUNDED)
    table.add_column("fixture", style="bold")
    table.add_column("status")
    table.add_column("items", justify="right")
    table.add_column("errors")

    for res in results:
        badge = "[bold green]PASS[/bold green]" if res.passed else "[bold red]FAIL[/bold red]"
        err_text = escape("; ".join(res.errors)) if res.errors else "-"
        table.add_row(escape(res.name), badge, str(res.item_count), err_text)
    _print(_resolve_rich_console(console), table)


def render_status_dashboard(
    rows: Sequence[SourceStatusRow],
    *,
    rich_enabled: bool = False,
    console: Console | None = None,
) -> None:
    """Render `faramir status` per-source operational dashboard with Trust Signals."""
    if not rows:
        if rich_enabled:
            _print(_resolve_rich_console(console), "No sources configured.")
        else:
            typer.echo("No sources configured.")
        return

    if not rich_enabled:
        for row in rows:
            items_text = _format_items_baseline(row)
            fill_text = _format_fill_rates(row.field_fill_rates, max_fields=6)
            origin_text = row.selector_origin or "-"
            diag_parts: list[str] = []
            if row.dropped_reasons:
                diag_parts.append(f"dropped={_format_dropped_reasons(row.dropped_reasons)}")
            if row.near_duplicates_clustered > 0:
                diag_parts.append(f"clustered={row.near_duplicates_clustered}")
            diag_suffix = f" {' '.join(diag_parts)}" if diag_parts else ""
            line = (
                f"{row.source_id}: connector={row.connector} last_status={row.last_status} "
                f"last_run={row.last_run} mentions={row.mentions} "
                f"items={items_text} fill=[{fill_text}] "
                f"active_selector={row.active_selector} origin={origin_text} "
                f"changes_24h={row.recent_changes_24h} "
                f"pending_quarantine={row.pending_quarantine}{diag_suffix}"
            )
            typer.echo(_sanitize_for_stream(line, sys.stdout))
        return

    out = _resolve_rich_console(console)
    target_stream = getattr(out, "file", sys.stdout)

    def _safe(text: str) -> str:
        return escape(_sanitize_for_stream(text, target_stream))

    table = Table(title="Faramir Source Status", box=box.ROUNDED)
    table.add_column("source_id", style="bold", overflow="fold")
    table.add_column("connector", overflow="fold")
    table.add_column("last_status", overflow="fold")
    table.add_column("last_run", overflow="fold")
    table.add_column("mentions", justify="right", overflow="fold")
    table.add_column("active_selector", min_width=9, overflow="fold")
    table.add_column("trust", overflow="fold")

    for row in rows:
        items_text = _format_items_baseline(row)
        mentions_cell = (
            f"{row.mentions}\n[dim]{_safe(items_text)}[/dim]"
            if row.items_fetched is not None
            else str(row.mentions)
        )
        selector_cell = (
            f"{_safe(row.active_selector)}\n[dim]{_safe(row.selector_origin)}[/dim]"
            if row.selector_origin
            else _safe(row.active_selector)
        )
        trust_parts: list[str] = []
        if row.pending_quarantine > 0:
            trust_parts.append(f"[bold yellow]quar:{row.pending_quarantine}[/bold yellow]")
        else:
            trust_parts.append("quar:0")
        if row.field_fill_rates:
            fill_str = _safe(_format_fill_rates(row.field_fill_rates, max_fields=3))
            trust_parts.append(f"fill:{fill_str}")
        trust_parts.append(f"chg24h:{row.recent_changes_24h}")
        if row.dropped_reasons:
            trust_parts.append(f"drop:{_safe(_format_dropped_reasons(row.dropped_reasons))}")
        if row.near_duplicates_clustered > 0:
            trust_parts.append(f"clust:{row.near_duplicates_clustered}")

        table.add_row(
            _safe(row.source_id),
            _safe(row.connector),
            _format_status_badge(_sanitize_for_stream(row.last_status, target_stream)),
            _safe(row.last_run),
            mentions_cell,
            selector_cell,
            "\n".join(trust_parts),
        )
    _print(out, table)


def render_mentions_table(
    mentions: Sequence[Mention],
    *,
    rich_enabled: bool = False,
    console: Console | None = None,
    excerpt_length: int = 100,
) -> None:
    """Render `faramir inspect` mentions as plain lines or a Rich table."""
    if not mentions:
        if rich_enabled:
            _print(_resolve_rich_console(console), "No mentions found matching the given filters.")
        else:
            typer.echo("No mentions found matching the given filters.")
        return

    if not rich_enabled:
        for mention in mentions:
            published = (
                mention.published_at.strftime("%Y-%m-%d %H:%M UTC")
                if mention.published_at is not None
                else "-"
            )
            author = mention.author_handle or "-"
            tags = ",".join(mention.tags) if mention.tags else "-"
            rating = f"{mention.rating:.1f}" if mention.rating is not None else "-"
            excerpt = _truncate_excerpt(mention.body or mention.title or "", excerpt_length)
            typer.echo(
                f"{mention.source_id} | {published} | {author} | tags={tags} | "
                f"rating={rating} | {excerpt} | {mention.canonical_url}"
            )
        return

    table = Table(title="Persisted Mentions", box=box.ROUNDED)
    table.add_column("source_id", style="bold", overflow="fold")
    table.add_column("published_at", overflow="fold")
    table.add_column("author", overflow="fold")
    table.add_column("tags", overflow="fold")
    table.add_column("rating", justify="right")
    table.add_column("excerpt", overflow="fold")
    table.add_column("url", overflow="fold")

    for mention in mentions:
        published = (
            mention.published_at.strftime("%Y-%m-%d %H:%M UTC")
            if mention.published_at is not None
            else "-"
        )
        author = mention.author_handle or "-"
        tags = ", ".join(mention.tags) if mention.tags else "-"
        rating = f"{mention.rating:.1f}" if mention.rating is not None else "-"
        excerpt = _truncate_excerpt(mention.body or mention.title or "", excerpt_length)
        table.add_row(
            escape(mention.source_id),
            escape(published),
            escape(author),
            escape(tags),
            rating,
            escape(excerpt),
            escape(mention.canonical_url),
        )
    _print(_resolve_rich_console(console), table)


_UTF_ENCODINGS: frozenset[str] = frozenset({"utf-8", "utf8", "utf-16", "utf-32"})


def _sanitize_for_stream(text: str, stream: object | None) -> str:
    """Replace unencodable characters on non-UTF streams without altering UTF-8 output."""
    encoding = getattr(stream, "encoding", None) or "utf-8"
    if encoding.lower().replace("_", "-") in _UTF_ENCODINGS:
        return text
    try:
        return text.encode(encoding, errors="replace").decode(encoding, errors="replace")
    except LookupError:
        return text.encode("ascii", errors="replace").decode("ascii", errors="replace")


def render_discovery_preview(
    preview: DiscoveryPreview,
    *,
    rich_enabled: bool = False,
    console: Console | None = None,
    excerpt_length: int = 90,
) -> None:
    """Render `faramir add` discovery preview as plain lines or a Rich table."""
    contract_label = "PASS" if preview.contract_passed else "FAIL"
    schema_summary = ", ".join(
        f"{s.label} ({s.detected_type})" for s in preview.suggested_presets
    )
    if not rich_enabled:
        def _plain(text: str) -> str:
            return _sanitize_for_stream(text, sys.stdout)

        typer.echo(
            _plain(
                f"Discovered: source_id={preview.source_id} "
                f"connector={preview.connector_type.value} "
                f"base_url={preview.base_url} contract={contract_label}"
            )
        )
        for note in preview.notes:
            typer.echo(_plain(f"Note: {note}"))
        if schema_summary:
            typer.echo(_plain(f"Detected page schemas: {schema_summary}"))
        for violation in preview.contract_violations:
            typer.echo(_plain(f"Violation: {violation}"))
        if not preview.sample_mentions:
            typer.echo("Sample mentions: none")
            return
        for mention in preview.sample_mentions:
            published = (
                mention.published_at.strftime("%Y-%m-%d %H:%M UTC")
                if mention.published_at is not None
                else "-"
            )
            author = mention.author_handle or "-"
            excerpt = _truncate_excerpt(mention.body or mention.title or "", excerpt_length)
            url = mention.canonical_url or "-"
            typer.echo(_plain(f"  - {published} | {author} | {excerpt} | {url}"))
        return

    out = _resolve_rich_console(console)
    target_stream = getattr(out, "file", sys.stdout)

    def _safe(text: str) -> str:
        return escape(_sanitize_for_stream(text, target_stream))

    badge = (
        "[bold green]PASS[/bold green]"
        if preview.contract_passed
        else "[bold yellow]FAIL[/bold yellow]"
    )
    _print(
        out,
        f"[bold]Discovered:[/bold] {_safe(preview.source_id)} "
        f"({_safe(preview.connector_type.value)}) -> {_safe(preview.base_url)} "
        f"[contract={badge}]",
    )
    for note in preview.notes:
        _print(out, f"[cyan]Note:[/cyan] {_safe(note)}")
    if schema_summary:
        _print(out, f"[cyan]Detected page schemas:[/cyan] {_safe(schema_summary)}")
    for violation in preview.contract_violations:
        _print(out, f"[yellow]Violation:[/yellow] {_safe(violation)}")

    if not preview.sample_mentions:
        _print(out, "No sample mentions extracted.")
        return

    table = Table(
        title=f"Discovery Preview: {_safe(preview.source_id)}",
        box=box.ROUNDED,
    )
    table.add_column("published_at", overflow="fold")
    table.add_column("author", overflow="fold")
    table.add_column("excerpt", overflow="fold")
    table.add_column("url", overflow="fold")
    for mention in preview.sample_mentions:
        published = (
            mention.published_at.strftime("%Y-%m-%d %H:%M UTC")
            if mention.published_at is not None
            else "-"
        )
        author = mention.author_handle or "-"
        excerpt = _truncate_excerpt(mention.body or mention.title or "", excerpt_length)
        url = mention.canonical_url or "-"
        table.add_row(
            _safe(published),
            _safe(author),
            _safe(excerpt),
            _safe(url),
        )
    _print(out, table)


def render_memory_list(
    playbooks: Sequence[SitePlaybook],
    *,
    rich_enabled: bool = False,
    console: Console | None = None,
) -> None:
    """Render `faramir memory list` playbooks as CP1252-safe plain lines or a Rich table."""
    if not playbooks:
        msg = "No site memory playbooks found."
        if rich_enabled:
            _print(_resolve_rich_console(console), msg)
        else:
            typer.echo(_sanitize_for_stream(msg, sys.stdout))
        return

    if not rich_enabled:
        for pb in playbooks:
            line = (
                f"{pb.domain}: requires_js={str(pb.requires_js).lower()} "
                f"health={pb.strategy_health} "
                f"retired={len(pb.superseded_lessons)} "
                f"verified_preset={pb.verified_preset or '-'} "
                f"last_status={pb.last_status or '-'}"
            )
            typer.echo(_sanitize_for_stream(line, sys.stdout))
        return

    out = _resolve_rich_console(console)
    target_stream = getattr(out, "file", sys.stdout)

    def _safe(text: str) -> str:
        return escape(_sanitize_for_stream(text, target_stream))

    table = Table(title="Site Scraping Memory", box=box.ROUNDED)
    table.add_column("domain", style="bold", overflow="fold")
    table.add_column("requires_js")
    table.add_column("health")
    table.add_column("retired", justify="right")
    table.add_column("verified_preset", overflow="fold")
    table.add_column("last_status", overflow="fold")
    for pb in playbooks:
        js_badge = "[bold yellow]true[/bold yellow]" if pb.requires_js else "[green]false[/green]"
        health_badge = (
            "[bold red]degraded[/bold red]"
            if pb.strategy_health == "degraded"
            else "[bold green]healthy[/bold green]"
        )
        table.add_row(
            _safe(pb.domain),
            js_badge,
            health_badge,
            str(len(pb.superseded_lessons)),
            _safe(pb.verified_preset or "-"),
            _format_status_badge(_sanitize_for_stream(pb.last_status or "never", target_stream)),
        )
    _print(out, table)


def render_memory_show(
    playbook: SitePlaybook,
    *,
    rich_enabled: bool = False,
    console: Console | None = None,
) -> None:
    """Render `faramir memory show <domain>` frontmatter summary, history, and notes."""
    verified_at = (
        playbook.last_verified_at.isoformat() if playbook.last_verified_at is not None else "-"
    )
    extra_fields = (
        ", ".join(playbook.verified_extra_fields) if playbook.verified_extra_fields else "-"
    )
    detail_selector = playbook.verified_detail_link_selector or "-"
    pagination_mode = playbook.verified_pagination_mode or "-"
    notes = playbook.operator_notes.replace("\r\n", "\n").replace("\r", "\n").strip()

    lesson_lines: list[str] = []
    for lesson in playbook.superseded_lessons:
        parts = [f"- [{lesson.status}] item={lesson.item_selector}"]
        if lesson.detail_link_selector is not None:
            parts.append(f"detail={lesson.detail_link_selector}")
        if lesson.failure_reason is not None:
            parts.append(f"reason={lesson.failure_reason}")
        ts = lesson.superseded_at or lesson.recorded_at
        if ts is not None:
            parts.append(f"at={ts.isoformat()}")
        lesson_lines.append(" ".join(parts))

    if not rich_enabled:
        lines = [
            f"domain: {playbook.domain}",
            f"requires_js: {str(playbook.requires_js).lower()}",
            f"strategy_health: {playbook.strategy_health}",
            f"consecutive_failures: {playbook.consecutive_failures}",
            f"verified_preset: {playbook.verified_preset or '-'}",
            f"verified_item_selector: {playbook.verified_item_selector or '-'}",
            f"verified_detail_link_selector: {detail_selector}",
            f"verified_pagination_mode: {pagination_mode}",
            f"verified_extra_fields: {extra_fields}",
            f"last_verified_at: {verified_at}",
            f"last_status: {playbook.last_status or '-'}",
        ]
        for line in lines:
            typer.echo(_sanitize_for_stream(line, sys.stdout))
        if lesson_lines:
            typer.echo("")
            typer.echo("Superseded / Failed Strategies:")
            for line in lesson_lines:
                typer.echo(_sanitize_for_stream(f"  {line}", sys.stdout))
        if notes:
            typer.echo("")
            typer.echo(_sanitize_for_stream(notes, sys.stdout))
        return

    out = _resolve_rich_console(console)
    target_stream = getattr(out, "file", sys.stdout)

    def _safe(text: str) -> str:
        return escape(_sanitize_for_stream(text, target_stream))

    health_badge = (
        "[bold red]degraded[/bold red]"
        if playbook.strategy_health == "degraded"
        else "[bold green]healthy[/bold green]"
    )
    _print(out, f"[bold]{_safe(playbook.domain)}[/bold]")
    _print(out, f"  requires_js: {str(playbook.requires_js).lower()}")
    _print(out, f"  strategy_health: {health_badge}")
    _print(out, f"  consecutive_failures: {playbook.consecutive_failures}")
    _print(out, f"  verified_preset: {_safe(playbook.verified_preset or '-')}")
    _print(out, f"  verified_item_selector: {_safe(playbook.verified_item_selector or '-')}")
    _print(out, f"  verified_detail_link_selector: {_safe(detail_selector)}")
    _print(out, f"  verified_pagination_mode: {_safe(pagination_mode)}")
    _print(out, f"  verified_extra_fields: {_safe(extra_fields)}")
    _print(out, f"  last_verified_at: {_safe(verified_at)}")
    status_text = _sanitize_for_stream(playbook.last_status or "never", target_stream)
    _print(out, f"  last_status: {_format_status_badge(status_text)}")
    if lesson_lines:
        _print(out, "")
        _print(out, "[bold]Superseded / Failed Strategies:[/bold]")
        for line in lesson_lines:
            _print(out, f"  {_safe(line)}")
    if notes:
        _print(out, "")
        _print(out, _safe(notes))


_DOCTOR_STATUS_BADGES: dict[str, tuple[str, str]] = {
    "pass": ("PASS", "bold green"),
    "warn": ("WARN", "bold yellow"),
    "fail": ("FAIL", "bold red"),
    "skip": ("SKIP", "dim"),
}


def render_doctor_report(
    report: DoctorReport,
    *,
    use_rich: bool = True,
    stream: TextIO | None = None,
) -> None:
    """Render `faramir doctor` report as CP1252-safe plain text or Rich table."""
    if not use_rich:
        out_stream: TextIO = stream if stream is not None else sys.stdout

        def _write_line(line: str) -> None:
            safe = _sanitize_for_stream(line, out_stream)
            if stream is not None:
                out_stream.write(f"{safe}\n")
            else:
                typer.echo(safe)

        _write_line(f"Faramir Doctor v{report.version} (Python {report.python_version})")
        _write_line(f"Config: {report.config_path} ({report.config_source})")
        for check in report.checks:
            label, _ = _DOCTOR_STATUS_BADGES.get(check.status, (check.status.upper(), "white"))
            _write_line(f"[{label}] {check.name}: {check.summary}")
            if check.remediation:
                _write_line(f"  Fix: {check.remediation}")
        return

    out = (
        Console(file=stream, safe_box=True, no_color=False, highlight=False)
        if stream is not None
        else _resolve_rich_console(None)
    )
    target_stream = getattr(out, "file", sys.stdout)

    def _safe(text: str) -> str:
        return escape(_sanitize_for_stream(text, target_stream))

    _print(
        out,
        f"[bold]Faramir Doctor[/bold] v{_safe(report.version)} "
        f"(Python {_safe(report.python_version)})",
    )
    _print(
        out,
        f"[dim]Config:[/dim] {_safe(report.config_path)} ({_safe(report.config_source)})",
    )

    table = Table(title="Environment Diagnostics", box=box.ROUNDED)
    table.add_column("check", style="bold", overflow="fold")
    table.add_column("status")
    table.add_column("summary", overflow="fold")
    table.add_column("remediation", overflow="fold")

    for check in report.checks:
        label, style = _DOCTOR_STATUS_BADGES.get(check.status, (check.status.upper(), "white"))
        badge = f"[{style}][{label}][/{style}]"
        table.add_row(
            _safe(check.name),
            badge,
            _safe(check.summary),
            _safe(check.remediation) if check.remediation else "-",
        )
    _print(out, table)


_CHANGE_TYPE_STYLES: dict[ChangeEventType, str] = {
    ChangeEventType.ADDED: "bold green",
    ChangeEventType.CHANGED: "bold yellow",
    ChangeEventType.REMOVED: "bold red",
}


def _format_change_transition(event: ChangeEvent) -> str:
    if event.event_type == ChangeEventType.ADDED:
        return f"- -> {_truncate_excerpt(event.new_value or '-', 60)}"
    if event.event_type == ChangeEventType.REMOVED:
        return f"{_truncate_excerpt(event.old_value or '-', 60)} -> (removed)"
    old_part = _truncate_excerpt(event.old_value or "-", 40)
    new_part = _truncate_excerpt(event.new_value or "-", 40)
    return f"{old_part} -> {new_part}"


def _format_change_delta(delta_pct: float | None) -> str:
    if delta_pct is None:
        return "-"
    return f"{delta_pct:+.2f}%"


def _format_change_target(event: ChangeEvent) -> str:
    if event.title:
        return f"{_truncate_excerpt(event.title, 40)} ({event.canonical_url})"
    return event.canonical_url


def render_changes_table(
    events: Sequence[ChangeEvent],
    *,
    rich_enabled: bool = False,
    console: Console | None = None,
) -> None:
    """Render `faramir changes` events as CP1252-safe plain lines or a Rich table."""
    if not events:
        msg = "No change events found matching the given filters."
        if rich_enabled:
            _print(_resolve_rich_console(console), msg)
        else:
            typer.echo(_sanitize_for_stream(msg, sys.stdout))
        return

    if not rich_enabled:
        for ev in events:
            detected = ev.detected_at.strftime("%Y-%m-%d %H:%M UTC")
            field = ev.field_name or "-"
            transition = _format_change_transition(ev)
            delta = _format_change_delta(ev.delta_pct)
            target = _format_change_target(ev)
            line = (
                f"{detected} | {ev.source_id} | {ev.event_type.value} | "
                f"{field} | {transition} | delta={delta} | {target}"
            )
            typer.echo(_sanitize_for_stream(line, sys.stdout))
        return

    out = _resolve_rich_console(console)
    target_stream = getattr(out, "file", sys.stdout)

    def _safe(text: str) -> str:
        return escape(_sanitize_for_stream(text, target_stream))

    table = Table(title="Detected Changes", box=box.ROUNDED)
    table.add_column("detected_at", overflow="fold")
    table.add_column("source_id", style="bold", overflow="fold")
    table.add_column("event_type")
    table.add_column("field", overflow="fold")
    table.add_column("old -> new", overflow="fold")
    table.add_column("delta_pct", justify="right")
    table.add_column("title / url", overflow="fold")

    for ev in events:
        detected = ev.detected_at.strftime("%Y-%m-%d %H:%M UTC")
        style = _CHANGE_TYPE_STYLES.get(ev.event_type, "white")
        type_badge = f"[{style}]{escape(ev.event_type.value)}[/{style}]"
        table.add_row(
            _safe(detected),
            _safe(ev.source_id),
            type_badge,
            _safe(ev.field_name or "-"),
            _safe(_format_change_transition(ev)),
            _safe(_format_change_delta(ev.delta_pct)),
            _safe(_format_change_target(ev)),
        )
    _print(out, table)


@dataclass(frozen=True)
class BulkAddRow:
    """Presentation model for one URL entry in `faramir add --from-file` summary."""

    url: str
    source_id: str
    connector: str
    items: int
    status: str
    notes: str


def _format_cell_for_console(value: Any, *, max_length: int = 80) -> str:
    if value is None:
        return "-"
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (list, tuple)):
        return _truncate_excerpt(", ".join(str(item) for item in value), max_length)
    return _truncate_excerpt(str(value), max_length)


def render_compiled_dataset_table(
    dataset: CompiledDataset,
    *,
    title: str = "Grab Results",
    rich_enabled: bool = False,
    console: Console | None = None,
    max_cell_length: int = 80,
) -> None:
    """Render an in-memory CompiledDataset as a CP1252-safe Rich table or plain lines."""
    if not dataset.rows:
        msg = "No items extracted."
        if rich_enabled:
            _print(_resolve_rich_console(console), msg)
        else:
            typer.echo(_sanitize_for_stream(msg, sys.stdout))
        return

    headers = [col.header for col in dataset.columns]
    if not rich_enabled:
        typer.echo(_sanitize_for_stream(" | ".join(headers), sys.stdout))
        for row in dataset.rows:
            line = " | ".join(
                _format_cell_for_console(row.get(header), max_length=max_cell_length)
                for header in headers
            )
            typer.echo(_sanitize_for_stream(line, sys.stdout))
        return

    out = _resolve_rich_console(console)
    target_stream = getattr(out, "file", sys.stdout)

    def _safe(text: str) -> str:
        return escape(_sanitize_for_stream(text, target_stream))

    table = Table(title=_safe(title), box=box.ROUNDED)
    for header in headers:
        table.add_column(_safe(header), overflow="fold")
    for row in dataset.rows:
        table.add_row(
            *(
                _safe(_format_cell_for_console(row.get(header), max_length=max_cell_length))
                for header in headers
            )
        )
    _print(out, table)


_BULK_STATUS_STYLES: dict[str, str] = {
    "added": "bold green",
    "ready": "bold cyan",
    "failed": "bold red",
    "skipped": "yellow",
}


def _collapse_whitespace(text: str) -> str:
    collapsed = " ".join(text.split())
    return collapsed if collapsed else "-"


def render_bulk_add_summary(
    rows: Sequence[BulkAddRow],
    *,
    attempted: int,
    added: int,
    failed: int,
    duplicates_skipped: int = 0,
    rich_enabled: bool = False,
    console: Console | None = None,
) -> None:
    """Render `faramir add --from-file` batch results as a CP1252-safe table or plain lines."""
    dup_suffix = f" duplicates_skipped={duplicates_skipped}" if duplicates_skipped > 0 else ""
    summary_line = (
        f"Bulk onboarding summary: attempted={attempted} added={added} failed={failed}{dup_suffix}"
    )
    if not rich_enabled:
        typer.echo("URL | Source ID | Connector | Items | Status | Notes")
        for row in rows:
            line = (
                f"{row.url} | {row.source_id} | {row.connector} | "
                f"{row.items} | {row.status} | {_collapse_whitespace(row.notes)}"
            )
            typer.echo(_sanitize_for_stream(line, sys.stdout))
        typer.echo(_sanitize_for_stream(summary_line, sys.stdout))
        return

    out = _resolve_rich_console(console)
    target_stream = getattr(out, "file", sys.stdout)

    def _safe(text: str) -> str:
        return escape(_sanitize_for_stream(text, target_stream))

    table = Table(title="Bulk Source Onboarding", box=box.ROUNDED)
    table.add_column("URL", overflow="fold")
    table.add_column("Source ID", style="bold", overflow="fold")
    table.add_column("Connector", overflow="fold")
    table.add_column("Items", justify="right")
    table.add_column("Status")
    table.add_column("Notes", no_wrap=False, overflow="fold")
    for row in rows:
        style = _BULK_STATUS_STYLES.get(row.status, "white")
        badge = f"[{style}]{_safe(row.status)}[/{style}]"
        table.add_row(
            _safe(row.url),
            _safe(row.source_id),
            _safe(row.connector),
            str(row.items),
            badge,
            _safe(_collapse_whitespace(row.notes)),
        )
    _print(out, table)
    _print(out, _safe(summary_line))


def render_update_check(
    result: UpdateCheckResult,
    *,
    rich_enabled: bool = False,
    console: Console | None = None,
) -> None:
    """Render `faramir update --check` version status cleanly without mutating anything."""
    status_label = (
        "Update available"
        if result.status == "update_available"
        else ("Up to date" if result.status == "up_to_date" else "Check failed")
    )
    if not rich_enabled:
        lines = [
            f"Current version: {result.current_version}",
            f"Latest version:  {result.latest_version or '-'}",
            f"Status:          {status_label} ({result.source_label})",
        ]
        if result.error:
            lines.append(f"Error:           {result.error}")
        if result.upgrade_command:
            lines.append(f"Upgrade command: {result.upgrade_command}")
        for line in lines:
            safe_echo(line)
        return

    out = _resolve_rich_console(console)
    target_stream = getattr(out, "file", sys.stdout)

    def _safe(text: str) -> str:
        return escape(_sanitize_for_stream(text, target_stream))

    badge_style = (
        "bold yellow"
        if result.status == "update_available"
        else ("bold green" if result.status == "up_to_date" else "bold red")
    )
    body_lines = [
        f"[bold]Current version:[/bold] {_safe(result.current_version)}",
        f"[bold]Latest version:[/bold]  {_safe(result.latest_version or '-')}",
        f"[bold]Status:[/bold]          [{badge_style}]{_safe(status_label)}[/{badge_style}] "
        f"[dim]({_safe(result.source_label)})[/dim]",
    ]
    if result.error:
        body_lines.append(f"[bold red]Error:[/bold red]           {_safe(result.error)}")
    if result.upgrade_command:
        body_lines.append(
            f"[bold]Upgrade command:[/bold] [cyan]{_safe(result.upgrade_command)}[/cyan]"
        )
    with _CONSOLE_LOCK:
        _print(out, Panel("\n".join(body_lines), title="Faramir Update Check", box=box.ROUNDED))


def render_windows_self_lock_handoff(
    plan: CommandExecutionPlan,
    *,
    rich_enabled: bool = False,
    console: Console | None = None,
) -> None:
    """Explain Windows running-.exe lock cleanly and print the single follow-up command."""
    action_label = "upgrade" if plan.action == "update" else "uninstall"
    explanation = (
        f"Windows locks the running faramir.exe while it is active, so Faramir cannot "
        f"{action_label} itself in-place (os error 5 / 32)."
    )
    instruction = "Run this single command immediately after Faramir exits:"
    if not rich_enabled:
        safe_echo(f"Windows self-lock protection ({plan.install_info.method}):")
        safe_echo(f"  {explanation}")
        safe_echo(f"  {instruction}")
        safe_echo(f"  {plan.command_str}")
        return

    out = _resolve_rich_console(console)
    target_stream = getattr(out, "file", sys.stdout)

    def _safe(text: str) -> str:
        return escape(_sanitize_for_stream(text, target_stream))

    body = (
        f"{_safe(explanation)}\n\n"
        f"[bold]{_safe(instruction)}[/bold]\n"
        f"[bold cyan]{_safe(plan.command_str)}[/bold cyan]"
    )
    with _CONSOLE_LOCK:
        _print(
            out,
            Panel(
                body,
                title=f"Run After Exit ({_safe(plan.install_info.method)})",
                box=box.ROUNDED,
                border_style="yellow",
            ),
        )


def render_self_manage_plan(
    plan: CommandExecutionPlan,
    *,
    dry_run: bool = False,
    purge_plan: WorkspacePurgePlan | None = None,
    purge_workspace: bool = False,
    rich_enabled: bool = False,
    console: Console | None = None,
) -> None:
    """Render detected install info, exact command, and optional workspace purge preview."""
    info = plan.install_info
    origin_desc = (
        f"{info.origin_kind} ({info.origin_url})" if info.origin_url else info.origin_kind
    )
    title_prefix = "Dry Run: " if dry_run else ""
    action_title = "Update" if plan.action == "update" else "Uninstall"
    if not rich_enabled:
        safe_echo(f"{title_prefix}Faramir {action_title}")
        safe_echo(f"  Install method: {info.method}")
        safe_echo(f"  Origin:         {origin_desc}")
        safe_echo(f"  Version:        {info.current_version}")
        if plan.refused_reason:
            safe_echo(f"  Notice:         {plan.refused_reason}")
            for line in plan.guidance:
                safe_echo(f"  Suggested:      {line}")
        else:
            safe_echo(f"  Command:        {plan.command_str}")
        if plan.action == "uninstall":
            if purge_workspace and purge_plan is not None:
                if purge_plan.has_targets:
                    names = ", ".join(p.name for p in purge_plan.all_targets)
                    safe_echo(
                        f"  Workspace data: WOULD PURGE ({purge_plan.workspace_dir}): {names}"
                        if dry_run
                        else f"  Workspace data: PURGE ({purge_plan.workspace_dir}): {names}"
                    )
                else:
                    safe_echo(
                        f"  Workspace data: nothing to purge in {purge_plan.workspace_dir}"
                    )
            else:
                safe_echo("  Workspace data: preserved (pass --purge-workspace to remove)")
        return

    out = _resolve_rich_console(console)
    target_stream = getattr(out, "file", sys.stdout)

    def _safe(text: str) -> str:
        return escape(_sanitize_for_stream(text, target_stream))

    lines = [
        f"[bold]Install method:[/bold] {_safe(info.method)}",
        f"[bold]Origin:[/bold]         {_safe(origin_desc)}",
        f"[bold]Version:[/bold]        {_safe(info.current_version)}",
    ]
    if plan.refused_reason:
        lines.append(f"[bold yellow]Notice:[/bold yellow]         {_safe(plan.refused_reason)}")
        for line in plan.guidance:
            lines.append(f"[bold]Suggested:[/bold]      [cyan]{_safe(line)}[/cyan]")
    else:
        lines.append(f"[bold]Command:[/bold]        [cyan]{_safe(plan.command_str)}[/cyan]")
    if plan.action == "uninstall":
        if purge_workspace and purge_plan is not None:
            if purge_plan.has_targets:
                names = ", ".join(p.name for p in purge_plan.all_targets)
                label = "WOULD PURGE" if dry_run else "PURGE"
                lines.append(
                    f"[bold yellow]Workspace data:[/bold yellow] {label} "
                    f"({_safe(str(purge_plan.workspace_dir))}): {_safe(names)}"
                )
            else:
                lines.append(
                    f"[bold]Workspace data:[/bold] nothing to purge in "
                    f"{_safe(str(purge_plan.workspace_dir))}"
                )
        else:
            lines.append(
                "[bold]Workspace data:[/bold] preserved (pass --purge-workspace to remove)"
            )
    with _CONSOLE_LOCK:
        _print(
            out,
            Panel(
                "\n".join(lines),
                title=f"{title_prefix}Faramir {action_title}",
                box=box.ROUNDED,
            ),
        )


@dataclass(frozen=True)
class LlmStatusView:
    """Presentation model for `faramir llm status` (strictly masked, zero raw secrets)."""

    provider_label: str
    base_url: str
    model: str
    model_tier: str
    model_advisory: str
    masked_key: str
    key_source: str
    env_path: str
    shadowed_vars: tuple[str, ...]
    mismatch_warning: str | None
    guard: LlmGuardSnapshot


def render_status_llm_guard_notice(
    guard: LlmGuardSnapshot,
    *,
    rich_enabled: bool = False,
    console: Console | None = None,
) -> None:
    """Surface active LLM circuit-breaker or budget/rate-limit notices on `faramir status`."""
    if not guard.breaker_tripped and not guard.last_warning:
        return
    if guard.breaker_tripped:
        cat = guard.breaker_category.value if guard.breaker_category else "open"
        line = (
            f"LLM Circuit Breaker OPEN ({cat}): {guard.breaker_reason} "
            "— run 'faramir llm set' or 'faramir llm test'."
        )
    else:
        line = f"LLM Guard Warning: {guard.last_warning}"

    if not rich_enabled:
        safe_echo(line)
        return
    out = _resolve_rich_console(console)
    target_stream = getattr(out, "file", sys.stdout)
    safe_line = escape(_sanitize_for_stream(line, target_stream))
    style = "bold red" if guard.breaker_tripped else "bold yellow"
    _print(out, f"[{style}]{safe_line}[/{style}]")


def render_llm_status(
    view: LlmStatusView,
    *,
    rich_enabled: bool = False,
    console: Console | None = None,
) -> None:
    """Render `faramir llm status` in CP1252-safe plain text or Rich panel."""
    guard = view.guard
    if guard.max_daily_calls > 0:
        calls_pct = guard.calls_pct or 0.0
        calls_line = f"{guard.calls} / {guard.max_daily_calls} ({calls_pct:.0f}%)"
    else:
        calls_line = f"{guard.calls} / unlimited"
    if guard.max_daily_tokens > 0:
        tokens_pct = guard.tokens_pct or 0.0
        tokens_line = f"{guard.total_tokens} / {guard.max_daily_tokens} ({tokens_pct:.0f}%)"
    else:
        tokens_line = f"{guard.total_tokens} / unlimited"

    if guard.breaker_tripped:
        cat = guard.breaker_category.value if guard.breaker_category else "unknown"
        breaker_line = f"OPEN ({cat}): {guard.breaker_reason}"
    else:
        breaker_line = "HEALTHY"

    model_desc = (
        f"{view.model} [{view.model_tier}]"
        + (f" — {view.model_advisory}" if view.model_advisory else "")
        if view.model
        else "(not set)"
    )

    if not rich_enabled:
        safe_echo("Faramir BYOK LLM Status")
        safe_echo(f"  Provider:        {view.provider_label}")
        safe_echo(f"  Base URL:        {view.base_url or '(not set)'}")
        safe_echo(f"  Model:           {model_desc}")
        safe_echo(f"  API Key:         {view.masked_key} (source={view.key_source})")
        safe_echo(f"  Env File:        {view.env_path}")
        if view.shadowed_vars:
            safe_echo(
                "  OS Shadowing:    WARNING — OS environment shadows .env for: "
                + ", ".join(view.shadowed_vars)
            )
        if view.mismatch_warning:
            safe_echo(f"  Key Mismatch:    WARNING — {view.mismatch_warning}")
        safe_echo(f"  Daily Calls:     {calls_line} ({guard.date_utc} UTC)")
        safe_echo(f"  Daily Tokens:    {tokens_line}")
        if guard.last_rate_limit_warning:
            safe_echo(f"  Rate Limit:      {guard.last_rate_limit_warning}")
        if guard.last_warning and not guard.breaker_tripped:
            safe_echo(f"  Last Warning:    {guard.last_warning}")
        safe_echo(f"  Circuit Breaker: {breaker_line}")
        return

    out = _resolve_rich_console(console)
    target_stream = getattr(out, "file", sys.stdout)

    def _safe(text: str) -> str:
        return escape(_sanitize_for_stream(text, target_stream))

    breaker_badge = (
        f"[bold red]{_safe(breaker_line)}[/bold red]"
        if guard.breaker_tripped
        else "[bold green]HEALTHY[/bold green]"
    )
    rows = [
        f"[bold]Provider:[/bold]        {_safe(view.provider_label)}",
        f"[bold]Base URL:[/bold]        {_safe(view.base_url or '(not set)')}",
        f"[bold]Model:[/bold]           {_safe(model_desc)}",
        f"[bold]API Key:[/bold]         {_safe(view.masked_key)} "
        f"[dim](source={_safe(view.key_source)})[/dim]",
        f"[bold]Env File:[/bold]        {_safe(view.env_path)}",
    ]
    if view.shadowed_vars:
        rows.append(
            "[bold yellow]OS Shadowing:[/bold yellow]    "
            + _safe(f"OS environment shadows .env for: {', '.join(view.shadowed_vars)}")
        )
    if view.mismatch_warning:
        rows.append(f"[bold yellow]Key Mismatch:[/bold yellow]    {_safe(view.mismatch_warning)}")
    rows.extend(
        [
            f"[bold]Daily Calls:[/bold]     {_safe(calls_line)} "
            f"[dim]({_safe(guard.date_utc)} UTC)[/dim]",
            f"[bold]Daily Tokens:[/bold]    {_safe(tokens_line)}",
        ]
    )
    if guard.last_rate_limit_warning:
        rows.append(
            f"[bold yellow]Rate Limit:[/bold yellow]      {_safe(guard.last_rate_limit_warning)}"
        )
    if guard.last_warning and not guard.breaker_tripped:
        rows.append(f"[bold yellow]Last Warning:[/bold yellow]    {_safe(guard.last_warning)}")
    rows.append(f"[bold]Circuit Breaker:[/bold] {breaker_badge}")
    with _CONSOLE_LOCK:
        _print(
            out,
            Panel("\n".join(rows), title="Faramir BYOK LLM Status", box=box.ROUNDED),
        )
