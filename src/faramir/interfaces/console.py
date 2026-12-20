from __future__ import annotations

import os
import sys
from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from typing import IO, TextIO

import typer
from rich import box
from rich.console import Console
from rich.markup import escape
from rich.table import Table

from faramir.connectors.discovery import DiscoveryPreview
from faramir.domain.memory import SitePlaybook
from faramir.domain.models import Mention, ScrapeRun
from faramir.harness.fixture_runner import FixtureCaseResult
from faramir.interfaces.doctor import DoctorReport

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
    return Console(safe_box=True, no_color=False)


def render_runs_summary(
    runs: Sequence[ScrapeRun],
    *,
    rich_enabled: bool = False,
    console: Console | None = None,
) -> None:
    """Render `faramir run` outcomes as exact plain text or a Rich table."""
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
    _resolve_rich_console(console).print(table)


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
    _resolve_rich_console(console).print(table)


def render_status_dashboard(
    rows: Sequence[SourceStatusRow],
    *,
    rich_enabled: bool = False,
    console: Console | None = None,
) -> None:
    """Render `faramir status` per-source operational dashboard."""
    if not rows:
        if rich_enabled:
            _resolve_rich_console(console).print("No sources configured.")
        else:
            typer.echo("No sources configured.")
        return

    if not rich_enabled:
        for row in rows:
            typer.echo(
                f"{row.source_id}: connector={row.connector} last_status={row.last_status} "
                f"last_run={row.last_run} mentions={row.mentions} "
                f"active_selector={row.active_selector} "
                f"pending_quarantine={row.pending_quarantine}"
            )
        return

    table = Table(title="Faramir Source Status", box=box.ROUNDED)
    table.add_column("source_id", style="bold", overflow="fold")
    table.add_column("connector", overflow="fold")
    table.add_column("last_status", overflow="fold")
    table.add_column("last_run", overflow="fold")
    table.add_column("mentions", justify="right", overflow="fold")
    table.add_column("active_selector", overflow="fold")
    table.add_column("pending_quarantine", justify="right", overflow="fold")

    for row in rows:
        pending_text = (
            f"[bold yellow]{row.pending_quarantine}[/bold yellow]"
            if row.pending_quarantine > 0
            else "0"
        )
        table.add_row(
            escape(row.source_id),
            escape(row.connector),
            _format_status_badge(row.last_status),
            escape(row.last_run),
            str(row.mentions),
            escape(row.active_selector),
            pending_text,
        )
    _resolve_rich_console(console).print(table)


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
            _resolve_rich_console(console).print("No mentions found matching the given filters.")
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
    _resolve_rich_console(console).print(table)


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
    out.print(
        f"[bold]Discovered:[/bold] {_safe(preview.source_id)} "
        f"({_safe(preview.connector_type.value)}) -> {_safe(preview.base_url)} "
        f"[contract={badge}]"
    )
    for note in preview.notes:
        out.print(f"[cyan]Note:[/cyan] {_safe(note)}")
    if schema_summary:
        out.print(f"[cyan]Detected page schemas:[/cyan] {_safe(schema_summary)}")
    for violation in preview.contract_violations:
        out.print(f"[yellow]Violation:[/yellow] {_safe(violation)}")

    if not preview.sample_mentions:
        out.print("No sample mentions extracted.")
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
    out.print(table)


def render_memory_list(
    playbooks: Sequence[SitePlaybook],
    *,
    rich_enabled: bool = False,
    console: Console | None = None,
) -> None:
    """Render `faramir memory list` playbooks as plain lines or a Rich table."""
    if not playbooks:
        msg = "No site memory playbooks found."
        if rich_enabled:
            _resolve_rich_console(console).print(msg)
        else:
            typer.echo(msg)
        return

    if not rich_enabled:
        for pb in playbooks:
            typer.echo(
                f"{pb.domain}: requires_js={str(pb.requires_js).lower()} "
                f"verified_preset={pb.verified_preset or '-'} "
                f"last_status={pb.last_status or '-'}"
            )
        return

    table = Table(title="Site Scraping Memory", box=box.ROUNDED)
    table.add_column("domain", style="bold", overflow="fold")
    table.add_column("requires_js")
    table.add_column("verified_preset", overflow="fold")
    table.add_column("last_status", overflow="fold")
    for pb in playbooks:
        js_badge = "[bold yellow]true[/bold yellow]" if pb.requires_js else "[green]false[/green]"
        table.add_row(
            escape(pb.domain),
            js_badge,
            escape(pb.verified_preset or "-"),
            _format_status_badge(pb.last_status or "never"),
        )
    _resolve_rich_console(console).print(table)


def render_memory_show(
    playbook: SitePlaybook,
    *,
    rich_enabled: bool = False,
    console: Console | None = None,
) -> None:
    """Render `faramir memory show <domain>` frontmatter summary and operator notes."""
    verified_at = (
        playbook.last_verified_at.isoformat() if playbook.last_verified_at is not None else "-"
    )
    extra_fields = (
        ", ".join(playbook.verified_extra_fields) if playbook.verified_extra_fields else "-"
    )
    notes = playbook.operator_notes.strip()

    if not rich_enabled:
        typer.echo(f"domain: {playbook.domain}")
        typer.echo(f"requires_js: {str(playbook.requires_js).lower()}")
        typer.echo(f"verified_preset: {playbook.verified_preset or '-'}")
        typer.echo(f"verified_item_selector: {playbook.verified_item_selector or '-'}")
        typer.echo(f"verified_extra_fields: {extra_fields}")
        typer.echo(f"last_verified_at: {verified_at}")
        typer.echo(f"last_status: {playbook.last_status or '-'}")
        if notes:
            typer.echo("")
            typer.echo(notes)
        return

    out = _resolve_rich_console(console)
    out.print(f"[bold]{escape(playbook.domain)}[/bold]")
    out.print(f"  requires_js: {str(playbook.requires_js).lower()}")
    out.print(f"  verified_preset: {escape(playbook.verified_preset or '-')}")
    out.print(f"  verified_item_selector: {escape(playbook.verified_item_selector or '-')}")
    out.print(f"  verified_extra_fields: {escape(extra_fields)}")
    out.print(f"  last_verified_at: {escape(verified_at)}")
    out.print(f"  last_status: {_format_status_badge(playbook.last_status or 'never')}")
    if notes:
        out.print("")
        out.print(escape(notes))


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
        Console(file=stream, safe_box=True, no_color=False)
        if stream is not None
        else _resolve_rich_console(None)
    )
    target_stream = getattr(out, "file", sys.stdout)

    def _safe(text: str) -> str:
        return escape(_sanitize_for_stream(text, target_stream))

    out.print(
        f"[bold]Faramir Doctor[/bold] v{_safe(report.version)} "
        f"(Python {_safe(report.python_version)})"
    )
    out.print(
        f"[dim]Config:[/dim] {_safe(report.config_path)} ({_safe(report.config_source)})"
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
    out.print(table)
