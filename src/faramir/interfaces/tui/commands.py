from __future__ import annotations

from collections.abc import Callable
from typing import Protocol, runtime_checkable

from textual.command import DiscoveryHit, Hit, Hits, Provider


@runtime_checkable
class _TuiCommandHost(Protocol):
    """Action surface exposed by FaramirTuiApp to the Command Palette."""

    def action_focus_pane(self, pane_name: str) -> None: ...
    def action_add_source(self) -> None: ...
    def action_run_selected(self) -> None: ...
    def action_run_all(self) -> None: ...
    def action_remove_selected(self) -> None: ...
    def action_cycle_auto_heal(self) -> None: ...
    def action_view_changes(self) -> None: ...
    def action_rollback_selector(self) -> None: ...
    def action_filter_selected_source(self) -> None: ...
    def action_compile_studio(self) -> None: ...
    def action_export_mentions(self) -> None: ...
    def action_focus_search(self) -> None: ...
    def action_clear_filters(self) -> None: ...
    def action_heal_selected(self) -> None: ...
    def action_cancel_active_job(self) -> None: ...
    def action_configure_llm(self) -> None: ...
    def action_edit_config(self) -> None: ...
    def action_reload_config(self) -> None: ...
    def exit(self) -> None: ...


class FaramirCommandProvider(Provider):
    """Fuzzy-searchable, self-documenting Command Center for FaramirTuiApp."""

    def _entries(self) -> tuple[tuple[str, str, Callable[[], None]], ...]:
        host = self.app
        if not isinstance(host, _TuiCommandHost):
            return ()
        return (
            (
                "Panel 1: Status",
                "Jump to the Status overview with workspace, storage, and LLM summary (1)",
                lambda: host.action_focus_pane("status"),
            ),
            (
                "Panel 2: Sources",
                "Focus the Sources list to inspect health, trust stats, and run scrapes (2)",
                lambda: host.action_focus_pane("sources"),
            ),
            (
                "Panel 3: Mentions",
                "Browse, search, and read scraped mentions with full field details (3)",
                lambda: host.action_focus_pane("mentions"),
            ),
            (
                "Panel 4: Quarantine",
                "Review contract-failed batches held out of your DB and heal them safely (4)",
                lambda: host.action_focus_pane("quarantine"),
            ),
            (
                "Add site URL",
                "Auto-detect a public URL, preview 3 rows, and save it to config.yaml (a)",
                host.action_add_source,
            ),
            (
                "Run selected source",
                "Run a deterministic $0 scrape now for the highlighted source (r)",
                host.action_run_selected,
            ),
            (
                "Run all sources",
                "Scrape every configured source in sequence and refresh all panels (R)",
                host.action_run_all,
            ),
            (
                "Remove selected source",
                "Remove the highlighted source from config.yaml while keeping DB history (d)",
                host.action_remove_selected,
            ),
            (
                "Cycle Auto-Heal mode",
                "Toggle off/deterministic/full self-healing when a site changes layout (H)",
                host.action_cycle_auto_heal,
            ),
            (
                "View Changes history",
                "Inspect added, removed, and modified fields like price drops (v)",
                host.action_view_changes,
            ),
            (
                "Rollback active selector",
                "Revert the selected source to its previous verified selector version (u)",
                host.action_rollback_selector,
            ),
            (
                "Filter mentions to selected source",
                "Filter the Mentions panel to only rows from the highlighted source (Enter)",
                host.action_filter_selected_source,
            ),
            (
                "Compile Studio",
                "Build CSV, JSON, XLSX, Markdown, Obsidian, or RSS exports & delta recipes (C)",
                host.action_compile_studio,
            ),
            (
                "Export filtered mentions",
                "Quickly save the currently filtered Mentions table to JSONL or CSV (x)",
                host.action_export_mentions,
            ),
            (
                "Search mentions",
                "Jump to the inline search box to filter mentions by keyword or text (/)",
                host.action_focus_search,
            ),
            (
                "Clear mention filters",
                "Reset search query, source dropdown, and tag filter back to all rows (c)",
                host.action_clear_filters,
            ),
            (
                "Heal selected batch",
                "Repair a quarantined batch via memory, structural heuristics, or BYOK LLM (h)",
                host.action_heal_selected,
            ),
            (
                "Cancel active job",
                "Stop an in-progress scrape or healing run safely without losing data (Ctrl+X)",
                host.action_cancel_active_job,
            ),
            (
                "Configure BYOK LLM / API Key",
                "Set or test an optional OpenAI-compatible key in local .env for healing (k)",
                host.action_configure_llm,
            ),
            (
                "Edit config.yaml",
                "Open config.yaml in $VISUAL or $EDITOR and reload automatically on exit (e)",
                host.action_edit_config,
            ),
            (
                "Reload workspace & config",
                "Reload config.yaml from disk and refresh sources, mentions, and stats (Ctrl+R)",
                host.action_reload_config,
            ),
            (
                "Quit Faramir",
                "Close the Faramir terminal interface cleanly and disconnect storage (q)",
                host.exit,
            ),
        )

    async def discover(self) -> Hits:
        """Show all Faramir quick actions immediately when opening the Command Palette."""
        for label, help_text, callback in self._entries():
            yield DiscoveryHit(label, callback, help=help_text)

    async def search(self, query: str) -> Hits:
        """Fuzzy-match Faramir commands against labels and descriptive help text."""
        matcher = self.matcher(query)
        for label, help_text, callback in self._entries():
            score = matcher.match(label)
            if score > 0:
                yield Hit(
                    score,
                    matcher.highlight(label),
                    callback,
                    help=help_text,
                )
            else:
                help_score = matcher.match(help_text)
                if help_score > 0:
                    yield Hit(
                        help_score * 0.5,
                        label,
                        callback,
                        help=help_text,
                    )
