from __future__ import annotations

from collections.abc import Callable
from typing import Protocol, runtime_checkable

from textual.command import DiscoveryHit, Hit, Hits, Provider


@runtime_checkable
class _TuiCommandHost(Protocol):
    """Action surface exposed by FaramirTuiApp to the Command Palette."""

    def action_focus_pane(self, pane_name: str) -> None: ...
    def action_run_selected(self) -> None: ...
    def action_run_all(self) -> None: ...
    def action_add_source(self) -> None: ...
    def action_remove_selected(self) -> None: ...
    def action_focus_search(self) -> None: ...
    def action_export_mentions(self) -> None: ...
    def action_compile_studio(self) -> None: ...
    def action_clear_filters(self) -> None: ...
    def action_heal_selected(self) -> None: ...
    def action_view_changes(self) -> None: ...
    def action_rollback_selector(self) -> None: ...
    def action_configure_llm(self) -> None: ...
    def action_reload_config(self) -> None: ...
    def action_edit_config(self) -> None: ...


class FaramirCommandProvider(Provider):
    """Fuzzy-searchable Command Palette actions for FaramirTuiApp."""

    def _entries(self) -> tuple[tuple[str, str, Callable[[], None]], ...]:
        host = self.app
        if not isinstance(host, _TuiCommandHost):
            return ()
        return (
            (
                "Panel 1: Status",
                "Focus Status overview panel (1)",
                lambda: host.action_focus_pane("status"),
            ),
            (
                "Panel 2: Sources",
                "Focus configured Sources panel (2)",
                lambda: host.action_focus_pane("sources"),
            ),
            (
                "Panel 3: Mentions",
                "Focus Mentions stream & reader panel (3)",
                lambda: host.action_focus_pane("mentions"),
            ),
            (
                "Panel 4: Quarantine",
                "Focus Quarantine review panel (4)",
                lambda: host.action_focus_pane("quarantine"),
            ),
            (
                "Run selected source",
                "Scrape the highlighted source (r)",
                host.action_run_selected,
            ),
            (
                "Run all sources",
                "Scrape all configured sources (R)",
                host.action_run_all,
            ),
            (
                "Add site URL",
                "Auto-detect a public URL and preview 3 rows (a)",
                host.action_add_source,
            ),
            (
                "Remove selected source",
                "Remove the highlighted source from config.yaml (d)",
                host.action_remove_selected,
            ),
            (
                "Search mentions",
                "Focus the inline search input in Mentions (/)",
                host.action_focus_search,
            ),
            (
                "Export filtered mentions",
                "Export currently filtered mentions to JSONL or CSV (x)",
                host.action_export_mentions,
            ),
            (
                "Compile Studio",
                "Compile multi-source CSV, JSONL, Markdown, or Obsidian digest (C)",
                host.action_compile_studio,
            ),
            (
                "Clear mention filters",
                "Reset search text, source, and tag filters (c)",
                host.action_clear_filters,
            ),
            (
                "Heal selected batch",
                "Run bounded self-healing on highlighted quarantined batch (h)",
                host.action_heal_selected,
            ),
            (
                "View Changes",
                "Inspect recent detected change events (v)",
                host.action_view_changes,
            ),
            (
                "Rollback Selector",
                "Revert highlighted source selector to prior verified version (u)",
                host.action_rollback_selector,
            ),
            (
                "Configure BYOK LLM / API Key",
                "Set FARAMIR_LLM_BASE_URL, model, and API key in .env (k)",
                host.action_configure_llm,
            ),
            (
                "Reload config & refresh",
                "Reload config.yaml from disk and refresh panels (Ctrl+R)",
                host.action_reload_config,
            ),
            (
                "Edit config.yaml",
                "Open config.yaml in $VISUAL or $EDITOR (e)",
                host.action_edit_config,
            ),
        )

    async def discover(self) -> Hits:
        """Show all Faramir quick actions immediately when opening the Command Palette."""
        for label, help_text, callback in self._entries():
            yield DiscoveryHit(label, callback, help=help_text)

    async def search(self, query: str) -> Hits:
        """Fuzzy-match Faramir commands against the user's palette query."""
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
