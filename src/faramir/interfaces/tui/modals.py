from __future__ import annotations

from collections.abc import Collection, Mapping, Sequence
from pathlib import Path
from types import TracebackType
from typing import Protocol

from textual import on, work
from textual.app import ComposeResult
from textual.binding import Binding
from textual.containers import Horizontal, Vertical, VerticalScroll
from textual.markup import escape
from textual.screen import ModalScreen
from textual.widgets import Button, Checkbox, DataTable, Input, Select, Static
from textual.worker import Worker, WorkerState

from faramir.connectors.discovery import DiscoveryPreview
from faramir.connectors.registry import build_default_registry
from faramir.domain.changes import ChangeEvent, ChangeEventType
from faramir.domain.enums import ConnectorType
from faramir.domain.models import Mention
from faramir.domain.schemas import (
    CustomPresetTemplate,
    ExtractionFieldSpec,
    ExtractionPreset,
    PresetSuggestion,
    ensure_canonical_url_field,
    format_custom_fields_shorthand,
    parse_custom_fields_shorthand,
    validate_preset_slug,
)
from faramir.infrastructure.exports import CsvExporter, JsonlExporter
from faramir.infrastructure.presets import (
    list_preset_templates,
    presets_dir_for_config,
    save_preset_template,
)
from faramir.interfaces.bootstrap import (
    append_source_to_config,
    build_discovery_service,
    build_source_config_from_preview,
    persist_discovery_memory,
)
from faramir.interfaces.tui.llm_modal import (
    LlmListModelsFn,
    LlmProbeFn,
    LlmSettingsModal,
    LlmSettingsResult,
    ModelPickerModal,
)

__all__ = [
    "AddSourceModal",
    "ChangesModal",
    "ConfirmRemoveModal",
    "DiscoveryContextLike",
    "DiscoveryFactory",
    "DiscoveryServiceLike",
    "ExportMentionsModal",
    "LlmListModelsFn",
    "LlmProbeFn",
    "LlmSettingsModal",
    "LlmSettingsResult",
    "ModelPickerModal",
]


class DiscoveryServiceLike(Protocol):
    """Minimal discovery service contract used by AddSourceModal."""

    def discover(
        self,
        url: str,
        *,
        source_id: str | None = None,
        existing_source_ids: Collection[str] = (),
        keywords: Sequence[str] = (),
        preset: ExtractionPreset = ExtractionPreset.MENTION,
        fields: Sequence[ExtractionFieldSpec] = (),
        allow_browser_fallback: bool = False,
        crawl_details: bool = False,
    ) -> DiscoveryPreview: ...


class DiscoveryContextLike(Protocol):
    """Context manager wrapping a discovery service."""

    @property
    def service(self) -> DiscoveryServiceLike: ...

    def __enter__(self) -> DiscoveryContextLike: ...
    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None: ...


class DiscoveryFactory(Protocol):
    """Callable producing a short-lived discovery context manager."""

    def __call__(
        self,
        *,
        user_agent: str = ...,
        default_rate_limit_seconds: float = ...,
        enable_llm: bool = ...,
        environ: Mapping[str, str] | None = ...,
        memory_dir: Path | None = ...,
        allow_browser_fallback: bool = ...,
    ) -> DiscoveryContextLike: ...


def _truncate_cell(text: str, max_len: int = 52) -> str:
    collapsed = " ".join(text.split())
    if not collapsed:
        return "-"
    if len(collapsed) <= max_len:
        return collapsed
    return f"{collapsed[: max_len - 3].rstrip()}..."


def _parse_keywords(raw: str) -> tuple[str, ...]:
    return tuple(item.strip() for item in raw.split(",") if item.strip())


class AddSourceModal(ModalScreen[bool]):
    """Centered modal to probe a public URL, preview 3 rows, and append to config.yaml."""

    BINDINGS = [Binding("escape", "cancel", "Cancel", show=False)]

    def __init__(
        self,
        *,
        config_path: Path,
        existing_source_ids: Sequence[str] = (),
        user_agent: str = "FaramirBot/0.6 (+https://github.com/gnbaba/Faramir)",
        default_rate_limit_seconds: float = 1.0,
        discovery_factory: DiscoveryFactory | None = None,
        environ: Mapping[str, str] | None = None,
    ) -> None:
        super().__init__()
        self._config_path = config_path
        self._existing_source_ids = tuple(existing_source_ids)
        self._user_agent = user_agent
        self._default_rate_limit_seconds = default_rate_limit_seconds
        self._discovery_factory: DiscoveryFactory = discovery_factory or build_discovery_service
        self._environ = environ
        self._preview: DiscoveryPreview | None = None
        self._probed_keywords: tuple[str, ...] = ()
        self._probed_preset: ExtractionPreset | None = None
        self._probed_fields: tuple[ExtractionFieldSpec, ...] = ()
        self._probed_auto_added_url: bool = False
        self._probed_crawl_details: bool = False
        self._suggested_presets: tuple[PresetSuggestion, ...] = ()
        self._syncing_form: bool = False
        self._saved_presets: dict[str, CustomPresetTemplate] = {
            tpl.slug: tpl
            for tpl in list_preset_templates(presets_dir_for_config(config_path))
        }

    def compose(self) -> ComposeResult:
        preset_options: list[tuple[str, str]] = [
            ("Preset: Mention (default)", ExtractionPreset.MENTION.value),
            ("Preset: Article / Changelog", ExtractionPreset.ARTICLE.value),
            ("Preset: Product Catalog", ExtractionPreset.PRODUCT.value),
            ("Preset: Job Board", ExtractionPreset.JOB.value),
        ]
        for tpl in self._saved_presets.values():
            preset_options.append((f"Saved: {tpl.label} ({tpl.slug})", f"preset:{tpl.slug}"))
        preset_options.append(("Preset: Custom (Define Fields)", ExtractionPreset.CUSTOM.value))

        card = Vertical(id="add-modal-card", classes="modal-card add-modal-card")
        card.border_title = "Add Public Site"
        with card:
            with VerticalScroll(id="add-source-scroll"):
                yield Input(
                    placeholder="https://example.com/feed.xml or forum URL",
                    id="add-url-input",
                    classes="modal-field",
                )
                preset_select: Select[str] = Select(
                    tuple(preset_options),
                    value=ExtractionPreset.MENTION.value,
                    allow_blank=False,
                    id="add-preset-select",
                    classes="modal-field",
                )
                yield preset_select
                custom_fields_input = Input(
                    placeholder="Fields: title:string, url:url:required, price:price, location",
                    id="add-custom-fields-input",
                    classes="modal-field",
                )
                custom_fields_input.display = False
                yield custom_fields_input
                save_preset_input = Input(
                    placeholder="Optional: save preset slug (e.g. real-estate)",
                    id="add-save-preset-input",
                    classes="modal-field",
                )
                save_preset_input.display = False
                yield save_preset_input
                suggestion_select: Select[str] = Select(
                    (),
                    prompt="Detected on page - pick to apply...",
                    allow_blank=True,
                    value=Select.NULL,
                    id="add-suggestion-select",
                    classes="modal-field",
                )
                suggestion_select.display = False
                yield suggestion_select
                yield Input(
                    placeholder="Optional keywords (comma-separated)",
                    id="add-keywords-input",
                    classes="modal-field",
                )
                with Horizontal(id="add-options-row"):
                    yield Checkbox(
                        "Allow JS browser fallback",
                        value=False,
                        id="add-allow-browser",
                        compact=True,
                    )
                    yield Checkbox(
                        "Follow detail links",
                        value=False,
                        id="add-crawl-details",
                        compact=True,
                    )
                yield Static(
                    "Enter a public URL and press Probe to auto-detect its connector.",
                    id="add-status",
                    markup=False,
                )
                table: DataTable[str] = DataTable(
                    id="add-preview-table",
                    cursor_type="row",
                    zebra_stripes=True,
                )
                yield table
            with Horizontal(id="add-actions", classes="modal-actions"):
                yield Button("Probe", id="btn-probe", classes="btn-primary")
                yield Button("Save", id="btn-save", classes="btn-secondary", disabled=True)
                yield Button("Cancel", id="btn-cancel", classes="btn-secondary")

    def on_mount(self) -> None:
        table = self.query_one("#add-preview-table", DataTable)
        table.add_columns("Published", "Author", "Title / Excerpt", "URL")
        self.query_one("#add-url-input", Input).focus()

    def action_cancel(self) -> None:
        self.dismiss(False)

    @on(Button.Pressed, "#btn-cancel")
    def _on_cancel_pressed(self) -> None:
        self.dismiss(False)

    @on(Button.Pressed, "#btn-probe")
    def _on_probe_pressed(self) -> None:
        self._trigger_probe()

    @on(Input.Submitted, "#add-url-input")
    def _on_url_submitted(self) -> None:
        self._trigger_probe()

    @on(Input.Submitted, "#add-keywords-input")
    def _on_keywords_submitted(self) -> None:
        self._trigger_probe()

    @on(Input.Submitted, "#add-custom-fields-input")
    def _on_custom_fields_submitted(self) -> None:
        self._trigger_probe()

    @on(Input.Submitted, "#add-save-preset-input")
    def _on_save_preset_submitted(self) -> None:
        self._trigger_probe()

    @on(Select.Changed, "#add-preset-select")
    def _on_preset_changed(self, event: Select.Changed) -> None:
        if self._syncing_form:
            return
        value = str(event.value)
        fields_input = self.query_one("#add-custom-fields-input", Input)
        slug_input = self.query_one("#add-save-preset-input", Input)
        if value == ExtractionPreset.CUSTOM.value:
            fields_input.display = True
            slug_input.display = True
        elif value.startswith("preset:"):
            slug = value[len("preset:") :]
            tpl = self._saved_presets.get(slug)
            self._syncing_form = True
            try:
                fields_input.display = True
                slug_input.display = True
                with fields_input.prevent(Input.Changed):
                    fields_input.value = (
                        format_custom_fields_shorthand(tpl.fields) if tpl is not None else ""
                    )
                slug_input.value = ""
            finally:
                self._syncing_form = False
        else:
            fields_input.display = False
            slug_input.display = False
        suggestion_select: Select[str] = self.query_one("#add-suggestion-select", Select)
        if not suggestion_select.is_blank():
            with suggestion_select.prevent(Select.Changed):
                suggestion_select.clear()
        self._sync_save_button_staleness()

    @on(Input.Changed, "#add-custom-fields-input")
    def _on_custom_fields_changed(self) -> None:
        self._sync_save_button_staleness()

    @on(Checkbox.Changed, "#add-crawl-details")
    def _on_crawl_details_changed(self) -> None:
        self._sync_save_button_staleness()

    def _is_drafted_selector_stale(self) -> bool:
        if self._preview is None or self._preview.custom_selector_yaml is None:
            return False
        try:
            current_preset, current_fields, _slug, _auto = self._resolve_preset_selection()
        except ValueError:
            return True
        current_crawl_details = bool(self.query_one("#add-crawl-details", Checkbox).value)
        return (current_preset, current_fields, current_crawl_details) != (
            self._probed_preset,
            self._probed_fields,
            self._probed_crawl_details,
        )

    def _sync_save_button_staleness(self, *, update_status: bool = True) -> bool:
        if self._preview is None:
            return False
        save_btn = self.query_one("#btn-save", Button)
        if self._preview.custom_selector_yaml is None:
            save_btn.disabled = False
            return False
        is_stale = self._is_drafted_selector_stale()
        save_btn.disabled = is_stale
        if is_stale and update_status:
            try:
                current_preset, current_fields, _slug, _auto = self._resolve_preset_selection()
                preset_changed = (current_preset, current_fields) != (
                    self._probed_preset,
                    self._probed_fields,
                )
            except ValueError:
                preset_changed = True
            msg = (
                "Preset or fields changed after selector drafting. "
                "Press Probe to re-draft selectors before saving."
                if preset_changed
                else "Detail crawl option changed after selector drafting. "
                "Press Probe to re-draft selectors before saving."
            )
            self.query_one("#add-status", Static).update(msg)
        return is_stale

    def _set_suggested_presets(self, suggestions: tuple[PresetSuggestion, ...]) -> None:
        self._suggested_presets = suggestions
        suggestion_select: Select[str] = self.query_one("#add-suggestion-select", Select)
        options = [
            (f"Apply: {s.label} ({s.detected_type})", str(idx))
            for idx, s in enumerate(suggestions)
        ]
        with suggestion_select.prevent(Select.Changed):
            suggestion_select.set_options(options)
            suggestion_select.clear()
        suggestion_select.display = bool(options)

    @on(Select.Changed, "#add-suggestion-select")
    def _on_suggestion_changed(self, event: Select.Changed) -> None:
        if event.value is Select.NULL or not isinstance(event.value, str):
            return
        try:
            idx = int(event.value)
        except ValueError:
            return
        if idx < 0 or idx >= len(self._suggested_presets):
            return
        suggestion = self._suggested_presets[idx]
        preset_select: Select[str] = self.query_one("#add-preset-select", Select)
        fields_input = self.query_one("#add-custom-fields-input", Input)
        slug_input = self.query_one("#add-save-preset-input", Input)
        with preset_select.prevent(Select.Changed):
            preset_select.value = suggestion.preset.value
        if suggestion.preset == ExtractionPreset.CUSTOM:
            fields_input.display = True
            slug_input.display = True
            with fields_input.prevent(Input.Changed):
                fields_input.value = format_custom_fields_shorthand(suggestion.fields)
            slug_input.value = ""
        else:
            fields_input.display = False
            slug_input.display = False
        is_stale = self._sync_save_button_staleness(update_status=False)
        if is_stale:
            self.query_one("#add-status", Static).update(
                f"Applied '{suggestion.label}'. Press Probe to re-draft selectors before saving."
            )
        else:
            self.query_one("#add-status", Static).update(
                f"Applied '{suggestion.label}'. Press Probe to re-preview or Save."
            )

    def _resolve_preset_selection(
        self,
    ) -> tuple[ExtractionPreset, tuple[ExtractionFieldSpec, ...], str | None, bool]:
        raw_val = str(self.query_one("#add-preset-select", Select).value)
        if raw_val == ExtractionPreset.CUSTOM.value or raw_val.startswith("preset:"):
            raw_fields = self.query_one("#add-custom-fields-input", Input).value
            parsed_fields = parse_custom_fields_shorthand(raw_fields)
            ensured_fields, auto_added_url = ensure_canonical_url_field(parsed_fields)
            raw_slug = self.query_one("#add-save-preset-input", Input).value.strip()
            save_slug = validate_preset_slug(raw_slug) if raw_slug else None
            return ExtractionPreset.CUSTOM, ensured_fields, save_slug, auto_added_url
        try:
            return ExtractionPreset(raw_val), (), None, False
        except ValueError:
            return ExtractionPreset.MENTION, (), None, False

    @on(Button.Pressed, "#btn-save")
    def _on_save_pressed(self) -> None:
        if self._preview is None:
            self.app.notify("Probe a URL before saving.", severity="warning", markup=False)
            return
        try:
            preset, fields, save_slug, _auto_added_url = self._resolve_preset_selection()
        except ValueError as exc:
            self.query_one("#add-status", Static).update(f"Invalid custom preset: {exc}")
            return
        keywords = _parse_keywords(self.query_one("#add-keywords-input", Input).value)
        allow_browser = bool(self.query_one("#add-allow-browser", Checkbox).value)
        self._set_busy(True, "Saving source to config.yaml...")
        self._save_worker(self._preview, keywords, preset, fields, save_slug, allow_browser)

    def _trigger_probe(self) -> None:
        url = self.query_one("#add-url-input", Input).value.strip()
        if not url:
            self.query_one("#add-status", Static).update("Please enter a public http(s) URL.")
            return
        try:
            preset, fields, _save_slug, auto_added_url = self._resolve_preset_selection()
        except ValueError as exc:
            self.query_one("#add-status", Static).update(f"Invalid custom preset: {exc}")
            return
        keywords = _parse_keywords(self.query_one("#add-keywords-input", Input).value)
        allow_browser = bool(self.query_one("#add-allow-browser", Checkbox).value)
        crawl_details = bool(self.query_one("#add-crawl-details", Checkbox).value)
        self._preview = None
        self._set_suggested_presets(())
        self._probed_keywords = keywords
        self._probed_preset = None
        self._probed_fields = ()
        self._probed_auto_added_url = auto_added_url
        self._probed_crawl_details = False
        self._set_busy(True, f"Probing {url}...")
        self._probe_worker(url, keywords, preset, fields, allow_browser, crawl_details)

    def _set_busy(self, busy: bool, message: str) -> None:
        self.query_one("#btn-probe", Button).disabled = busy
        self.query_one("#btn-save", Button).disabled = busy or (self._preview is None)
        self.query_one("#add-status", Static).update(message)

    @work(thread=True, exclusive=True, group="modal-probe")
    def _probe_worker(
        self,
        url: str,
        keywords: tuple[str, ...],
        preset: ExtractionPreset,
        fields: tuple[ExtractionFieldSpec, ...],
        allow_browser_fallback: bool,
        crawl_details: bool,
    ) -> None:
        try:
            with self._discovery_factory(
                user_agent=self._user_agent,
                default_rate_limit_seconds=self._default_rate_limit_seconds,
                enable_llm=True,
                environ=self._environ,
                memory_dir=self._config_path.resolve().parent / "memory",
                allow_browser_fallback=allow_browser_fallback,
            ) as discovery:
                preview = discovery.service.discover(
                    url,
                    existing_source_ids=self._existing_source_ids,
                    keywords=keywords,
                    preset=preset,
                    fields=fields,
                    allow_browser_fallback=allow_browser_fallback,
                    crawl_details=crawl_details,
                )
        except Exception as exc:
            self.app.call_from_thread(self._apply_probe_error, f"{type(exc).__name__}: {exc}")
            return
        self.app.call_from_thread(
            self._apply_probe_result,
            preview,
            preset,
            fields,
            crawl_details,
        )

    def _apply_probe_error(self, error_text: str) -> None:
        self._preview = None
        self._probed_preset = None
        self._probed_fields = ()
        self._probed_crawl_details = False
        self._set_suggested_presets(())
        table = self.query_one("#add-preview-table", DataTable)
        table.clear()
        self._set_busy(False, f"Probe failed: {error_text}")
        self.app.notify(f"Probe failed: {error_text}", severity="error", markup=False)

    def _apply_probe_result(
        self,
        preview: DiscoveryPreview,
        probed_preset: ExtractionPreset,
        probed_fields: tuple[ExtractionFieldSpec, ...],
        probed_crawl_details: bool,
    ) -> None:
        self._preview = preview
        self._probed_preset = probed_preset
        self._probed_fields = probed_fields
        self._probed_crawl_details = probed_crawl_details
        self._set_suggested_presets(preview.suggested_presets)
        contract_label = "PASS" if preview.contract_passed else "FAIL"
        lines = [
            f"Detected: {preview.source_id} ({preview.connector_type.value}) -> "
            f"{preview.base_url}  [contract: {contract_label}]"
        ]
        if self._probed_auto_added_url:
            lines.append(
                "Note: auto-included required 'url:url:required' field so scraped items "
                "pass normalization."
            )
        if preview.needs_manual_selectors:
            lines.append(
                f"Manual selectors required: Save will write starter "
                f"selectors/{preview.source_id}.yaml for customization."
            )
        for note in preview.notes:
            lines.append(f"Note: {note}")
        for violation in preview.contract_violations[:2]:
            lines.append(f"Violation: {violation}")

        table = self.query_one("#add-preview-table", DataTable)
        table.clear()
        for mention in preview.sample_mentions[:3]:
            published = (
                mention.published_at.strftime("%Y-%m-%d %H:%M")
                if mention.published_at is not None
                else "-"
            )
            author = mention.author_handle or "-"
            excerpt = _truncate_cell(mention.title or mention.body or "", 46)
            url_str = _truncate_cell(mention.canonical_url or "-", 36)
            table.add_row(
                escape(published),
                escape(author),
                escape(excerpt),
                escape(url_str),
            )

        self._set_busy(False, "\n".join(lines))
        self._sync_save_button_staleness()

    @work(thread=True, exclusive=True, group="modal-save")
    def _save_worker(
        self,
        preview: DiscoveryPreview,
        keywords: tuple[str, ...],
        preset: ExtractionPreset,
        fields: tuple[ExtractionFieldSpec, ...],
        save_slug: str | None,
        allow_browser_fallback: bool,
    ) -> tuple[DiscoveryPreview, str | None] | None:
        try:
            selector_yaml = preview.custom_selector_yaml
            if preview.needs_manual_selectors and selector_yaml is None:
                registry = build_default_registry()
                starter = registry.get_default_selector_path(
                    ConnectorType.STATIC_HTML
                ).read_text(encoding="utf-8")
                selector_yaml = (
                    f"# Starter selectors for {preview.source_id} (customize expressions below)\n"
                    f"{starter}"
                )
            source, effective_selector_yaml = build_source_config_from_preview(
                preview,
                keywords=keywords,
                preset=preset,
                fields=fields,
                allow_browser_fallback=allow_browser_fallback,
                selector_yaml_override=selector_yaml,
            )
            append_source_to_config(
                config_path=self._config_path,
                source=source,
                custom_selector_yaml=effective_selector_yaml,
            )
            persist_discovery_memory(
                preview,
                memory_dir=self._config_path.resolve().parent / "memory",
            )
            if save_slug is not None:
                save_preset_template(
                    presets_dir_for_config(self._config_path),
                    CustomPresetTemplate(slug=save_slug, fields=fields),
                )
        except Exception as exc:
            self.app.call_from_thread(self._apply_save_error, f"{type(exc).__name__}: {exc}")
            return None
        return (preview, save_slug)

    def on_worker_state_changed(self, event: Worker.StateChanged) -> None:
        if (
            event.worker.group == "modal-save"
            and event.state == WorkerState.SUCCESS
            and isinstance(event.worker.result, tuple)
            and len(event.worker.result) == 2
            and isinstance(event.worker.result[0], DiscoveryPreview)
        ):
            preview, save_slug = event.worker.result
            self._apply_save_success(preview, save_slug)

    def _apply_save_error(self, error_text: str) -> None:
        self._set_busy(False, f"Save failed: {error_text}")
        self.app.notify(f"Save failed: {error_text}", severity="error", markup=False)

    def _apply_save_success(self, preview: DiscoveryPreview, save_slug: str | None) -> None:
        message = f"Added source '{preview.source_id}' ({preview.connector_type.value})"
        if save_slug is not None:
            message = f"{message} and saved preset '{save_slug}'"
        self.app.notify(message, severity="information", markup=False)
        self.dismiss(True)


class ExportMentionsModal(ModalScreen[bool]):
    """Centered modal to export currently filtered mentions to JSONL or CSV."""

    BINDINGS = [Binding("escape", "cancel", "Cancel", show=False)]

    def __init__(
        self,
        *,
        mentions: Sequence[Mention],
        default_path: Path | None = None,
    ) -> None:
        super().__init__()
        self._mentions = tuple(mentions)
        self._default_path = default_path or Path("mentions_export.jsonl")

    def compose(self) -> ComposeResult:
        card = Vertical(classes="modal-card")
        card.border_title = "Export Filtered Mentions"
        with card:
            yield Static(
                f"{len(self._mentions)} mention(s) matched current filters.",
                classes="modal-subtitle",
                markup=False,
            )
            yield Input(
                value=str(self._default_path),
                placeholder="Output file path",
                id="export-path-input",
                classes="modal-field",
            )
            format_select: Select[str] = Select(
                (("JSON Lines (.jsonl)", "jsonl"), ("CSV (.csv)", "csv")),
                value="jsonl",
                allow_blank=False,
                id="export-format-select",
                classes="modal-field",
            )
            yield format_select
            with Horizontal(classes="modal-actions"):
                yield Button("Export", id="btn-export", classes="btn-primary")
                yield Button("Cancel", id="btn-cancel", classes="btn-secondary")

    def on_mount(self) -> None:
        self.query_one("#export-path-input", Input).focus()

    def action_cancel(self) -> None:
        self.dismiss(False)

    @on(Button.Pressed, "#btn-cancel")
    def _on_cancel_pressed(self) -> None:
        self.dismiss(False)

    @on(Select.Changed, "#export-format-select")
    def _on_format_changed(self, event: Select.Changed) -> None:
        fmt = str(event.value)
        path_input = self.query_one("#export-path-input", Input)
        current = path_input.value.strip()
        if fmt == "csv" and current.endswith(".jsonl"):
            path_input.value = f"{current[:-6]}.csv"
        elif fmt == "jsonl" and current.endswith(".csv"):
            path_input.value = f"{current[:-4]}.jsonl"

    @on(Button.Pressed, "#btn-export")
    def _on_export_pressed(self) -> None:
        self._start_export()

    @on(Input.Submitted, "#export-path-input")
    def _on_path_submitted(self) -> None:
        self._start_export()

    def _start_export(self) -> None:
        dest = self.query_one("#export-path-input", Input).value.strip()
        if not dest:
            self.app.notify("Enter a destination file path.", severity="warning", markup=False)
            return
        raw_fmt = self.query_one("#export-format-select", Select).value
        fmt = "csv" if str(raw_fmt) == "csv" else "jsonl"
        self.query_one("#btn-export", Button).disabled = True
        self._export_worker(dest, fmt)

    @work(thread=True, exclusive=True, group="modal-export")
    def _export_worker(
        self,
        destination: str,
        fmt: str,
    ) -> tuple[int, str, str] | None:
        try:
            exporter = CsvExporter() if fmt == "csv" else JsonlExporter()
            written = exporter.export(self._mentions, destination)
        except Exception as exc:
            self.app.call_from_thread(self._apply_export_error, f"{type(exc).__name__}: {exc}")
            return None
        return (written, fmt, destination)

    def on_worker_state_changed(self, event: Worker.StateChanged) -> None:
        if (
            event.worker.group == "modal-export"
            and event.state == WorkerState.SUCCESS
            and isinstance(event.worker.result, tuple)
        ):
            written, fmt, destination = event.worker.result
            self._apply_export_success(written, fmt, destination)

    def _apply_export_error(self, error_text: str) -> None:
        self.query_one("#btn-export", Button).disabled = False
        self.app.notify(f"Export failed: {error_text}", severity="error", markup=False)

    def _apply_export_success(self, written: int, fmt: str, destination: str) -> None:
        self.app.notify(
            f"Exported {written} mention(s) ({fmt}) to {destination}",
            severity="information",
            markup=False,
        )
        self.dismiss(True)


class ConfirmRemoveModal(ModalScreen[bool]):
    """Confirmation dialog before removing a source entry from config.yaml."""

    BINDINGS = [Binding("escape", "cancel", "Cancel", show=False)]

    def __init__(self, *, source_id: str) -> None:
        super().__init__()
        self._source_id = source_id

    def compose(self) -> ComposeResult:
        card = Vertical(classes="modal-card-danger")
        card.border_title = "Remove Source"
        with card:
            yield Static(
                f"Remove '{self._source_id}' from config.yaml?\n"
                "Existing mentions in the database will be preserved.",
                classes="modal-subtitle",
                markup=False,
            )
            with Horizontal(classes="modal-actions"):
                yield Button("Remove", id="btn-confirm-remove", classes="btn-danger")
                yield Button("Cancel", id="btn-cancel-remove", classes="btn-secondary")

    def on_mount(self) -> None:
        self.query_one("#btn-cancel-remove", Button).focus()

    def action_cancel(self) -> None:
        self.dismiss(False)

    @on(Button.Pressed, "#btn-cancel-remove")
    def _on_cancel_pressed(self) -> None:
        self.dismiss(False)

    @on(Button.Pressed, "#btn-confirm-remove")
    def _on_confirm_pressed(self) -> None:
        self.dismiss(True)


_CHANGE_TYPE_COLORS: dict[ChangeEventType, str] = {
    ChangeEventType.ADDED: "#a6e3a1",
    ChangeEventType.CHANGED: "#f9e2af",
    ChangeEventType.REMOVED: "#f38ba8",
}


def _format_modal_change_transition(event: ChangeEvent) -> str:
    if event.event_type == ChangeEventType.ADDED:
        return f"+ {_truncate_cell(event.new_value or event.title or '-', 34)}"
    if event.event_type == ChangeEventType.REMOVED:
        return f"- {_truncate_cell(event.old_value or event.title or '-', 34)}"
    old_part = _truncate_cell(event.old_value or "-", 16)
    new_part = _truncate_cell(event.new_value or "-", 16)
    return f"{old_part} -> {new_part}"


class ChangesModal(ModalScreen[None]):
    """Modal displaying recent detected ChangeEvents for a source or the full workspace."""

    DEFAULT_CSS = """
    ChangesModal {
        align: center middle;
        background: #11111b 78%;
    }
    #changes-modal-card {
        width: 92%;
        max-width: 108;
        height: 86%;
        max-height: 94%;
        padding: 0 1;
    }
    #changes-empty {
        color: #a6adc8;
        margin-bottom: 1;
    }
    #changes-table {
        height: 1fr;
        width: 1fr;
        background: #1e1e2e;
        border: round #45475a;
    }
    #changes-actions {
        margin-top: 0;
    }
    """

    BINDINGS = [Binding("escape", "close", "Close", show=False)]

    def __init__(
        self,
        *,
        events: Sequence[ChangeEvent],
        source_id: str | None = None,
    ) -> None:
        super().__init__()
        self._events = tuple(events)
        self._source_id = source_id

    def compose(self) -> ComposeResult:
        scope_label = f"source '{self._source_id}'" if self._source_id else "all sources"
        card = Vertical(id="changes-modal-card", classes="modal-card")
        card.border_title = f"Detected Changes — {self._source_id or 'All Sources'}"
        with card:
            yield Static(
                f"{len(self._events)} recent change event(s) for {scope_label}.",
                classes="modal-subtitle",
                markup=False,
            )
            empty_notice = Static(
                "No change events recorded yet for this scope.",
                id="changes-empty",
                markup=False,
            )
            empty_notice.display = len(self._events) == 0
            yield empty_notice
            table: DataTable[str] = DataTable(
                id="changes-table",
                cursor_type="row",
                zebra_stripes=True,
            )
            table.display = len(self._events) > 0
            yield table
            with Horizontal(id="changes-actions", classes="modal-actions"):
                yield Button("Close", id="btn-changes-close", classes="btn-primary")

    def on_mount(self) -> None:
        table = self.query_one("#changes-table", DataTable)
        table.add_columns("Detected", "Source", "Type", "Field", "Old -> New", "Delta", "Item")
        for ev in self._events:
            detected = ev.detected_at.strftime("%m-%d %H:%M")
            color = _CHANGE_TYPE_COLORS.get(ev.event_type, "#cdd6f4")
            type_badge = f"[{color}]{escape(ev.event_type.value)}[/]"
            delta = f"{ev.delta_pct:+.1f}%" if ev.delta_pct is not None else "-"
            item_label = _truncate_cell(ev.title or ev.external_id, 28)
            table.add_row(
                escape(detected),
                escape(ev.source_id),
                type_badge,
                escape(ev.field_name or "-"),
                escape(_format_modal_change_transition(ev)),
                escape(delta),
                escape(item_label),
                key=str(ev.event_id),
            )
        if self._events:
            table.focus()
        else:
            self.query_one("#btn-changes-close", Button).focus()

    def action_close(self) -> None:
        self.dismiss(None)

    @on(Button.Pressed, "#btn-changes-close")
    def _on_close_pressed(self) -> None:
        self.dismiss(None)
