from __future__ import annotations

from collections.abc import Callable, Collection, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from types import TracebackType
from typing import Protocol

from dotenv import dotenv_values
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
from faramir.domain.enums import ConnectorType
from faramir.domain.healing import LlmProbeResult
from faramir.domain.models import Mention, SourceConfig
from faramir.domain.schemas import ExtractionPreset
from faramir.infrastructure.exports import CsvExporter, JsonlExporter
from faramir.infrastructure.llm import probe_llm_endpoint
from faramir.interfaces.bootstrap import (
    append_source_to_config,
    build_discovery_service,
    save_llm_env_settings,
)

LlmProbeFn = Callable[[str, str, str | None], LlmProbeResult]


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
        allow_browser_fallback: bool = False,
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
        user_agent: str = "FaramirBot/0.1",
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
        self._probed_preset: ExtractionPreset = ExtractionPreset.MENTION

    def compose(self) -> ComposeResult:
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
                    (
                        ("Preset: Mention (default)", ExtractionPreset.MENTION.value),
                        ("Preset: Article / Changelog", ExtractionPreset.ARTICLE.value),
                        ("Preset: Product Catalog", ExtractionPreset.PRODUCT.value),
                        ("Preset: Job Board", ExtractionPreset.JOB.value),
                    ),
                    value=ExtractionPreset.MENTION.value,
                    allow_blank=False,
                    id="add-preset-select",
                    classes="modal-field",
                )
                yield preset_select
                yield Input(
                    placeholder="Optional keywords (comma-separated)",
                    id="add-keywords-input",
                    classes="modal-field",
                )
                yield Checkbox(
                    "Allow JS browser fallback",
                    value=False,
                    id="add-allow-browser",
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

    def _selected_preset(self) -> ExtractionPreset:
        raw_val = self.query_one("#add-preset-select", Select).value
        try:
            return ExtractionPreset(str(raw_val))
        except ValueError:
            return ExtractionPreset.MENTION

    @on(Button.Pressed, "#btn-save")
    def _on_save_pressed(self) -> None:
        if self._preview is None:
            self.app.notify(escape("Probe a URL before saving."), severity="warning")
            return
        keywords = _parse_keywords(self.query_one("#add-keywords-input", Input).value)
        preset = self._selected_preset()
        allow_browser = bool(self.query_one("#add-allow-browser", Checkbox).value)
        self._set_busy(True, "Saving source to config.yaml...")
        self._save_worker(self._preview, keywords, preset, allow_browser)

    def _trigger_probe(self) -> None:
        url = self.query_one("#add-url-input", Input).value.strip()
        if not url:
            self.query_one("#add-status", Static).update("Please enter a public http(s) URL.")
            return
        keywords = _parse_keywords(self.query_one("#add-keywords-input", Input).value)
        preset = self._selected_preset()
        allow_browser = bool(self.query_one("#add-allow-browser", Checkbox).value)
        self._preview = None
        self._probed_keywords = keywords
        self._probed_preset = preset
        self._set_busy(True, f"Probing {url}...")
        self._probe_worker(url, keywords, preset, allow_browser)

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
        allow_browser_fallback: bool,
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
                    allow_browser_fallback=allow_browser_fallback,
                )
        except Exception as exc:
            self.app.call_from_thread(self._apply_probe_error, f"{type(exc).__name__}: {exc}")
            return
        self.app.call_from_thread(self._apply_probe_result, preview)

    def _apply_probe_error(self, error_text: str) -> None:
        self._preview = None
        table = self.query_one("#add-preview-table", DataTable)
        table.clear()
        self._set_busy(False, f"Probe failed: {error_text}")
        self.app.notify(escape(f"Probe failed: {error_text}"), severity="error")

    def _apply_probe_result(self, preview: DiscoveryPreview) -> None:
        self._preview = preview
        contract_label = "PASS" if preview.contract_passed else "FAIL"
        lines = [
            f"Detected: {preview.source_id} ({preview.connector_type.value}) -> "
            f"{preview.base_url}  [contract: {contract_label}]"
        ]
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

    @work(thread=True, exclusive=True, group="modal-save")
    def _save_worker(
        self,
        preview: DiscoveryPreview,
        keywords: tuple[str, ...],
        preset: ExtractionPreset,
        allow_browser_fallback: bool,
    ) -> DiscoveryPreview | None:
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
            source = SourceConfig(
                source_id=preview.source_id,
                connector_type=preview.connector_type,
                base_url=preview.base_url,
                keywords=keywords,
                preset=preset,
                allow_browser_fallback=allow_browser_fallback,
                selector_path=(
                    f"selectors/{preview.source_id}.yaml"
                    if selector_yaml is not None
                    else None
                ),
            )
            append_source_to_config(
                config_path=self._config_path,
                source=source,
                custom_selector_yaml=selector_yaml,
            )
        except Exception as exc:
            self.app.call_from_thread(self._apply_save_error, f"{type(exc).__name__}: {exc}")
            return None
        return preview

    def on_worker_state_changed(self, event: Worker.StateChanged) -> None:
        if (
            event.worker.group == "modal-save"
            and event.state == WorkerState.SUCCESS
            and isinstance(event.worker.result, DiscoveryPreview)
        ):
            self._apply_save_success(event.worker.result)

    def _apply_save_error(self, error_text: str) -> None:
        self._set_busy(False, f"Save failed: {error_text}")
        self.app.notify(escape(f"Save failed: {error_text}"), severity="error")

    def _apply_save_success(self, preview: DiscoveryPreview) -> None:
        self.app.notify(
            escape(f"Added source '{preview.source_id}' ({preview.connector_type.value})"),
            severity="information",
        )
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
            self.app.notify(escape("Enter a destination file path."), severity="warning")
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
        self.app.notify(escape(f"Export failed: {error_text}"), severity="error")

    def _apply_export_success(self, written: int, fmt: str, destination: str) -> None:
        self.app.notify(
            escape(f"Exported {written} mention(s) ({fmt}) to {destination}"),
            severity="information",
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


@dataclass(frozen=True)
class LlmSettingsResult:
    """Sanitized outcome returned when BYOK LLM settings are saved or cleared."""

    cleared: bool
    base_url: str
    model: str
    api_key: str | None
    keep_existing_key: bool


class LlmSettingsModal(ModalScreen[LlmSettingsResult | None]):
    """Centered modal to configure BYOK OpenAI-compatible LLM credentials in sibling .env."""

    BINDINGS = [Binding("escape", "cancel", "Cancel", show=False)]

    def __init__(
        self,
        *,
        env_path: Path,
        current_base_url: str = "",
        current_model: str = "",
        has_api_key: bool = False,
        existing_api_key: str | None = None,
        probe_fn: LlmProbeFn | None = None,
    ) -> None:
        super().__init__()
        self._env_path = env_path
        self._current_base_url = current_base_url
        self._current_model = current_model
        self._has_api_key = has_api_key
        self._existing_api_key = (
            existing_api_key.strip() if existing_api_key and existing_api_key.strip() else None
        )
        self._probe_fn: LlmProbeFn = probe_fn or probe_llm_endpoint

    def compose(self) -> ComposeResult:
        card = Vertical(classes="modal-card")
        card.border_title = "BYOK LLM Settings (Heal & Static HTML)"
        key_placeholder = (
            "API Key configured (leave blank to keep existing key)"
            if self._has_api_key
            else "API Key (sk-... or leave blank for local Ollama)"
        )
        with card:
            yield Static(
                f"Saved privately to {self._env_path} (gitignored, never stored in config.yaml).\n"
                "Works with OpenAI, OpenRouter, Groq, DeepSeek, Ollama, "
                "or any OpenAI-compatible API.",
                classes="modal-subtitle",
                markup=False,
            )
            yield Input(
                value=self._current_base_url,
                placeholder="Base URL (e.g. https://api.openai.com/v1)",
                id="llm-base-url-input",
                classes="modal-field",
            )
            yield Input(
                value=self._current_model,
                placeholder="Model (e.g. gpt-4o-mini, deepseek/deepseek-chat)",
                id="llm-model-input",
                classes="modal-field",
            )
            yield Input(
                value="",
                placeholder=key_placeholder,
                password=True,
                id="llm-api-key-input",
                classes="modal-field",
            )
            yield Static("", id="llm-status", markup=False)
            with Horizontal(classes="modal-actions"):
                yield Button("Test", id="btn-byok-test", classes="btn-secondary")
                yield Button("Save", id="btn-llm-save", classes="btn-primary")
                yield Button("Clear", id="btn-llm-clear", classes="btn-danger")
                yield Button("Cancel", id="btn-llm-cancel", classes="btn-secondary")

    def on_mount(self) -> None:
        self.query_one("#llm-base-url-input", Input).focus()

    def action_cancel(self) -> None:
        self.dismiss(None)

    @on(Button.Pressed, "#btn-llm-cancel")
    def _on_cancel_pressed(self) -> None:
        self.dismiss(None)

    @on(Button.Pressed, "#btn-llm-save")
    def _on_save_pressed(self) -> None:
        self._start_save()

    @on(Input.Submitted, "#llm-api-key-input")
    def _on_key_submitted(self) -> None:
        self._start_save()

    @on(Button.Pressed, "#btn-byok-test")
    def _on_test_pressed(self) -> None:
        self._start_probe()

    @on(Button.Pressed, "#btn-llm-clear")
    def _on_clear_pressed(self) -> None:
        self._set_busy(True, "Clearing BYOK LLM settings...")
        self._clear_worker()

    def _set_busy(self, busy: bool, message: str) -> None:
        self.query_one("#btn-byok-test", Button).disabled = busy
        self.query_one("#btn-llm-save", Button).disabled = busy
        self.query_one("#btn-llm-clear", Button).disabled = busy
        status = self.query_one("#llm-status", Static)
        status.remove_class("status-ok", "status-err")
        status.update(message)

    def _resolve_saved_api_key(self) -> str | None:
        if self._existing_api_key:
            return self._existing_api_key
        if self._env_path.is_file():
            raw = dotenv_values(self._env_path).get("FARAMIR_LLM_API_KEY")
            if isinstance(raw, str) and raw.strip():
                return raw.strip()
        return None

    def _start_probe(self) -> None:
        base_url = self.query_one("#llm-base-url-input", Input).value.strip()
        model = self.query_one("#llm-model-input", Input).value.strip()
        typed_key = self.query_one("#llm-api-key-input", Input).value.strip()
        effective_key = typed_key or (self._resolve_saved_api_key() if self._has_api_key else None)
        if not base_url:
            self._apply_probe_result(False, "Enter a Base URL before testing.")
            return
        self._set_busy(True, "Testing LLM connection...")
        self._probe_worker(base_url, model, effective_key)

    @work(thread=True, exclusive=True, group="modal-llm-probe")
    def _probe_worker(self, base_url: str, model: str, api_key: str | None) -> None:
        try:
            result = self._probe_fn(base_url, model, api_key)
        except Exception as exc:
            self.app.call_from_thread(
                self._apply_probe_result,
                False,
                f"Connection test failed ({type(exc).__name__}).",
            )
            return
        safe_message = result.message.replace(api_key, "[redacted]") if api_key else result.message
        self.app.call_from_thread(self._apply_probe_result, result.ok, safe_message)

    def _apply_probe_result(self, ok: bool, message: str) -> None:
        self._set_busy(False, message)
        status = self.query_one("#llm-status", Static)
        status.set_class(ok, "status-ok")
        status.set_class(not ok, "status-err")

    def _start_save(self) -> None:
        base_url = self.query_one("#llm-base-url-input", Input).value.strip()
        model = self.query_one("#llm-model-input", Input).value.strip()
        raw_key = self.query_one("#llm-api-key-input", Input).value.strip()
        keep_existing = bool(self._has_api_key and not raw_key)
        self._set_busy(True, f"Saving settings to {self._env_path.name}...")
        self._save_worker(base_url, model, raw_key or None, keep_existing)

    @work(thread=True, exclusive=True, group="modal-llm-save")
    def _save_worker(
        self,
        base_url: str,
        model: str,
        api_key: str | None,
        keep_existing: bool,
    ) -> LlmSettingsResult | None:
        try:
            save_llm_env_settings(
                env_path=self._env_path,
                base_url=base_url,
                model=model,
                api_key=api_key,
                keep_existing_key=keep_existing,
            )
        except Exception as exc:
            self.app.call_from_thread(self._apply_error, f"{type(exc).__name__}: {exc}")
            return None
        return LlmSettingsResult(
            cleared=False,
            base_url=base_url,
            model=model,
            api_key=api_key,
            keep_existing_key=keep_existing,
        )

    @work(thread=True, exclusive=True, group="modal-llm-save")
    def _clear_worker(self) -> LlmSettingsResult | None:
        try:
            save_llm_env_settings(env_path=self._env_path, clear=True)
        except Exception as exc:
            self.app.call_from_thread(self._apply_error, f"{type(exc).__name__}: {exc}")
            return None
        return LlmSettingsResult(
            cleared=True,
            base_url="",
            model="",
            api_key=None,
            keep_existing_key=False,
        )

    def on_worker_state_changed(self, event: Worker.StateChanged) -> None:
        if (
            event.worker.group == "modal-llm-save"
            and event.state == WorkerState.SUCCESS
            and isinstance(event.worker.result, LlmSettingsResult)
        ):
            self.dismiss(event.worker.result)

    def _apply_error(self, error_text: str) -> None:
        self._set_busy(False, f"Error: {error_text}")
        self.app.notify(escape(error_text), severity="error")
