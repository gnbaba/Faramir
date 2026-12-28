from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path

from dotenv import dotenv_values
from textual import on, work
from textual.app import ComposeResult
from textual.binding import Binding
from textual.containers import Horizontal, Vertical, VerticalScroll
from textual.markup import escape
from textual.screen import ModalScreen
from textual.widgets import Button, Checkbox, Input, OptionList, Select, Static
from textual.widgets.option_list import Option
from textual.worker import Worker, WorkerState

from faramir.domain.healing import LlmProbeResult
from faramir.domain.llm_catalog import (
    LLM_PROVIDER_PRESETS,
    ModelRecommendation,
    ModelTier,
    classify_llm_model,
    detect_key_provider_mismatch,
    detect_provider_preset,
    get_provider_preset,
    mask_api_key,
    normalize_provider_base_url,
    rank_llm_models,
    scrub_secrets,
)
from faramir.infrastructure.config import detect_llm_env_shadowing
from faramir.infrastructure.llm import (
    LlmBudgetAndCircuitGuard,
    LlmModelListResult,
    list_llm_models,
    llm_usage_path_for_workspace,
    probe_llm_endpoint,
)
from faramir.interfaces.bootstrap import save_llm_env_settings

LlmProbeFn = Callable[[str, str, str | None], LlmProbeResult]
LlmListModelsFn = Callable[[str, str | None], LlmModelListResult]

_MIN_MAX_TOKENS = 512
_MAX_MAX_TOKENS = 32768

_TIER_BADGES: dict[ModelTier, str] = {
    ModelTier.SUGGESTED: "[#a6e3a1]★ SUGGESTED[/]",
    ModelTier.STANDARD: "[#a6adc8]• STANDARD[/] ",
    ModelTier.CAUTION: "[#f9e2af]⚠ CAUTION[/]  ",
    ModelTier.AVOID: "[#f38ba8]✗ AVOID[/]    ",
}


@dataclass(frozen=True)
class LlmSettingsResult:
    """Sanitized outcome returned when BYOK LLM settings are saved or cleared."""

    cleared: bool
    base_url: str
    model: str
    api_key: str | None
    keep_existing_key: bool
    max_tokens: int | None = None
    disable_thinking: bool = False


class ModelPickerModal(ModalScreen[str | None]):
    """Stacked searchable model catalog picker sorted by advisory suitability tier."""

    BINDINGS = [Binding("escape", "cancel", "Cancel", show=False)]

    def __init__(
        self,
        *,
        recommendations: Sequence[ModelRecommendation],
        current_model: str = "",
    ) -> None:
        super().__init__()
        self._all_recommendations: tuple[ModelRecommendation, ...] = tuple(recommendations)
        self._current_model = current_model.strip()
        self._visible: list[ModelRecommendation] = []

    def compose(self) -> ComposeResult:
        card = Vertical(id="model-picker-card", classes="modal-card model-picker-card")
        card.border_title = "Browse Provider Models"
        with card:
            yield Input(
                placeholder="Filter models (e.g. flash, deepseek, llama)...",
                id="model-picker-search",
                classes="modal-field",
            )
            with Horizontal(classes="picker-filter-row"):
                yield Checkbox(
                    "Show Avoid models",
                    value=False,
                    id="model-picker-show-avoid",
                    compact=True,
                )
                yield Static("", id="model-picker-count", markup=False)
            yield OptionList(id="model-picker-list", markup=True)
            with Horizontal(id="picker-actions", classes="modal-actions"):
                yield Button("Select", id="btn-picker-select", classes="btn-primary")
                yield Button("Cancel", id="btn-picker-cancel", classes="btn-secondary")

    def on_mount(self) -> None:
        self._refresh_options()
        self.query_one("#model-picker-search", Input).focus()

    def action_cancel(self) -> None:
        self.dismiss(None)

    @on(Button.Pressed, "#btn-picker-cancel")
    def _on_cancel_pressed(self) -> None:
        self.dismiss(None)

    @on(Input.Changed, "#model-picker-search")
    def _on_search_changed(self) -> None:
        self._refresh_options()

    @on(Checkbox.Changed, "#model-picker-show-avoid")
    def _on_show_avoid_changed(self) -> None:
        self._refresh_options()

    @on(OptionList.OptionSelected, "#model-picker-list")
    def _on_option_selected(self, event: OptionList.OptionSelected) -> None:
        self._dismiss_index(event.option_index)

    @on(Button.Pressed, "#btn-picker-select")
    def _on_select_pressed(self) -> None:
        option_list = self.query_one("#model-picker-list", OptionList)
        self._dismiss_index(option_list.highlighted)

    @on(Input.Submitted, "#model-picker-search")
    def _on_search_submitted(self) -> None:
        option_list = self.query_one("#model-picker-list", OptionList)
        idx = 0 if option_list.highlighted is None else option_list.highlighted
        self._dismiss_index(idx)

    def _dismiss_index(self, index: int | None) -> None:
        if index is None or not (0 <= index < len(self._visible)):
            return
        self.dismiss(self._visible[index].model_id)

    def _format_option(self, rec: ModelRecommendation) -> str:
        badge = _TIER_BADGES[rec.tier]
        safe_id = escape(rec.model_id)
        if rec.reason:
            return f"{badge}  {safe_id}  [#6c7086]({escape(rec.reason)})[/]"
        return f"{badge}  {safe_id}"

    def _refresh_options(self) -> None:
        query = self.query_one("#model-picker-search", Input).value.strip().lower()
        show_avoid = self.query_one("#model-picker-show-avoid", Checkbox).value

        hidden_avoid = 0
        visible: list[ModelRecommendation] = []
        for rec in self._all_recommendations:
            if rec.tier == ModelTier.AVOID and not show_avoid:
                hidden_avoid += 1
                continue
            if query and (
                query not in rec.model_id.lower()
                and query not in rec.tier.value
                and query not in rec.reason.lower()
            ):
                continue
            visible.append(rec)

        self._visible = visible
        option_list = self.query_one("#model-picker-list", OptionList)
        option_list.clear_options()
        option_list.add_options([Option(self._format_option(rec)) for rec in visible])

        if visible:
            highlight_idx = 0
            if self._current_model:
                for idx, rec in enumerate(visible):
                    if rec.model_id == self._current_model:
                        highlight_idx = idx
                        break
            option_list.highlighted = highlight_idx

        self.query_one("#btn-picker-select", Button).disabled = not visible
        count_text = f"{len(visible)} shown"
        if hidden_avoid > 0 and not show_avoid:
            count_text = f"{count_text} ({hidden_avoid} avoid hidden)"
        self.query_one("#model-picker-count", Static).update(count_text)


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
        current_max_tokens: int | None = None,
        current_disable_thinking: bool = False,
        list_models_fn: LlmListModelsFn | None = None,
        inherited_os_env: Mapping[str, str] | None = None,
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
        self._current_max_tokens = current_max_tokens
        self._current_disable_thinking = bool(current_disable_thinking)
        self._list_models_fn: LlmListModelsFn = list_models_fn or list_llm_models
        self._inherited_os_env = inherited_os_env
        self._initial_preset = detect_provider_preset(self._current_base_url)
        self._syncing_provider = False
        self._pending_save_signature: tuple[str, str, str, str, bool] | None = None
        self._pending_clear_confirm = False

    def compose(self) -> ComposeResult:
        card = Vertical(id="llm-modal-card", classes="modal-card llm-modal-card")
        card.border_title = "BYOK LLM Settings (Heal & Static HTML)"
        key_placeholder = (
            "API Key configured (leave blank to keep existing key)"
            if self._has_api_key
            else "API Key (sk-... or leave blank for local Ollama)"
        )
        preset_options = tuple((preset.label, preset.key) for preset in LLM_PROVIDER_PRESETS)
        initial_preset = self._initial_preset
        saved_key = self._resolve_saved_api_key() if self._has_api_key else None
        masked_preview = mask_api_key(saved_key)
        shadowed_vars = detect_llm_env_shadowing(
            self._env_path,
            inherited_os_env=self._inherited_os_env,
        )

        with card:
            with VerticalScroll(id="llm-settings-scroll"):
                yield Static(
                    f"Saved to {self._env_path.name} (gitignored) | Current key: {masked_preview}",
                    id="llm-key-preview",
                    classes="modal-subtitle",
                    markup=False,
                )
                if shadowed_vars:
                    yield Static(
                        "Warning: OS environment shadows .env for: "
                        + ", ".join(shadowed_vars),
                        id="llm-shadow-warning",
                        classes="status-err",
                        markup=False,
                    )
                provider_select: Select[str] = Select(
                    preset_options,
                    value=initial_preset,
                    allow_blank=False,
                    id="llm-provider-select",
                    classes="modal-field",
                )
                yield provider_select
                yield Input(
                    value=self._current_base_url,
                    placeholder="Base URL (e.g. https://api.openai.com/v1)",
                    id="llm-base-url-input",
                    classes="modal-field",
                )
                yield Input(
                    value="",
                    placeholder=key_placeholder,
                    password=True,
                    id="llm-api-key-input",
                    classes="modal-field",
                )
                with Horizontal(classes="llm-row"):
                    yield Input(
                        value=self._current_model,
                        placeholder="Model (e.g. gpt-4o-mini, deepseek/deepseek-chat)",
                        id="llm-model-input",
                        classes="llm-row-input",
                    )
                    yield Button(
                        "Browse",
                        id="btn-llm-browse",
                        classes="btn-secondary llm-browse-btn",
                    )
                with Horizontal(classes="llm-tuning-row"):
                    yield Input(
                        value=(
                            str(self._current_max_tokens)
                            if self._current_max_tokens is not None
                            else ""
                        ),
                        placeholder="8192 (512-32768)",
                        id="llm-max-tokens-input",
                        classes="llm-max-tokens-input",
                    )
                    yield Checkbox(
                        "Disable thinking",
                        value=self._current_disable_thinking,
                        id="llm-disable-thinking",
                        compact=True,
                    )
                yield Static(
                    self._format_model_hint(self._current_model),
                    id="llm-model-hint",
                    markup=False,
                )
                yield Static("", id="llm-status", markup=False)
            with Horizontal(id="llm-actions", classes="modal-actions"):
                yield Button("Test", id="btn-byok-test", classes="btn-secondary")
                yield Button("Save", id="btn-llm-save", classes="btn-primary")
                yield Button("Clear", id="btn-llm-clear", classes="btn-danger")
                yield Button("Cancel", id="btn-llm-cancel", classes="btn-secondary")

    def on_mount(self) -> None:
        self.query_one("#llm-base-url-input", Input).focus()

    def _reset_confirmations(self) -> None:
        self._pending_save_signature = None
        self._pending_clear_confirm = False

    def _active_secrets(self, extra: str | None = None) -> tuple[str, ...]:
        secrets: list[str] = []
        if extra and extra.strip():
            secrets.append(extra.strip())
        if self._existing_api_key:
            secrets.append(self._existing_api_key)
        typed = self.query_one("#llm-api-key-input", Input).value.strip()
        if typed:
            secrets.append(typed)
        return tuple(dict.fromkeys(secrets))

    def action_cancel(self) -> None:
        self._reset_confirmations()
        self.dismiss(None)

    @on(Button.Pressed, "#btn-llm-cancel")
    def _on_cancel_pressed(self) -> None:
        self._reset_confirmations()
        self.dismiss(None)

    @on(Button.Pressed, "#btn-llm-save")
    def _on_save_pressed(self) -> None:
        self._start_save()

    @on(Input.Submitted, "#llm-api-key-input")
    def _on_key_submitted(self) -> None:
        self._start_save()

    @on(Button.Pressed, "#btn-byok-test")
    def _on_test_pressed(self) -> None:
        self._reset_confirmations()
        self._start_probe()

    @on(Button.Pressed, "#btn-llm-browse")
    def _on_browse_pressed(self) -> None:
        self._reset_confirmations()
        self._start_browse()

    @on(Button.Pressed, "#btn-llm-clear")
    def _on_clear_pressed(self) -> None:
        if self._has_api_key and not self._pending_clear_confirm:
            self._pending_clear_confirm = True
            self._pending_save_signature = None
            masked = mask_api_key(self._resolve_saved_api_key())
            self._apply_probe_result(
                False,
                f"Confirm: click Clear again to remove saved LLM key ({masked}) "
                f"from {self._env_path.name}",
            )
            return
        self._reset_confirmations()
        self._set_busy(True, "Clearing BYOK LLM settings...")
        self._clear_worker()

    @on(Select.Changed, "#llm-provider-select")
    def _on_provider_changed(self, event: Select.Changed) -> None:
        if self._syncing_provider or not isinstance(event.value, str):
            return
        self._reset_confirmations()
        preset = get_provider_preset(event.value)
        if preset is None or preset.key == "custom":
            return
        url_input = self.query_one("#llm-base-url-input", Input)
        model_input = self.query_one("#llm-model-input", Input)
        self._syncing_provider = True
        try:
            with url_input.prevent(Input.Changed):
                url_input.value = preset.base_url
            if preset.default_model:
                with model_input.prevent(Input.Changed):
                    model_input.value = preset.default_model
                self.query_one("#llm-model-hint", Static).update(
                    self._format_model_hint(preset.default_model)
                )
        finally:
            self._syncing_provider = False

    @on(Input.Changed, "#llm-base-url-input")
    def _on_base_url_changed(self, event: Input.Changed) -> None:
        if self._syncing_provider:
            return
        self._reset_confirmations()
        detected = detect_provider_preset(event.value)
        provider_select: Select[str] = self.query_one("#llm-provider-select", Select)
        if provider_select.value == detected:
            return
        self._syncing_provider = True
        try:
            with provider_select.prevent(Select.Changed):
                provider_select.value = detected
        finally:
            self._syncing_provider = False

    @on(Input.Changed, "#llm-api-key-input")
    def _on_api_key_changed(self, _event: Input.Changed) -> None:
        self._reset_confirmations()

    @on(Input.Changed, "#llm-max-tokens-input")
    def _on_max_tokens_changed(self, _event: Input.Changed) -> None:
        self._reset_confirmations()

    @on(Input.Changed, "#llm-model-input")
    def _on_model_changed(self, event: Input.Changed) -> None:
        self._reset_confirmations()
        self.query_one("#llm-model-hint", Static).update(self._format_model_hint(event.value))

    @staticmethod
    def _format_model_hint(model_id: str) -> str:
        cleaned = model_id.strip()
        if not cleaned:
            return ""
        rec = classify_llm_model(cleaned)
        if not rec.reason:
            return ""
        prefix = {
            ModelTier.SUGGESTED: "Suggested",
            ModelTier.CAUTION: "Caution",
            ModelTier.AVOID: "Avoid",
        }.get(rec.tier, "Note")
        return f"{prefix}: {rec.reason}"

    def _set_busy(self, busy: bool, message: str) -> None:
        self.query_one("#btn-llm-browse", Button).disabled = busy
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

    def _resolve_effective_key(self) -> str | None:
        typed_key = self.query_one("#llm-api-key-input", Input).value.strip()
        return typed_key or (self._resolve_saved_api_key() if self._has_api_key else None)

    def _start_probe(self) -> None:
        base_url = self.query_one("#llm-base-url-input", Input).value.strip()
        model = self.query_one("#llm-model-input", Input).value.strip()
        effective_key = self._resolve_effective_key()
        if not base_url:
            self._apply_probe_result(False, "Enter a Base URL before testing.")
            return
        self._set_busy(True, "Testing LLM connection...")
        self._probe_worker(base_url, model, effective_key)

    @work(thread=True, exclusive=True, group="modal-llm-probe")
    def _probe_worker(self, base_url: str, model: str, api_key: str | None) -> None:
        secrets = (api_key,) if api_key else ()
        try:
            result = self._probe_fn(base_url, model, api_key)
        except Exception as exc:
            self.app.call_from_thread(
                self._apply_probe_result,
                False,
                f"Connection test failed ({type(exc).__name__}).",
            )
            return
        if result.ok:
            usage_path = llm_usage_path_for_workspace(config_dir=self._env_path.resolve().parent)
            if usage_path is not None:
                LlmBudgetAndCircuitGuard(usage_path).reset_circuit_breaker()
        safe_message = scrub_secrets(result.message, secrets)
        if result.warning:
            safe_message = f"{safe_message} — {scrub_secrets(result.warning, secrets)}"
        self.app.call_from_thread(self._apply_probe_result, result.ok, safe_message)

    def _start_browse(self) -> None:
        base_url = self.query_one("#llm-base-url-input", Input).value.strip()
        effective_key = self._resolve_effective_key()
        if not base_url:
            self._apply_probe_result(False, "Enter a Base URL before browsing models.")
            return
        self._set_busy(True, "Fetching /models catalog...")
        self._browse_worker(base_url, effective_key)

    @work(thread=True, exclusive=True, group="modal-llm-browse")
    def _browse_worker(self, base_url: str, api_key: str | None) -> None:
        secrets = (api_key,) if api_key else ()
        try:
            result = self._list_models_fn(base_url, api_key)
        except Exception as exc:
            msg = f"Model discovery failed ({type(exc).__name__})."
            safe_msg = scrub_secrets(msg, secrets)
            self.app.call_from_thread(self._apply_probe_result, False, safe_msg)
            return
        safe_message = scrub_secrets(result.message, secrets)
        self.app.call_from_thread(self._on_models_loaded, result.ok, result.models, safe_message)

    def _on_models_loaded(self, ok: bool, models: tuple[str, ...], message: str) -> None:
        if not ok:
            self._apply_probe_result(False, message)
            return
        if not models:
            self._apply_probe_result(
                False,
                message or "No models returned by /models. Type your Model ID manually.",
            )
            return
        self._apply_probe_result(True, message)
        ranked = rank_llm_models(models)
        current_model = self.query_one("#llm-model-input", Input).value.strip()
        self.app.push_screen(
            ModelPickerModal(recommendations=ranked, current_model=current_model),
            callback=self._on_model_picked,
        )

    def _on_model_picked(self, selected_model: str | None) -> None:
        if not selected_model:
            return
        model_input = self.query_one("#llm-model-input", Input)
        model_input.value = selected_model
        self.query_one("#llm-model-hint", Static).update(self._format_model_hint(selected_model))
        self._apply_probe_result(True, f"Selected model: {selected_model}")

    def _apply_probe_result(self, ok: bool, message: str) -> None:
        self._set_busy(False, message)
        status = self.query_one("#llm-status", Static)
        status.set_class(ok, "status-ok")
        status.set_class(not ok, "status-err")

    def _start_save(self) -> None:
        base_url = self.query_one("#llm-base-url-input", Input).value.strip()
        model = self.query_one("#llm-model-input", Input).value.strip()
        raw_key = self.query_one("#llm-api-key-input", Input).value.strip()
        raw_max_tokens = self.query_one("#llm-max-tokens-input", Input).value.strip()
        disable_thinking = self.query_one("#llm-disable-thinking", Checkbox).value

        parsed_max_tokens: int | None = None
        if raw_max_tokens:
            range_err = (
                f"Max Tokens must be an integer between {_MIN_MAX_TOKENS} and {_MAX_MAX_TOKENS}."
            )
            try:
                parsed_max_tokens = int(raw_max_tokens)
            except ValueError:
                self._apply_probe_result(False, range_err)
                return
            if not (_MIN_MAX_TOKENS <= parsed_max_tokens <= _MAX_MAX_TOKENS):
                self._apply_probe_result(False, range_err)
                return

        keep_existing = bool(self._has_api_key and not raw_key)
        saved_key = self._resolve_saved_api_key() if self._has_api_key else None
        masked_saved = mask_api_key(saved_key)
        current_preset = detect_provider_preset(base_url)
        provider_switched = (
            self._initial_preset != "custom" and current_preset != self._initial_preset
        ) or (
            bool(self._current_base_url.strip())
            and normalize_provider_base_url(base_url)
            != normalize_provider_base_url(self._current_base_url)
        )
        effective_key_for_check = raw_key or (saved_key if keep_existing else "") or ""
        mismatch_warning = detect_key_provider_mismatch(effective_key_for_check, base_url)

        confirm_warnings: list[str] = []
        if self._has_api_key and not raw_key and provider_switched:
            old_preset = get_provider_preset(self._initial_preset)
            new_preset = get_provider_preset(current_preset)
            old_label = old_preset.label if old_preset else self._initial_preset
            new_label = new_preset.label if new_preset else current_preset
            confirm_warnings.append(
                f"Provider switched ({old_label} -> {new_label}) with blank API key — "
                f"enter a new key or click Save again to confirm keeping {masked_saved}"
            )
        elif self._has_api_key and raw_key:
            confirm_warnings.append(
                f"Existing key ({masked_saved}) will be overwritten — click Save again to confirm"
            )

        if mismatch_warning:
            confirm_warnings.append(f"{mismatch_warning} Click Save again to confirm")

        save_signature = (base_url, model, raw_key, raw_max_tokens, disable_thinking)
        if confirm_warnings and self._pending_save_signature != save_signature:
            self._pending_save_signature = save_signature
            self._pending_clear_confirm = False
            self._apply_probe_result(False, "; ".join(confirm_warnings))
            return

        self._reset_confirmations()
        self._set_busy(True, f"Saving settings to {self._env_path.name}...")
        self._save_worker(
            base_url,
            model,
            raw_key or None,
            keep_existing,
            parsed_max_tokens,
            disable_thinking,
        )

    @work(thread=True, exclusive=True, group="modal-llm-save")
    def _save_worker(
        self,
        base_url: str,
        model: str,
        api_key: str | None,
        keep_existing: bool,
        max_tokens: int | None,
        disable_thinking: bool,
    ) -> LlmSettingsResult | None:
        try:
            save_llm_env_settings(
                env_path=self._env_path,
                base_url=base_url,
                model=model,
                api_key=api_key,
                keep_existing_key=keep_existing,
                max_tokens=max_tokens,
                disable_thinking=disable_thinking,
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
            max_tokens=max_tokens,
            disable_thinking=disable_thinking,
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
            max_tokens=None,
            disable_thinking=False,
        )

    def on_worker_state_changed(self, event: Worker.StateChanged) -> None:
        if (
            event.worker.group == "modal-llm-save"
            and event.state == WorkerState.SUCCESS
            and isinstance(event.worker.result, LlmSettingsResult)
        ):
            self.dismiss(event.worker.result)

    def _apply_error(self, error_text: str) -> None:
        safe_error = scrub_secrets(error_text, self._active_secrets())
        self._set_busy(False, f"Error: {safe_error}")
        self.app.notify(safe_error, severity="error", markup=False)
