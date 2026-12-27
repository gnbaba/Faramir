from __future__ import annotations

from collections.abc import Sequence
from pathlib import Path

from pydantic import ValidationError
from textual import on, work
from textual.app import ComposeResult
from textual.binding import Binding
from textual.containers import Horizontal, Vertical, VerticalScroll
from textual.screen import ModalScreen
from textual.widgets import Button, Checkbox, Input, Select, SelectionList, Static
from textual.widgets.selection_list import Selection
from textual.worker import Worker, WorkerState, get_current_worker

from faramir.domain.changes import ChangeEventType
from faramir.domain.compile import (
    CORE_COMPILE_COLUMNS,
    DEFAULT_COMPILE_CORE_COLUMNS,
    CompiledDataset,
    CompileDedupeMode,
    CompileFilter,
    CompileFormat,
    CompileRecipe,
    CompileResult,
    CompileSortOrder,
    format_extension,
)
from faramir.infrastructure.exports.compile_writers import write_compiled_dataset
from faramir.infrastructure.recipes import (
    exports_dir_for_config,
    list_recipes,
    load_recipe,
    recipes_dir_for_config,
    resolve_recipe_output_path,
    save_recipe,
)
from faramir.pipeline.compiler import MentionCompiler
from faramir.ports.repositories import (
    ChangeEventRepository,
    MentionRepository,
    RunRepository,
)

_NEW_RECIPE_VALUE = ""


class CompileStudioModal(ModalScreen[CompileResult | None]):
    """Multi-source compilation studio modal with column picker and saved YAML recipes."""

    BINDINGS = [Binding("escape", "cancel", "Cancel", show=False)]

    def __init__(
        self,
        *,
        mention_repo: MentionRepository,
        config_path: Path,
        configured_source_ids: Sequence[str] = (),
        change_repo: ChangeEventRepository | None = None,
        run_repo: RunRepository | None = None,
    ) -> None:
        super().__init__()
        self._mention_repo = mention_repo
        self._change_repo = change_repo
        self._run_repo = run_repo
        self._config_path = config_path
        self._recipes_dir = recipes_dir_for_config(config_path)
        self._exports_dir = exports_dir_for_config(config_path)
        self._configured_source_ids = tuple(configured_source_ids)
        self._source_ids: tuple[str, ...] = ()
        self._extra_keys: tuple[str, ...] = ()
        self._saved_recipes: list[CompileRecipe] = []
        self._syncing_form = False
        self._last_format_value: str = CompileFormat.CSV.value
        self._active_change_event_types: tuple[ChangeEventType, ...] = ()
        self._last_preview_key: (
            tuple[CompileFormat, tuple[str, ...], CompileFilter] | None
        ) = None
        self._preview_request_id = 0

    def _discover_options(self) -> None:
        counts = self._mention_repo.count_by_source()
        self._source_ids = tuple(
            sorted({*self._configured_source_ids, *counts.keys()})
        )
        self._extra_keys = self._mention_repo.list_extra_field_keys()
        self._saved_recipes = list_recipes(self._recipes_dir)

    def _build_source_selections(
        self,
        selected_sources: Sequence[str] | None = None,
    ) -> list[Selection[str]]:
        selected_set = set(selected_sources) if selected_sources else set(self._source_ids)
        return [
            Selection(sid, sid, sid in selected_set)
            for sid in self._source_ids
        ]

    def _build_column_selections(
        self,
        selected_columns: Sequence[str] | None = None,
    ) -> list[Selection[str]]:
        default_set = set(DEFAULT_COMPILE_CORE_COLUMNS) | {
            f"extra.{key}" for key in self._extra_keys
        }
        active_set = set(selected_columns) if selected_columns else default_set
        items: list[Selection[str]] = [
            Selection(col, col, col in active_set)
            for col in CORE_COMPILE_COLUMNS
        ]
        known_extra = list(self._extra_keys)
        if selected_columns:
            for col in selected_columns:
                if col.startswith("extra."):
                    extra_key = col[len("extra.") :]
                    if extra_key and extra_key not in known_extra:
                        known_extra.append(extra_key)
                elif col not in CORE_COMPILE_COLUMNS and col not in known_extra:
                    known_extra.append(col)
        for key in known_extra:
            spec = f"extra.{key}"
            is_selected = spec in active_set or key in active_set
            items.append(Selection(spec, spec, is_selected))
        return items

    def compose(self) -> ComposeResult:
        self._discover_options()
        card = Vertical(id="compile-modal-card", classes="modal-card compile-modal-card")
        card.border_title = "Compile Studio"

        recipe_options: tuple[tuple[str, str], ...] = (
            ("Recipe: New / Ad-hoc", _NEW_RECIPE_VALUE),
            *((f"Recipe: {r.name}", r.name) for r in self._saved_recipes),
        )
        format_options: tuple[tuple[str, str], ...] = (
            ("Format: CSV (.csv)", CompileFormat.CSV.value),
            ("Format: JSON (.json)", CompileFormat.JSON.value),
            ("Format: JSONL (.jsonl)", CompileFormat.JSONL.value),
            ("Format: Markdown (.md)", CompileFormat.MARKDOWN.value),
            ("Format: Obsidian (.md)", CompileFormat.OBSIDIAN.value),
            ("Obsidian Vault (folder)", CompileFormat.OBSIDIAN_VAULT.value),
            ("Excel (.xlsx)", CompileFormat.XLSX.value),
            ("RSS 2.0 Feed (.xml)", CompileFormat.RSS.value),
        )
        dedupe_options: tuple[tuple[str, str], ...] = (
            ("Dedupe: Canonical URL", CompileDedupeMode.CANONICAL_URL.value),
            ("Dedupe: Near-Dup Cluster", CompileDedupeMode.NEAR_DUP_CLUSTER_ID.value),
            ("Dedupe: None", CompileDedupeMode.NONE.value),
        )
        sort_options: tuple[tuple[str, str], ...] = (
            ("Sort: Fetched ↓", CompileSortOrder.FETCHED_DESC.value),
            ("Sort: Published ↓", CompileSortOrder.PUBLISHED_DESC.value),
            ("Sort: Source ↑", CompileSortOrder.SOURCE_ASC.value),
        )

        with card:
            with VerticalScroll(id="compile-form-scroll"):
                recipe_select: Select[str] = Select(
                    recipe_options,
                    value=_NEW_RECIPE_VALUE,
                    allow_blank=False,
                    id="compile-recipe-select",
                    classes="modal-field",
                )
                yield recipe_select

                yield Static(
                    "Sources (none selected = all):",
                    classes="compile-label",
                    markup=False,
                )
                sources_list: SelectionList[str] = SelectionList(
                    *self._build_source_selections(),
                    id="compile-sources-list",
                    classes="compile-selection-list",
                )
                yield sources_list

                yield Static(
                    "Columns (core + extra_fields):",
                    classes="compile-label",
                    markup=False,
                )
                columns_list: SelectionList[str] = SelectionList(
                    *self._build_column_selections(),
                    id="compile-columns-list",
                    classes="compile-selection-list",
                )
                yield columns_list

                with Horizontal(classes="compile-select-row"):
                    fmt_select: Select[str] = Select(
                        format_options,
                        value=CompileFormat.CSV.value,
                        allow_blank=False,
                        id="compile-format-select",
                        classes="compile-select",
                    )
                    yield fmt_select
                    dedupe_select: Select[str] = Select(
                        dedupe_options,
                        value=CompileDedupeMode.CANONICAL_URL.value,
                        allow_blank=False,
                        id="compile-dedupe-select",
                        classes="compile-select",
                    )
                    yield dedupe_select
                    sort_select: Select[str] = Select(
                        sort_options,
                        value=CompileSortOrder.FETCHED_DESC.value,
                        allow_blank=False,
                        id="compile-sort-select",
                        classes="compile-select",
                    )
                    yield sort_select

                with Horizontal(classes="compile-input-row"):
                    yield Input(
                        placeholder="Recipe slug (e.g. weekly-digest)",
                        id="compile-recipe-name",
                        classes="compile-input",
                    )
                    yield Input(
                        placeholder="Output filename (optional, relative)",
                        id="compile-output-filename",
                        classes="compile-input",
                    )

                yield Checkbox(
                    "Changed only (delta)",
                    value=False,
                    id="compile-changed-only",
                    compact=True,
                )

            yield Static("Preview: calculating...", id="compile-preview-status", markup=False)
            with Horizontal(classes="modal-actions", id="compile-actions"):
                yield Button("Compile", id="btn-compile-run", classes="btn-primary")
                yield Button("Save Recipe", id="btn-compile-save", classes="btn-secondary")
                yield Button("Cancel", id="btn-compile-cancel", classes="btn-secondary")

    def on_mount(self) -> None:
        self._trigger_preview()

    def action_cancel(self) -> None:
        self.dismiss(None)

    @on(Button.Pressed, "#btn-compile-cancel")
    def _on_cancel_pressed(self) -> None:
        self.dismiss(None)

    @on(Select.Changed, "#compile-recipe-select")
    def _on_recipe_selected(self, event: Select.Changed) -> None:
        if self._syncing_form:
            return
        slug = str(event.value) if isinstance(event.value, str) else ""
        if not slug:
            return
        try:
            recipe = load_recipe(self._recipes_dir, slug)
        except Exception as exc:
            self._set_status(f"Recipe load error: {exc}")
            return
        self._apply_recipe_to_form(recipe)
        self._trigger_preview()

    def _apply_recipe_to_form(self, recipe: CompileRecipe) -> None:
        self._syncing_form = True
        try:
            sources_list = self.query_one("#compile-sources-list", SelectionList)
            with sources_list.prevent(SelectionList.SelectedChanged):
                sources_list.clear_options()
                sources_list.add_options(
                    self._build_source_selections(recipe.filters.source_ids or None)
                )

            columns_list = self.query_one("#compile-columns-list", SelectionList)
            with columns_list.prevent(SelectionList.SelectedChanged):
                columns_list.clear_options()
                columns_list.add_options(
                    self._build_column_selections(recipe.columns or None)
                )

            fmt_select = self.query_one("#compile-format-select", Select)
            with fmt_select.prevent(Select.Changed):
                fmt_select.value = recipe.format.value
            self._last_format_value = recipe.format.value

            dedupe_select = self.query_one("#compile-dedupe-select", Select)
            with dedupe_select.prevent(Select.Changed):
                dedupe_select.value = recipe.filters.deduplicate.value

            sort_select = self.query_one("#compile-sort-select", Select)
            with sort_select.prevent(Select.Changed):
                sort_select.value = recipe.filters.sort_order.value

            self.query_one("#compile-recipe-name", Input).value = recipe.name
            self.query_one("#compile-output-filename", Input).value = recipe.output_filename or ""
            changed_cb = self.query_one("#compile-changed-only", Checkbox)
            with changed_cb.prevent(Checkbox.Changed):
                changed_cb.value = recipe.filters.changed_only
            self._active_change_event_types = recipe.filters.change_event_types
        finally:
            self._syncing_form = False

    @on(SelectionList.SelectedChanged, "#compile-sources-list")
    def _on_sources_changed(self) -> None:
        if not self._syncing_form:
            self._trigger_preview()

    @on(SelectionList.SelectedChanged, "#compile-columns-list")
    def _on_columns_changed(self) -> None:
        if not self._syncing_form:
            self._trigger_preview()

    @on(Select.Changed, "#compile-format-select")
    def _on_format_changed(self, event: Select.Changed) -> None:
        if self._syncing_form:
            return
        fmt_val = str(event.value)
        if fmt_val == self._last_format_value:
            return
        try:
            fmt = CompileFormat(fmt_val)
        except ValueError:
            return
        self._last_format_value = fmt_val
        filename_input = self.query_one("#compile-output-filename", Input)
        current = filename_input.value.strip()
        if current:
            stem = Path(current).stem
            filename_input.value = f"{stem}{format_extension(fmt)}"
        self._trigger_preview()

    @on(Select.Changed, "#compile-dedupe-select")
    def _on_dedupe_changed(self) -> None:
        if not self._syncing_form:
            self._trigger_preview()

    @on(Select.Changed, "#compile-sort-select")
    def _on_sort_changed(self) -> None:
        if not self._syncing_form:
            self._trigger_preview()

    @on(Checkbox.Changed, "#compile-changed-only")
    def _on_changed_only_toggled(self) -> None:
        if not self._syncing_form:
            self._trigger_preview()

    def _build_recipe_from_form(self, *, require_slug: bool = False) -> CompileRecipe:
        sources_list: SelectionList[str] = self.query_one("#compile-sources-list", SelectionList)
        columns_list: SelectionList[str] = self.query_one("#compile-columns-list", SelectionList)
        selected_sources = tuple(str(v) for v in sources_list.selected)
        selected_columns = tuple(str(v) for v in columns_list.selected)

        fmt = CompileFormat(str(self.query_one("#compile-format-select", Select).value))
        dedupe = CompileDedupeMode(str(self.query_one("#compile-dedupe-select", Select).value))
        sort_order = CompileSortOrder(str(self.query_one("#compile-sort-select", Select).value))

        raw_name = self.query_one("#compile-recipe-name", Input).value.strip()
        if require_slug and not raw_name:
            raise ValueError("Enter a recipe slug (lowercase letters, digits, '-' or '_').")
        name = raw_name or "compile-export"

        raw_filename = self.query_one("#compile-output-filename", Input).value.strip()
        output_filename = raw_filename or None
        changed_only = bool(self.query_one("#compile-changed-only", Checkbox).value)

        return CompileRecipe(
            name=name,
            format=fmt,
            columns=selected_columns,
            filters=CompileFilter(
                source_ids=selected_sources,
                deduplicate=dedupe,
                sort_order=sort_order,
                changed_only=changed_only,
                change_event_types=self._active_change_event_types if changed_only else (),
            ),
            output_filename=output_filename,
        )

    def _set_status(self, message: str) -> None:
        if not self.is_mounted:
            return
        self.query_one("#compile-preview-status", Static).update(message)

    def _set_busy(self, busy: bool) -> None:
        if not self.is_mounted:
            return
        self.query_one("#btn-compile-run", Button).disabled = busy
        self.query_one("#btn-compile-save", Button).disabled = busy

    def _trigger_preview(self) -> None:
        if not self.is_mounted:
            return
        try:
            recipe = self._build_recipe_from_form(require_slug=False)
        except (ValueError, ValidationError) as exc:
            self._set_status(f"Validation: {exc}")
            return
        preview_key = (recipe.format, recipe.columns, recipe.filters)
        if preview_key == self._last_preview_key:
            return
        self._last_preview_key = preview_key
        self._preview_request_id += 1
        self._preview_worker(recipe, self._preview_request_id)

    @work(thread=True, exclusive=True, group="compile-preview")
    def _preview_worker(self, recipe: CompileRecipe, request_id: int) -> None:
        worker = get_current_worker()
        if worker.is_cancelled or not self.is_mounted:
            return
        try:
            dataset = MentionCompiler(
                self._mention_repo,
                change_repo=self._change_repo,
                run_repo=self._run_repo,
            ).preview(recipe)
        except Exception as exc:
            if worker.is_cancelled or not self.is_mounted:
                return
            self.app.call_from_thread(
                self._apply_preview_error,
                request_id,
                f"Preview failed: {exc}",
            )
            return
        if worker.is_cancelled or not self.is_mounted:
            return
        self.app.call_from_thread(self._apply_preview, request_id, recipe.format, dataset)

    def _apply_preview(
        self,
        request_id: int,
        fmt: CompileFormat,
        dataset: CompiledDataset,
    ) -> None:
        if not self.is_mounted or request_id != self._preview_request_id:
            return
        self._set_status(
            f"Preview: {len(dataset.rows)} row(s) ready [{fmt.value}] "
            f"(matched={dataset.total_matched}, dupes removed={dataset.duplicates_removed}, "
            f"cols={len(dataset.columns)})"
        )

    def _apply_preview_error(self, request_id: int, message: str) -> None:
        if not self.is_mounted or request_id != self._preview_request_id:
            return
        self._last_preview_key = None
        self._set_status(message)

    @on(Button.Pressed, "#btn-compile-run")
    def _on_compile_pressed(self) -> None:
        try:
            recipe = self._build_recipe_from_form(require_slug=False)
        except (ValueError, ValidationError) as exc:
            self._set_status(f"Invalid settings: {exc}")
            self.app.notify(str(exc), severity="warning", markup=False)
            return
        self._set_busy(True)
        self._set_status("Compiling dataset...")
        self._compile_worker(recipe)

    @work(thread=True, exclusive=True, group="compile-run")
    def _compile_worker(self, recipe: CompileRecipe) -> None:
        worker = get_current_worker()
        if worker.is_cancelled or not self.is_mounted:
            return
        try:
            dataset = MentionCompiler(
                self._mention_repo,
                change_repo=self._change_repo,
                run_repo=self._run_repo,
            ).preview(recipe)
            if worker.is_cancelled or not self.is_mounted:
                return
            destination = resolve_recipe_output_path(self._exports_dir, recipe)
            result = write_compiled_dataset(dataset, recipe, destination)
        except Exception as exc:
            if worker.is_cancelled or not self.is_mounted:
                return
            self.app.call_from_thread(self._apply_action_error, f"Compile failed: {exc}")
            return
        if worker.is_cancelled or not self.is_mounted:
            return
        self.app.call_from_thread(self._apply_compile_success, result)

    def _apply_compile_success(self, result: CompileResult) -> None:
        if not self.is_mounted:
            return
        self._set_busy(False)
        vault_counts = (
            f" — written={result.notes_written}, unchanged={result.notes_unchanged}, "
            f"skipped={result.notes_skipped_unmanaged}"
            if result.format == CompileFormat.OBSIDIAN_VAULT
            else ""
        )
        self.app.notify(
            f"Compiled {result.row_count} row(s) ({result.format.value}){vault_counts} "
            f"to {result.output_path}",
            severity="information",
            markup=False,
        )
        self.dismiss(result)

    @on(Button.Pressed, "#btn-compile-save")
    def _on_save_recipe_pressed(self) -> None:
        try:
            recipe = self._build_recipe_from_form(require_slug=True)
        except (ValueError, ValidationError) as exc:
            self._set_status(f"Save recipe error: {exc}")
            self.app.notify(str(exc), severity="warning", markup=False)
            return
        self._set_busy(True)
        self._set_status(f"Saving recipe '{recipe.name}'...")
        self._save_recipe_worker(recipe)

    @work(thread=True, exclusive=True, group="compile-save")
    def _save_recipe_worker(self, recipe: CompileRecipe) -> None:
        worker = get_current_worker()
        if worker.is_cancelled or not self.is_mounted:
            return
        try:
            saved_path = save_recipe(self._recipes_dir, recipe)
        except Exception as exc:
            if worker.is_cancelled or not self.is_mounted:
                return
            self.app.call_from_thread(self._apply_action_error, f"Save recipe failed: {exc}")
            return
        if worker.is_cancelled or not self.is_mounted:
            return
        self.app.call_from_thread(self._apply_save_recipe_success, recipe, saved_path)

    def _apply_save_recipe_success(self, recipe: CompileRecipe, saved_path: Path) -> None:
        if not self.is_mounted:
            return
        self._set_busy(False)
        self._saved_recipes = list_recipes(self._recipes_dir)
        recipe_select = self.query_one("#compile-recipe-select", Select)
        options: tuple[tuple[str, str], ...] = (
            ("Recipe: New / Ad-hoc", _NEW_RECIPE_VALUE),
            *((f"Recipe: {r.name}", r.name) for r in self._saved_recipes),
        )
        self._syncing_form = True
        try:
            with recipe_select.prevent(Select.Changed):
                recipe_select.set_options(options)
                recipe_select.value = recipe.name
        finally:
            self._syncing_form = False
        self._set_status(f"Saved recipe '{recipe.name}' to {saved_path.name}")
        self.app.notify(f"Saved recipe '{recipe.name}'", severity="information", markup=False)

    def _apply_action_error(self, message: str) -> None:
        if not self.is_mounted:
            return
        self._set_busy(False)
        self._set_status(message)
        self.app.notify(message, severity="error", markup=False)

    def on_worker_state_changed(self, event: Worker.StateChanged) -> None:
        if not self.is_mounted or event.state == WorkerState.CANCELLED:
            return
