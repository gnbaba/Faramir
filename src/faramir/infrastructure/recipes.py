from __future__ import annotations

import logging
from datetime import UTC, datetime
from pathlib import Path

import yaml
from pydantic import ValidationError

from faramir.domain.compile import (
    CompileFormat,
    CompileRecipe,
    format_extension,
    validate_output_filename,
    validate_recipe_slug,
)
from faramir.domain.exceptions import RecipeError
from faramir.infrastructure.exports.file_exporter import atomic_write_file

logger = logging.getLogger(__name__)


def recipes_dir_for_config(config_path: Path) -> Path:
    """Return the sibling recipes/ directory for a config.yaml path."""
    return config_path.resolve().parent / "recipes"


def exports_dir_for_config(config_path: Path) -> Path:
    """Return the sibling exports/ directory for a config.yaml path."""
    return config_path.resolve().parent / "exports"


def save_recipe(recipes_dir: Path, recipe: CompileRecipe) -> Path:
    """Validate and atomically write a CompileRecipe to recipes_dir/<slug>.yaml."""
    try:
        validated = CompileRecipe.model_validate(recipe)
    except ValidationError as exc:
        raise RecipeError(f"Invalid compile recipe: {exc}") from exc

    base_dir = recipes_dir.resolve()
    target = (base_dir / f"{validated.name}.yaml").resolve()
    if not target.is_relative_to(base_dir):
        raise RecipeError(f"Recipe path escapes recipes directory: {validated.name!r}")

    payload = validated.model_dump(mode="json", exclude_none=True)
    yaml_text = yaml.safe_dump(payload, sort_keys=False, allow_unicode=True)
    return atomic_write_file(target, yaml_text)


def load_recipe(recipes_dir: Path, slug: str) -> CompileRecipe:
    """Strictly validate slug and load recipes_dir/<slug>.yaml into a CompileRecipe."""
    try:
        clean_slug = validate_recipe_slug(slug)
    except ValueError as exc:
        raise RecipeError(str(exc)) from exc

    base_dir = recipes_dir.resolve()
    target = (base_dir / f"{clean_slug}.yaml").resolve()
    if not target.is_relative_to(base_dir):
        raise RecipeError(f"Recipe path escapes recipes directory: {clean_slug!r}")
    if not target.is_file():
        raise RecipeError(f"Compile recipe not found: {clean_slug}")

    try:
        raw_text = target.read_text(encoding="utf-8")
        raw = yaml.safe_load(raw_text)
    except (OSError, yaml.YAMLError) as exc:
        raise RecipeError(f"Failed to read compile recipe '{clean_slug}': {exc}") from exc

    if not isinstance(raw, dict):
        raise RecipeError(f"Compile recipe '{clean_slug}' must be a YAML mapping")

    try:
        recipe = CompileRecipe.model_validate(raw)
    except ValidationError as exc:
        raise RecipeError(f"Invalid compile recipe '{clean_slug}': {exc}") from exc

    if recipe.name != clean_slug:
        raise RecipeError(
            f"Compile recipe name '{recipe.name}' does not match file slug '{clean_slug}'"
        )
    return recipe


def list_recipes(recipes_dir: Path) -> list[CompileRecipe]:
    """Load all valid .yaml compile recipes in recipes_dir sorted by name."""
    if not recipes_dir.is_dir():
        return []

    recipes: list[CompileRecipe] = []
    for path in sorted(recipes_dir.glob("*.yaml")):
        if not path.is_file():
            continue
        try:
            recipes.append(load_recipe(recipes_dir, path.stem))
        except RecipeError as exc:
            logger.warning("Skipping invalid compile recipe %s: %s", path.name, exc)
    recipes.sort(key=lambda item: item.name)
    return recipes


def resolve_recipe_output_path(
    exports_dir: Path,
    recipe: CompileRecipe,
    *,
    now: datetime | None = None,
) -> Path:
    """Resolve a recipe's output filename strictly inside exports_dir."""
    base_dir = exports_dir.resolve()
    if recipe.output_filename is not None:
        try:
            filename = validate_output_filename(recipe.output_filename)
        except ValueError as exc:
            raise RecipeError(str(exc)) from exc
    elif recipe.format == CompileFormat.OBSIDIAN_VAULT:
        filename = f"{recipe.name}-vault"
    else:
        timestamp = (now or datetime.now(UTC)).astimezone(UTC).strftime("%Y%m%d-%H%M%S")
        filename = f"{recipe.name}-{timestamp}{format_extension(recipe.format)}"

    resolved = (base_dir / filename).resolve()
    if not resolved.is_relative_to(base_dir):
        raise RecipeError(f"Resolved output path escapes exports directory: {filename!r}")
    return resolved
