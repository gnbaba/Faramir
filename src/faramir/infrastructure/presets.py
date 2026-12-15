from __future__ import annotations

import logging
from pathlib import Path

import yaml
from pydantic import ValidationError

from faramir.domain.schemas import (
    CustomPresetTemplate,
    ensure_canonical_url_field,
    validate_preset_slug,
)
from faramir.infrastructure.exports.file_exporter import atomic_write_file

logger = logging.getLogger(__name__)


def presets_dir_for_config(config_path: Path) -> Path:
    """Return the sibling presets/ directory for a config.yaml path."""
    return config_path.resolve().parent / "presets"


def _preset_file_path(presets_dir: Path, slug: str) -> Path:
    clean_slug = validate_preset_slug(slug)
    base_dir = presets_dir.resolve()
    target = (base_dir / f"{clean_slug}.yaml").resolve()
    if not target.is_relative_to(base_dir):
        raise ValueError(f"Preset path escapes presets directory: {slug!r}")
    return target


def load_preset_template(presets_dir: Path, slug: str) -> CustomPresetTemplate:
    """Strictly validate slug and load presets_dir/<slug>.yaml into a CustomPresetTemplate."""
    clean_slug = validate_preset_slug(slug)
    target = _preset_file_path(presets_dir, clean_slug)
    if not target.is_file():
        raise FileNotFoundError(f"Saved preset not found: {clean_slug!r}")

    try:
        raw_text = target.read_text(encoding="utf-8")
        raw = yaml.safe_load(raw_text)
    except (OSError, yaml.YAMLError) as exc:
        raise ValueError(f"Failed to read preset '{clean_slug}': {exc}") from exc

    if not isinstance(raw, dict):
        raise ValueError(f"Preset '{clean_slug}' must be a YAML mapping")

    try:
        template = CustomPresetTemplate.model_validate(raw)
    except ValidationError as exc:
        raise ValueError(f"Invalid preset '{clean_slug}': {exc}") from exc

    if template.slug != clean_slug:
        raise ValueError(
            f"Preset slug '{template.slug}' does not match filename '{clean_slug}.yaml'"
        )
    return template


def list_preset_templates(presets_dir: Path) -> tuple[CustomPresetTemplate, ...]:
    """Load all valid .yaml preset templates in presets_dir sorted by slug."""
    if not presets_dir.is_dir():
        return ()

    templates: list[CustomPresetTemplate] = []
    for path in sorted(presets_dir.glob("*.yaml")):
        if not path.is_file():
            continue
        try:
            templates.append(load_preset_template(presets_dir, path.stem))
        except (OSError, ValueError, ValidationError, yaml.YAMLError) as exc:
            logger.warning("Skipping invalid preset %s: %s", path.name, exc)
    templates.sort(key=lambda item: item.slug)
    return tuple(templates)


def save_preset_template(presets_dir: Path, template: CustomPresetTemplate) -> Path:
    """Validate, ensure a canonical URL field, and atomically write presets_dir/<slug>.yaml."""
    validated = CustomPresetTemplate.model_validate(template)
    ensured_fields, _ = ensure_canonical_url_field(validated.fields)
    normalized = validated.model_copy(update={"fields": ensured_fields})
    target = _preset_file_path(presets_dir, normalized.slug)
    presets_dir.mkdir(parents=True, exist_ok=True)
    payload = normalized.model_dump(mode="json")
    yaml_text = yaml.safe_dump(payload, sort_keys=False, allow_unicode=True)
    return atomic_write_file(target, yaml_text)
