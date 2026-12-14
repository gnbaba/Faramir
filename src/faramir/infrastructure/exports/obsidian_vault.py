from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

import yaml

from faramir.domain.compile import (
    CompiledDataset,
    CompileFormat,
    CompileRecipe,
    CompileResult,
    ResolvedColumn,
)
from faramir.domain.exceptions import ExportError
from faramir.domain.models import Mention
from faramir.infrastructure.exports.file_exporter import atomic_write_file

_SLUG_CLEAN_RE = re.compile(r"[^a-z0-9_-]+")
_TAG_BAD_CHARS_RE = re.compile(r"[^A-Za-z0-9_/-]+")
_DASH_COLLAPSE_RE = re.compile(r"-{2,}")
_LINE_BREAK_RE = re.compile(r"[\r\n]+")
_FENCE_LINE_RE = re.compile(r"^---[ \t]*\r?\n?$")

_RESERVED_PROPERTY_KEYS: frozenset[str] = frozenset(
    {
        "faramir_managed",
        "faramir_note_hash",
        "source_id",
        "external_id",
        "canonical_url",
        "schema_preset",
        "title",
        "author_handle",
        "published_at",
        "fetched_at",
        "rating",
        "tags",
        "aliases",
        "cssclasses",
        "tag",
        "alias",
        "cssclass",
    }
)


def _as_utc_iso(value: datetime) -> str:
    if value.tzinfo is None or value.utcoffset() is None:
        return value.replace(tzinfo=UTC).isoformat()
    return value.astimezone(UTC).isoformat()


def _note_stem_for_mention(mention: Mention) -> str:
    slug = _SLUG_CLEAN_RE.sub("-", mention.source_id.lower()).strip("-_")[:32].strip("-_")
    if not slug:
        slug = "item"
    digest = hashlib.sha256(
        f"{mention.source_id}:{mention.external_id}".encode()
    ).hexdigest()[:12]
    return f"{slug}-{digest}"


def _sanitize_obsidian_tag(raw: str) -> str | None:
    cleaned = raw.strip().lstrip("#")
    if not cleaned:
        return None
    cleaned = _TAG_BAD_CHARS_RE.sub("-", cleaned)
    cleaned = _DASH_COLLAPSE_RE.sub("-", cleaned).strip("-/")
    if not cleaned:
        return None
    if cleaned[0].isdigit():
        cleaned = f"t-{cleaned}"
    return cleaned


def _dedupe_obsidian_tags(raw_tags: Sequence[str]) -> list[str]:
    result: list[str] = []
    seen: set[str] = set()
    for raw in raw_tags:
        tag = _sanitize_obsidian_tag(raw)
        if tag is not None and tag not in seen:
            seen.add(tag)
            result.append(tag)
    return result


def _flatten_property_value(value: Any) -> Any:
    if isinstance(value, dict):
        return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    if isinstance(value, (list, tuple)):
        return [
            json.dumps(item, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
            if isinstance(item, (dict, list, tuple))
            else (_as_utc_iso(item) if isinstance(item, datetime) else item)
            for item in value
        ]
    if isinstance(value, datetime):
        return _as_utc_iso(value)
    return value


def _escape_md_cell(value: str) -> str:
    return _LINE_BREAK_RE.sub(" ", value).replace("|", r"\|")


def _is_safe_http_url(url: str) -> bool:
    stripped = url.strip()
    if not stripped or any(ch.isspace() or ord(ch) < 32 for ch in stripped):
        return False
    parsed = urlsplit(stripped)
    return parsed.scheme.lower() in {"http", "https"} and bool(parsed.netloc)


def _format_md_link(label: str, url: str | None) -> str:
    safe_label = _escape_md_cell(label)
    if url is None or not _is_safe_http_url(url):
        return safe_label
    bracket_escaped = safe_label.replace("[", r"\[").replace("]", r"\]")
    encoded_url = (
        url.strip()
        .replace("(", "%28")
        .replace(")", "%29")
        .replace(" ", "%20")
        .replace("|", "%7C")
    )
    return f"[{bracket_escaped}]({encoded_url})"


def _format_plain_value(value: Any) -> str:
    if value is None:
        return ""
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, datetime):
        return _as_utc_iso(value)
    if isinstance(value, (list, tuple)):
        return ", ".join(str(item) for item in value)
    if isinstance(value, (int, float)):
        return str(value)
    if isinstance(value, str):
        return value
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def _format_table_cell(
    row: dict[str, Any],
    column: ResolvedColumn,
    url_header: str | None,
) -> str:
    text = _format_plain_value(row.get(column.header))
    if not text:
        return ""
    if not column.is_extra and column.key == "canonical_url":
        return _format_md_link(text, text)
    if not column.is_extra and column.key == "title" and url_header is not None:
        raw_url = row.get(url_header)
        if isinstance(raw_url, str) and _is_safe_http_url(raw_url):
            return _format_md_link(text, raw_url)
    return _escape_md_cell(text)


def _sanitize_wikilink_title(title: str, fallback: str) -> str:
    cleaned = _LINE_BREAK_RE.sub(" ", title)
    cleaned = cleaned.replace("[", "(").replace("]", ")").replace("|", "")
    cleaned = " ".join(cleaned.split()).strip()
    return cleaned or fallback


def _clean_heading(text: str) -> str:
    return _LINE_BREAK_RE.sub(" ", text).strip()


def _read_existing_frontmatter(path: Path) -> dict[str, Any] | None:
    try:
        raw_text = path.read_text(encoding="utf-8")
    except OSError:
        return None
    text = raw_text.removeprefix("\ufeff")
    lines = text.splitlines(keepends=True)
    if not lines or not _FENCE_LINE_RE.match(lines[0]):
        return None
    closing_idx = next(
        (idx for idx in range(1, len(lines)) if _FENCE_LINE_RE.match(lines[idx])),
        None,
    )
    if closing_idx is None:
        return None
    try:
        parsed: Any = yaml.safe_load("".join(lines[1:closing_idx]))
    except yaml.YAMLError:
        return None
    return parsed if isinstance(parsed, dict) else None


def _render_note(
    mention: Mention,
    row: dict[str, Any],
    columns: Sequence[ResolvedColumn],
) -> tuple[str, str]:
    """Render an Obsidian note and return (rendered_markdown, faramir_note_hash)."""
    display_title = (mention.title or "").strip() or mention.external_id
    tags = _dedupe_obsidian_tags(
        ["faramir", mention.source_id, mention.schema_preset, *mention.tags]
    )

    base_meta: dict[str, Any] = {
        "faramir_managed": True,
        "source_id": mention.source_id,
        "external_id": mention.external_id,
        "canonical_url": mention.canonical_url,
        "schema_preset": mention.schema_preset,
        "title": display_title,
    }
    if mention.author_handle:
        base_meta["author_handle"] = mention.author_handle
    if mention.published_at is not None:
        base_meta["published_at"] = _as_utc_iso(mention.published_at)
    if mention.rating is not None:
        base_meta["rating"] = mention.rating
    base_meta["tags"] = tags

    used_keys_lower = set(_RESERVED_PROPERTY_KEYS) | {k.lower() for k in base_meta}
    for key, value in sorted(mention.extra_fields.items()):
        prop_key = f"extra_{key}" if key.lower() in used_keys_lower else key
        while prop_key.lower() in used_keys_lower:
            prop_key = f"extra_{prop_key}"
        used_keys_lower.add(prop_key.lower())
        base_meta[prop_key] = _flatten_property_value(value)

    body_sections: list[str] = [
        f"# {_clean_heading(display_title)}",
        "",
        f"Source: {_format_md_link(mention.canonical_url, mention.canonical_url)}",
    ]

    if columns:
        body_sections.extend(["", "## Compiled Fields", ""])
        for col in columns:
            if not col.is_extra and col.key == "fetched_at":
                continue
            formatted = _format_plain_value(row.get(col.header))
            body_sections.append(f"- **{col.header}**: {_escape_md_cell(formatted) or '-'}")

    body_text = mention.body.strip()
    if body_text:
        body_sections.extend(["", "## Content", "", body_text])

    note_body = "\n".join(body_sections).rstrip() + "\n"

    canonical_fm = yaml.safe_dump(base_meta, sort_keys=False, allow_unicode=True)
    canonical_note = f"---\n{canonical_fm}---\n\n{note_body}"
    note_hash = hashlib.sha256(canonical_note.encode("utf-8")).hexdigest()

    final_meta: dict[str, Any] = {"faramir_managed": True, "faramir_note_hash": note_hash}
    for key, value in base_meta.items():
        if key != "faramir_managed":
            final_meta[key] = value
    final_fm = yaml.safe_dump(final_meta, sort_keys=False, allow_unicode=True)
    return f"---\n{final_fm}---\n\n{note_body}", note_hash


def _render_index(
    dataset: CompiledDataset,
    recipe: CompileRecipe,
    note_entries: Sequence[tuple[str, Mention, dict[str, Any]]],
    *,
    compiled_at: datetime,
    notes_written: int,
    notes_unchanged: int,
    notes_skipped_unmanaged: int,
) -> str:
    raw_title = recipe.description.strip() or recipe.name
    presets_included = sorted(
        {m.schema_preset for _, m, _ in note_entries if m.schema_preset}
        | set(recipe.filters.presets)
    )
    index_tags = _dedupe_obsidian_tags(
        [
            "faramir",
            "vault-index",
            *dataset.sources_included,
            *recipe.filters.tags,
        ]
    )
    meta_dict: dict[str, Any] = {
        "faramir_managed": True,
        "title": raw_title,
        "recipe": recipe.name,
        "compiled_at": _as_utc_iso(compiled_at),
        "row_count": len(note_entries),
        "sources": list(dataset.sources_included),
        "presets": presets_included,
        "tags": index_tags,
    }
    frontmatter = yaml.safe_dump(meta_dict, sort_keys=False, allow_unicode=True)
    heading = _clean_heading(raw_title) or recipe.name
    callout = (
        "> [!summary] Faramir Obsidian Vault Sync\n"
        f"> Recipe: `{recipe.name}` | Rows: {len(note_entries)} | "
        f"Written: {notes_written} | Unchanged: {notes_unchanged} | "
        f"Skipped (unmanaged): {notes_skipped_unmanaged} | "
        f"Duplicates removed: {dataset.duplicates_removed}"
    )

    url_header = next(
        (col.header for col in dataset.columns if not col.is_extra and col.key == "canonical_url"),
        None,
    )
    headers = ["Note", *(col.header for col in dataset.columns)]
    table_lines = [
        f"| {' | '.join(_escape_md_cell(h) for h in headers)} |",
        f"| {' | '.join('---' for _ in headers)} |",
    ]
    for stem, mention, row in note_entries:
        display_title = (mention.title or "").strip() or mention.external_id
        safe_title = _sanitize_wikilink_title(display_title, stem)
        wikilink = f"[[notes/{stem}\\|{safe_title}]]"
        cells = [
            wikilink,
            *(_format_table_cell(row, col, url_header) for col in dataset.columns),
        ]
        table_lines.append(f"| {' | '.join(cells)} |")

    table_block = "\n".join(table_lines) + "\n"
    return f"---\n{frontmatter}---\n\n# {heading}\n\n{callout}\n\n{table_block}"


def write_obsidian_vault(
    dataset: CompiledDataset,
    recipe: CompileRecipe,
    destination: Path,
    *,
    compiled_at: datetime | None = None,
) -> CompileResult:
    """Incrementally write a non-clobbering Obsidian vault bundle (_index.md + notes/*.md)."""
    if destination.exists() and not destination.is_dir():
        raise ExportError(
            f"Obsidian vault output path exists as a regular file, not a directory: {destination}"
        )
    notes_dir = destination / "notes"
    if notes_dir.exists() and not notes_dir.is_dir():
        raise ExportError(
            f"Obsidian vault notes path exists as a regular file, not a directory: {notes_dir}"
        )

    destination.mkdir(parents=True, exist_ok=True)
    notes_dir.mkdir(parents=True, exist_ok=True)

    timestamp = compiled_at or datetime.now(UTC)
    warnings: list[str] = list(dataset.warnings)
    notes_written = 0
    notes_unchanged = 0
    notes_skipped_unmanaged = 0
    note_entries: list[tuple[str, Mention, dict[str, Any]]] = []

    if dataset.rows and not dataset.mentions:
        warnings.append(
            "CompiledDataset has rows without Mention objects; no per-item vault notes written."
        )

    for idx, mention in enumerate(dataset.mentions):
        row = dataset.rows[idx] if idx < len(dataset.rows) else {}
        stem = _note_stem_for_mention(mention)
        note_entries.append((stem, mention, row))
        note_path = notes_dir / f"{stem}.md"
        rendered_note, note_hash = _render_note(mention, row, dataset.columns)

        if note_path.exists():
            if not note_path.is_file():
                notes_skipped_unmanaged += 1
                warnings.append(f"Skipped non-file path at notes/{stem}.md")
                continue
            existing_fm = _read_existing_frontmatter(note_path)
            if existing_fm is None or existing_fm.get("faramir_managed") is not True:
                notes_skipped_unmanaged += 1
                warnings.append(
                    f"Skipped unmanaged note (missing faramir_managed: true): notes/{stem}.md"
                )
                continue
            if existing_fm.get("faramir_note_hash") == note_hash:
                notes_unchanged += 1
                continue

        atomic_write_file(note_path, rendered_note)
        notes_written += 1

    index_path = destination / "_index.md"
    skip_index = False
    if index_path.exists():
        if not index_path.is_file():
            skip_index = True
            warnings.append("Skipped non-file path at _index.md")
        else:
            existing_idx_fm = _read_existing_frontmatter(index_path)
            if existing_idx_fm is None or existing_idx_fm.get("faramir_managed") is not True:
                skip_index = True
                warnings.append(
                    "Skipped unmanaged vault index (missing faramir_managed: true): _index.md"
                )

    if not skip_index:
        index_content = _render_index(
            dataset,
            recipe,
            note_entries,
            compiled_at=timestamp,
            notes_written=notes_written,
            notes_unchanged=notes_unchanged,
            notes_skipped_unmanaged=notes_skipped_unmanaged,
        )
        atomic_write_file(index_path, index_content)

    return CompileResult(
        output_path=str(destination),
        format=CompileFormat.OBSIDIAN_VAULT,
        row_count=len(dataset.rows),
        sources_included=dataset.sources_included,
        columns_written=tuple(col.header for col in dataset.columns),
        duplicates_removed=dataset.duplicates_removed,
        warnings=tuple(warnings),
        notes_written=notes_written,
        notes_unchanged=notes_unchanged,
        notes_skipped_unmanaged=notes_skipped_unmanaged,
    )
