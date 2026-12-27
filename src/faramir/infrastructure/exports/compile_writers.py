from __future__ import annotations

import csv
import io
import json
import re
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
from faramir.infrastructure.exports.file_exporter import (
    atomic_write_bytes,
    atomic_write_file,
    format_csv_cell_value,
)
from faramir.infrastructure.exports.obsidian_vault import write_obsidian_vault
from faramir.infrastructure.exports.rss_writer import render_compiled_rss_xml
from faramir.infrastructure.exports.xlsx_writer import render_compiled_xlsx_bytes

_LINE_BREAK_RE = re.compile(r"[\r\n]+")


def escape_markdown_cell(value: str) -> str:
    """Escape Markdown table pipes and collapse line breaks into single spaces."""
    collapsed = _LINE_BREAK_RE.sub(" ", value)
    return collapsed.replace("|", r"\|")


def _is_safe_http_url(url: str) -> bool:
    stripped = url.strip()
    if not stripped or any(ch.isspace() or ord(ch) < 32 for ch in stripped):
        return False
    parsed = urlsplit(stripped)
    return parsed.scheme.lower() in {"http", "https"} and bool(parsed.netloc)


def format_markdown_link(label: str, url: str | None) -> str:
    """Render [escaped_label](encoded_url) strictly for http/https URLs."""
    safe_label = escape_markdown_cell(label)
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
        return value.isoformat()
    if isinstance(value, (list, tuple)):
        return ", ".join(str(item) for item in value)
    if isinstance(value, (int, float)):
        return str(value)
    if isinstance(value, str):
        return value
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def _format_markdown_cell(
    row: dict[str, Any],
    column: ResolvedColumn,
    url_header: str | None,
) -> str:
    raw_value = row.get(column.header)
    text = _format_plain_value(raw_value)
    if not text:
        return ""
    if not column.is_extra and column.key == "canonical_url":
        return format_markdown_link(text, text)
    if not column.is_extra and column.key == "title" and url_header is not None:
        raw_url = row.get(url_header)
        if isinstance(raw_url, str) and _is_safe_http_url(raw_url):
            return format_markdown_link(text, raw_url)
    return escape_markdown_cell(text)


def _json_default(value: Any) -> Any:
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, tuple):
        return list(value)
    return str(value)


def _render_csv(dataset: CompiledDataset) -> str:
    headers = [col.header for col in dataset.columns]
    buf = io.StringIO(newline="")
    writer = csv.writer(buf)
    writer.writerow(headers)
    for row in dataset.rows:
        writer.writerow([format_csv_cell_value(row.get(header)) for header in headers])
    return buf.getvalue()


def _render_json(dataset: CompiledDataset) -> str:
    headers = [col.header for col in dataset.columns]
    rows = [{header: row.get(header) for header in headers} for row in dataset.rows]
    return f"{json.dumps(rows, indent=2, ensure_ascii=False, default=_json_default)}\n"


def _render_jsonl(dataset: CompiledDataset) -> str:
    headers = [col.header for col in dataset.columns]
    lines: list[str] = []
    for row in dataset.rows:
        payload = {header: row.get(header) for header in headers}
        lines.append(
            f"{json.dumps(payload, ensure_ascii=False, default=_json_default)}\n"
        )
    return "".join(lines)


def _render_markdown_table(dataset: CompiledDataset) -> str:
    if not dataset.columns:
        return "_No columns selected._\n"
    headers = [col.header for col in dataset.columns]
    url_header = next(
        (col.header for col in dataset.columns if not col.is_extra and col.key == "canonical_url"),
        None,
    )
    lines = [
        f"| {' | '.join(escape_markdown_cell(h) for h in headers)} |",
        f"| {' | '.join('---' for _ in headers)} |",
    ]
    for row in dataset.rows:
        cells = [_format_markdown_cell(row, col, url_header) for col in dataset.columns]
        lines.append(f"| {' | '.join(cells)} |")
    return "\n".join(lines) + "\n"


def _clean_heading(text: str) -> str:
    return _LINE_BREAK_RE.sub(" ", text).strip()


def _render_markdown(dataset: CompiledDataset, recipe: CompileRecipe) -> str:
    title = _clean_heading(recipe.description) or recipe.name
    sources_text = ", ".join(dataset.sources_included) if dataset.sources_included else "none"
    summary = (
        f"> Rows: {len(dataset.rows)} | "
        f"Sources ({len(dataset.sources_included)}): {sources_text} | "
        f"Duplicates removed: {dataset.duplicates_removed}"
    )
    return f"# {title}\n\n{summary}\n\n{_render_markdown_table(dataset)}"


def _render_obsidian(
    dataset: CompiledDataset,
    recipe: CompileRecipe,
    *,
    compiled_at: datetime,
) -> str:
    compiled_utc = (
        compiled_at.replace(tzinfo=UTC)
        if compiled_at.tzinfo is None or compiled_at.utcoffset() is None
        else compiled_at.astimezone(UTC)
    )
    raw_title = recipe.description.strip() or recipe.name
    presets_included = sorted(
        {
            str(row["schema_preset"])
            for row in dataset.rows
            if row.get("schema_preset")
        }
        | set(recipe.filters.presets)
    )
    tags = list(
        dict.fromkeys(
            [
                "faramir",
                *(src for src in dataset.sources_included if src),
                *(tag for tag in recipe.filters.tags if tag),
            ]
        )
    )
    meta_dict: dict[str, Any] = {
        "title": raw_title,
        "recipe": recipe.name,
        "compiled_at": compiled_utc.isoformat(),
        "row_count": len(dataset.rows),
        "sources": list(dataset.sources_included),
        "presets": presets_included,
        "tags": tags,
    }
    frontmatter = yaml.safe_dump(meta_dict, sort_keys=False, allow_unicode=True)
    heading = _clean_heading(raw_title) or recipe.name
    callout = (
        "> [!summary] Faramir Compile Digest\n"
        f"> Recipe: `{recipe.name}` | Rows: {len(dataset.rows)} | "
        f"Sources: {len(dataset.sources_included)} | "
        f"Duplicates removed: {dataset.duplicates_removed}"
    )
    return f"---\n{frontmatter}---\n\n# {heading}\n\n{callout}\n\n{_render_markdown_table(dataset)}"


def render_compiled_text(
    dataset: CompiledDataset,
    recipe: CompileRecipe,
    *,
    compiled_at: datetime | None = None,
) -> str:
    """Render a text-based CompileFormat (csv, json, jsonl, markdown, obsidian, rss)."""
    timestamp = compiled_at or datetime.now(UTC)
    if recipe.format == CompileFormat.CSV:
        return _render_csv(dataset)
    if recipe.format == CompileFormat.JSON:
        return _render_json(dataset)
    if recipe.format == CompileFormat.JSONL:
        return _render_jsonl(dataset)
    if recipe.format == CompileFormat.MARKDOWN:
        return _render_markdown(dataset, recipe)
    if recipe.format == CompileFormat.OBSIDIAN:
        return _render_obsidian(dataset, recipe, compiled_at=timestamp)
    if recipe.format == CompileFormat.RSS:
        return render_compiled_rss_xml(dataset, recipe, compiled_at=timestamp)
    raise ValueError(f"Unsupported text compile format: {recipe.format}")


def write_compiled_dataset(
    dataset: CompiledDataset,
    recipe: CompileRecipe,
    destination: Path,
    *,
    compiled_at: datetime | None = None,
) -> CompileResult:
    """Atomically write a CompiledDataset in the recipe's configured output format."""
    timestamp = compiled_at or datetime.now(UTC)
    if recipe.format == CompileFormat.OBSIDIAN_VAULT:
        return write_obsidian_vault(dataset, recipe, destination, compiled_at=timestamp)
    if recipe.format == CompileFormat.XLSX:
        written_path = atomic_write_bytes(
            destination, render_compiled_xlsx_bytes(dataset, recipe)
        )
    else:
        content = render_compiled_text(dataset, recipe, compiled_at=timestamp)
        written_path = atomic_write_file(destination, content)
    return CompileResult(
        output_path=str(written_path),
        format=recipe.format,
        row_count=len(dataset.rows),
        sources_included=dataset.sources_included,
        columns_written=tuple(col.header for col in dataset.columns),
        duplicates_removed=dataset.duplicates_removed,
        warnings=dataset.warnings,
    )
