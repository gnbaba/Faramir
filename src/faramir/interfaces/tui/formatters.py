from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from textual.content import Content

from faramir.domain.models import Mention


def _format_extra_value(value: Any) -> str:
    if isinstance(value, bool):
        return "yes" if value else "no"
    if isinstance(value, list):
        return ", ".join(str(item) for item in value)
    return str(value)


def format_extra_fields_lines(extra_fields: Mapping[str, Any]) -> list[tuple[str, str]]:
    """Format non-null extra_fields into sorted (label, display_value) pairs."""
    lines: list[tuple[str, str]] = []
    for key in sorted(extra_fields):
        value = extra_fields[key]
        if value is None:
            continue
        label = key.replace("_", " ").strip() or key
        lines.append((label, _format_extra_value(value)))
    return lines


def build_reading_content(mention: Mention) -> Content:
    """Build a styled, 100% markup-safe Content document for the Mention Reader."""
    published = (
        mention.published_at.strftime("%Y-%m-%d %H:%M UTC")
        if mention.published_at is not None
        else "unknown date"
    )
    parts: list[str | tuple[str, str]] = [
        (mention.title or "(untitled)", "bold #f5e0dc"),
        "\n\n",
        (f" {mention.source_id} ", "bold #11111b on #89b4fa"),
    ]
    if mention.schema_preset != "mention":
        parts.extend([" ", (f" {mention.schema_preset} ", "bold #11111b on #cba6f7")])
    parts.extend(
        [
            "  ",
            (mention.author_handle or "anonymous", "#cdd6f4"),
            ("  ·  ", "#585b70"),
            (published, "#a6adc8"),
        ]
    )
    if mention.rating is not None:
        parts.extend(
            [
                ("  ·  ", "#585b70"),
                (f"★ {mention.rating:.1f}", "bold #f9e2af"),
            ]
        )
    if mention.tags:
        parts.append("  ")
        for idx, tag in enumerate(mention.tags):
            if idx > 0:
                parts.append(" ")
            parts.append((f" #{tag} ", "bold #11111b on #a6e3a1"))
    parts.extend(
        [
            "\n",
            (mention.canonical_url, "#89b4fa"),
            "\n",
            ("─" * 52, "#45475a"),
            "\n",
        ]
    )

    extra_lines = format_extra_fields_lines(mention.extra_fields)
    if extra_lines:
        parts.extend(["\n", ("Extracted Fields", "bold #cba6f7"), "\n"])
        max_label = min(max(len(label) for label, _ in extra_lines), 24)
        for label, display_value in extra_lines:
            padded = f"  {label:<{max_label}}  "
            parts.extend([(padded, "#6c7086"), (display_value, "#cdd6f4"), "\n"])
        parts.extend([("─" * 52, "#45475a"), "\n"])

    parts.extend(["\n", (mention.body or "(empty body)", "#cdd6f4")])
    return Content.assemble(*parts)
