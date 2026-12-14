from __future__ import annotations

import re
from datetime import datetime
from urllib.parse import urlsplit

from pydantic import BaseModel, ConfigDict

from faramir.domain.healing import truncate_utf8

_DOMAIN_KEY_RE = re.compile(r"^[a-z0-9](?:[a-z0-9.-]{0,251}[a-z0-9])?$")

_WINDOWS_RESERVED_STEMS: frozenset[str] = frozenset(
    {
        "CON",
        "PRN",
        "AUX",
        "NUL",
        *(f"COM{i}" for i in range(1, 10)),
        *(f"LPT{i}" for i in range(1, 10)),
    }
)

_TRUNCATION_MARKER = "\n...[truncated]"


def normalize_domain_key(url_or_domain: str) -> str | None:
    """Normalize a public URL or bare hostname to a safe lowercase ASCII domain key."""
    if not isinstance(url_or_domain, str):
        return None
    value = url_or_domain.strip()
    if not value:
        return None
    if "\x00" in value or any(ch.isspace() or ord(ch) < 32 or ord(ch) == 127 for ch in value):
        return None

    has_scheme = "://" in value
    if not has_scheme and (
        "/" in value or "\\" in value or ":" in value or ".." in value
    ):
        return None

    try:
        parsed = urlsplit(value) if has_scheme else urlsplit(f"https://{value}")
        _ = parsed.port
    except ValueError:
        return None

    host = (parsed.hostname or "").strip().lower().rstrip(".")
    if not host:
        return None
    if (
        ".." in host
        or "/" in host
        or "\\" in host
        or ":" in host
        or "\x00" in host
        or any(ch.isspace() or ord(ch) < 32 or ord(ch) == 127 for ch in host)
    ):
        return None

    try:
        ascii_host = host.encode("idna").decode("ascii").lower().rstrip(".")
    except UnicodeError:
        return None

    if not ascii_host or ".." in ascii_host or not _DOMAIN_KEY_RE.match(ascii_host):
        return None

    first_label = ascii_host.split(".", 1)[0].upper()
    if first_label in _WINDOWS_RESERVED_STEMS or ascii_host.upper() in _WINDOWS_RESERVED_STEMS:
        return None

    return ascii_host


class SitePlaybook(BaseModel):
    """Per-domain scraping playbook combining deterministic facts and human Markdown notes."""

    model_config = ConfigDict(frozen=True, extra="ignore")

    domain: str
    requires_js: bool = False
    verified_preset: str | None = None
    verified_item_selector: str | None = None
    verified_extra_fields: tuple[str, ...] = ()
    last_verified_at: datetime | None = None
    last_status: str | None = None
    operator_notes: str = ""


def format_playbook_for_llm(playbook: SitePlaybook, *, max_bytes: int = 1536) -> str:
    """Render structured playbook facts first, then UTF-8-bounded operator notes."""
    fact_lines: list[str] = [
        f"domain: {playbook.domain}",
        f"requires_js: {str(playbook.requires_js).lower()}",
    ]
    if playbook.verified_preset is not None:
        fact_lines.append(f"verified_preset: {playbook.verified_preset}")
    if playbook.verified_item_selector is not None:
        fact_lines.append(f"verified_item_selector: {playbook.verified_item_selector}")
    if playbook.verified_extra_fields:
        fact_lines.append(
            f"verified_extra_fields: {', '.join(playbook.verified_extra_fields)}"
        )
    if playbook.last_status is not None:
        fact_lines.append(f"last_status: {playbook.last_status}")

    header = "\n".join(fact_lines)
    header_bytes = len(header.encode("utf-8"))
    if header_bytes >= max_bytes:
        return truncate_utf8(header, max_bytes)[0]

    notes = playbook.operator_notes.strip()
    remaining = max_bytes - header_bytes
    if not notes or remaining <= 32:
        return header

    notes_block = f"\n\nOperator Notes:\n{notes}"
    snippet, was_truncated = truncate_utf8(notes_block, remaining)
    if not was_truncated:
        return f"{header}{snippet}"

    marker_bytes = len(_TRUNCATION_MARKER.encode("utf-8"))
    budget = max(0, remaining - marker_bytes)
    bounded_snippet, _ = truncate_utf8(notes_block, budget)
    return f"{header}{bounded_snippet}{_TRUNCATION_MARKER}"
