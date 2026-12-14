from __future__ import annotations

import logging
import re
from collections.abc import Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Literal

import yaml
from pydantic import ValidationError

from faramir.domain.memory import SitePlaybook, normalize_domain_key
from faramir.infrastructure.exports.file_exporter import atomic_write_file

logger = logging.getLogger(__name__)

_FENCE_LINE_RE = re.compile(r"^---[ \t]*\r?\n?$")


def split_markdown_frontmatter(
    raw_text: str,
) -> tuple[Literal["ok", "no_frontmatter", "corrupt"], dict[str, Any] | None, str]:
    """Parse leading YAML frontmatter line-by-line while preserving Markdown body verbatim."""
    text = raw_text.removeprefix("\ufeff")
    lines = text.splitlines(keepends=True)
    if not lines or not _FENCE_LINE_RE.match(lines[0]):
        return "no_frontmatter", {}, text

    closing_idx: int | None = None
    for idx in range(1, len(lines)):
        if _FENCE_LINE_RE.match(lines[idx]):
            closing_idx = idx
            break

    if closing_idx is None:
        return "corrupt", None, ""

    fm_text = "".join(lines[1:closing_idx])
    body = "".join(lines[closing_idx + 1 :])
    try:
        parsed: Any = yaml.safe_load(fm_text)
    except yaml.YAMLError:
        return "corrupt", None, ""

    if not isinstance(parsed, dict):
        return "corrupt", None, ""

    return "ok", parsed, body


def _iso_utc(value: datetime) -> str:
    if value.tzinfo is None or value.utcoffset() is None:
        return value.replace(tzinfo=UTC).isoformat()
    return value.astimezone(UTC).isoformat()


class FileSiteMemoryStore:
    """Obsidian-style per-domain scraping memory backed by memory/<domain>.md."""

    def __init__(self, memory_dir: Path) -> None:
        self._memory_dir = memory_dir

    @property
    def memory_dir(self) -> Path:
        return self._memory_dir

    def _resolve_target(self, domain: str) -> tuple[str, Path] | None:
        domain_key = normalize_domain_key(domain)
        if domain_key is None:
            return None
        base_dir = self._memory_dir.resolve()
        target = (base_dir / f"{domain_key}.md").resolve()
        if not target.is_relative_to(base_dir):
            return None
        return domain_key, target

    def load(self, domain: str) -> SitePlaybook | None:
        resolved = self._resolve_target(domain)
        if resolved is None:
            return None
        domain_key, target = resolved
        if not target.is_file():
            return None

        try:
            raw_text = target.read_bytes().decode("utf-8")
        except (OSError, UnicodeDecodeError) as exc:
            logger.warning("Failed to read playbook %s: %s", target, exc)
            return None

        status, frontmatter, body = split_markdown_frontmatter(raw_text)
        if status == "corrupt":
            logger.warning("Ignoring corrupt playbook frontmatter in %s", target)
            return None
        if status == "no_frontmatter":
            return SitePlaybook(domain=domain_key, operator_notes=body)

        assert frontmatter is not None
        payload: dict[str, Any] = {
            **frontmatter,
            "domain": domain_key,
            "operator_notes": body,
        }
        try:
            return SitePlaybook.model_validate(payload)
        except ValidationError as exc:
            logger.warning("Invalid playbook schema in %s: %s", target, exc)
            return None

    def record_facts(
        self,
        domain: str,
        *,
        requires_js: bool | None = None,
        verified_preset: str | None = None,
        verified_item_selector: str | None = None,
        verified_extra_fields: Sequence[str] | None = None,
        last_verified_at: datetime | None = None,
        last_status: str | None = None,
    ) -> SitePlaybook | None:
        resolved = self._resolve_target(domain)
        if resolved is None:
            return None
        domain_key, target = resolved

        frontmatter: dict[str, Any] = {}
        body = ""
        if target.is_file():
            try:
                raw_text = target.read_bytes().decode("utf-8")
            except (OSError, UnicodeDecodeError) as exc:
                logger.warning("Failed to read playbook %s before update: %s", target, exc)
                return None
            status, existing_fm, existing_body = split_markdown_frontmatter(raw_text)
            if status == "corrupt":
                logger.warning(
                    "Refusing to overwrite playbook with corrupt frontmatter: %s", target
                )
                return None
            body = existing_body
            if status == "ok" and existing_fm is not None:
                frontmatter = dict(existing_fm)

        frontmatter["domain"] = domain_key
        if requires_js is not None:
            frontmatter["requires_js"] = bool(requires_js)
        elif "requires_js" not in frontmatter:
            frontmatter["requires_js"] = False

        if verified_preset is not None:
            frontmatter["verified_preset"] = verified_preset
        if verified_item_selector is not None:
            frontmatter["verified_item_selector"] = verified_item_selector
        if verified_extra_fields is not None:
            frontmatter["verified_extra_fields"] = list(verified_extra_fields)
        if last_verified_at is not None:
            frontmatter["last_verified_at"] = _iso_utc(last_verified_at)
        if last_status is not None:
            frontmatter["last_status"] = last_status

        try:
            playbook = SitePlaybook.model_validate(
                {**frontmatter, "operator_notes": body}
            )
        except ValidationError as exc:
            logger.warning("Refusing to write invalid playbook %s: %s", target, exc)
            return None

        dumped = yaml.safe_dump(frontmatter, sort_keys=False, allow_unicode=True)
        content = f"---\n{dumped}---\n{body}"
        atomic_write_file(target, content)
        return playbook

    def list_domains(self) -> tuple[str, ...]:
        if not self._memory_dir.is_dir():
            return ()
        base_dir = self._memory_dir.resolve()
        domains: list[str] = []
        for path in sorted(base_dir.glob("*.md")):
            if not path.is_file():
                continue
            resolved = path.resolve()
            if not resolved.is_relative_to(base_dir):
                continue
            normalized = normalize_domain_key(path.stem)
            if normalized is not None and normalized == path.stem:
                domains.append(normalized)
        return tuple(sorted(set(domains)))
