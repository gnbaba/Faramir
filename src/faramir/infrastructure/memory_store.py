from __future__ import annotations

import logging
import re
from collections.abc import Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Literal

import yaml
from pydantic import ValidationError

from faramir.domain.memory import (
    SitePlaybook,
    StrategyLesson,
    normalize_domain_key,
    record_strategy_drift,
    supersede_and_merge_verified,
)
from faramir.infrastructure.file_lock import (
    atomic_write_text_safe,
    cross_process_file_lock,
    read_text_with_retry,
)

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


def _serialize_lesson(lesson: StrategyLesson) -> dict[str, Any]:
    entry: dict[str, Any] = {
        "item_selector": lesson.item_selector,
        "status": lesson.status,
    }
    if lesson.detail_link_selector is not None:
        entry["detail_link_selector"] = lesson.detail_link_selector
    if lesson.pagination_mode is not None:
        entry["pagination_mode"] = lesson.pagination_mode
    if lesson.preset is not None:
        entry["preset"] = lesson.preset
    if lesson.recorded_at is not None:
        entry["recorded_at"] = _iso_utc(lesson.recorded_at)
    if lesson.superseded_at is not None:
        entry["superseded_at"] = _iso_utc(lesson.superseded_at)
    if lesson.failure_reason is not None:
        entry["failure_reason"] = lesson.failure_reason
    return entry


def _build_frontmatter(
    existing_fm: dict[str, Any],
    playbook: SitePlaybook,
) -> dict[str, Any]:
    frontmatter = dict(existing_fm)
    frontmatter["domain"] = playbook.domain
    frontmatter["requires_js"] = bool(playbook.requires_js)

    optional_scalars: tuple[tuple[str, str | None], ...] = (
        ("verified_preset", playbook.verified_preset),
        ("verified_item_selector", playbook.verified_item_selector),
        ("verified_detail_link_selector", playbook.verified_detail_link_selector),
        ("verified_pagination_mode", playbook.verified_pagination_mode),
        (
            "last_verified_at",
            _iso_utc(playbook.last_verified_at) if playbook.last_verified_at is not None else None,
        ),
        ("last_status", playbook.last_status),
    )
    for key, val in optional_scalars:
        if val is not None:
            frontmatter[key] = val
        else:
            frontmatter.pop(key, None)

    if playbook.verified_extra_fields:
        frontmatter["verified_extra_fields"] = list(playbook.verified_extra_fields)
    else:
        frontmatter.pop("verified_extra_fields", None)

    frontmatter["strategy_health"] = playbook.strategy_health
    frontmatter["consecutive_failures"] = int(playbook.consecutive_failures)
    if playbook.superseded_lessons:
        frontmatter["superseded_lessons"] = [
            _serialize_lesson(lesson) for lesson in playbook.superseded_lessons
        ]
    else:
        frontmatter.pop("superseded_lessons", None)
    return frontmatter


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

    def _read_existing(
        self,
        domain_key: str,
        target: Path,
    ) -> tuple[bool, SitePlaybook | None, dict[str, Any], str]:
        if not target.is_file():
            return True, None, {}, ""
        try:
            raw_text = read_text_with_retry(target, encoding="utf-8")
        except (OSError, UnicodeDecodeError) as exc:
            logger.warning("Failed to read playbook %s before update: %s", target, exc)
            return False, None, {}, ""
        status, existing_fm, existing_body = split_markdown_frontmatter(raw_text)
        if status == "corrupt":
            logger.warning(
                "Refusing to overwrite playbook with corrupt frontmatter: %s", target
            )
            return False, None, {}, ""
        if status == "no_frontmatter":
            pb = SitePlaybook(domain=domain_key, operator_notes=existing_body)
            return True, pb, {}, existing_body
        assert existing_fm is not None
        try:
            existing_pb = SitePlaybook.model_validate(
                {**existing_fm, "domain": domain_key, "operator_notes": existing_body}
            )
        except ValidationError as exc:
            logger.warning("Invalid playbook schema in %s: %s", target, exc)
            return False, None, {}, ""
        return True, existing_pb, dict(existing_fm), existing_body

    def load(self, domain: str) -> SitePlaybook | None:
        resolved = self._resolve_target(domain)
        if resolved is None:
            return None
        domain_key, target = resolved
        lock_path = target.parent / f"{target.name}.lock"
        if not target.parent.is_dir() or (not target.exists() and not lock_path.exists()):
            return None

        try:
            with cross_process_file_lock(target):
                raw_text = read_text_with_retry(target, encoding="utf-8")
        except FileNotFoundError:
            return None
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
        verified_detail_link_selector: str | None = None,
        verified_pagination_mode: str | None = None,
        verified_extra_fields: Sequence[str] | None = None,
        last_verified_at: datetime | None = None,
        last_status: str | None = None,
    ) -> SitePlaybook | None:
        resolved = self._resolve_target(domain)
        if resolved is None:
            return None
        domain_key, target = resolved
        with cross_process_file_lock(target):
            ok, existing_pb, existing_fm, body = self._read_existing(domain_key, target)
            if not ok:
                return None

            try:
                playbook = supersede_and_merge_verified(
                    existing_pb,
                    domain_key,
                    requires_js=requires_js,
                    verified_preset=verified_preset,
                    verified_item_selector=verified_item_selector,
                    verified_detail_link_selector=verified_detail_link_selector,
                    verified_pagination_mode=verified_pagination_mode,
                    verified_extra_fields=verified_extra_fields,
                    last_verified_at=last_verified_at,
                    last_status=last_status,
                )
            except ValidationError as exc:
                logger.warning("Refusing to write invalid playbook %s: %s", target, exc)
                return None

            frontmatter = _build_frontmatter(existing_fm, playbook)
            dumped = yaml.safe_dump(frontmatter, sort_keys=False, allow_unicode=True)
            content = f"---\n{dumped}---\n{body}"
            atomic_write_text_safe(target, content, newline="")
            return playbook

    def record_drift(
        self,
        domain: str,
        *,
        failed_item_selector: str | None = None,
        failed_detail_link_selector: str | None = None,
        pagination_mode: str | None = None,
        preset: str | None = None,
        failure_reason: str | None = None,
        observed_at: datetime | None = None,
        requires_js: bool | None = None,
        last_status: str = "quarantined",
    ) -> SitePlaybook | None:
        resolved = self._resolve_target(domain)
        if resolved is None:
            return None
        domain_key, target = resolved
        with cross_process_file_lock(target):
            ok, existing_pb, existing_fm, body = self._read_existing(domain_key, target)
            if not ok:
                return None

            try:
                playbook = record_strategy_drift(
                    existing_pb,
                    domain_key,
                    failed_item_selector=failed_item_selector,
                    failed_detail_link_selector=failed_detail_link_selector,
                    pagination_mode=pagination_mode,
                    preset=preset,
                    failure_reason=failure_reason,
                    observed_at=observed_at,
                    requires_js=requires_js,
                    last_status=last_status,
                )
            except ValidationError as exc:
                logger.warning("Refusing to write invalid drift playbook %s: %s", target, exc)
                return None

            frontmatter = _build_frontmatter(existing_fm, playbook)
            dumped = yaml.safe_dump(frontmatter, sort_keys=False, allow_unicode=True)
            content = f"---\n{dumped}---\n{body}"
            atomic_write_text_safe(target, content, newline="")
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
