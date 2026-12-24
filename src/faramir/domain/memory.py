from __future__ import annotations

import re
from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from typing import Literal
from urllib.parse import urlsplit

from pydantic import BaseModel, ConfigDict, Field, field_validator

from faramir.domain.healing import truncate_utf8

MAX_SUPERSEDED_LESSONS = 5
MAX_AUTO_HEAL_ATTEMPTS_PER_WINDOW = 2
AUTO_HEAL_WINDOW_HOURS = 24
_NON_CONSUMING_AUTO_HEAL_STATUSES = frozenset(
    {
        "skipped_interstitial",
        "cancelled",
        "skipped_deadline",
        "skipped_byok_unconfigured",
        "skipped_cooldown",
    }
)

_DOMAIN_KEY_RE = re.compile(r"^[a-z0-9](?:[a-z0-9.-]{0,251}[a-z0-9])?$")
_REASON_CODE_RE = re.compile(r"^[a-z0-9][a-z0-9_:-]{0,47}$")
_WHITESPACE_RE = re.compile(r"\s+")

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


def sanitize_memory_token(value: str | None, *, max_len: int = 160) -> str | None:
    """Strip control chars, collapse whitespace, and cap length while preserving < and >."""
    if not isinstance(value, str):
        return None
    cleaned = "".join(
        " " if ch in "\r\n\t\v\f" else ch
        for ch in value
        if ch in "\r\n\t\v\f" or (ord(ch) >= 32 and ord(ch) != 127)
    )
    collapsed = _WHITESPACE_RE.sub(" ", cleaned).strip()
    if not collapsed:
        return None
    return collapsed[:max_len].rstrip() or None


def sanitize_reason_code(value: str | None) -> str | None:
    """Validate a strict machine reason code; reject freeform prose sentences."""
    if not isinstance(value, str):
        return None
    cleaned = value.strip().lower()
    if not cleaned or _REASON_CODE_RE.fullmatch(cleaned) is None:
        return None
    return cleaned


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


class StrategyLesson(BaseModel):
    """Structured record of a degraded or superseded selector strategy for a domain."""

    model_config = ConfigDict(frozen=True, extra="ignore")

    item_selector: str
    detail_link_selector: str | None = None
    pagination_mode: str | None = None
    preset: str | None = None
    status: Literal["degraded", "superseded"] = "superseded"
    recorded_at: datetime | None = None
    superseded_at: datetime | None = None
    failure_reason: str | None = None

    @field_validator("item_selector", mode="before")
    @classmethod
    def _validate_item_selector(cls, value: object) -> str:
        cleaned = sanitize_memory_token(value if isinstance(value, str) else None)
        if cleaned is None:
            raise ValueError("item_selector must be a non-empty string")
        return cleaned

    @field_validator("detail_link_selector", "pagination_mode", "preset", mode="before")
    @classmethod
    def _validate_optional_tokens(cls, value: object) -> str | None:
        if value is None:
            return None
        return sanitize_memory_token(value if isinstance(value, str) else None)

    @field_validator("failure_reason", mode="before")
    @classmethod
    def _validate_failure_reason(cls, value: object) -> str | None:
        if value is None:
            return None
        return sanitize_reason_code(value if isinstance(value, str) else None)


class AutoHealAttemptRecord(BaseModel):
    """Per-source rolling auto-heal attempt budget and failed-spec cooldown tracker."""

    model_config = ConfigDict(frozen=True, extra="ignore")

    spec_hash: str | None = None
    attempt_timestamps: tuple[datetime, ...] = ()
    failed_spec_hash: str | None = None
    last_attempt_at: datetime | None = None
    last_status: str | None = None

    @field_validator("spec_hash", "failed_spec_hash", "last_status", mode="before")
    @classmethod
    def _validate_attempt_tokens(cls, value: object) -> str | None:
        if value is None:
            return None
        return sanitize_memory_token(value if isinstance(value, str) else None)


class SitePlaybook(BaseModel):
    """Per-domain scraping playbook combining deterministic facts and human Markdown notes."""

    model_config = ConfigDict(frozen=True, extra="ignore")

    domain: str
    requires_js: bool = False
    verified_preset: str | None = None
    verified_item_selector: str | None = None
    verified_detail_link_selector: str | None = None
    verified_pagination_mode: str | None = None
    verified_extra_fields: tuple[str, ...] = ()
    last_verified_at: datetime | None = None
    last_status: str | None = None
    strategy_health: Literal["healthy", "degraded"] = "healthy"
    consecutive_failures: int = Field(default=0, ge=0)
    superseded_lessons: tuple[StrategyLesson, ...] = ()
    auto_heal_attempts: dict[str, AutoHealAttemptRecord] = Field(default_factory=dict)
    operator_notes: str = ""

    @field_validator(
        "verified_preset",
        "verified_item_selector",
        "verified_detail_link_selector",
        "verified_pagination_mode",
        "last_status",
        mode="before",
    )
    @classmethod
    def _validate_optional_str_tokens(cls, value: object) -> str | None:
        if value is None:
            return None
        return sanitize_memory_token(value if isinstance(value, str) else None)

    @field_validator("verified_extra_fields", mode="after")
    @classmethod
    def _validate_extra_fields(cls, value: tuple[str, ...]) -> tuple[str, ...]:
        cleaned: list[str] = []
        for item in value:
            tok = sanitize_memory_token(item)
            if tok is not None:
                cleaned.append(tok)
        return tuple(cleaned)


def _strategy_key(lesson: StrategyLesson) -> tuple[str, str | None]:
    return (lesson.item_selector, lesson.detail_link_selector)


def _dedupe_and_cap_lessons(
    lessons: Sequence[StrategyLesson],
    *,
    max_lessons: int = MAX_SUPERSEDED_LESSONS,
) -> tuple[StrategyLesson, ...]:
    seen: set[tuple[str, str | None]] = set()
    result: list[StrategyLesson] = []
    for lesson in lessons:
        key = _strategy_key(lesson)
        if key in seen:
            continue
        seen.add(key)
        result.append(lesson)
        if len(result) >= max_lessons:
            break
    return tuple(result)


def supersede_and_merge_verified(
    existing: SitePlaybook | None,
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
) -> SitePlaybook:
    """Merge verified strategy facts, archive differing prior strategies, and reset health."""
    resolved_requires_js = (
        bool(requires_js)
        if requires_js is not None
        else (existing.requires_js if existing is not None else False)
    )
    new_preset = (
        sanitize_memory_token(verified_preset)
        if verified_preset is not None
        else (existing.verified_preset if existing is not None else None)
    )
    new_item_selector = (
        sanitize_memory_token(verified_item_selector)
        if verified_item_selector is not None
        else (existing.verified_item_selector if existing is not None else None)
    )
    new_detail_selector = (
        sanitize_memory_token(verified_detail_link_selector)
        if verified_detail_link_selector is not None
        else (existing.verified_detail_link_selector if existing is not None else None)
    )
    new_pagination = (
        sanitize_memory_token(verified_pagination_mode)
        if verified_pagination_mode is not None
        else (existing.verified_pagination_mode if existing is not None else None)
    )
    new_extra_fields = (
        tuple(
            tok
            for item in verified_extra_fields
            if (tok := sanitize_memory_token(item)) is not None
        )
        if verified_extra_fields is not None
        else (existing.verified_extra_fields if existing is not None else ())
    )
    new_verified_at = (
        last_verified_at
        if last_verified_at is not None
        else (existing.last_verified_at if existing is not None else None)
    )
    new_status = (
        sanitize_memory_token(last_status)
        if last_status is not None
        else (existing.last_status if existing is not None else None)
    )
    notes = existing.operator_notes if existing is not None else ""
    superseded_ts = last_verified_at if last_verified_at is not None else datetime.now(UTC)

    prior_lessons = list(existing.superseded_lessons) if existing is not None else []
    updated_lessons: list[StrategyLesson] = []
    new_key = (
        (new_item_selector, new_detail_selector) if new_item_selector is not None else None
    )

    if (
        existing is not None
        and existing.verified_item_selector is not None
        and new_key is not None
        and (existing.verified_item_selector, existing.verified_detail_link_selector) != new_key
    ):
        old_key = (existing.verified_item_selector, existing.verified_detail_link_selector)
        matching_prior = next((lsn for lsn in prior_lessons if _strategy_key(lsn) == old_key), None)
        updated_lessons.append(
            StrategyLesson(
                item_selector=existing.verified_item_selector,
                detail_link_selector=existing.verified_detail_link_selector,
                pagination_mode=existing.verified_pagination_mode,
                preset=existing.verified_preset,
                status="superseded",
                recorded_at=(
                    matching_prior.recorded_at
                    if matching_prior is not None and matching_prior.recorded_at is not None
                    else existing.last_verified_at
                ),
                superseded_at=superseded_ts,
                failure_reason=(
                    matching_prior.failure_reason if matching_prior is not None else None
                ),
            )
        )

    for lesson in prior_lessons:
        if new_key is not None and _strategy_key(lesson) == new_key:
            continue
        if lesson.status == "degraded" and new_key is not None:
            updated_lessons.append(
                lesson.model_copy(
                    update={
                        "status": "superseded",
                        "superseded_at": lesson.superseded_at or superseded_ts,
                    }
                )
            )
        else:
            updated_lessons.append(lesson)

    return SitePlaybook(
        domain=domain,
        requires_js=resolved_requires_js,
        verified_preset=new_preset,
        verified_item_selector=new_item_selector,
        verified_detail_link_selector=new_detail_selector,
        verified_pagination_mode=new_pagination,
        verified_extra_fields=new_extra_fields,
        last_verified_at=new_verified_at,
        last_status=new_status,
        strategy_health="healthy",
        consecutive_failures=0,
        superseded_lessons=_dedupe_and_cap_lessons(updated_lessons),
        auto_heal_attempts=dict(existing.auto_heal_attempts) if existing is not None else {},
        operator_notes=notes,
    )


def record_strategy_drift(
    existing: SitePlaybook | None,
    domain: str,
    *,
    failed_item_selector: str | None,
    failed_detail_link_selector: str | None = None,
    pagination_mode: str | None = None,
    preset: str | None = None,
    failure_reason: str | None = None,
    observed_at: datetime | None = None,
    requires_js: bool | None = None,
    last_status: str = "quarantined",
) -> SitePlaybook:
    """Mark active site strategy degraded and prepend the failing selector to lesson history."""
    resolved_requires_js = bool(
        requires_js is True or (existing is not None and existing.requires_js)
    )
    failures = (existing.consecutive_failures if existing is not None else 0) + 1
    clean_status = sanitize_memory_token(last_status) or "quarantined"
    clean_item = sanitize_memory_token(failed_item_selector)

    lessons = list(existing.superseded_lessons) if existing is not None else []
    if clean_item is not None:
        degraded = StrategyLesson(
            item_selector=clean_item,
            detail_link_selector=sanitize_memory_token(failed_detail_link_selector),
            pagination_mode=sanitize_memory_token(pagination_mode),
            preset=sanitize_memory_token(preset),
            status="degraded",
            recorded_at=observed_at,
            superseded_at=None,
            failure_reason=sanitize_reason_code(failure_reason),
        )
        lessons.insert(0, degraded)

    return SitePlaybook(
        domain=domain,
        requires_js=resolved_requires_js,
        verified_preset=existing.verified_preset if existing is not None else None,
        verified_item_selector=existing.verified_item_selector if existing is not None else None,
        verified_detail_link_selector=(
            existing.verified_detail_link_selector if existing is not None else None
        ),
        verified_pagination_mode=(
            existing.verified_pagination_mode if existing is not None else None
        ),
        verified_extra_fields=existing.verified_extra_fields if existing is not None else (),
        last_verified_at=existing.last_verified_at if existing is not None else None,
        last_status=clean_status,
        strategy_health="degraded",
        consecutive_failures=failures,
        superseded_lessons=_dedupe_and_cap_lessons(lessons),
        auto_heal_attempts=dict(existing.auto_heal_attempts) if existing is not None else {},
        operator_notes=existing.operator_notes if existing is not None else "",
    )


def _normalize_utc(ts: datetime) -> datetime:
    if ts.tzinfo is None or ts.utcoffset() is None:
        return ts.replace(tzinfo=UTC)
    return ts.astimezone(UTC)


def _recent_attempt_timestamps(
    timestamps: Sequence[datetime],
    *,
    now: datetime,
    window_hours: int = AUTO_HEAL_WINDOW_HOURS,
) -> tuple[datetime, ...]:
    cutoff = _normalize_utc(now) - timedelta(hours=window_hours)
    return tuple(
        norm for ts in timestamps if (norm := _normalize_utc(ts)) > cutoff
    )


def can_attempt_auto_heal(
    record: AutoHealAttemptRecord | None,
    *,
    broken_spec_hash: str,
    now: datetime,
    max_attempts: int = MAX_AUTO_HEAL_ATTEMPTS_PER_WINDOW,
    window_hours: int = AUTO_HEAL_WINDOW_HOURS,
) -> tuple[bool, str]:
    """Return (allowed, reason) enforcing rolling 24h cap and same-spec-hash cooldown."""
    if record is None:
        return True, "ok"
    if record.spec_hash is not None and record.spec_hash != broken_spec_hash:
        return True, "ok"

    recent = _recent_attempt_timestamps(
        record.attempt_timestamps,
        now=now,
        window_hours=window_hours,
    )
    if not recent:
        return True, "ok"
    if record.failed_spec_hash == broken_spec_hash:
        return False, "same_spec_hash_cooldown"
    if len(recent) >= max_attempts:
        return False, "window_budget_exhausted"
    return True, "ok"


def update_auto_heal_attempt(
    record: AutoHealAttemptRecord | None,
    *,
    broken_spec_hash: str,
    outcome_status: str,
    activated: bool,
    now: datetime,
    is_transient: bool = False,
    window_hours: int = AUTO_HEAL_WINDOW_HOURS,
) -> AutoHealAttemptRecord | None:
    """Update per-source auto-heal cooldown state; never consume budget on interstitial/cancel."""
    if outcome_status in _NON_CONSUMING_AUTO_HEAL_STATUSES:
        return record
    if activated:
        return None

    now_utc = _normalize_utc(now)
    if record is not None and (record.spec_hash is None or record.spec_hash == broken_spec_hash):
        prior_recent = _recent_attempt_timestamps(
            record.attempt_timestamps,
            now=now_utc,
            window_hours=window_hours,
        )
        prior_failed_hash = record.failed_spec_hash
    else:
        prior_recent = ()
        prior_failed_hash = None

    failed_hash = prior_failed_hash if is_transient else broken_spec_hash
    return AutoHealAttemptRecord(
        spec_hash=broken_spec_hash,
        attempt_timestamps=(*prior_recent, now_utc),
        failed_spec_hash=failed_hash,
        last_attempt_at=now_utc,
        last_status=sanitize_memory_token(outcome_status),
    )


def _format_lesson_line(lesson: StrategyLesson) -> str:
    parts = [f"- [{lesson.status}] item={lesson.item_selector}"]
    if lesson.detail_link_selector is not None:
        parts.append(f"detail={lesson.detail_link_selector}")
    if lesson.pagination_mode is not None:
        parts.append(f"pagination={lesson.pagination_mode}")
    if lesson.failure_reason is not None:
        parts.append(f"reason={lesson.failure_reason}")
    return " ".join(parts)


def format_playbook_for_llm(playbook: SitePlaybook, *, max_bytes: int = 1536) -> str:
    """Render active facts, avoided superseded lessons, and bounded notes within max_bytes."""
    fact_lines: list[str] = [
        f"domain: {playbook.domain}",
        f"requires_js: {str(playbook.requires_js).lower()}",
    ]
    if playbook.verified_preset is not None:
        fact_lines.append(f"verified_preset: {playbook.verified_preset}")
    if playbook.verified_item_selector is not None:
        fact_lines.append(f"verified_item_selector: {playbook.verified_item_selector}")
    if playbook.verified_detail_link_selector is not None:
        fact_lines.append(
            f"verified_detail_link_selector: {playbook.verified_detail_link_selector}"
        )
    if playbook.verified_pagination_mode is not None:
        fact_lines.append(f"verified_pagination_mode: {playbook.verified_pagination_mode}")
    if playbook.verified_extra_fields:
        fact_lines.append(
            f"verified_extra_fields: {', '.join(playbook.verified_extra_fields)}"
        )
    if playbook.strategy_health == "degraded" or playbook.consecutive_failures > 0:
        fact_lines.append(f"strategy_health: {playbook.strategy_health}")
        fact_lines.append(f"consecutive_failures: {playbook.consecutive_failures}")
    if playbook.last_status is not None:
        fact_lines.append(f"last_status: {playbook.last_status}")

    out = "\n".join(fact_lines)
    if len(out.encode("utf-8")) >= max_bytes:
        return truncate_utf8(out, max_bytes)[0]

    if playbook.superseded_lessons:
        section_header = "\n\nAvoid recently failed/superseded selectors:"
        header_added = False
        for lesson in playbook.superseded_lessons:
            line = _format_lesson_line(lesson)
            candidate = (
                f"{out}{section_header}\n{line}" if not header_added else f"{out}\n{line}"
            )
            if len(candidate.encode("utf-8")) > max_bytes:
                break
            out = candidate
            header_added = True

    notes = playbook.operator_notes.strip()
    remaining = max_bytes - len(out.encode("utf-8"))
    if not notes or remaining <= 32:
        return out

    notes_block = f"\n\nOperator Notes:\n{notes}"
    snippet, was_truncated = truncate_utf8(notes_block, remaining)
    if not was_truncated:
        return f"{out}{snippet}"

    marker_bytes = len(_TRUNCATION_MARKER.encode("utf-8"))
    budget = max(0, remaining - marker_bytes)
    bounded_snippet, _ = truncate_utf8(notes_block, budget)
    return f"{out}{bounded_snippet}{_TRUNCATION_MARKER}"
