from __future__ import annotations

import json
import logging
import os
import threading
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from faramir.domain.enums import LlmErrorCategory
from faramir.domain.exceptions import LlmPermanentError
from faramir.domain.llm_catalog import scrub_secrets
from faramir.infrastructure.file_lock import (
    atomic_write_text_safe,
    cross_process_file_lock,
    read_text_with_retry,
)

logger = logging.getLogger(__name__)

DEFAULT_DAILY_MAX_CALLS = 25
DEFAULT_DAILY_MAX_TOKENS = 250_000
_BUDGET_WARNING_THRESHOLD = 0.80
_RATE_LIMIT_LOW_THRESHOLD = 0.15
_BREAKER_TRIP_CATEGORIES: frozenset[LlmErrorCategory] = frozenset(
    {LlmErrorCategory.AUTH_FAILED, LlmErrorCategory.QUOTA_EXHAUSTED}
)
_SCHEMA_VERSION = 1
_MAX_REASON_CHARS = 240


@dataclass(frozen=True)
class RateLimitSnapshot:
    """Parsed provider rate-limit headers from an LLM HTTP response."""

    remaining_requests: int | None = None
    limit_requests: int | None = None
    remaining_tokens: int | None = None
    limit_tokens: int | None = None
    retry_after_seconds: float | None = None

    def low_quota_warning(self) -> str | None:
        """Return a warning when remaining requests or tokens drop to <= 15%."""
        parts: list[str] = []
        if (
            self.limit_requests is not None
            and self.limit_requests > 0
            and self.remaining_requests is not None
            and (self.remaining_requests / self.limit_requests) <= _RATE_LIMIT_LOW_THRESHOLD
        ):
            pct = round((self.remaining_requests / self.limit_requests) * 100)
            parts.append(
                f"requests {self.remaining_requests}/{self.limit_requests} ({pct}% remaining)"
            )
        if (
            self.limit_tokens is not None
            and self.limit_tokens > 0
            and self.remaining_tokens is not None
            and (self.remaining_tokens / self.limit_tokens) <= _RATE_LIMIT_LOW_THRESHOLD
        ):
            pct = round((self.remaining_tokens / self.limit_tokens) * 100)
            parts.append(
                f"tokens {self.remaining_tokens}/{self.limit_tokens} ({pct}% remaining)"
            )
        if not parts:
            return None
        return "Provider rate limit low: " + ", ".join(parts)

    def to_dict(self, observed_at: str | None = None) -> dict[str, Any]:
        """Serialize to a JSON-safe mapping."""
        return {
            "remaining_requests": self.remaining_requests,
            "limit_requests": self.limit_requests,
            "remaining_tokens": self.remaining_tokens,
            "limit_tokens": self.limit_tokens,
            "warning": self.low_quota_warning(),
            "observed_at": observed_at,
        }


@dataclass(frozen=True)
class LlmGuardSnapshot:
    """Read-only snapshot of daily LLM budget usage and circuit-breaker health."""

    date_utc: str
    calls: int
    max_daily_calls: int
    prompt_tokens: int
    completion_tokens: int
    total_tokens: int
    max_daily_tokens: int
    breaker_tripped: bool
    breaker_category: LlmErrorCategory | None
    breaker_reason: str
    breaker_key_fp: str
    breaker_tripped_at: str | None
    last_warning: str | None
    last_rate_limit_warning: str | None

    @property
    def calls_pct(self) -> float | None:
        if self.max_daily_calls <= 0:
            return None
        return (self.calls / self.max_daily_calls) * 100.0

    @property
    def tokens_pct(self) -> float | None:
        if self.max_daily_tokens <= 0:
            return None
        return (self.total_tokens / self.max_daily_tokens) * 100.0


def _parse_non_negative_int_env(
    env: Mapping[str, str],
    name: str,
    default: int,
) -> int:
    raw = env.get(name, "").strip()
    if not raw:
        return default
    try:
        value = int(raw)
    except ValueError:
        logger.warning("Ignoring invalid %s=%r; using default %d", name, raw, default)
        return default
    if value < 0:
        logger.warning("Ignoring negative %s=%r; using default %d", name, raw, default)
        return default
    return value


def _fresh_state(date_utc: str) -> dict[str, Any]:
    return {
        "schema_version": _SCHEMA_VERSION,
        "date_utc": date_utc,
        "calls": 0,
        "prompt_tokens": 0,
        "completion_tokens": 0,
        "total_tokens": 0,
        "circuit_breaker": {
            "tripped": False,
            "category": None,
            "reason": "",
            "tripped_key_fp": "",
            "tripped_at": None,
        },
        "last_rate_limit": {
            "remaining_requests": None,
            "limit_requests": None,
            "remaining_tokens": None,
            "limit_tokens": None,
            "warning": None,
            "observed_at": None,
        },
        "last_warning": None,
    }


def _safe_non_negative_int(value: Any) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        return 0
    return value


def _safe_optional_int(value: Any) -> int | None:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        return None
    return value


def _validate_and_normalize_state(raw: Any, today_utc: str) -> dict[str, Any]:
    """Validate persisted JSON state, resetting cleanly on malformed schema."""
    if not isinstance(raw, dict):
        return _fresh_state(today_utc)
    raw_date = raw.get("date_utc")
    if not isinstance(raw_date, str) or len(raw_date) != 10:
        return _fresh_state(today_utc)

    state = _fresh_state(raw_date)
    state["calls"] = _safe_non_negative_int(raw.get("calls"))
    state["prompt_tokens"] = _safe_non_negative_int(raw.get("prompt_tokens"))
    state["completion_tokens"] = _safe_non_negative_int(raw.get("completion_tokens"))
    raw_total = raw.get("total_tokens")
    if isinstance(raw_total, int) and not isinstance(raw_total, bool) and raw_total >= 0:
        state["total_tokens"] = raw_total
    else:
        state["total_tokens"] = state["prompt_tokens"] + state["completion_tokens"]

    cb = raw.get("circuit_breaker")
    if isinstance(cb, dict):
        tripped = bool(cb.get("tripped"))
        raw_cat = cb.get("category")
        parsed_cat: str | None = None
        if isinstance(raw_cat, str):
            try:
                parsed_cat = LlmErrorCategory(raw_cat).value
            except ValueError:
                parsed_cat = None
        if tripped and parsed_cat is not None:
            raw_reason = cb.get("reason")
            raw_fp = cb.get("tripped_key_fp")
            raw_at = cb.get("tripped_at")
            state["circuit_breaker"] = {
                "tripped": True,
                "category": parsed_cat,
                "reason": scrub_secrets(str(raw_reason or ""))[:_MAX_REASON_CHARS],
                "tripped_key_fp": str(raw_fp or "")[:32],
                "tripped_at": str(raw_at) if isinstance(raw_at, str) else None,
            }

    rl = raw.get("last_rate_limit")
    if isinstance(rl, dict):
        raw_warn = rl.get("warning")
        raw_obs = rl.get("observed_at")
        state["last_rate_limit"] = {
            "remaining_requests": _safe_optional_int(rl.get("remaining_requests")),
            "limit_requests": _safe_optional_int(rl.get("limit_requests")),
            "remaining_tokens": _safe_optional_int(rl.get("remaining_tokens")),
            "limit_tokens": _safe_optional_int(rl.get("limit_tokens")),
            "warning": scrub_secrets(raw_warn)[:_MAX_REASON_CHARS]
            if isinstance(raw_warn, str) and raw_warn.strip()
            else None,
            "observed_at": raw_obs if isinstance(raw_obs, str) else None,
        }

    raw_last_warn = raw.get("last_warning")
    if isinstance(raw_last_warn, str) and raw_last_warn.strip():
        state["last_warning"] = scrub_secrets(raw_last_warn)[:_MAX_REASON_CHARS]

    if state["date_utc"] != today_utc:
        state["date_utc"] = today_utc
        state["calls"] = 0
        state["prompt_tokens"] = 0
        state["completion_tokens"] = 0
        state["total_tokens"] = 0
        state["last_warning"] = None
    return state


def llm_usage_path_for_workspace(
    *,
    memory_dir: Path | None = None,
    config_dir: Path | None = None,
    config_path: Path | None = None,
) -> Path | None:
    """Resolve <workspace>/memory/.llm_usage.json, or None when no workspace exists."""
    if memory_dir is not None:
        return memory_dir / ".llm_usage.json"
    if config_dir is not None:
        return config_dir / "memory" / ".llm_usage.json"
    if config_path is not None:
        return config_path.resolve().parent / "memory" / ".llm_usage.json"
    return None


class LlmBudgetAndCircuitGuard:
    """Thread-safe, cross-process persistent circuit breaker and daily UTC budget ledger."""

    def __init__(
        self,
        storage_path: Path | None = None,
        *,
        max_daily_calls: int | None = None,
        max_daily_tokens: int | None = None,
        environ: Mapping[str, str] | None = None,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        env = os.environ if environ is None else environ
        self._storage_path = storage_path
        self._max_daily_calls = (
            max(0, max_daily_calls)
            if max_daily_calls is not None
            else _parse_non_negative_int_env(
                env, "FARAMIR_LLM_DAILY_MAX_CALLS", DEFAULT_DAILY_MAX_CALLS
            )
        )
        self._max_daily_tokens = (
            max(0, max_daily_tokens)
            if max_daily_tokens is not None
            else _parse_non_negative_int_env(
                env, "FARAMIR_LLM_DAILY_MAX_TOKENS", DEFAULT_DAILY_MAX_TOKENS
            )
        )
        self._clock: Callable[[], datetime] = clock or (lambda: datetime.now(UTC))
        self._lock = threading.RLock()
        self._memory_state: dict[str, Any] = _fresh_state(self._today_utc())

    @property
    def storage_path(self) -> Path | None:
        return self._storage_path

    @property
    def max_daily_calls(self) -> int:
        return self._max_daily_calls

    @property
    def max_daily_tokens(self) -> int:
        return self._max_daily_tokens

    def _now_utc(self) -> datetime:
        return self._clock().astimezone(UTC)

    def _today_utc(self) -> str:
        return self._now_utc().strftime("%Y-%m-%d")

    def _load_unlocked(self, today_utc: str) -> dict[str, Any]:
        if self._storage_path is None:
            self._memory_state = _validate_and_normalize_state(self._memory_state, today_utc)
            return self._memory_state

        if not self._storage_path.is_file():
            self._memory_state = _fresh_state(today_utc)
            return self._memory_state

        try:
            raw_text = read_text_with_retry(self._storage_path, encoding="utf-8")
            parsed: Any = json.loads(raw_text)
        except (OSError, ValueError, UnicodeDecodeError) as exc:
            logger.warning(
                "Resetting corrupted LLM usage ledger at %s (%s)",
                self._storage_path,
                type(exc).__name__,
            )
            self._memory_state = _fresh_state(today_utc)
            return self._memory_state

        self._memory_state = _validate_and_normalize_state(parsed, today_utc)
        return self._memory_state

    def _save_unlocked(self, state: dict[str, Any]) -> None:
        self._memory_state = state
        if self._storage_path is None:
            return
        payload = json.dumps(state, indent=2, sort_keys=True) + "\n"
        atomic_write_text_safe(self._storage_path, payload, newline="", mode=0o600)

    def _locked_op(self, fn: Callable[[dict[str, Any], str], Any], *, persist: bool) -> Any:
        with self._lock:
            today = self._today_utc()
            if self._storage_path is None:
                state = self._load_unlocked(today)
                result = fn(state, today)
                if persist:
                    self._save_unlocked(state)
                return result

            if not persist:
                if not self._storage_path.is_file():
                    state = _fresh_state(today)
                    return fn(state, today)
                with cross_process_file_lock(self._storage_path):
                    state = self._load_unlocked(today)
                    return fn(state, today)

            with cross_process_file_lock(self._storage_path):
                state = self._load_unlocked(today)
                result = fn(state, today)
                self._save_unlocked(state)
                return result

    def check_before_call(self, api_key_fp: str = "") -> None:
        """Fail fast before HTTP I/O when breaker is open or daily budget is exhausted."""
        with self._lock:
            today = self._today_utc()

            def _evaluate(state: dict[str, Any]) -> tuple[bool, LlmPermanentError | None]:
                mutated = False
                cb = state["circuit_breaker"]
                if cb.get("tripped"):
                    tripped_fp = str(cb.get("tripped_key_fp") or "")
                    if tripped_fp != api_key_fp:
                        state["circuit_breaker"] = {
                            "tripped": False,
                            "category": None,
                            "reason": "",
                            "tripped_key_fp": "",
                            "tripped_at": None,
                        }
                        mutated = True
                    else:
                        raw_cat = cb.get("category") or LlmErrorCategory.QUOTA_EXHAUSTED.value
                        try:
                            cat = LlmErrorCategory(raw_cat)
                        except ValueError:
                            cat = LlmErrorCategory.QUOTA_EXHAUSTED
                        reason = str(cb.get("reason") or cat.value)
                        msg = (
                            f"LLM circuit breaker open ({cat.value}): {reason} "
                            "— rotate or test key with 'faramir llm set/test'"
                        )
                        return mutated, LlmPermanentError(
                            category=cat,
                            action_hint=msg,
                            message=msg,
                        )

                calls = int(state.get("calls", 0))
                total_tokens = int(state.get("total_tokens", 0))
                if self._max_daily_calls > 0 and calls >= self._max_daily_calls:
                    msg = (
                        f"Daily LLM heal budget reached "
                        f"({calls}/{self._max_daily_calls} calls on {today} UTC). "
                        "Raise FARAMIR_LLM_DAILY_MAX_CALLS or wait for UTC reset."
                    )
                    return mutated, LlmPermanentError(
                        category=LlmErrorCategory.QUOTA_EXHAUSTED,
                        action_hint=msg,
                        message=msg,
                    )
                if self._max_daily_tokens > 0 and total_tokens >= self._max_daily_tokens:
                    msg = (
                        f"Daily LLM heal budget reached "
                        f"({total_tokens}/{self._max_daily_tokens} tokens on {today} UTC). "
                        "Raise FARAMIR_LLM_DAILY_MAX_TOKENS or wait for UTC reset."
                    )
                    return mutated, LlmPermanentError(
                        category=LlmErrorCategory.QUOTA_EXHAUSTED,
                        action_hint=msg,
                        message=msg,
                    )
                return mutated, None

            if self._storage_path is None:
                state = self._load_unlocked(today)
                mutated, error = _evaluate(state)
                if mutated:
                    self._save_unlocked(state)
            elif not self._storage_path.is_file():
                state = _fresh_state(today)
                _, error = _evaluate(state)
            else:
                with cross_process_file_lock(self._storage_path):
                    state = self._load_unlocked(today)
                    mutated, error = _evaluate(state)
                    if mutated:
                        self._save_unlocked(state)

            if error is not None:
                raise error

    def record_permanent_failure(
        self,
        category: LlmErrorCategory,
        reason: str,
        api_key_fp: str = "",
        *,
        active_secrets: Sequence[str] = (),
    ) -> None:
        """Trip the persistent circuit breaker on AUTH_FAILED or QUOTA_EXHAUSTED."""
        if category not in _BREAKER_TRIP_CATEGORIES:
            return
        safe_reason = scrub_secrets(reason.strip() or category.value, active_secrets)[
            :_MAX_REASON_CHARS
        ]
        now_iso = self._now_utc().isoformat()

        def _mutate(state: dict[str, Any], _today: str) -> None:
            state["circuit_breaker"] = {
                "tripped": True,
                "category": category.value,
                "reason": safe_reason,
                "tripped_key_fp": api_key_fp[:32],
                "tripped_at": now_iso,
            }
            state["last_warning"] = f"Circuit breaker OPEN ({category.value}): {safe_reason}"

        self._locked_op(_mutate, persist=True)

    def reset_circuit_breaker(self) -> bool:
        """Clear tripped circuit-breaker state without creating a file if none exists."""
        with self._lock:
            today = self._today_utc()
            if self._storage_path is None:
                state = self._load_unlocked(today)
                was_tripped = bool(state["circuit_breaker"].get("tripped"))
                state["circuit_breaker"] = {
                    "tripped": False,
                    "category": None,
                    "reason": "",
                    "tripped_key_fp": "",
                    "tripped_at": None,
                }
                if was_tripped:
                    state["last_warning"] = None
                self._save_unlocked(state)
                return was_tripped

            if not self._storage_path.is_file():
                return False

            with cross_process_file_lock(self._storage_path):
                state = self._load_unlocked(today)
                was_tripped = bool(state["circuit_breaker"].get("tripped"))
                if not was_tripped:
                    return False
                state["circuit_breaker"] = {
                    "tripped": False,
                    "category": None,
                    "reason": "",
                    "tripped_key_fp": "",
                    "tripped_at": None,
                }
                state["last_warning"] = None
                self._save_unlocked(state)
                return True

    def record_success(
        self,
        prompt_tokens: int = 0,
        completion_tokens: int = 0,
        rate_limit_snapshot: RateLimitSnapshot | None = None,
        *,
        total_tokens: int | None = None,
    ) -> str | None:
        """Increment daily UTC usage counters and return any 80% budget or rate-limit warning."""
        safe_prompt = max(0, int(prompt_tokens))
        safe_completion = max(0, int(completion_tokens))
        added_total = (
            max(0, int(total_tokens))
            if total_tokens is not None and total_tokens > 0
            else safe_prompt + safe_completion
        )
        now_iso = self._now_utc().isoformat()

        def _mutate(state: dict[str, Any], _today: str) -> str | None:
            state["calls"] = int(state.get("calls", 0)) + 1
            state["prompt_tokens"] = int(state.get("prompt_tokens", 0)) + safe_prompt
            state["completion_tokens"] = int(state.get("completion_tokens", 0)) + safe_completion
            state["total_tokens"] = int(state.get("total_tokens", 0)) + added_total

            warnings: list[str] = []
            calls = state["calls"]
            tokens = state["total_tokens"]
            if (
                self._max_daily_calls > 0
                and (calls / self._max_daily_calls) >= _BUDGET_WARNING_THRESHOLD
            ):
                pct = round((calls / self._max_daily_calls) * 100)
                warnings.append(
                    f"Daily LLM call budget at {pct}% ({calls}/{self._max_daily_calls})"
                )
            if (
                self._max_daily_tokens > 0
                and (tokens / self._max_daily_tokens) >= _BUDGET_WARNING_THRESHOLD
            ):
                pct = round((tokens / self._max_daily_tokens) * 100)
                warnings.append(
                    f"Daily LLM token budget at {pct}% ({tokens}/{self._max_daily_tokens})"
                )

            if rate_limit_snapshot is not None:
                state["last_rate_limit"] = rate_limit_snapshot.to_dict(observed_at=now_iso)
                rl_warn = rate_limit_snapshot.low_quota_warning()
                if rl_warn:
                    warnings.append(rl_warn)

            combined = "; ".join(warnings) if warnings else None
            if combined is not None:
                state["last_warning"] = combined
            return combined

        result: str | None = self._locked_op(_mutate, persist=True)
        return result

    def record_rate_limit_warning(self, rate_limit_snapshot: RateLimitSnapshot) -> str | None:
        """Persist low rate-limit telemetry when provider reports <= 15% remaining."""
        rl_warn = rate_limit_snapshot.low_quota_warning()
        if rl_warn is None:
            return None
        now_iso = self._now_utc().isoformat()

        def _mutate(state: dict[str, Any], _today: str) -> str:
            state["last_rate_limit"] = rate_limit_snapshot.to_dict(observed_at=now_iso)
            state["last_warning"] = rl_warn
            return rl_warn

        result: str = self._locked_op(_mutate, persist=True)
        return result

    def snapshot(self) -> LlmGuardSnapshot:
        """Return a read-only snapshot without creating .llm_usage.json if missing."""

        def _read(state: dict[str, Any], today: str) -> LlmGuardSnapshot:
            cb = state["circuit_breaker"]
            rl = state["last_rate_limit"]
            raw_cat = cb.get("category")
            cat: LlmErrorCategory | None = None
            if isinstance(raw_cat, str):
                try:
                    cat = LlmErrorCategory(raw_cat)
                except ValueError:
                    cat = None
            return LlmGuardSnapshot(
                date_utc=str(state.get("date_utc") or today),
                calls=int(state.get("calls", 0)),
                max_daily_calls=self._max_daily_calls,
                prompt_tokens=int(state.get("prompt_tokens", 0)),
                completion_tokens=int(state.get("completion_tokens", 0)),
                total_tokens=int(state.get("total_tokens", 0)),
                max_daily_tokens=self._max_daily_tokens,
                breaker_tripped=bool(cb.get("tripped")),
                breaker_category=cat,
                breaker_reason=str(cb.get("reason") or ""),
                breaker_key_fp=str(cb.get("tripped_key_fp") or ""),
                breaker_tripped_at=cb.get("tripped_at"),
                last_warning=state.get("last_warning"),
                last_rate_limit_warning=rl.get("warning") if isinstance(rl, dict) else None,
            )

        snap: LlmGuardSnapshot = self._locked_op(_read, persist=False)
        return snap
