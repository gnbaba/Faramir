from __future__ import annotations

from collections.abc import Sequence

from faramir.domain.enums import LlmErrorCategory


class FaramirError(Exception):
    """Base exception for all faramir domain errors."""


class PolicyBlockedError(FaramirError):
    """Raised when robots.txt or site policy prohibits scraping a URL."""

    def __init__(
        self,
        url: str,
        reason: str,
        status_code: int | None = None,
        *,
        block_reason: str | None = None,
    ) -> None:
        self.url = url
        self.reason = reason
        self.status_code = status_code
        self.block_reason = block_reason
        super().__init__(f"Policy blocked for {url}: {reason}")


class NeedsPaidApiError(FaramirError):
    """Raised when target content requires a paid API or authentication wall."""

    def __init__(self, url: str, reason: str, status_code: int | None = None) -> None:
        self.url = url
        self.reason = reason
        self.status_code = status_code
        super().__init__(f"Paid API required for {url}: {reason}")


class FetchError(FaramirError):
    """Raised when an HTTP fetch fails due to transport or server error."""

    def __init__(
        self,
        url: str,
        reason: str,
        *,
        status_code: int | None = None,
        retryable: bool = False,
        block_reason: str | None = None,
    ) -> None:
        self.url = url
        self.reason = reason
        self.status_code = status_code
        self.retryable = retryable
        self.block_reason = block_reason
        super().__init__(f"Fetch failed for {url}: {reason}")


class BrowserUnavailableError(FetchError):
    """Raised when optional Playwright browser fallback is missing or uninitialized."""

    def __init__(self, url: str, reason: str) -> None:
        super().__init__(url, reason, retryable=False)


class SelectorConfigError(FaramirError):
    """Raised when a selector specification is missing or malformed."""


class RecipeError(FaramirError):
    """Raised when a compile recipe is missing, invalid, or unsafe."""


class ExportError(FaramirError):
    """Raised when an export destination or bundle operation fails."""


class ContractViolationError(FaramirError):
    """Raised when extracted data fails its data contract."""

    def __init__(self, source_id: str, violations: Sequence[object]) -> None:
        self.source_id = source_id
        self.violations: tuple[object, ...] = tuple(violations)
        super().__init__(
            f"Contract violated for {source_id} with {len(self.violations)} violation(s)"
        )


class LlmPermanentError(FaramirError):
    """Raised on non-retryable LLM provider errors (auth failure, missing/retired model)."""

    def __init__(
        self,
        category: LlmErrorCategory,
        action_hint: str = "",
        *,
        status_code: int | None = None,
        message: str | None = None,
    ) -> None:
        self.category = category
        self.status_code = status_code
        self.action_hint = action_hint
        super().__init__(message or action_hint or category.value)


class LlmTransientError(FaramirError):
    """Raised on retryable LLM transport, quota, server, or token-budget errors."""

    def __init__(
        self,
        category: LlmErrorCategory,
        action_hint: str = "",
        *,
        status_code: int | None = None,
        message: str | None = None,
        retry_after_seconds: float | None = None,
    ) -> None:
        self.category = category
        self.status_code = status_code
        self.action_hint = action_hint
        self.retry_after_seconds = retry_after_seconds
        super().__init__(message or action_hint or category.value)


class JobCancelledError(FaramirError):
    """Raised when an operator cancels an active background scrape or heal job."""
