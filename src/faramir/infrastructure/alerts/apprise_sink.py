from __future__ import annotations

import logging
import re
from collections.abc import Callable, Sequence
from typing import Any

from faramir.domain import AlertSeverity, HealthAlert
from faramir.infrastructure.alerts.webhook_sink import _format_alert_text
from faramir.infrastructure.http.ssrf import validate_apprise_url
from faramir.ports.quality import AlertSink

_LOGGER = logging.getLogger(__name__)
_SCHEME_RE = re.compile(r"^([A-Za-z][A-Za-z0-9+.-]*)://")
_URL_SECRET_RE = re.compile(r"([A-Za-z][A-Za-z0-9+.-]*://)\S+")

_MISSING_APPRISE_MESSAGE = (
    "Apprise is not installed. Install optional alerts support with: "
    "uv tool install --with apprise faramir-cli (or pip install 'faramir-cli[alerts]')."
)


def _extract_scheme(url: str) -> str:
    match = _SCHEME_RE.match(url.strip())
    return match.group(1).lower() if match is not None else "unknown"


def _scrub_secret_urls(text: str, urls: Sequence[str] = ()) -> str:
    cleaned = text
    for url in urls:
        if url:
            cleaned = cleaned.replace(url, f"{_extract_scheme(url)}://[redacted]")
    return _URL_SECRET_RE.sub(r"\1[redacted]", cleaned)


class CompositeAlertSink:
    """Synchronous AlertSink fanning out alerts to multiple sinks with fault isolation."""

    def __init__(self, sinks: Sequence[AlertSink]) -> None:
        self._sinks: tuple[AlertSink, ...] = tuple(sinks)

    @property
    def sinks(self) -> tuple[AlertSink, ...]:
        """Return the ordered tuple of child alert sinks."""
        return self._sinks

    def send(self, alert: HealthAlert) -> None:
        """Dispatch alert to every child sink; isolate per-sink failures."""
        for sink in self._sinks:
            try:
                sink.send(alert)
            except Exception as exc:
                safe_err = _scrub_secret_urls(str(exc))
                _LOGGER.warning(
                    "Alert sink %s failed for source=%s (%s: %s)",
                    type(sink).__name__,
                    alert.source_id,
                    type(exc).__name__,
                    safe_err,
                )


class AppriseAlertSink:
    """Lazy-imported synchronous AlertSink dispatching via optional Apprise URLs."""

    def __init__(
        self,
        urls: Sequence[str],
        *,
        timeout_seconds: float = 10.0,
        url_validator: Callable[[str], str] | None = None,
    ) -> None:
        if timeout_seconds <= 0:
            raise ValueError("timeout_seconds must be positive")
        cleaned: list[str] = []
        for raw in urls:
            trimmed = raw.strip()
            if not trimmed:
                raise ValueError("Apprise alert URLs must not contain blank entries")
            validate_apprise_url(trimmed, url_validator=url_validator)
            cleaned.append(trimmed)
        if not cleaned:
            raise ValueError("AppriseAlertSink requires at least one non-empty URL")
        self._urls: tuple[str, ...] = tuple(cleaned)
        self._schemes: tuple[str, ...] = tuple(_extract_scheme(url) for url in cleaned)
        self._timeout_seconds = timeout_seconds
        self._url_validator = url_validator

    def __repr__(self) -> str:
        return (
            f"AppriseAlertSink(targets={len(self._urls)}, "
            f"schemes={list(self._schemes)!r})"
        )

    @staticmethod
    def _import_apprise() -> Any:
        try:
            import apprise
        except ImportError as exc:
            raise RuntimeError(_MISSING_APPRISE_MESSAGE) from exc
        return apprise

    def send(self, alert: HealthAlert) -> None:
        """Dispatch alert to all configured Apprise targets without exposing raw URLs."""
        for url in self._urls:
            validate_apprise_url(url, url_validator=self._url_validator)
        apprise = self._import_apprise()
        apobj = apprise.Apprise()
        added = 0
        for idx, url in enumerate(self._urls):
            try:
                ok_add = bool(apobj.add(url))
            except Exception as exc:
                safe_err = _scrub_secret_urls(str(exc), self._urls)
                raise RuntimeError(
                    f"Apprise target #{idx + 1} (scheme={self._schemes[idx]}) "
                    f"failed to load: {safe_err}"
                ) from None
            if ok_add:
                added += 1
            else:
                _LOGGER.warning(
                    "Apprise rejected alert target #%d (scheme=%s)",
                    idx + 1,
                    self._schemes[idx],
                )

        if added == 0:
            _LOGGER.warning(
                "Apprise has no valid targets to notify for source=%s (configured=%d)",
                alert.source_id,
                len(self._urls),
            )
            return

        notify_type_enum = getattr(apprise, "NotifyType", None)
        severity_map: dict[AlertSeverity, Any] = {
            AlertSeverity.INFO: getattr(notify_type_enum, "INFO", "info"),
            AlertSeverity.WARNING: getattr(notify_type_enum, "WARNING", "warning"),
            AlertSeverity.CRITICAL: getattr(notify_type_enum, "FAILURE", "failure"),
        }
        notify_type = severity_map[alert.severity]
        title = f"[{alert.severity.value.upper()}] {alert.title}"
        body = _format_alert_text(alert)

        try:
            delivered = bool(
                apobj.notify(
                    title=title,
                    body=body,
                    notify_type=notify_type,
                )
            )
        except Exception as exc:
            safe_err = _scrub_secret_urls(str(exc), self._urls)
            raise RuntimeError(
                f"Apprise notify failed for source={alert.source_id}: {safe_err}"
            ) from None

        if not delivered:
            _LOGGER.warning(
                "Apprise notification returned False for source=%s (targets=%d, schemes=%s)",
                alert.source_id,
                added,
                ",".join(self._schemes),
            )
