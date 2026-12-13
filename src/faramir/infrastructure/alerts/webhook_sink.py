from __future__ import annotations

import json
import logging
from collections.abc import Callable
from typing import Literal

import httpx

from faramir.domain import AlertSeverity, HealthAlert, validate_http_url

_DISCORD_MAX_CONTENT = 2000

_SEVERITY_LOG_LEVEL: dict[AlertSeverity, int] = {
    AlertSeverity.INFO: logging.INFO,
    AlertSeverity.WARNING: logging.WARNING,
    AlertSeverity.CRITICAL: logging.ERROR,
}


def _format_alert_text(alert: HealthAlert) -> str:
    lines = [
        f"[{alert.severity.value.upper()}] {alert.source_id}: {alert.title}",
        alert.message,
        f"created_at={alert.created_at.isoformat()}",
    ]
    if alert.run_id is not None:
        lines.append(f"run_id={alert.run_id}")
    if alert.details:
        lines.append(f"details={json.dumps(alert.details, sort_keys=True)}")
    return "\n".join(lines)


def _cap_discord_content(text: str) -> str:
    if len(text) <= _DISCORD_MAX_CONTENT:
        return text
    return f"{text[: _DISCORD_MAX_CONTENT - 3]}..."


_PayloadFormatter = Callable[[HealthAlert], dict[str, object]]

_PAYLOAD_FORMATTERS: dict[str, _PayloadFormatter] = {
    "generic": lambda alert: alert.model_dump(mode="json"),
    "slack": lambda alert: {"text": _format_alert_text(alert)},
    "discord": lambda alert: {"content": _cap_discord_content(_format_alert_text(alert))},
}


class LoggingAlertSink:
    """Synchronous AlertSink emitting structured operational logs."""

    def __init__(self, logger_name: str = "faramir.alerts") -> None:
        self._logger = logging.getLogger(logger_name)

    def send(self, alert: HealthAlert) -> None:
        """Log alert at severity-mapped level."""
        level = _SEVERITY_LOG_LEVEL[alert.severity]
        run_suffix = f" run_id={alert.run_id}" if alert.run_id is not None else ""
        self._logger.log(
            level,
            "[%s] source=%s title=%s message=%s%s",
            alert.severity.value.upper(),
            alert.source_id,
            alert.title,
            alert.message,
            run_suffix,
        )


class WebhookAlertSink:
    """Synchronous AlertSink dispatching JSON payloads to an HTTP webhook."""

    def __init__(
        self,
        webhook_url: str,
        *,
        client: httpx.Client,
        payload_format: Literal["generic", "slack", "discord"] = "generic",
    ) -> None:
        self._webhook_url = validate_http_url(webhook_url)
        formatter = _PAYLOAD_FORMATTERS.get(payload_format)
        if formatter is None:
            raise ValueError(f"Unsupported payload_format: {payload_format!r}")
        self._client = client
        self._formatter = formatter

    def send(self, alert: HealthAlert) -> None:
        """POST formatted HealthAlert payload synchronously and raise on HTTP error."""
        payload = self._formatter(alert)
        resp = self._client.post(self._webhook_url, json=payload)
        resp.raise_for_status()
