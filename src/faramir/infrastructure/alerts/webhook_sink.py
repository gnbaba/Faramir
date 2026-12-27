from __future__ import annotations

import json
import logging
import re
from collections.abc import Callable, Mapping
from typing import Any, Literal

import httpx

from faramir.domain import AlertSeverity, HealthAlert, validate_http_url
from faramir.infrastructure.http.ssrf import validate_public_http_url

_LOGGER = logging.getLogger(__name__)
_DISCORD_MAX_CONTENT = 2000
_SECRET_URL_RE = re.compile(r"([a-zA-Z][a-zA-Z0-9+.-]*://)([^/\s@]+@)")
_BEARER_RE = re.compile(r"(Bearer\s+)\S+", re.IGNORECASE)
_QUERY_TOKEN_RE = re.compile(
    r"([?&](?:token|key|api_key|secret|password|sig|signature|access_token)=)[^&\s]+",
    re.IGNORECASE,
)


def redact_webhook_text(text: str) -> str:
    """Strip embedded credentials, bearer tokens, and secret query params from webhook errors."""
    cleaned = _SECRET_URL_RE.sub(r"\1***@", text)
    cleaned = _BEARER_RE.sub(r"\1***", cleaned)
    cleaned = _QUERY_TOKEN_RE.sub(r"\1***", cleaned)
    return cleaned


def post_json_webhook(
    webhook_url: str,
    payload: Mapping[str, Any],
    *,
    client: httpx.Client | None = None,
    timeout_seconds: float = 10.0,
    url_validator: Callable[[str], str] | None = None,
) -> int:
    """Validate webhook_url against SSRF and POST a JSON payload with follow_redirects=False."""
    validated_url = validate_http_url(webhook_url)
    validator: Callable[[str], str] = (
        url_validator if url_validator is not None else validate_public_http_url
    )
    validator(validated_url)

    def _send(active_client: httpx.Client) -> int:
        resp = active_client.post(
            validated_url,
            json=dict(payload),
            follow_redirects=False,
            timeout=timeout_seconds,
        )
        resp.raise_for_status()
        return resp.status_code

    try:
        if client is not None and not client.is_closed:
            return _send(client)
        with httpx.Client(timeout=timeout_seconds) as ephemeral_client:
            return _send(ephemeral_client)
    except Exception as exc:
        safe_msg = redact_webhook_text(str(exc).strip() or type(exc).__name__)
        raise RuntimeError(f"Webhook delivery failed ({type(exc).__name__}): {safe_msg}") from exc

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
        url_validator: Callable[[str], str] | None = None,
    ) -> None:
        self._webhook_url = validate_http_url(webhook_url)
        formatter = _PAYLOAD_FORMATTERS.get(payload_format)
        if formatter is None:
            raise ValueError(f"Unsupported payload_format: {payload_format!r}")
        self._url_validator: Callable[[str], str] = (
            url_validator if url_validator is not None else validate_public_http_url
        )
        self._url_validator(self._webhook_url)
        self._client = client
        self._formatter = formatter

    def send(self, alert: HealthAlert) -> None:
        """POST formatted HealthAlert payload synchronously and raise on HTTP error."""
        self._url_validator(self._webhook_url)
        if self._client.is_closed:
            _LOGGER.debug(
                "Skipping webhook alert for source=%s: HTTP client is closed",
                alert.source_id,
            )
            return
        payload = self._formatter(alert)
        try:
            resp = self._client.post(
                self._webhook_url,
                json=payload,
                follow_redirects=False,
            )
        except (RuntimeError, httpx.TransportError) as exc:
            if self._client.is_closed or (
                isinstance(exc, RuntimeError) and "closed" in str(exc).lower()
            ):
                _LOGGER.debug(
                    "Aborted webhook alert for source=%s: HTTP client closed mid-flight",
                    alert.source_id,
                )
                return
            raise
        resp.raise_for_status()
