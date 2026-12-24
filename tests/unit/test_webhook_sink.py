from __future__ import annotations

import json
import logging
from datetime import UTC, datetime
from typing import Any
from uuid import UUID

import httpx
import pytest

from faramir.domain import AlertSeverity, HealthAlert
from faramir.infrastructure.alerts import LoggingAlertSink, WebhookAlertSink
from faramir.ports import AlertSink

_DEFAULT_RUN_ID = UUID("11111111-2222-3333-4444-555555555555")


def _allow_url(url: str) -> str:
    return url


def _make_alert(
    *,
    severity: AlertSeverity = AlertSeverity.WARNING,
    message: str = "Volume dropped below threshold",
    run_id: UUID | None = _DEFAULT_RUN_ID,
) -> HealthAlert:
    return HealthAlert(
        source_id="hn-frontpage",
        severity=severity,
        title="Volume Drift",
        message=message,
        created_at=datetime(2026, 2, 1, 12, 0, 0, tzinfo=UTC),
        run_id=run_id,
        details={"observed": 2, "expected": 20},
    )


def test_alert_sinks_implement_alert_sink_protocol() -> None:
    client = httpx.Client(transport=httpx.MockTransport(lambda req: httpx.Response(200)))
    logging_sink = LoggingAlertSink()
    webhook_sink = WebhookAlertSink(
        "https://hooks.example.com/alert", client=client, url_validator=_allow_url
    )

    assert isinstance(logging_sink, AlertSink)
    assert isinstance(webhook_sink, AlertSink)


@pytest.mark.parametrize(
    ("severity", "expected_level", "expected_label"),
    [
        (AlertSeverity.INFO, logging.INFO, "INFO"),
        (AlertSeverity.WARNING, logging.WARNING, "WARNING"),
        (AlertSeverity.CRITICAL, logging.ERROR, "CRITICAL"),
    ],
)
def test_logging_alert_sink_maps_severity_levels(
    caplog: pytest.LogCaptureFixture,
    severity: AlertSeverity,
    expected_level: int,
    expected_label: str,
) -> None:
    sink = LoggingAlertSink("faramir.test.alerts")
    alert = _make_alert(severity=severity)

    with caplog.at_level(logging.INFO, logger="faramir.test.alerts"):
        sink.send(alert)

    assert len(caplog.records) == 1
    record = caplog.records[0]
    assert record.levelno == expected_level
    msg = record.getMessage()
    assert expected_label in msg
    assert "hn-frontpage" in msg
    assert "Volume Drift" in msg
    assert "Volume dropped below threshold" in msg
    assert "11111111-2222-3333-4444-555555555555" in msg


def test_logging_alert_sink_without_run_id(caplog: pytest.LogCaptureFixture) -> None:
    sink = LoggingAlertSink("faramir.test.alerts")
    alert = _make_alert(severity=AlertSeverity.INFO, run_id=None)

    with caplog.at_level(logging.INFO, logger="faramir.test.alerts"):
        sink.send(alert)

    assert len(caplog.records) == 1
    assert "run_id=" not in caplog.records[0].getMessage()


@pytest.mark.parametrize(
    "bad_url",
    [
        "ftp://hooks.example.com/alert",
        "not-a-url",
        "https://hooks.example.com/has space",
        "",
    ],
)
def test_webhook_alert_sink_rejects_invalid_url_on_init(bad_url: str) -> None:
    client = httpx.Client(transport=httpx.MockTransport(lambda req: httpx.Response(200)))
    with pytest.raises(ValueError):
        WebhookAlertSink(bad_url, client=client)


def test_webhook_alert_sink_rejects_invalid_payload_format() -> None:
    client = httpx.Client(transport=httpx.MockTransport(lambda req: httpx.Response(200)))
    invalid_format: Any = "teams"
    with pytest.raises(ValueError):
        WebhookAlertSink(
            "https://hooks.example.com/alert",
            client=client,
            payload_format=invalid_format,
        )


def test_webhook_alert_sink_generic_payload() -> None:
    captured: list[httpx.Request] = []

    def handler(req: httpx.Request) -> httpx.Response:
        captured.append(req)
        return httpx.Response(204)

    client = httpx.Client(transport=httpx.MockTransport(handler))
    sink = WebhookAlertSink(
        "https://hooks.example.com/generic", client=client, url_validator=_allow_url
    )
    alert = _make_alert(severity=AlertSeverity.CRITICAL)

    sink.send(alert)

    assert len(captured) == 1
    assert captured[0].method == "POST"
    assert str(captured[0].url) == "https://hooks.example.com/generic"
    body = json.loads(captured[0].content.decode("utf-8"))
    assert body == alert.model_dump(mode="json")


def test_webhook_alert_sink_slack_payload() -> None:
    captured: list[dict[str, Any]] = []

    def handler(req: httpx.Request) -> httpx.Response:
        captured.append(json.loads(req.content.decode("utf-8")))
        return httpx.Response(200, text="ok")

    client = httpx.Client(transport=httpx.MockTransport(handler))
    sink = WebhookAlertSink(
        "https://hooks.example.com/slack",
        client=client,
        payload_format="slack",
        url_validator=_allow_url,
    )
    alert = _make_alert(severity=AlertSeverity.CRITICAL)

    sink.send(alert)

    assert len(captured) == 1
    assert list(captured[0].keys()) == ["text"]
    text = captured[0]["text"]
    assert isinstance(text, str)
    assert "CRITICAL" in text
    assert "hn-frontpage" in text
    assert "Volume Drift" in text
    assert "Volume dropped below threshold" in text
    assert "2026-02-01T12:00:00+00:00" in text
    assert "11111111-2222-3333-4444-555555555555" in text


def test_webhook_alert_sink_discord_payload_caps_at_2000_chars() -> None:
    captured: list[dict[str, Any]] = []

    def handler(req: httpx.Request) -> httpx.Response:
        captured.append(json.loads(req.content.decode("utf-8")))
        return httpx.Response(204)

    client = httpx.Client(transport=httpx.MockTransport(handler))
    sink = WebhookAlertSink(
        "https://hooks.example.com/discord",
        client=client,
        payload_format="discord",
        url_validator=_allow_url,
    )
    long_message = "x" * 3000
    alert = _make_alert(severity=AlertSeverity.WARNING, message=long_message)

    sink.send(alert)

    assert len(captured) == 1
    assert list(captured[0].keys()) == ["content"]
    content = captured[0]["content"]
    assert isinstance(content, str)
    assert len(content) <= 2000
    assert content.endswith("...")
    assert "WARNING" in content
    assert "hn-frontpage" in content


@pytest.mark.parametrize("status_code", [500, 503])
def test_webhook_alert_sink_raises_on_http_error(status_code: int) -> None:
    client = httpx.Client(
        transport=httpx.MockTransport(lambda req: httpx.Response(status_code, text="err"))
    )
    sink = WebhookAlertSink(
        "https://hooks.example.com/fail", client=client, url_validator=_allow_url
    )

    with pytest.raises(httpx.HTTPStatusError):
        sink.send(_make_alert())
