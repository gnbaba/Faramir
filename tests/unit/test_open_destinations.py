from __future__ import annotations

import builtins
import importlib.util
import io
import logging
import os
import sys
import types
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from uuid import uuid4

import feedparser
import openpyxl
import pytest
from pydantic import ValidationError

from faramir.domain.compile import (
    CompiledDataset,
    CompileFormat,
    CompileRecipe,
    resolve_compile_columns,
)
from faramir.domain.contracts import HealthAlert
from faramir.domain.enums import AlertSeverity, ConnectorType
from faramir.domain.models import Mention, SourceConfig
from faramir.infrastructure.alerts import (
    AppriseAlertSink,
    CompositeAlertSink,
    LoggingAlertSink,
    WebhookAlertSink,
)
from faramir.infrastructure.config import AppConfig, load_app_config
from faramir.infrastructure.exports.compile_writers import write_compiled_dataset
from faramir.infrastructure.exports.file_exporter import (
    atomic_write_bytes,
    strip_illegal_xml_chars,
)
from faramir.interfaces.bootstrap import build_container
from faramir.pipeline.compiler import MentionCompiler

_BASE_TIME = datetime(2026, 12, 15, 10, 30, 0, tzinfo=UTC)


def _make_mention(
    *,
    source_id: str = "shop-a",
    external_id: str = "item-1",
    canonical_url: str = "https://example.com/items/1",
    title: str | None = "Widget Alpha",
    body: str = "Clean description body",
    rating: float | None = 4.5,
    tags: tuple[str, ...] = ("deals", "hardware"),
    published_at: datetime | None = _BASE_TIME,
    fetched_at: datetime = _BASE_TIME,
    extra_fields: dict[str, Any] | None = None,
) -> Mention:
    return Mention(
        source_id=source_id,
        external_id=external_id,
        canonical_url=canonical_url,
        published_at=published_at,
        fetched_at=fetched_at,
        title=title,
        body=body,
        rating=rating,
        tags=tags,
        content_hash="b" * 64,
        simhash=42,
        selector_version="1.0.0+deadbeef",
        schema_preset="product",
        extra_fields=extra_fields or {},
    )


class _StubMentionRepo:
    def __init__(self, mentions: list[Mention]) -> None:
        self._mentions = tuple(mentions)

    def upsert_batch(self, mentions: Any, run_id: Any) -> int:
        return len(mentions)

    def find_existing_urls(self, urls: Any) -> dict[str, tuple[str, str]]:
        return {}

    def find_recent_simhashes(self, since: datetime) -> tuple[Any, ...]:
        return ()

    def list_mentions(self, **_kwargs: Any) -> tuple[Mention, ...]:
        return self._mentions

    def list_extra_field_keys(self, **_kwargs: Any) -> tuple[str, ...]:
        return tuple(sorted({k for m in self._mentions for k in m.extra_fields}))

    def get_by_key(self, source_id: str, external_id: str) -> Mention | None:
        return None

    def find_by_keys(self, source_id: str, external_ids: Any) -> dict[str, Mention]:
        return {}

    def count_by_source(self, source_id: str | None = None) -> dict[str, int]:
        return {}


class _RecordingSink:
    def __init__(self, *, fail_msg: str | None = None) -> None:
        self.fail_msg = fail_msg
        self.received: list[HealthAlert] = []

    def send(self, alert: HealthAlert) -> None:
        if self.fail_msg is not None:
            raise RuntimeError(self.fail_msg)
        self.received.append(alert)


def _sample_alert(severity: AlertSeverity = AlertSeverity.WARNING) -> HealthAlert:
    return HealthAlert(
        source_id="shop-a",
        severity=severity,
        title="Price drop detected",
        message="Widget Alpha dropped by 20%",
        created_at=_BASE_TIME,
        run_id=uuid4(),
        details={"changed": 1},
    )


# --- 1. Binary Atomic Write & Excel (.xlsx) Tests ---


def test_atomic_write_bytes_writes_and_cleans_up_tmp_on_replace_failure(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    target = tmp_path / "nested" / "file.bin"
    payload = b"\x00\x01\x02faramir-binary"
    written = atomic_write_bytes(target, payload)
    assert written == target
    assert target.read_bytes() == payload

    def _boom(_src: Any, _dst: Any) -> None:
        raise OSError("simulated replace failure")

    monkeypatch.setattr(os, "replace", _boom)
    fail_target = tmp_path / "nested" / "broken.bin"
    with pytest.raises(OSError, match="simulated replace failure"):
        atomic_write_bytes(fail_target, b"partial")
    assert not fail_target.exists()
    assert list((tmp_path / "nested").glob("*.tmp")) == []


def test_xlsx_writer_types_formulas_xml_control_chars_and_workbook_features(
    tmp_path: Path,
) -> None:
    cols = resolve_compile_columns(
        [
            "title",
            "published_at",
            "extra.price",
            "extra.delta",
            "extra.in_stock",
            "extra.nan_val",
            "extra.inf_val",
            "extra.formula",
            "extra.ctrl",
            "extra.meta_obj",
        ]
    )
    rows = (
        {
            "title": "=CMD('calc')",
            "published_at": _BASE_TIME,
            "price": 199.95,
            "delta": -15.5,
            "in_stock": True,
            "nan_val": float("nan"),
            "inf_val": float("inf"),
            "formula": "+1+1",
            "ctrl": "hello\x00world\x07!\x0b\x1f",
            "meta_obj": {"k": "v"},
        },
        {
            "title": "-2+3",
            "published_at": _BASE_TIME,
            "price": 42,
            "delta": -7,
            "in_stock": False,
            "nan_val": None,
            "inf_val": float("-inf"),
            "formula": "@SUM(A1)",
            "ctrl": "\t=1",
            "meta_obj": ["a", "b"],
        },
        {
            "title": "\r=1",
            "published_at": _BASE_TIME,
            "price": 0,
            "delta": 0.0,
            "in_stock": True,
            "nan_val": None,
            "inf_val": None,
            "formula": "\x00=EVIL(1)",
            "ctrl": "normal",
            "meta_obj": None,
        },
    )
    dataset = CompiledDataset(
        rows=rows,
        columns=cols,
        sources_included=("shop-a",),
        duplicates_removed=0,
        total_matched=3,
    )
    recipe = CompileRecipe(
        name="a-very-long-recipe-slug-exceeding-excel-thirty-one-chars",
        format=CompileFormat.XLSX,
    )
    dest = tmp_path / "export.xlsx"
    result = write_compiled_dataset(dataset, recipe, dest)

    assert result.format == CompileFormat.XLSX
    assert result.row_count == 3
    assert dest.is_file()

    wb = openpyxl.load_workbook(dest)
    ws = wb.active
    assert ws is not None
    assert len(ws.title) <= 31
    assert ws.freeze_panes == "A2"
    assert ws.auto_filter.ref is not None
    assert ws.max_row == 4
    assert ws.max_column == len(cols)

    # Bold header row
    header_vals = [ws.cell(row=1, column=i).value for i in range(1, len(cols) + 1)]
    assert header_vals == [c.header for c in cols]
    assert all(ws.cell(row=1, column=i).font.bold for i in range(1, len(cols) + 1))

    # Row 2: native types & formula neutralization & XML control-char stripping
    assert ws.cell(row=2, column=1).value == "'=CMD('calc')"
    assert ws.cell(row=2, column=2).value == _BASE_TIME.isoformat()
    assert ws.cell(row=2, column=3).value == 199.95
    assert isinstance(ws.cell(row=2, column=3).value, float)
    assert ws.cell(row=2, column=4).value == -15.5
    assert isinstance(ws.cell(row=2, column=4).value, float)
    assert ws.cell(row=2, column=5).value is True
    assert ws.cell(row=2, column=6).value is None
    assert ws.cell(row=2, column=7).value is None
    assert ws.cell(row=2, column=8).value == "'+1+1"
    assert ws.cell(row=2, column=9).value == "helloworld!"
    assert ws.cell(row=2, column=10).value == '{"k":"v"}'

    # Row 3: negative int, False bool, @SUM, leading tab formula
    assert ws.cell(row=3, column=1).value == "'-2+3"
    assert ws.cell(row=3, column=3).value == 42
    assert isinstance(ws.cell(row=3, column=3).value, int)
    assert ws.cell(row=3, column=4).value == -7
    assert ws.cell(row=3, column=5).value is False
    assert ws.cell(row=3, column=7).value is None
    assert ws.cell(row=3, column=8).value == "'@SUM(A1)"
    assert ws.cell(row=3, column=9).value == "'\t=1"
    assert ws.cell(row=3, column=10).value == "a|b"

    # Row 4: leading CR formula and NUL-prefixed formula bypass prevented
    # Note: openpyxl normalizes raw CR inside XML strings on load, so check leading apostrophe
    row4_title = ws.cell(row=4, column=1).value
    assert isinstance(row4_title, str) and row4_title.startswith("'")
    assert ws.cell(row=4, column=8).value == "'=EVIL(1)"
    assert strip_illegal_xml_chars("a\x00\x07\x0b\x0c\x1fb") == "ab"


# --- 2. RSS 2.0 Writer Tests ---


def test_rss_writer_parses_cleanly_with_feedparser_even_with_custom_columns(
    tmp_path: Path,
) -> None:
    m1 = _make_mention(
        source_id="shop-a",
        external_id="sku-1",
        canonical_url="https://shop.example.com/item/1",
        title="Widget <Alpha> & Co\x00\x07",
        body="Great widget & fast shipping\x1f",
        tags=("deals", "hardware"),
        extra_fields={"price": 49.99, "availability": "in_stock"},
    )
    m2 = _make_mention(
        source_id="shop-b",
        external_id="sku-2",
        canonical_url="https://shop.example.com/item/2",
        title="Gadget Beta",
        body="Second item body",
        tags=("gadgets",),
        extra_fields={"price": 99.0},
    )
    # Deliberately omit core fields like canonical_url/body/published_at from columns
    recipe = CompileRecipe(
        name="custom-rss-feed",
        description="Tracked deals & drops",
        format=CompileFormat.RSS,
        columns=("title", "extra.price"),
    )
    dataset = MentionCompiler(_StubMentionRepo([m1, m2])).preview(recipe)
    dest = tmp_path / "feed.xml"
    result = write_compiled_dataset(dataset, recipe, dest, compiled_at=_BASE_TIME)

    assert result.format == CompileFormat.RSS
    assert result.row_count == 2
    raw_bytes = dest.read_bytes()
    assert raw_bytes.startswith(b'<?xml version="1.0" encoding="UTF-8"?>\n')

    parsed = feedparser.parse(io.BytesIO(raw_bytes))
    assert parsed.bozo is False
    assert parsed.feed.title == "custom-rss-feed"
    assert parsed.feed.description == "Tracked deals & drops"
    assert parsed.feed.generator == "Faramir"
    assert parsed.feed.link.startswith("https://shop.example.com/")
    assert "GMT" in parsed.feed.updated

    assert len(parsed.entries) == 2
    by_guid = {entry.id: entry for entry in parsed.entries}
    assert set(by_guid.keys()) == {"shop-a:sku-1", "shop-b:sku-2"}

    e1 = by_guid["shop-a:sku-1"]
    assert e1.title == "Widget <Alpha> & Co"
    assert e1.link == "https://shop.example.com/item/1"
    assert "GMT" in e1.published
    assert "Great widget & fast shipping" in e1.description
    assert "price: 49.99" in e1.description
    assert "availability: in_stock" in e1.description
    cats = [t["term"] for t in e1.tags]
    assert cats == ["shop-a", "deals", "hardware"]


def test_rss_writer_row_only_fallback_when_mentions_empty(tmp_path: Path) -> None:
    cols = resolve_compile_columns(["title", "canonical_url", "body", "extra.sku"])
    dataset = CompiledDataset(
        rows=(
            {
                "title": "Row Fallback Item",
                "canonical_url": "https://example.com/fallback",
                "body": "Fallback body",
                "sku": "FB-99",
            },
        ),
        columns=cols,
        sources_included=("src-x",),
        duplicates_removed=0,
        total_matched=1,
        mentions=(),
    )
    recipe = CompileRecipe(name="row-fallback", format=CompileFormat.RSS)
    dest = tmp_path / "fallback.xml"
    write_compiled_dataset(dataset, recipe, dest, compiled_at=_BASE_TIME)

    parsed = feedparser.parse(io.BytesIO(dest.read_bytes()))
    assert parsed.bozo is False
    assert len(parsed.entries) == 1
    assert parsed.entries[0].title == "Row Fallback Item"
    assert parsed.entries[0].link == "https://example.com/fallback"
    assert "sku: FB-99" in parsed.entries[0].description


# --- 3. CompositeAlertSink, AppriseAlertSink & Bootstrap Wiring ---


def test_composite_alert_sink_fans_out_and_isolates_failures(
    caplog: pytest.LogCaptureFixture,
) -> None:
    secret_url = "tgram://SECRET_BOT_TOKEN/12345"
    sink_ok_1 = _RecordingSink()
    sink_bad = _RecordingSink(fail_msg=f"failed calling {secret_url}")
    sink_ok_2 = _RecordingSink()
    composite = CompositeAlertSink([sink_ok_1, sink_bad, sink_ok_2])

    alert = _sample_alert()
    with caplog.at_level(logging.WARNING):
        composite.send(alert)

    assert sink_ok_1.received == [alert]
    assert sink_ok_2.received == [alert]
    assert secret_url not in caplog.text
    assert "SECRET_BOT_TOKEN" not in caplog.text


def test_apprise_sink_missing_dependency_and_mocked_secret_hygiene(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    secret_url = "tgram://SECRET_BOT_TOKEN/12345"
    sink = AppriseAlertSink([secret_url])

    # repr must never expose raw URL or token
    rep = repr(sink)
    assert "SECRET_BOT_TOKEN" not in rep
    assert secret_url not in rep
    assert "tgram" in rep

    # Confirm apprise is NOT installed in this test environment and raises clean remediation
    real_import = builtins.__import__

    def _block_apprise(name: str, *args: Any, **kwargs: Any) -> Any:
        if name == "apprise" or name.startswith("apprise."):
            raise ImportError("No module named 'apprise'")
        return real_import(name, *args, **kwargs)

    monkeypatch.setattr(builtins, "__import__", _block_apprise)
    with pytest.raises(RuntimeError, match="faramir-cli\\[alerts\\]") as exc_info:
        sink.send(_sample_alert())
    assert "SECRET_BOT_TOKEN" not in str(exc_info.value)

    # Now inject a mock `apprise` module into sys.modules
    calls: list[dict[str, Any]] = []
    added_urls: list[str] = []
    notify_return = {"value": True}
    notify_error: dict[str, Exception | None] = {"exc": None}

    class _MockNotifyType:
        INFO = "mock_info"
        WARNING = "mock_warning"
        FAILURE = "mock_failure"

    class _MockApprise:
        def add(self, url: str) -> bool:
            added_urls.append(url)
            return True

        def notify(self, *, title: str, body: str, notify_type: Any) -> bool:
            if notify_error["exc"] is not None:
                raise notify_error["exc"]
            calls.append({"title": title, "body": body, "notify_type": notify_type})
            return notify_return["value"]

    mock_mod = types.ModuleType("apprise")
    mock_mod.Apprise = _MockApprise  # type: ignore[attr-defined]
    mock_mod.NotifyType = _MockNotifyType  # type: ignore[attr-defined]
    monkeypatch.setattr(builtins, "__import__", real_import)
    monkeypatch.setitem(sys.modules, "apprise", mock_mod)

    # Verify all 3 severity mappings
    sink.send(_sample_alert(AlertSeverity.INFO))
    sink.send(_sample_alert(AlertSeverity.WARNING))
    sink.send(_sample_alert(AlertSeverity.CRITICAL))

    assert added_urls == [secret_url, secret_url, secret_url]
    assert [c["notify_type"] for c in calls] == [
        "mock_info",
        "mock_warning",
        "mock_failure",
    ]

    # When notify returns False, warning is logged with zero secret exposure
    notify_return["value"] = False
    caplog.clear()
    with caplog.at_level(logging.WARNING):
        sink.send(_sample_alert(AlertSeverity.WARNING))
    assert "returned False" in caplog.text
    assert "SECRET_BOT_TOKEN" not in caplog.text
    assert secret_url not in caplog.text

    # When notify raises an error containing the secret URL, exception is scrubbed
    notify_error["exc"] = RuntimeError(f"gateway rejected {secret_url}")
    with pytest.raises(RuntimeError) as err_info:
        sink.send(_sample_alert(AlertSeverity.CRITICAL))
    assert "SECRET_BOT_TOKEN" not in str(err_info.value)
    assert secret_url not in str(err_info.value)


def test_app_config_apprise_urls_env_expansion_and_blank_rejection(tmp_path: Path) -> None:
    cfg_path = tmp_path / "config.yaml"
    cfg_path.write_text(
        'database_url: "sqlite:///:memory:"\n'
        "alert_apprise_urls:\n"
        '  - "${MY_APPRISE_URL}"\n'
        "sources:\n"
        "  - source_id: shop-a\n"
        "    connector_type: static_html\n"
        '    base_url: "https://shop.example.com"\n'
        "    alert_on_changes: true\n",
        encoding="utf-8",
    )
    loaded = load_app_config(
        cfg_path,
        environ={"MY_APPRISE_URL": "tgram://TOKEN/999"},
    )
    assert loaded.alert_apprise_urls == ("tgram://TOKEN/999",)
    assert loaded.sources[0].alert_on_changes is True

    with pytest.raises(ValidationError):
        AppConfig(database_url="sqlite:///:memory:", alert_apprise_urls=("   ",))


def test_bootstrap_wires_alert_sinks_and_warns_gracefully_without_apprise(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    import socket

    monkeypatch.setattr(
        socket,
        "getaddrinfo",
        lambda host, port, type=0: [
            (socket.AF_INET, socket.SOCK_STREAM, 6, "", ("93.184.216.34", int(port or 443)))
        ],
    )
    base_src = (
        SourceConfig(
            source_id="shop-a",
            connector_type=ConnectorType.STATIC_HTML,
            base_url="https://shop.example.com",
        ),
    )

    # 0 sinks -> LoggingAlertSink
    with build_container(AppConfig(database_url="sqlite:///:memory:", sources=base_src)) as c0:
        assert isinstance(c0.alert_sink, LoggingAlertSink)

    # 1 sink (webhook only) -> WebhookAlertSink
    with build_container(
        AppConfig(
            database_url="sqlite:///:memory:",
            alert_webhook_url="https://hooks.example.com/abc",
            sources=base_src,
        )
    ) as c1:
        assert isinstance(c1.alert_sink, WebhookAlertSink)

    # Missing apprise with alert_apprise_urls -> warns without crashing or leaking secret
    secret_url = "tgram://SUPER_SECRET_BOT/11111"
    real_find_spec = importlib.util.find_spec
    monkeypatch.setattr(
        importlib.util,
        "find_spec",
        lambda name, *a, **kw: None if name == "apprise" else real_find_spec(name, *a, **kw),
    )
    caplog.clear()
    with (
        caplog.at_level(logging.WARNING),
        build_container(
            AppConfig(
                database_url="sqlite:///:memory:",
                alert_apprise_urls=(secret_url,),
                sources=base_src,
            )
        ) as c_missing,
    ):
        assert isinstance(c_missing.alert_sink, LoggingAlertSink)
    assert "faramir-cli[alerts]" in caplog.text
    assert "SUPER_SECRET_BOT" not in caplog.text
    assert secret_url not in caplog.text

    # Mocked apprise present: 1 sink -> AppriseAlertSink; 2 sinks -> CompositeAlertSink
    monkeypatch.setattr(
        importlib.util,
        "find_spec",
        lambda name, *a, **kw: object() if name == "apprise" else real_find_spec(name, *a, **kw),
    )
    with build_container(
        AppConfig(
            database_url="sqlite:///:memory:",
            alert_apprise_urls=(secret_url,),
            sources=base_src,
        )
    ) as c_apprise_only:
        assert isinstance(c_apprise_only.alert_sink, AppriseAlertSink)

    with build_container(
        AppConfig(
            database_url="sqlite:///:memory:",
            alert_webhook_url="https://hooks.example.com/abc",
            alert_apprise_urls=(secret_url,),
            sources=base_src,
        )
    ) as c_both:
        assert isinstance(c_both.alert_sink, CompositeAlertSink)
        assert len(c_both.alert_sink.sinks) == 2
        assert isinstance(c_both.alert_sink.sinks[0], WebhookAlertSink)
        assert isinstance(c_both.alert_sink.sinks[1], AppriseAlertSink)
