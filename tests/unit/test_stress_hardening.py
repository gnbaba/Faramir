from __future__ import annotations

import io
import json
import sys
import threading
import time
import types
from pathlib import Path
from typing import Any
from unittest.mock import patch

import pytest
from typer.testing import CliRunner

from faramir.domain.cancellation import CancellationToken
from faramir.domain.exceptions import BrowserUnavailableError, JobCancelledError
from faramir.infrastructure.browser.playwright_renderer import (
    PlaywrightBrowserRenderer,
    _PlaywrightCancelHandle,
)
from faramir.infrastructure.config import load_app_config, load_data_contract
from faramir.interfaces import cli as cli_mod
from faramir.interfaces.bootstrap import resolve_default_fixtures_dir
from faramir.interfaces.console import safe_echo


class _FakeLoop:
    """Minimal asyncio-like loop double recording threadsafe callbacks."""

    def __init__(self, *, closed: bool = False) -> None:
        self._closed = closed
        self.callbacks: list[Any] = []

    def is_closed(self) -> bool:
        return self._closed

    def call_soon_threadsafe(self, fn: Any) -> None:
        self.callbacks.append(fn)


class _FakeBrowserImpl:
    def __init__(self) -> None:
        self.close_calls = 0
        self.reasons: list[str | None] = []

    async def close(self, reason: str | None) -> None:
        self.close_calls += 1
        self.reasons.append(reason)


class _FakeBrowser:
    def __init__(self, loop: _FakeLoop, impl: _FakeBrowserImpl) -> None:
        self._loop = loop
        self._impl_obj = impl


def test_playwright_cancel_handle_schedules_loop_close_once() -> None:
    import asyncio

    loop = _FakeLoop()
    impl = _FakeBrowserImpl()
    handle = _PlaywrightCancelHandle(_FakeBrowser(loop, impl))

    handle.close()
    handle.close()  # idempotent second call

    assert len(loop.callbacks) == 1

    async def _drain() -> None:
        loop.callbacks[0]()
        await asyncio.sleep(0)

    asyncio.run(_drain())
    assert impl.close_calls == 1
    assert impl.reasons == ["Cancelled by operator"]


def test_playwright_cancel_handle_ignores_closed_loop_and_plain_doubles() -> None:
    closed_loop = _FakeLoop(closed=True)
    impl = _FakeBrowserImpl()
    _PlaywrightCancelHandle(_FakeBrowser(closed_loop, impl)).close()
    assert closed_loop.callbacks == []

    # Plain double without _loop/_impl_obj must not raise
    _PlaywrightCancelHandle(object()).close()


def test_playwright_renderer_aborts_semaphore_wait_promptly_on_cancel(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    pw_mod = types.ModuleType("playwright")
    sync_mod = types.ModuleType("playwright.sync_api")

    def _forbid_sync_playwright() -> Any:
        raise AssertionError(
            "sync_playwright must not be invoked when cancelled while waiting on semaphore"
        )

    sync_mod.sync_playwright = _forbid_sync_playwright  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "playwright", pw_mod)
    monkeypatch.setitem(sys.modules, "playwright.sync_api", sync_mod)

    sem = threading.Semaphore(1)
    assert sem.acquire(blocking=False)
    token = CancellationToken()
    renderer = PlaywrightBrowserRenderer(
        browser_semaphore=sem,
        allow_private_hosts=True,
    )

    timer = threading.Timer(0.15, token.cancel)
    timer.start()
    started = time.perf_counter()
    try:
        with pytest.raises(JobCancelledError):
            renderer.render(
                "http://127.0.0.1:1/spa",
                user_agent="FaramirTest/0.1",
                cancel_token=token,
            )
    finally:
        timer.cancel()
        sem.release()

    elapsed = time.perf_counter() - started
    assert elapsed < 1.5


def test_playwright_renderer_fails_fast_when_playwright_absent_even_if_semaphore_held(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setitem(sys.modules, "playwright.sync_api", None)

    sem = threading.Semaphore(1)
    assert sem.acquire(blocking=False)
    renderer = PlaywrightBrowserRenderer(
        browser_semaphore=sem,
        allow_private_hosts=True,
    )

    started = time.perf_counter()
    try:
        with pytest.raises(BrowserUnavailableError):
            renderer.render(
                "http://127.0.0.1:1/spa",
                user_agent="FaramirTest/0.1",
                cancel_token=CancellationToken(),
            )
    finally:
        sem.release()

    elapsed = time.perf_counter() - started
    assert elapsed < 0.5


def test_load_app_config_and_data_contract_wrap_yaml_syntax_errors(tmp_path: Path) -> None:
    bad_cfg = tmp_path / "bad_config.yaml"
    bad_cfg.write_text("sources:\n  - [unclosed: yaml: :\n", encoding="utf-8")

    with pytest.raises(ValueError, match="Malformed YAML"):
        load_app_config(bad_cfg)

    bad_contract = tmp_path / "bad_contract.yaml"
    bad_contract.write_text("fields:\n  - [broken: :\n", encoding="utf-8")

    with pytest.raises(ValueError, match="Malformed YAML"):
        load_data_contract(bad_contract)


def test_cli_status_and_run_reject_corrupted_yaml_without_traceback(tmp_path: Path) -> None:
    bad_cfg = tmp_path / "corrupt.yaml"
    bad_cfg.write_text("sources:\n  - [unclosed: yaml: :\n", encoding="utf-8")
    runner = CliRunner()

    for subcmd in ("status", "run"):
        res = runner.invoke(cli_mod.app, ["--plain", subcmd, "--config", str(bad_cfg)])
        assert res.exit_code == 2
        assert "Invalid configuration" in res.output
        assert "Malformed YAML" in res.output
        assert "Traceback" not in res.output


def test_safe_echo_handles_cp1252_stream_with_emojis_cjk_peso_and_nl_false() -> None:
    raw_buf = io.BytesIO()
    cp1252_stream = io.TextIOWrapper(raw_buf, encoding="cp1252", errors="strict")
    payload = json.dumps(
        [{"title": "Emoji 🔥🚀 CJK 日本語 Peso ₱1,499"}],
        ensure_ascii=False,
    )

    with patch.object(sys, "stdout", cp1252_stream):
        safe_echo(payload, nl=False)
        cp1252_stream.flush()

    decoded = raw_buf.getvalue().decode("cp1252")
    assert not decoded.endswith("\n")
    parsed = json.loads(decoded)
    assert isinstance(parsed, list) and len(parsed) == 1
    assert "Emoji" in parsed[0]["title"]
    assert "1,499" in parsed[0]["title"]


def test_resolve_default_fixtures_dir_works_outside_repo_cwd(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.chdir(tmp_path)
    resolved = resolve_default_fixtures_dir(environ={})
    assert resolved.is_dir()
    assert (resolved / "json_api").is_dir()
