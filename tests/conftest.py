from __future__ import annotations

from pathlib import Path

import pytest


@pytest.fixture(autouse=True)
def _isolate_faramir_home(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """Isolate FARAMIR_HOME and disable ambient .env loading per test."""
    isolated_home = tmp_path / ".faramir"
    monkeypatch.setenv("FARAMIR_HOME", str(isolated_home))
    monkeypatch.setenv("FARAMIR_NO_DOTENV", "1")
    monkeypatch.delenv("FARAMIR_CONFIG", raising=False)
    monkeypatch.delenv("FARAMIR_CONFIG_PATH", raising=False)
    return isolated_home
