from __future__ import annotations

from pathlib import Path

import pytest


@pytest.fixture(autouse=True)
def _isolate_faramir_home(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """Isolate FARAMIR_HOME per test so tests never touch a developer's real ~/.faramir."""
    isolated_home = tmp_path / ".faramir"
    monkeypatch.setenv("FARAMIR_HOME", str(isolated_home))
    monkeypatch.delenv("FARAMIR_CONFIG", raising=False)
    monkeypatch.delenv("FARAMIR_CONFIG_PATH", raising=False)
    return isolated_home
