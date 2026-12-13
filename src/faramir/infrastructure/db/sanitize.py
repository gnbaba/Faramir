from __future__ import annotations

from collections.abc import Mapping
from typing import Any


def strip_nul_required(value: str) -> str:
    """Remove PostgreSQL-disallowed NUL bytes from a required string."""
    return value.replace("\x00", "")


def strip_nul_str(value: str | None) -> str | None:
    """Remove PostgreSQL-disallowed NUL bytes from an optional string."""
    return value.replace("\x00", "") if value is not None else None


def strip_nul_json(value: Any) -> Any:
    """Recursively strip NUL bytes from JSON-serializable structures for JSONB."""
    if isinstance(value, str):
        return value.replace("\x00", "")
    if isinstance(value, Mapping):
        result: dict[Any, Any] = {}
        for key, item in value.items():
            if not isinstance(key, str) or "\x00" not in key:
                result[key] = strip_nul_json(item)
        for key, item in value.items():
            if isinstance(key, str) and "\x00" in key:
                clean_key = key.replace("\x00", "")
                if clean_key not in result:
                    result[clean_key] = strip_nul_json(item)
        return result
    if isinstance(value, (list, tuple)):
        return [strip_nul_json(item) for item in value]
    return value
