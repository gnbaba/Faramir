from __future__ import annotations

import os
from collections.abc import MutableMapping, Sequence


def sanitize_environment(environ: MutableMapping[str, str] | None = None) -> None:
    """Drop empty or unexpanded template FARAMIR_HOME values so ~/.faramir fallback applies."""
    env: MutableMapping[str, str] = os.environ if environ is None else environ
    raw_home = env.get("FARAMIR_HOME")
    if raw_home is None:
        return
    stripped = raw_home.strip()
    if not stripped or stripped.startswith("${"):
        env.pop("FARAMIR_HOME", None)


def main(argv: Sequence[str] | None = None) -> None:
    """Launch Faramir's MCP stdio subcommand without eager mcp imports or TUI startup."""
    sanitize_environment()
    from faramir.interfaces.cli import app

    extra_args = list(argv) if argv is not None else []
    app(args=["mcp", *extra_args], standalone_mode=True)


if __name__ == "__main__":
    main()
