# Contributing to Faramir

Thank you for contributing to Faramir. Please follow the architecture boundaries and verification workflow below before opening a pull request.

## Architecture Boundaries

Faramir enforces a strict one-way Dependency Inversion flow:

- `src/faramir/domain/`: Pure frozen Pydantic v2 models (`extra="forbid"`), enums, and exceptions. Imports only Python stdlib and `pydantic`.
- `src/faramir/ports/`: Synchronous `@runtime_checkable` `typing.Protocol` interfaces. Imports only stdlib and `faramir.domain`.
- `src/faramir/pipeline/`, `harness/`, `healing/`: Pure business logic importing only `domain` and `ports` (no I/O or concrete adapters).
- `src/faramir/connectors/<type>/`: Self-contained connector packages with `selectors.yaml` (`css:`, `xpath:`, or `json:` prefixes) and `contract.yaml`.
- `src/faramir/infrastructure/`: Concrete adapters (`httpx`, `psycopg`, `parsel`, `protego`, exports, webhooks, opt-in LLM repairer).
- `src/faramir/interfaces/`: Composition root (`bootstrap.py`), `/health`, scheduler, and Typer CLI.

## Core Invariants

- **Synchronous core:** Do not introduce `async def` in `ports/`, `pipeline/`, `infrastructure/`, or `interfaces/`.
- **Zero-LLM default path:** Never invoke LLM repair during `faramir run` or `faramir schedule`.
- **Contract before checkpoint:** Always validate parsed `RawMention` batches before advancing source checkpoints.
- **Public compliance only:** Do not add CAPTCHA bypasses, WAF evasion, or rotating proxy hacks.

## Development & Verification Commands

Install development dependencies in a virtual environment:

```bash
pip install -e ".[dev]"
```

Run the full verification gate and confirm exit code `0` on every command:

```bash
ruff check .
mypy src tests
pytest -v
faramir verify
```

To run live PostgreSQL integration tests, export `TEST_DATABASE_URL` pointing to an isolated test database before running `pytest`.

## Adding a New Connector

1. Create `src/faramir/connectors/<connector_name>/` with `connector.py`, `parser.py`, `selectors.yaml`, `contract.yaml`, and a short `README.md`.
2. Register the connector in `src/faramir/connectors/registry.py`.
3. Add deterministic golden fixtures under `tests/fixtures/<connector_name>/` with an `expected.json` manifest.
4. Add paired unit tests in `tests/unit/` covering happy paths and failure modes.
