# AGENTS.md — Faramir

Faramir is a headless, PostgreSQL-native Public Signal Ingestion Engine ("Run Free, Verify Strictly, Heal Safely").

## Commands
- Install dev env: `pip install -e ".[dev]"`
- Lint: `ruff check .`
- Type check: `mypy src`
- Test: `pytest`
- Run all three verification commands and confirm exit code `0` before finishing any milestone or PR.

## Architecture & Strict SOLID / DIP Boundaries
Follow a strict one-way dependency flow:
- `src/faramir/domain/`: Pure Pydantic v2 models (`ConfigDict(frozen=True, extra="forbid")`), enums, exceptions. Imports ONLY Python stdlib and `pydantic`. Keep imports acyclic (`enums`/`exceptions` -> `models`/`selectors`/`contracts` -> `healing`).
- `src/faramir/ports/`: `@runtime_checkable` synchronous `typing.Protocol` interfaces. Imports ONLY stdlib and `faramir.domain`.
- `src/faramir/pipeline/`, `harness/`, `healing/`: Import ONLY `domain` and `ports` (zero I/O or concrete adapters).
- `src/faramir/connectors/<type>/`: Self-contained per-source packages (OCP). Adding a connector must not modify core pipeline or DB code.
- `src/faramir/infrastructure/`: Concrete adapters (`httpx`, `psycopg`, `parsel`, `protego`, webhooks, opt-in LLM repairer). Wired ONLY in `interfaces/bootstrap.py`.

## Non-Negotiable Invariants
- **Synchronous core:** Zero `async def` in `ports/` or core pipeline. Use sync `httpx.Client` and `psycopg_pool.ConnectionPool`.
- **Two-stage mention models:** `Parser.parse()` outputs `RawMention` (all extracted fields optional, `canonical_url: str | None`, transforms coerce bad values to `None` instead of raising). Only `Normalizer` produces strict `Mention` (returning `NormalizeResult` with dropped counts).
- **Contract before checkpoint:** `ContractValidator` runs on parsed `RawMention` batches *before* checkpoint cutoff filtering so quiet periods never trigger false zero-item drift alerts.
- **Source isolation:** Key runs, checkpoints, selectors, baselines, and quarantines by `source_id` (config instance), never just `connector_type`.
- **Explicit selectors:** All `selectors.yaml` expressions MUST use `css:`, `xpath:`, or `json:` prefixes; Tier 2 HTML uses `parsel`.
- **Zero-LLM default path:** Never add LLM calls to normal scraping runs. Self-healing is bounded (max 3 tries) and gated by golden fixtures.
- **Public compliance only:** Never implement WAF bypass, CAPTCHA solving, or proxy evasion. Enforce `robots.txt`, rate limits, and explicit policy error states.
- **PostgreSQL boundaries:** Convert unsigned 64-bit `simhash` to/from signed `BIGINT` via `to_pg_bigint`/`from_pg_bigint`; deduplicate `(source_id, external_id)` in-batch before `ON CONFLICT` upserts.

## Code Style & Testing
- Python 3.11+, `from __future__ import annotations`, full return type hints, `str | None`, `collections.abc` generics, `Field(default_factory=dict)` for mapping defaults.
- PEP 8 naming: `snake_case` modules/functions/SQL, `PascalCase` classes/enums/protocols/exceptions (`*Error` suffix).
- Keep files cohesive (<200 lines where practical) with zero placeholders or `# TODO` stubs.
- Every new module or connector requires paired `pytest` unit or golden-fixture tests covering failure modes.
