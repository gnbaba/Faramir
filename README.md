# Faramir

**Run Free, Verify Strictly, Heal Safely.**

Faramir is a headless, PostgreSQL-native Public Signal Ingestion Engine built in Python 3.11+. It collects public discussions and feeds through a synchronous, deterministic 6-stage pipeline with zero LLM calls on the default scraping path.

## Architecture: 6-Stage Pipeline

1. **Collect** — Compliant HTTP fetching (`robots.txt`, per-domain rate limiting, conditional `ETag`/`Last-Modified`, and bounded retries) through pluggable connectors (`discourse`, `hacker_news`, `rss_atom`, `static_html`).
2. **Parse** — Declarative YAML selectors (`css:`, `xpath:`, `json:`) emit lenient `RawMention` records without crashing on partial drift.
3. **Contract Validate (Before Checkpoint)** — `DataContractValidator` checks field types, null rates, bounds, and 7-day healthy volume baselines *before* advancing source checkpoints. Failed batches are saved to `quarantined_batches` and alert operators.
4. **Normalize** — Canonicalizes URLs (stripping tracking parameters), normalizes text, computes SHA-256 `content_hash` and unsigned 64-bit `simhash`, and enforces strict `Mention` invariants.
5. **Deduplicate & Tag** — Drops exact `(source_id, external_id)` and `canonical_url` duplicates, clusters near-duplicates via SimHash Hamming distance, and applies deterministic keyword/regex `tag_rules`.
6. **Persist & Heal Safely** — Upserts idempotently into PostgreSQL (mapping unsigned 64-bit SimHash safely to signed `BIGINT`). On-demand `faramir heal` replays historical selector versions first ($0) and optionally invokes an OpenAI-compatible LLM (max 3 tries) strictly gated by offline golden fixtures.

## Quickstart (Docker Compose)

```bash
cp config.example.yaml config.yaml
docker compose up --build
```

Verify container health:

```bash
curl http://127.0.0.1:8080/health
```

## Local Development Setup

```bash
python -m venv .venv
# Windows PowerShell:
.\.venv\Scripts\Activate.ps1
# Linux / macOS:
# source .venv/bin/activate

pip install -e ".[dev]"
faramir verify
```

Apply schema migrations and run once against PostgreSQL:

```bash
export DATABASE_URL="postgresql://faramir:faramir@localhost:5432/faramir"
cp config.example.yaml config.yaml
faramir migrate --config config.yaml
faramir run --config config.yaml
```

## CLI Reference

| Command | Description |
| --- | --- |
| `faramir migrate [--config FILE] [--database-url URL] [--migrations-dir DIR]` | Apply pending PostgreSQL SQL migrations idempotently. |
| `faramir run [--config FILE] [--source SOURCE_ID]` | Execute configured sources once (zero-LLM default path). |
| `faramir verify [--fixtures-dir DIR]` | Run 100% offline golden-fixture verification across all registered connectors (zero DB/network). |
| `faramir heal [--config FILE] [--source SOURCE_ID] [--fixtures-dir DIR] [--use-llm/--no-llm] [--replay] [--allow-truncated]` | Attempt $0 selector memory recovery, then optional bounded LLM repair gated by golden fixtures. |
| `faramir replay [--config FILE] [--source SOURCE_ID] [--status healed\|pending_review] [--allow-truncated]` | Replay quarantined payloads offline against the active selector version. |
| `faramir export --output PATH [--format jsonl\|csv] [--config FILE] [--source SOURCE_ID] [--since ISO8601] [--limit N]` | Export persisted mentions to JSONL or formula-safe CSV. |
| `faramir schedule [--config FILE] [--health-host HOST] [--health-port PORT] [--run-on-start]` | Run the unattended synchronous APScheduler loop alongside `/health`. |

## Environment Variables

| Variable | Required | Purpose |
| --- | --- | --- |
| `DATABASE_URL` | Yes (runtime) | PostgreSQL connection URL referenced by `${DATABASE_URL}` in `config.yaml`. |
| `ALERT_WEBHOOK_URL` | No | Optional webhook destination (`generic`, `slack`, or `discord` format). |
| `FARAMIR_CONFIG_PATH` | No | Fallback config path checked by `faramir migrate` when `--config` is omitted. |
| `FARAMIR_FIXTURES_DIR` | No | Override directory for golden fixtures (`tests/fixtures` locally, `/app/fixtures` in Docker). |
| `FARAMIR_LLM_BASE_URL` | Opt-in only | OpenAI-compatible API base URL used only by `faramir heal --use-llm`. |
| `FARAMIR_LLM_MODEL` | Opt-in only | Model identifier used only by `faramir heal --use-llm`. |
| `FARAMIR_LLM_API_KEY` | Opt-in only | Optional bearer token for the LLM endpoint. |
| `FARAMIR_LLM_MAX_TOKENS` | Opt-in only | Optional max completion tokens for `faramir heal --use-llm` (positive integer, default `8192`). |
| `FARAMIR_LLM_TIMEOUT_SECONDS` | Opt-in only | Optional HTTP timeout in seconds for `faramir heal --use-llm` (positive number, default `90.0`). |
| `FARAMIR_LLM_REASONING_EFFORT` | Opt-in only | Optional `reasoning_effort` value passed to thinking-capable endpoints (omitted when unset or blank). |

## Adding a Connector (OCP)

Faramir follows strict Open/Closed Principle boundaries: adding a new connector requires no changes to `pipeline/`, `harness/`, `healing/`, or PostgreSQL repositories.

1. Add a new `ConnectorType` enum member in `src/faramir/domain/enums.py`.
2. Create `src/faramir/connectors/<name>/` containing `connector.py`, `parser.py`, `selectors.yaml` (using explicit `css:`, `xpath:`, or `json:` prefixes), `contract.yaml`, and `__init__.py`.
3. Register the connector in `src/faramir/connectors/registry.py`.
4. Add frozen golden fixtures under `tests/fixtures/<name>/` (`<sample>` + `expected.json`) and paired unit tests.
5. Run `faramir verify`, `ruff check .`, `mypy src tests`, and `pytest`.

## Compliance & License

Faramir is strictly a public-signal compliance engine: it enforces `robots.txt`, respects crawl delays and rate limits, and records explicit `blocked_by_policy` / `needs_paid_api` states. It never implements WAF bypass, CAPTCHA solving, or proxy evasion.
