<div align="center">

<img src="https://raw.githubusercontent.com/gnbaba/Faramir/main/docs/assets/banner.svg" alt="FARAMIR" width="560">

<br>

**Run Free, Verify Strictly, Heal Safely.**

A local-first public signal ingestion engine and terminal UI built in Python 3.11+.  
Extract structured web data deterministically at **$0 LLM cost**, verify contracts before touching your database, track field-level deltas, and heal broken selectors safely on demand.

<p>
  <img src="https://img.shields.io/badge/python-3.11%2B-7aa2f7?style=flat-square&logo=python&logoColor=white" alt="Python 3.11+">
  <img src="https://img.shields.io/badge/TUI-Textual%20v8-9ece6a?style=flat-square" alt="Textual TUI">
  <img src="https://img.shields.io/badge/storage-SQLite%20%7C%20PostgreSQL-bb9af7?style=flat-square&logo=sqlite&logoColor=white" alt="SQLite and PostgreSQL">
  <img src="https://img.shields.io/badge/MCP-stdio%20ready-e0af68?style=flat-square" alt="MCP Ready">
  <img src="https://img.shields.io/badge/lint-ruff%20%2B%20mypy-2ac3de?style=flat-square" alt="Ruff and Mypy">
  <img src="https://img.shields.io/badge/version-v0.6.0-565f89?style=flat-square" alt="Version v0.6.0">
</p>

</div>

---

## Highlights

- **Zero-Ceremony Extraction (`faramir grab`)** — Extract any public URL immediately to stdout (`table` / `json`) or export directly to `csv`, `json`, `jsonl`, `markdown`, `obsidian`, `xlsx`, or `rss` (`--out` auto-infers the format) with zero config file required. Pass `--save` to graduate a working probe straight into `config.yaml` and SQLite.
- **Zero-Config Local-First & Bounded Concurrency** — Defaults to local SQLite (WAL mode with `64 MiB` journal cap, `busy_timeout=15000`, and per-thread connections) with zero Docker setup (`~/.faramir/` via `faramir init --global` or per-project `./config.yaml`), switches cleanly to PostgreSQL 16+ for unattended deployments, and runs concurrent multi-domain scrapes (`faramir run -s a,b -j 4 --browser-concurrency 1`) and batch onboarding (`faramir add --from-file urls.txt -j 3`) with per-domain locking, Playwright semaphores, and cross-process OS file locking for `config.yaml`, `.env`, and `memory/*.md`.
- **Verified `$0 LLM` Extraction & Hostile-Network Hardening** — Auto-detects 5 bundled connectors (`discourse`, `hacker_news`, `json_api`, `rss_atom`, `static_html`) for public websites, catalogs, job boards, directories, feeds, and JS SPAs; prioritizes Tier 0 embedded state (`application/ld+json`, `#__NEXT_DATA__`, `window.__INITIAL_STATE__`, `<script type="application/json">`); enforces bounded incremental gzip/deflate decompression, total wall-clock deadlines, and non-retryable malformed gzip handling; supports optional `http_profile: browser` TLS transport (`faramir-cli[stealth]`), 2-level `--crawl-details`, and automatic `robots.txt` sitemap fallback.
- **Built-In Interactive Terminal UI & Scale Polish** — Launch directly with bare `faramir` for a 4-panel workspace (Status, Sources, Mentions, Quarantine), populated-first **Trust Signals** Inspector, debounced off-thread `/` search, `ChangesModal` (`v`), one-key selector rollback (`u`), `CompileStudioModal` (`C`), a self-documenting **Command Center** (`Ctrl+P` / `?`), and in-app BYOK LLM configuration (`k`). Backed by Migration `005` composite indexes and batched `status` trust snapshots.
- **BYOK LLM Safety & Lifecycle Management** — Manage optional BYOK credentials and health via `faramir llm status|set|test|clear` with `402`/`429 insufficient_quota` handling, `Retry-After` backoff, SHA-256-fingerprinted persistent circuit breaker, UTC daily call/token caps, masked previews + overwrite/clear confirmations, provider-switch sync & prefix mismatch checks, inherited OS env shadowing warnings, OpenRouter credit probes, and expanded secret scrubbing. Upgrade or uninstall cleanly via `faramir update` (with safe Windows `.exe` handoff) and `faramir uninstall` (with opt-in `--purge-workspace`).
- **Delta Intelligence & Post-Run Automation** — Track field-level additions, modifications (with numeric `delta_pct`), and removals post-contract (`faramir changes`, MCP `list_changes`). Filter alert noise declaratively with per-source `alert_rules`, compile delta-only datasets (`faramir compile --changed-only`), trigger `post_run_recipes` and SSRF-guarded `post_run_webhooks` after healthy runs, and opt in to one `cycle_digest` summary per scheduler cycle.
- **Streaming Compile Studio (8 Formats) & Multi-Channel Alerts** — Stream multi-source or delta datasets up to `--limit 250000` into `csv`, `json`, `jsonl`, `markdown`, `obsidian`, `obsidian_vault`, write-only formula-safe Excel (`.xlsx`), or stdlib RSS 2.0 (`.xml`). Fan out alerts across webhooks (`generic`, `slack`, `discord`) and optional Apprise targets (`faramir-cli[alerts]`).
- **AI-Native via MCP (9 Tools)** — Built-in stdio MCP server (`faramir mcp`) exposing 5 read-only tools by default and 4 opt-in guarded write tools (`--allow-writes` or 1-click Claude Desktop `.mcpb` bundle).

---

## Quickstart

1. **Install Faramir** (`uv` handles Python automatically):

   ```bash
   uv tool install faramir-cli
   ```

2. **Grab structured data immediately (zero config, `$0` LLM):**

   ```bash
   faramir grab "https://news.ycombinator.com" --out stories.csv
   ```

3. **Or launch the interactive workspace from any folder:**

   ```bash
   faramir
   ```

   On first run, Faramir offers to create a starter SQLite workspace in `~/.faramir/` and launches the interactive terminal UI.

<details>
<summary>Other install options (install uv, stealth HTTP, Apprise alerts, JS browser support, pipx, or local dev)</summary>

**Install `uv` (one-line installer):**

- **Windows (PowerShell):**
  ```powershell
  powershell -ExecutionPolicy ByPass -c "irm https://astral.sh/uv/install.ps1 | iex"
  ```
- **macOS / Linux:**
  ```bash
  curl -LsSf https://astral.sh/uv/install.sh | sh
  ```

**Optional browser TLS profile (`http_profile: browser`):**

```bash
uv tool install --with curl-cffi faramir-cli
# or: pip install "faramir-cli[stealth]"
```

**Optional multi-channel alerts (Apprise):**

```bash
uv tool install --with apprise faramir-cli
# or: pip install "faramir-cli[alerts]"
```

**Optional JS browser support (Playwright):**

```bash
uv tool install --with playwright faramir-cli
uv tool run --from playwright playwright install chromium
```

**Install via `pipx`:**

```bash
pipx install faramir-cli
```

**Local clone / contributing:**

```bash
git clone https://github.com/gnbaba/Faramir.git && cd Faramir && uv tool install --editable ".[dev]"
```

</details>

Faramir resolves configuration in order: `--config` -> `FARAMIR_CONFIG` / `FARAMIR_CONFIG_PATH` -> `./config.yaml` -> `~/.faramir/config.yaml` (overridable via `FARAMIR_HOME`). For scripted setups, run `faramir init --global` followed by `faramir doctor --offline`.

### Interactive TUI Keybindings

Press **`Ctrl+P`** (or **`?`** / **`Ctrl+K`** / **`F1`**) anywhere in the TUI to open the self-documenting **Command Center**, which lists every action with a plain-English explanation and shortcut.

| Key | Action |
| --- | --- |
| `1` – `4` | Focus **Status**, **Sources**, **Mentions**, or **Quarantine** panel |
| `a` | Add a new site URL (auto-discover + preview 3 rows before saving) |
| `r` / `R` | Run selected source / Run all configured sources |
| `d` | Remove selected source from `config.yaml` (keeps historical DB rows) |
| `H` | Cycle per-source `auto_heal` mode (`off` -> `deterministic` -> `full`) |
| `v` | Open **Changes History** modal (`added`, `changed`, `removed` + `delta_pct`) |
| `u` | Roll back the selected source to its previous verified selector version |
| `Enter` | Filter **Mentions** to the highlighted source (from Sources panel) |
| `C` | Open **Compile Studio** (8 formats, saved recipes, and `Changed only` delta mode) |
| `/` / `c` | Search mentions inline (`Esc` leaves input) / Clear active mention filters |
| `x` | Quick-export currently filtered mentions to JSONL or CSV |
| `h` | Heal highlighted quarantined batch (memory -> structural -> optional BYOK LLM) |
| `Ctrl+X` | Cancel an active scrape or self-healing job cleanly |
| `k` | Open **BYOK LLM Settings** modal (saves privately to gitignored `.env`) |
| `e` / `Ctrl+R` | Open `config.yaml` in `$VISUAL` / `$EDITOR` / Reload config & refresh panels |
| `Ctrl+P` / `?` | Open self-documenting **Command Center** |
| `q` | Quit cleanly |

---

## Architecture: 6-Stage Pipeline

Faramir enforces strict Clean / Layered Architecture (`domain/`, `ports/`, `pipeline/`, `harness/`, `healing/`, and `connectors/` are decoupled from concrete adapters; `textual` and `rich` remain isolated to `interfaces/`):

1. **Collect** — Compliant HTTP fetching (`robots.txt` with `Sitemap:` and advisory `Content-Signal` parsing, shared SSRF guard, per-domain rate limiting, conditional `ETag`/`Last-Modified`, optional `http_profile: browser`, and bounded retries) through 5 bundled connectors (`discourse`, `hacker_news`, `json_api`, `rss_atom`, `static_html`), plus incremental `.xml`/`.xml.gz` sitemap crawling and bounded Playwright `load_more` fallback.
2. **Parse** — Declarative YAML selectors (`css:`, `xpath:`, `json:`) and Tier 0 embedded-state extractors emit lenient `RawMention` records without crashing on partial drift.
3. **Contract Validate (Before Checkpoint)** — `DataContractValidator` checks field types, null rates, bounds, and 7-day healthy volume baselines *before* advancing checkpoints. Discovery also enforces anti-URL-collapse and anti-title-collapse gates so CTA-only cards never pass silently. Failed batches are quarantined and trigger alerts.
4. **Normalize** — Canonicalizes URLs (stripping tracking parameters), normalizes text, computes SHA-256 `content_hash` and unsigned 64-bit `simhash`, and records per-reason drop counts in `run_meta`.
5. **Deduplicate, Tag & Diff** — Drops exact `(source_id, external_id)` and `canonical_url` duplicates, clusters near-duplicates via SimHash Hamming distance, applies deterministic `tag_rules`, and records post-contract field-level `ChangeEvent`s evaluated against per-source `alert_rules`.
6. **Persist, Deliver & Heal Safely** — Upserts idempotently into SQLite or PostgreSQL, dispatches opt-in `post_run_recipes` and SSRF-guarded `post_run_webhooks` on healthy non-304 runs, and heals quarantined batches via bounded selector memory -> `$0` structural synthesis -> opt-in BYOK LLM repair gated by golden fixtures.

---

## Tier 0 Embedded State, Structural Extraction & Opt-In Auto-Heal

- **Verified `$0 LLM` Production Extraction**:
  - **Tier 0 Embedded State**: Extracts structured records deterministically from `application/ld+json` (`@graph`, `ItemList`, `Product`, `ProductGroup`, `JobPosting`, `Article`), `#__NEXT_DATA__`, `window.__INITIAL_STATE__` / `__PRELOADED_STATE__` / `__APOLLO_STATE__`, and generic `<script type="application/json">` catalog blocks.
  - **Tier 1 Structured Feeds & JSON APIs**: Native RSS/Atom, Discourse, Hacker News Algolia, direct `json_api` (including Shopify `products.json`), and cookie-free XHR-to-`json_api` promotion.
  - **Tier 2 Structural HTML & Sitemap Fallback**: Deterministic repeating-DOM synthesis with generic CTA title rejection (`"Product details"`, `"Shop now"`, `"View deal"`, etc.), anti-URL/title-collapse gates, 2-level `--crawl-details`, and automatic `robots.txt` sitemap fallback when listing extraction fails.
- **Tiered Opt-In Auto-Heal (`off` | `deterministic` | `full`)**:
  - `off` (default): manual healing via `faramir heal` or TUI `h`.
  - `deterministic`: `$0` zero-API-key structural auto-healing (historical replay, `json_api` re-discovery, Tier 0 embedded-state upgrade, anchor-guided repeating DOM matching, and detail-link repair) with source-scoped verification and same-run replay.
  - `full`: runs Tier 1 `$0` structural healing first, escalating to Tier 2 multi-pass BYOK repair only when an explicit model and base URL are configured, protected by a 24h persistent cooldown and pre-heal HTTP `200 OK` interstitial/soft-block abort.
- **Controls & Rollback**: configure via `faramir add <url> --auto-heal deterministic|full`, `faramir auto-heal <source_id> <mode>`, TUI `H`, or MCP `propose_source(..., auto_heal=...)`; roll back active selectors cleanly with `faramir heal --rollback --source <id>` or TUI `u`.

---

## CLI Reference (21 Top-Level Commands + `memory` & `llm`)

| Command | Description |
| --- | --- |
| `faramir` | Launch the interactive TUI in a TTY (prints `--help` in pipes/CI or with `--plain`). |
| `faramir --version` / `-V` | Print the installed Faramir version and exit. |
| `faramir ui [--config FILE]` | Explicitly launch the interactive Textual TUI. |
| `faramir init [--global] [--output FILE]` | Generate a zero-config SQLite starter `config.yaml` (in `~/.faramir/` with `--global`). |
| `faramir grab <URL> [--preset PRESET] [--out PATH] [--format FMT] [--http-profile browser\|polite] [--save]` | Zero-ceremony `$0` LLM extraction to stdout or CSV/JSON/JSONL/Markdown/Obsidian/XLSX/RSS, with optional `--save` graduation to `config.yaml`. |
| `faramir add [<URL> \| --from-file PATH] [-j N] [--config FILE] [--preset PRESET] [--crawl-details] [--auto-heal off\|deterministic\|full]` | Auto-discover connector and selectors for one URL or a concurrent atomic batch file (`--from-file -j 3`), with `robots.txt` sitemap fallback and preview before saving. |
| `faramir remove <SOURCE_ID> [--config FILE] [--yes]` | Remove a source from `config.yaml` atomically while preserving historical DB mentions. |
| `faramir auto-heal <SOURCE_ID> <off\|deterministic\|full> [--config FILE]` | Update a source's inline `auto_heal` mode in `config.yaml` atomically. |
| `faramir status [--config FILE] [--source SOURCE_ID]` | Display batched per-source Trust Signals: baseline ratio, populated-first fill rates, selector origin, 24h changes, drop reasons, near-dup clusters, and pending quarantines. |
| `faramir doctor [--config FILE] [--offline] [--probe-completion] [--json]` | Run read-only diagnostics for config, source specs, DB/migrations, fixtures, Playwright, Apprise, and BYOK LLM health. |
| `faramir inspect [--config FILE] [--source SOURCE_ID]` | Inspect recent mentions or quarantined batches directly from the terminal. |
| `faramir changes [--config FILE] [--source SOURCE_ID] [--type added\|changed\|removed] [--since ISO8601] [--limit N]` | Inspect post-contract field-level additions, modifications (with `delta_pct`), and removals. |
| `faramir run [--config FILE] [-s a,b] [-j N] [--browser-concurrency N]` | Execute configured sources once (zero-LLM default path) with bounded multi-domain concurrency (`max_concurrency` / `max_browser_concurrency`) and dispatch any configured `post_run_recipes` / `post_run_webhooks`. |
| `faramir heal [--config FILE] [--source SOURCE_ID] [--fixtures-dir DIR] [--use-llm/--no-llm] [--replay] [--rollback] [--allow-truncated]` | Attempt `$0` structural and selector memory recovery, optional fixture-gated BYOK LLM repair, or `--rollback` to the prior verified selector version. |
| `faramir replay [--config FILE] [--source SOURCE_ID] [--status healed\|pending_review] [--allow-truncated]` | Replay quarantined payloads offline against the active selector version. |
| `faramir llm status\|set\|test\|clear [--config FILE]` | Manage BYOK LLM credentials (masked previews, overwrite/clear confirmations, provider-switch sync & prefix checks, OS env shadowing warnings), test endpoints/OpenRouter credits, and inspect daily UTC call/token caps and circuit breaker state. |
| `faramir memory list\|show [DOMAIN] [--config FILE]` | Inspect offline per-domain scraping memory playbooks (`memory/<domain>.md`), strategy health, and retired selectors. |
| `faramir compile [--config FILE] [--recipe SLUG] [--format csv\|json\|jsonl\|markdown\|obsidian\|obsidian_vault\|xlsx\|rss] [--changed-only] [--change-type added\|changed\|removed] [--limit N] [--columns COLS] [--output PATH]` | Stream-compile multi-source or delta-only datasets (up to `--limit 250000`) into 8 formats (`csv`, `json`, `jsonl`, `markdown`, `obsidian`, `obsidian_vault`, write-only formula-safe `.xlsx`, or RSS 2.0 `.xml`). |
| `faramir export --output PATH [--format jsonl\|csv] [--config FILE] [--source SOURCE_ID] [--since ISO8601] [--limit N]` | Stream persisted mentions (up to `--limit 250000`) to JSONL or formula-safe CSV. |
| `faramir migrate [--config FILE] [--database-url URL] [--migrations-dir DIR]` | Apply pending SQL migrations idempotently (`001`–`005`, SQLite or PostgreSQL). |
| `faramir schedule [--config FILE] [--health-host HOST] [--health-port PORT] [--run-on-start] [--auto-heal]` | Run the unattended synchronous APScheduler loop alongside `/health` (with optional `--auto-heal` and `cycle_digest`). |
| `faramir mcp [--config FILE] [--allow-writes] [--auto-init] [--print-config]` | Start the stdio MCP server (5 read-only tools by default; 9 tools with `--allow-writes`). |
| `faramir verify [--fixtures-dir DIR]` | Run 100% offline golden-fixture verification across all 5 registered connectors (zero DB/network). |
| `faramir update [--check] [--ref REF] [--source URL] [--dry-run] [--yes]` | Check PyPI/GitHub Releases or upgrade the installed CLI safely (with non-destructive Windows `.exe` lock handoff). |
| `faramir uninstall [--dry-run] [--purge-workspace] [--config FILE] [--yes]` | Safely uninstall Faramir with optional explicit allowlisted workspace purge (`--purge-workspace`). |

---

## MCP Integration (AI Assistants)

Connect Claude Desktop, Cursor, VS Code, or Claude Code to your local Faramir workspace over stdio. Core `faramir-cli` already includes `openpyxl` for Excel exports, and the `faramir-cli[mcp]` extra adds the stdio MCP server.

### Claude Desktop (1-Click `.mcpb`)

1. Download `faramir-mcp-0.6.0.mcpb` from the latest [GitHub Release](https://github.com/gnbaba/Faramir/releases).
2. Double-click `faramir-mcp-0.6.0.mcpb` to install it in Claude Desktop (requires `uv` on your `PATH`).
3. Configure the extension settings during installation:
   - **Workspace Directory**: folder where Faramir stores `config.yaml`, `faramir.db`, `selectors/`, and `exports/` (defaults to `~/.faramir`).
   - **Enable Guarded Write Tools**: enabled by default so Claude can propose and save sources, run scrapes, and export datasets with approval prompts. Turn this off for strict read-only mode.

### Cursor / VS Code / Claude Code (CLI / `uvx`)

Default read-only mode (exposes 5 read-only query and health tools):

```json
{
  "mcpServers": {
    "faramir": {
      "command": "uvx",
      "args": ["--from", "faramir-cli[mcp]", "faramir", "mcp"]
    }
  }
}
```

Guarded write mode (auto-initializes `~/.faramir` on first start and enables the 4 guarded write tools):

```json
{
  "mcpServers": {
    "faramir": {
      "command": "uvx",
      "args": [
        "--from",
        "faramir-cli[mcp]",
        "faramir",
        "mcp",
        "--allow-writes",
        "--auto-init"
      ]
    }
  }
}
```

If you already installed Faramir locally, print a ready-to-paste client config snippet pointing directly at your local binary and workspace:

```bash
faramir mcp --print-config --allow-writes
```

### Guarded Write Security Model (Exact 9 Tools)

- **Read-only by default (5 tools)**: `search_mentions`, `get_mention`, `get_source_health` (including Trust Signals), `list_quarantined_batches`, and `list_changes` are registered unless `--allow-writes` or the `.mcpb` toggle is enabled.
- **Opt-in guarded write tools (4 tools)**: `propose_source` (with optional `auto_heal`), `save_source` (single-use expiring SHA-256 proposal token), `run_source`, and `compile_export` (supporting all 8 formats + `changed_only=True`).
- **SSRF default-deny**: loopback and private network targets are blocked by default across discovery, scraping, and post-run webhooks.
- **Jailed exports**: `compile_export` writes exclusively inside the workspace `exports/` directory and rejects path traversal.
- **Narrow tool surface**: zero delete, shell execution, or `.env` editing tools are exposed over MCP.
- **Zero browser or LLM spend in `.mcpb`**: the bundle excludes Playwright and never invokes an LLM during normal discovery, scraping, or export runs.

---

## Production Setup (PostgreSQL & Docker Compose)

For unattended scheduling backed by PostgreSQL:

```bash
cp config.example.yaml config.yaml
docker compose up --build
```

Verify container health:

```bash
curl http://127.0.0.1:8080/health
```

Or run directly against a local PostgreSQL instance:

```bash
export DATABASE_URL="postgresql://faramir:faramir@localhost:5432/faramir"
faramir migrate --config config.yaml
faramir run --config config.yaml
```

---

## Environment Variables

Faramir automatically loads a local `.env` file beside `config.yaml` (never commit `.env`). LLM credentials can be configured interactively inside the TUI via **`k`** without hand-editing files.

| Variable | Required | Purpose |
| --- | --- | --- |
| `DATABASE_URL` | PostgreSQL only | Connection URL referenced by `${DATABASE_URL}` in `config.yaml` (not required for default SQLite mode). |
| `ALERT_WEBHOOK_URL` | No | Optional webhook destination (`generic`, `slack`, or `discord` format). |
| `alert_apprise_urls` *(config.yaml)* | No | Optional list of Apprise URLs (supports `${ENV_VAR}` expansion) when `faramir-cli[alerts]` is installed; fans out alongside `alert_webhook_url` via `CompositeAlertSink`. |
| `FARAMIR_HOME` | No | Override the global workspace directory (defaults to `~/.faramir`). |
| `FARAMIR_CONFIG` / `FARAMIR_CONFIG_PATH` | No | Fallback config path checked when `--config` is omitted. |
| `FARAMIR_ALLOW_PRIVATE_HOSTS` | No | Set to `1` for local development to allow loopback/private targets past the shared SSRF guard (disabled by default). |
| `FARAMIR_NO_DOTENV` | No | Set to `1` to disable automatic loading of sibling `.env` files (useful in CI and tests). |
| `FARAMIR_FIXTURES_DIR` | No | Override directory for golden fixtures (`tests/fixtures` locally, `/app/fixtures` in Docker). |
| `FARAMIR_LLM_BASE_URL` | Opt-in BYOK | OpenAI-compatible API base URL (OpenAI, OpenRouter, NVIDIA NIM, Groq, Gemini, Ollama) used by `heal --use-llm` and static HTML drafting. |
| `FARAMIR_LLM_MODEL` | Opt-in BYOK | Model identifier for the configured OpenAI-compatible provider. |
| `FARAMIR_LLM_API_KEY` | Opt-in BYOK | Optional bearer token for the LLM endpoint (omit for local Ollama). |
| `FARAMIR_LLM_MAX_TOKENS` | Opt-in BYOK | Max completion tokens for LLM repair/drafting (positive integer, default `8192`). |
| `FARAMIR_LLM_DAILY_MAX_CALLS` | Opt-in BYOK | UTC daily cap on BYOK LLM calls before tripping the local budget guard (default `25`, `0` disables). |
| `FARAMIR_LLM_DAILY_MAX_TOKENS` | Opt-in BYOK | UTC daily cap on total BYOK LLM tokens (default `250000`, `0` disables). |
| `FARAMIR_LLM_TIMEOUT_SECONDS` | Opt-in BYOK | HTTP timeout in seconds for LLM calls (positive number, default `90.0`). |
| `FARAMIR_LLM_REASONING_EFFORT` | Opt-in BYOK | Optional `reasoning_effort` value passed to thinking-capable endpoints (omitted when unset or blank). |

---

## Local Development & Verification

```bash
python -m venv .venv
# Windows PowerShell: .\.venv\Scripts\Activate.ps1
# Git Bash:           source .venv/Scripts/activate
# Linux / macOS:      source .venv/bin/activate

pip install -e ".[dev]"
ruff check .
mypy src tests scripts mcpb
pytest -v
faramir verify
```

### Adding a Connector (OCP)

Adding a new connector requires zero changes to `pipeline/`, `harness/`, `healing/`, or persistence repositories:

1. Add a new `ConnectorType` enum member in `src/faramir/domain/enums.py`.
2. Create `src/faramir/connectors/<name>/` containing `connector.py`, `parser.py`, `selectors.yaml` (using explicit `css:`, `xpath:`, or `json:` prefixes), `contract.yaml`, and `__init__.py`.
3. Register the connector in `src/faramir/connectors/registry.py`.
4. Add frozen golden fixtures under `tests/fixtures/<name>/` (`<sample>` + `expected.json`) and paired unit tests.
5. Run `faramir verify`, `ruff check .`, `mypy src tests scripts mcpb`, and `pytest`.

---

## Public Compliance

Faramir is built for public, unauthenticated websites, catalogs, job boards, directories, feeds, and JS SPAs using a deterministic `$0` LLM core with optional BYOK self-healing. It honors `robots.txt` directives by design, enforces per-domain rate limits, uses conditional HTTP headers (`ETag`/`Last-Modified`), and explicitly does not bypass login walls, paywalls, or hard CAPTCHA/bot-challenge gates.

## Developer

<p>
  <a href="https://github.com/gnbaba">
    <img src="https://raw.githubusercontent.com/gnbaba/Faramir/main/docs/assets/avatar.png" width="76" align="left" alt="Gian Baba (@gnbaba)" />
  </a>
  Faramir is built by <a href="https://github.com/gnbaba">@gnbaba</a>: local-first scraping, AI, and developer tools, built in the open so anyone can follow along.
</p>

<br clear="left" />

## License

[MIT](https://github.com/gnbaba/Faramir/blob/main/LICENSE) © Gian Baba
