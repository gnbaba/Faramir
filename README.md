<div align="center">

<img src="https://raw.githubusercontent.com/gnbaba/Faramir/main/docs/assets/banner.svg" alt="FARAMIR" width="560">

<br>

**Run Free, Verify Strictly, Heal Safely.**

A local-first public signal ingestion engine and terminal UI built in Python 3.11+.  
Scrape deterministically at **$0 LLM cost**, catch breakage before it pollutes your database, and heal broken selectors safely on demand.

<p>
  <img src="https://img.shields.io/badge/python-3.11%2B-7aa2f7?style=flat-square&logo=python&logoColor=white" alt="Python 3.11+">
  <img src="https://img.shields.io/badge/TUI-Textual%20v8-9ece6a?style=flat-square" alt="Textual TUI">
  <img src="https://img.shields.io/badge/storage-SQLite%20%7C%20PostgreSQL-bb9af7?style=flat-square&logo=sqlite&logoColor=white" alt="SQLite and PostgreSQL">
  <img src="https://img.shields.io/badge/MCP-stdio%20ready-e0af68?style=flat-square" alt="MCP Ready">
  <img src="https://img.shields.io/badge/lint-ruff%20%2B%20mypy-2ac3de?style=flat-square" alt="Ruff and Mypy">
  <img src="https://img.shields.io/badge/version-v0.4.1-565f89?style=flat-square" alt="Version v0.4.1">
</p>

</div>

---

## Highlights

- **Zero-Config Local-First** — Defaults to local SQLite (WAL mode) with zero Docker or database setup; store your global workspace in `~/.faramir/` (`faramir init --global`) or per-project `./config.yaml`, and switch to PostgreSQL when deploying unattended.
- **Built-In Interactive Terminal UI** — Launch directly with bare `faramir` for a 4-panel workspace (Status, Sources, Mentions, Quarantine), live activity log, command palette (`Ctrl+P`), and in-app BYOK LLM modal (`k`).
- **Smart Discovery & 2-Level Spidering (`faramir add`)** — Auto-detects 5 bundled connectors (`discourse`, `hacker_news`, `json_api`, `rss_atom`, `static_html`) from a public URL, parses `robots.txt` `Sitemap:` entries and advisory `Content-Signal` directives, supports incremental `.xml`/`.xml.gz` sitemap crawling (use `preset: product`, `job`, or `custom` for dateless product, catalog, or docs pages), bounded Playwright `load_more` rendering, cookie-free XHR-to-`json_api` promotion, and optional `--crawl-details` / TUI `Follow detail links` 2-level extraction with preview before saving.
- **Zero-LLM Default Path** — Routine runs execute deterministically through a 6-stage pipeline with `robots.txt` compliance, rate limiting, conditional `ETag`/`Last-Modified`, and SimHash deduplication.
- **Self-Superseding Per-Domain Memory & Scheduled Auto-Heal** — Tracks verified strategies and retired selectors in human-editable `memory/<domain>.md` playbooks (`faramir memory list` / `show`), replays historical selector memory first ($0), supports opt-in unattended recovery (`faramir schedule --auto-heal`) with runaway-token guards, and verifies environment health offline (`faramir doctor`).
- **Field-Level Change Detection & Consolidated Alerts** — Tracks added, changed (with numeric `delta_pct`), and removed items after contract validation passes (`faramir changes`, `detect_removals`, MCP `list_changes`). Opt in to one consolidated `INFO` summary alert per run with `alert_on_changes: true` (suppressed on cold-start baselines and quarantines).
- **Compile Studio & Open Destinations** — Compile multi-source datasets into CSV, JSONL, Markdown, Obsidian Digest/Vault, formula-safe Excel (`.xlsx`), or stdlib RSS 2.0 (`.xml`). Fan out alerts across webhooks and optional Apprise targets (`faramir-cli[alerts]`) via `CompositeAlertSink`.
- **AI-Native via MCP** — Built-in read-only stdio MCP server (`faramir mcp`) so Claude, Cursor, or OpenCode can query scraped mentions and change events (`list_changes`) directly.

---

## Quickstart

1. **Install Faramir** (`uv` handles Python automatically):

   ```bash
   uv tool install faramir-cli
   ```

2. **Launch Faramir from any folder:**

   ```bash
   faramir
   ```

   On first run, Faramir offers to create a starter SQLite workspace in `~/.faramir/` and launches the interactive terminal UI.

<details>
<summary>Other install options (install uv, JS browser support, pipx, or local development)</summary>

**Install `uv` (one-line installer):**

- **Windows (PowerShell):**
  ```powershell
  powershell -ExecutionPolicy ByPass -c "irm https://astral.sh/uv/install.ps1 | iex"
  ```
- **macOS / Linux:**
  ```bash
  curl -LsSf https://astral.sh/uv/install.sh | sh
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

| Key | Action |
| --- | --- |
| `1` – `4` | Focus **Status**, **Sources**, **Mentions**, or **Quarantine** panel |
| `a` | Add a new site URL (auto-discover + preview rows) |
| `r` / `R` | Run selected source / Run all configured sources |
| `d` | Remove selected source from `config.yaml` (atomic, comment-preserving) |
| `/` | Filter mentions by keyword (`Esc` exits input cleanly) |
| `x` | Export currently filtered mentions to JSONL or CSV |
| `h` | Heal highlighted quarantined batch (selector memory first, optional BYOK LLM) |
| `H` | Cycle per-source `auto_heal` mode (`off`, `deterministic`, `full`) |
| `k` | Open **BYOK LLM Settings** modal (saves privately to gitignored `.env`) |
| `e` | Open `config.yaml` in `$VISUAL` / `$EDITOR` |
| `Ctrl+R` | Reload `config.yaml` from disk and refresh panels |
| `Ctrl+P` | Open Command Palette |
| `q` / `Ctrl+Q` | Quit cleanly |

---

## Architecture: 6-Stage Pipeline

Faramir enforces strict Clean / Layered Architecture (domain, ports, pipeline, connectors, and infrastructure are fully decoupled; `textual` and `rich` remain isolated to the interface layer):

1. **Collect** — Compliant HTTP fetching (`robots.txt` with `Sitemap:` and advisory `Content-Signal` parsing, shared SSRF guard, per-domain rate limiting, conditional `ETag`/`Last-Modified`, and bounded retries) through 5 bundled connectors (`discourse`, `hacker_news`, `json_api`, `rss_atom`, `static_html`), plus optional incremental `.xml`/`.xml.gz` sitemap crawling and bounded Playwright `load_more` fallback.
2. **Parse** — Declarative YAML selectors (`css:`, `xpath:`, `json:`) emit lenient `RawMention` records without crashing on partial drift.
3. **Contract Validate (Before Checkpoint)** — `DataContractValidator` checks field types, null rates, bounds, and 7-day healthy volume baselines *before* advancing source checkpoints. Failed batches are saved to `quarantined_batches` and trigger alerts.
4. **Normalize** — Canonicalizes URLs (stripping tracking parameters), normalizes text, computes SHA-256 `content_hash` and unsigned 64-bit `simhash`, and enforces strict `Mention` invariants.
5. **Deduplicate & Tag** — Drops exact `(source_id, external_id)` and `canonical_url` duplicates, clusters near-duplicates via SimHash Hamming distance, and applies deterministic keyword/regex `tag_rules`.
6. **Persist & Heal Safely** — Upserts idempotently into SQLite or PostgreSQL. On-demand `faramir heal` (or opt-in `faramir schedule --auto-heal`) replays historical selector versions first ($0) and optionally invokes an OpenAI-compatible BYOK LLM strictly gated by offline golden fixtures.

---

## Tier 0 Embedded State & Opt-In Auto-Heal

- **Tier 0 Embedded State Extraction**: Automatic `$0` extraction from `application/ld+json` (`@graph`, `ItemList`, `Product`, `JobPosting`, `Article`), `#__NEXT_DATA__`, and `window.__INITIAL_STATE__` / `__PRELOADED_STATE__` / `__APOLLO_STATE__`.
- **Tiered Opt-In Auto-Heal (`off` | `deterministic` | `full`)**:
  - `off` (default): manual healing via `faramir heal` or TUI `h`.
  - `deterministic`: `$0` zero-API-key structural auto-healing (historical replay, `json_api` re-discovery, Tier 0 embedded-state upgrade, anchor-guided repeating DOM matching, and detail-link clustering) with source-scoped verification and immediate same-run replay.
  - `full`: runs Tier 1 `$0` structural healing first, escalating to Tier 2 multi-pass BYOK repair only when an explicit model, base URL, and API key (optional for local Ollama) are configured, protected by a 24h persistent cooldown and pre-heal HTTP `200 OK` interstitial/soft-block abort.
- **Controls & Rollback**: configure with `faramir add <url> --auto-heal deterministic|full`, cycle per-source mode in the TUI with `H`, pass `auto_heal` to MCP `propose_source(..., auto_heal=...)`, and revert active selectors cleanly with `faramir heal --rollback --source <id>`.

---

## CLI Reference

| Command | Description |
| --- | --- |
| `faramir` | Launch the built-in interactive TUI in a TTY (prints `--help` in pipes/CI or with `--plain`). |
| `faramir --version` / `-V` | Print the installed Faramir version and exit. |
| `faramir ui [--config FILE]` | Explicitly launch the interactive Textual TUI. |
| `faramir init [--global] [--output FILE]` | Generate a zero-config SQLite starter `config.yaml` (in `~/.faramir/` with `--global`). |
| `faramir doctor [--config FILE] [--offline] [--probe-completion] [--json]` | Run read-only diagnostics for workspace config, source specs, DB/migrations, fixtures, Playwright, and BYOK LLM health. |
| `faramir add <URL> [--config FILE] [--crawl-details] [--auto-heal off\|deterministic\|full]` | Auto-discover connector, Tier 0 embedded state, and selectors for a public URL (with optional 2-level detail-page spidering and per-source auto-heal mode) and preview results before saving. |
| `faramir status [--config FILE]` | Display configured sources, backend status, mention counts, and pending quarantines. |
| `faramir inspect [--config FILE] [--source SOURCE_ID]` | Inspect recent mentions or quarantined batches directly from the terminal. |
| `faramir run [--config FILE] [--source SOURCE_ID]` | Execute configured sources once (zero-LLM default path). |
| `faramir heal [--config FILE] [--source SOURCE_ID] [--fixtures-dir DIR] [--use-llm/--no-llm] [--replay] [--rollback] [--allow-truncated]` | Attempt `$0` structural and selector memory recovery, optional bounded BYOK LLM repair gated by golden fixtures, or `--rollback` to the prior active selector version. |
| `faramir replay [--config FILE] [--source SOURCE_ID] [--status healed\|pending_review] [--allow-truncated]` | Replay quarantined payloads offline against the active selector version. |
| `faramir memory list\|show [DOMAIN] [--config FILE]` | Inspect offline per-domain scraping memory playbooks (`memory/<domain>.md`), strategy health, and retired selectors. |
| `faramir compile [--config FILE] [--recipe SLUG] [--format csv\|jsonl\|markdown\|obsidian\|obsidian_vault\|xlsx\|rss] [--columns COLS] [--output PATH]` | Compile multi-source datasets into CSV, JSONL, Markdown, Obsidian, formula-safe Excel (`.xlsx`), or RSS 2.0 (`.xml`). |
| `faramir changes [--config FILE] [--source SOURCE_ID] [--type added\|changed\|removed] [--since ISO8601] [--limit N]` | Inspect post-contract field-level additions, modifications (with `delta_pct`), and removals. |
| `faramir export --output PATH [--format jsonl\|csv] [--config FILE] [--source SOURCE_ID] [--since ISO8601] [--limit N]` | Export persisted mentions to JSONL or formula-safe CSV. |
| `faramir migrate [--config FILE] [--database-url URL] [--migrations-dir DIR]` | Apply pending SQL migrations idempotently (SQLite or PostgreSQL). |
| `faramir schedule [--config FILE] [--health-host HOST] [--health-port PORT] [--run-on-start] [--auto-heal]` | Run the unattended synchronous APScheduler loop alongside `/health` (with optional `--auto-heal`). |
| `faramir mcp [--config FILE]` | Start the read-only stdio MCP server for AI assistants. |
| `faramir verify [--fixtures-dir DIR]` | Run 100% offline golden-fixture verification across all registered connectors (zero DB/network). |

---

## MCP Integration (AI Assistants)

Connect Claude Desktop, Cursor, VS Code, or Claude Code to your local Faramir workspace over stdio. Core `faramir-cli` already includes `openpyxl` for Excel exports, and the `faramir-cli[mcp]` extra adds the stdio MCP server.

### Claude Desktop (1-Click `.mcpb`)

1. Download `faramir-mcp-0.4.1.mcpb` from the latest [GitHub Release](https://github.com/gnbaba/Faramir/releases).
2. Double-click `faramir-mcp-0.4.1.mcpb` to install it in Claude Desktop (requires `uv` on your `PATH`).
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

### Guarded Write Security Model

- **Read-only by default**: only 5 read-only tools (`search_mentions`, `get_mention`, `get_source_health`, `list_quarantined_batches`, `list_changes`) are registered unless `--allow-writes` or the `.mcpb` toggle is enabled.
- **Two-phase source creation**: adding a source requires `propose_source` (with optional `auto_heal` mode) followed by `save_source` with a single-use, expiring SHA-256 proposal token so the client can review preview rows before anything is written.
- **SSRF default-deny**: loopback and private network targets are blocked by default across discovery and scraping.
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
mypy src tests
pytest -v
faramir verify
```

### Adding a Connector (OCP)

Adding a new connector requires zero changes to `pipeline/`, `harness/`, `healing/`, or persistence repositories:

1. Add a new `ConnectorType` enum member in `src/faramir/domain/enums.py`.
2. Create `src/faramir/connectors/<name>/` containing `connector.py`, `parser.py`, `selectors.yaml` (using explicit `css:`, `xpath:`, or `json:` prefixes), `contract.yaml`, and `__init__.py`.
3. Register the connector in `src/faramir/connectors/registry.py`.
4. Add frozen golden fixtures under `tests/fixtures/<name>/` (`<sample>` + `expected.json`) and paired unit tests.
5. Run `faramir verify`, `ruff check .`, `mypy src tests`, and `pytest`.

---

## Public Compliance

Faramir is strictly a public-signal collector. It honors `robots.txt` directives, enforces per-domain rate limits, uses conditional HTTP headers (`ETag`/`Last-Modified`), and does not bypass authentication walls, paywalls, or anti-bot protections.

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
