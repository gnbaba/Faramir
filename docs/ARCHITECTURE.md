# Faramir Architecture (`v0.6.0`)

Faramir is a local-first (SQLite WAL) and PostgreSQL-native Public Signal Ingestion Engine guided by three principles:

- **Run Free:** Zero LLM calls on the normal scraping path; deterministic discovery, parsing, validation, deduplication, tagging, change detection, and export compilation.
- **Verify Strictly:** Every parsed batch passes a typed `DataContract` and 7-day rolling volume baseline before touching persistent mentions, advancing checkpoints, or dispatching downstream deliveries.
- **Heal Safely:** Failed batches are quarantined with bounded raw snapshots; self-healing runs selector memory -> `$0` structural synthesis -> opt-in BYOK LLM repair (capped at 3 attempts, `FailureReport.attempt_number <= 3`, gated by golden fixtures and source verification, with 24h cooldown and pre-heal interstitial abort).

## Layer Boundaries & One-Way DIP

Dependencies flow strictly inward toward `domain/` and `ports/` (never from core to adapters):

```text
interfaces/ (CLI, TUI, Scheduler, MCP, bootstrap.py)
      │                              │
      ▼                              ▼
infrastructure/ , connectors/   pipeline/ , harness/ , healing/
      │                              │
      └──────────────▶ ports/ ◀──────┘
                         │
                         ▼
                      domain/
```

| Layer | Path | Allowed Imports | Responsibilities |
|---|---|---|---|
| Domain | `src/faramir/domain/` | Python stdlib + `pydantic` v2 | Frozen models (`extra="forbid"`), schemas, `ChangeEvent`/`AlertRule`, `CompileFormat` (8 formats), selector hygiene, interstitial classification |
| Ports | `src/faramir/ports/` | Python stdlib + `faramir.domain` | Exact **22** synchronous `@runtime_checkable` `Protocol`s (zero `async def`, zero `pydantic`) |
| Pipeline | `src/faramir/pipeline/` | stdlib + `domain` + `ports` | `MentionNormalizer`, `TwoStageDeduplicator`, `RuleBasedTagger`, `ChangeDetector`, `MentionCompiler` (including `changed_only` deltas), `PipelineOrchestrator` |
| Harness | `src/faramir/harness/` | stdlib + `domain` + `ports` | `DataContractValidator`, `GoldenFixtureRunner` |
| Healing | `src/faramir/healing/` | stdlib + `domain` + `ports` | `HealingEngine` (memory -> structural -> bounded opt-in BYOK LLM) and `QuarantineReplayer` |
| Connectors | `src/faramir/connectors/` | stdlib + `domain` + `ports` + `parsel`/`feedparser` | 5 self-contained connectors (`discourse`, `hacker_news`, `json_api`, `rss_atom`, `static_html`), `structural_healer` (`$0` DOM/JSON/embedded-state synthesizer + CTA title rejection), `discovery` (auto-detect, XHR promotion, anti-URL/title-collapse gates, `robots.txt` sitemap fallback) |
| Infrastructure | `src/faramir/infrastructure/` | Concrete adapters | SQLite WAL (`64 MiB` cap, `busy_timeout=15000`, per-thread connections) & PostgreSQL (`psycopg_pool`) repos, `httpx`/optional `curl_cffi`/Playwright fetchers (bounded incremental gzip/deflate, wall-clock deadlines), SSRF guard, `protego` robots, cross-process OS file locking (`file_lock.py`), webhooks & Apprise `CompositeAlertSink`, streaming 8-format `compile_writers` (including write-only XLSX up to `--limit 250000`), recipes, site memory store, opt-in OpenAI-compatible repairer + persistent `LlmBudgetAndCircuitGuard` |
| Interfaces | `src/faramir/interfaces/` | Wired in `bootstrap.py` | Typer CLI (21 top-level commands + `memory` & `llm` groups, including concurrent `run -s ... -j N`, `add --from-file -j N`, `update`, `uninstall`, `llm status\|set\|test\|clear`), Textual TUI (debounced off-thread `/` search), APScheduler + `/health`, stdio MCP server (exact **9** tools) |
| Schema | `migrations/` & `migrations/sqlite/` | Paired SQL migrations `001`–`005` | Core ingestion tables, extraction schemas, `change_events` & presence tracking, structural healing & quarantine context, composite scale indexes (`005`) |

## 6-Stage Ingestion Lifecycle (`PipelineOrchestrator`)

`PipelineOrchestrator.run_source` coordinates the end-to-end synchronous ingestion run using only injected ports:

```text
Connector.collect -> Parser.parse -> [RawMention]
  -> DataContractValidator.validate (PRE-cutoff)
       ├─ FAIL -> QuarantineRepository.save_batch -> RunRepository.finish_run(QUARANTINED) -> AlertSink.send
       └─ PASS -> Checkpoint >= filter -> MentionNormalizer -> Keyword filter
               -> TwoStageDeduplicator -> RuleBasedTagger
               -> ChangeDetector + AlertRule filtering
               -> MentionRepository.upsert_batch -> ChangeEventRepository.record_batch
               -> CheckpointRepository.save -> RunRepository.finish_run(SUCCEEDED)
               -> Post-run delivery (post_run_recipes + SSRF-guarded post_run_webhooks)
```

1. **Start Run:** Persist a `ScrapeRun` (`RunStatus.RUNNING`) via `RunRepository.create_run`. Stages 2–6 execute inside a single `try/except` boundary mapping `PolicyBlockedError` -> `BLOCKED_BY_POLICY`, `NeedsPaidApiError` -> `NEEDS_PAID_API`, and any `FetchError` or unexpected `Exception` -> `FAILED`, guaranteeing no run remains stuck in `RUNNING`.
2. **Collect & Parse:** Load `SourceCheckpoint` via `CheckpointRepository.get(source.source_id)` and iterate `Connector.collect(...)`. Track `docs`, `http_not_modified`, the first non-`not_modified` `RawDocument` (`first_doc`), the latest non-`None` `next_cursor`, and parsed `RawMention`s from `Connector.parser.parse(...)`.
3. **Contract Validation (Pre-Checkpoint):** Fetch `VolumeBaseline` over `contract.volume_rule.window_days` and run `DataContractValidator.validate(..., all_not_modified=all_304, extraction_schema=...)` on the full parsed batch before any cutoff filtering.
   - Evaluates 304 waiver, zero-item policy, rolling volume ratio (`baseline.run_count >= min_baseline_runs`), unrounded per-field null rates (`required=True` enforces `0.0`), and typed checks summarized once per violation type per field.
   - On failure, persists a `QuarantinedBatch` (serialized JSON `sample_mentions` and UTF-8 truncated `raw_payload`/`dom_snippet`), finishes the run as `QUARANTINED`, emits a best-effort `CRITICAL` alert, and exits without upserting mentions or advancing the checkpoint. When inline `auto_heal` (`deterministic` or `full`) is opted in on the source, `bootstrap.py` runs bounded recovery and same-run replay immediately.
4. **Inclusive Checkpoint Cutoff:** Filter `RawMention`s keeping items with `published_at is None or published_at >= checkpoint.last_published_at` so same-second posts are never dropped; idempotent upserts handle boundary overlap.
5. **Normalize, Filter, Deduplicate, Tag & Diff:**
   - `MentionNormalizer` canonicalizes HTTP/HTTPS URLs (lowercased scheme/host, default ports stripped, fragments dropped, tracking query parameters stripped case-insensitively, remaining params sorted, trailing non-root slashes removed), collapses whitespace, computes deterministic SHA-256 `content_hash` and 64-bit `blake2b` `simhash`, and records per-reason drop counts (`dropped_reasons`) in `run_meta`.
   - `matches_source_keywords` applies optional per-source `require_keyword_match` filtering using boundary-aware matching.
   - `TwoStageDeduplicator` executes Stage 1A (in-batch `(source_id, external_id)` last-write-wins), Stage 1B (cross-ID `canonical_url` dedupe), and Stage 2 (64-bit SimHash Hamming clustering `<= hamming_threshold`), recording `near_duplicates_clustered` in `run_meta`.
   - `RuleBasedTagger` merges pre-existing tags, matched `SourceConfig.keywords`, and pre-compiled `TagRule` keywords/regexes into a sorted deduplicated tuple.
   - `ChangeDetector` diffs surviving mentions against persisted snapshots (recording `added`, `changed` with numeric `delta_pct`, and optional `removed` events) and evaluates declarative per-source `alert_rules` (`filter_alertable_changes`) before emitting a consolidated `INFO` change alert.
6. **Persist, Advance Checkpoint & Deliver:** Upsert surviving mentions, save `SourceCheckpoint` monotonically, finish the run as `SUCCEEDED` with Trust Signals metrics (`null_rates`, `run_meta`), and execute fault-isolated `post_run_recipes` (jailed to `exports/`) and SSRF-guarded `post_run_webhooks` on healthy non-304 runs. Unattended scheduler cycles optionally emit one aggregated `cycle_digest` alert.

## Discovery & `$0 LLM` Extraction Safeguards

- **Tier 0 -> Tier 1 -> Tier 2 -> Sitemap Fallback (`SourceDiscoveryService`)**:
  1. Pre-discovery interstitial / soft-block detection (`classify_interstitial`).
  2. Built-in zero-config detection for Hacker News Algolia, direct RSS/Atom, Discourse (`/posts.json`), direct `json_api` (including Shopify `products.json`), `<link rel="alternate">` feeds, and cookie-free XHR-to-`json_api` promotion.
  3. Static HTML Tier 0 embedded state (`ld+json`, `#__NEXT_DATA__`, `window.__INITIAL_STATE__`, `<script type="application/json">`), deterministic repeating-DOM synthesis (`structural_healer.py`), optional 2-level `--crawl-details`, and opt-in BYOK LLM drafting.
  4. Bounded `robots.txt` sitemap escape hatch (`_try_sitemap_fallback`) when all prior listing stages fail.
- **Anti-Collapse Quality Gates**:
  - `structural_healer.py` rejects generic CTA link phrases (e.g. `"Product details"`, `"Shop now"`, `"View deal"`, `"Add to cart"`) and single-value collapsed text candidates during title scoring, falling back to real headings, title spans, `a::attr(title)`, `a::attr(aria-label)`, or `img::attr(alt)`.
  - `discovery.py` enforces both **anti-URL-collapse** (`>= 3` items collapsing to `< max(2, 50%)` unique URLs) and **anti-title-collapse** (`>= 4` items where `>= 75%` share one identical normalized title) inside `_evaluate()`, failing closed instead of emitting garbage passes.

## Production Invariants Enforced in Code

- **Synchronous Core & AST Layer Bans:** Zero `async def` across all **22** `ports/` protocols and core pipeline/harness/healing modules. Automated AST and subprocess import tests assert `domain/`, `ports/`, `pipeline/`, `harness/`, `healing/`, and `connectors/` never import `faramir.infrastructure` or `playwright`, `domain/` and `ports/` import zero infrastructure packages, and `ports/` never imports `pydantic`.
- **Exact Interface Surface:** Exact **22** sync protocols in `ports/`, exact **9** MCP tools (5 read-only + 4 opt-in guarded write), paired SQLite/PostgreSQL migrations on **`005`**, and **8** streaming `CompileFormat` writers (`csv`, `json`, `jsonl`, `markdown`, `obsidian`, `obsidian_vault`, write-only `xlsx`, `rss`) supporting up to `--limit 250000`.
- **Concurrency, Hostile-Network & File-Lock Hardening (`v0.6.0`):** Multi-source `run` (`-s a,b -j 4 --browser-concurrency 1`) and `add --from-file -j 3` honor `AppConfig.max_concurrency` (`1–8`, default `3`) and `AppConfig.max_browser_concurrency` (`1–2`, default `1`) with per-domain locking, Playwright semaphores, SQLite WAL `64 MiB` journal caps + `busy_timeout=15000` + per-thread connections, and cross-process OS file locks (`msvcrt`/`fcntl`) for `config.yaml`, `.env`, and `memory/*.md`. HTTP fetchers enforce bounded incremental gzip/deflate decompression, total wall-clock deadlines, and non-retryable malformed gzip handling.
- **BYOK LLM Safety & Lifecycle Controls (`v0.6.0`):** `faramir llm status|set|test|clear` and `LlmBudgetAndCircuitGuard` enforce `402`/`429 insufficient_quota` classification, `Retry-After` backoff, a SHA-256-fingerprinted persistent circuit breaker, UTC daily call/token caps (`FARAMIR_LLM_DAILY_MAX_CALLS` / `FARAMIR_LLM_DAILY_MAX_TOKENS`), masked previews + overwrite/clear confirmations, provider-switch sync & key-prefix mismatch checks, inherited OS env shadowing warnings, OpenRouter credit probing, and expanded secret scrubbing. `faramir update` (with safe Windows `.exe` handoff) and `faramir uninstall` (with opt-in allowlisted `--purge-workspace`) manage the CLI lifecycle cleanly.
- **Honest Public-Signal Scope:** Built for public, unauthenticated websites, catalogs, job boards, directories, feeds, and JS SPAs (deterministic `$0` LLM core + optional BYOK self-healing), respecting `robots.txt` by design and never bypassing login walls, paywalls, or hard CAPTCHA/bot-challenge gates.
- **`source_id` Isolation:** Every run, checkpoint, selector version (`uq_selector_one_active_per_source`), volume baseline, mention (`uq_mentions_source_external_id`), change event, and quarantined batch is keyed by `source_id` (`SlugStr`), never solely by `connector_type`.
- **Two-Stage Mention Models:** `RawMention` accepts optional/unvalidated extracted fields so parsers coerce errors to `None` for drift measurement; only `MentionNormalizer` constructs strict `Mention` objects (`HttpUrlStr`, 64-hex `ContentHashStr`, unsigned 64-bit `SimHashInt`, bounded finite `rating` in `[0.0, 100.0]`).
- **Trust Signals & TUI Ergonomics:** `collect_source_trust_snapshots` powers `faramir status`, TUI Inspector (populated-first `Fill Rate`), and MCP `get_source_health` from one shared read path; TUI disables `#mentions-tag-select` honestly as `#All (0 tags)` when zero tags exist and exposes all 22 interactive commands in `FaramirCommandProvider` (`Ctrl+P`).
- **PostgreSQL & Storage Boundaries:** `to_pg_bigint` / `from_pg_bigint` map unsigned 64-bit `simhash` values (`0 .. 2^64-1`) losslessly to/from signed `BIGINT` (`-2^63 .. 2^63-1`). Stage 1A deduplicates `(source_id, external_id)` in-batch before `ON CONFLICT` upserts. `truncate_utf8` enforces `MAX_RAW_PAYLOAD_BYTES` (262,144) and `MAX_DOM_SNIPPET_BYTES` (16,384).
