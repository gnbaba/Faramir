# Faramir Architecture

Faramir is a headless, PostgreSQL-native Public Signal Ingestion Engine guided by three principles:

- **Run Free:** Zero LLM calls on the normal scraping path; deterministic parsing, validation, deduplication, and tagging.
- **Verify Strictly:** Every parsed batch passes a typed `DataContract` and rolling volume baseline before touching persistent mentions or advancing checkpoints.
- **Heal Safely:** Failed batches are quarantined with bounded raw snapshots; future self-healing is capped at 3 attempts (`FailureReport.attempt_number <= 3`) and gated by golden fixtures.

## Layer Boundaries & One-Way DIP

Dependencies flow strictly inward toward `domain/` and `ports/` (never from core to adapters):

```text
interfaces/ (planned)  ──▶  pipeline/ , harness/ , healing/ (planned)
      │                             │
      ▼                             ▼
infrastructure/ , connectors/ ──▶ ports/ ──▶ domain/
```

| Layer | Path | Allowed Imports | Status |
|---|---|---|---|
| Domain | `src/faramir/domain/` | Python stdlib + `pydantic` v2 | Implemented (M1) |
| Ports | `src/faramir/ports/` | Python stdlib + `faramir.domain` (18 sync `@runtime_checkable` `Protocol`s) | Implemented (M1) |
| Pipeline | `src/faramir/pipeline/` | Python stdlib + `faramir.domain` + `faramir.ports` | Implemented (M2) |
| Harness | `src/faramir/harness/` | Python stdlib + `faramir.domain` + `faramir.ports` | Implemented (M2) |
| Schema | `migrations/001_initial_schema.sql` | PostgreSQL 16+ DDL (6 tables + indexes) | Implemented (M1) |
| Infrastructure | `src/faramir/infrastructure/` | Concrete adapters (`httpx`, `psycopg`, `parsel`, `protego`, webhooks, opt-in LLM) | Planned (M3–M4) |
| Connectors | `src/faramir/connectors/<type>/` | Self-contained per-source packages (OCP) | Planned (M3) |
| Healing & Interfaces | `src/faramir/healing/`, `src/faramir/interfaces/` | Fixture-gated repairer, Typer CLI, APScheduler, `bootstrap.py` | Planned (M4) |

## 6-Stage Ingestion Lifecycle (`PipelineOrchestrator`)

`PipelineOrchestrator.run_source` coordinates the end-to-end synchronous ingestion run using only injected ports:

```text
Connector.collect -> Parser.parse -> [RawMention]
  -> DataContractValidator.validate (PRE-cutoff)
       ├─ FAIL -> QuarantineRepository.save_batch -> RunRepository.finish_run(QUARANTINED) -> AlertSink.send
       └─ PASS -> Checkpoint >= filter -> MentionNormalizer -> Keyword filter
               -> TwoStageDeduplicator -> RuleBasedTagger
               -> MentionRepository.upsert_batch -> CheckpointRepository.save -> RunRepository.finish_run(SUCCEEDED)
```

1. **Start Run:** Persist a `ScrapeRun` (`RunStatus.RUNNING`) via `RunRepository.create_run`. Stages 2–6 execute inside a single `try/except` boundary mapping `PolicyBlockedError` -> `BLOCKED_BY_POLICY`, `NeedsPaidApiError` -> `NEEDS_PAID_API`, and any `FetchError` or unexpected `Exception` -> `FAILED`, guaranteeing no run remains stuck in `RUNNING`.
2. **Collect & Parse:** Load `SourceCheckpoint` via `CheckpointRepository.get(source.source_id)` and iterate `Connector.collect(...)`. Track `docs`, `http_not_modified`, the first non-`not_modified` `RawDocument` (`first_doc`), the latest non-`None` `next_cursor`, and parsed `RawMention`s from `Connector.parser.parse(...)`.
3. **Contract Validation (Pre-Checkpoint):** Fetch `VolumeBaseline` over `contract.volume_rule.window_days` and run `DataContractValidator.validate(..., all_not_modified=all_304)` on the full parsed batch before any cutoff filtering.
   - Evaluates 304 waiver, zero-item policy, rolling volume ratio (`baseline.run_count >= min_baseline_runs`), unrounded per-field null rates (`required=True` enforces `0.0`), and typed checks (`STR`, `URL`, `DATETIME_UTC`, finite `FLOAT`, `INT`) summarized once per violation type per field with 200-character observed truncation.
   - On failure, persists a `QuarantinedBatch` (serialized JSON `sample_mentions` and UTF-8 truncated `raw_payload`/`dom_snippet`), finishes the run as `QUARANTINED`, emits a best-effort `CRITICAL` alert, and exits without upserting mentions or advancing the checkpoint.
4. **Inclusive Checkpoint Cutoff:** Filter `RawMention`s keeping items with `published_at is None or published_at >= checkpoint.last_published_at` so same-second posts are never dropped; idempotent upserts handle boundary overlap.
5. **Normalize, Filter, Deduplicate & Tag:**
   - `MentionNormalizer` canonicalizes HTTP/HTTPS URLs (lowercased scheme/host, default ports stripped, fragments dropped, tracking query parameters stripped case-insensitively, remaining params sorted, trailing non-root slashes removed), collapses whitespace, computes deterministic SHA-256 `content_hash` and 64-bit `blake2b` `simhash`, and drops invalid rows (`missing_external_id`, `missing_canonical_url`, `invalid_canonical_url`, `missing_body`, `invalid_rating`) into `NormalizeResult` instead of raising.
   - `matches_source_keywords` applies optional per-source `require_keyword_match` filtering using boundary-aware `(?<!\w)...(?!\w)` matching.
   - `TwoStageDeduplicator` executes Stage 1A (in-batch `(source_id, external_id)` last-write-wins), Stage 1B (cross-ID `canonical_url` dedupe against DB and batch while letting same-ID edits pass through), and Stage 2 (64-bit SimHash Hamming clustering `<= hamming_threshold`, skipping `simhash == 0` and same-ID refreshes).
   - `RuleBasedTagger` merges stripped pre-existing tags, matched `SourceConfig.keywords`, and pre-compiled `TagRule` keywords/regexes into a sorted deduplicated tuple.
6. **Persist & Advance Checkpoint:** Call `MentionRepository.upsert_batch` only when surviving mentions exist. Save `SourceCheckpoint` monotonically (max `published_at` across all parsed `RawMention`s and prior checkpoint; preserve prior `cursor` when `latest_cursor is None`) and finish the run as `SUCCEEDED`.

## Production Invariants Enforced in Code

- **Synchronous Core & Import Isolation:** Zero `async def` across all 18 protocols and pipeline/harness modules; AST and subprocess tests assert `domain/`, `ports/`, `pipeline/`, and `harness/` load zero infrastructure packages (`httpx`, `psycopg`, `parsel`, `yaml`, `protego`, `feedparser`, `typer`, `apscheduler`), and `ports/`, `pipeline/`, and `harness/` never import `pydantic`.
- **`source_id` Isolation:** Every run, checkpoint, selector version (`uq_selector_one_active_per_source`), volume baseline, mention (`uq_mentions_source_external_id`), and quarantined batch is keyed by `source_id` (`SlugStr`), never solely by `connector_type`.
- **Two-Stage Mention Models:** `RawMention` accepts optional/unvalidated extracted fields so parsers coerce errors to `None` for drift measurement; only `MentionNormalizer` constructs strict `Mention` objects (`HttpUrlStr`, 64-hex `ContentHashStr`, unsigned 64-bit `SimHashInt`, bounded finite `rating` in `[0.0, 100.0]`).
- **No Vacuous 304 Waiver:** `all_not_modified` is `True` only when `docs > 0 and not_mod == docs`. A connector yielding 0 documents triggers `zero_items` and quarantines cleanly with `first_doc is None` (`raw_payload=None`, `source_url=None`, `dom_snippet=None`).
- **Persist-Before-Alert & Non-Empty Alert Safety:** Quarantine batches and terminal `ScrapeRun` states are always persisted before `_emit_alert` runs inside `try/except`. Empty exception messages fall back to `type(exc).__name__` -> `status.value` -> alert `title` so `HealthAlert.message` validation never masks or aborts run finalization.
- **PostgreSQL Boundaries:** `to_pg_bigint` / `from_pg_bigint` map unsigned 64-bit `simhash` values (`0 .. 2^64-1`) losslessly to/from signed `BIGINT` (`-2^63 .. 2^63-1`), rejecting `bool`. Stage 1A deduplicates `(source_id, external_id)` in-batch before `ON CONFLICT` upserts. `truncate_utf8` enforces `MAX_RAW_PAYLOAD_BYTES` (262,144) and `MAX_DOM_SNIPPET_BYTES` (16,384), matching `quarantined_batches` `CHECK` constraints.

## Roadmap Status

| Milestone | Scope | Status |
|---|---|---|
| **M1 — Domain, Ports & Schema** | `domain/` models/enums/contracts/selectors/healing, 18 sync `ports/` protocols, `migrations/001_initial_schema.sql` | Complete |
| **M2 — Pure Core & Orchestrator** | `pipeline/` (`normalizer`, `deduplicator`, `tagger`, `orchestrator`), `harness/validator.py`, 47 unit tests | Complete |
| **M3 — Infrastructure & Connectors** | `infrastructure/` (`psycopg_pool` repos, `httpx`/`protego` fetcher, rate limiter, cache, webhooks), `connectors/` (Discourse, HN, RSS/Atom, Static HTML), `harness/fixture_runner.py` | Planned |
| **M4 — Healing, CLI & Runtime** | `healing/` (bounded 3-try memory/opt-in LLM repairer), `interfaces/` (`bootstrap.py`, Typer CLI, APScheduler), `Dockerfile` & `docker-compose.yml` | Planned |
