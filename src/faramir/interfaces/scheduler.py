from __future__ import annotations

import concurrent.futures
import logging
import signal
import threading
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from types import FrameType
from typing import Any

from apscheduler.executors.pool import ThreadPoolExecutor as APSThreadPoolExecutor
from apscheduler.schedulers.background import BackgroundScheduler

from faramir.domain.cancellation import CancellationToken
from faramir.domain.contracts import HealthAlert
from faramir.domain.enums import AlertSeverity, AutoHealMode, QuarantineStatus, RunStatus
from faramir.domain.models import ScrapeRun, SourceConfig
from faramir.healing.loop import HealOutcome
from faramir.healing.replay import ReplayOutcome
from faramir.infrastructure.config import parse_selector_yaml
from faramir.interfaces.bootstrap import (
    AppContainer,
    _emit_deferred_quarantine_or_recovery_alert,
    _resolve_memory_dir_for_container,
    build_container,
    build_healing_verification_inputs,
    can_spawn_isolated_container,
    dispatch_post_run_deliveries,
    domain_lock_key,
    format_selector_version,
    promote_replayed_scrape_run,
    resolve_default_fixtures_dir,
    resolve_source_contract,
    run_single_source,
    seed_source_selectors,
)
from faramir.interfaces.health import HealthServer, check_db_health

logger = logging.getLogger(__name__)

_HEALED_STATUSES = frozenset({"healed_from_memory", "healed_by_structural", "healed_by_llm"})
_NON_POISONING_STATUSES = frozenset({"skipped_interstitial", "cancelled"})


@dataclass(frozen=True, slots=True)
class _CycleSourceOutcome:
    source_id: str
    status: str
    items_upserted: int = 0
    not_modified: bool = False
    changes_added: int = 0
    changes_changed: int = 0
    changes_removed: int = 0
    errored: bool = False


def _auto_heal_source_and_promote(
    container: AppContainer,
    source: SourceConfig,
    *,
    run: ScrapeRun | None = None,
) -> tuple[HealOutcome | None, ScrapeRun | None]:
    """Attempt bounded self-healing, replay, and ScrapeRun promotion for a source."""
    if container.healing_engine is None:
        return None, run
    pending = container.quarantine_repo.list_pending(source_id=source.source_id)
    if not pending:
        return None, run
    matching = [item for item in pending if run is not None and item.run_id == run.run_id]
    batch = max(matching or pending, key=lambda item: item.created_at)
    active_record = container.selector_repo.get_active(source.source_id)
    if active_record is None:
        return None, run

    connector = container.registry.create(source.connector_type, container.fetcher)
    contract = resolve_source_contract(
        source,
        container.registry,
        base_dir=container.config_dir,
    )
    fixture_cases, source_verification = build_healing_verification_inputs(
        container,
        source,
        resolve_default_fixtures_dir(),
        contract=contract,
    )
    outcome = container.healing_engine.heal_batch(
        batch=batch,
        parser=connector.parser,
        source=source,
        current_spec=parse_selector_yaml(active_record.spec_yaml),
        current_spec_yaml=active_record.spec_yaml,
        contract=contract,
        fixture_cases=fixture_cases,
        source_verification=source_verification,
    )
    replay_outcome: ReplayOutcome | None = None
    if (
        (outcome.status in _HEALED_STATUSES or outcome.activated_record is not None)
        and outcome.activated_record is not None
        and container.replayer is not None
    ):
        try:
            repaired_spec = parse_selector_yaml(outcome.activated_record.spec_yaml)
            repaired_version = format_selector_version(outcome.activated_record)
            replay_outcome = container.replayer.replay_batch(
                batch=batch.model_copy(update={"status": QuarantineStatus.HEALED}),
                parser=connector.parser,
                source=source,
                selector_config=repaired_spec,
                contract=contract,
                selector_version=repaired_version,
            )
            if replay_outcome.status == "listing_stage_requires_live_crawl":
                logger.info(
                    "Scheduled auto-heal verified listing links source=%s status=%s (%s)",
                    source.source_id,
                    replay_outcome.status,
                    replay_outcome.message or "live scrape required",
                )
            else:
                logger.info(
                    "Scheduled auto-heal replay source=%s replayed=%s upserted=%d",
                    source.source_id,
                    replay_outcome.replayed,
                    replay_outcome.items_upserted,
                )
        except Exception as exc:
            logger.warning(
                "Scheduled auto-heal replay failed source=%s (%s: %s)",
                source.source_id,
                type(exc).__name__,
                exc,
            )

    target_run = run
    if target_run is None:
        latest = container.run_repo.get_latest_runs_by_source(source.source_id).get(
            source.source_id
        )
        if (
            latest is not None
            and latest.run_id == batch.run_id
            and latest.status == RunStatus.QUARANTINED
        ):
            target_run = latest

    if target_run is not None:
        target_run = promote_replayed_scrape_run(
            container.run_repo,
            target_run,
            outcome=outcome,
            replay_outcome=replay_outcome,
            auto_heal_mode="scheduler",
        )
    return outcome, target_run


def _default_auto_heal_source(container: AppContainer, source: SourceConfig) -> HealOutcome | None:
    """Attempt bounded self-healing and batch replay for the latest pending batch."""
    outcome, _ = _auto_heal_source_and_promote(container, source, run=None)
    return outcome


class SourceScheduler:
    """Synchronous APScheduler runner with per-source overlap protection and /health."""

    def __init__(
        self,
        container: AppContainer,
        *,
        health_host: str | None = None,
        health_port: int | None = None,
        run_on_start: bool = False,
        source_runner: Callable[[AppContainer, SourceConfig], ScrapeRun] | None = None,
        auto_heal: bool = False,
        heal_runner: Callable[[AppContainer, SourceConfig], HealOutcome | None] | None = None,
        max_concurrency: int | None = None,
        max_browser_concurrency: int | None = None,
    ) -> None:
        self._container = container
        self._health_host = (
            health_host if health_host is not None else container.config.health_host
        )
        self._health_port = (
            health_port if health_port is not None else container.config.health_port
        )
        self._run_on_start = run_on_start
        self._source_runner: Callable[[AppContainer, SourceConfig], ScrapeRun] = (
            source_runner if source_runner is not None else run_single_source
        )
        self._auto_heal = auto_heal
        self._heal_runner: Callable[[AppContainer, SourceConfig], HealOutcome | None] = (
            heal_runner if heal_runner is not None else _default_auto_heal_source
        )
        if max_concurrency is not None:
            if not (1 <= max_concurrency <= 8):
                raise ValueError("max_concurrency must be between 1 and 8")
            self._max_concurrency = max_concurrency
        elif source_runner is None:
            self._max_concurrency = container.config.max_concurrency
        else:
            # Preserve deterministic sequential semantics for custom injected test runners
            # unless max_concurrency is explicitly requested.
            self._max_concurrency = 1

        effective_browser_concurrency = (
            container.config.max_browser_concurrency
            if max_browser_concurrency is None
            else max_browser_concurrency
        )
        if not (1 <= effective_browser_concurrency <= 2):
            raise ValueError("max_browser_concurrency must be between 1 and 2")
        self._max_browser_concurrency = effective_browser_concurrency
        self._browser_semaphore = threading.Semaphore(effective_browser_concurrency)
        self._domain_locks_guard = threading.Lock()
        self._domain_locks: dict[str, threading.Lock] = {}
        self._attempted_heal_fingerprints: dict[str, str] = {}
        self._heal_guard_lock = threading.Lock()
        self._cycle_lock = threading.Lock()
        self._pending_cycle_outcomes: dict[str, _CycleSourceOutcome] = {}
        self._stop_event = threading.Event()
        self._ready_event = threading.Event()
        self._cancel_token: CancellationToken = (
            container.cancel_token if container.cancel_token is not None else CancellationToken()
        )
        self._start_thread: threading.Thread | None = None
        self._health_server: HealthServer | None = None
        self._scheduler: BackgroundScheduler | None = None

    def _get_domain_lock(self, source: SourceConfig) -> threading.Lock:
        host = domain_lock_key(source.base_url)
        with self._domain_locks_guard:
            lock = self._domain_locks.get(host)
            if lock is None:
                lock = threading.Lock()
                self._domain_locks[host] = lock
            return lock

    def _open_worker_container(self) -> AppContainer:
        return build_container(
            self._container.config,
            include_healing=self._container.healing_engine is not None,
            enable_llm=self._container.llm_enabled,
            cancel_token=self._cancel_token,
            memory_dir=_resolve_memory_dir_for_container(self._container),
            config_dir=self._container.config_dir,
            browser_semaphore=self._browser_semaphore,
            rate_limiter=self._container.rate_limiter,
        )

    @property
    def health_address(self) -> tuple[str, int] | None:
        """Return active /health (host, port) while running, else None."""
        if self._health_server is None:
            return None
        return self._health_server.server_address

    @property
    def scheduler(self) -> BackgroundScheduler | None:
        """Expose underlying APScheduler instance while running for inspection."""
        return self._scheduler

    def wait_until_ready(self, timeout: float | None = None) -> bool:
        """Wait until APScheduler has started or timeout expires."""
        return self._ready_event.wait(timeout=timeout)

    def stop(self) -> None:
        """Cancel in-flight jobs and signal the scheduler loop to drain and exit cleanly."""
        self._cancel_token.cancel()
        if (
            self._container.cancel_token is not None
            and self._container.cancel_token is not self._cancel_token
        ):
            self._container.cancel_token.cancel()
        self._stop_event.set()

    def _scheduled_sources(self) -> tuple[SourceConfig, ...]:
        return tuple(
            src
            for src in self._container.config.sources
            if bool(getattr(src, "enabled", True))
        )

    def _maybe_auto_heal(
        self,
        source: SourceConfig,
        *,
        run: ScrapeRun | None = None,
        container: AppContainer | None = None,
    ) -> ScrapeRun | None:
        active_container = self._container if container is None else container
        if run is not None and run.run_meta.get("auto_heal_mode"):
            logger.info(
                "Skipping scheduled auto-heal for %s: inline auto_heal (%s) already ran",
                source.source_id,
                run.run_meta.get("auto_heal_status") or run.run_meta.get("auto_heal_mode"),
            )
            return run
        spec_hash: str | None = None
        updated_run = run
        try:
            active_record = active_container.selector_repo.get_active(source.source_id)
            spec_hash = active_record.spec_hash if active_record is not None else None
            if spec_hash is not None:
                with self._heal_guard_lock:
                    if self._attempted_heal_fingerprints.get(source.source_id) == spec_hash:
                        logger.info(
                            "Skipping auto-heal for %s: already attempted for current "
                            "selector spec_hash",
                            source.source_id,
                        )
                        if run is not None:
                            return run.model_copy(
                                update={
                                    "run_meta": {
                                        **run.run_meta,
                                        "auto_heal_status": "skipped_cooldown",
                                    }
                                }
                            )
                        return None

            if self._heal_runner is _default_auto_heal_source:
                outcome, updated_run = _auto_heal_source_and_promote(
                    active_container,
                    source,
                    run=run,
                )
            else:
                outcome = self._heal_runner(active_container, source)
            healed = outcome is not None and outcome.status in _HEALED_STATUSES
            transient_skip = (
                outcome is not None and outcome.status in _NON_POISONING_STATUSES
            )
            with self._heal_guard_lock:
                if healed:
                    self._attempted_heal_fingerprints.pop(source.source_id, None)
                elif spec_hash is not None and not transient_skip:
                    self._attempted_heal_fingerprints[source.source_id] = spec_hash

            if healed and outcome is not None:
                version = (
                    outcome.activated_record.version
                    if outcome.activated_record is not None
                    else "-"
                )
                logger.info(
                    "Scheduled auto-heal succeeded source=%s status=%s version=%s",
                    source.source_id,
                    outcome.status,
                    version,
                )
            elif outcome is not None and outcome.status == "skipped_interstitial":
                logger.warning(
                    "Scheduled auto-heal skipped interstitial soft-block for source=%s; "
                    "active selector untouched",
                    source.source_id,
                )
            else:
                status = outcome.status if outcome is not None else "skipped"
                logger.warning(
                    "Scheduled auto-heal did not activate selector source=%s status=%s",
                    source.source_id,
                    status,
                )
            return updated_run
        except Exception as exc:
            if spec_hash is not None:
                with self._heal_guard_lock:
                    self._attempted_heal_fingerprints[source.source_id] = spec_hash
            logger.warning(
                "Scheduled auto-heal raised error for source=%s (%s: %s)",
                source.source_id,
                type(exc).__name__,
                exc,
            )
            if run is not None:
                return run.model_copy(
                    update={"run_meta": {**run.run_meta, "auto_heal_status": "error"}}
                )
            return None

    def _build_cycle_outcome(
        self,
        source: SourceConfig,
        run: ScrapeRun | None,
        *,
        errored: bool = False,
    ) -> _CycleSourceOutcome:
        if errored or run is None:
            return _CycleSourceOutcome(
                source_id=source.source_id,
                status="failed",
                errored=True,
            )
        is_304 = run.http_not_modified > 0 and run.items_upserted == 0
        raw_added = run.run_meta.get("changes_added", 0)
        raw_changed = run.run_meta.get("changes_changed", 0)
        raw_removed = run.run_meta.get("changes_removed", 0)
        return _CycleSourceOutcome(
            source_id=source.source_id,
            status=run.status.value,
            items_upserted=run.items_upserted,
            not_modified=is_304,
            changes_added=raw_added if isinstance(raw_added, int) else 0,
            changes_changed=raw_changed if isinstance(raw_changed, int) else 0,
            changes_removed=raw_removed if isinstance(raw_removed, int) else 0,
            errored=run.status in {RunStatus.FAILED, RunStatus.QUARANTINED},
        )

    def _emit_cycle_digest(self, outcomes: Sequence[_CycleSourceOutcome]) -> None:
        if not self._container.config.cycle_digest or not outcomes:
            return
        succeeded = sum(
            1
            for item in outcomes
            if item.status == RunStatus.SUCCEEDED.value and not item.not_modified
        )
        not_modified = sum(1 for item in outcomes if item.not_modified)
        quarantined = sum(1 for item in outcomes if item.status == RunStatus.QUARANTINED.value)
        failed = sum(
            1
            for item in outcomes
            if item.status not in {RunStatus.SUCCEEDED.value, RunStatus.QUARANTINED.value}
        )
        total_upserted = sum(item.items_upserted for item in outcomes)
        total_added = sum(item.changes_added for item in outcomes)
        total_changed = sum(item.changes_changed for item in outcomes)
        total_removed = sum(item.changes_removed for item in outcomes)
        has_errors = quarantined > 0 or failed > 0

        severity = AlertSeverity.WARNING if has_errors else AlertSeverity.INFO
        title = (
            f"Cycle digest: {len(outcomes)} source(s) "
            f"({succeeded} ok, {not_modified} 304, {quarantined} quar, {failed} fail)"
        )
        lines = [
            f"Summary: upserted={total_upserted} "
            f"changes=+{total_added}/~{total_changed}/-{total_removed}",
        ]
        for item in outcomes[:15]:
            status_label = "304" if item.not_modified else item.status
            lines.append(
                f"  - {item.source_id}: {status_label} "
                f"(upserted={item.items_upserted}, "
                f"+{item.changes_added}/~{item.changes_changed}/-{item.changes_removed})"
            )
        if len(outcomes) > 15:
            lines.append(f"  ... and {len(outcomes) - 15} more")

        try:
            self._container.alert_sink.send(
                HealthAlert(
                    source_id="faramir-cycle",
                    severity=severity,
                    title=title,
                    message="\n".join(lines),
                    created_at=datetime.now(UTC),
                    details={
                        "sources_run": len(outcomes),
                        "succeeded": succeeded,
                        "not_modified": not_modified,
                        "quarantined": quarantined,
                        "failed": failed,
                        "items_upserted": total_upserted,
                        "changes_added": total_added,
                        "changes_changed": total_changed,
                        "changes_removed": total_removed,
                    },
                )
            )
        except Exception as exc:
            logger.warning("Failed to dispatch cycle digest alert: %s", exc)

    def _record_interval_cycle_outcome(self, outcome: _CycleSourceOutcome) -> None:
        if not self._container.config.cycle_digest:
            return
        expected_ids = {src.source_id for src in self._scheduled_sources()}
        if not expected_ids:
            return
        ready_batch: list[_CycleSourceOutcome] | None = None
        with self._cycle_lock:
            self._pending_cycle_outcomes[outcome.source_id] = outcome
            if expected_ids.issubset(self._pending_cycle_outcomes):
                ready_batch = [
                    self._pending_cycle_outcomes[src.source_id]
                    for src in self._scheduled_sources()
                    if src.source_id in self._pending_cycle_outcomes
                ]
                self._pending_cycle_outcomes.clear()
        if ready_batch:
            self._emit_cycle_digest(ready_batch)

    def run_cycle(
        self,
        sources: Sequence[SourceConfig] | None = None,
    ) -> tuple[ScrapeRun | None, ...]:
        """Run one full cycle across sources and emit one aggregated cycle digest if enabled."""
        targets = tuple(self._scheduled_sources() if sources is None else sources)
        if not targets:
            return ()

        if self._max_concurrency == 1 or len(targets) <= 1:
            runs: list[ScrapeRun | None] = []
            outcomes: list[_CycleSourceOutcome] = []
            for source in targets:
                if self._stop_event.is_set():
                    break
                run, outcome = self._execute_job(source, record_interval_cycle=False)
                runs.append(run)
                outcomes.append(outcome)
            if outcomes:
                self._emit_cycle_digest(outcomes)
            return tuple(runs)

        domain_groups: dict[str, list[int]] = {}
        for idx, source in enumerate(targets):
            domain_groups.setdefault(domain_lock_key(source.base_url), []).append(idx)

        runs_by_idx: dict[int, ScrapeRun | None] = {}
        outcomes_by_idx: dict[int, _CycleSourceOutcome] = {}

        def _run_domain_group(indices: list[int]) -> None:
            for idx in indices:
                if self._stop_event.is_set():
                    break
                run, outcome = self._execute_job(
                    targets[idx],
                    record_interval_cycle=False,
                    isolate_container=True,
                )
                runs_by_idx[idx] = run
                outcomes_by_idx[idx] = outcome

        max_workers = min(self._max_concurrency, len(domain_groups), 8)
        with concurrent.futures.ThreadPoolExecutor(
            max_workers=max_workers,
            thread_name_prefix="faramir-sched",
        ) as executor:
            futures = [
                executor.submit(_run_domain_group, indices)
                for indices in domain_groups.values()
            ]
            for future in futures:
                future.result()

        ordered_runs = [runs_by_idx[i] for i in range(len(targets)) if i in runs_by_idx]
        ordered_outcomes = [
            outcomes_by_idx[i] for i in range(len(targets)) if i in outcomes_by_idx
        ]
        if ordered_outcomes:
            self._emit_cycle_digest(ordered_outcomes)
        return tuple(ordered_runs)

    def _execute_job(
        self,
        source: SourceConfig,
        *,
        record_interval_cycle: bool = True,
        isolate_container: bool = False,
    ) -> tuple[ScrapeRun | None, _CycleSourceOutcome]:
        domain_lock = self._get_domain_lock(source)
        with domain_lock:
            worker_container: AppContainer | None = None
            active_container = self._container
            try:
                if (
                    isolate_container
                    and self._source_runner is run_single_source
                    and can_spawn_isolated_container(self._container)
                ):
                    worker_container = self._open_worker_container()
                    active_container = worker_container

                defer_in_scheduler = (
                    self._source_runner is run_single_source
                    and self._auto_heal
                    and source.auto_heal == AutoHealMode.OFF
                )
                if defer_in_scheduler:
                    run = run_single_source(
                        active_container,
                        source,
                        defer_quarantine_alert=True,
                    )
                else:
                    run = self._source_runner(active_container, source)
                logger.info(
                    "Scheduled run finished source=%s status=%s fetched=%d upserted=%d",
                    source.source_id,
                    run.status.value,
                    run.items_fetched,
                    run.items_upserted,
                )
                promoted_in_scheduler = False
                if (
                    self._auto_heal
                    and run.status == RunStatus.QUARANTINED
                    and not run.run_meta.get("auto_heal_mode")
                ):
                    updated_run = self._maybe_auto_heal(
                        source,
                        run=run,
                        container=active_container,
                    )
                    if updated_run is not None:
                        promoted_in_scheduler = updated_run.status == RunStatus.SUCCEEDED
                        run = updated_run
                if defer_in_scheduler and run.run_meta.get("quarantine_alert_deferred"):
                    _emit_deferred_quarantine_or_recovery_alert(
                        active_container,
                        source,
                        run,
                        fallback_status="skipped",
                    )
                if (
                    (self._source_runner is not run_single_source or promoted_in_scheduler)
                    and (source.post_run_recipes or source.post_run_webhooks)
                ):
                    dispatch_post_run_deliveries(
                        config_path=None,
                        config=active_container.config,
                        source=source,
                        run=run,
                        container=active_container,
                    )
                outcome = self._build_cycle_outcome(source, run)
                if record_interval_cycle:
                    self._record_interval_cycle_outcome(outcome)
                return run, outcome
            except Exception as exc:
                logger.exception(
                    "Scheduled run raised unhandled error for source=%s (%s)",
                    source.source_id,
                    type(exc).__name__,
                )
                outcome = self._build_cycle_outcome(source, None, errored=True)
                if record_interval_cycle:
                    self._record_interval_cycle_outcome(outcome)
                return None, outcome
            finally:
                if worker_container is not None:
                    worker_container.close()

    def _run_job(self, source: SourceConfig) -> None:
        self._execute_job(
            source,
            record_interval_cycle=True,
            isolate_container=(
                self._max_concurrency > 1 and len(self._scheduled_sources()) > 1
            ),
        )

    def _install_signal_handlers(self) -> list[tuple[int, Any]]:
        if threading.current_thread() is not threading.main_thread():
            return []

        previous: list[tuple[int, Any]] = []

        def _handle_stop(signum: int, _frame: FrameType | None) -> None:
            logger.info("Received signal %s; stopping scheduler", signum)
            self.stop()

        for sig in (signal.SIGINT, getattr(signal, "SIGTERM", None)):
            if sig is None:
                continue
            prev = signal.getsignal(sig)
            signal.signal(sig, _handle_stop)
            previous.append((sig, prev))
        return previous

    def start(self) -> None:
        """Seed selectors, start /health, optionally run immediately, and schedule jobs."""
        self._ready_event.clear()
        previous_handlers = self._install_signal_handlers()
        self._start_thread = threading.current_thread()
        scheduler = BackgroundScheduler(
            executors={"default": APSThreadPoolExecutor(max_workers=self._max_concurrency)},
            timezone=UTC,
        )
        self._scheduler = scheduler
        health_server = HealthServer(
            self._health_host,
            self._health_port,
            lambda: check_db_health(self._container.pool),
        )
        self._health_server = health_server

        try:
            seed_source_selectors(self._container)
            health_server.start()

            sources = self._scheduled_sources()
            interval_minutes = self._container.config.schedule_interval_minutes
            for source in sources:
                scheduler.add_job(
                    self._run_job,
                    trigger="interval",
                    minutes=interval_minutes,
                    args=[source],
                    id=f"source:{source.source_id}",
                    max_instances=1,
                    coalesce=True,
                    misfire_grace_time=300,
                    replace_existing=True,
                )

            if self._run_on_start:
                self.run_cycle(sources)

            if not self._stop_event.is_set():
                scheduler.start()
                self._ready_event.set()
                self._stop_event.wait()
        finally:
            self._ready_event.clear()
            self._cancel_token.cancel()
            if (
                self._container.cancel_token is not None
                and self._container.cancel_token is not self._cancel_token
            ):
                self._container.cancel_token.cancel()
            if scheduler.running:
                should_wait = threading.current_thread() is self._start_thread
                scheduler.shutdown(wait=should_wait)
            self._scheduler = None
            self._start_thread = None
            health_server.stop()
            self._health_server = None
            for sig, prev in previous_handlers:
                signal.signal(sig, prev)
