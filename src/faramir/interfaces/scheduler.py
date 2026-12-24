from __future__ import annotations

import logging
import signal
import threading
from collections.abc import Callable
from types import FrameType
from typing import Any

from apscheduler.schedulers.background import BackgroundScheduler

from faramir.domain.enums import AutoHealMode, QuarantineStatus, RunStatus
from faramir.domain.models import ScrapeRun, SourceConfig
from faramir.healing.loop import HealOutcome
from faramir.healing.replay import ReplayOutcome
from faramir.infrastructure.config import parse_selector_yaml
from faramir.interfaces.bootstrap import (
    AppContainer,
    _emit_deferred_quarantine_or_recovery_alert,
    build_healing_verification_inputs,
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
        self._attempted_heal_fingerprints: dict[str, str] = {}
        self._heal_guard_lock = threading.Lock()
        self._stop_event = threading.Event()
        self._health_server: HealthServer | None = None
        self._scheduler: BackgroundScheduler | None = None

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

    def stop(self) -> None:
        """Signal the scheduler loop to exit cleanly."""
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
    ) -> ScrapeRun | None:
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
            active_record = self._container.selector_repo.get_active(source.source_id)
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
                    self._container,
                    source,
                    run=run,
                )
            else:
                outcome = self._heal_runner(self._container, source)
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

    def _run_job(self, source: SourceConfig) -> None:
        try:
            defer_in_scheduler = (
                self._source_runner is run_single_source
                and self._auto_heal
                and source.auto_heal == AutoHealMode.OFF
            )
            if defer_in_scheduler:
                run = run_single_source(
                    self._container,
                    source,
                    defer_quarantine_alert=True,
                )
            else:
                run = self._source_runner(self._container, source)
            logger.info(
                "Scheduled run finished source=%s status=%s fetched=%d upserted=%d",
                source.source_id,
                run.status.value,
                run.items_fetched,
                run.items_upserted,
            )
            if (
                self._auto_heal
                and run.status == RunStatus.QUARANTINED
                and not run.run_meta.get("auto_heal_mode")
            ):
                updated_run = self._maybe_auto_heal(source, run=run)
                if updated_run is not None:
                    run = updated_run
            if defer_in_scheduler and run.run_meta.get("quarantine_alert_deferred"):
                _emit_deferred_quarantine_or_recovery_alert(
                    self._container,
                    source,
                    run,
                    fallback_status="skipped",
                )
        except Exception as exc:
            logger.exception(
                "Scheduled run raised unhandled error for source=%s (%s)",
                source.source_id,
                type(exc).__name__,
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
        previous_handlers = self._install_signal_handlers()
        scheduler = BackgroundScheduler()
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
                for source in sources:
                    if self._stop_event.is_set():
                        break
                    self._run_job(source)

            if not self._stop_event.is_set():
                scheduler.start()
                self._stop_event.wait()
        finally:
            if scheduler.running:
                scheduler.shutdown(wait=False)
            self._scheduler = None
            health_server.stop()
            self._health_server = None
            for sig, prev in previous_handlers:
                signal.signal(sig, prev)
