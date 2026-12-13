from __future__ import annotations

import logging
import signal
import threading
from collections.abc import Callable
from types import FrameType
from typing import Any

from apscheduler.schedulers.background import BackgroundScheduler

from faramir.domain.models import ScrapeRun, SourceConfig
from faramir.interfaces.bootstrap import AppContainer, run_single_source, seed_source_selectors
from faramir.interfaces.health import HealthServer, check_db_health

logger = logging.getLogger(__name__)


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

    def _run_job(self, source: SourceConfig) -> None:
        try:
            run = self._source_runner(self._container, source)
            logger.info(
                "Scheduled run finished source=%s status=%s fetched=%d upserted=%d",
                source.source_id,
                run.status.value,
                run.items_fetched,
                run.items_upserted,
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
