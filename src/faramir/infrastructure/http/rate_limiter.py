from __future__ import annotations

import threading
import time
from collections.abc import Callable


class DomainRateLimiter:
    """Thread-safe per-domain rate limiter using scheduled slot reservations."""

    def __init__(
        self,
        *,
        default_interval_seconds: float = 1.0,
        monotonic: Callable[[], float] | None = None,
        sleep: Callable[[float], None] | None = None,
    ) -> None:
        self._default_interval = max(0.0, default_interval_seconds)
        self._monotonic = monotonic or time.monotonic
        self._sleep = sleep or time.sleep
        self._lock = threading.Lock()
        self._last_slot: dict[str, float] = {}

    def acquire(self, key: str, min_interval_seconds: float | None = 0.0) -> None:
        """Reserve the next available slot for key and sleep outside the lock if needed."""
        domain = key.strip().lower()
        interval = max(self._default_interval, min_interval_seconds or 0.0)
        with self._lock:
            now = self._monotonic()
            last = self._last_slot.get(domain)
            scheduled = max(now, last + interval) if last is not None else now
            self._last_slot[domain] = scheduled
        wait_seconds = scheduled - now
        if wait_seconds > 0.0:
            self._sleep(wait_seconds)
