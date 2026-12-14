from __future__ import annotations

import contextlib
import threading
from collections.abc import Iterator
from typing import Protocol, runtime_checkable

from faramir.domain.exceptions import JobCancelledError


@runtime_checkable
class Closable(Protocol):
    """Minimal duck-typed handle contract so domain cancellation stays dependency-free."""

    def close(self) -> None:
        """Close the underlying resource to interrupt blocking I/O."""
        ...


class CancellationToken:
    """Thread-safe cooperative + socket-closing cancellation token."""

    def __init__(self) -> None:
        self._event = threading.Event()
        self._lock = threading.Lock()
        self._handles: list[Closable] = []

    @property
    def is_cancelled(self) -> bool:
        """Return True once cancel() has been invoked."""
        return self._event.is_set()

    def raise_if_cancelled(self, message: str = "Cancelled by operator") -> None:
        """Raise JobCancelledError if this token has been cancelled."""
        if self._event.is_set():
            raise JobCancelledError(message)

    def register(self, handle: Closable) -> None:
        """Register a Closable handle; closes it immediately if already cancelled."""
        should_close_now = False
        with self._lock:
            if self._event.is_set():
                should_close_now = True
            elif not any(existing is handle for existing in self._handles):
                self._handles.append(handle)
        if should_close_now:
            with contextlib.suppress(Exception):
                handle.close()

    def unregister(self, handle: Closable) -> None:
        """Unregister a previously registered handle without closing it."""
        with self._lock:
            self._handles = [existing for existing in self._handles if existing is not handle]

    @contextlib.contextmanager
    def track(self, handle: Closable) -> Iterator[None]:
        """Register handle for the duration of a block and unregister on exit."""
        self.register(handle)
        try:
            yield
        finally:
            self.unregister(handle)

    def cancel(self) -> None:
        """Signal cancellation and close every registered handle safely."""
        self._event.set()
        with self._lock:
            handles = list(self._handles)
            self._handles.clear()
        for handle in handles:
            with contextlib.suppress(Exception):
                handle.close()
