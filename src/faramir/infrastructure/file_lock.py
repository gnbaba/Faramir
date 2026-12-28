from __future__ import annotations

import contextlib
import os
import random
import sys
import tempfile
import threading
import time
import weakref
from collections.abc import Iterator
from pathlib import Path

if sys.platform == "win32":
    import msvcrt
else:
    import fcntl

_WINDOWS_RETRYABLE_WINERRORS: frozenset[int] = frozenset({5, 32})


class _ProcessLockState:
    """Per-lockpath reentrant thread lock + active OS fd depth tracker."""

    __slots__ = ("rlock", "depth", "__weakref__")

    def __init__(self) -> None:
        self.rlock = threading.RLock()
        self.depth = 0


_STATES_GUARD = threading.Lock()
_LOCK_STATES: weakref.WeakValueDictionary[Path, _ProcessLockState] = (
    weakref.WeakValueDictionary()
)


def _get_lock_state(lock_path: Path) -> _ProcessLockState:
    resolved = lock_path.resolve(strict=False)
    with _STATES_GUARD:
        state = _LOCK_STATES.get(resolved)
        if state is None:
            state = _ProcessLockState()
            _LOCK_STATES[resolved] = state
        return state


def _is_retryable_windows_sharing_error(exc: OSError) -> bool:
    if isinstance(exc, PermissionError):
        return True
    winerror = getattr(exc, "winerror", None)
    return isinstance(winerror, int) and winerror in _WINDOWS_RETRYABLE_WINERRORS


def _acquire_os_lock(fd: int) -> None:
    if sys.platform == "win32":
        os.lseek(fd, 0, os.SEEK_SET)
        msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
    else:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)


def _release_os_lock(fd: int) -> None:
    if sys.platform == "win32":
        os.lseek(fd, 0, os.SEEK_SET)
        msvcrt.locking(fd, msvcrt.LK_UNLCK, 1)
    else:
        fcntl.flock(fd, fcntl.LOCK_UN)


def _ensure_windows_lock_byte(fd: int) -> None:
    if sys.platform != "win32":
        return
    try:
        if os.fstat(fd).st_size == 0:
            os.lseek(fd, 0, os.SEEK_SET)
            os.write(fd, b"0")
    except OSError:
        # Another process may already own the lock byte at offset 0.
        pass


@contextlib.contextmanager
def cross_process_file_lock(
    target_path: Path,
    timeout_seconds: float = 15.0,
) -> Iterator[None]:
    """Serialize read-modify-write access to target_path across threads and OS processes."""
    if timeout_seconds <= 0.0:
        raise ValueError("timeout_seconds must be > 0")

    lock_path = target_path.parent / f"{target_path.name}.lock"
    state = _get_lock_state(lock_path)

    with state.rlock:
        if state.depth > 0:
            state.depth += 1
            try:
                yield
            finally:
                state.depth -= 1
            return

        lock_path.parent.mkdir(parents=True, exist_ok=True)
        fd = os.open(str(lock_path), os.O_CREAT | os.O_RDWR, 0o600)
        locked = False
        try:
            _ensure_windows_lock_byte(fd)
            deadline = time.monotonic() + timeout_seconds
            attempt = 0
            while True:
                try:
                    _acquire_os_lock(fd)
                    locked = True
                    break
                except OSError as exc:
                    if time.monotonic() >= deadline:
                        raise TimeoutError(
                            f"Timed out waiting for file lock: {lock_path}"
                        ) from exc
                    sleep_s = min(0.05, 0.004 * (1.25 ** min(attempt, 12))) + random.uniform(
                        0.0, 0.004
                    )
                    attempt += 1
                    time.sleep(sleep_s)

            state.depth = 1
            yield
        finally:
            state.depth = 0
            if locked:
                with contextlib.suppress(OSError):
                    _release_os_lock(fd)
            with contextlib.suppress(OSError):
                os.close(fd)


def atomic_replace_with_retry(
    src_tmp: Path,
    dst: Path,
    max_attempts: int = 15,
) -> None:
    """Atomically replace dst with src_tmp, retrying transient Windows sharing violations."""
    if max_attempts < 1:
        raise ValueError("max_attempts must be >= 1")
    try:
        for attempt in range(max_attempts):
            try:
                os.replace(src_tmp, dst)
                return
            except OSError as exc:
                if (
                    not _is_retryable_windows_sharing_error(exc)
                    or attempt + 1 >= max_attempts
                ):
                    raise
                delay = min(0.1, 0.005 * (attempt + 1)) + random.uniform(0.0, 0.01)
                time.sleep(delay)
    except Exception:
        with contextlib.suppress(OSError):
            if src_tmp.exists():
                src_tmp.unlink()
        raise


def atomic_write_text_safe(
    dst: Path,
    content: str,
    *,
    encoding: str = "utf-8",
    newline: str | None = "",
    mode: int | None = None,
) -> Path:
    """Write text to a unique temp file, best-effort fsync, and atomically replace dst."""
    dst.parent.mkdir(parents=True, exist_ok=True)
    tmp_path: Path | None = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w",
            encoding=encoding,
            newline=newline,
            dir=dst.parent,
            prefix=f".{dst.name}.",
            suffix=".tmp",
            delete=False,
        ) as handle:
            tmp_path = Path(handle.name)
            handle.write(content)
            handle.flush()
            with contextlib.suppress(OSError):
                os.fsync(handle.fileno())
        if mode is not None and os.name != "nt":
            with contextlib.suppress(OSError):
                os.chmod(tmp_path, mode)
        atomic_replace_with_retry(tmp_path, dst)
        return dst
    except Exception:
        if tmp_path is not None:
            with contextlib.suppress(OSError):
                if tmp_path.exists():
                    tmp_path.unlink()
        raise


def atomic_write_bytes_safe(
    dst: Path,
    content: bytes,
    *,
    mode: int | None = None,
) -> Path:
    """Write binary bytes to a unique temp file, best-effort fsync, and atomically replace dst."""
    dst.parent.mkdir(parents=True, exist_ok=True)
    tmp_path: Path | None = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="wb",
            dir=dst.parent,
            prefix=f".{dst.name}.",
            suffix=".tmp",
            delete=False,
        ) as handle:
            tmp_path = Path(handle.name)
            handle.write(content)
            handle.flush()
            with contextlib.suppress(OSError):
                os.fsync(handle.fileno())
        if mode is not None and os.name != "nt":
            with contextlib.suppress(OSError):
                os.chmod(tmp_path, mode)
        atomic_replace_with_retry(tmp_path, dst)
        return dst
    except Exception:
        if tmp_path is not None:
            with contextlib.suppress(OSError):
                if tmp_path.exists():
                    tmp_path.unlink()
        raise


def read_text_with_retry(
    path: Path,
    encoding: str = "utf-8",
    max_attempts: int = 10,
) -> str:
    """Read UTF-8 text verbatim (preserving line endings), retrying Windows sharing errors."""
    if max_attempts < 1:
        raise ValueError("max_attempts must be >= 1")
    for attempt in range(max_attempts):
        try:
            with path.open("r", encoding=encoding, newline="") as handle:
                return handle.read()
        except OSError as exc:
            if (
                not _is_retryable_windows_sharing_error(exc)
                or attempt + 1 >= max_attempts
            ):
                raise
            delay = min(0.05, 0.005 * (attempt + 1)) + random.uniform(0.0, 0.005)
            time.sleep(delay)
    raise AssertionError("Unreachable read_text_with_retry loop exit")
