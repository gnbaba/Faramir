from __future__ import annotations

import json
import logging
import socketserver
import threading
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from types import TracebackType
from urllib.parse import urlsplit

from faramir.infrastructure.db.pool import ConnectionPoolLike

logger = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class HealthStatus:
    """Sanitized health probe snapshot safe for unauthenticated HTTP exposure."""

    healthy: bool
    db_ok: bool
    checked_at: datetime
    detail: str = "ok"


def check_db_health(
    pool: ConnectionPoolLike,
    *,
    clock: Callable[[], datetime] | None = None,
) -> HealthStatus:
    """Execute a lightweight SELECT 1 probe without leaking credentials or stack traces."""
    now = (clock or (lambda: datetime.now(UTC)))()
    try:
        with pool.connection() as conn, conn.cursor() as cur:
            cur.execute("SELECT 1")
            cur.fetchone()
    except Exception:
        return HealthStatus(
            healthy=False,
            db_ok=False,
            checked_at=now,
            detail="database_unavailable",
        )
    return HealthStatus(healthy=True, db_ok=True, checked_at=now, detail="ok")


class _ReusableThreadingHTTPServer(ThreadingHTTPServer):
    allow_reuse_address = True
    daemon_threads = True

    def __init__(
        self,
        server_address: tuple[str, int],
        handler_class: type[BaseHTTPRequestHandler],
        *,
        health_check: Callable[[], HealthStatus],
    ) -> None:
        self.health_check = health_check
        super().__init__(server_address, handler_class)

    def server_bind(self) -> None:
        """Bind without HTTPServer's socket.getfqdn() reverse-DNS stall."""
        socketserver.TCPServer.server_bind(self)
        host, port = self.server_address[:2]
        self.server_name = str(host)
        self.server_port = int(port)


class _HealthRequestHandler(BaseHTTPRequestHandler):
    def address_string(self) -> str:
        """Return client IP directly without reverse-DNS lookups."""
        return str(self.client_address[0])

    def log_message(self, format: str, *args: object) -> None:
        logger.debug(format, *args)

    def _write_json(self, status_code: int, payload: dict[str, str]) -> None:
        encoded = json.dumps(payload, sort_keys=True).encode("utf-8")
        self.send_response(status_code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(encoded)))
        self.end_headers()
        self.wfile.write(encoded)

    def do_GET(self) -> None:  # noqa: N802
        path = urlsplit(self.path).path
        if path != "/health":
            self._write_json(404, {"status": "not_found"})
            return

        server = self.server
        assert isinstance(server, _ReusableThreadingHTTPServer)
        try:
            status = server.health_check()
        except Exception:
            status = HealthStatus(
                healthy=False,
                db_ok=False,
                checked_at=datetime.now(UTC),
                detail="health_check_unavailable",
            )

        code = 200 if status.healthy else 503
        self._write_json(
            code,
            {
                "status": "ok" if status.healthy else "degraded",
                "db": "ok" if status.db_ok else "error",
                "checked_at": status.checked_at.isoformat(),
            },
        )


class HealthServer:
    """Lightweight stdlib HTTP server serving GET /health on a daemon thread."""

    def __init__(
        self,
        host: str,
        port: int,
        health_check: Callable[[], HealthStatus],
    ) -> None:
        self._host = host
        self._port = port
        self._health_check = health_check
        self._server: _ReusableThreadingHTTPServer | None = None
        self._thread: threading.Thread | None = None

    @property
    def server_address(self) -> tuple[str, int]:
        """Return bound (host, port) tuple, resolving ephemeral port 0 once started."""
        if self._server is not None:
            host, port = self._server.server_address[:2]
            return (str(host), int(port))
        return (self._host, self._port)

    def start(self) -> None:
        """Bind the listening socket and start serving probes on a daemon thread."""
        if self._server is not None:
            return
        server = _ReusableThreadingHTTPServer(
            (self._host, self._port),
            _HealthRequestHandler,
            health_check=self._health_check,
        )
        thread = threading.Thread(
            target=server.serve_forever,
            kwargs={"poll_interval": 0.1},
            name="faramir-health-server",
            daemon=True,
        )
        self._server = server
        self._thread = thread
        thread.start()

    def stop(self) -> None:
        """Gracefully stop the HTTP server, close its socket, and join the thread."""
        server = self._server
        thread = self._thread
        self._server = None
        self._thread = None
        if server is not None:
            server.shutdown()
            server.server_close()
        if thread is not None:
            thread.join(timeout=5.0)

    def __enter__(self) -> HealthServer:
        self.start()
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        self.stop()
