from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime
from typing import Protocol, runtime_checkable

from faramir.domain.memory import SitePlaybook


@runtime_checkable
class SiteMemoryStore(Protocol):
    """Synchronous persistence port for per-domain scraping playbooks."""

    def load(self, domain: str) -> SitePlaybook | None:
        """Load a domain playbook by URL or domain key, returning None if absent or corrupt."""
        ...

    def record_facts(
        self,
        domain: str,
        *,
        requires_js: bool | None = None,
        verified_preset: str | None = None,
        verified_item_selector: str | None = None,
        verified_detail_link_selector: str | None = None,
        verified_pagination_mode: str | None = None,
        verified_extra_fields: Sequence[str] | None = None,
        last_verified_at: datetime | None = None,
        last_status: str | None = None,
    ) -> SitePlaybook | None:
        """Merge non-None deterministic facts into domain playbook without clobbering notes."""
        ...

    def record_drift(
        self,
        domain: str,
        *,
        failed_item_selector: str | None = None,
        failed_detail_link_selector: str | None = None,
        pagination_mode: str | None = None,
        preset: str | None = None,
        failure_reason: str | None = None,
        observed_at: datetime | None = None,
        requires_js: bool | None = None,
        last_status: str = "quarantined",
    ) -> SitePlaybook | None:
        """Mark active strategy degraded and record failing selector without clobbering notes."""
        ...

    def list_domains(self) -> tuple[str, ...]:
        """Return sorted valid domain keys with stored playbooks."""
        ...
