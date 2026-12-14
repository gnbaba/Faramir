from __future__ import annotations

from typing import Protocol, runtime_checkable

from faramir.domain.healing import FailureReport, RepairProposal
from faramir.domain.schemas import ExtractionSchema
from faramir.domain.selectors import SelectorConfig


@runtime_checkable
class SelectorRepairer(Protocol):
    """Proposes updated selector configurations when a contract fails."""

    def propose_repair(
        self,
        report: FailureReport,
        current_spec: SelectorConfig,
        *,
        extraction_schema: ExtractionSchema | None = None,
        site_playbook: str | None = None,
    ) -> RepairProposal | None:
        """Propose a repair, return None on parse miss, or raise Llm*/JobCancelledError."""
        ...
