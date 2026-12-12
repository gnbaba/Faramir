from __future__ import annotations

from typing import Protocol, runtime_checkable

from faramir.domain.healing import FailureReport, RepairProposal
from faramir.domain.selectors import SelectorConfig


@runtime_checkable
class SelectorRepairer(Protocol):
    """Proposes updated selector configurations when a contract fails."""

    def propose_repair(
        self,
        report: FailureReport,
        current_spec: SelectorConfig,
    ) -> RepairProposal | None:
        """Analyze failure report against current_spec and propose a repair, if possible."""
        ...
