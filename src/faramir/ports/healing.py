from __future__ import annotations

from collections.abc import Sequence
from typing import Protocol, runtime_checkable

from faramir.domain.healing import (
    FailureReport,
    QuarantinedBatch,
    RepairProposal,
    StructuralCandidate,
)
from faramir.domain.models import SourceConfig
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


@runtime_checkable
class StructuralSelectorSynthesizer(Protocol):
    """Deterministically synthesizes ($0) ranked candidate selectors from a quarantined batch."""

    def synthesize(
        self,
        *,
        batch: QuarantinedBatch,
        source: SourceConfig,
        current_spec: SelectorConfig,
        anchor_titles: Sequence[str] = (),
        anchor_urls: Sequence[str] = (),
    ) -> tuple[StructuralCandidate, ...]:
        """Return ranked deterministic candidate selectors in highest-resilience order."""
        ...
