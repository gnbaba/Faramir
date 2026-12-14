from __future__ import annotations

from collections.abc import Sequence
from typing import Protocol, runtime_checkable

from faramir.domain.contracts import (
    ContractReport,
    DataContract,
    HealthAlert,
    VolumeBaseline,
)
from faramir.domain.models import RawMention
from faramir.domain.schemas import ExtractionSchema


@runtime_checkable
class ContractValidator(Protocol):
    """Validates parsed raw mentions against field and volume data contracts."""

    def validate(
        self,
        raw_mentions: Sequence[RawMention],
        contract: DataContract,
        baseline: VolumeBaseline,
        *,
        all_not_modified: bool = False,
        extraction_schema: ExtractionSchema | None = None,
    ) -> ContractReport:
        """Validate raw_mentions against contract and historical baseline.

        Pipeline invariant: validation runs on parsed RawMentions before
        checkpoint-cutoff filtering so quiet periods never trigger false
        zero-item drift alerts.
        """
        ...


@runtime_checkable
class AlertSink(Protocol):
    """Dispatches operational health alerts for contract or fetch failures."""

    def send(self, alert: HealthAlert) -> None:
        """Emit an operational HealthAlert."""
        ...
