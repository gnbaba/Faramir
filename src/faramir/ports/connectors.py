from __future__ import annotations

from collections.abc import Iterator, Sequence
from typing import Protocol, runtime_checkable

from faramir.domain.enums import ConnectorTier, ConnectorType
from faramir.domain.models import (
    RawDocument,
    RawMention,
    SourceCheckpoint,
    SourceConfig,
)
from faramir.domain.selectors import SelectorConfig


@runtime_checkable
class Parser(Protocol):
    """Extracts RawMention items from a fetched RawDocument."""

    def parse(
        self,
        doc: RawDocument,
        source: SourceConfig,
        selector_config: SelectorConfig,
    ) -> Sequence[RawMention]:
        """Parse doc using selector_config into RawMention items.

        Parser transforms must coerce unparseable values to None rather than raising,
        allowing ContractValidator to measure null-rate drift cleanly.
        """
        ...


@runtime_checkable
class Connector(Protocol):
    """Collects raw documents for a source using a specific strategy and parser."""

    @property
    def connector_type(self) -> ConnectorType:
        """Return the connector family handled by this implementation."""
        ...

    @property
    def tier(self) -> ConnectorTier:
        """Return the execution tier (API/feed, static HTML, or browser)."""
        ...

    @property
    def parser(self) -> Parser:
        """Return the parser paired with this connector."""
        ...

    def collect(
        self,
        source: SourceConfig,
        selector_config: SelectorConfig,
        checkpoint: SourceCheckpoint | None = None,
    ) -> Iterator[RawDocument]:
        """Yield RawDocument pages for source starting after checkpoint."""
        ...
