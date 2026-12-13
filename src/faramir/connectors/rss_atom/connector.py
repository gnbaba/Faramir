from __future__ import annotations

from collections.abc import Iterator

from faramir.connectors.rss_atom.parser import RssAtomParser
from faramir.domain.enums import ConnectorTier, ConnectorType
from faramir.domain.models import RawDocument, SourceCheckpoint, SourceConfig
from faramir.domain.selectors import SelectorConfig
from faramir.ports.connectors import Parser
from faramir.ports.fetching import Fetcher


class RssAtomConnector:
    """Tier 1 connector for RSS 2.0 and Atom XML feeds."""

    def __init__(self, fetcher: Fetcher) -> None:
        self._fetcher = fetcher
        self._parser = RssAtomParser()

    @property
    def connector_type(self) -> ConnectorType:
        return ConnectorType.RSS_ATOM

    @property
    def tier(self) -> ConnectorTier:
        return ConnectorTier.API_FEED

    @property
    def parser(self) -> Parser:
        return self._parser

    def collect(
        self,
        source: SourceConfig,
        selector_config: SelectorConfig,
        checkpoint: SourceCheckpoint | None = None,
    ) -> Iterator[RawDocument]:
        """Fetch source.base_url via the injected Fetcher and yield the RawDocument."""
        del selector_config, checkpoint
        yield self._fetcher.fetch(source.base_url)
