from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

from faramir.connectors.discourse import DiscourseConnector
from faramir.connectors.hacker_news import HackerNewsConnector
from faramir.connectors.json_api import JsonApiConnector
from faramir.connectors.rss_atom import RssAtomConnector
from faramir.connectors.static_html import StaticHtmlConnector
from faramir.domain.enums import ConnectorType
from faramir.ports.connectors import Connector
from faramir.ports.fetching import Fetcher


@dataclass(frozen=True, slots=True)
class ConnectorRegistration:
    """Immutable registry entry binding a ConnectorType to its factory and default configs."""

    connector_type: ConnectorType
    factory: Callable[[Fetcher], Connector]
    default_selector_path: Path
    default_contract_path: Path


class ConnectorRegistry:
    """OCP-compliant registry mapping ConnectorType to concrete connector factories."""

    def __init__(self) -> None:
        self._registrations: dict[ConnectorType, ConnectorRegistration] = {}

    def register(self, registration: ConnectorRegistration) -> None:
        """Register a connector; raise ValueError if connector_type is already registered."""
        if registration.connector_type in self._registrations:
            raise ValueError(
                f"Connector type already registered: {registration.connector_type.value}"
            )
        self._registrations[registration.connector_type] = registration

    def _require(self, connector_type: ConnectorType) -> ConnectorRegistration:
        try:
            return self._registrations[connector_type]
        except KeyError as exc:
            raise KeyError(f"Unregistered connector type: {connector_type.value}") from exc

    def create(self, connector_type: ConnectorType, fetcher: Fetcher) -> Connector:
        """Instantiate the registered connector for connector_type using fetcher."""
        return self._require(connector_type).factory(fetcher)

    def get_default_selector_path(self, connector_type: ConnectorType) -> Path:
        """Return the default selectors.yaml path for connector_type."""
        return self._require(connector_type).default_selector_path

    def get_default_contract_path(self, connector_type: ConnectorType) -> Path:
        """Return the default contract.yaml path for connector_type."""
        return self._require(connector_type).default_contract_path

    def registered_types(self) -> tuple[ConnectorType, ...]:
        """Return all registered ConnectorType keys in registration order."""
        return tuple(self._registrations.keys())


def build_default_registry() -> ConnectorRegistry:
    """Build a ConnectorRegistry pre-populated with all 5 built-in connectors."""
    connectors_dir = Path(__file__).resolve().parent
    registry = ConnectorRegistry()
    defaults: tuple[tuple[ConnectorType, str, Callable[[Fetcher], Connector]], ...] = (
        (ConnectorType.DISCOURSE, "discourse", DiscourseConnector),
        (ConnectorType.HACKER_NEWS, "hacker_news", HackerNewsConnector),
        (ConnectorType.JSON_API, "json_api", JsonApiConnector),
        (ConnectorType.RSS_ATOM, "rss_atom", RssAtomConnector),
        (ConnectorType.STATIC_HTML, "static_html", StaticHtmlConnector),
    )
    for conn_type, pkg_name, factory in defaults:
        pkg_dir = connectors_dir / pkg_name
        registry.register(
            ConnectorRegistration(
                connector_type=conn_type,
                factory=factory,
                default_selector_path=pkg_dir / "selectors.yaml",
                default_contract_path=pkg_dir / "contract.yaml",
            )
        )
    return registry
