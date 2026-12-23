from __future__ import annotations

from collections.abc import Callable, Mapping
from typing import Protocol, runtime_checkable

from faramir.domain.cancellation import CancellationToken
from faramir.domain.models import RawDocument
from faramir.domain.selectors import LoadMoreSpec


@runtime_checkable
class BrowserRenderer(Protocol):
    """Synchronous optional headless browser renderer for JS-rendered pages."""

    def render(
        self,
        url: str,
        *,
        user_agent: str,
        headers: Mapping[str, str] | None = None,
        cancel_token: CancellationToken | None = None,
        is_url_allowed: Callable[[str], bool] | None = None,
        load_more: LoadMoreSpec | None = None,
        capture_json_responses: bool = False,
    ) -> RawDocument:
        """Render url in a headless browser and return a RawDocument."""
        ...
