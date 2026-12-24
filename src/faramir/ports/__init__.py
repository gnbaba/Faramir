from __future__ import annotations

from faramir.ports.browser import BrowserRenderer
from faramir.ports.connectors import Connector, Parser
from faramir.ports.fetching import Fetcher, HttpCache, RateLimiter, RobotsPolicy
from faramir.ports.healing import SelectorRepairer, StructuralSelectorSynthesizer
from faramir.ports.memory import SiteMemoryStore
from faramir.ports.processing import Deduplicator, Exporter, Normalizer, Tagger
from faramir.ports.quality import AlertSink, ContractValidator
from faramir.ports.repositories import (
    ChangeEventRepository,
    CheckpointRepository,
    MentionRepository,
    QuarantineRepository,
    RunRepository,
    SelectorRepository,
)

__all__ = [
    "AlertSink",
    "BrowserRenderer",
    "ChangeEventRepository",
    "CheckpointRepository",
    "Connector",
    "ContractValidator",
    "Deduplicator",
    "Exporter",
    "Fetcher",
    "HttpCache",
    "MentionRepository",
    "Normalizer",
    "Parser",
    "QuarantineRepository",
    "RateLimiter",
    "RobotsPolicy",
    "RunRepository",
    "SelectorRepairer",
    "SelectorRepository",
    "SiteMemoryStore",
    "StructuralSelectorSynthesizer",
    "Tagger",
]
