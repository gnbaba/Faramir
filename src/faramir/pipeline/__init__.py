from __future__ import annotations

from faramir.pipeline.deduplicator import TwoStageDeduplicator
from faramir.pipeline.differ import ChangeDiffer, diff_mentions
from faramir.pipeline.normalizer import (
    MentionNormalizer,
    canonicalize_url,
    compute_content_hash,
    compute_simhash,
    hamming_distance,
    normalize_text,
)
from faramir.pipeline.orchestrator import PipelineOrchestrator
from faramir.pipeline.tagger import (
    RuleBasedTagger,
    TagRule,
    matches_keyword,
    matches_source_keywords,
)

__all__ = [
    "ChangeDiffer",
    "MentionNormalizer",
    "PipelineOrchestrator",
    "RuleBasedTagger",
    "TagRule",
    "TwoStageDeduplicator",
    "canonicalize_url",
    "compute_content_hash",
    "compute_simhash",
    "diff_mentions",
    "hamming_distance",
    "matches_keyword",
    "matches_source_keywords",
    "normalize_text",
]
