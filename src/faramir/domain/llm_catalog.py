from __future__ import annotations

import re
from collections.abc import Sequence
from dataclasses import dataclass
from enum import StrEnum


@dataclass(frozen=True)
class LlmProviderPreset:
    """Built-in OpenAI-compatible BYOK provider preset."""

    key: str
    label: str
    base_url: str
    requires_api_key: bool = True


LLM_PROVIDER_PRESETS: tuple[LlmProviderPreset, ...] = (
    LlmProviderPreset(
        key="nvidia",
        label="NVIDIA NIM",
        base_url="https://integrate.api.nvidia.com/v1",
        requires_api_key=True,
    ),
    LlmProviderPreset(
        key="openrouter",
        label="OpenRouter",
        base_url="https://openrouter.ai/api/v1",
        requires_api_key=True,
    ),
    LlmProviderPreset(
        key="openai",
        label="OpenAI",
        base_url="https://api.openai.com/v1",
        requires_api_key=True,
    ),
    LlmProviderPreset(
        key="groq",
        label="Groq",
        base_url="https://api.groq.com/openai/v1",
        requires_api_key=True,
    ),
    LlmProviderPreset(
        key="deepseek",
        label="DeepSeek",
        base_url="https://api.deepseek.com",
        requires_api_key=True,
    ),
    LlmProviderPreset(
        key="gemini",
        label="Gemini (OpenAI-compat)",
        base_url="https://generativelanguage.googleapis.com/v1beta/openai/",
        requires_api_key=True,
    ),
    LlmProviderPreset(
        key="ollama",
        label="Ollama (Local)",
        base_url="http://localhost:11434/v1",
        requires_api_key=False,
    ),
    LlmProviderPreset(
        key="custom",
        label="Custom",
        base_url="",
        requires_api_key=False,
    ),
)

_PRESETS_BY_KEY: dict[str, LlmProviderPreset] = {p.key: p for p in LLM_PROVIDER_PRESETS}


def normalize_provider_base_url(base_url: str) -> str:
    """Normalize a provider base URL for preset matching."""
    return base_url.strip().rstrip("/").lower().removesuffix("/chat/completions").rstrip("/")


_PRESET_KEY_BY_URL: dict[str, str] = {
    normalize_provider_base_url(p.base_url): p.key
    for p in LLM_PROVIDER_PRESETS
    if p.base_url
}


def get_provider_preset(key: str) -> LlmProviderPreset | None:
    """Return the built-in preset for key, or None if unknown."""
    return _PRESETS_BY_KEY.get(key)


def detect_provider_preset(base_url: str) -> str:
    """Return the matching provider preset key for base_url, or 'custom'."""
    normalized = normalize_provider_base_url(base_url)
    if not normalized:
        return "custom"
    return _PRESET_KEY_BY_URL.get(normalized, "custom")


class ModelTier(StrEnum):
    """Advisory suitability tier for JSON selector drafting and repair."""

    SUGGESTED = "suggested"
    STANDARD = "standard"
    CAUTION = "caution"
    AVOID = "avoid"

    @property
    def sort_rank(self) -> int:
        return _TIER_SORT_RANK[self]


_TIER_SORT_RANK: dict[ModelTier, int] = {
    ModelTier.SUGGESTED: 0,
    ModelTier.STANDARD: 1,
    ModelTier.CAUTION: 2,
    ModelTier.AVOID: 3,
}


@dataclass(frozen=True)
class ModelRecommendation:
    """Advisory classification for a discovered LLM model identifier."""

    model_id: str
    tier: ModelTier
    reason: str


_AVOID_SUBSTRINGS: tuple[str, ...] = (
    "embed",
    "rerank",
    "whisper",
    "dall-e",
    "flux",
    "moderation",
    "guard",
    "transcribe",
    "audio",
    "realtime",
    "sora",
    "veo",
    "imagen",
    "speech",
    "ocr",
)
_AVOID_BOUNDARY_RE = re.compile(r"(?:^|[/\-_:.])(?:tts|bge|e5)(?:$|[/\-_:.])", re.IGNORECASE)

_CAUTION_SUBSTRINGS: tuple[str, ...] = (
    "nemotron",
    "reasoner",
    "qwq",
    "thinking",
)
_CAUTION_BOUNDARY_RE = re.compile(
    r"(?:^|[/\-_:.])(?:o1|o3|o4|r1)(?:$|[/\-_:.])",
    re.IGNORECASE,
)

_SUGGESTED_SUBSTRINGS: tuple[str, ...] = (
    "gpt-4o-mini",
    "gpt-4.1-mini",
    "gpt-4.1-nano",
    "flash",
    "haiku",
    "deepseek-chat",
    "llama-3",
    "llama3",
    "qwen",
    "mistral-small",
    "gemma-3",
    "gemma3",
)

_AVOID_REASON = "Non-chat / non-JSON model — not suited for selector drafting"
_CAUTION_REASON = "Reasoning model — consider higher Max Tokens or Disable Thinking"
_SUGGESTED_REASON = "Fast JSON-friendly model for selector drafting"


def classify_llm_model(model_id: str) -> ModelRecommendation:
    """Return an advisory suitability classification for model_id.

    Precedence is strictly AVOID -> CAUTION -> SUGGESTED -> STANDARD.
    """
    cleaned = model_id.strip()
    lowered = cleaned.lower()

    if any(tok in lowered for tok in _AVOID_SUBSTRINGS) or _AVOID_BOUNDARY_RE.search(cleaned):
        return ModelRecommendation(model_id=cleaned, tier=ModelTier.AVOID, reason=_AVOID_REASON)

    if any(tok in lowered for tok in _CAUTION_SUBSTRINGS) or _CAUTION_BOUNDARY_RE.search(cleaned):
        return ModelRecommendation(model_id=cleaned, tier=ModelTier.CAUTION, reason=_CAUTION_REASON)

    if any(tok in lowered for tok in _SUGGESTED_SUBSTRINGS):
        return ModelRecommendation(
            model_id=cleaned,
            tier=ModelTier.SUGGESTED,
            reason=_SUGGESTED_REASON,
        )

    return ModelRecommendation(model_id=cleaned, tier=ModelTier.STANDARD, reason="")


def rank_llm_models(model_ids: Sequence[str]) -> tuple[ModelRecommendation, ...]:
    """Deduplicate, classify, and deterministically rank discovered model IDs."""
    seen: set[str] = set()
    recs: list[ModelRecommendation] = []
    for raw_id in model_ids:
        cleaned = raw_id.strip()
        if not cleaned or cleaned in seen:
            continue
        seen.add(cleaned)
        recs.append(classify_llm_model(cleaned))
    recs.sort(key=lambda rec: (rec.tier.sort_rank, rec.model_id.lower()))
    return tuple(recs)
