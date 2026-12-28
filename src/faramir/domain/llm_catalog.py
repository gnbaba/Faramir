from __future__ import annotations

import hashlib
import re
from collections.abc import Sequence
from dataclasses import dataclass
from enum import StrEnum
from urllib.parse import quote, quote_plus, urlsplit


@dataclass(frozen=True)
class LlmProviderPreset:
    """Built-in OpenAI-compatible BYOK provider preset."""

    key: str
    label: str
    base_url: str
    requires_api_key: bool = True
    default_model: str = ""


LLM_PROVIDER_PRESETS: tuple[LlmProviderPreset, ...] = (
    LlmProviderPreset(
        key="nvidia",
        label="NVIDIA NIM",
        base_url="https://integrate.api.nvidia.com/v1",
        requires_api_key=True,
        default_model="meta/llama-3.3-70b-instruct",
    ),
    LlmProviderPreset(
        key="openrouter",
        label="OpenRouter",
        base_url="https://openrouter.ai/api/v1",
        requires_api_key=True,
        default_model="openai/gpt-4o-mini",
    ),
    LlmProviderPreset(
        key="openai",
        label="OpenAI",
        base_url="https://api.openai.com/v1",
        requires_api_key=True,
        default_model="gpt-4o-mini",
    ),
    LlmProviderPreset(
        key="groq",
        label="Groq",
        base_url="https://api.groq.com/openai/v1",
        requires_api_key=True,
        default_model="llama-3.3-70b-versatile",
    ),
    LlmProviderPreset(
        key="deepseek",
        label="DeepSeek",
        base_url="https://api.deepseek.com",
        requires_api_key=True,
        default_model="deepseek-chat",
    ),
    LlmProviderPreset(
        key="gemini",
        label="Gemini (OpenAI-compat)",
        base_url="https://generativelanguage.googleapis.com/v1beta/openai/",
        requires_api_key=True,
        default_model="gemini-2.5-flash",
    ),
    LlmProviderPreset(
        key="ollama",
        label="Ollama (Local)",
        base_url="http://localhost:11434/v1",
        requires_api_key=False,
        default_model="llama3.2",
    ),
    LlmProviderPreset(
        key="custom",
        label="Custom",
        base_url="",
        requires_api_key=False,
        default_model="",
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


_LOCAL_PROXY_HOSTS: frozenset[str] = frozenset(
    {"localhost", "127.0.0.1", "::1", "host.docker.internal"}
)
_KEY_PREFIX_PROVIDERS: tuple[tuple[str, str, str], ...] = (
    ("sk-or-v1-", "openrouter.ai", "OpenRouter"),
    ("sk-ant-", "anthropic.com", "Anthropic"),
    ("nvapi-", "nvidia.com", "NVIDIA NIM"),
    ("AIza", "googleapis.com", "Google Gemini"),
    ("gsk_", "groq.com", "Groq"),
    ("xai-", "x.ai", "xAI"),
    ("pplx-", "perplexity.ai", "Perplexity"),
    ("hf_", "huggingface.co", "Hugging Face"),
)
_KNOWN_MAJOR_CLOUD_HOSTS: tuple[str, ...] = (
    "openai.com",
    "openrouter.ai",
    "nvidia.com",
    "googleapis.com",
    "groq.com",
    "anthropic.com",
    "deepseek.com",
    "x.ai",
    "perplexity.ai",
    "huggingface.co",
    "mistral.ai",
    "together.xyz",
    "fireworks.ai",
    "cerebras.ai",
)
_CREDENTIAL_TOKEN_RE = re.compile(
    r"(?i:\bbearer\s+[A-Za-z0-9._~+/=-]+)"
    r"|\b(?:sk-ant-|sk-or-v1-|sk-|nvapi-|ghp_|gho_|AIza|gsk_|xai-|pplx-|csk-|hf_)"
    r"[A-Za-z0-9][A-Za-z0-9._~+/-]{2,}"
)


def mask_api_key(secret: str | None) -> str:
    """Return a safe masked preview of an API key without exposing the secret."""
    if secret is None:
        return "(not set)"
    cleaned = secret.strip()
    if not cleaned:
        return "(not set)"
    if len(cleaned) <= 8:
        return "***"
    prefix_len = min(5, max(2, len(cleaned) - 5))
    return f"{cleaned[:prefix_len]}...{cleaned[-4:]}"


def api_key_fingerprint(secret: str | None) -> str:
    """Return a non-reversible 16-hex SHA-256 fingerprint for key-rotation tracking."""
    if secret is None:
        return ""
    cleaned = secret.strip()
    if not cleaned:
        return ""
    return hashlib.sha256(cleaned.encode("utf-8")).hexdigest()[:16]


def _host_matches_suffix(host: str, suffix: str) -> bool:
    return host == suffix or host.endswith(f".{suffix}")


def detect_key_provider_mismatch(api_key: str, base_url: str) -> str | None:
    """Return a human warning when a known API key prefix conflicts with a major cloud host."""
    cleaned_key = api_key.strip()
    cleaned_url = base_url.strip()
    if not cleaned_key or not cleaned_url:
        return None

    host = (urlsplit(cleaned_url).hostname or "").strip().lower()
    if not host or host in _LOCAL_PROXY_HOSTS:
        return None

    for prefix, expected_suffix, provider_name in _KEY_PREFIX_PROVIDERS:
        if cleaned_key.startswith(prefix):
            if _host_matches_suffix(host, expected_suffix):
                return None
            if any(_host_matches_suffix(host, cloud) for cloud in _KNOWN_MAJOR_CLOUD_HOSTS):
                return (
                    f"API key prefix '{prefix}' belongs to {provider_name} "
                    f"(expected {expected_suffix}), which conflicts with host '{host}'."
                )
            return None
    return None


def scrub_secrets(
    text: str,
    active_secrets: Sequence[str] = (),
    *,
    replacement: str = "[REDACTED]",
) -> str:
    """Scrub exact active secrets (raw + URL-encoded) and common credential token patterns."""
    if not text:
        return text

    scrubbed = text
    variants: set[str] = set()
    for raw_secret in active_secrets:
        cleaned = raw_secret.strip()
        if not cleaned:
            continue
        variants.add(cleaned)
        encoded_safe = quote(cleaned, safe="")
        encoded_plus = quote_plus(cleaned)
        if encoded_safe:
            variants.add(encoded_safe)
        if encoded_plus:
            variants.add(encoded_plus)

    for variant in sorted(variants, key=len, reverse=True):
        if variant in scrubbed:
            scrubbed = scrubbed.replace(variant, replacement)

    return _CREDENTIAL_TOKEN_RE.sub(replacement, scrubbed)
