from __future__ import annotations

import ast
from pathlib import Path

import pytest

from faramir.domain import (
    LLM_PROVIDER_PRESETS,
    ModelTier,
    classify_llm_model,
    detect_provider_preset,
    get_provider_preset,
    rank_llm_models,
)

_REPO_ROOT = Path(__file__).resolve().parents[2]


@pytest.mark.parametrize(
    ("raw_url", "expected_key"),
    [
        ("https://integrate.api.nvidia.com/v1", "nvidia"),
        ("https://integrate.api.nvidia.com/v1/", "nvidia"),
        ("https://INTEGRATE.API.NVIDIA.COM/v1/chat/completions/", "nvidia"),
        ("https://openrouter.ai/api/v1", "openrouter"),
        ("https://api.openai.com/v1/chat/completions", "openai"),
        ("https://api.groq.com/openai/v1/", "groq"),
        ("https://api.deepseek.com/", "deepseek"),
        ("https://generativelanguage.googleapis.com/v1beta/openai", "gemini"),
        ("https://generativelanguage.googleapis.com/v1beta/openai/", "gemini"),
        ("http://localhost:11434/v1/", "ollama"),
        ("http://127.0.0.1:8080/v1", "custom"),
        ("https://my-private-gateway.example/v1", "custom"),
        ("", "custom"),
        ("   ", "custom"),
    ],
)
def test_detect_provider_preset_normalization(raw_url: str, expected_key: str) -> None:
    assert detect_provider_preset(raw_url) == expected_key


def test_provider_presets_catalog_order_and_lookup() -> None:
    keys = [p.key for p in LLM_PROVIDER_PRESETS]
    assert keys == [
        "nvidia",
        "openrouter",
        "openai",
        "groq",
        "deepseek",
        "gemini",
        "ollama",
        "custom",
    ]
    ollama = get_provider_preset("ollama")
    assert ollama is not None
    assert ollama.requires_api_key is False
    assert get_provider_preset("nonexistent") is None


@pytest.mark.parametrize(
    ("model_id", "expected_tier"),
    [
        # AVOID takes precedence over SUGGESTED / CAUTION
        ("openai/gpt-4o-mini-audio-preview", ModelTier.AVOID),
        ("meta/llama-guard-3-8b", ModelTier.AVOID),
        ("openai/whisper-large-v3", ModelTier.AVOID),
        ("BAAI/bge-large-en-v1.5", ModelTier.AVOID),
        ("intfloat/e5-mistral-7b-instruct", ModelTier.AVOID),
        ("openai/tts-1-hd", ModelTier.AVOID),
        ("text-embedding-3-small", ModelTier.AVOID),
        # CAUTION takes precedence over SUGGESTED
        ("qwen/qwen3-235b-a22b-thinking", ModelTier.CAUTION),
        ("nvidia/nemotron-3.5-lightning-30b-a3b", ModelTier.CAUTION),
        ("deepseek/deepseek-r1", ModelTier.CAUTION),
        ("deepseek-reasoner", ModelTier.CAUTION),
        ("openai/o3-mini", ModelTier.CAUTION),
        ("openai/o1", ModelTier.CAUTION),
        ("openai/o4-mini", ModelTier.CAUTION),
        ("qwen/qwq-32b", ModelTier.CAUTION),
        # SUGGESTED fast JSON-friendly chat models
        ("gpt-4o-mini", ModelTier.SUGGESTED),
        ("gpt-4.1-nano", ModelTier.SUGGESTED),
        ("gemini-2.5-flash", ModelTier.SUGGESTED),
        ("anthropic/claude-3.5-haiku", ModelTier.SUGGESTED),
        ("deepseek/deepseek-chat", ModelTier.SUGGESTED),
        ("meta-llama/llama-3.3-70b-instruct", ModelTier.SUGGESTED),
        ("qwen/qwen2.5-72b-instruct", ModelTier.SUGGESTED),
        ("mistralai/mistral-small-3.1-24b-instruct", ModelTier.SUGGESTED),
        ("google/gemma-3-27b-it", ModelTier.SUGGESTED),
        # Boundary false-positive checks: must NOT be flagged CAUTION or AVOID
        ("my-model-20240101", ModelTier.STANDARD),
        ("pro1-chat", ModelTier.STANDARD),
        ("model-v1r1", ModelTier.STANDARD),
        ("custom-bge2-chat", ModelTier.STANDARD),
        ("fast-matte5-chat", ModelTier.STANDARD),
        ("watts-chat-v2", ModelTier.STANDARD),
    ],
)
def test_classify_llm_model_precedence_and_boundary_safety(
    model_id: str,
    expected_tier: ModelTier,
) -> None:
    rec = classify_llm_model(model_id)
    assert rec.model_id == model_id
    assert rec.tier == expected_tier
    if expected_tier == ModelTier.CAUTION:
        assert "Max Tokens" in rec.reason or "Disable Thinking" in rec.reason
    elif expected_tier == ModelTier.SUGGESTED:
        assert rec.reason != ""
    elif expected_tier == ModelTier.STANDARD:
        assert rec.reason == ""


def test_rank_llm_models_deduplicates_and_orders_by_tier_then_name() -> None:
    ranked = rank_llm_models(
        [
            "openai/tts-1",
            "deepseek/deepseek-r1",
            "gpt-4o-mini",
            "  gpt-4o-mini  ",
            "",
            "   ",
            "acme/custom-chat",
            "gemini-2.5-flash",
        ]
    )
    assert [r.model_id for r in ranked] == [
        "gemini-2.5-flash",
        "gpt-4o-mini",
        "acme/custom-chat",
        "deepseek/deepseek-r1",
        "openai/tts-1",
    ]
    assert [r.tier for r in ranked] == [
        ModelTier.SUGGESTED,
        ModelTier.SUGGESTED,
        ModelTier.STANDARD,
        ModelTier.CAUTION,
        ModelTier.AVOID,
    ]


def test_domain_llm_catalog_has_zero_io_or_ui_imports() -> None:
    source_path = _REPO_ROOT / "src" / "faramir" / "domain" / "llm_catalog.py"
    tree = ast.parse(source_path.read_text(encoding="utf-8"))
    forbidden_roots = {"httpx", "textual", "rich", "faramir"}
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                root = alias.name.split(".")[0]
                assert root not in forbidden_roots, f"Forbidden import: {alias.name}"
        elif isinstance(node, ast.ImportFrom) and node.module:
            root = node.module.split(".")[0]
            assert root not in forbidden_roots, f"Forbidden import: {node.module}"
