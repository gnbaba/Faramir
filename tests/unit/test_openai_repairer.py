from __future__ import annotations

import json
import logging
from typing import Any
from uuid import uuid4

import httpx
import pytest
import yaml

from faramir.domain.contracts import MAX_DOM_SNIPPET_BYTES, ContractViolation
from faramir.domain.enums import SelectorOrigin
from faramir.domain.healing import FailureReport
from faramir.domain.selectors import SelectorConfig
from faramir.infrastructure.config import parse_selector_yaml
from faramir.infrastructure.llm import OpenAICompatibleRepairer
from faramir.ports.healing import SelectorRepairer

CURRENT_YAML = (
    "version: '1.0.0'\n"
    "connector_type: static_html\n"
    "engine: parsel_html\n"
    "tier: 2\n"
    "item_selector: 'css:article.broken'\n"
    "fields:\n"
    "  external_id:\n"
    "    expr:\n"
    "      - 'css:article::attr(data-id)'\n"
    "    required: true\n"
    "  body:\n"
    "    expr:\n"
    "      - 'css:p.body::text'\n"
    "    required: true\n"
)

PROPOSED_YAML = (
    "version: '1.0.1'\n"
    "connector_type: static_html\n"
    "engine: parsel_html\n"
    "tier: 2\n"
    "item_selector: 'css:article.card-v2'\n"
    "fields:\n"
    "  external_id:\n"
    "    expr:\n"
    "      - 'css:article::attr(data-id)'\n"
    "    required: true\n"
    "  body:\n"
    "    expr:\n"
    "      - 'css:p.body-v2::text'\n"
    "    required: true\n"
)


def _current_spec() -> SelectorConfig:
    return parse_selector_yaml(CURRENT_YAML)


def _report(
    *,
    dom_snippet: str | None = "<article class='card-v2'>hello</article>",
) -> FailureReport:
    return FailureReport(
        source_id="docs-board",
        run_id=uuid4(),
        selector_version="1.0.0+12345678",
        attempt_number=1,
        violations=(ContractViolation(rule_name="zero_items", message="Expected >= 1 item"),),
        source_url="https://example.com/board",
        content_type="text/html",
        dom_snippet=dom_snippet,
    )


def _chat_response(content: Any) -> httpx.Response:
    return httpx.Response(
        200,
        json={"choices": [{"message": {"role": "assistant", "content": content}}]},
    )


def test_protocol_compliance_and_init_validation() -> None:
    client = httpx.Client(transport=httpx.MockTransport(lambda req: httpx.Response(200)))
    repairer = OpenAICompatibleRepairer(
        base_url="https://api.example.com/v1",
        model="gpt-4o-mini",
        client=client,
        api_key="sk-test",
    )
    assert isinstance(repairer, SelectorRepairer)

    with pytest.raises(ValueError):
        OpenAICompatibleRepairer("ftp://api.example.com/v1", "m", client)
    with pytest.raises(ValueError, match="username or password"):
        OpenAICompatibleRepairer("https://user:secret@api.example.com/v1", "m", client)
    with pytest.raises(ValueError, match="model"):
        OpenAICompatibleRepairer("https://api.example.com/v1", "   ", client)
    with pytest.raises(ValueError, match="max_tokens"):
        OpenAICompatibleRepairer("https://api.example.com/v1", "m", client, max_tokens=0)
    with pytest.raises(ValueError, match="temperature"):
        OpenAICompatibleRepairer("https://api.example.com/v1", "m", client, temperature=2.5)
    with pytest.raises(ValueError, match="temperature"):
        OpenAICompatibleRepairer("https://api.example.com/v1", "m", client, temperature=-0.1)
    with pytest.raises(ValueError, match="timeout_seconds"):
        OpenAICompatibleRepairer("https://api.example.com/v1", "m", client, timeout_seconds=0.0)
    with pytest.raises(ValueError, match="reasoning_effort"):
        OpenAICompatibleRepairer("https://api.example.com/v1", "m", client, reasoning_effort="")
    with pytest.raises(ValueError, match="reasoning_effort"):
        OpenAICompatibleRepairer("https://api.example.com/v1", "m", client, reasoning_effort="   ")


@pytest.mark.parametrize(
    ("base_url", "expected_url"),
    [
        ("https://api.example.com/v1", "https://api.example.com/v1/chat/completions"),
        ("https://api.example.com/v1/", "https://api.example.com/v1/chat/completions"),
        (
            "https://api.example.com/v1/chat/completions",
            "https://api.example.com/v1/chat/completions",
        ),
        (
            "http://localhost:11434/v1/chat/completions/",
            "http://localhost:11434/v1/chat/completions",
        ),
    ],
)
def test_endpoint_normalization_avoids_double_chat_completions(
    base_url: str,
    expected_url: str,
) -> None:
    seen_urls: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen_urls.append(str(request.url))
        return _chat_response(
            json.dumps({"proposed_yaml": PROPOSED_YAML, "rationale": "Updated selectors"})
        )

    client = httpx.Client(transport=httpx.MockTransport(handler))
    repairer = OpenAICompatibleRepairer(base_url=base_url, model="qwen2.5", client=client)

    proposal = repairer.propose_repair(_report(), _current_spec())

    assert proposal is not None
    assert seen_urls == [expected_url]


def test_request_payload_yaml_auth_header_timeout_and_dom_truncation() -> None:
    captured: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        captured.append(request)
        return _chat_response(
            json.dumps({"proposed_yaml": PROPOSED_YAML, "rationale": "Fixed selector"})
        )

    client = httpx.Client(transport=httpx.MockTransport(handler))
    with_key = OpenAICompatibleRepairer(
        base_url="https://api.example.com/v1",
        model="gpt-4o-mini",
        client=client,
        api_key="sk-live-secret-123",
        timeout_seconds=12.5,
    )
    oversized_report = FailureReport.model_construct(
        source_id="docs-board",
        run_id=uuid4(),
        selector_version="1.0.0+12345678",
        attempt_number=1,
        violations=(ContractViolation(rule_name="zero_items", message="0 items"),),
        source_url="https://example.com/board",
        content_type="text/html",
        dom_snippet="x" * (MAX_DOM_SNIPPET_BYTES + 2048),
        error_summary=None,
    )

    proposal = with_key.propose_repair(oversized_report, _current_spec())
    assert proposal is not None
    assert proposal.origin == SelectorOrigin.SELF_HEAL_LLM
    assert proposal.proposed_spec.item_selector == "css:article.card-v2"

    req = captured[0]
    assert req.headers["authorization"] == "Bearer sk-live-secret-123"
    timeout_ext = req.extensions["timeout"]
    assert timeout_ext["read"] == 12.5
    body = json.loads(req.content.decode("utf-8"))
    assert body["model"] == "gpt-4o-mini"
    system_msg = body["messages"][0]["content"]
    user_msg = body["messages"][1]["content"]
    assert "untrusted" in system_msg.lower()
    assert "css:" in system_msg and "xpath:" in system_msg and "json:" in system_msg
    assert "backward compatibility" in system_msg.lower()
    assert "comma union" in system_msg.lower()
    assert "'expr' list" in system_msg

    # Verify current_spec is serialized as valid YAML inside user prompt
    yaml_start = user_msg.index("```yaml\n") + len("```yaml\n")
    yaml_end = user_msg.index("```", yaml_start)
    sent_yaml = user_msg[yaml_start:yaml_end]
    parsed_sent = yaml.safe_load(sent_yaml)
    assert parsed_sent["item_selector"] == "css:article.broken"
    assert parse_selector_yaml(sent_yaml) == _current_spec()

    # Verify oversized DOM snippet was truncated defensively
    dom_start = user_msg.index("<untrusted_dom_snippet>\n") + len("<untrusted_dom_snippet>\n")
    dom_end = user_msg.index("\n</untrusted_dom_snippet>", dom_start)
    assert len(user_msg[dom_start:dom_end].encode("utf-8")) == MAX_DOM_SNIPPET_BYTES

    # Ollama/local mode without api_key omits Authorization header
    no_key = OpenAICompatibleRepairer(
        base_url="http://localhost:11434/v1",
        model="llama3.2",
        client=client,
        api_key=None,
    )
    assert no_key.propose_repair(_report(), _current_spec()) is not None
    assert "authorization" not in captured[1].headers


@pytest.mark.parametrize(
    "content",
    [
        json.dumps({"proposed_yaml": PROPOSED_YAML, "rationale": "Plain JSON"}),
        f"```json\n{json.dumps({'proposed_yaml': PROPOSED_YAML, 'rationale': 'Fenced JSON'})}\n```",
        (
            "Sure! Here is the repaired selector config:\n\n"
            f"```json\n{json.dumps({'proposed_yaml': PROPOSED_YAML, 'rationale': 'Chatty'})}\n```\n"
            "Let me know if you want anything else!"
        ),
        (
            "Analysis complete: "
            f"{json.dumps({'proposed_yaml': PROPOSED_YAML, 'rationale': 'Raw prose'})} "
            "Done."
        ),
        json.dumps(
            {
                "proposed_yaml": f"```yaml\n{PROPOSED_YAML}```",
                "rationale": "Inner fenced YAML",
            }
        ),
    ],
)
def test_parses_plain_fenced_chatty_prose_and_inner_fenced_responses(content: str) -> None:
    client = httpx.Client(transport=httpx.MockTransport(lambda req: _chat_response(content)))
    repairer = OpenAICompatibleRepairer(
        base_url="https://api.example.com/v1",
        model="qwen2.5",
        client=client,
    )

    proposal = repairer.propose_repair(_report(), _current_spec())

    assert proposal is not None
    assert proposal.proposed_spec.item_selector == "css:article.card-v2"
    assert not proposal.proposed_yaml.startswith("```")
    assert proposal.rationale


@pytest.mark.parametrize(
    "response_or_exc",
    [
        _chat_response(json.dumps({"proposed_yaml": 123, "rationale": "bad type"})),
        _chat_response(json.dumps({"proposed_yaml": PROPOSED_YAML, "rationale": ["bad"]})),
        _chat_response(json.dumps(["not-a-dict"])),
        _chat_response(json.dumps({"proposed_yaml": "item_selector: no_prefix", "rationale": "x"})),
        httpx.Response(200, json={"choices": []}),
        _chat_response(None),
        httpx.Response(200, content=b"not-json"),
        httpx.Response(429, json={"error": "rate_limited"}),
        httpx.Response(500, text="server error"),
        httpx.ReadTimeout("timed out"),
    ],
)
def test_error_and_malformed_responses_return_none_and_never_leak_api_key(
    response_or_exc: httpx.Response | Exception,
    caplog: pytest.LogCaptureFixture,
) -> None:
    secret_key = "sk-super-secret-do-not-log-99999"

    def handler(request: httpx.Request) -> httpx.Response:
        if isinstance(response_or_exc, Exception):
            raise response_or_exc
        return response_or_exc

    caplog.set_level(logging.DEBUG)
    client = httpx.Client(transport=httpx.MockTransport(handler))
    repairer = OpenAICompatibleRepairer(
        base_url="https://api.example.com/v1",
        model="gpt-4o-mini",
        client=client,
        api_key=secret_key,
    )

    result = repairer.propose_repair(_report(), _current_spec())

    assert result is None
    assert secret_key not in caplog.text


def test_thinking_model_defaults_reasoning_effort_and_finish_reason_logging(
    caplog: pytest.LogCaptureFixture,
) -> None:
    captured: list[httpx.Request] = []
    secret_key = "sk-thinking-secret-777"

    def handler(request: httpx.Request) -> httpx.Response:
        captured.append(request)
        return _chat_response(
            json.dumps({"proposed_yaml": PROPOSED_YAML, "rationale": "Repaired cleanly"})
        )

    client = httpx.Client(transport=httpx.MockTransport(handler))
    default_repairer = OpenAICompatibleRepairer(
        base_url="https://api.example.com/v1",
        model="gemini-3.8-flash",
        client=client,
        api_key=secret_key,
    )
    assert default_repairer.propose_repair(_report(), _current_spec()) is not None

    default_req = captured[0]
    default_body = json.loads(default_req.content.decode("utf-8"))
    assert default_body["max_tokens"] == 8192
    assert default_req.extensions["timeout"]["read"] == 90.0
    assert "reasoning_effort" not in default_body

    effort_repairer = OpenAICompatibleRepairer(
        base_url="https://api.example.com/v1",
        model="gemini-3.8-flash",
        client=client,
        reasoning_effort="  low  ",
    )
    assert effort_repairer.propose_repair(_report(), _current_spec()) is not None
    effort_body = json.loads(captured[1].content.decode("utf-8"))
    assert effort_body["reasoning_effort"] == "low"

    # finish_reason="length" logged cleanly on both empty and truncated non-JSON content
    for choice_content in (None, "", '{"proposed_yaml": "truncated'):
        caplog.clear()
        caplog.set_level(logging.WARNING)
        trunc_client = httpx.Client(
            transport=httpx.MockTransport(
                lambda _req, c=choice_content: httpx.Response(
                    200,
                    json={
                        "choices": [
                            {
                                "finish_reason": "length",
                                "message": {"role": "assistant", "content": c},
                            }
                        ]
                    },
                )
            )
        )
        trunc_repairer = OpenAICompatibleRepairer(
            base_url="https://api.example.com/v1",
            model="gemini-3.8-flash",
            client=trunc_client,
            api_key=secret_key,
        )
        assert trunc_repairer.propose_repair(_report(), _current_spec()) is None
        assert "finish_reason=length" in caplog.text
        assert secret_key not in caplog.text
