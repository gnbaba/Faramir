from __future__ import annotations

import ast
import json
import os
import subprocess
import sys
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from pathlib import Path
from uuid import UUID, uuid4

import pytest
import yaml

from faramir.connectors.static_html.parser import StaticHtmlParser
from faramir.domain.cancellation import CancellationToken
from faramir.domain.contracts import (
    ContractViolation,
    DataContract,
    FieldRule,
    VolumeRule,
)
from faramir.domain.enums import (
    ConnectorTier,
    ConnectorType,
    ExpectedFieldType,
    LlmErrorCategory,
    PaginationMode,
    ParserEngine,
    QuarantineStatus,
    SelectorOrigin,
)
from faramir.domain.exceptions import JobCancelledError, LlmPermanentError, LlmTransientError
from faramir.domain.healing import FailureReport, QuarantinedBatch, RepairProposal
from faramir.domain.models import (
    Mention,
    RawDocument,
    RawMention,
    SimHashCandidate,
    SourceConfig,
)
from faramir.domain.schemas import ExtractionPreset, ExtractionSchema
from faramir.domain.selectors import (
    DetailPageSpec,
    FieldSelector,
    PaginationSpec,
    SelectorConfig,
    SelectorVersionRecord,
    build_versioned_id,
    compute_spec_hash,
)
from faramir.harness.fixture_runner import GoldenFixtureRunner
from faramir.harness.validator import DataContractValidator
from faramir.healing import (
    FixtureCaseSpec,
    QuarantineReplayer,
    SelectorMemoryReplayer,
    SelfHealingEngine,
    validate_repair_boundaries,
)
from faramir.healing.memory import verify_candidate_spec
from faramir.infrastructure.config import parse_selector_yaml
from faramir.pipeline.deduplicator import TwoStageDeduplicator
from faramir.pipeline.normalizer import MentionNormalizer
from faramir.pipeline.tagger import RuleBasedTagger, matches_source_keywords

NOW = datetime(2026, 3, 21, 12, 0, tzinfo=UTC)

GOOD_HTML = """
<html><body>
  <article class="card-v2" data-id="post-1">
    <a class="link-v2" href="/posts/1">First title</a>
    <p class="body-v2">Faramir signal body one</p>
  </article>
  <article class="card-v2" data-id="post-2">
    <a class="link-v2" href="/posts/2">Second title</a>
    <p class="body-v2">Other signal body two</p>
  </article>
</body></html>
""".strip()


def _spec_yaml(
    *,
    version: str = "1.0.0",
    item_selector: str = "css:article.card-v2",
    ext_expr: str = "xpath:@data-id",
    url_expr: str = "css:a.link-v2::attr(href)",
    title_expr: str = "css:a.link-v2::text",
    body_expr: str = "css:p.body-v2::text",
    connector_type: str = "static_html",
    tier: int = 2,
    engine: str = "parsel_html",
    pagination_mode: str = "none",
    next_selector: str | None = None,
    max_pages: int = 1,
    body_pattern: str | None = None,
    body_transform: str | None = None,
    extra_comment: str = "",
) -> str:
    body_field: dict[str, object] = {"expr": [body_expr], "required": True}
    if body_transform is not None:
        body_field["transform"] = body_transform
    if body_pattern is not None:
        body_field["pattern"] = body_pattern
    pagination: dict[str, object] = {"mode": pagination_mode, "max_pages": max_pages}
    if next_selector is not None:
        pagination["next_selector"] = next_selector
    payload: dict[str, object] = {
        "version": version,
        "connector_type": connector_type,
        "engine": engine,
        "tier": tier,
        "item_selector": item_selector,
        "fields": {
            "external_id": {"expr": [ext_expr], "required": True},
            "canonical_url": {
                "expr": [url_expr],
                "transform": "resolve_relative_url",
                "required": True,
            },
            "title": {"expr": [title_expr]},
            "body": body_field,
        },
        "pagination": pagination,
    }
    rendered = yaml.safe_dump(payload, sort_keys=False)
    return f"{extra_comment}{rendered}"


def _source(*, require_keyword_match: bool = False, keywords: tuple[str, ...] = ()) -> SourceConfig:
    return SourceConfig(
        source_id="docs-board",
        connector_type=ConnectorType.STATIC_HTML,
        base_url="https://example.com/board",
        keywords=keywords,
        require_keyword_match=require_keyword_match,
    )


def _contract() -> DataContract:
    return DataContract(
        source_id="docs-board",
        field_rules=(
            FieldRule(
                field_name="external_id",
                expected_type=ExpectedFieldType.STR,
                required=True,
                max_null_rate=0.0,
            ),
            FieldRule(
                field_name="canonical_url",
                expected_type=ExpectedFieldType.URL,
                required=True,
                max_null_rate=0.0,
            ),
            FieldRule(
                field_name="body",
                expected_type=ExpectedFieldType.STR,
                required=True,
                max_null_rate=0.0,
            ),
        ),
        volume_rule=VolumeRule(allow_zero_items=False),
    )


def _batch(
    *,
    source_id: str = "docs-board",
    status: QuarantineStatus = QuarantineStatus.PENDING_REVIEW,
    source_url: str | None = "https://example.com/board",
    content_type: str | None = "text/html",
    raw_payload: str | None = GOOD_HTML,
    raw_payload_truncated: bool = False,
    dom_snippet: str | None = GOOD_HTML,
) -> QuarantinedBatch:
    return QuarantinedBatch(
        batch_id=uuid4(),
        run_id=uuid4(),
        source_id=source_id,
        selector_version="1.0.0+aaaaaaaa",
        status=status,
        item_count=0,
        violations=(ContractViolation(rule_name="zero_items", message="Expected >= 1 item"),),
        source_url=source_url,
        content_type=content_type,
        raw_payload=raw_payload,
        raw_payload_truncated=raw_payload_truncated,
        dom_snippet=dom_snippet,
        created_at=NOW,
    )


def _write_fixture(
    tmp_path: Path,
    *,
    name: str = "case1",
    html: str = GOOD_HTML,
    expected_items: list[dict[str, object]] | None = None,
) -> FixtureCaseSpec:
    input_path = tmp_path / f"{name}.html"
    expected_path = tmp_path / f"{name}_expected.json"
    input_path.write_text(html, encoding="utf-8")
    manifest = {
        "source_url": "https://example.com/board",
        "content_type": "text/html",
        "min_expected_items": 2,
        "semantic_fields": ["external_id", "canonical_url", "title", "body"],
        "expected_items": expected_items
        if expected_items is not None
        else [
            {
                "external_id": "post-1",
                "canonical_url": "https://example.com/posts/1",
                "title": "First title",
                "body": "Faramir signal body one",
            },
            {
                "external_id": "post-2",
                "canonical_url": "https://example.com/posts/2",
                "title": "Second title",
                "body": "Other signal body two",
            },
        ],
    }
    expected_path.write_text(json.dumps(manifest), encoding="utf-8")
    return FixtureCaseSpec(name=name, input_path=input_path, expected_path=expected_path)


class FakeSelectorRepo:
    def __init__(self, history: Sequence[SelectorVersionRecord] = ()) -> None:
        self.history: list[SelectorVersionRecord] = list(history)
        self.saved_calls: list[tuple[SelectorVersionRecord, bool]] = []

    def get_active(self, source_id: str) -> SelectorVersionRecord | None:
        return next((r for r in self.history if r.source_id == source_id and r.is_active), None)

    def list_history(self, source_id: str, limit: int = 10) -> Sequence[SelectorVersionRecord]:
        return tuple(r for r in self.history if r.source_id == source_id)[:limit]

    def seed_from_yaml(
        self, record: SelectorVersionRecord, *, force_activate: bool = False
    ) -> SelectorVersionRecord:
        self.history.insert(0, record)
        return record

    def save_version(
        self, record: SelectorVersionRecord, *, activate: bool = False
    ) -> SelectorVersionRecord:
        saved = record.model_copy(update={"is_active": activate})
        self.saved_calls.append((saved, activate))
        self.history.insert(0, saved)
        return saved


class FakeQuarantineRepo:
    def __init__(self) -> None:
        self.resolved: list[tuple[UUID, QuarantineStatus]] = []

    def save_batch(self, batch: QuarantinedBatch) -> None:
        return None

    def list_pending(self, source_id: str | None = None) -> Sequence[QuarantinedBatch]:
        return ()

    def list_by_status(
        self,
        status: QuarantineStatus,
        source_id: str | None = None,
        limit: int = 100,
    ) -> Sequence[QuarantinedBatch]:
        return ()

    def mark_resolved(self, batch_id: UUID, status: QuarantineStatus) -> None:
        self.resolved.append((batch_id, status))

    def count_pending_by_source(self, source_id: str | None = None) -> Mapping[str, int]:
        return {}


class FakeMentionRepo:
    def __init__(self) -> None:
        self.upserted: list[tuple[tuple[Mention, ...], UUID]] = []
        self.find_urls_calls = 0
        self.find_simhashes_calls = 0

    def upsert_batch(self, mentions: Sequence[Mention], run_id: UUID) -> int:
        batch = tuple(mentions)
        self.upserted.append((batch, run_id))
        return len(batch)

    def find_existing_urls(self, urls: Sequence[str]) -> Mapping[str, tuple[str, str]]:
        self.find_urls_calls += 1
        return {}

    def find_recent_simhashes(self, since: datetime) -> Sequence[SimHashCandidate]:
        self.find_simhashes_calls += 1
        return ()

    def list_mentions(
        self,
        *,
        source_id: str | None = None,
        source_ids: Sequence[str] | None = None,
        presets: Sequence[str] | None = None,
        since: datetime | None = None,
        until: datetime | None = None,
        tag: str | None = None,
        tags: Sequence[str] | None = None,
        search: str | None = None,
        limit: int = 10_000,
        offset: int = 0,
    ) -> Sequence[Mention]:
        return ()

    def list_extra_field_keys(
        self, *, source_ids: Sequence[str] | None = None
    ) -> tuple[str, ...]:
        return ()

    def get_by_key(self, source_id: str, external_id: str) -> Mention | None:
        return None

    def find_by_keys(
        self, source_id: str, external_ids: Sequence[str]
    ) -> Mapping[str, Mention]:
        return {}

    def count_by_source(self, source_id: str | None = None) -> Mapping[str, int]:
        return {}


class ScriptedRepairer:
    def __init__(self, proposals: Sequence[RepairProposal | None]) -> None:
        self._proposals = list(proposals)
        self.reports: list[FailureReport] = []
        self.schemas: list[ExtractionSchema | None] = []

    def propose_repair(
        self,
        report: FailureReport,
        current_spec: SelectorConfig,
        *,
        extraction_schema: ExtractionSchema | None = None,
        site_playbook: str | None = None,
    ) -> RepairProposal | None:
        self.reports.append(report)
        self.schemas.append(extraction_schema)
        if not self._proposals:
            return None
        return self._proposals.pop(0)


def _make_engine(
    *,
    selector_repo: FakeSelectorRepo,
    quarantine_repo: FakeQuarantineRepo,
    repairer: ScriptedRepairer | None = None,
    max_attempts: int = 3,
) -> SelfHealingEngine:
    validator = DataContractValidator(clock=lambda: NOW)
    fixture_runner = GoldenFixtureRunner(validator=validator, clock=lambda: NOW)
    memory = SelectorMemoryReplayer(
        selector_repo=selector_repo,
        spec_loader=parse_selector_yaml,
        validator=validator,
        fixture_runner=fixture_runner,
    )
    return SelfHealingEngine(
        selector_repo=selector_repo,
        quarantine_repo=quarantine_repo,
        memory_replayer=memory,
        spec_loader=parse_selector_yaml,
        validator=validator,
        fixture_runner=fixture_runner,
        repairer=repairer,
        max_attempts=max_attempts,
        clock=lambda: NOW,
    )


def test_memory_hit_reactivates_at_zero_cost_and_skips_active(tmp_path: Path) -> None:
    broken_yaml = _spec_yaml(version="2.0.0", item_selector="css:article.old")
    broken_spec = parse_selector_yaml(broken_yaml)
    working_yaml = _spec_yaml(version="1.0.0", item_selector="css:article.card-v2")
    working_spec = parse_selector_yaml(working_yaml)

    active_working_record = SelectorVersionRecord.from_spec(
        source_id="docs-board",
        spec=working_spec,
        spec_yaml=working_yaml,
        created_by=SelectorOrigin.GIT_SEED,
        is_active=True,
        verified_at=NOW,
    )
    historical_working = SelectorVersionRecord.from_spec(
        source_id="docs-board",
        spec=working_spec.model_copy(update={"version": "1.0.1"}),
        spec_yaml=_spec_yaml(version="1.0.1", item_selector="css:article.card-v2"),
        created_by=SelectorOrigin.GIT_SEED,
        is_active=False,
        verified_at=NOW,
    )
    selector_repo = FakeSelectorRepo([active_working_record, historical_working])
    quarantine_repo = FakeQuarantineRepo()
    repairer = ScriptedRepairer([])
    engine = _make_engine(
        selector_repo=selector_repo,
        quarantine_repo=quarantine_repo,
        repairer=repairer,
    )
    batch = _batch()
    fixture = _write_fixture(tmp_path)

    outcome = engine.heal_batch(
        batch=batch,
        parser=StaticHtmlParser(),
        source=_source(),
        current_spec=broken_spec,
        current_spec_yaml=broken_yaml,
        contract=_contract(),
        fixture_cases=(fixture,),
    )

    assert outcome.status == "healed_from_memory"
    assert outcome.attempts_used == 0
    assert outcome.activated_record is not None
    assert outcome.activated_record.version == historical_working.version
    assert outcome.activated_record.created_by == SelectorOrigin.SELF_HEAL_MEMORY
    assert outcome.activated_record.is_active is True
    assert selector_repo.saved_calls[-1][1] is True
    assert quarantine_repo.resolved == [(batch.batch_id, QuarantineStatus.HEALED)]
    assert repairer.reports == []


def test_memory_replay_without_fixtures_blocks_unverified_llm_allows_trusted_seed() -> None:
    broken_yaml = _spec_yaml(version="2.0.0", item_selector="css:article.old")
    broken_spec = parse_selector_yaml(broken_yaml)
    working_yaml_llm = _spec_yaml(version="1.9.0", item_selector="css:article.card-v2")
    working_yaml_git = _spec_yaml(version="1.0.0", item_selector="css:article.card-v2")

    unverified_llm_draft = SelectorVersionRecord.from_spec(
        source_id="docs-board",
        spec=parse_selector_yaml(working_yaml_llm),
        spec_yaml=working_yaml_llm,
        created_by=SelectorOrigin.SELF_HEAL_LLM,
        is_active=False,
        verified_at=None,
    )
    unverified_git_seed = SelectorVersionRecord.from_spec(
        source_id="docs-board",
        spec=parse_selector_yaml(working_yaml_git),
        spec_yaml=working_yaml_git,
        created_by=SelectorOrigin.GIT_SEED,
        is_active=False,
        verified_at=None,
    )

    # Only unverified LLM draft -> strictly blocked when fixture_cases == ()
    repo_llm_only = FakeSelectorRepo([unverified_llm_draft])
    engine_blocked = _make_engine(
        selector_repo=repo_llm_only,
        quarantine_repo=FakeQuarantineRepo(),
        repairer=None,
    )
    miss = engine_blocked.heal_batch(
        batch=_batch(),
        parser=StaticHtmlParser(),
        source=_source(),
        current_spec=broken_spec,
        current_spec_yaml=broken_yaml,
        contract=_contract(),
        fixture_cases=(),
    )
    assert miss.status == "unhealed"
    assert miss.errors == ("memory_miss_no_repairer_configured",)

    # Unverified LLM draft first, trusted git_seed (verified_at=None) second -> skips draft,
    # activates git_seed
    repo_mixed = FakeSelectorRepo([unverified_llm_draft, unverified_git_seed])
    q_repo = FakeQuarantineRepo()
    engine_mixed = _make_engine(
        selector_repo=repo_mixed,
        quarantine_repo=q_repo,
        repairer=None,
    )
    hit = engine_mixed.heal_batch(
        batch=_batch(),
        parser=StaticHtmlParser(),
        source=_source(),
        current_spec=broken_spec,
        current_spec_yaml=broken_yaml,
        contract=_contract(),
        fixture_cases=(),
    )
    assert hit.status == "healed_from_memory"
    assert hit.activated_record is not None
    assert hit.activated_record.spec_hash == unverified_git_seed.spec_hash


def test_bounded_llm_heal_accumulates_feedback_and_activates_on_attempt_3(
    tmp_path: Path,
) -> None:
    broken_yaml = _spec_yaml(version="1.0.0", item_selector="css:article.broken")
    broken_spec = parse_selector_yaml(broken_yaml)

    # Attempt 1: semantically identical (comment/whitespace differs, spec equal)
    noop_yaml = _spec_yaml(
        version="1.0.0",
        item_selector="css:article.broken",
        extra_comment="# whitespace/comment only\n",
    )
    # Attempt 2: tampered pagination.mode + brace-quantifier ReDoS
    tampered_yaml = _spec_yaml(
        version="1.0.1",
        item_selector="css:article.card-v2",
        pagination_mode="next_link",
        next_selector="css:a.next::attr(href)",
    )
    # Attempt 3: valid working fix
    fixed_yaml = _spec_yaml(version="1.0.2", item_selector="css:article.card-v2")

    proposals = [
        RepairProposal(
            source_id="docs-board",
            origin=SelectorOrigin.SELF_HEAL_LLM,
            proposed_spec=parse_selector_yaml(noop_yaml),
            proposed_yaml=noop_yaml,
            rationale="noop",
        ),
        RepairProposal(
            source_id="docs-board",
            origin=SelectorOrigin.SELF_HEAL_LLM,
            proposed_spec=parse_selector_yaml(tampered_yaml),
            proposed_yaml=tampered_yaml,
            rationale="tampered pagination",
        ),
        RepairProposal(
            source_id="docs-board",
            origin=SelectorOrigin.SELF_HEAL_LLM,
            proposed_spec=parse_selector_yaml(fixed_yaml),
            proposed_yaml=fixed_yaml,
            rationale="fixed item_selector",
        ),
    ]
    repairer = ScriptedRepairer(proposals)
    selector_repo = FakeSelectorRepo()
    quarantine_repo = FakeQuarantineRepo()
    engine = _make_engine(
        selector_repo=selector_repo,
        quarantine_repo=quarantine_repo,
        repairer=repairer,
    )
    batch = _batch()
    fixture = _write_fixture(tmp_path)

    outcome = engine.heal_batch(
        batch=batch,
        parser=StaticHtmlParser(),
        source=_source(),
        current_spec=broken_spec,
        current_spec_yaml=broken_yaml,
        contract=_contract(),
        fixture_cases=(fixture,),
    )

    assert outcome.status == "healed_by_llm"
    assert outcome.attempts_used == 3
    assert outcome.activated_record is not None
    assert outcome.activated_record.created_by == SelectorOrigin.SELF_HEAL_LLM
    assert outcome.activated_record.is_active is True
    assert selector_repo.saved_calls[-1][1] is True
    assert quarantine_repo.resolved == [(batch.batch_id, QuarantineStatus.HEALED)]

    assert len(repairer.reports) == 3
    assert [r.attempt_number for r in repairer.reports] == [1, 2, 3]
    assert any("identical" in v.message.lower() for v in repairer.reports[1].violations)
    assert any("pagination.mode" in v.message for v in repairer.reports[2].violations)


def test_validate_repair_boundaries_rejects_tampering_and_redos() -> None:
    base = parse_selector_yaml(_spec_yaml())
    assert validate_repair_boundaries(base, base) is None

    assert (
        validate_repair_boundaries(
            base,
            base.model_copy(update={"connector_type": ConnectorType.HACKER_NEWS}),
        )
        is not None
    )
    assert (
        validate_repair_boundaries(base, base.model_copy(update={"tier": ConnectorTier.API_FEED}))
        is not None
    )
    assert (
        validate_repair_boundaries(
            base, base.model_copy(update={"engine": ParserEngine.JSON_PATH})
        )
        is not None
    )
    assert (
        validate_repair_boundaries(
            base,
            base.model_copy(
                update={
                    "pagination": PaginationSpec(
                        mode=PaginationMode.NEXT_LINK,
                        next_selector="css:a.next::attr(href)",
                        max_pages=1,
                    )
                }
            ),
        )
        is not None
    )
    assert (
        validate_repair_boundaries(
            base,
            base.model_copy(update={"pagination": PaginationSpec(max_pages=2)}),
        )
        is not None
    )

    # Brace-quantifier ReDoS: (a{2,})+
    brace_redos = base.model_copy(
        update={
            "fields": {
                **base.fields,
                "body": FieldSelector(expr=("css:p::text",), pattern=r"(a{2,})+"),
            }
        }
    )
    assert validate_repair_boundaries(base, brace_redos) is not None

    # Invalid regex without regex_group transform (bypasses FieldSelector validator)
    invalid_re = base.model_copy(
        update={
            "fields": {
                **base.fields,
                "body": FieldSelector(expr=("css:p::text",), pattern="[unclosed"),
            }
        }
    )
    assert validate_repair_boundaries(base, invalid_re) is not None

    # Pattern length > 256
    too_long = base.model_copy(
        update={
            "fields": {
                **base.fields,
                "body": FieldSelector(expr=("css:p::text",), pattern="a" * 257),
            }
        }
    )
    assert validate_repair_boundaries(base, too_long) is not None


def test_llm_proposal_without_golden_fixtures_never_auto_activates() -> None:
    broken_yaml = _spec_yaml(version="1.0.0", item_selector="css:article.broken")
    broken_spec = parse_selector_yaml(broken_yaml)
    fixed_yaml = _spec_yaml(version="1.0.1", item_selector="css:article.card-v2")
    repairer = ScriptedRepairer(
        [
            RepairProposal(
                source_id="docs-board",
                origin=SelectorOrigin.SELF_HEAL_LLM,
                proposed_spec=parse_selector_yaml(fixed_yaml),
                proposed_yaml=fixed_yaml,
                rationale="fixed selector",
            )
        ]
    )
    selector_repo = FakeSelectorRepo()
    quarantine_repo = FakeQuarantineRepo()
    engine = _make_engine(
        selector_repo=selector_repo,
        quarantine_repo=quarantine_repo,
        repairer=repairer,
    )

    outcome = engine.heal_batch(
        batch=_batch(),
        parser=StaticHtmlParser(),
        source=_source(),
        current_spec=broken_spec,
        current_spec_yaml=broken_yaml,
        contract=_contract(),
        fixture_cases=(),
    )

    assert outcome.status == "needs_human_review"
    assert outcome.attempts_used == 1
    assert outcome.activated_record is None
    assert outcome.draft_record is not None
    assert outcome.draft_record.is_active is False
    assert outcome.draft_record.verified_at is None
    assert selector_repo.saved_calls[-1][1] is False
    assert quarantine_repo.resolved == []
    assert "no_golden_fixtures_configured" in outcome.errors


def test_case_b_fixture_failure_feedback_and_fewest_error_tie_break(tmp_path: Path) -> None:
    broken_yaml = _spec_yaml(version="1.0.0", item_selector="css:article.broken")
    broken_spec = parse_selector_yaml(broken_yaml)

    # Attempt 1: passes quarantine, fails fixture on BOTH title and body (4 errors across 2 items)
    yaml_1 = _spec_yaml(
        version="1.0.1",
        item_selector="css:article.card-v2",
        title_expr="css:p.body-v2::text",
        body_expr="css:a.link-v2::text",
    )
    # Attempt 2: passes quarantine, fails fixture ONLY on title (2 errors across 2 items)
    yaml_2 = _spec_yaml(
        version="1.0.2",
        item_selector="css:article.card-v2",
        title_expr="css:p.body-v2::text",
        body_expr="css:p.body-v2::text",
    )
    # Attempt 3: ties Attempt 2 with 2 errors -> Attempt 2 must win deterministically
    yaml_3 = _spec_yaml(
        version="1.0.3",
        item_selector="css:article.card-v2",
        title_expr="css:p.body-v2::text",
        body_expr="css:p.body-v2::text",
    )

    proposals = [
        RepairProposal(
            source_id="docs-board",
            origin=SelectorOrigin.SELF_HEAL_LLM,
            proposed_spec=parse_selector_yaml(y),
            proposed_yaml=y,
            rationale="candidate",
        )
        for y in (yaml_1, yaml_2, yaml_3)
    ]
    repairer = ScriptedRepairer(proposals)
    selector_repo = FakeSelectorRepo()
    quarantine_repo = FakeQuarantineRepo()
    engine = _make_engine(
        selector_repo=selector_repo,
        quarantine_repo=quarantine_repo,
        repairer=repairer,
    )
    fixture = _write_fixture(tmp_path)

    outcome = engine.heal_batch(
        batch=_batch(),
        parser=StaticHtmlParser(),
        source=_source(),
        current_spec=broken_spec,
        current_spec_yaml=broken_yaml,
        contract=_contract(),
        fixture_cases=(fixture,),
    )

    assert outcome.status == "needs_human_review"
    assert outcome.attempts_used == 3
    assert outcome.draft_record is not None
    assert outcome.draft_record.spec_hash == compute_spec_hash(yaml_2)
    assert outcome.draft_record.is_active is False
    assert selector_repo.saved_calls[-1][1] is False
    assert quarantine_repo.resolved == []
    # Attempt 2 received explicit golden fixture failure feedback from Attempt 1
    golden_msgs = [
        v.message for v in repairer.reports[1].violations if v.rule_name == "golden_fixture_failed"
    ]
    assert len(golden_msgs) == 1
    assert "fixture[case1]" in golden_msgs[0]
    assert "legacy golden fixtures failed" in golden_msgs[0].lower()
    assert "keep previous selectors alongside new ones" in golden_msgs[0].lower()


def test_precondition_status_and_truncation_guards() -> None:
    broken_yaml = _spec_yaml(version="1.0.0", item_selector="css:article.broken")
    broken_spec = parse_selector_yaml(broken_yaml)
    fixed_yaml = _spec_yaml(version="1.0.1", item_selector="css:article.card-v2")
    repairer = ScriptedRepairer(
        [
            RepairProposal(
                source_id="docs-board",
                origin=SelectorOrigin.SELF_HEAL_LLM,
                proposed_spec=parse_selector_yaml(fixed_yaml),
                proposed_yaml=fixed_yaml,
                rationale="fix html",
            )
        ]
    )
    engine = _make_engine(
        selector_repo=FakeSelectorRepo(),
        quarantine_repo=FakeQuarantineRepo(),
        repairer=repairer,
    )

    # Source mismatch raises ValueError
    with pytest.raises(ValueError, match="source_id"):
        engine.heal_batch(
            batch=_batch(source_id="other-src"),
            parser=StaticHtmlParser(),
            source=_source(),
            current_spec=broken_spec,
            current_spec_yaml=broken_yaml,
            contract=_contract(),
        )

    # Non-pending statuses return skipped
    for status in (
        QuarantineStatus.HEALED,
        QuarantineStatus.REPLAYED,
        QuarantineStatus.DISCARDED,
    ):
        res = engine.heal_batch(
            batch=_batch(status=status),
            parser=StaticHtmlParser(),
            source=_source(),
            current_spec=broken_spec,
            current_spec_yaml=broken_yaml,
            contract=_contract(),
        )
        assert res.status == "skipped"
        assert res.errors == (f"invalid_batch_status:{status.value}",)

    # Malformed URL returns skipped
    bad_url_res = engine.heal_batch(
        batch=_batch(source_url="not-a-url"),
        parser=StaticHtmlParser(),
        source=_source(),
        current_spec=broken_spec,
        current_spec_yaml=broken_yaml,
        contract=_contract(),
    )
    assert bad_url_res.status == "skipped"
    assert bad_url_res.errors == ("missing_or_invalid_payload_or_source_url",)

    # Truncated JSON/XML returns skipped with 0 LLM calls
    json_yaml = _spec_yaml(
        connector_type="discourse",
        tier=1,
        engine="json_path",
        item_selector="json:$.items",
        ext_expr="json:$.id",
        url_expr="json:$.url",
        title_expr="json:$.title",
        body_expr="json:$.body",
    )
    json_res = engine.heal_batch(
        batch=_batch(
            content_type="application/json",
            raw_payload='{"items": [',
            raw_payload_truncated=True,
        ),
        parser=StaticHtmlParser(),
        source=_source(),
        current_spec=parse_selector_yaml(json_yaml),
        current_spec_yaml=json_yaml,
        contract=_contract(),
    )
    assert json_res.status == "skipped"
    assert json_res.errors == ("truncated_structured_payload",)
    assert repairer.reports == []

    # Truncated HTML still attempts healing
    html_res = engine.heal_batch(
        batch=_batch(
            content_type="text/html",
            raw_payload=GOOD_HTML,
            raw_payload_truncated=True,
        ),
        parser=StaticHtmlParser(),
        source=_source(),
        current_spec=broken_spec,
        current_spec_yaml=broken_yaml,
        contract=_contract(),
        fixture_cases=(),
    )
    assert html_res.status == "needs_human_review"
    assert len(repairer.reports) == 1

    with pytest.raises(ValueError, match="max_attempts"):
        _make_engine(
            selector_repo=FakeSelectorRepo(),
            quarantine_repo=FakeQuarantineRepo(),
            max_attempts=4,
        )


def test_quarantine_replayer_guards_stamping_and_persistence() -> None:
    spec_yaml = _spec_yaml(version="2.0.0", item_selector="css:article.card-v2")
    spec = parse_selector_yaml(spec_yaml)
    active_version = build_versioned_id(spec.version, compute_spec_hash(spec_yaml))

    mention_repo = FakeMentionRepo()
    quarantine_repo = FakeQuarantineRepo()
    replayer = QuarantineReplayer(
        mention_repo=mention_repo,
        quarantine_repo=quarantine_repo,
        validator=DataContractValidator(clock=lambda: NOW),
        normalizer=MentionNormalizer(),
        deduplicator=TwoStageDeduplicator(),
        tagger=RuleBasedTagger(),
        keyword_matcher=matches_source_keywords,
        clock=lambda: NOW,
    )

    # Source mismatch raises ValueError
    with pytest.raises(ValueError, match="source_id"):
        replayer.replay_batch(
            batch=_batch(source_id="other-src"),
            parser=StaticHtmlParser(),
            source=_source(),
            selector_config=spec,
            contract=_contract(),
        )

    # Non-replayable statuses blocked
    for status in (QuarantineStatus.REPLAYED, QuarantineStatus.DISCARDED):
        res = replayer.replay_batch(
            batch=_batch(status=status),
            parser=StaticHtmlParser(),
            source=_source(),
            selector_config=spec,
            contract=_contract(),
        )
        assert res.replayed is False
        assert res.reason == "invalid_batch_status"

    # Truncated payload blocked by default
    trunc_batch = _batch(status=QuarantineStatus.HEALED, raw_payload_truncated=True)
    blocked = replayer.replay_batch(
        batch=trunc_batch,
        parser=StaticHtmlParser(),
        source=_source(),
        selector_config=spec,
        contract=_contract(),
        selector_version=active_version,
    )
    assert blocked.replayed is False
    assert blocked.reason == "truncated_payload_blocked"
    assert mention_repo.upserted == []

    # Missing keyword_matcher fails safe when source requires keyword matching
    replayer_no_kw = QuarantineReplayer(
        mention_repo=mention_repo,
        quarantine_repo=quarantine_repo,
        validator=DataContractValidator(clock=lambda: NOW),
        normalizer=MentionNormalizer(),
        deduplicator=TwoStageDeduplicator(),
        tagger=RuleBasedTagger(),
        keyword_matcher=None,
        clock=lambda: NOW,
    )
    kw_blocked = replayer_no_kw.replay_batch(
        batch=_batch(),
        parser=StaticHtmlParser(),
        source=_source(require_keyword_match=True, keywords=("faramir",)),
        selector_config=spec,
        contract=_contract(),
    )
    assert kw_blocked.replayed is False
    assert kw_blocked.reason == "missing_keyword_matcher"

    # Explicit allow_truncated_replay=True succeeds, filters keyword, stamps version & run_id
    replayed = replayer.replay_batch(
        batch=trunc_batch,
        parser=StaticHtmlParser(),
        source=_source(require_keyword_match=True, keywords=("faramir",)),
        selector_config=spec,
        contract=_contract(),
        selector_version=active_version,
        allow_truncated_replay=True,
    )
    assert replayed.replayed is True
    assert replayed.items_parsed == 2
    assert replayed.items_upserted == 1
    assert replayed.items_dropped == 1
    assert len(mention_repo.upserted) == 1
    upserted_mentions, run_id = mention_repo.upserted[0]
    assert run_id == trunc_batch.run_id
    assert len(upserted_mentions) == 1
    assert upserted_mentions[0].external_id == "post-1"
    assert upserted_mentions[0].selector_version == active_version
    assert quarantine_repo.resolved == [(trunc_batch.batch_id, QuarantineStatus.REPLAYED)]


def test_quarantine_replayer_contract_failure_and_empty_dedupe_skip() -> None:
    class StubParser:
        def parse(
            self, doc: RawDocument, source: SourceConfig, selector_config: SelectorConfig
        ) -> Sequence[RawMention]:
            return (
                RawMention(
                    source_id=source.source_id,
                    selector_version=selector_config.version,
                    fetched_at=NOW,
                    external_id="1",
                    canonical_url="https://example.com/1",
                    body="unrelated text",
                ),
            )

    mention_repo = FakeMentionRepo()
    quarantine_repo = FakeQuarantineRepo()
    replayer = QuarantineReplayer(
        mention_repo=mention_repo,
        quarantine_repo=quarantine_repo,
        validator=DataContractValidator(clock=lambda: NOW),
        normalizer=MentionNormalizer(),
        deduplicator=TwoStageDeduplicator(),
        tagger=RuleBasedTagger(),
        keyword_matcher=matches_source_keywords,
        clock=lambda: NOW,
    )
    broken_spec = parse_selector_yaml(_spec_yaml(item_selector="css:article.nope"))

    failed = replayer.replay_batch(
        batch=_batch(),
        parser=StaticHtmlParser(),
        source=_source(),
        selector_config=broken_spec,
        contract=_contract(),
    )
    assert failed.replayed is False
    assert failed.reason == "contract_failed"
    assert mention_repo.upserted == []
    assert quarantine_repo.resolved == []

    # When keyword filter drops all mentions, skip DB dedupe queries
    empty_match_batch = _batch()
    ok_empty = replayer.replay_batch(
        batch=empty_match_batch,
        parser=StubParser(),
        source=_source(require_keyword_match=True, keywords=("faramir",)),
        selector_config=broken_spec,
        contract=_contract(),
    )
    assert ok_empty.replayed is True
    assert ok_empty.items_upserted == 0
    assert ok_empty.items_dropped == 1
    assert mention_repo.find_urls_calls == 0
    assert mention_repo.find_simhashes_calls == 0
    assert quarantine_repo.resolved == [(empty_match_batch.batch_id, QuarantineStatus.REPLAYED)]


def test_healing_package_dip_isolation_ast_and_subprocess() -> None:
    forbidden_roots = {
        "yaml",
        "httpx",
        "psycopg",
        "psycopg_pool",
        "parsel",
        "feedparser",
        "protego",
        "typer",
        "apscheduler",
    }
    forbidden_faramir = {
        "faramir.pipeline",
        "faramir.connectors",
        "faramir.infrastructure",
    }
    src_root = Path(__file__).resolve().parents[2] / "src" / "faramir"
    healing_dir = src_root / "healing"
    py_files = sorted(healing_dir.glob("*.py"))
    assert py_files

    for py_file in py_files:
        tree = ast.parse(py_file.read_text(encoding="utf-8"))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    root = alias.name.split(".")[0]
                    assert root not in forbidden_roots, f"{py_file.name}: {alias.name}"
                    for prefix in forbidden_faramir:
                        assert not (
                            alias.name == prefix or alias.name.startswith(f"{prefix}.")
                        ), f"{py_file.name}: {alias.name}"
            elif isinstance(node, ast.ImportFrom) and node.module:
                root = node.module.split(".")[0]
                assert root not in forbidden_roots, f"{py_file.name}: {node.module}"
                for prefix in forbidden_faramir:
                    assert not (
                        node.module == prefix or node.module.startswith(f"{prefix}.")
                    ), f"{py_file.name}: {node.module}"

    all_forbidden = sorted(forbidden_roots | forbidden_faramir)
    script = (
        "import sys, faramir.healing; "
        f"bad = {all_forbidden!r}; "
        "loaded = [m for m in bad if m in sys.modules]; "
        "assert not loaded, f'Forbidden modules loaded: {loaded}'"
    )
    subprocess.run(
        [sys.executable, "-c", script],
        check=True,
        env={**os.environ, "PYTHONPATH": str(src_root.parent)},
    )


@pytest.mark.parametrize(
    ("status_code", "category", "hint"),
    [
        (401, LlmErrorCategory.AUTH_FAILED, "API key rejected (HTTP 401/403)."),
        (404, LlmErrorCategory.MODEL_NOT_FOUND, "Model or endpoint not found (HTTP 404)."),
        (410, LlmErrorCategory.MODEL_GONE, "Model retired/gone (HTTP 410)."),
    ],
)
def test_permanent_llm_errors_fail_fast_on_attempt_1(
    status_code: int,
    category: LlmErrorCategory,
    hint: str,
) -> None:
    calls = 0

    class _PermanentErrorRepairer:
        def propose_repair(
            self,
            report: FailureReport,
            current_spec: SelectorConfig,
            *,
            extraction_schema: ExtractionSchema | None = None,
            site_playbook: str | None = None,
        ) -> RepairProposal | None:
            nonlocal calls
            calls += 1
            raise LlmPermanentError(category, status_code=status_code, action_hint=hint)

    broken_yaml = _spec_yaml(version="1.0.0", item_selector="css:article.broken")
    broken_spec = parse_selector_yaml(broken_yaml)
    engine = _make_engine(
        selector_repo=FakeSelectorRepo(),
        quarantine_repo=FakeQuarantineRepo(),
        repairer=_PermanentErrorRepairer(),  # type: ignore[arg-type]
        max_attempts=3,
    )
    outcome = engine.heal_batch(
        batch=_batch(),
        parser=StaticHtmlParser(),
        source=_source(),
        current_spec=broken_spec,
        current_spec_yaml=broken_yaml,
        contract=_contract(),
    )
    assert outcome.status == "unhealed"
    assert outcome.attempts_used == 1
    assert calls == 1
    assert outcome.errors == (hint,)
    assert outcome.diagnostic is not None
    assert outcome.diagnostic.permanent is True
    assert outcome.diagnostic.category == category


def test_transient_llm_error_retries_bounded_and_cancellation_aborts_heal_loop() -> None:
    broken_yaml = _spec_yaml(version="1.0.0", item_selector="css:article.broken")
    broken_spec = parse_selector_yaml(broken_yaml)
    token = CancellationToken()
    attempts_seen = 0

    class _TransientThenCancelRepairer:
        def propose_repair(
            self,
            report: FailureReport,
            current_spec: SelectorConfig,
            *,
            extraction_schema: ExtractionSchema | None = None,
            site_playbook: str | None = None,
        ) -> RepairProposal | None:
            nonlocal attempts_seen
            attempts_seen += 1
            if attempts_seen == 1:
                raise LlmTransientError(
                    LlmErrorCategory.RATE_LIMITED,
                    status_code=429,
                    action_hint="Rate limited by LLM provider (HTTP 429).",
                )
            token.cancel()
            raise JobCancelledError("Cancelled by operator")

    engine = _make_engine(
        selector_repo=FakeSelectorRepo(),
        quarantine_repo=FakeQuarantineRepo(),
        repairer=_TransientThenCancelRepairer(),  # type: ignore[arg-type]
        max_attempts=3,
    )
    with pytest.raises(JobCancelledError):
        engine.heal_batch(
            batch=_batch(),
            parser=StaticHtmlParser(),
            source=_source(),
            current_spec=broken_spec,
            current_spec_yaml=broken_yaml,
            contract=_contract(),
            cancel_token=token,
        )
    assert attempts_seen == 2


def test_validate_repair_boundaries_enforces_redos_guards_on_extra_fields() -> None:
    base_spec = parse_selector_yaml(_spec_yaml(version="1.0.0", item_selector="css:article.card"))
    redos_candidate = base_spec.model_copy(
        update={
            "extra_fields": {
                "price": FieldSelector(
                    expr=("css:.price::text",),
                    transform="regex_group",
                    pattern=r"([0-9]+)+",
                )
            }
        }
    )
    err = validate_repair_boundaries(base_spec, redos_candidate)
    assert err is not None
    assert "extra_fields.price" in err
    assert "ReDoS" in err

    too_long_candidate = base_spec.model_copy(
        update={
            "extra_fields": {
                "sku": FieldSelector(
                    expr=("css:.sku::text",),
                    transform="regex_group",
                    pattern="a" * 260,
                )
            }
        }
    )
    len_err = validate_repair_boundaries(base_spec, too_long_candidate)
    assert len_err is not None
    assert "extra_fields.sku" in len_err


def test_healing_engine_verifies_and_heals_product_preset_without_body_or_published_at() -> None:
    product_source = SourceConfig(
        source_id="books-shop",
        connector_type=ConnectorType.STATIC_HTML,
        base_url="https://books.toscrape.com/index.html",
        preset=ExtractionPreset.PRODUCT,
    )
    product_html = (
        '<article class="product_pod">'
        '<h3><a href="catalogue/book-1/index.html" title="A Light in the Attic">Book 1</a></h3>'
        '<p class="price_color">£51.77</p>'
        "</article>"
    )
    broken_yaml = yaml.safe_dump(
        {
            "version": "1.0.0",
            "connector_type": "static_html",
            "tier": 2,
            "engine": "parsel_html",
            "item_selector": "css:article.old_pod",
            "fields": {
                "title": {"expr": ["css:h3 a::attr(title)"]},
                "canonical_url": {"expr": ["css:h3 a::attr(href)"]},
            },
            "extra_fields": {"price": "css:.old_price::text"},
        },
        sort_keys=False,
    )
    healed_yaml = yaml.safe_dump(
        {
            "version": "1.0.1",
            "connector_type": "static_html",
            "tier": 2,
            "engine": "parsel_html",
            "item_selector": "css:article.product_pod",
            "fields": {
                "title": {"expr": ["css:h3 a::attr(title)"]},
                "canonical_url": {"expr": ["css:h3 a::attr(href)"]},
            },
            "extra_fields": {"price": "css:.price_color::text"},
        },
        sort_keys=False,
    )
    missing_price_yaml = yaml.safe_dump(
        {
            "version": "1.0.2",
            "connector_type": "static_html",
            "tier": 2,
            "engine": "parsel_html",
            "item_selector": "css:article.product_pod",
            "fields": {
                "title": {"expr": ["css:h3 a::attr(title)"]},
                "canonical_url": {"expr": ["css:h3 a::attr(href)"]},
            },
            "extra_fields": {"price": "css:.nonexistent_price::text"},
        },
        sort_keys=False,
    )
    broken_spec = parse_selector_yaml(broken_yaml)
    healed_spec = parse_selector_yaml(healed_yaml)
    missing_price_spec = parse_selector_yaml(missing_price_yaml)

    # Legacy forum contract requires body + published_at, which must NOT block product preset!
    forum_contract = DataContract(
        source_id="books-shop",
        field_rules=(
            FieldRule(field_name="body", expected_type=ExpectedFieldType.STR, required=True),
            FieldRule(
                field_name="published_at",
                expected_type=ExpectedFieldType.DATETIME_UTC,
                required=True,
            ),
        ),
    )
    doc = RawDocument(
        url="https://books.toscrape.com/index.html",
        status_code=200,
        content_type="text/html",
        body=product_html,
        fetched_at=NOW,
    )
    validator = DataContractValidator(clock=lambda: NOW)
    fixture_runner = GoldenFixtureRunner(validator=validator, clock=lambda: NOW)

    # 1. verify_candidate_spec passes quarantine check for valid product spec, fails on null price
    q_ok, _f_ok, _errs = verify_candidate_spec(
        candidate_spec=healed_spec,
        doc=doc,
        parser=StaticHtmlParser(),
        source=product_source,
        contract=forum_contract,
        validator=validator,
        fixture_runner=fixture_runner,
        fixture_cases=(),
    )
    assert q_ok is True

    q_fail, _, fail_errs = verify_candidate_spec(
        candidate_spec=missing_price_spec,
        doc=doc,
        parser=StaticHtmlParser(),
        source=product_source,
        contract=forum_contract,
        validator=validator,
        fixture_runner=fixture_runner,
        fixture_cases=(),
    )
    assert q_fail is False
    assert any("price" in e for e in fail_errs)

    # 2. heal_batch passes product ExtractionSchema into repairer and drafts working spec
    repairer = ScriptedRepairer(
        [
            RepairProposal(
                source_id="books-shop",
                origin=SelectorOrigin.SELF_HEAL_LLM,
                proposed_spec=healed_spec,
                proposed_yaml=healed_yaml,
                rationale="Fixed product pod and price selectors",
            )
        ]
    )
    batch = _batch(source_id="books-shop", raw_payload=product_html).model_copy(
        update={"source_url": "https://books.toscrape.com/index.html"}
    )
    engine = _make_engine(
        selector_repo=FakeSelectorRepo(),
        quarantine_repo=FakeQuarantineRepo(),
        repairer=repairer,
    )
    outcome = engine.heal_batch(
        batch=batch,
        parser=StaticHtmlParser(),
        source=product_source,
        current_spec=broken_spec,
        current_spec_yaml=broken_yaml,
        contract=forum_contract,
    )
    assert outcome.status == "needs_human_review"
    assert outcome.draft_record is not None
    assert repairer.schemas[0] is not None
    assert repairer.schemas[0].preset == ExtractionPreset.PRODUCT


def test_invalid_selector_yaml_transient_error_feeds_validation_error_to_attempt_2() -> None:
    import httpx

    from faramir.infrastructure.llm import OpenAICompatibleRepairer

    broken_yaml = _spec_yaml(version="1.0.0", item_selector="css:article.broken")
    broken_spec = parse_selector_yaml(broken_yaml)
    invalid_attempt_1_yaml = (
        "version: '1.0.1'\n"
        "connector_type: static_html\n"
        "engine: parsel_html\n"
        "tier: 2\n"
        "item_selector: 'css:article.review-card'\n"
        "fields:\n"
        "  body:\n"
        "    expr:\n"
        "      - 'css:div.review-body p::text'\n"
        "    transform: strip_price\n"
    )
    fixed_attempt_2_yaml = _spec_yaml(
        version="1.0.2",
        item_selector="css:article.card-v2",
    )

    seen_prompts: list[str] = []

    def _handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content.decode("utf-8"))
        seen_prompts.append(body["messages"][1]["content"])
        proposed = invalid_attempt_1_yaml if len(seen_prompts) == 1 else fixed_attempt_2_yaml
        return httpx.Response(
            200,
            json={
                "choices": [
                    {
                        "finish_reason": "stop",
                        "message": {
                            "role": "assistant",
                            "content": json.dumps(
                                {"proposed_yaml": proposed, "rationale": "attempt"}
                            ),
                        },
                    }
                ]
            },
        )

    with httpx.Client(transport=httpx.MockTransport(_handler)) as client:
        repairer = OpenAICompatibleRepairer(
            base_url="https://api.example.com/v1",
            model="gpt-4o-mini",
            client=client,
        )
        engine = _make_engine(
            selector_repo=FakeSelectorRepo(),
            quarantine_repo=FakeQuarantineRepo(),
            repairer=repairer,  # type: ignore[arg-type]
            max_attempts=3,
        )
        outcome = engine.heal_batch(
            batch=_batch(),
            parser=StaticHtmlParser(),
            source=_source(),
            current_spec=broken_spec,
            current_spec_yaml=broken_yaml,
            contract=_contract(),
        )

    assert len(seen_prompts) == 2
    assert "llm_invalid_response" in seen_prompts[1]
    assert "strip_price" in seen_prompts[1]
    assert outcome.status == "needs_human_review"
    assert outcome.attempts_used == 2
    assert outcome.draft_record is not None


def test_offline_heal_activation_preserves_requires_js_true_in_site_memory(
    tmp_path: Path,
) -> None:
    from faramir.infrastructure.memory_store import FileSiteMemoryStore

    store = FileSiteMemoryStore(tmp_path / "memory")
    store.record_facts("example.com", requires_js=True, last_status="js_shell")

    broken_yaml = _spec_yaml(version="2.0.0", item_selector="css:article.old")
    broken_spec = parse_selector_yaml(broken_yaml)
    working_yaml = _spec_yaml(version="1.0.0", item_selector="css:article.card-v2")
    working_spec = parse_selector_yaml(working_yaml)
    fixture = _write_fixture(tmp_path)

    validator = DataContractValidator(clock=lambda: NOW)
    fixture_runner = GoldenFixtureRunner(validator=validator, clock=lambda: NOW)

    # 1. healed_from_memory preserves requires_js=True
    historical = SelectorVersionRecord.from_spec(
        source_id="docs-board",
        spec=working_spec,
        spec_yaml=working_yaml,
        created_by=SelectorOrigin.GIT_SEED,
        is_active=False,
        verified_at=NOW,
    )
    mem_repo = FakeSelectorRepo([historical])
    mem_engine = SelfHealingEngine(
        selector_repo=mem_repo,
        quarantine_repo=FakeQuarantineRepo(),
        memory_replayer=SelectorMemoryReplayer(
            selector_repo=mem_repo,
            spec_loader=parse_selector_yaml,
            validator=validator,
            fixture_runner=fixture_runner,
        ),
        spec_loader=parse_selector_yaml,
        validator=validator,
        fixture_runner=fixture_runner,
        clock=lambda: NOW,
        memory_store=store,
    )
    mem_outcome = mem_engine.heal_batch(
        batch=_batch(),
        parser=StaticHtmlParser(),
        source=_source(),
        current_spec=broken_spec,
        current_spec_yaml=broken_yaml,
        contract=_contract(),
        fixture_cases=(fixture,),
    )
    assert mem_outcome.status == "healed_from_memory"
    pb_after_mem = store.load("example.com")
    assert pb_after_mem is not None
    assert pb_after_mem.requires_js is True
    assert pb_after_mem.last_status == "healed_from_memory"

    # 2. healed_by_llm also preserves requires_js=True
    llm_repo = FakeSelectorRepo()
    repairer = ScriptedRepairer(
        [
            RepairProposal(
                source_id="docs-board",
                origin=SelectorOrigin.SELF_HEAL_LLM,
                proposed_spec=working_spec,
                proposed_yaml=working_yaml,
                rationale="fixed selector",
            )
        ]
    )
    llm_engine = SelfHealingEngine(
        selector_repo=llm_repo,
        quarantine_repo=FakeQuarantineRepo(),
        memory_replayer=SelectorMemoryReplayer(
            selector_repo=llm_repo,
            spec_loader=parse_selector_yaml,
            validator=validator,
            fixture_runner=fixture_runner,
        ),
        spec_loader=parse_selector_yaml,
        validator=validator,
        fixture_runner=fixture_runner,
        repairer=repairer,
        clock=lambda: NOW,
        memory_store=store,
    )
    llm_outcome = llm_engine.heal_batch(
        batch=_batch(),
        parser=StaticHtmlParser(),
        source=_source(),
        current_spec=broken_spec,
        current_spec_yaml=broken_yaml,
        contract=_contract(),
        fixture_cases=(fixture,),
    )
    assert llm_outcome.status == "healed_by_llm"
    pb_after_llm = store.load("example.com")
    assert pb_after_llm is not None
    assert pb_after_llm.requires_js is True
    assert pb_after_llm.last_status == "healed_by_llm"


def test_validate_repair_boundaries_locks_detail_page_invariants() -> None:
    base = parse_selector_yaml(_spec_yaml())
    dp = DetailPageSpec(
        link_selector="css:article a.old::attr(href)",
        max_detail_pages=15,
        url_pattern=r"/posts/\d+$",
        same_origin_only=True,
        skip_known_urls=True,
    )
    with_dp = base.model_copy(update={"detail_page": dp})

    # Enabling or disabling detail_page is rejected
    assert validate_repair_boundaries(base, with_dp) is not None
    assert validate_repair_boundaries(with_dp, base) is not None

    # Increasing max_detail_pages is rejected
    assert (
        validate_repair_boundaries(
            with_dp,
            with_dp.model_copy(
                update={"detail_page": dp.model_copy(update={"max_detail_pages": 16})}
            ),
        )
        is not None
    )
    # Changing same_origin_only, skip_known_urls, or url_pattern is rejected
    assert (
        validate_repair_boundaries(
            with_dp,
            with_dp.model_copy(
                update={"detail_page": dp.model_copy(update={"same_origin_only": False})}
            ),
        )
        is not None
    )
    assert (
        validate_repair_boundaries(
            with_dp,
            with_dp.model_copy(
                update={"detail_page": dp.model_copy(update={"skip_known_urls": False})}
            ),
        )
        is not None
    )
    assert (
        validate_repair_boundaries(
            with_dp,
            with_dp.model_copy(
                update={"detail_page": dp.model_copy(update={"url_pattern": None})}
            ),
        )
        is not None
    )
    assert (
        validate_repair_boundaries(
            with_dp,
            with_dp.model_copy(
                update={"detail_page": dp.model_copy(update={"url_pattern": r"/.*"})}
            ),
        )
        is not None
    )

    # Repairing link_selector (plus item_selector/fields) and lowering max_detail_pages is allowed
    repaired = with_dp.model_copy(
        update={
            "item_selector": "css:main.article-v2",
            "detail_page": dp.model_copy(
                update={
                    "link_selector": "css:article a.new::attr(href)",
                    "max_detail_pages": 10,
                }
            ),
        }
    )
    assert validate_repair_boundaries(with_dp, repaired) is None


def test_self_healing_engine_heals_broken_detail_page_selector_fixture(tmp_path: Path) -> None:
    detail_html = (
        "<html><body>"
        '<main class="detail-v2" data-id="detail-99">'
        "<h1>Detail Headline</h1>"
        '<div class="detail-body">Full detail page body content.</div>'
        "</main></body></html>"
    )
    detail_page_cfg: dict[str, object] = {
        "link_selector": "css:a.old-link::attr(href)",
        "max_detail_pages": 10,
        "url_pattern": r"/posts/\d+$",
        "same_origin_only": True,
        "skip_known_urls": True,
    }
    broken_payload: dict[str, object] = {
        "version": "1.0.0",
        "connector_type": "static_html",
        "engine": "parsel_html",
        "tier": 2,
        "item_selector": "css:main.detail-v1",
        "detail_page": detail_page_cfg,
        "fields": {
            "external_id": {"expr": ["xpath:@data-id"], "required": True},
            "title": {"expr": ["css:h1::text"]},
            "body": {"expr": ["css:div.old-body::text"], "required": True},
        },
    }
    fixed_payload: dict[str, object] = {
        **broken_payload,
        "version": "1.0.1",
        "item_selector": "css:main.detail-v2",
        "detail_page": {
            **detail_page_cfg,
            "link_selector": "css:a.new-link::attr(href)",
        },
        "fields": {
            "external_id": {"expr": ["xpath:@data-id"], "required": True},
            "title": {"expr": ["css:h1::text"]},
            "body": {"expr": ["css:div.detail-body::text"], "required": True},
        },
    }
    broken_yaml = yaml.safe_dump(broken_payload, sort_keys=False)
    fixed_yaml = yaml.safe_dump(fixed_payload, sort_keys=False)
    broken_spec = parse_selector_yaml(broken_yaml)
    fixed_spec = parse_selector_yaml(fixed_yaml)

    input_path = tmp_path / "detail.html"
    expected_path = tmp_path / "detail_expected.json"
    input_path.write_text(detail_html, encoding="utf-8")
    expected_path.write_text(
        json.dumps(
            {
                "source_url": "https://example.com/posts/99",
                "content_type": "text/html",
                "min_expected_items": 1,
                "semantic_fields": ["external_id", "canonical_url", "title", "body"],
                "expected_items": [
                    {
                        "external_id": "detail-99",
                        "canonical_url": "https://example.com/posts/99",
                        "title": "Detail Headline",
                        "body": "Full detail page body content.",
                    }
                ],
            }
        ),
        encoding="utf-8",
    )
    fixture = FixtureCaseSpec(name="detail", input_path=input_path, expected_path=expected_path)

    selector_repo = FakeSelectorRepo()
    quarantine_repo = FakeQuarantineRepo()
    repairer = ScriptedRepairer(
        [
            RepairProposal(
                source_id="docs-board",
                origin=SelectorOrigin.SELF_HEAL_LLM,
                proposed_spec=fixed_spec,
                proposed_yaml=fixed_yaml,
                rationale="updated detail container and body selector",
            )
        ]
    )
    engine = _make_engine(
        selector_repo=selector_repo,
        quarantine_repo=quarantine_repo,
        repairer=repairer,
    )
    batch = _batch(
        source_url="https://example.com/posts/99",
        raw_payload=detail_html,
        dom_snippet=detail_html,
    )
    outcome = engine.heal_batch(
        batch=batch,
        parser=StaticHtmlParser(),
        source=_source(),
        current_spec=broken_spec,
        current_spec_yaml=broken_yaml,
        contract=_contract(),
        fixture_cases=(fixture,),
    )
    assert outcome.status == "healed_by_llm"
    assert outcome.activated_record is not None
    assert outcome.activated_record.is_active is True
    assert quarantine_repo.resolved == [(batch.batch_id, QuarantineStatus.HEALED)]


def test_healing_supersedes_degraded_lesson_and_includes_rejected_selector_in_feedback(
    tmp_path: Path,
) -> None:
    from faramir.infrastructure.memory_store import FileSiteMemoryStore

    store = FileSiteMemoryStore(tmp_path / "memory")
    store.record_facts(
        "example.com",
        requires_js=True,
        verified_preset="mention",
        verified_item_selector="css:article.old",
        verified_pagination_mode="none",
        last_verified_at=NOW,
        last_status="succeeded",
    )
    store.record_drift(
        "example.com",
        failed_item_selector="css:article.old",
        pagination_mode="none",
        preset="mention",
        failure_reason="zero_items",
        observed_at=NOW,
    )

    broken_yaml = _spec_yaml(version="2.0.0", item_selector="css:article.old")
    broken_spec = parse_selector_yaml(broken_yaml)
    bad_attempt1_yaml = _spec_yaml(version="2.0.1", item_selector="css:div.wrong-attempt-1")
    bad_attempt1_spec = parse_selector_yaml(bad_attempt1_yaml)
    good_yaml = _spec_yaml(version="2.0.2", item_selector="css:article.card-v2")
    good_spec = parse_selector_yaml(good_yaml)
    fixture = _write_fixture(tmp_path)

    validator = DataContractValidator(clock=lambda: NOW)
    fixture_runner = GoldenFixtureRunner(validator=validator, clock=lambda: NOW)
    sel_repo = FakeSelectorRepo()
    repairer = ScriptedRepairer(
        [
            RepairProposal(
                source_id="docs-board",
                origin=SelectorOrigin.SELF_HEAL_LLM,
                proposed_spec=bad_attempt1_spec,
                proposed_yaml=bad_attempt1_yaml,
                rationale="first guess",
            ),
            RepairProposal(
                source_id="docs-board",
                origin=SelectorOrigin.SELF_HEAL_LLM,
                proposed_spec=good_spec,
                proposed_yaml=good_yaml,
                rationale="second guess",
            ),
        ]
    )
    engine = SelfHealingEngine(
        selector_repo=sel_repo,
        quarantine_repo=FakeQuarantineRepo(),
        memory_replayer=SelectorMemoryReplayer(
            selector_repo=sel_repo,
            spec_loader=parse_selector_yaml,
            validator=validator,
            fixture_runner=fixture_runner,
        ),
        spec_loader=parse_selector_yaml,
        validator=validator,
        fixture_runner=fixture_runner,
        repairer=repairer,
        clock=lambda: NOW,
        memory_store=store,
    )
    outcome = engine.heal_batch(
        batch=_batch(),
        parser=StaticHtmlParser(),
        source=_source(),
        current_spec=broken_spec,
        current_spec_yaml=broken_yaml,
        contract=_contract(),
        fixture_cases=(fixture,),
    )
    assert outcome.status == "healed_by_llm"
    assert outcome.attempts_used == 2

    # Attempt 2 received attempt 1's rejected item_selector in FailureReport.violations
    assert len(repairer.reports) == 2
    attempt2_report = repairer.reports[1]
    assert any(
        "css:div.wrong-attempt-1" in v.message for v in attempt2_report.violations
    )

    # Site memory superseded degraded css:article.old, preserved requires_js=True, restored healthy
    pb = store.load("example.com")
    assert pb is not None
    assert pb.requires_js is True
    assert pb.strategy_health == "healthy"
    assert pb.consecutive_failures == 0
    assert pb.verified_item_selector == "css:article.card-v2"
    assert pb.verified_pagination_mode == "none"
    assert len(pb.superseded_lessons) == 1
    assert pb.superseded_lessons[0].item_selector == "css:article.old"
    assert pb.superseded_lessons[0].status == "superseded"
    assert pb.superseded_lessons[0].failure_reason == "zero_items"


def test_validate_repair_boundaries_locks_sitemap_and_load_more_and_normalizes_button() -> None:
    from faramir.domain.selectors import LoadMoreSpec, SitemapSpec
    from faramir.infrastructure.llm.openai_repairer import _normalize_llm_selector_yaml

    base = parse_selector_yaml(_spec_yaml(version="1.0.0", item_selector="css:article.card"))
    with_sitemap = base.model_copy(
        update={
            "sitemap": SitemapSpec(
                sitemap_url="https://example.com/sitemap.xml",
                max_urls=20,
                max_index_depth=2,
                max_child_sitemaps=5,
                url_pattern=r"/posts/",
                same_origin_only=True,
                skip_known_urls=True,
                use_lastmod_checkpoint=True,
            )
        }
    )
    with_load_more = base.model_copy(
        update={
            "load_more": LoadMoreSpec(
                mode="click",
                button_selector="css:button.more",
                max_steps=3,
                wait_ms=1000,
            )
        }
    )

    # Toggling sitemap or load_more on/off is rejected
    assert validate_repair_boundaries(base, with_sitemap) is not None
    assert validate_repair_boundaries(with_sitemap, base) is not None
    assert validate_repair_boundaries(base, with_load_more) is not None
    assert validate_repair_boundaries(with_load_more, base) is not None

    # Tampering with sitemap fields or raising caps is rejected
    assert with_sitemap.sitemap is not None
    for tampered_sm in (
        with_sitemap.sitemap.model_copy(update={"sitemap_url": "https://evil.example/s.xml"}),
        with_sitemap.sitemap.model_copy(update={"max_urls": 25}),
        with_sitemap.sitemap.model_copy(update={"max_child_sitemaps": 6}),
        with_sitemap.sitemap.model_copy(update={"same_origin_only": False}),
        with_sitemap.sitemap.model_copy(update={"skip_known_urls": False}),
        with_sitemap.sitemap.model_copy(update={"use_lastmod_checkpoint": False}),
        with_sitemap.sitemap.model_copy(update={"url_pattern": r"/other/"}),
    ):
        err = validate_repair_boundaries(
            with_sitemap, with_sitemap.model_copy(update={"sitemap": tampered_sm})
        )
        assert err is not None

    # Lowering sitemap max_urls is allowed
    smaller_sm = with_sitemap.sitemap.model_copy(update={"max_urls": 10})
    assert (
        validate_repair_boundaries(
            with_sitemap, with_sitemap.model_copy(update={"sitemap": smaller_sm})
        )
        is None
    )

    # Tampering with load_more mode or raising max_steps/wait_ms is rejected
    assert with_load_more.load_more is not None
    for tampered_lm in (
        LoadMoreSpec(mode="scroll", max_steps=3, wait_ms=1000),
        with_load_more.load_more.model_copy(update={"max_steps": 4}),
        with_load_more.load_more.model_copy(update={"wait_ms": 1500}),
    ):
        err = validate_repair_boundaries(
            with_load_more, with_load_more.model_copy(update={"load_more": tampered_lm})
        )
        assert err is not None

    # Changing button_selector while preserving mode/caps is allowed
    repaired_lm = with_load_more.load_more.model_copy(
        update={"button_selector": "css:button.load-more-v2"}
    )
    assert (
        validate_repair_boundaries(
            with_load_more, with_load_more.model_copy(update={"load_more": repaired_lm})
        )
        is None
    )

    # _normalize_llm_selector_yaml adds css:/xpath: prefix to load_more.button_selector
    raw_yaml = (
        "version: '1.0.0'\n"
        "connector_type: static_html\n"
        "tier: 2\n"
        "engine: parsel_html\n"
        "item_selector: 'article.card'\n"
        "load_more:\n"
        "  mode: click\n"
        "  button_selector: 'button.load-more'\n"
        "  max_steps: 3\n"
    )
    normalized = _normalize_llm_selector_yaml(raw_yaml)
    parsed = parse_selector_yaml(normalized)
    assert parsed.load_more is not None
    assert parsed.load_more.button_selector == "css:button.load-more"





