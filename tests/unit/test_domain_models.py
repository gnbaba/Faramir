from __future__ import annotations

from datetime import UTC, datetime, timedelta, timezone
from uuid import uuid4

import pytest
from pydantic import ValidationError

from faramir.domain.contracts import (
    MAX_DOM_SNIPPET_BYTES,
    MAX_RAW_PAYLOAD_BYTES,
    ContractViolation,
)
from faramir.domain.enums import ConnectorType
from faramir.domain.healing import FailureReport, QuarantinedBatch, truncate_utf8
from faramir.domain.models import (
    HttpCacheEntry,
    Mention,
    NormalizeResult,
    RawDocument,
    RawMention,
    SourceConfig,
    from_pg_bigint,
    to_pg_bigint,
)

VALID_HASH = "a" * 64
UTC_PLUS_2 = timezone(timedelta(hours=2))


def test_raw_mention_optional_fields_and_datetime_normalization() -> None:
    aware_dt = datetime(2026, 1, 15, 12, 30, tzinfo=UTC_PLUS_2)
    raw = RawMention(
        source_id="hn-frontpage",
        selector_version="1.0.0+deadbeef",
        fetched_at=aware_dt,
        canonical_url="/item?id=42",
        published_at=aware_dt,
    )
    assert raw.canonical_url == "/item?id=42"
    assert raw.external_id is None
    assert raw.body is None
    assert raw.fetched_at == datetime(2026, 1, 15, 10, 30, tzinfo=UTC)
    assert raw.published_at == datetime(2026, 1, 15, 10, 30, tzinfo=UTC)

    with pytest.raises(ValidationError):
        RawMention(
            source_id="hn-frontpage",
            selector_version="1.0.0",
            fetched_at=datetime(2026, 1, 15, 12, 30),
        )


def test_mention_validation_and_normalize_result() -> None:
    now = datetime.now(UTC)
    mention = Mention(
        source_id="discourse_meta",
        external_id="post-1",
        canonical_url="https://meta.discourse.org/t/1",
        fetched_at=now,
        body="Great update",
        rating=100.0,
        content_hash=VALID_HASH,
        simhash=(1 << 64) - 1,
        selector_version="1.0.0",
    )
    assert mention.rating == 100.0

    base: dict[str, object] = {
        "source_id": "discourse_meta",
        "external_id": "post-2",
        "canonical_url": "https://example.com/2",
        "fetched_at": now,
        "body": "Body",
        "content_hash": VALID_HASH,
        "simhash": 1,
        "selector_version": "1.0.0",
    }
    for overrides in (
        {"canonical_url": "/relative/path"},
        {"content_hash": "not-hex"},
        {"simhash": 1 << 64},
    ):
        with pytest.raises(ValidationError):
            Mention.model_validate({**base, **overrides})

    result = NormalizeResult(
        mentions=(mention,), dropped_count=2, dropped_reasons={"missing_body": 2}
    )
    assert (result.dropped_count, result.dropped_reasons) == (2, {"missing_body": 2})


def test_source_config_cache_entry_and_raw_document_urls() -> None:
    now = datetime.now(UTC)
    cfg = SourceConfig(
        source_id="hn_jobs-1",
        connector_type=ConnectorType.HACKER_NEWS,
        base_url="https://news.ycombinator.com",
    )
    assert cfg.base_url == "https://news.ycombinator.com"

    with pytest.raises(ValidationError):
        SourceConfig(
            source_id="Bad Slug!",
            connector_type=ConnectorType.HACKER_NEWS,
            base_url="https://news.ycombinator.com",
        )
    for bad_url in ("ftp://news.ycombinator.com", "https://:80", "https://example.com/a\r\nX: 1"):
        with pytest.raises(ValidationError):
            SourceConfig(
                source_id="valid-slug", connector_type=ConnectorType.HACKER_NEWS, base_url=bad_url
            )
    with pytest.raises(ValidationError):
        HttpCacheEntry(url="relative/cache", status_code=200, updated_at=now)
    with pytest.raises(ValidationError):
        RawDocument(
            url="mailto:user@example.com",
            status_code=200,
            content_type="text/html",
            body="",
            fetched_at=now,
        )


@pytest.mark.parametrize("value", [0, 1, (1 << 63) - 1, 1 << 63, (1 << 64) - 1])
def test_pg_bigint_round_trip(value: int) -> None:
    signed = to_pg_bigint(value)
    assert -(1 << 63) <= signed <= (1 << 63) - 1
    assert from_pg_bigint(signed) == value


def test_pg_bigint_bounds_and_bool_rejection() -> None:
    for bad in (-1, 1 << 64, True, False):
        with pytest.raises(ValueError):
            to_pg_bigint(bad)
    for bad in (-(1 << 63) - 1, 1 << 63, True, False):
        with pytest.raises(ValueError):
            from_pg_bigint(bad)


def test_truncate_utf8_quarantine_and_failure_report_limits() -> None:
    text = "hi😀there"
    assert truncate_utf8(text, 4) == ("hi", True)
    assert truncate_utf8(text, 11) == (text, False)

    now = datetime.now(UTC)
    batch = QuarantinedBatch(
        batch_id=uuid4(), run_id=uuid4(), source_id="hn-frontpage", selector_version="1.0.0",
        item_count=1, source_url="https://news.ycombinator.com/news", content_type="text/html",
        raw_payload="x" * MAX_RAW_PAYLOAD_BYTES, dom_snippet="y" * MAX_DOM_SNIPPET_BYTES,
        created_at=now,
    )
    assert (batch.source_url, batch.content_type) == (
        "https://news.ycombinator.com/news", "text/html"
    )
    with pytest.raises(ValidationError):
        QuarantinedBatch(
            batch_id=uuid4(), run_id=uuid4(), source_id="hn-frontpage", selector_version="1.0.0",
            item_count=1, raw_payload="x" * (MAX_RAW_PAYLOAD_BYTES + 1), created_at=now,
        )
    with pytest.raises(ValidationError):
        QuarantinedBatch(
            batch_id=uuid4(), run_id=uuid4(), source_id="hn-frontpage", selector_version="1.0.0",
            item_count=1, dom_snippet="y" * (MAX_DOM_SNIPPET_BYTES + 1), created_at=now,
        )

    violations = (ContractViolation(rule_name="null_rate", message="Missing body"),)
    for attempt in (1, 2, 3):
        report = FailureReport(
            source_id="hn-frontpage", run_id=uuid4(), selector_version="1.0.0",
            attempt_number=attempt, violations=violations, dom_snippet="y" * MAX_DOM_SNIPPET_BYTES,
        )
        assert report.attempt_number == attempt
    for bad_attempt in (0, 4):
        with pytest.raises(ValidationError):
            FailureReport(
                source_id="hn-frontpage", run_id=uuid4(), selector_version="1.0.0",
                attempt_number=bad_attempt, violations=violations,
            )
    with pytest.raises(ValidationError):
        FailureReport(
            source_id="hn-frontpage", run_id=uuid4(), selector_version="1.0.0",
            attempt_number=1, violations=violations, dom_snippet="y" * (MAX_DOM_SNIPPET_BYTES + 1),
        )
