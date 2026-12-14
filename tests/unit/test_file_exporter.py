from __future__ import annotations

import csv
from datetime import UTC, datetime
from pathlib import Path

import pytest

from faramir.domain import Mention
from faramir.infrastructure.exports import (
    CsvExporter,
    JsonlExporter,
    atomic_write_file,
    format_csv_cell_value,
    sanitize_csv_cell,
)
from faramir.ports import Exporter

EXPECTED_CSV_HEADERS = [
    "source_id",
    "external_id",
    "canonical_url",
    "thread_id",
    "author_handle",
    "published_at",
    "fetched_at",
    "title",
    "body",
    "rating",
    "tags",
    "content_hash",
    "simhash",
    "near_dup_cluster_id",
    "selector_version",
]

_VALID_HASH = "a" * 64


def _make_mention(
    *,
    external_id: str = "item-123",
    author_handle: str | None = "alice",
    published_at: datetime | None = datetime(2026, 2, 1, 10, 30, 0, tzinfo=UTC),
    title: str | None = "Faramir launch",
    body: str = "Public signal ingestion engine",
    rating: float | None = 4.5,
    tags: tuple[str, ...] = ("release", "python"),
    simhash: int = 1234567890123456789,
    thread_id: str | None = "thread-1",
    near_dup_cluster_id: str | None = "cluster-7",
) -> Mention:
    return Mention(
        source_id="hn-frontpage",
        external_id=external_id,
        canonical_url="https://news.ycombinator.com/item?id=123",
        thread_id=thread_id,
        author_handle=author_handle,
        published_at=published_at,
        fetched_at=datetime(2026, 2, 1, 11, 0, 0, tzinfo=UTC),
        title=title,
        body=body,
        rating=rating,
        tags=tags,
        content_hash=_VALID_HASH,
        simhash=simhash,
        near_dup_cluster_id=near_dup_cluster_id,
        selector_version="v1",
    )


def test_exporters_implement_exporter_protocol() -> None:
    assert isinstance(JsonlExporter(), Exporter)
    assert isinstance(CsvExporter(), Exporter)


def test_jsonl_exporter_writes_nested_dirs_and_round_trips(tmp_path: Path) -> None:
    dest = tmp_path / "nested" / "dir" / "mentions.jsonl"
    m1 = _make_mention(external_id="item-1", title="First")
    m2 = _make_mention(external_id="item-2", title=None, published_at=None, rating=None)

    count = JsonlExporter().export([m1, m2], str(dest))

    assert count == 2
    lines = dest.read_text(encoding="utf-8").splitlines()
    assert len(lines) == 2
    assert Mention.model_validate_json(lines[0]) == m1
    assert Mention.model_validate_json(lines[1]) == m2


def test_jsonl_exporter_empty_batch(tmp_path: Path) -> None:
    dest = tmp_path / "empty" / "mentions.jsonl"

    count = JsonlExporter().export([], str(dest))

    assert count == 0
    assert dest.read_text(encoding="utf-8") == ""


def test_csv_exporter_writes_canonical_header_and_formats_fields(tmp_path: Path) -> None:
    dest = tmp_path / "nested" / "exports" / "mentions.csv"
    m1 = _make_mention()
    m2 = _make_mention(
        external_id="item-2",
        thread_id=None,
        author_handle=None,
        published_at=None,
        title=None,
        rating=0.0,
        tags=("only-tag",),
        simhash=0,
        near_dup_cluster_id=None,
    )

    count = CsvExporter().export([m1, m2], str(dest))

    assert count == 2
    with dest.open("r", encoding="utf-8", newline="") as fh:
        rows = list(csv.reader(fh))

    assert len(rows) == 3
    assert rows[0] == EXPECTED_CSV_HEADERS
    assert len(rows[0]) == 15

    assert rows[1] == [
        "hn-frontpage",
        "item-123",
        "https://news.ycombinator.com/item?id=123",
        "thread-1",
        "alice",
        "2026-02-01T10:30:00+00:00",
        "2026-02-01T11:00:00+00:00",
        "Faramir launch",
        "Public signal ingestion engine",
        "4.5",
        "release|python",
        _VALID_HASH,
        "1234567890123456789",
        "cluster-7",
        "v1",
    ]
    assert rows[2] == [
        "hn-frontpage",
        "item-2",
        "https://news.ycombinator.com/item?id=123",
        "",
        "",
        "",
        "2026-02-01T11:00:00+00:00",
        "",
        "Public signal ingestion engine",
        "0.0",
        "only-tag",
        _VALID_HASH,
        "0",
        "",
        "v1",
    ]


def test_csv_exporter_empty_batch_writes_header_only(tmp_path: Path) -> None:
    dest = tmp_path / "empty" / "mentions.csv"

    count = CsvExporter().export([], str(dest))

    assert count == 0
    with dest.open("r", encoding="utf-8", newline="") as fh:
        rows = list(csv.reader(fh))
    assert rows == [EXPECTED_CSV_HEADERS]


@pytest.mark.parametrize(
    "payload",
    [
        "=CMD()",
        "+1",
        "-alert",
        "@SUM(A1)",
        "\t=1+1",
        "\r+2",
        "  =EVIL()",
    ],
)
def test_csv_exporter_neutralizes_formula_injection_on_text_fields(
    tmp_path: Path, payload: str
) -> None:
    dest = tmp_path / "sanitized.csv"
    mention = _make_mention(
        title=payload,
        body=payload,
        author_handle=payload,
        tags=(payload, "safe"),
        rating=4.5,
        simhash=9876543210,
    )

    count = CsvExporter().export([mention], str(dest))

    assert count == 1
    with dest.open("r", encoding="utf-8", newline="") as fh:
        rows = list(csv.reader(fh))

    row = dict(zip(rows[0], rows[1], strict=True))
    expected = f"'{payload}"
    assert row["title"] == expected
    assert row["body"] == expected
    assert row["author_handle"] == expected
    assert row["tags"] == f"'{payload}|safe"
    assert row["rating"] == "4.5"
    assert row["simhash"] == "9876543210"


def test_csv_exporter_extra_fields_columns_collision_lists_and_formula_safety(
    tmp_path: Path,
) -> None:
    dest = tmp_path / "products.csv"
    m1 = _make_mention(external_id="p-1").model_copy(
        update={
            "schema_preset": "product",
            "extra_fields": {
                "price": 51.77,
                "in_stock": True,
                "categories": ["poetry", "classics"],
                "title": "Custom subtitle",
                "rating": "=CMD('calc')",
                "note": "+1+1",
            },
        }
    )
    m2 = _make_mention(external_id="p-2").model_copy(
        update={
            "schema_preset": "product",
            "extra_fields": {"price": 19.5, "in_stock": False},
        }
    )

    count = CsvExporter().export([m1, m2], str(dest))
    assert count == 2

    with dest.open("r", encoding="utf-8", newline="") as fh:
        rows = list(csv.reader(fh))

    headers = rows[0]
    assert headers[:15] == EXPECTED_CSV_HEADERS
    assert headers[15:] == [
        "categories",
        "in_stock",
        "note",
        "price",
        "extra_rating",
        "extra_title",
    ]
    assert len(headers) == len(set(h.lower() for h in headers))

    row1 = dict(zip(headers, rows[1], strict=True))
    row2 = dict(zip(headers, rows[2], strict=True))
    assert row1["price"] == "51.77"
    assert row1["in_stock"] == "true"
    assert row1["categories"] == "poetry|classics"
    assert row1["extra_title"] == "Custom subtitle"
    assert row1["extra_rating"] == "'=CMD('calc')"
    assert row1["note"] == "'+1+1"

    assert row2["price"] == "19.5"
    assert row2["in_stock"] == "false"
    assert row2["categories"] == ""
    assert row2["extra_title"] == ""
    assert b"\r\r\n" not in dest.read_bytes()


def test_public_csv_helpers_and_atomic_write_file(tmp_path: Path) -> None:
    assert sanitize_csv_cell(None) == ""
    assert sanitize_csv_cell("=SUM(A1)") == "'=SUM(A1)"
    assert format_csv_cell_value(True) == "true"
    assert format_csv_cell_value(("a", "b")) == "a|b"
    assert format_csv_cell_value(datetime(2026, 2, 1, 10, 0, tzinfo=UTC)) == (
        "2026-02-01T10:00:00+00:00"
    )

    dest = tmp_path / "nested" / "atomic.txt"
    written = atomic_write_file(dest, "line1\r\nline2\r\n")
    assert written == dest
    assert dest.read_bytes() == b"line1\r\nline2\r\n"
    assert list(dest.parent.glob("*.tmp")) == []


