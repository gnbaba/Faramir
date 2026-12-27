from __future__ import annotations

import ast
import csv
import json
import os
import subprocess
import sys
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import pytest
import yaml
from pydantic import ValidationError
from typer.testing import CliRunner

from faramir.domain import (
    ConnectorType,
    Mention,
    RunStatus,
    ScrapeRun,
)
from faramir.domain.compile import (
    CORE_COMPILE_COLUMNS,
    DEFAULT_COMPILE_CORE_COLUMNS,
    CompiledDataset,
    CompileDedupeMode,
    CompileFilter,
    CompileFormat,
    CompileRecipe,
    CompileSortOrder,
    resolve_compile_columns,
)
from faramir.domain.exceptions import RecipeError
from faramir.infrastructure.db.sqlite import (
    SqliteDatabase,
    SqliteMentionRepository,
    SqliteRunRepository,
)
from faramir.infrastructure.exports.compile_writers import (
    escape_markdown_cell,
    format_markdown_link,
    write_compiled_dataset,
)
from faramir.infrastructure.recipes import (
    list_recipes,
    load_recipe,
    resolve_recipe_output_path,
    save_recipe,
)
from faramir.interfaces import cli as cli_mod
from faramir.interfaces.bootstrap import ensure_migrations_applied
from faramir.pipeline.compiler import MentionCompiler

_RUNNER = CliRunner()
_BASE_TIME = datetime(2026, 12, 1, 12, 0, tzinfo=UTC)


def _make_mention(
    *,
    source_id: str = "src-a",
    external_id: str = "ext-1",
    canonical_url: str = "https://example.com/item-1",
    published_at: datetime | None = _BASE_TIME,
    fetched_at: datetime = _BASE_TIME,
    title: str | None = "Sample Title",
    body: str = "Sample body",
    rating: float | None = 4.5,
    tags: tuple[str, ...] = ("alpha",),
    near_dup_cluster_id: str | None = None,
    schema_preset: str = "mention",
    extra_fields: dict[str, Any] | None = None,
) -> Mention:
    return Mention(
        source_id=source_id,
        external_id=external_id,
        canonical_url=canonical_url,
        published_at=published_at,
        fetched_at=fetched_at,
        title=title,
        body=body,
        rating=rating,
        tags=tags,
        content_hash="a" * 64,
        simhash=12345,
        near_dup_cluster_id=near_dup_cluster_id,
        selector_version="1.0.0+deadbeef",
        schema_preset=schema_preset,
        extra_fields=extra_fields or {},
    )


class _InMemoryMentionRepo:
    def __init__(self, mentions: Sequence[Mention]) -> None:
        self._mentions = tuple(mentions)
        self.last_list_kwargs: dict[str, Any] | None = None

    def upsert_batch(self, mentions: Sequence[Mention], run_id: UUID) -> int:
        return len(mentions)

    def find_existing_urls(self, urls: Sequence[str]) -> Mapping[str, tuple[str, str]]:
        return {}

    def find_recent_simhashes(self, since: datetime) -> Sequence[Any]:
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
        self.last_list_kwargs = {
            "source_id": source_id,
            "source_ids": source_ids,
            "presets": presets,
            "since": since,
            "until": until,
            "tag": tag,
            "tags": tags,
            "search": search,
            "limit": limit,
            "offset": offset,
        }
        items = list(self._mentions)
        if source_id is not None:
            items = [m for m in items if m.source_id == source_id]
        if source_ids is not None:
            if not source_ids:
                return ()
            src_set = set(source_ids)
            items = [m for m in items if m.source_id in src_set]
        if presets is not None:
            if not presets:
                return ()
            p_set = set(presets)
            items = [m for m in items if m.schema_preset in p_set]
        if since is not None:
            items = [m for m in items if m.fetched_at >= since]
        if until is not None:
            items = [m for m in items if m.fetched_at <= until]
        if tag is not None and tag.strip():
            items = [m for m in items if tag.strip() in m.tags]
        if tags is not None:
            if not tags:
                return ()
            t_set = set(tags)
            items = [m for m in items if any(t in t_set for t in m.tags)]
        if search is not None and search.strip():
            needle = search.strip().lower()
            items = [
                m
                for m in items
                if needle in (m.title or "").lower() or needle in m.body.lower()
            ]
        return tuple(items[offset : offset + limit])

    def list_extra_field_keys(
        self, *, source_ids: Sequence[str] | None = None
    ) -> tuple[str, ...]:
        items = self._mentions
        if source_ids is not None:
            if not source_ids:
                return ()
            src_set = set(source_ids)
            items = tuple(m for m in items if m.source_id in src_set)
        return tuple(sorted({key for m in items for key in m.extra_fields}))

    def get_by_key(self, source_id: str, external_id: str) -> Mention | None:
        return next(
            (
                m
                for m in self._mentions
                if m.source_id == source_id and m.external_id == external_id
            ),
            None,
        )

    def find_by_keys(
        self, source_id: str, external_ids: Sequence[str]
    ) -> Mapping[str, Mention]:
        wanted = set(external_ids)
        return {
            m.external_id: m
            for m in self._mentions
            if m.source_id == source_id and m.external_id in wanted
        }

    def count_by_source(self, source_id: str | None = None) -> Mapping[str, int]:
        counts: dict[str, int] = {}
        for m in self._mentions:
            if source_id is not None and m.source_id != source_id:
                continue
            counts[m.source_id] = counts.get(m.source_id, 0) + 1
        return counts


# --- 1. Domain & Security Validation ---


@pytest.mark.parametrize(
    "bad_slug",
    [
        "",
        "a",
        "UpperCase",
        "-leading-dash",
        "_leading_underscore",
        "bad slug",
        "../escape",
        "a/b",
        "a" * 65,
    ],
)
def test_compile_recipe_rejects_invalid_slugs(bad_slug: str) -> None:
    with pytest.raises(ValidationError):
        CompileRecipe(name=bad_slug)


@pytest.mark.parametrize(
    "bad_filename",
    [
        "",
        " leading.csv",
        "trailing.csv ",
        "trailing-dot.",
        "../.env",
        "/etc/passwd",
        r"C:\evil.csv",
        "CON.md",
        "con.csv",
        "NUL",
        "PRN.jsonl",
        "AUX.md",
        "COM1.csv",
        "LPT9.md",
        "foo/bar.csv",
        r"foo\bar.csv",
        "bad\x00name.csv",
        "drive:file.csv",
    ],
)
def test_compile_recipe_rejects_unsafe_output_filenames(bad_filename: str) -> None:
    with pytest.raises(ValidationError):
        CompileRecipe(name="safe-recipe", output_filename=bad_filename)


def test_resolve_recipe_output_path_enforces_exports_boundary(tmp_path: Path) -> None:
    exports_dir = tmp_path / "exports"
    recipe = CompileRecipe(
        name="weekly-digest",
        format=CompileFormat.OBSIDIAN,
        output_filename="weekly-digest.md",
    )
    resolved = resolve_recipe_output_path(exports_dir, recipe)
    assert resolved.is_relative_to(exports_dir.resolve())
    assert resolved.name == "weekly-digest.md"

    default_recipe = CompileRecipe(name="daily-csv", format=CompileFormat.CSV)
    default_resolved = resolve_recipe_output_path(
        exports_dir, default_recipe, now=datetime(2026, 12, 15, 8, 30, 45, tzinfo=UTC)
    )
    assert default_resolved.is_relative_to(exports_dir.resolve())
    assert default_resolved.name == "daily-csv-20261215-083045.csv"


# --- 2. Column Specifier Resolution ---


def test_resolve_compile_columns_disambiguation_shorthand_and_dedupe() -> None:
    resolved = resolve_compile_columns(
        ["title", "rating", "extra.rating", "price", "extra.price", "canonical_url"]
    )
    assert [(c.specifier, c.is_extra, c.key, c.header) for c in resolved] == [
        ("title", False, "title", "title"),
        ("rating", False, "rating", "rating"),
        ("extra.rating", True, "rating", "extra_rating"),
        ("extra.price", True, "price", "price"),
        ("canonical_url", False, "canonical_url", "canonical_url"),
    ]
    # Zero duplicate headers even case-insensitively
    headers_lower = [c.header.lower() for c in resolved]
    assert len(headers_lower) == len(set(headers_lower))


def test_resolve_compile_columns_defaults_when_empty() -> None:
    resolved = resolve_compile_columns((), available_extra_keys=("sku", "price", "rating"))
    headers = tuple(c.header for c in resolved)
    assert headers == (*DEFAULT_COMPILE_CORE_COLUMNS, "price", "extra_rating", "sku")
    assert all(col in CORE_COMPILE_COLUMNS for col in DEFAULT_COMPILE_CORE_COLUMNS)


# --- 3. Cross-Source Deduplication & Deterministic Sorting ---


def test_compiler_deduplication_modes_and_deterministic_tie_breaker() -> None:
    older_utc = datetime(2026, 12, 1, 10, 0, tzinfo=UTC)
    # Offset-aware non-UTC equivalent to 11:00 UTC (newer than 10:00 UTC)
    newer_plus2 = datetime(2026, 12, 1, 13, 0, tzinfo=timezone(timedelta(hours=2)))

    # Same canonical URL across two sources: newer fetched_at must win
    m_old = _make_mention(
        source_id="src-a",
        external_id="a-1",
        canonical_url="https://example.com/shared",
        fetched_at=older_utc,
        published_at=older_utc,
        title="Older version",
        extra_fields={"price": 10.0},
    )
    m_new = _make_mention(
        source_id="src-b",
        external_id="b-1",
        canonical_url="https://example.com/shared",
        fetched_at=newer_plus2,
        published_at=older_utc,
        title="Newer version",
        extra_fields={"price": 12.0},
    )
    # Same fetched_at + published_at in same near-dup cluster: richer extra_fields must win
    m_sparse = _make_mention(
        source_id="src-a",
        external_id="a-2",
        canonical_url="https://example.com/cluster-1a",
        fetched_at=older_utc,
        published_at=older_utc,
        title="Sparse cluster item",
        near_dup_cluster_id="cluster-42",
        extra_fields={"price": 20.0},
    )
    m_rich = _make_mention(
        source_id="src-b",
        external_id="b-2",
        canonical_url="https://example.com/cluster-1b",
        fetched_at=older_utc,
        published_at=older_utc,
        title="Rich cluster item",
        near_dup_cluster_id="cluster-42",
        extra_fields={"price": 20.0, "availability": "in_stock"},
    )
    # Two unique unclustered items (near_dup_cluster_id=None) must NOT be collapsed together
    m_unclustered_1 = _make_mention(
        source_id="src-a",
        external_id="a-3",
        canonical_url="https://example.com/unique-1",
        fetched_at=older_utc,
        published_at=older_utc,
        title="Unique 1",
        near_dup_cluster_id=None,
    )
    m_unclustered_2 = _make_mention(
        source_id="src-b",
        external_id="b-3",
        canonical_url="https://example.com/unique-2",
        fetched_at=older_utc,
        published_at=older_utc,
        title="Unique 2",
        near_dup_cluster_id=None,
    )

    repo = _InMemoryMentionRepo(
        [m_old, m_new, m_sparse, m_rich, m_unclustered_1, m_unclustered_2]
    )
    compiler = MentionCompiler(repo)

    # Mode: NONE keeps all 6
    none_ds = compiler.preview(
        CompileRecipe(
            name="none-mode",
            columns=("title", "source_id"),
            filters=CompileFilter(deduplicate=CompileDedupeMode.NONE),
        )
    )
    assert len(none_ds.rows) == 6
    assert none_ds.duplicates_removed == 0

    # Mode: CANONICAL_URL drops 1 (older shared URL), keeps 5
    url_ds = compiler.preview(
        CompileRecipe(
            name="url-mode",
            columns=("title", "source_id"),
            filters=CompileFilter(deduplicate=CompileDedupeMode.CANONICAL_URL),
        )
    )
    assert len(url_ds.rows) == 5
    assert url_ds.duplicates_removed == 1
    titles_url = {row["title"] for row in url_ds.rows}
    assert "Newer version" in titles_url
    assert "Older version" not in titles_url

    # Mode: NEAR_DUP_CLUSTER_ID drops 2 (shared URL + sparse cluster item), keeps both unclustered
    cluster_ds = compiler.preview(
        CompileRecipe(
            name="cluster-mode",
            columns=("title", "source_id"),
            filters=CompileFilter(deduplicate=CompileDedupeMode.NEAR_DUP_CLUSTER_ID),
        )
    )
    assert len(cluster_ds.rows) == 4
    assert cluster_ds.duplicates_removed == 2
    titles_cluster = {row["title"] for row in cluster_ds.rows}
    assert titles_cluster == {"Newer version", "Rich cluster item", "Unique 1", "Unique 2"}


def test_compiler_naive_aware_utc_safety_and_sort_orders() -> None:
    t1 = datetime(2026, 12, 1, 9, 0, tzinfo=UTC)
    t2 = datetime(2026, 12, 1, 10, 0, tzinfo=UTC)
    t3 = datetime(2026, 12, 1, 11, 0, tzinfo=UTC)
    # Bypass Pydantic validator via model_construct to verify compiler naive/aware UTC safety
    m_naive = Mention.model_construct(
        source_id="src-b",
        external_id="e-1",
        canonical_url="https://example.com/1",
        thread_id=None,
        author_handle=None,
        published_at=datetime(2026, 12, 1, 11, 0),  # naive
        fetched_at=datetime(2026, 12, 1, 9, 0),  # naive
        title="Item B",
        body="Body B",
        rating=None,
        tags=(),
        content_hash="a" * 64,
        simhash=1,
        near_dup_cluster_id=None,
        selector_version="1.0.0",
        schema_preset="mention",
        extra_fields={},
        raw_meta={},
    )
    m_a = _make_mention(
        source_id="src-a",
        external_id="e-2",
        canonical_url="https://example.com/2",
        published_at=t1,
        fetched_at=t3,
        title="Item A",
    )
    m_c = _make_mention(
        source_id="src-c",
        external_id="e-3",
        canonical_url="https://example.com/3",
        published_at=t2,
        fetched_at=t2,
        title="Item C",
    )

    compiler = MentionCompiler(_InMemoryMentionRepo([m_naive, m_a, m_c]))

    pub_ds = compiler.preview(
        CompileRecipe(
            name="sort-pub",
            columns=("title",),
            filters=CompileFilter(sort_order=CompileSortOrder.PUBLISHED_DESC),
        )
    )
    assert [r["title"] for r in pub_ds.rows] == ["Item B", "Item C", "Item A"]

    fetched_ds = compiler.preview(
        CompileRecipe(
            name="sort-fetch",
            columns=("title",),
            filters=CompileFilter(sort_order=CompileSortOrder.FETCHED_DESC),
        )
    )
    assert [r["title"] for r in fetched_ds.rows] == ["Item A", "Item C", "Item B"]

    src_ds = compiler.preview(
        CompileRecipe(
            name="sort-src",
            columns=("title",),
            filters=CompileFilter(sort_order=CompileSortOrder.SOURCE_ASC),
        )
    )
    assert [r["title"] for r in src_ds.rows] == ["Item A", "Item B", "Item C"]


# --- 4. Writers & Security Injection Guards ---


def test_csv_writer_neutralizes_formulas_avoids_duplicate_headers_and_double_crlf(
    tmp_path: Path,
) -> None:
    m1 = _make_mention(
        source_id="shop-1",
        external_id="p-1",
        title="=CMD('calc')",
        rating=4.8,
        extra_fields={"rating": "+1+1", "price": 19.99},
    )
    recipe = CompileRecipe(
        name="products-csv",
        format=CompileFormat.CSV,
        columns=("title", "rating", "extra.rating", "price"),
    )
    dataset = MentionCompiler(_InMemoryMentionRepo([m1])).preview(recipe)
    dest = tmp_path / "out.csv"
    result = write_compiled_dataset(dataset, recipe, dest)

    assert result.row_count == 1
    assert result.columns_written == ("title", "rating", "extra_rating", "price")
    raw_bytes = dest.read_bytes()
    assert b"\r\r\n" not in raw_bytes

    with dest.open("r", encoding="utf-8", newline="") as fh:
        rows = list(csv.reader(fh))
    assert rows[0] == ["title", "rating", "extra_rating", "price"]
    assert rows[1] == ["'=CMD('calc')", "4.8", "'+1+1", "19.99"]


def test_jsonl_writer_projects_exact_columns(tmp_path: Path) -> None:
    m1 = _make_mention(
        source_id="shop-1",
        external_id="p-1",
        title="Book A",
        extra_fields={"price": 25.0},
    )
    recipe = CompileRecipe(
        name="products-jsonl",
        format=CompileFormat.JSONL,
        columns=("title", "price", "published_at"),
    )
    dataset = MentionCompiler(_InMemoryMentionRepo([m1])).preview(recipe)
    dest = tmp_path / "out.jsonl"
    result = write_compiled_dataset(dataset, recipe, dest)

    assert result.row_count == 1
    lines = dest.read_text(encoding="utf-8").splitlines()
    assert len(lines) == 1
    parsed = json.loads(lines[0])
    assert list(parsed.keys()) == ["title", "price", "published_at"]
    assert parsed["title"] == "Book A"
    assert parsed["price"] == 25.0


def test_markdown_writer_escapes_pipes_newlines_links_and_rejects_javascript(
    tmp_path: Path,
) -> None:
    assert escape_markdown_cell("a|b\nc\r\nd") == r"a\|b c d"
    assert (
        format_markdown_link("[evil](x)", "https://example.com/a(b)")
        == r"[\[evil\](x)](https://example.com/a%28b%29)"
    )
    assert format_markdown_link("Click me", "javascript:alert(1)") == "Click me"

    cols = resolve_compile_columns(["title", "canonical_url", "body"])
    dataset = CompiledDataset(
        rows=(
            {
                "title": "[evil](x) | line1\nline2",
                "canonical_url": "https://example.com/item(1)",
                "body": "Col A | Col B\nNext line",
            },
            {
                "title": "Bad Link Row",
                "canonical_url": "javascript:alert(1)",
                "body": "Safe text",
            },
        ),
        columns=cols,
        sources_included=("src-a",),
        duplicates_removed=0,
        total_matched=2,
    )
    recipe = CompileRecipe(name="md-test", format=CompileFormat.MARKDOWN)
    dest = tmp_path / "digest.md"
    write_compiled_dataset(dataset, recipe, dest)
    text = dest.read_text(encoding="utf-8")

    assert r"[\[evil\](x) \| line1 line2](https://example.com/item%281%29)" in text
    assert r"Col A \| Col B Next line" in text
    assert "](javascript:" not in text
    assert "javascript:alert(1)" in text


def test_obsidian_frontmatter_yaml_round_trips_adversarial_metadata(tmp_path: Path) -> None:
    adversarial_desc = 'Weekly "Digest": v1\n---\nInjected: true'
    adversarial_tag = 'tag: "quoted"\n---\nbad'
    m1 = _make_mention(
        source_id="src-a",
        external_id="e-1",
        title="Item | with\nnewline",
        canonical_url="https://example.com/post(42)",
        tags=(adversarial_tag,),
    )
    recipe = CompileRecipe(
        name="obsidian-digest",
        description=adversarial_desc,
        format=CompileFormat.OBSIDIAN,
        columns=("title", "canonical_url", "schema_preset"),
        filters=CompileFilter(tags=(adversarial_tag,)),
    )
    dataset = MentionCompiler(_InMemoryMentionRepo([m1])).preview(recipe)
    dest = tmp_path / "obsidian.md"
    write_compiled_dataset(dataset, recipe, dest, compiled_at=_BASE_TIME)

    raw = dest.read_text(encoding="utf-8")
    assert raw.startswith("---\n")
    # Split out frontmatter delimited by top-level closing `---` line
    body_lines = raw.splitlines()
    closing_idx = next(i for i in range(1, len(body_lines)) if body_lines[i] == "---")
    frontmatter_text = "\n".join(body_lines[1:closing_idx])
    meta = yaml.safe_load(frontmatter_text)

    assert meta["title"] == adversarial_desc
    assert meta["recipe"] == "obsidian-digest"
    assert meta["compiled_at"] == _BASE_TIME.isoformat()
    assert meta["row_count"] == 1
    assert meta["sources"] == ["src-a"]
    assert meta["presets"] == ["mention"]
    assert "faramir" in meta["tags"]
    assert adversarial_tag in meta["tags"]


# --- 5. Saved Recipes Round-Trip & DIP Isolation ---


def test_recipes_save_load_list_atomic_round_trip(tmp_path: Path) -> None:
    recipes_dir = tmp_path / "recipes"
    r1 = CompileRecipe(
        name="beta-digest",
        description="Beta digest",
        format=CompileFormat.OBSIDIAN,
        columns=("title", "extra.price"),
        filters=CompileFilter(source_ids=("src-a", "src-b"), limit=50),
        output_filename="beta.md",
    )
    r2 = CompileRecipe(
        name="alpha-csv",
        format=CompileFormat.CSV,
    )
    p1 = save_recipe(recipes_dir, r1)
    p2 = save_recipe(recipes_dir, r2)
    assert p1.name == "beta-digest.yaml"
    assert p2.name == "alpha-csv.yaml"

    loaded = load_recipe(recipes_dir, "beta-digest")
    assert loaded == r1

    all_recipes = list_recipes(recipes_dir)
    assert [r.name for r in all_recipes] == ["alpha-csv", "beta-digest"]

    with pytest.raises(RecipeError):
        load_recipe(recipes_dir, "../escape")
    with pytest.raises(RecipeError, match="not found"):
        load_recipe(recipes_dir, "missing-slug")


def test_domain_compile_and_pipeline_compiler_have_zero_forbidden_imports() -> None:
    src_root = Path(__file__).resolve().parents[2] / "src" / "faramir"
    forbidden = {"yaml", "textual", "rich", "httpx", "psycopg", "typer"}
    for rel in ("domain/compile.py", "pipeline/compiler.py"):
        py_file = src_root / rel
        tree = ast.parse(py_file.read_text(encoding="utf-8"))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                roots = {alias.name.split(".")[0] for alias in node.names}
                assert roots.isdisjoint(forbidden), f"{rel}: {roots & forbidden}"
            elif isinstance(node, ast.ImportFrom) and node.module:
                assert not node.module.startswith("faramir.infrastructure"), (
                    f"{rel}: imports {node.module}"
                )
                root = node.module.split(".")[0]
                assert root not in forbidden, f"{rel}: {root}"

    script = (
        "import sys, faramir.domain.compile, faramir.pipeline.compiler; "
        f"bad = {sorted(forbidden)!r}; "
        "loaded = [m for m in sys.modules if m in bad or m.startswith('faramir.infrastructure')]; "
        "assert not loaded, f'Forbidden modules loaded: {loaded}'"
    )
    subprocess.run(
        [sys.executable, "-c", script],
        check=True,
        env={**os.environ, "PYTHONPATH": str(src_root.parent)},
    )


# --- 6. CLI `faramir compile` End-to-End ---


def _seed_cli_sqlite_workspace(tmp_path: Path) -> tuple[Path, Path]:
    db_path = tmp_path / "faramir.db"
    db_url = f"sqlite:///{db_path.as_posix()}"
    config_path = tmp_path / "config.yaml"
    config_path.write_text(
        f'database_url: "{db_url}"\n'
        "sources:\n"
        "  - source_id: shop-a\n"
        "    connector_type: static_html\n"
        '    base_url: "https://shop-a.example.com"\n'
        "  - source_id: shop-b\n"
        "    connector_type: static_html\n"
        '    base_url: "https://shop-b.example.com"\n',
        encoding="utf-8",
    )
    with SqliteDatabase(db_url) as db:
        ensure_migrations_applied(db)
        run_repo = SqliteRunRepository(db)
        mention_repo = SqliteMentionRepository(db)
        run_id = uuid4()
        run_repo.create_run(
            ScrapeRun(
                run_id=run_id,
                source_id="shop-a",
                connector_type=ConnectorType.STATIC_HTML,
                selector_version="1.0.0+deadbeef",
                started_at=_BASE_TIME,
                finished_at=_BASE_TIME,
                status=RunStatus.SUCCEEDED,
                items_fetched=3,
                items_upserted=3,
            )
        )
        mention_repo.upsert_batch(
            [
                _make_mention(
                    source_id="shop-a",
                    external_id="a-1",
                    canonical_url="https://example.com/shared",
                    fetched_at=_BASE_TIME,
                    title="Book Old",
                    schema_preset="product",
                    tags=("books",),
                    extra_fields={"price": 19.5, "rating": "4 stars"},
                ),
                _make_mention(
                    source_id="shop-b",
                    external_id="b-1",
                    canonical_url="https://example.com/shared",
                    fetched_at=_BASE_TIME + timedelta(minutes=10),
                    title="Book Fresh",
                    schema_preset="product",
                    tags=("books",),
                    extra_fields={"price": 21.0, "rating": "5 stars"},
                ),
                _make_mention(
                    source_id="shop-b",
                    external_id="b-2",
                    canonical_url="https://example.com/unique",
                    fetched_at=_BASE_TIME + timedelta(minutes=5),
                    title="Unique Item",
                    schema_preset="article",
                    tags=("news",),
                    extra_fields={"price": 9.0},
                ),
            ],
            run_id,
        )
    return config_path, db_path


def test_cli_compile_end_to_end_recipes_offline_and_lightweight_db(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    config_path, _ = _seed_cli_sqlite_workspace(tmp_path)

    # Prove `faramir compile` uses lightweight `build_db_container` and NEVER `build_container`
    def _forbid_full_container(*args: Any, **kwargs: Any) -> Any:
        raise AssertionError("faramir compile must use build_db_container, not build_container")

    monkeypatch.setattr(cli_mod, "build_container", _forbid_full_container)

    # 1) Compile CSV + save recipe; verify explicit --output is NOT persisted into recipe YAML
    csv_out = tmp_path / "custom_out.csv"
    res_csv = _RUNNER.invoke(
        cli_mod.app,
        [
            "compile",
            "--config",
            str(config_path),
            "--sources",
            "shop-a,shop-b",
            "--preset",
            "product",
            "--columns",
            "title,price,extra.rating,canonical_url",
            "--format",
            "csv",
            "--output",
            str(csv_out),
            "--save-recipe",
            "book-prices",
        ],
    )
    assert res_csv.exit_code == 0, res_csv.output
    assert csv_out.is_file()
    with csv_out.open("r", encoding="utf-8", newline="") as fh:
        rows = list(csv.reader(fh))
    assert rows[0] == ["title", "price", "extra_rating", "canonical_url"]
    assert len(rows) == 2  # deduped across shop-a and shop-b
    assert rows[1][0] == "Book Fresh"
    assert rows[1][1] == "21.0"

    saved_recipe = load_recipe(tmp_path / "recipes", "book-prices")
    assert saved_recipe.output_filename is None  # arbitrary --output was NOT saved

    # 2) Re-run saved recipe with --format obsidian override into default exports/ dir
    res_obs = _RUNNER.invoke(
        cli_mod.app,
        [
            "compile",
            "--config",
            str(config_path),
            "--recipe",
            "book-prices",
            "--format",
            "obsidian",
        ],
    )
    assert res_obs.exit_code == 0, res_obs.output
    exported_md = list((tmp_path / "exports").glob("book-prices-*.md"))
    assert len(exported_md) == 1
    md_text = exported_md[0].read_text(encoding="utf-8")
    assert md_text.startswith("---\n")
    assert "Book Fresh" in md_text

    # 3) --list-recipes runs 100% offline without opening any DB connection
    def _forbid_db(*args: Any, **kwargs: Any) -> Any:
        raise AssertionError("--list-recipes must not open any DB connection")

    monkeypatch.setattr(cli_mod, "build_db_container", _forbid_db)
    res_list = _RUNNER.invoke(
        cli_mod.app,
        ["compile", "--config", str(config_path), "--list-recipes"],
    )
    assert res_list.exit_code == 0, res_list.output
    assert "book-prices" in res_list.output


def test_cli_compile_xlsx_and_rss_round_trip(tmp_path: Path) -> None:
    import io

    import feedparser
    import openpyxl

    config_path, _ = _seed_cli_sqlite_workspace(tmp_path)

    xlsx_out = tmp_path / "books.xlsx"
    res_xlsx = _RUNNER.invoke(
        cli_mod.app,
        [
            "compile",
            "--config",
            str(config_path),
            "--sources",
            "shop-a,shop-b",
            "--format",
            "xlsx",
            "--output",
            str(xlsx_out),
        ],
    )
    assert res_xlsx.exit_code == 0, res_xlsx.output
    assert xlsx_out.is_file()
    wb = openpyxl.load_workbook(xlsx_out)
    ws = wb.active
    assert ws is not None
    assert ws.max_row == 3  # 1 header + 2 deduped items

    rss_out = tmp_path / "books.xml"
    res_rss = _RUNNER.invoke(
        cli_mod.app,
        [
            "compile",
            "--config",
            str(config_path),
            "--sources",
            "shop-a,shop-b",
            "--format",
            "rss",
            "--output",
            str(rss_out),
        ],
    )
    assert res_rss.exit_code == 0, res_rss.output
    assert rss_out.is_file()
    parsed = feedparser.parse(io.BytesIO(rss_out.read_bytes()))
    assert parsed.bozo is False
    assert len(parsed.entries) == 2


def test_cli_compile_plain_json_format_end_to_end(tmp_path: Path) -> None:
    from faramir.domain.compile import format_extension

    assert format_extension(CompileFormat.JSON) == ".json"
    config_path, _ = _seed_cli_sqlite_workspace(tmp_path)

    json_out = tmp_path / "books.json"
    res_json = _RUNNER.invoke(
        cli_mod.app,
        [
            "compile",
            "--config",
            str(config_path),
            "--sources",
            "shop-a,shop-b",
            "--preset",
            "product",
            "--columns",
            "title,price,canonical_url",
            "--format",
            "json",
            "--output",
            str(json_out),
        ],
    )
    assert res_json.exit_code == 0, res_json.output
    assert json_out.is_file()
    parsed = json.loads(json_out.read_text(encoding="utf-8"))
    assert isinstance(parsed, list)
    assert len(parsed) == 1
    assert parsed[0] == {
        "title": "Book Fresh",
        "price": 21.0,
        "canonical_url": "https://example.com/shared",
    }
