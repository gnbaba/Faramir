from __future__ import annotations

import os
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import uuid4

import pytest
import yaml
from typer.testing import CliRunner

from faramir.domain import ConnectorType, Mention, RunStatus, ScrapeRun
from faramir.domain.compile import (
    CompileFormat,
    CompileRecipe,
)
from faramir.domain.exceptions import ExportError
from faramir.infrastructure.db.sqlite import (
    SqliteDatabase,
    SqliteMentionRepository,
    SqliteRunRepository,
)
from faramir.infrastructure.exports import obsidian_vault as vault_mod
from faramir.infrastructure.exports.compile_writers import write_compiled_dataset
from faramir.infrastructure.exports.file_exporter import atomic_write_file
from faramir.infrastructure.memory_store import FileSiteMemoryStore, split_markdown_frontmatter
from faramir.infrastructure.recipes import resolve_recipe_output_path
from faramir.interfaces import cli as cli_mod
from faramir.interfaces.bootstrap import ensure_migrations_applied
from faramir.pipeline.compiler import MentionCompiler

_RUNNER = CliRunner()
_BASE_TIME = datetime(2026, 12, 15, 12, 0, tzinfo=UTC)


def _make_mention(
    *,
    source_id: str = "shop-a",
    external_id: str = "item-1",
    canonical_url: str = "https://shop.example.com/item-1",
    title: str | None = "Sample Product",
    body: str = "Detailed product description.",
    author_handle: str | None = "alice",
    published_at: datetime | None = _BASE_TIME,
    fetched_at: datetime = _BASE_TIME,
    rating: float | None = 4.5,
    tags: tuple[str, ...] = ("#books", "2026-picks"),
    schema_preset: str = "product",
    extra_fields: dict[str, Any] | None = None,
) -> Mention:
    return Mention(
        source_id=source_id,
        external_id=external_id,
        canonical_url=canonical_url,
        author_handle=author_handle,
        published_at=published_at,
        fetched_at=fetched_at,
        title=title,
        body=body,
        rating=rating,
        tags=tags,
        content_hash="a" * 64,
        simhash=12345,
        selector_version="1.0.0+deadbeef",
        schema_preset=schema_preset,
        extra_fields=extra_fields or {},
    )


class _SimpleMentionRepo:
    def __init__(self, mentions: list[Mention]) -> None:
        self._mentions = mentions

    def upsert_batch(self, mentions: Any, run_id: Any) -> int:
        return len(mentions)

    def find_existing_urls(self, urls: Any) -> dict[str, tuple[str, str]]:
        return {}

    def find_recent_simhashes(self, since: datetime) -> tuple[Any, ...]:
        return ()

    def list_mentions(self, **kwargs: Any) -> tuple[Mention, ...]:
        return tuple(self._mentions)

    def list_extra_field_keys(self, *, source_ids: Any = None) -> tuple[str, ...]:
        return tuple(sorted({k for m in self._mentions for k in m.extra_fields}))

    def get_by_key(self, source_id: str, external_id: str) -> Mention | None:
        return None

    def find_by_keys(
        self, source_id: str, external_ids: Any
    ) -> dict[str, Mention]:
        return {}

    def count_by_source(self, source_id: str | None = None) -> dict[str, int]:
        return {}


# --- 1. Collision & Path Safety ---


def test_obsidian_vault_collision_free_stems_deterministic_folder_and_file_guard(
    tmp_path: Path,
) -> None:
    exports_dir = tmp_path / "exports"
    recipe = CompileRecipe(name="forum-watch", format=CompileFormat.OBSIDIAN_VAULT)
    resolved = resolve_recipe_output_path(exports_dir, recipe)
    assert resolved == (exports_dir / "forum-watch-vault").resolve()
    # Second resolution at a later timestamp is strictly deterministic (not timestamped)
    resolved_later = resolve_recipe_output_path(
        exports_dir, recipe, now=_BASE_TIME + timedelta(hours=5)
    )
    assert resolved_later == resolved

    # Shared-prefix external IDs produce distinct <source_slug>-<hash12>.md files
    m1 = _make_mention(
        source_id="discourse-community",
        external_id="topic_84921_post_1",
        canonical_url="https://forum.example.com/t/84921/1",
        title="Post 1",
    )
    m2 = _make_mention(
        source_id="discourse-community",
        external_id="topic_84921_post_2",
        canonical_url="https://forum.example.com/t/84921/2",
        title="Post 2",
    )
    ds = MentionCompiler(_SimpleMentionRepo([m1, m2])).preview(recipe)
    assert len(ds.mentions) == 2

    res = write_compiled_dataset(ds, recipe, resolved, compiled_at=_BASE_TIME)
    assert res.notes_written == 2
    assert res.notes_unchanged == 0
    assert res.notes_skipped_unmanaged == 0

    note_files = sorted((resolved / "notes").glob("*.md"))
    assert len(note_files) == 2
    assert note_files[0].stem != note_files[1].stem
    for nf in note_files:
        assert nf.stem.startswith("discourse-community-")
        assert len(nf.stem.rsplit("-", 1)[-1]) == 12

    # Existing regular file at vault destination raises ExportError
    existing_file = tmp_path / "already-a-file.md"
    existing_file.write_text("not a directory", encoding="utf-8")
    with pytest.raises(ExportError):
        write_compiled_dataset(ds, recipe, existing_file, compiled_at=_BASE_TIME)


# --- 2. Flat Obsidian Properties & Wikilink Escaping ---


def test_obsidian_vault_flat_properties_collision_prefix_tag_sanitization_and_wikilinks(
    tmp_path: Path,
) -> None:
    m1 = _make_mention(
        source_id="shop-a",
        external_id="sku-1",
        canonical_url="https://shop.example.com/books/1",
        title="[Alert] Price | Drop\nEdition 2",
        tags=("#books", "##2026/sale", "valid_tag-1", "bad tag!"),
        extra_fields={
            "price": 19.99,
            "tags": "raw-tag-value",
            "title": "Inner Title Collision",
            "aliases": "Alias Collision",
            "specs": {"pages": 420, "format": "hardcover"},
        },
    )
    recipe = CompileRecipe(
        name="books-vault",
        description="Book Catalog Vault",
        format=CompileFormat.OBSIDIAN_VAULT,
        columns=("title", "canonical_url", "extra.price"),
    )
    ds = MentionCompiler(_SimpleMentionRepo([m1])).preview(recipe)
    vault_dir = tmp_path / "vault"
    res = write_compiled_dataset(ds, recipe, vault_dir, compiled_at=_BASE_TIME)
    assert res.notes_written == 1

    note_files = list((vault_dir / "notes").glob("*.md"))
    assert len(note_files) == 1
    note_raw = note_files[0].read_text(encoding="utf-8")
    note_lines = note_raw.splitlines()
    closing_idx = next(i for i in range(1, len(note_lines)) if note_lines[i] == "---")
    fm = yaml.safe_load("\n".join(note_lines[1:closing_idx]))
    assert isinstance(fm, dict)

    assert fm["faramir_managed"] is True
    assert isinstance(fm["faramir_note_hash"], str) and len(fm["faramir_note_hash"]) == 64
    assert fm["source_id"] == "shop-a"
    assert fm["external_id"] == "sku-1"
    assert fm["title"] == "[Alert] Price | Drop\nEdition 2"
    assert "fetched_at" not in fm
    assert "compiled_at" not in fm

    # Extra fields flattened & colliding keys prefixed
    assert fm["price"] == 19.99
    assert fm["extra_tags"] == "raw-tag-value"
    assert fm["extra_title"] == "Inner Title Collision"
    assert fm["extra_aliases"] == "Alias Collision"
    assert fm["specs"] == '{"format":"hardcover","pages":420}'

    # Clean Obsidian tags: no leading #, no bare digit start
    tags = fm["tags"]
    assert isinstance(tags, list)
    assert all(not t.startswith("#") for t in tags)
    assert all(not t[0].isdigit() for t in tags)
    assert "books" in tags
    assert "t-2026/sale" in tags
    assert "valid_tag-1" in tags

    # _index.md parses cleanly and escapes wikilinks properly
    index_raw = (vault_dir / "_index.md").read_text(encoding="utf-8")
    idx_status, idx_fm, idx_body = split_markdown_frontmatter(index_raw)
    assert idx_status == "ok" and idx_fm is not None
    assert idx_fm["faramir_managed"] is True
    assert idx_fm["row_count"] == 1
    stem = note_files[0].stem
    assert f"[[notes/{stem}\\|(Alert) Price Drop Edition 2]]" in idx_body


# --- 3. Non-Vacuous Incremental Sync & Non-Clobber (Windows NTFS-safe) ---


def test_obsidian_vault_incremental_sync_zero_rewrites_selective_update_and_non_clobber(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    m1 = _make_mention(
        source_id="shop-a",
        external_id="p-1",
        canonical_url="https://shop.example.com/p/1",
        title="Item One",
        tags=("books",),
        extra_fields={"price": 10.0},
    )
    m2 = _make_mention(
        source_id="shop-a",
        external_id="p-2",
        canonical_url="https://shop.example.com/p/2",
        title="Item Two",
        tags=("books",),
        extra_fields={"price": 20.0},
    )
    recipe = CompileRecipe(
        name="sync-test",
        format=CompileFormat.OBSIDIAN_VAULT,
        columns=("title", "extra.price"),
    )
    vault_dir = tmp_path / "sync-vault"

    # Sync 1: writes both notes
    ds1 = MentionCompiler(_SimpleMentionRepo([m1, m2])).preview(recipe)
    res1 = write_compiled_dataset(ds1, recipe, vault_dir, compiled_at=_BASE_TIME)
    assert res1.notes_written == 2
    assert res1.notes_unchanged == 0
    assert res1.notes_skipped_unmanaged == 0

    note_paths = sorted((vault_dir / "notes").glob("*.md"))
    assert len(note_paths) == 2
    backdated = 1_700_000_000
    for p in note_paths:
        os.utime(p, (backdated, backdated))

    # Spy on atomic_write_file during Sync 2 with identical data (different compiled_at)
    written_targets: list[Path] = []
    real_atomic_write = atomic_write_file

    def _spying_write(dest: Path, content: str, *, encoding: str = "utf-8") -> Path:
        written_targets.append(dest)
        return real_atomic_write(dest, content, encoding=encoding)

    monkeypatch.setattr(vault_mod, "atomic_write_file", _spying_write)

    res2 = write_compiled_dataset(
        ds1, recipe, vault_dir, compiled_at=_BASE_TIME + timedelta(hours=1)
    )
    assert res2.notes_written == 0
    assert res2.notes_unchanged == 2
    assert res2.notes_skipped_unmanaged == 0
    # Zero note files written; only _index.md written
    assert written_targets == [vault_dir / "_index.md"]
    for p in note_paths:
        assert int(p.stat().st_mtime) == backdated

    # Sync 3: mutate m1 extra_fields["price"] -> ONLY m1 note rewritten; m2 untouched
    written_targets.clear()
    m1_updated = m1.model_copy(update={"extra_fields": {"price": 15.0}})
    ds3 = MentionCompiler(_SimpleMentionRepo([m1_updated, m2])).preview(recipe)
    res3 = write_compiled_dataset(
        ds3, recipe, vault_dir, compiled_at=_BASE_TIME + timedelta(hours=2)
    )
    assert res3.notes_written == 1
    assert res3.notes_unchanged == 1
    m1_stem = vault_mod._note_stem_for_mention(m1)
    m2_stem = vault_mod._note_stem_for_mention(m2)
    assert vault_dir / "notes" / f"{m1_stem}.md" in written_targets
    assert vault_dir / "notes" / f"{m2_stem}.md" not in written_targets
    assert int((vault_dir / "notes" / f"{m2_stem}.md").stat().st_mtime) == backdated

    # Sync 4: changing tags OR recipe columns triggers hash update cleanly
    os.utime(vault_dir / "notes" / f"{m1_stem}.md", (backdated, backdated))
    written_targets.clear()
    m1_retagged = m1_updated.model_copy(update={"tags": ("books", "featured")})
    ds4 = MentionCompiler(_SimpleMentionRepo([m1_retagged, m2])).preview(recipe)
    res4 = write_compiled_dataset(ds4, recipe, vault_dir, compiled_at=_BASE_TIME)
    assert res4.notes_written == 1
    assert res4.notes_unchanged == 1
    assert int((vault_dir / "notes" / f"{m2_stem}.md").stat().st_mtime) == backdated

    # Recipe column change updates notes
    for p in note_paths:
        os.utime(p, (backdated, backdated))
    recipe_new_cols = recipe.model_copy(update={"columns": ("title", "extra.price", "rating")})
    ds5 = MentionCompiler(_SimpleMentionRepo([m1_retagged, m2])).preview(recipe_new_cols)
    res5 = write_compiled_dataset(ds5, recipe_new_cols, vault_dir, compiled_at=_BASE_TIME)
    assert res5.notes_written == 2
    assert res5.notes_unchanged == 0

    # Sync 5: Non-clobber guard on unmanaged note AND unmanaged _index.md
    unmanaged_note = vault_dir / "notes" / f"{m1_stem}.md"
    unmanaged_note_bytes = b"---\ntitle: Hand Edited\n---\n\nDo not touch my manual note.\n"
    unmanaged_note.write_bytes(unmanaged_note_bytes)

    unmanaged_index = vault_dir / "_index.md"
    unmanaged_index_bytes = b"# Custom Hand-Maintained MOC\nDo not clobber!\n"
    unmanaged_index.write_bytes(unmanaged_index_bytes)

    res6 = write_compiled_dataset(ds5, recipe_new_cols, vault_dir, compiled_at=_BASE_TIME)
    assert res6.notes_skipped_unmanaged == 1
    assert res6.notes_unchanged == 1
    assert res6.notes_written == 0
    assert unmanaged_note.read_bytes() == unmanaged_note_bytes
    assert unmanaged_index.read_bytes() == unmanaged_index_bytes
    assert any("unmanaged note" in w.lower() for w in res6.warnings)
    assert any("unmanaged vault index" in w.lower() for w in res6.warnings)


# --- 4. CLI `faramir compile --format obsidian_vault` & `faramir memory` ---


def _seed_sqlite_workspace(tmp_path: Path) -> Path:
    db_path = tmp_path / "faramir.db"
    db_url = f"sqlite:///{db_path.as_posix()}"
    config_path = tmp_path / "config.yaml"
    config_path.write_text(
        f'database_url: "{db_url}"\n'
        "sources:\n"
        "  - source_id: shop-a\n"
        "    connector_type: static_html\n"
        '    base_url: "https://shop.example.com"\n',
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
                items_fetched=2,
                items_upserted=2,
            )
        )
        mention_repo.upsert_batch(
            [
                _make_mention(
                    source_id="shop-a",
                    external_id="a-1",
                    canonical_url="https://shop.example.com/1",
                    title="Dune",
                    extra_fields={"price": 19.99},
                ),
                _make_mention(
                    source_id="shop-a",
                    external_id="a-2",
                    canonical_url="https://shop.example.com/2",
                    title="Foundation",
                    extra_fields={"price": 14.5},
                ),
            ],
            run_id,
        )
    return config_path


def test_cli_compile_obsidian_vault_and_offline_memory_commands(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    config_path = _seed_sqlite_workspace(tmp_path)

    # 1. `faramir compile --format obsidian_vault` with --save-recipe
    res1 = _RUNNER.invoke(
        cli_mod.app,
        [
            "compile",
            "--config",
            str(config_path),
            "--format",
            "obsidian_vault",
            "--save-recipe",
            "books-kb",
        ],
    )
    assert res1.exit_code == 0, res1.output
    assert "written=2" in res1.output
    assert "unchanged=0" in res1.output
    assert "skipped_unmanaged=0" in res1.output

    vault_dir = tmp_path / "exports" / "books-kb-vault"
    assert (vault_dir / "_index.md").is_file()
    assert len(list((vault_dir / "notes").glob("*.md"))) == 2

    # 2. Re-run saved recipe -> incremental sync reports unchanged=2, written=0
    res2 = _RUNNER.invoke(
        cli_mod.app,
        ["compile", "--config", str(config_path), "--recipe", "books-kb"],
    )
    assert res2.exit_code == 0, res2.output
    assert "written=0" in res2.output
    assert "unchanged=2" in res2.output

    # 3. Explicit --output to an existing regular file fails cleanly with exit code 1
    file_conflict = tmp_path / "conflict.md"
    file_conflict.write_text("file", encoding="utf-8")
    res_err = _RUNNER.invoke(
        cli_mod.app,
        [
            "compile",
            "--config",
            str(config_path),
            "--format",
            "obsidian_vault",
            "--output",
            str(file_conflict),
        ],
    )
    assert res_err.exit_code == 1
    assert "Compile failed:" in res_err.output

    # 4. Offline `faramir memory list` & `faramir memory show` (zero DB connection!)
    def _forbid_db(*args: Any, **kwargs: Any) -> Any:
        raise AssertionError("faramir memory commands must run strictly offline without DB")

    monkeypatch.setattr(cli_mod, "build_db_container", _forbid_db)
    monkeypatch.setattr(cli_mod, "build_container", _forbid_db)

    mem_dir = tmp_path / "memory"
    store = FileSiteMemoryStore(mem_dir)
    store.record_facts(
        "vercel.com",
        requires_js=False,
        verified_preset="article",
        verified_item_selector="css:article.changelog",
        verified_extra_fields=("category",),
        last_verified_at=_BASE_TIME,
        last_status="succeeded",
    )
    (mem_dir / "vercel.com.md").write_text(
        (mem_dir / "vercel.com.md").read_text(encoding="utf-8")
        + "\n## Operator Notes\nCheck RSS link first.\n",
        encoding="utf-8",
    )
    store.record_facts("spa.example.com", requires_js=True, last_status="js_shell")

    # Using --config resolves <config_dir>/memory
    res_list_cfg = _RUNNER.invoke(
        cli_mod.app,
        ["--plain", "memory", "list", "--config", str(config_path)],
    )
    assert res_list_cfg.exit_code == 0, res_list_cfg.output
    assert "vercel.com" in res_list_cfg.output
    assert "spa.example.com" in res_list_cfg.output
    assert "requires_js=true" in res_list_cfg.output

    # Using explicit --memory-dir
    res_show = _RUNNER.invoke(
        cli_mod.app,
        ["--plain", "memory", "show", "https://Vercel.com/changelog", "--memory-dir", str(mem_dir)],
    )
    assert res_show.exit_code == 0, res_show.output
    assert "domain: vercel.com" in res_show.output
    assert "verified_item_selector: css:article.changelog" in res_show.output
    assert "Check RSS link first." in res_show.output

    # Missing domain returns non-zero cleanly
    res_missing = _RUNNER.invoke(
        cli_mod.app,
        ["--plain", "memory", "show", "unknown.example.com", "--memory-dir", str(mem_dir)],
    )
    assert res_missing.exit_code == 1


def test_memory_console_renders_health_spider_fields_and_superseded_cp1252_safe(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import io

    from rich.console import Console

    from faramir.interfaces.console import render_memory_list, render_memory_show

    mem_dir = tmp_path / "memory"
    store = FileSiteMemoryStore(mem_dir)
    store.record_facts(
        "books.example.com",
        requires_js=False,
        verified_preset="product",
        verified_item_selector="css:div.product_main > h1::text",
        verified_detail_link_selector="css:article.product_pod h3 a::attr(href)",
        verified_pagination_mode="next_link",
        verified_extra_fields=("price",),
        last_verified_at=_BASE_TIME,
        last_status="succeeded",
    )
    store.record_drift(
        "books.example.com",
        failed_item_selector="css:div.product_main > h1::text",
        failed_detail_link_selector="css:article.product_pod h3 a::attr(href)",
        pagination_mode="next_link",
        preset="product",
        failure_reason="listing_no_links",
        observed_at=_BASE_TIME,
        last_status="quarantined",
    )
    (mem_dir / "books.example.com.md").write_text(
        (mem_dir / "books.example.com.md").read_text(encoding="utf-8")
        + "\nWatch out for \u2714 emoji \u2014 unicode note.\n",
        encoding="utf-8",
    )
    playbook = store.load("books.example.com")
    assert playbook is not None

    # 1. Plain CLI output displays health, retired count, spider fields, and history
    res_list = _RUNNER.invoke(
        cli_mod.app,
        ["--plain", "memory", "list", "--memory-dir", str(mem_dir)],
    )
    assert res_list.exit_code == 0, res_list.output
    assert "health=degraded" in res_list.output
    assert "retired=1" in res_list.output

    res_show = _RUNNER.invoke(
        cli_mod.app,
        ["--plain", "memory", "show", "books.example.com", "--memory-dir", str(mem_dir)],
    )
    assert res_show.exit_code == 0, res_show.output
    assert "strategy_health: degraded" in res_show.output
    assert "consecutive_failures: 1" in res_show.output
    assert (
        "verified_detail_link_selector: css:article.product_pod h3 a::attr(href)"
        in res_show.output
    )
    assert "verified_pagination_mode: next_link" in res_show.output
    assert "Superseded / Failed Strategies:" in res_show.output
    assert "reason=listing_no_links" in res_show.output

    # 2. Strict CP1252 stream in both Rich and plain modes never raises UnicodeEncodeError
    raw_rich = io.BytesIO()
    cp1252_rich = io.TextIOWrapper(raw_rich, encoding="cp1252", errors="strict")
    rich_console = Console(file=cp1252_rich, safe_box=True, no_color=True, width=120)
    render_memory_list([playbook], rich_enabled=True, console=rich_console)
    render_memory_show(playbook, rich_enabled=True, console=rich_console)
    cp1252_rich.flush()
    rich_out = raw_rich.getvalue().decode("cp1252")
    assert "degraded" in rich_out
    assert "listing_no_links" in rich_out
    assert "css:div.product_main > h1::text" in rich_out

    raw_plain = io.BytesIO()
    cp1252_plain = io.TextIOWrapper(raw_plain, encoding="cp1252", errors="strict")
    monkeypatch.setattr("sys.stdout", cp1252_plain)
    render_memory_list([playbook], rich_enabled=False)
    render_memory_show(playbook, rich_enabled=False)
    cp1252_plain.flush()
    plain_out = raw_plain.getvalue().decode("cp1252")
    assert "health=degraded" in plain_out
    assert "Superseded / Failed Strategies:" in plain_out


def test_render_memory_show_normalizes_crlf_operator_notes_without_double_cr(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import io

    from faramir.domain.memory import SitePlaybook
    from faramir.interfaces.console import render_memory_show

    playbook = SitePlaybook(
        domain="books.example.com",
        operator_notes="## Operator Notes\r\nLine 1\r\nLine 2\r\n",
    )

    raw_plain = io.BytesIO()
    win_stdout = io.TextIOWrapper(
        raw_plain,
        encoding="cp1252",
        errors="strict",
        newline="\r\n",
    )
    monkeypatch.setattr("sys.stdout", win_stdout)
    render_memory_show(playbook, rich_enabled=False)
    win_stdout.flush()

    rendered_bytes = raw_plain.getvalue()
    assert b"\r\r\n" not in rendered_bytes
    rendered_text = rendered_bytes.decode("cp1252")
    assert "## Operator Notes\r\nLine 1\r\nLine 2\r\n" in rendered_text


