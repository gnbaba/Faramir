from __future__ import annotations

from collections.abc import Sequence
from datetime import UTC, datetime
from typing import Any

from faramir.domain.compile import (
    CompiledDataset,
    CompileDedupeMode,
    CompileFilter,
    CompileRecipe,
    CompileSortOrder,
    ResolvedColumn,
    resolve_compile_columns,
)
from faramir.domain.models import Mention
from faramir.ports.repositories import MentionRepository

_EPOCH_MIN = datetime(1970, 1, 1, tzinfo=UTC)
_MAX_FETCH_WINDOW = 10_000


def _as_utc(value: datetime) -> datetime:
    """Normalize aware or naive datetime to UTC for deterministic comparisons."""
    if value.tzinfo is None or value.utcoffset() is None:
        return value.replace(tzinfo=UTC)
    return value.astimezone(UTC)


def _as_utc_opt(value: datetime | None) -> datetime | None:
    if value is None:
        return None
    return _as_utc(value)


def _survivor_rank(mention: Mention) -> tuple[datetime, datetime, int, int, str, str]:
    """Deterministic total-order freshness/richness rank for dedupe survivor selection."""
    return (
        _as_utc(mention.fetched_at),
        _as_utc_opt(mention.published_at) or _EPOCH_MIN,
        len(mention.extra_fields),
        len(mention.body),
        mention.source_id,
        mention.external_id,
    )


def _dedupe_key(mention: Mention, mode: CompileDedupeMode) -> str:
    if mode == CompileDedupeMode.CANONICAL_URL:
        return f"url:{mention.canonical_url}"
    if mention.near_dup_cluster_id:
        return f"cluster:{mention.near_dup_cluster_id}"
    return f"url:{mention.canonical_url}"


def _deduplicate_mentions(
    mentions: Sequence[Mention],
    mode: CompileDedupeMode,
) -> tuple[list[Mention], int]:
    if mode == CompileDedupeMode.NONE:
        return list(mentions), 0

    best_by_key: dict[str, Mention] = {}
    duplicates_removed = 0
    for mention in mentions:
        key = _dedupe_key(mention, mode)
        existing = best_by_key.get(key)
        if existing is None:
            best_by_key[key] = mention
            continue
        duplicates_removed += 1
        if _survivor_rank(mention) > _survivor_rank(existing):
            best_by_key[key] = mention

    return list(best_by_key.values()), duplicates_removed


def _sort_mentions(mentions: Sequence[Mention], sort_order: CompileSortOrder) -> list[Mention]:
    if sort_order == CompileSortOrder.PUBLISHED_DESC:
        return sorted(
            mentions,
            key=lambda m: (
                _as_utc_opt(m.published_at) or _EPOCH_MIN,
                _as_utc(m.fetched_at),
                m.source_id,
                m.external_id,
            ),
            reverse=True,
        )
    if sort_order == CompileSortOrder.FETCHED_DESC:
        return sorted(
            mentions,
            key=lambda m: (
                _as_utc(m.fetched_at),
                _as_utc_opt(m.published_at) or _EPOCH_MIN,
                m.source_id,
                m.external_id,
            ),
            reverse=True,
        )
    return sorted(
        mentions,
        key=lambda m: (
            m.source_id,
            _as_utc(m.fetched_at),
            m.external_id,
        ),
    )


def _extract_column_value(mention: Mention, column: ResolvedColumn) -> Any:
    if column.is_extra:
        return mention.extra_fields.get(column.key)
    return getattr(mention, column.key)


def _matches_filter(mention: Mention, flt: CompileFilter) -> bool:
    if flt.source_ids and mention.source_id not in flt.source_ids:
        return False
    if flt.presets and mention.schema_preset not in flt.presets:
        return False
    if flt.tags and not any(tag in flt.tags for tag in mention.tags):
        return False
    fetched_utc = _as_utc(mention.fetched_at)
    since_utc = _as_utc_opt(flt.since)
    until_utc = _as_utc_opt(flt.until)
    if since_utc is not None and fetched_utc < since_utc:
        return False
    if until_utc is not None and fetched_utc > until_utc:
        return False
    if flt.search:
        needle = flt.search.lower()
        if needle not in (mention.title or "").lower() and needle not in mention.body.lower():
            return False
    return True


def compile_mentions_in_memory(
    mentions: Sequence[Mention],
    recipe: CompileRecipe,
    *,
    available_extra_keys: Sequence[str] = (),
    apply_filters: bool = True,
    warnings: Sequence[str] = (),
) -> CompiledDataset:
    """Filter, deduplicate, sort, slice, and project Mentions purely in memory."""
    flt = recipe.filters
    matched = (
        [mention for mention in mentions if _matches_filter(mention, flt)]
        if apply_filters
        else list(mentions)
    )
    survivors, duplicates_removed = _deduplicate_mentions(matched, flt.deduplicate)
    ordered = _sort_mentions(survivors, flt.sort_order)
    limited = ordered[: flt.limit]

    resolved_extra_keys: tuple[str, ...] = ()
    if not recipe.columns:
        row_keys = (key for mention in limited for key in mention.extra_fields)
        resolved_extra_keys = tuple(dict.fromkeys((*available_extra_keys, *row_keys)))

    columns = resolve_compile_columns(
        recipe.columns,
        available_extra_keys=resolved_extra_keys,
    )
    rows = tuple(
        {col.header: _extract_column_value(mention, col) for col in columns}
        for mention in limited
    )
    sources_included = tuple(sorted({mention.source_id for mention in limited}))

    return CompiledDataset(
        rows=rows,
        columns=columns,
        sources_included=sources_included,
        duplicates_removed=duplicates_removed,
        total_matched=len(matched),
        warnings=tuple(warnings),
        mentions=tuple(limited),
    )


class MentionCompiler:
    """Pure DIP multi-source query, deduplication, sorting, and projection engine."""

    def __init__(self, mention_repo: MentionRepository) -> None:
        self._mention_repo = mention_repo

    @staticmethod
    def compile_mentions_in_memory(
        mentions: Sequence[Mention],
        recipe: CompileRecipe,
    ) -> CompiledDataset:
        """Compile an in-memory Mention sequence without touching any repository."""
        return compile_mentions_in_memory(mentions, recipe)

    def preview(self, recipe: CompileRecipe) -> CompiledDataset:
        """Query matching mentions, deduplicate, sort, slice, and project onto resolved columns."""
        flt = recipe.filters
        source_ids = flt.source_ids or None
        presets = flt.presets or None
        tags = flt.tags or None
        since_utc = _as_utc_opt(flt.since)
        until_utc = _as_utc_opt(flt.until)

        fetch_limit = (
            flt.limit
            if flt.deduplicate == CompileDedupeMode.NONE
            else min(max(flt.limit * 3, flt.limit), _MAX_FETCH_WINDOW)
        )

        fetched = tuple(
            self._mention_repo.list_mentions(
                source_ids=source_ids,
                presets=presets,
                tags=tags,
                since=since_utc,
                until=until_utc,
                search=flt.search,
                limit=fetch_limit,
            )
        )
        repo_keys: tuple[str, ...] = (
            self._mention_repo.list_extra_field_keys(source_ids=source_ids)
            if not recipe.columns
            else ()
        )
        dataset = compile_mentions_in_memory(
            fetched,
            recipe,
            available_extra_keys=repo_keys,
            apply_filters=False,
        )

        survivor_count = len(fetched) - dataset.duplicates_removed
        if (
            flt.deduplicate != CompileDedupeMode.NONE
            and len(fetched) == fetch_limit
            and (fetch_limit == _MAX_FETCH_WINDOW or survivor_count < flt.limit)
        ):
            warning = (
                f"Fetch window capped at {fetch_limit} rows before deduplication; "
                "narrow filters if more rows exist."
            )
            return dataset.model_copy(update={"warnings": (*dataset.warnings, warning)})
        return dataset
