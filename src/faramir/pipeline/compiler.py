from __future__ import annotations

import contextlib
import hashlib
from collections.abc import Iterator, Mapping, Sequence
from collections.abc import Set as AbstractSet
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any
from uuid import UUID

from faramir.domain.changes import ChangeEvent, ChangeEventType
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
from faramir.ports.repositories import (
    ChangeEventRepository,
    MentionRepository,
    RunRepository,
)

_EPOCH_MIN = datetime(1970, 1, 1, tzinfo=UTC)
_MAX_FETCH_WINDOW = 250_000
_KEY_LOOKUP_CHUNK = 500
_DEFAULT_CHANGED_EVENT_TYPES: frozenset[ChangeEventType] = frozenset(
    {ChangeEventType.ADDED, ChangeEventType.CHANGED}
)


@dataclass
class CompiledStream:
    """Streaming compile handle exposing resolved columns, row iterator, and live counters."""

    columns: tuple[ResolvedColumn, ...]
    rows: Iterator[dict[str, Any]]
    sources_included: set[str] = field(default_factory=set)
    duplicates_removed: int = 0
    warnings: tuple[str, ...] = ()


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


def _matches_filter(
    mention: Mention,
    flt: CompileFilter,
    *,
    check_time_window: bool = True,
) -> bool:
    if flt.source_ids and mention.source_id not in flt.source_ids:
        return False
    if flt.presets and mention.schema_preset not in flt.presets:
        return False
    if flt.tags and not any(tag in flt.tags for tag in mention.tags):
        return False
    if check_time_window:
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

    def __init__(
        self,
        mention_repo: MentionRepository,
        *,
        change_repo: ChangeEventRepository | None = None,
        run_repo: RunRepository | None = None,
    ) -> None:
        self._mention_repo = mention_repo
        self._change_repo = change_repo
        self._run_repo = run_repo

    @staticmethod
    def compile_mentions_in_memory(
        mentions: Sequence[Mention],
        recipe: CompileRecipe,
    ) -> CompiledDataset:
        """Compile an in-memory Mention sequence without touching any repository."""
        return compile_mentions_in_memory(mentions, recipe)

    def _resolve_changed_keys(
        self,
        flt: CompileFilter,
        *,
        since_utc: datetime | None,
        until_utc: datetime | None,
        run_ids: Mapping[str, UUID] | None,
        changed_keys: AbstractSet[tuple[str, str]] | None,
    ) -> frozenset[tuple[str, str]]:
        if changed_keys is not None:
            if not flt.source_ids:
                return frozenset(changed_keys)
            allowed_sources = set(flt.source_ids)
            return frozenset(pair for pair in changed_keys if pair[0] in allowed_sources)

        if self._change_repo is None:
            raise ValueError(
                "changed_only compilation requires a configured ChangeEventRepository"
            )

        allowed_types = (
            frozenset(flt.change_event_types)
            if flt.change_event_types
            else _DEFAULT_CHANGED_EVENT_TYPES
        )

        events: list[ChangeEvent] = []
        if run_ids is not None:
            run_allowed_sources: set[str] | None = (
                set(flt.source_ids) if flt.source_ids else None
            )
            for sid, rid in run_ids.items():
                if run_allowed_sources is not None and sid not in run_allowed_sources:
                    continue
                events.extend(
                    self._change_repo.list_changes(
                        source_id=sid,
                        run_id=rid,
                        limit=_MAX_FETCH_WINDOW,
                    )
                )
        elif since_utc is not None:
            if flt.source_ids:
                for sid in flt.source_ids:
                    events.extend(
                        self._change_repo.list_changes(
                            source_id=sid,
                            since=since_utc,
                            limit=_MAX_FETCH_WINDOW,
                        )
                    )
            else:
                events.extend(
                    self._change_repo.list_changes(
                        since=since_utc,
                        limit=_MAX_FETCH_WINDOW,
                    )
                )
        else:
            latest_runs = (
                self._run_repo.get_latest_runs_by_source()
                if self._run_repo is not None
                else {}
            )
            if flt.source_ids:
                for sid in flt.source_ids:
                    latest = latest_runs.get(sid)
                    if latest is not None:
                        events.extend(
                            self._change_repo.list_changes(
                                source_id=sid,
                                run_id=latest.run_id,
                                limit=_MAX_FETCH_WINDOW,
                            )
                        )
                    else:
                        recent = self._change_repo.list_changes(source_id=sid, limit=1)
                        if recent:
                            if recent[0].run_id is not None:
                                events.extend(
                                    self._change_repo.list_changes(
                                        source_id=sid,
                                        run_id=recent[0].run_id,
                                        limit=_MAX_FETCH_WINDOW,
                                    )
                                )
                            else:
                                events.extend(recent)
            elif latest_runs:
                for sid, latest in latest_runs.items():
                    events.extend(
                        self._change_repo.list_changes(
                            source_id=sid,
                            run_id=latest.run_id,
                            limit=_MAX_FETCH_WINDOW,
                        )
                    )
            else:
                recent_all = self._change_repo.list_changes(limit=_MAX_FETCH_WINDOW)
                latest_run_by_src: dict[str, UUID | None] = {}
                for ev in recent_all:
                    if ev.source_id not in latest_run_by_src:
                        latest_run_by_src[ev.source_id] = ev.run_id
                for ev in recent_all:
                    target_rid = latest_run_by_src[ev.source_id]
                    if target_rid is None or ev.run_id == target_rid:
                        events.append(ev)

        matched_keys: set[tuple[str, str]] = set()
        for ev in events:
            if ev.event_type not in allowed_types:
                continue
            if until_utc is not None and run_ids is None and _as_utc(ev.detected_at) > until_utc:
                continue
            matched_keys.add((ev.source_id, ev.external_id))
        return frozenset(matched_keys)

    def _fetch_mentions_by_keys(
        self, keys: AbstractSet[tuple[str, str]]
    ) -> list[Mention]:
        by_source: dict[str, list[str]] = {}
        for sid, ext_id in sorted(keys):
            by_source.setdefault(sid, []).append(ext_id)
        found: list[Mention] = []
        for sid, ext_ids in by_source.items():
            for start in range(0, len(ext_ids), _KEY_LOOKUP_CHUNK):
                chunk = ext_ids[start : start + _KEY_LOOKUP_CHUNK]
                resolved = self._mention_repo.find_by_keys(sid, chunk)
                for ext_id in chunk:
                    mention = resolved.get(ext_id)
                    if mention is not None:
                        found.append(mention)
        return found

    def preview(
        self,
        recipe: CompileRecipe,
        *,
        run_ids: Mapping[str, UUID] | None = None,
        changed_keys: AbstractSet[tuple[str, str]] | None = None,
    ) -> CompiledDataset:
        """Query matching mentions, deduplicate, sort, slice, and project onto resolved columns."""
        flt = recipe.filters
        source_ids = flt.source_ids or None
        presets = flt.presets or None
        tags = flt.tags or None
        since_utc = _as_utc_opt(flt.since)
        until_utc = _as_utc_opt(flt.until)

        if flt.changed_only:
            resolved_keys = self._resolve_changed_keys(
                flt,
                since_utc=since_utc,
                until_utc=until_utc,
                run_ids=run_ids,
                changed_keys=changed_keys,
            )
            if not resolved_keys:
                columns = resolve_compile_columns(recipe.columns, available_extra_keys=())
                return CompiledDataset(
                    rows=(),
                    columns=columns,
                    sources_included=(),
                    duplicates_removed=0,
                    total_matched=0,
                    warnings=(),
                    mentions=(),
                )
            raw_changed = self._fetch_mentions_by_keys(resolved_keys)
            matched_mentions = [
                m for m in raw_changed if _matches_filter(m, flt, check_time_window=False)
            ]
            repo_keys: tuple[str, ...] = (
                self._mention_repo.list_extra_field_keys(source_ids=source_ids)
                if not recipe.columns
                else ()
            )
            return compile_mentions_in_memory(
                matched_mentions,
                recipe,
                available_extra_keys=repo_keys,
                apply_filters=False,
            )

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
        repo_keys = ()
        if not recipe.columns:
            scoped_keys_fn = getattr(
                self._mention_repo, "list_extra_field_keys_for_query", None
            )
            if callable(scoped_keys_fn):
                repo_keys = tuple(
                    scoped_keys_fn(
                        source_ids=source_ids,
                        presets=presets,
                        tags=tags,
                        since=since_utc,
                        until=until_utc,
                        search=flt.search,
                        limit=fetch_limit,
                        sort_order=flt.sort_order.value,
                    )
                )
            else:
                repo_keys = self._mention_repo.list_extra_field_keys(source_ids=source_ids)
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

    def stream(
        self,
        recipe: CompileRecipe,
        *,
        run_ids: Mapping[str, UUID] | None = None,
        changed_keys: AbstractSet[tuple[str, str]] | None = None,
        batch_size: int = 2000,
    ) -> CompiledStream:
        """Stream projected rows with bounded memory and compact deduplication state."""
        flt = recipe.filters
        iter_rows_fn = getattr(self._mention_repo, "iter_compile_rows", None)
        if flt.changed_only or not callable(iter_rows_fn):
            dataset = self.preview(recipe, run_ids=run_ids, changed_keys=changed_keys)
            return CompiledStream(
                columns=dataset.columns,
                rows=iter(dataset.rows),
                sources_included=set(dataset.sources_included),
                duplicates_removed=dataset.duplicates_removed,
                warnings=dataset.warnings,
            )

        source_ids = flt.source_ids or None
        presets = flt.presets or None
        tags = flt.tags or None
        since_utc = _as_utc_opt(flt.since)
        until_utc = _as_utc_opt(flt.until)

        repo_keys: tuple[str, ...] = ()
        if not recipe.columns:
            scoped_keys_fn = getattr(
                self._mention_repo, "list_extra_field_keys_for_query", None
            )
            if callable(scoped_keys_fn):
                repo_keys = tuple(
                    scoped_keys_fn(
                        source_ids=source_ids,
                        presets=presets,
                        tags=tags,
                        since=since_utc,
                        until=until_utc,
                        search=flt.search,
                        limit=flt.limit,
                        sort_order=flt.sort_order.value,
                    )
                )
            else:
                repo_keys = self._mention_repo.list_extra_field_keys(source_ids=source_ids)

        columns = resolve_compile_columns(recipe.columns, available_extra_keys=repo_keys)
        core_columns = tuple(col.key for col in columns if not col.is_extra)
        include_extra_fields = any(col.is_extra for col in columns)
        query_limit = flt.limit if flt.deduplicate == CompileDedupeMode.NONE else None

        handle = CompiledStream(columns=columns, rows=iter(()))

        col_plan = tuple((col.header, col.is_extra, col.key) for col in columns)
        dedupe_mode = flt.deduplicate
        row_limit = flt.limit

        def _row_generator() -> Iterator[dict[str, Any]]:
            seen_digests: set[bytes] = set()
            emitted = 0
            raw_iter = iter_rows_fn(
                core_columns=core_columns,
                include_extra_fields=include_extra_fields,
                source_ids=source_ids,
                presets=presets,
                since=since_utc,
                until=until_utc,
                tags=tags,
                search=flt.search,
                sort_order=flt.sort_order.value,
                limit=query_limit,
                batch_size=batch_size,
            )
            with contextlib.closing(raw_iter):
                for raw_row in raw_iter:
                    if dedupe_mode != CompileDedupeMode.NONE:
                        if (
                            dedupe_mode == CompileDedupeMode.NEAR_DUP_CLUSTER_ID
                            and raw_row.get("near_dup_cluster_id")
                        ):
                            raw_key = f"cluster:{raw_row['near_dup_cluster_id']}"
                        else:
                            raw_key = f"url:{raw_row.get('canonical_url', '')}"
                        digest = hashlib.blake2b(
                            raw_key.encode("utf-8"), digest_size=16
                        ).digest()
                        if digest in seen_digests:
                            handle.duplicates_removed += 1
                            continue
                        seen_digests.add(digest)

                    sid = raw_row.get("source_id")
                    if isinstance(sid, str) and sid:
                        handle.sources_included.add(sid)

                    if include_extra_fields:
                        extras = raw_row.get("extra_fields")
                        extra_map = extras if isinstance(extras, Mapping) else {}
                        projected = {
                            header: (extra_map.get(key) if is_extra else raw_row.get(key))
                            for header, is_extra, key in col_plan
                        }
                    else:
                        projected = {
                            header: raw_row.get(key) for header, _is_extra, key in col_plan
                        }
                    yield projected
                    emitted += 1
                    if emitted >= row_limit:
                        break

        handle.rows = _row_generator()
        return handle
