from __future__ import annotations

import logging
import sys
from datetime import UTC, datetime
from typing import Any
from uuid import UUID

from mcp.server.mcpserver import MCPServer
from mcp.server.mcpserver.exceptions import ToolError
from mcp.types import ToolAnnotations

from faramir import __version__
from faramir.domain.changes import ChangeEvent, ChangeEventType
from faramir.domain.enums import QuarantineStatus
from faramir.domain.healing import QuarantinedBatch
from faramir.domain.models import Mention, SourceConfig
from faramir.infrastructure.config import AppConfig
from faramir.interfaces.bootstrap import (
    DbReadContainer,
    build_db_container,
    format_selector_version,
)

_MAX_PAGE_LIMIT = 50
_MAX_BODY_CHARS = 2000
_MAX_EXTRA_STR_CHARS = 200
_MAX_EXTRA_LIST_ITEMS = 5
_BASELINE_WINDOW_DAYS = 7

_READ_ONLY_ANNOTATIONS = ToolAnnotations(
    read_only_hint=True,
    destructive_hint=False,
    idempotent_hint=True,
    open_world_hint=False,
)

_MISSING_CHANGE_TABLE_HINT = (
    "Change tracking table is not initialized yet. "
    "Run 'faramir migrate' to apply pending migrations."
)


def _is_missing_change_events_table(exc: Exception) -> bool:
    msg = str(exc).lower()
    return (
        "no such table: change_events" in msg
        or 'relation "change_events" does not exist' in msg
        or ("change_events" in msg and "does not exist" in msg)
    )


def _validate_int_bound(value: int, *, minimum: int, name: str) -> None:
    if isinstance(value, bool) or value < minimum:
        raise ValueError(f"{name} must be >= {minimum}")


def _parse_since_iso(since_iso: str | None) -> datetime | None:
    if since_iso is None:
        return None
    cleaned = since_iso.strip()
    if not cleaned:
        raise ValueError(f"Invalid since_iso timestamp: {since_iso!r}")
    try:
        parsed = datetime.fromisoformat(cleaned)
    except ValueError as exc:
        raise ValueError(f"Invalid since_iso timestamp: {since_iso!r}") from exc
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        return parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


def _truncate_body(body: str, max_chars: int) -> tuple[str, bool]:
    if len(body) <= max_chars:
        return body, False
    if max_chars <= 3:
        return body[:max_chars], True
    return f"{body[: max_chars - 3].rstrip()}...", True


def _preview_extra_value(value: Any) -> Any:
    if isinstance(value, str):
        if len(value) > _MAX_EXTRA_STR_CHARS:
            return f"{value[: _MAX_EXTRA_STR_CHARS - 3].rstrip()}..."
        return value
    if isinstance(value, list):
        return [_preview_extra_value(item) for item in value[:_MAX_EXTRA_LIST_ITEMS]]
    if isinstance(value, dict):
        return {str(k): _preview_extra_value(v) for k, v in value.items()}
    return value


def _preview_extra_fields(extra_fields: dict[str, Any]) -> dict[str, Any]:
    return {key: _preview_extra_value(val) for key, val in extra_fields.items()}


def _serialize_mention_summary(mention: Mention, body_max_chars: int) -> dict[str, Any]:
    excerpt, truncated = _truncate_body(mention.body, body_max_chars)
    return {
        "source_id": mention.source_id,
        "external_id": mention.external_id,
        "canonical_url": mention.canonical_url,
        "thread_id": mention.thread_id,
        "author_handle": mention.author_handle,
        "published_at": (
            mention.published_at.isoformat() if mention.published_at is not None else None
        ),
        "fetched_at": mention.fetched_at.isoformat(),
        "title": mention.title,
        "body_excerpt": excerpt,
        "body_truncated": truncated,
        "rating": mention.rating,
        "tags": list(mention.tags),
        "near_dup_cluster_id": mention.near_dup_cluster_id,
        "schema_preset": mention.schema_preset,
        "extra_fields": _preview_extra_fields(mention.extra_fields),
    }


def _serialize_quarantined_batch(batch: QuarantinedBatch) -> dict[str, Any]:
    return {
        "batch_id": str(batch.batch_id),
        "run_id": str(batch.run_id),
        "source_id": batch.source_id,
        "selector_version": batch.selector_version,
        "status": batch.status.value,
        "item_count": batch.item_count,
        "source_url": batch.source_url,
        "content_type": batch.content_type,
        "raw_payload_truncated": batch.raw_payload_truncated,
        "created_at": batch.created_at.isoformat(),
        "violations": [violation.model_dump(mode="json") for violation in batch.violations],
    }


def _serialize_change_event(event: ChangeEvent) -> dict[str, Any]:
    return {
        "event_id": str(event.event_id),
        "source_id": event.source_id,
        "external_id": event.external_id,
        "canonical_url": event.canonical_url,
        "title": event.title,
        "event_type": event.event_type.value,
        "field_name": event.field_name,
        "old_value": event.old_value,
        "new_value": event.new_value,
        "delta_pct": event.delta_pct,
        "run_id": str(event.run_id) if event.run_id is not None else None,
        "detected_at": event.detected_at.isoformat(),
    }


class FaramirMcpService:
    """Pure synchronous read-only service backing Faramir's MCP tools."""

    def __init__(self, db: DbReadContainer) -> None:
        self._db = db

    def search_mentions(
        self,
        *,
        source_id: str | None = None,
        tag: str | None = None,
        query: str | None = None,
        since_iso: str | None = None,
        limit: int = 20,
        offset: int = 0,
        body_max_chars: int = 500,
    ) -> dict[str, Any]:
        """Search persisted mentions with bounded pagination and excerpt truncation."""
        _validate_int_bound(limit, minimum=1, name="limit")
        _validate_int_bound(offset, minimum=0, name="offset")
        _validate_int_bound(body_max_chars, minimum=1, name="body_max_chars")

        effective_limit = min(limit, _MAX_PAGE_LIMIT)
        effective_chars = min(body_max_chars, _MAX_BODY_CHARS)
        since_dt = _parse_since_iso(since_iso)

        rows = self._db.mention_repo.list_mentions(
            source_id=source_id,
            since=since_dt,
            tag=tag,
            search=query,
            limit=effective_limit + 1,
            offset=offset,
        )
        has_more = len(rows) > effective_limit
        page = rows[:effective_limit]
        next_offset = offset + effective_limit if has_more else None
        return {
            "items": [_serialize_mention_summary(item, effective_chars) for item in page],
            "returned": len(page),
            "has_more": has_more,
            "next_offset": next_offset,
        }

    def get_mention(self, *, source_id: str, external_id: str) -> dict[str, Any]:
        """Fetch one full persisted mention (including full body and raw_meta) by natural key."""
        clean_source = source_id.strip()
        clean_external = external_id.strip()
        if not clean_source or not clean_external:
            raise ValueError("source_id and external_id must be non-empty")

        mention = self._db.mention_repo.get_by_key(clean_source, clean_external)
        if mention is None:
            return {
                "found": False,
                "source_id": clean_source,
                "external_id": clean_external,
                "mention": None,
            }
        return {
            "found": True,
            "mention": mention.model_dump(mode="json"),
        }

    def get_source_health(self, *, source_id: str | None = None) -> dict[str, Any]:
        """Return operational health metrics and 7-day baselines for configured sources."""
        targets: tuple[SourceConfig, ...]
        if source_id is not None:
            matched = next(
                (src for src in self._db.config.sources if src.source_id == source_id),
                None,
            )
            if matched is None:
                raise ValueError(f"Unknown source_id: {source_id}")
            targets = (matched,)
        else:
            targets = self._db.config.sources

        latest_runs = self._db.run_repo.get_latest_runs_by_source(source_id=source_id)
        mention_counts = self._db.mention_repo.count_by_source(source_id=source_id)
        pending_counts = self._db.quarantine_repo.count_pending_by_source(source_id=source_id)

        sources: list[dict[str, Any]] = []
        for src in targets:
            sid = src.source_id
            latest = latest_runs.get(sid)
            active_sel = self._db.selector_repo.get_active(sid)
            baseline = self._db.run_repo.get_volume_baseline(sid, _BASELINE_WINDOW_DAYS)
            sources.append(
                {
                    "source_id": sid,
                    "connector_type": src.connector_type.value,
                    "last_run_status": latest.status.value if latest is not None else None,
                    "last_run_started_at": (
                        latest.started_at.isoformat() if latest is not None else None
                    ),
                    "last_run_finished_at": (
                        latest.finished_at.isoformat()
                        if latest is not None and latest.finished_at is not None
                        else None
                    ),
                    "last_items_fetched": latest.items_fetched if latest is not None else None,
                    "last_items_upserted": latest.items_upserted if latest is not None else None,
                    "last_contract_passed": (
                        latest.contract_passed if latest is not None else None
                    ),
                    "active_selector_version": (
                        format_selector_version(active_sel) if active_sel is not None else None
                    ),
                    "total_mentions": mention_counts.get(sid, 0),
                    "pending_quarantined_batches": pending_counts.get(sid, 0),
                    "baseline_7d": {
                        "run_count": baseline.run_count,
                        "median_items": baseline.median_items,
                    },
                }
            )
        return {"sources": sources}

    def list_quarantined_batches(
        self,
        *,
        source_id: str | None = None,
        status: str = "pending_review",
        limit: int = 10,
    ) -> dict[str, Any]:
        """List compact quarantined batch metadata without raw HTML or sample payloads."""
        try:
            target_status = QuarantineStatus(status.strip())
        except ValueError as exc:
            valid = ", ".join(member.value for member in QuarantineStatus)
            raise ValueError(
                f"Invalid quarantine status {status!r}. Expected one of: {valid}"
            ) from exc

        _validate_int_bound(limit, minimum=1, name="limit")
        effective_limit = min(limit, _MAX_PAGE_LIMIT)

        batches = self._db.quarantine_repo.list_by_status(
            target_status,
            source_id=source_id,
            limit=effective_limit,
        )
        serialized = [_serialize_quarantined_batch(batch) for batch in batches]
        return {"batches": serialized, "returned": len(serialized)}

    def list_changes(
        self,
        *,
        source_id: str | None = None,
        event_type: str | None = None,
        field_name: str | None = None,
        run_id: str | None = None,
        since_iso: str | None = None,
        limit: int = 20,
        offset: int = 0,
    ) -> dict[str, Any]:
        """List detected field-level and lifecycle changes with bounded pagination."""
        _validate_int_bound(limit, minimum=1, name="limit")
        _validate_int_bound(offset, minimum=0, name="offset")

        parsed_type: ChangeEventType | None = None
        if event_type is not None:
            try:
                parsed_type = ChangeEventType(event_type.strip().lower())
            except ValueError as exc:
                valid = ", ".join(member.value for member in ChangeEventType)
                raise ValueError(
                    f"Invalid event_type {event_type!r}. Expected one of: {valid}"
                ) from exc

        parsed_run_id: UUID | None = None
        if run_id is not None:
            try:
                parsed_run_id = UUID(run_id.strip())
            except ValueError as exc:
                raise ValueError(f"Invalid run_id UUID: {run_id!r}") from exc

        since_dt = _parse_since_iso(since_iso)
        effective_limit = min(limit, _MAX_PAGE_LIMIT)

        if self._db.change_repo is None:
            raise ValueError("ChangeEventRepository is not configured")

        rows = self._db.change_repo.list_changes(
            source_id=source_id,
            event_type=parsed_type,
            field_name=field_name,
            run_id=parsed_run_id,
            since=since_dt,
            limit=effective_limit + 1,
            offset=offset,
        )
        has_more = len(rows) > effective_limit
        page = rows[:effective_limit]
        next_offset = offset + effective_limit if has_more else None
        return {
            "items": [_serialize_change_event(item) for item in page],
            "returned": len(page),
            "has_more": has_more,
            "next_offset": next_offset,
        }


def create_mcp_server(db: DbReadContainer) -> MCPServer:
    """Create a read-only Faramir MCP server wired to a DbReadContainer."""
    server = MCPServer("faramir", version=__version__)
    service = FaramirMcpService(db)

    @server.tool(annotations=_READ_ONLY_ANNOTATIONS)
    def search_mentions(
        source_id: str | None = None,
        tag: str | None = None,
        query: str | None = None,
        since_iso: str | None = None,
        limit: int = 20,
        offset: int = 0,
        body_max_chars: int = 500,
    ) -> dict[str, Any]:
        """Search persisted mentions with bounded pagination and truncated body excerpts."""
        try:
            return service.search_mentions(
                source_id=source_id,
                tag=tag,
                query=query,
                since_iso=since_iso,
                limit=limit,
                offset=offset,
                body_max_chars=body_max_chars,
            )
        except ValueError as exc:
            raise ToolError(str(exc)) from exc

    @server.tool(annotations=_READ_ONLY_ANNOTATIONS)
    def get_mention(source_id: str, external_id: str) -> dict[str, Any]:
        """Fetch one full persisted mention by natural key (source_id, external_id)."""
        try:
            return service.get_mention(source_id=source_id, external_id=external_id)
        except ValueError as exc:
            raise ToolError(str(exc)) from exc

    @server.tool(annotations=_READ_ONLY_ANNOTATIONS)
    def get_source_health(source_id: str | None = None) -> dict[str, Any]:
        """Inspect operational health, active selectors, and 7-day baselines for sources."""
        try:
            return service.get_source_health(source_id=source_id)
        except ValueError as exc:
            raise ToolError(str(exc)) from exc

    @server.tool(annotations=_READ_ONLY_ANNOTATIONS)
    def list_quarantined_batches(
        source_id: str | None = None,
        status: str = "pending_review",
        limit: int = 10,
    ) -> dict[str, Any]:
        """List compact quarantined batch metadata and contract violations."""
        try:
            return service.list_quarantined_batches(
                source_id=source_id,
                status=status,
                limit=limit,
            )
        except ValueError as exc:
            raise ToolError(str(exc)) from exc

    @server.tool(annotations=_READ_ONLY_ANNOTATIONS)
    def list_changes(
        source_id: str | None = None,
        event_type: str | None = None,
        field_name: str | None = None,
        run_id: str | None = None,
        since_iso: str | None = None,
        limit: int = 20,
        offset: int = 0,
    ) -> dict[str, Any]:
        """List detected field-level and lifecycle changes with bounded pagination."""
        try:
            return service.list_changes(
                source_id=source_id,
                event_type=event_type,
                field_name=field_name,
                run_id=run_id,
                since_iso=since_iso,
                limit=limit,
                offset=offset,
            )
        except ValueError as exc:
            raise ToolError(str(exc)) from exc
        except Exception as exc:
            if _is_missing_change_events_table(exc):
                raise ToolError(_MISSING_CHANGE_TABLE_HINT) from exc
            raise

    return server


def run_mcp_stdio(config: AppConfig) -> None:
    """Run the read-only Faramir MCP server over stdio with logging restricted to stderr."""
    logging.basicConfig(stream=sys.stderr, level=logging.WARNING, force=True)
    with build_db_container(config) as db:
        server = create_mcp_server(db)
        server.run(transport="stdio")
