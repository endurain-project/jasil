"""CRUD for the event_log table — lifecycle writes and dashboard aggregates.

**Internal.** Not covered by the API-stability contract, and it reaches a model
at import time, so it cannot be imported before ``jasil.orm.map_models`` has run.
Hosts wanting the dashboard aggregate should use :mod:`jasil.admin`, which is
importable from anywhere and opens its own session.

**Every write here commits the session it is given, except** ``record_queued`` with
``commit=False``, which only flushes so the row joins the caller's transaction. The
recorder hands each other write a short-lived session of its own; pass a session
JASIL owns, not one carrying a caller's uncommitted work.

The recording helpers write the event lifecycle: ``record_published`` /
``mark_processing`` / ``mark_completed`` / ``mark_failed`` for bus-delivered
events (via the recorder in :mod:`jasil.event_log.recorder`), and ``record_queued``
for events handed to the durable job queue (via the publish facade).

The row's primary key is the event id, which a producer may reuse. A reused id keeps the first row:
``record_published`` ignores the duplicate, and the ``mark_*`` transitions update only a row of the same
``event_type`` that is not ``queued``, so a bus event never rewrites another event's row or a durable event's
terminal ``queued`` row.

The ``get_event_log_summary`` and ``list_events`` reads power the admin dashboard. Every query here is
portable SQL so the same code runs on PostgreSQL, MySQL and SQLite.
"""

from collections import defaultdict
from collections.abc import Sequence
from datetime import datetime, timedelta

from sqlalchemy import ColumnElement, func, select, update
from sqlalchemy.orm import Session, load_only

import jasil._core.pruning as pruning
import jasil.event_log.schema as event_log_schema
from jasil._core.dialects import insert_ignoring_conflict, json_string_equals
from jasil._core.limits import (
    MAX_DASHBOARD_LIST_LIMIT,
    MAX_HANDLER_NAME_LENGTH,
    MAX_STORED_ERROR_LENGTH,
    MAX_WORKER_ID_LENGTH,
    check_limit,
    fit_length,
)
from jasil._core.listing import MAX_ADMIN_WINDOW, fetch_page, match_any, time_range
from jasil._core.sessions import commit_or_flush
from jasil._core.timestamps import age_seconds
from jasil.event_log.models import EventLog
from jasil.events import META_REQUEST_ID, Event

_STATUS_PUBLISHED = "published"
_STATUS_QUEUED = "queued"
_STATUS_PROCESSING = "processing"
_STATUS_COMPLETED = "completed"
_STATUS_FAILED = "failed"
_STATUS_DEAD_LETTER = "dead_letter"


def _bus_row(event: Event) -> tuple[ColumnElement[bool], ...]:
    """The conditions selecting the row a bus transition may update: this event's, and not a durable ``queued`` one."""
    return (
        EventLog.id == event.event_id,
        EventLog.event_type == event.event_type,
        EventLog.status != _STATUS_QUEUED,
    )


def record_published(event: Event, db: Session, *, now: datetime) -> None:
    """
    Insert the initial ``published`` row for a freshly published event, unless its id already has one.

    A reused id writes nothing, so the row keeps the first event's type, source and payload.

    Args:
        event: The event envelope being published.
        db: Active database session.
        now: The platform clock's instant, stored as ``created_at``.

    Returns:
        None.
    """
    values = {
        "id": event.event_id,
        "event_type": event.event_type,
        "event_source": event.source,
        "event_payload": event.payload,
        "event_metadata": event.metadata or None,
        "status": _STATUS_PUBLISHED,
        "retry_count": event.retry_count,
        "created_at": now,
    }
    db.execute(insert_ignoring_conflict(EventLog, values, conflict_columns=["id"], db=db))
    db.commit()


def record_queued(event: Event, db: Session, *, now: datetime, commit: bool = True) -> None:
    """
    Insert a terminal ``queued`` row for an event handed to the durable job queue.

    Durable events are executed by the worker (tracked per-subscriber in
    ``processing_jobs``), not by the event bus, so ``queued`` is terminal from the
    event_log's perspective: it keeps durable events visible in the dashboard
    without counting them as perpetually ``pending``. Execution detail lives in
    the Jobs dashboard.

    Args:
        event: The event envelope being staged for durable delivery.
        db: Active database session.
        now: The platform clock's instant, stored as ``created_at``.
        commit: When True (default), commit immediately. When False, flush only
            so the row joins the caller's open transaction and commits or rolls
            back with it.

    Returns:
        None.
    """
    db.add(
        EventLog(
            id=event.event_id,
            event_type=event.event_type,
            event_source=event.source,
            event_payload=event.payload,
            event_metadata=event.metadata or None,
            status=_STATUS_QUEUED,
            retry_count=event.retry_count,
            created_at=now,
        )
    )
    commit_or_flush(db, commit)


def mark_processing(event: Event, worker_id: str, db: Session, *, now: datetime) -> None:
    """
    Transition an event to ``processing`` when a consumer picks it up.

    Args:
        event: The event whose row is updated; a row of another ``event_type`` or a ``queued`` one is left alone.
        worker_id: The process/consumer handling the event.
        db: Active database session.
        now: The platform clock's instant, stored as ``processed_at``.

    Returns:
        None.
    """
    db.execute(
        update(EventLog)
        .where(*_bus_row(event))
        .values(
            status=_STATUS_PROCESSING,
            worker_id=fit_length(worker_id, MAX_WORKER_ID_LENGTH),
            processed_at=now,
        )
    )
    db.commit()


def mark_completed(
    event: Event, handler_name: str | None, processing_time_ms: int, db: Session, *, now: datetime
) -> None:
    """
    Transition an event to ``completed`` after its handlers succeed.

    Args:
        event: The event whose row is updated; a row of another ``event_type`` or a ``queued`` one is left alone.
        handler_name: The subscriber(s) that processed the event.
        processing_time_ms: Handler execution time in milliseconds.
        db: Active database session.
        now: The platform clock's instant, stored as ``completed_at``.

    Returns:
        None.
    """
    db.execute(
        update(EventLog)
        .where(*_bus_row(event))
        .values(
            status=_STATUS_COMPLETED,
            handler_name=fit_length(handler_name, MAX_HANDLER_NAME_LENGTH),
            processing_time_ms=processing_time_ms,
            completed_at=now,
        )
    )
    db.commit()


def mark_failed(
    event: Event,
    handler_name: str | None,
    error_message: str,
    processing_time_ms: int,
    db: Session,
    *,
    now: datetime,
) -> None:
    """
    Transition an event to ``failed`` when a handler raises.

    Args:
        event: The event whose row is updated; a row of another ``event_type`` or a ``queued`` one is left alone.
        handler_name: The subscriber(s) that processed the event.
        error_message: The failure reason (truncated for storage).
        processing_time_ms: Handler execution time in milliseconds.
        db: Active database session.
        now: The platform clock's instant, stored as ``completed_at``.

    Returns:
        None.
    """
    db.execute(
        update(EventLog)
        .where(*_bus_row(event))
        .values(
            status=_STATUS_FAILED,
            handler_name=fit_length(handler_name, MAX_HANDLER_NAME_LENGTH),
            error_message=fit_length(error_message, MAX_STORED_ERROR_LENGTH),
            processing_time_ms=processing_time_ms,
            completed_at=now,
        )
    )
    db.commit()


def get_event_log_summary(
    db: Session,
    *,
    now: datetime,
    hours: int = 24,
    failure_limit: int = 20,
) -> event_log_schema.EventLogSummary:
    """
    Aggregate the event_log into the admin-dashboard payload.

    Args:
        db: Active database session.
        now: The instant the window ends at and pending ages are measured from.
        hours: Look-back window for throughput/outcome/latency stats.
        failure_limit: Maximum number of recent failures to return.

    Returns:
        The aggregated dashboard summary.
    """
    window_start = now - timedelta(hours=hours)
    by_type = _summarize_by_type(db, window_start)
    return event_log_schema.EventLogSummary(
        window_hours=hours,
        total_events=sum(stats.total for stats in by_type),
        by_type=by_type,
        pending=_summarize_pending(db, now),
        recent_failures=_recent_failures(db, failure_limit),
    )


def _summarize_by_type(db: Session, window_start: datetime) -> list[event_log_schema.EventTypeStats]:
    """
    Build per-event-type status counts and latency for the window.

    Args:
        db: Active database session.
        window_start: Only events created at/after this instant are counted.

    Returns:
        Per-event-type statistics, ordered by event type.
    """
    status_counts = db.execute(
        select(EventLog.event_type, EventLog.status, func.count())
        .where(EventLog.created_at >= window_start)
        .group_by(EventLog.event_type, EventLog.status)
    ).all()
    latency_rows = db.execute(
        select(
            EventLog.event_type,
            func.avg(EventLog.processing_time_ms),
            func.max(EventLog.processing_time_ms),
        )
        .where(EventLog.created_at >= window_start, EventLog.processing_time_ms.is_not(None))
        .group_by(EventLog.event_type)
    ).all()
    latency_by_type = {event_type: (avg, maximum) for event_type, avg, maximum in latency_rows}

    counts_by_type: dict[str, dict[str, int]] = defaultdict(lambda: defaultdict(int))
    for event_type, status, count in status_counts:
        counts_by_type[event_type][status] += count

    stats: list[event_log_schema.EventTypeStats] = []
    for event_type in sorted(counts_by_type):
        statuses = counts_by_type[event_type]
        avg, maximum = latency_by_type.get(event_type, (None, None))
        stats.append(
            event_log_schema.EventTypeStats(
                event_type=event_type,
                total=sum(statuses.values()),
                published=statuses.get(_STATUS_PUBLISHED, 0),
                queued=statuses.get(_STATUS_QUEUED, 0),
                processing=statuses.get(_STATUS_PROCESSING, 0),
                completed=statuses.get(_STATUS_COMPLETED, 0),
                failed=statuses.get(_STATUS_FAILED, 0),
                dead_letter=statuses.get(_STATUS_DEAD_LETTER, 0),
                avg_processing_time_ms=float(avg) if avg is not None else None,
                max_processing_time_ms=int(maximum) if maximum is not None else None,
            )
        )
    return stats


def _summarize_pending(db: Session, now: datetime) -> list[event_log_schema.EventLogPending]:
    """
    Group not-yet-finished events and compute each group's oldest age.

    Args:
        db: Active database session.
        now: Reference instant for the age computation.

    Returns:
        Pending groups, ordered oldest-first.
    """
    rows = db.execute(
        select(EventLog.event_type, EventLog.status, func.count(), func.min(EventLog.created_at))
        .where(EventLog.status.in_((_STATUS_PUBLISHED, _STATUS_PROCESSING)))
        .group_by(EventLog.event_type, EventLog.status)
    ).all()
    pending = [
        event_log_schema.EventLogPending(
            event_type=event_type,
            status=status,
            count=count,
            oldest_seconds=age_seconds(oldest, now),
        )
        for event_type, status, count, oldest in rows
    ]
    pending.sort(key=lambda group: group.oldest_seconds or 0.0, reverse=True)
    return pending


def _recent_failures(db: Session, limit: int) -> list[event_log_schema.EventLogFailure]:
    """
    Fetch the most recent failed/dead-lettered events.

    Args:
        db: Active database session.
        limit: Maximum number of rows to return.

    Returns:
        Recent failures, newest first.
    """
    rows: Sequence[EventLog] = (
        db.execute(
            select(EventLog)
            .where(EventLog.status.in_((_STATUS_FAILED, _STATUS_DEAD_LETTER)))
            .order_by(EventLog.created_at.desc())
            .limit(limit)
        )
        .scalars()
        .all()
    )
    return [event_log_schema.EventLogFailure.model_validate(row) for row in rows]


def delete_events_before(cutoff: datetime, *, db: Session, batch_size: int = pruning.PRUNE_BATCH_SIZE) -> int:
    """
    Delete ``event_log`` rows older than ``cutoff``, in bounded batches.

    Every row is prunable regardless of status: event_log is a best-effort,
    safe-to-lose observability trail (the dashboard is a recent-window view), so
    nothing here is a source of truth worth preserving past the retention window.

    Args:
        cutoff: Delete rows whose ``created_at`` is strictly before this instant.
        db: Active database session.
        batch_size: Maximum rows deleted per batch.

    Returns:
        The total number of rows deleted.
    """
    return pruning.bounded_delete(EventLog, EventLog.created_at < cutoff, db=db, batch_size=batch_size)


def list_events(
    filters: event_log_schema.EventFilters, *, now: datetime, db: Session, cursor: str | None, limit: int
) -> event_log_schema.EventPage:
    """
    Return one page of events, newest first.

    Args:
        filters: What to match.
        now: The current instant, the end of the default time range.
        db: Active database session.
        cursor: The previous page's ``next_cursor``, or ``None`` for the first page.
        limit: Rows per page.

    Returns:
        The page. The payload column is not selected.
    """
    check_limit(limit, maximum=MAX_DASHBOARD_LIST_LIMIT, name="limit")
    from_ts, to_ts = time_range(filters.from_ts, filters.to_ts, now=now, maximum=MAX_ADMIN_WINDOW)
    columns = [getattr(EventLog, name) for name in event_log_schema.EventInfo.model_fields]
    bind = db.get_bind(EventLog)
    statement = (
        select(EventLog)
        .options(load_only(*columns, raiseload=True))
        .where(
            EventLog.created_at >= from_ts,
            EventLog.created_at <= to_ts,
            *match_any((EventLog.status, filters.statuses), (EventLog.event_type, filters.event_types), bind=bind),
        )
    )
    if filters.request_id is not None:
        statement = statement.where(
            json_string_equals(EventLog.event_metadata, META_REQUEST_ID, filters.request_id, bind=bind)
        )
    rows, next_cursor = fetch_page(
        statement, EventLog.created_at, EventLog.id, db=db, cursor=cursor, limit=limit, name="events"
    )
    return event_log_schema.EventPage(
        events=[event_log_schema.EventInfo.model_validate(row) for row in rows], next_cursor=next_cursor
    )
