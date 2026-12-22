"""Pydantic response schemas for the event_log admin dashboard."""

from datetime import datetime
from typing import Any

from pydantic import BaseModel, ConfigDict


class EventTypeStats(BaseModel):
    """
    Per-event-type throughput, outcome, and latency counts.

    Attributes:
        event_type: The domain-event channel.
        total: Total events of this type in the window.
        published: Count still in the published state.
        queued: Count handed to the durable job queue (terminal in event_log;
            execution is tracked per-subscriber in the Jobs dashboard).
        processing: Count currently processing.
        completed: Count that finished successfully.
        failed: Count that failed.
        dead_letter: Count moved to dead-letter.
        avg_processing_time_ms: Mean handler time, or None when unmeasured.
        max_processing_time_ms: Slowest handler time, or None.
    """

    event_type: str
    total: int
    published: int
    queued: int
    processing: int
    completed: int
    failed: int
    dead_letter: int
    avg_processing_time_ms: float | None
    max_processing_time_ms: int | None


class EventLogPending(BaseModel):
    """
    A group of not-yet-finished events and its oldest age.

    Attributes:
        event_type: The domain-event channel.
        status: The pending state (published or processing).
        count: Number of events in this group.
        oldest_seconds: Age of the oldest event in the group, in seconds.
    """

    event_type: str
    status: str
    count: int
    oldest_seconds: float | None


class EventLogFailure(BaseModel):
    """
    A single failed or dead-lettered event for inspection.

    Attributes:
        id: The event_id.
        event_type: The domain-event channel.
        event_source: Where the event originated.
        handler_name: The subscriber(s) that processed the event.
        error_message: The failure reason.
        retry_count: Processing attempts so far.
        event_metadata: Correlation context (request_id, plus any host-defined keys).
        created_at: When the event was published.
        completed_at: When processing finished.
    """

    model_config = ConfigDict(from_attributes=True)

    id: str
    event_type: str
    event_source: str
    handler_name: str | None
    error_message: str | None
    retry_count: int
    event_metadata: dict[str, Any] | None
    created_at: datetime
    completed_at: datetime | None


class EventInfo(BaseModel):
    """
    One event's row in the event log, without its payload.

    Attributes:
        id: The event_id.
        event_type: The domain-event channel.
        event_source: Where the event originated.
        status: ``published``, ``queued``, ``processing``, ``completed``, ``failed`` or ``dead_letter``.
            ``queued`` is the final status of a durable event: its outcome is the state of its jobs
            (:func:`jasil.admin.get_event_jobs`).
        handler_name: The subscriber(s) that processed the event.
        worker_id: The process/consumer that handled the event.
        error_message: The failure reason.
        retry_count: Processing attempts so far.
        processing_time_ms: Handler execution time in milliseconds.
        event_metadata: Correlation context (request_id, plus any host-defined keys).
        created_at: When the event was published.
        processed_at: When a consumer picked the event up.
        completed_at: When processing finished.
    """

    model_config = ConfigDict(from_attributes=True)

    id: str
    event_type: str
    event_source: str
    status: str
    handler_name: str | None
    worker_id: str | None
    error_message: str | None
    retry_count: int
    processing_time_ms: int | None
    event_metadata: dict[str, Any] | None
    created_at: datetime
    processed_at: datetime | None
    completed_at: datetime | None


class EventFilters(BaseModel):
    """
    The filters :func:`jasil.admin.list_events` accepts. Every one narrows; none is required.

    ``None`` is no filter and an empty list matches nothing. An unknown field is refused.

    Attributes:
        statuses: Match any of these statuses (see :class:`EventInfo`).
        event_types: Match any of these event channels.
        request_id: Match the events published under this request id.
        from_ts: Earliest ``created_at``, inclusive; 24 hours before ``to_ts`` when omitted.
        to_ts: Latest ``created_at``, inclusive; now when omitted.
    """

    model_config = ConfigDict(extra="forbid")

    statuses: list[str] | None = None
    event_types: list[str] | None = None
    request_id: str | None = None
    from_ts: datetime | None = None
    to_ts: datetime | None = None


class EventPage(BaseModel):
    """
    One page of events, newest first.

    Attributes:
        events: The events.
        next_cursor: Passed back to read the next page; ``None`` after the last.
    """

    events: list[EventInfo]
    next_cursor: str | None = None


class EventLogSummary(BaseModel):
    """
    The full admin-dashboard payload, aggregated from event_log.

    Attributes:
        window_hours: The look-back window applied to the aggregates.
        total_events: Total events recorded within the window.
        by_type: Per-event-type throughput/outcome/latency stats.
        pending: Not-yet-finished event groups and their oldest age.
        recent_failures: The most recent failed/dead-lettered events.
    """

    window_hours: int
    total_events: int
    by_type: list[EventTypeStats]
    pending: list[EventLogPending]
    recent_failures: list[EventLogFailure]
