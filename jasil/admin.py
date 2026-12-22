"""The operator-facing surface: dashboard aggregates, paged listings and dead-letter replay.

The event-log and durable-job tables are what an operator needs to see, and the
queries that aggregate them live in :mod:`jasil.event_log.crud` and
:mod:`jasil.jobs.crud`. Neither is a good thing for a host to wire a route to:
both reach a model at import time, so importing either before
:func:`jasil.orm.map_models` has run raises, and both take a session they then
**commit** — which, handed a session that already carries an admin request's own
uncommitted work, commits that too.

This module is the stable seam in front of them. It is safe to import from
anywhere in the host's import graph (the model imports are deferred into the
functions), and no read here accepts a session: each opens a short-lived one of
its own, so a host cannot hand JASIL the transaction its request is in the middle
of. The two writes, :func:`replay_dead_letter_job` and
:func:`replay_dead_letter_jobs`, open and commit their own session too, unless the
caller passes ``db``: then they only add the replay to that transaction, as
:func:`jasil.audit.stage` adds an audit row, and the caller's commit or rollback
decides both::

    import jasil.admin as jasil_admin

    @router.get("/admin/jobs")
    def jobs_dashboard() -> jasil_admin.JobsSummary:
        return jasil_admin.get_jobs_summary()

    @router.post("/admin/jobs/{job_id}/replay")
    def replay(job_id: str) -> jasil_admin.JobReplayResult:
        return jasil_admin.replay_dead_letter_job(job_id)

The response schemas are re-exported here so a host can type its routes without
importing from an internal module. Authentication and authorization are the
host's: these functions expose operational data and a state-changing action,
and JASIL has no notion of who is calling.
"""

from datetime import datetime

from sqlalchemy.exc import OperationalError
from sqlalchemy.orm import Session

import jasil.orm as jasil_orm
import jasil.runtime as platform_runtime
from jasil._core.limits import MAX_DASHBOARD_LIST_LIMIT, MAX_DASHBOARD_WINDOW_HOURS, check_limit
from jasil._core.write_conflict import is_write_conflict
from jasil.event_log.schema import (
    EventFilters,
    EventInfo,
    EventLogFailure,
    EventLogPending,
    EventLogSummary,
    EventPage,
    EventTypeStats,
)
from jasil.jobs.schema import (
    AttemptFilters,
    AttemptPage,
    DeadLetterJob,
    DurationBuckets,
    EventJobs,
    JobAttemptInfo,
    JobDetail,
    JobFilters,
    JobInfo,
    JobPage,
    JobQueueStats,
    JobReplayResult,
    JobsReplayResult,
    JobsSummary,
    JobSubscriberStats,
    WorkerAttempts,
    WorkerInfo,
    WorkersSummary,
)
from jasil.settings import get_settings

__all__ = [
    "AttemptFilters",
    "AttemptPage",
    "DeadLetterJob",
    "DurationBuckets",
    "EventFilters",
    "EventInfo",
    "EventJobs",
    "EventLogFailure",
    "EventLogPending",
    "EventLogSummary",
    "EventPage",
    "EventTypeStats",
    "JobAttemptInfo",
    "JobDetail",
    "JobFilters",
    "JobInfo",
    "JobPage",
    "JobQueueStats",
    "JobReplayResult",
    "JobSubscriberStats",
    "JobsReplayResult",
    "JobsSummary",
    "WorkerAttempts",
    "WorkerInfo",
    "WorkersSummary",
    "get_event_jobs",
    "get_event_log_summary",
    "get_job",
    "get_jobs_summary",
    "get_worker",
    "get_worker_attempts",
    "get_workers_summary",
    "list_attempts",
    "list_events",
    "list_jobs",
    "replay_dead_letter_job",
    "replay_dead_letter_jobs",
]


def _check_window(hours: int) -> None:
    check_limit(hours, maximum=MAX_DASHBOARD_WINDOW_HOURS, name="hours")


def _stale_after(stale_after_seconds: float | None) -> float:
    if stale_after_seconds is not None:
        return stale_after_seconds
    return get_settings().jobs.heartbeat_interval_seconds * 3


def get_jobs_summary(*, hours: int = 24, dead_letter_limit: int = 50) -> JobsSummary:
    """Aggregate ``processing_jobs`` into the durable-jobs dashboard payload.

    Args:
        hours: Look-back window for the status and per-subscriber counts, from 1 to 8784 (366 days).
        dead_letter_limit: Maximum dead-letter jobs to return for inspection, from 0 to 500.

    Returns:
        Window counts, the per-subscriber breakdown, the age of the oldest
        unfinished job, and the current dead-letter queue. The window ends at
        the platform clock's instant.

    Raises:
        ValueError: When ``hours`` or ``dead_letter_limit`` is out of range.
        RuntimeError: When no platform has been published, or when
            ``jasil.orm.configure_sessionmaker`` has not run.
    """
    import jasil.jobs.crud as jobs_crud

    _check_window(hours)
    check_limit(dead_letter_limit, minimum=0, maximum=MAX_DASHBOARD_LIST_LIMIT, name="dead_letter_limit")
    now = platform_runtime.get_active_platform().clock.now()
    with jasil_orm.get_sessionmaker()() as db:
        return jobs_crud.get_jobs_summary(
            db,
            now=now,
            hours=hours,
            dead_letter_limit=dead_letter_limit,
            record_attempts=get_settings().jobs.record_attempts,
        )


def get_event_log_summary(*, hours: int = 24, failure_limit: int = 20) -> EventLogSummary:
    """Aggregate ``event_log`` into the observability dashboard payload.

    Args:
        hours: Look-back window for the throughput, outcome, and latency stats, from 1 to 8784 (366 days).
        failure_limit: Maximum recent failures to return, from 0 to 500.

    Returns:
        Per-event-type statistics, the not-yet-finished groups and their oldest
        age, and the most recent failures. The window ends at the platform
        clock's instant.

    Raises:
        ValueError: When ``hours`` or ``failure_limit`` is out of range.
        RuntimeError: When no platform has been published, or when
            ``jasil.orm.configure_sessionmaker`` has not run.
    """
    import jasil.event_log.crud as event_log_crud

    _check_window(hours)
    check_limit(failure_limit, minimum=0, maximum=MAX_DASHBOARD_LIST_LIMIT, name="failure_limit")
    now = platform_runtime.get_active_platform().clock.now()
    with jasil_orm.get_sessionmaker()() as db:
        return event_log_crud.get_event_log_summary(db, now=now, hours=hours, failure_limit=failure_limit)


def get_workers_summary(
    *,
    stale_after_seconds: float | None = None,
    limit: int = 100,
    cursor: str | None = None,
    hours: int = 24,
) -> WorkersSummary:
    """Return global worker totals and one bounded telemetry page.

    Status is operator telemetry only: JASIL does not map it onto a host health
    endpoint or choose an alert policy.

    Args:
        stale_after_seconds: Maximum heartbeat age still considered running.
            Defaults to three configured heartbeat intervals.
        limit: Page size from 1 through 500.
        cursor: Opaque cursor returned as ``next_cursor`` by the previous page.
        hours: Look-back window for each worker's attempt counts (attempts that
            ended within it) and ``last_finished_at``, from 1 to 8784 (366 days).

    Returns:
        Worker counts and retained worker-instance details. The attempt counts
        are ``None`` when this process does not record attempts, and
        ``claimed_by_stale_workers`` counts jobs waiting for the reaper behind a
        worker that stopped beating.

    Raises:
        ValueError: When ``hours`` or ``limit`` is out of range, or ``cursor`` is not one this function returned.
        RuntimeError: When no platform has been published, or when
            ``jasil.orm.configure_sessionmaker`` has not run.
    """
    import jasil.jobs._worker_registry as worker_registry

    _check_window(hours)
    now = platform_runtime.get_active_platform().clock.now()
    with jasil_orm.get_sessionmaker()() as db:
        return worker_registry.get_workers_summary(
            now=now,
            stale_after_seconds=_stale_after(stale_after_seconds),
            db=db,
            limit=limit,
            cursor=cursor,
            hours=hours,
            record_attempts=get_settings().jobs.record_attempts,
        )


def get_worker(instance_id: str, *, stale_after_seconds: float | None = None, hours: int = 24) -> WorkerInfo | None:
    """Return one worker with the same values :func:`get_workers_summary` gives for it.

    The fleet totals are not computed, so this is the cheap way to watch a single worker.

    Args:
        instance_id: The worker instance id (``WorkerInfo.instance_id``).
        stale_after_seconds: Maximum heartbeat age still considered running.
            Defaults to three configured heartbeat intervals.
        hours: Look-back window for the attempt counts and ``last_finished_at``, from 1 to 8784 (366 days).

    Returns:
        The worker, or ``None`` when it is unknown. The attempt counts are ``None`` when this process does not
        record attempts.

    Raises:
        ValueError: When ``hours`` or ``stale_after_seconds`` is out of range.
        RuntimeError: When no platform has been published, or when
            ``jasil.orm.configure_sessionmaker`` has not run.
    """
    import jasil.jobs._worker_registry as worker_registry

    _check_window(hours)
    now = platform_runtime.get_active_platform().clock.now()
    with jasil_orm.get_sessionmaker()() as db:
        return worker_registry.get_worker(
            instance_id,
            now=now,
            stale_after_seconds=_stale_after(stale_after_seconds),
            db=db,
            hours=hours,
            record_attempts=get_settings().jobs.record_attempts,
        )


def list_jobs(filters: JobFilters | None = None, cursor: str | None = None, limit: int = 100) -> JobPage:
    """List jobs, newest first, one keyset page at a time.

    A page boundary does not move while jobs run, because ``created_at`` never changes. The default time range
    does move with the clock, so set ``from_ts`` and ``to_ts`` to walk one fixed selection.

    Args:
        filters: What to match; see :class:`~jasil.jobs.schema.JobFilters`. The time range is over ``created_at``,
            defaults to the 24 hours before ``to_ts``, which defaults to now, and may cover at most 366 days.
        cursor: The previous page's ``next_cursor``, or ``None`` for the first page.
        limit: Jobs per page, from 1 through 500.

    Returns:
        The page and the cursor of the next one. Payloads are never returned.

    Raises:
        ValueError: When ``limit`` is out of range, ``from_ts`` is after ``to_ts``, the range is longer than
            366 days, or ``cursor`` is not one this function returned.
        RuntimeError: When no platform has been published, or when
            ``jasil.orm.configure_sessionmaker`` has not run.
    """
    import jasil.jobs.crud as jobs_crud

    now = platform_runtime.get_active_platform().clock.now()
    with jasil_orm.get_sessionmaker()() as db:
        return jobs_crud.list_jobs(filters or JobFilters(), now=now, db=db, cursor=cursor, limit=limit)


def list_events(filters: EventFilters | None = None, cursor: str | None = None, limit: int = 100) -> EventPage:
    """List the event log, newest first, one keyset page at a time.

    ``queued`` is the final status of a durable event here; its outcome is in :func:`get_event_jobs`.

    Args:
        filters: What to match; see :class:`~jasil.event_log.schema.EventFilters`. The time range is over
            ``created_at``, defaults to the 24 hours before ``to_ts``, which defaults to now, and may cover at most
            366 days. It bounds a ``request_id`` search too.
        cursor: The previous page's ``next_cursor``, or ``None`` for the first page.
        limit: Events per page, from 1 through 500.

    Returns:
        The page and the cursor of the next one. Payloads are never returned; ``error_message`` and
        ``event_metadata`` are.

    Raises:
        ValueError: When ``limit`` is out of range, ``from_ts`` is after ``to_ts``, the range is longer than
            366 days, or ``cursor`` is not one this function returned.
        RuntimeError: When no platform has been published, or when
            ``jasil.orm.configure_sessionmaker`` has not run.
    """
    import jasil.event_log.crud as event_log_crud

    now = platform_runtime.get_active_platform().clock.now()
    with jasil_orm.get_sessionmaker()() as db:
        return event_log_crud.list_events(filters or EventFilters(), now=now, db=db, cursor=cursor, limit=limit)


def list_attempts(filters: AttemptFilters | None = None, cursor: str | None = None, limit: int = 100) -> AttemptPage:
    """List attempts across every job, newest first, one keyset page at a time.

    A job that failed and then succeeded on a retry is found here by its failed attempt, and an attempt stays
    listed after its job is pruned, until the next prune removes the attempt too.

    Args:
        filters: What to match; see :class:`~jasil.jobs.schema.AttemptFilters`. The time range is over
            ``claimed_at``, defaults to the 24 hours before ``to_ts``, which defaults to now, and may cover at most
            366 days.
        cursor: The previous page's ``next_cursor``, or ``None`` for the first page.
        limit: Attempts per page, from 1 through 500.

    Returns:
        The page and the cursor of the next one. ``attempts_recorded`` is ``False`` when this process does not
        record attempts.

    Raises:
        ValueError: When ``limit`` is out of range, ``from_ts`` is after ``to_ts``, the range is longer than
            366 days, or ``cursor`` is not one this function returned.
        RuntimeError: When no platform has been published, or when
            ``jasil.orm.configure_sessionmaker`` has not run.
    """
    import jasil.jobs._attempts as attempts

    now = platform_runtime.get_active_platform().clock.now()
    with jasil_orm.get_sessionmaker()() as db:
        return attempts.list_attempts(
            filters or AttemptFilters(),
            now=now,
            db=db,
            cursor=cursor,
            limit=limit,
            record_attempts=get_settings().jobs.record_attempts,
        )


def get_job(job_id: str, *, attempt_limit: int = 50) -> JobDetail | None:
    """Return one job and its attempt history, newest attempt first.

    Answers "what happened to this job?": which worker ran each attempt, how long
    it took, how it ended, and why it failed.

    Args:
        job_id: The job id (as shown on a dead letter).
        attempt_limit: Most attempts to return, from 1 through 500.

    Returns:
        The job with its history, or ``None`` when no such job exists. With
        ``jobs.record_attempts`` off ``history`` holds only what was recorded
        earlier and ``attempts_recorded`` is ``False``.

    Raises:
        ValueError: When ``attempt_limit`` is out of range.
    """
    import jasil.jobs._attempts as attempts

    with jasil_orm.get_sessionmaker()() as db:
        return attempts.get_job_detail(
            job_id,
            db=db,
            attempt_limit=attempt_limit,
            record_attempts=get_settings().jobs.record_attempts,
        )


def get_event_jobs(event_id: str, *, attempt_limit: int = 20) -> EventJobs:
    """Return every subscriber's job for one event, each with its attempts.

    Answers "which worker processed this event, for each subscriber?". An event's
    ``event_log`` row records its publication only; a durable event's outcome is
    the state of these jobs.

    Args:
        event_id: The event id.
        attempt_limit: Most attempts to return per job, from 1 through 500.

    Returns:
        The event's jobs (at most 200), oldest first; empty when the event has
        none.

    Raises:
        ValueError: When ``attempt_limit`` is out of range.
    """
    import jasil.jobs._attempts as attempts

    with jasil_orm.get_sessionmaker()() as db:
        return attempts.get_event_jobs(
            event_id,
            db=db,
            attempt_limit=attempt_limit,
            record_attempts=get_settings().jobs.record_attempts,
        )


def get_worker_attempts(
    instance_id: str,
    *,
    limit: int = 100,
    cursor: str | None = None,
) -> WorkerAttempts:
    """Return one page of a worker instance's attempts, newest first.

    Answers "what has this worker been doing, and how did it go?".

    Args:
        instance_id: The worker instance id (``WorkerInfo.instance_id``).
        limit: Page size from 1 through 500.
        cursor: Opaque cursor returned as ``next_cursor`` by the previous page.

    Returns:
        The page of attempts; empty for an unknown worker.

    Raises:
        ValueError: When ``limit`` is out of range or ``cursor`` is not one
            this function returned.
    """
    import jasil.jobs._attempts as attempts

    with jasil_orm.get_sessionmaker()() as db:
        return attempts.get_worker_attempts(
            instance_id,
            db=db,
            limit=limit,
            cursor=cursor,
            record_attempts=get_settings().jobs.record_attempts,
        )


def replay_dead_letter_job(job_id: str, *, db: Session | None = None, now: datetime | None = None) -> JobReplayResult:
    """Requeue a dead-lettered job for a fresh run with a full attempt budget.

    Only a job currently in ``dead_letter`` is affected, so replaying one twice
    is harmless: the second call finds it ``pending`` and reports ``False``.

    Without ``db`` the replay runs and commits on a session of its own. With it,
    the replay is added to the caller's transaction and not committed, so an audit
    row staged on the same session (:func:`jasil.audit.stage`) is made durable by
    the same commit, and a rollback undoes both.

    Args:
        job_id: The job to replay.
        db: The caller's session, to replay in its transaction without committing.
        now: The instant the job becomes available again; the published
            platform's clock when omitted.

    Returns:
        Whether a dead-letter job was requeued and, when it was, its subscriber
        and event type, read by the statement that requeued it.

    Raises:
        RuntimeError: When ``now`` is omitted and no platform has been published,
            or when ``db`` is omitted and ``jasil.orm.configure_sessionmaker`` has
            not run.
    """
    import jasil.jobs.crud as jobs_crud

    if now is None:
        now = platform_runtime.get_active_platform().clock.now()
    if db is not None:
        return jobs_crud.replay_dead_letter_job(job_id, now=now, db=db, commit=False)
    with jasil_orm.get_sessionmaker()() as session:
        return jobs_crud.replay_dead_letter_job(job_id, now=now, db=session)


def replay_dead_letter_jobs(
    filters: JobFilters, *, limit: int = 100, db: Session | None = None, now: datetime | None = None
) -> JobsReplayResult:
    """Requeue the oldest dead letters matching ``filters``, each as :func:`replay_dead_letter_job` would.

    Takes the filters of :func:`list_jobs` with the same time range defaults, so an operator can list a selection
    and replay it; set ``from_ts`` and ``to_ts`` to keep the two identical, because the default range moves with
    the clock. Only jobs in ``dead_letter`` are touched. Repeat the call while it returns a full batch.

    Concurrent calls never requeue or count a job twice. When two select the same jobs, one of them counts fewer,
    possibly 0, although more dead letters match.

    Without ``db`` the replay runs and commits on a session of its own. With it, the replay is added to the
    caller's transaction and not committed, so one audit row staged on the same session
    (:func:`jasil.audit.stage`) records the whole batch, and a rollback undoes both.

    Args:
        filters: Which dead letters; ``statuses`` may only be omitted or ``["dead_letter"]``.
        limit: Most jobs to requeue, from 1 through 500.
        db: The caller's session, to replay in its transaction without committing.
        now: The instant the jobs become available again, and the end of the default time range; the published
            platform's clock when omitted.

    Returns:
        How many jobs this call requeued.

    Raises:
        ValueError: When ``limit`` is out of range, ``filters.statuses`` names another status, or the time range
            is inverted or longer than 366 days.
        RuntimeError: When ``now`` is omitted and no platform has been published,
            or when ``db`` is omitted and ``jasil.orm.configure_sessionmaker`` has
            not run.
        sqlalchemy.exc.OperationalError: With ``db``, when MariaDB 11.8 or newer refuses the write (error 1020)
            because another transaction changed a selected job. The server has rolled the caller's transaction
            back, so the caller has to repeat all of it. Without ``db`` the replay is repeated once first.
    """
    import jasil.jobs.crud as jobs_crud

    replay_at = now if now is not None else platform_runtime.get_active_platform().clock.now()
    if db is not None:
        return jobs_crud.replay_dead_letter_jobs(filters, now=replay_at, db=db, limit=limit, commit=False)

    def replay() -> JobsReplayResult:
        with jasil_orm.get_sessionmaker()() as session:
            return jobs_crud.replay_dead_letter_jobs(filters, now=replay_at, db=session, limit=limit)

    try:
        return replay()
    except OperationalError as error:
        if not is_write_conflict(error):
            raise
        # The refused transaction held nothing but this replay, so repeating it on a fresh snapshot is safe.
        return replay()
