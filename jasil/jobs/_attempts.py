"""Internal reads and pruning of ``job_attempts``, the per-attempt history.

The writes live in :mod:`jasil.jobs.crud`, beside the job state change each one
must share a transaction with. Everything here reads, or prunes, and is surfaced
to hosts through :mod:`jasil.admin`.
"""

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from sqlalchemy import and_, case, delete, exists, func, select
from sqlalchemy.orm import Session

from jasil._core.limits import MAX_DASHBOARD_LIST_LIMIT, check_limit
from jasil._core.listing import MAX_ADMIN_WINDOW, fetch_page, match_any, time_range
from jasil._core.pruning import PRUNE_BATCH_SIZE, PRUNE_MAX_BATCHES
from jasil.jobs.models import JobAttempt, ProcessingJob
from jasil.jobs.schema import (
    AttemptFilters,
    AttemptPage,
    DurationBuckets,
    EventJobs,
    JobAttemptInfo,
    JobDetail,
    WorkerAttempts,
)

#: How one attempt to run a job ended, as recorded in ``job_attempts.outcome``.
OUTCOME_COMPLETED = "completed"  # the handler succeeded and this claim recorded it
OUTCOME_FAILED = "failed"  # the handler raised; the job was rescheduled with backoff
OUTCOME_DEFERRED = "deferred"  # the handler asked to run again later; no attempt was consumed
OUTCOME_CONTINUED = "continued"  # the handler made progress and requeued itself; the failure budget restarts
OUTCOME_DEAD_LETTER = "dead_letter"  # the handler raised on the last attempt
OUTCOME_LEASE_EXPIRED = "lease_expired"  # the lease ran out with no result: the worker died or went silent
OUTCOME_SUPERSEDED = "superseded"  # the handler finished after its job was taken: it ran twice
OUTCOME_RELEASED = "released"  # claimed but never run; returned to pending with the attempt refunded
OUTCOME_ABANDONED = "abandoned"  # exceeded the maximum runtime; signalled and left to the reaper

DEFAULT_ATTEMPT_LIMIT = 50
MAX_ATTEMPT_LIMIT = 500
MAX_EVENT_JOBS = 200
DEFAULT_WORKER_ATTEMPT_PAGE_SIZE = 100
MAX_WORKER_ATTEMPT_PAGE_SIZE = 500

# Upper bounds, in milliseconds, of the duration buckets, in order. The fixed
# boundaries are part of ``DurationBuckets``, so they are not configurable.
_BUCKET_BOUNDS_MS = (100, 1_000, 10_000, 60_000, 300_000)


@dataclass(frozen=True)
class AttemptStats:
    """Duration and double-run figures for one group of attempts."""

    avg_duration_ms: float | None
    max_duration_ms: int | None
    buckets: DurationBuckets
    superseded: int


def attempt_stats(db: Session, *group_by: Any, window_start: datetime) -> dict[tuple[Any, ...], AttemptStats]:
    """Aggregate attempts that ended since ``window_start``, per ``group_by`` key.

    Durations describe attempts that *completed*, since they say how long
    successful work takes; ``superseded`` counts every attempt that ended by
    finishing after its job was taken. Only portable aggregates are used
    (average, maximum, conditional sums), so every dialect agrees.

    Args:
        db: Active database session.
        *group_by: Columns of :class:`JobAttempt` to group by.
        window_start: Attempts that ended before this are not counted.

    Returns:
        ``{key tuple: stats}``; a group with no attempts in the window is absent.
    """
    completed = JobAttempt.outcome == OUTCOME_COMPLETED
    duration = JobAttempt.duration_ms
    lower = (None, *_BUCKET_BOUNDS_MS)
    upper = (*_BUCKET_BOUNDS_MS, None)
    bucket_columns = []
    for low, high in zip(lower, upper, strict=True):
        conditions = [completed, duration.is_not(None)]
        if low is not None:
            conditions.append(duration >= low)
        if high is not None:
            conditions.append(duration < high)
        bucket_columns.append(func.coalesce(func.sum(case((and_(*conditions), 1), else_=0)), 0))
    rows = db.execute(
        select(
            *group_by,
            func.avg(case((completed, duration))),
            func.max(case((completed, duration))),
            *bucket_columns,
            func.coalesce(func.sum(case((JobAttempt.outcome == OUTCOME_SUPERSEDED, 1), else_=0)), 0),
        )
        .where(JobAttempt.finished_at >= window_start)
        .group_by(*group_by)
    ).all()
    width = len(group_by)
    stats: dict[tuple[Any, ...], AttemptStats] = {}
    for row in rows:
        average, slowest, *counts = row[width:]
        *buckets, superseded = counts
        stats[tuple(row[:width])] = AttemptStats(
            avg_duration_ms=float(average) if average is not None else None,
            max_duration_ms=int(slowest) if slowest is not None else None,
            buckets=DurationBuckets(
                under_100ms=int(buckets[0]),
                under_1s=int(buckets[1]),
                under_10s=int(buckets[2]),
                under_1m=int(buckets[3]),
                under_5m=int(buckets[4]),
                over_5m=int(buckets[5]),
            ),
            superseded=int(superseded),
        )
    return stats


def last_worker_ids(db: Session, job_ids: list[str]) -> dict[str, str]:
    """Return the worker of each job's most recent attempt (jobs with none are absent)."""
    if not job_ids:
        return {}
    rows = db.execute(
        select(JobAttempt.job_id, JobAttempt.worker_id)
        .where(JobAttempt.job_id.in_(job_ids))
        # A released claim never ran, and shares its attempt number (and, on
        # second-resolution MySQL, its timestamp) with the claim that did.
        .order_by(
            case((func.coalesce(JobAttempt.outcome, "") == OUTCOME_RELEASED, 1), else_=0),
            JobAttempt.claimed_at.desc(),
            JobAttempt.id.desc(),
        )
    ).all()
    latest: dict[str, str] = {}
    for job_id, worker_id in rows:
        latest.setdefault(job_id, worker_id)
    return latest


def _history(db: Session, job_id: str, limit: int) -> list[JobAttemptInfo]:
    attempts: Sequence[JobAttempt] = (
        db.execute(
            select(JobAttempt)
            .where(JobAttempt.job_id == job_id)
            .order_by(JobAttempt.claimed_at.desc(), JobAttempt.id.desc())
            .limit(limit)
        )
        .scalars()
        .all()
    )
    return [JobAttemptInfo.model_validate(attempt) for attempt in attempts]


def get_job_detail(
    job_id: str,
    *,
    db: Session,
    attempt_limit: int = DEFAULT_ATTEMPT_LIMIT,
    record_attempts: bool = True,
) -> JobDetail | None:
    """Return one job with its attempts, newest first; ``None`` when it does not exist."""
    check_limit(attempt_limit, maximum=MAX_ATTEMPT_LIMIT, name="attempt_limit")
    job = db.get(ProcessingJob, job_id)
    if job is None:
        return None
    detail = JobDetail.model_validate(job)
    return detail.model_copy(
        update={"history": _history(db, job_id, attempt_limit), "attempts_recorded": record_attempts}
    )


def get_event_jobs(
    event_id: str,
    *,
    db: Session,
    attempt_limit: int = 20,
    record_attempts: bool = True,
) -> EventJobs:
    """Return every subscriber's job for ``event_id``, each with its newest attempts."""
    check_limit(attempt_limit, maximum=MAX_ATTEMPT_LIMIT, name="attempt_limit")
    jobs: Sequence[ProcessingJob] = (
        db.execute(
            select(ProcessingJob)
            .where(ProcessingJob.event_id == event_id)
            .order_by(ProcessingJob.created_at, ProcessingJob.subscriber_id)
            .limit(MAX_EVENT_JOBS)
        )
        .scalars()
        .all()
    )
    details = [
        JobDetail.model_validate(job).model_copy(
            update={"history": _history(db, job.id, attempt_limit), "attempts_recorded": record_attempts}
        )
        for job in jobs
    ]
    return EventJobs(event_id=event_id, jobs=details, attempts_recorded=record_attempts)


def get_worker_attempts(
    instance_id: str,
    *,
    db: Session,
    limit: int = DEFAULT_WORKER_ATTEMPT_PAGE_SIZE,
    cursor: str | None = None,
    record_attempts: bool = True,
) -> WorkerAttempts:
    """Return one page of a worker instance's attempts, newest first."""
    check_limit(limit, maximum=MAX_WORKER_ATTEMPT_PAGE_SIZE, name="limit")
    rows, next_cursor = fetch_page(
        select(JobAttempt).where(JobAttempt.worker_id == instance_id),
        JobAttempt.claimed_at,
        JobAttempt.id,
        db=db,
        cursor=cursor,
        limit=limit,
        name="worker attempts",
    )
    return WorkerAttempts(
        instance_id=instance_id,
        attempts=[JobAttemptInfo.model_validate(row) for row in rows],
        next_cursor=next_cursor,
        attempts_recorded=record_attempts,
    )


def list_attempts(
    filters: AttemptFilters,
    *,
    now: datetime,
    db: Session,
    cursor: str | None,
    limit: int,
    record_attempts: bool,
) -> AttemptPage:
    """Return one page of attempts across every job, newest first."""
    check_limit(limit, maximum=MAX_DASHBOARD_LIST_LIMIT, name="limit")
    from_ts, to_ts = time_range(filters.from_ts, filters.to_ts, now=now, maximum=MAX_ADMIN_WINDOW)
    statement = select(JobAttempt).where(
        JobAttempt.claimed_at >= from_ts,
        JobAttempt.claimed_at <= to_ts,
        *match_any(
            (JobAttempt.outcome, filters.outcomes),
            (JobAttempt.subscriber_id, filters.subscriber_ids),
            (JobAttempt.queue, filters.queues),
            (JobAttempt.event_type, filters.event_types),
            (JobAttempt.worker_id, None if filters.worker_id is None else [filters.worker_id]),
            bind=db.get_bind(JobAttempt),
        ),
    )
    rows, next_cursor = fetch_page(
        statement, JobAttempt.claimed_at, JobAttempt.id, db=db, cursor=cursor, limit=limit, name="attempts"
    )
    return AttemptPage(
        attempts=[JobAttemptInfo.model_validate(row) for row in rows],
        next_cursor=next_cursor,
        attempts_recorded=record_attempts,
    )


def delete_attempts_before(cutoff: datetime, *, db: Session, batch_size: int = PRUNE_BATCH_SIZE) -> int:
    """Delete attempts claimed before ``cutoff``, in bounded batches.

    Every job that still exists keeps its whole history: live (``pending``,
    ``claimed``) and dead-lettered jobs by the rule that dead letters are kept for
    operator review, and a ``completed`` job until the job row itself is pruned
    (which is bounded per pass, so an old completed job can outlive the cutoff for
    a pass or two). Only attempts whose job is gone (pruned, or never existed) are
    orphans and go, so a job that still exists is never left with part of its
    history.

    Args:
        cutoff: Delete attempts whose ``claimed_at`` is strictly before this.
        db: Active database session.
        batch_size: Maximum rows deleted per batch.

    Returns:
        The total number of rows deleted.
    """
    # Any job row that still exists, whatever its state or age.
    kept = exists().where(ProcessingJob.id == JobAttempt.job_id)
    total = 0
    for _ in range(PRUNE_MAX_BATCHES):
        ids: list[str] = list(
            db.execute(select(JobAttempt.id).where(JobAttempt.claimed_at < cutoff, ~kept).limit(batch_size))
            .scalars()
            .all()
        )
        if not ids:
            break
        db.execute(delete(JobAttempt).where(JobAttempt.id.in_(ids)))
        db.commit()
        total += len(ids)
        if len(ids) < batch_size:
            break
    return total
