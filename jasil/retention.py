"""Scheduled retention pruning for the substrate's append-only bookkeeping tables.

The event-log and durable-job tables are append-only: every event writes an
``event_log`` row, the relay stamps ``event_outbox`` rows, and each
``(event, subscriber)`` pair produces a ``processing_jobs`` row. Left alone they
grow without bound, fastest in whichever subsystem publishes most. This module
prunes rows past their retention window on a schedule (one window for the
event_log trail, another for the durable-job tables — each configured and
disabled independently), deleting only what is safe to lose:

* every ``event_log`` row (best-effort, safe-to-lose observability trail),
* relayed ``event_outbox`` rows (already fanned out into jobs), and
* ``completed`` ``processing_jobs`` rows, plus stopped/stale worker telemetry.

In-flight and human-actionable rows are never touched: unrelayed outbox rows
(pending relay), ``pending`` / ``claimed`` jobs (in-flight work), and
``dead_letter`` jobs (kept for operator review). It runs single-runner across
replicas via the platform ``LockProvider`` and is inert when both windows are
``<= 0`` (retention disabled — keep every row forever).

The windows come from the settings, or, for a host that lets an administrator change them while the system runs,
from the callable installed with :func:`configure_retention_source`.
"""

import logging
from collections.abc import Callable
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING

import jasil.orm as jasil_orm
import jasil.runtime as platform_runtime
from jasil._core.db_outage import is_database_unavailable, log_failure
from jasil.settings import get_settings

# Only for the annotation: apscheduler is the optional ``jobs`` extra, and a
# deployment that prunes without durable jobs must still be able to import this.
if TYPE_CHECKING:
    from apscheduler.schedulers.asyncio import AsyncIOScheduler

logger = logging.getLogger(__name__)

# Single-runner lock name: the deletes are idempotent, but the lock keeps the
# work from being duplicated across replicas.
_PRUNE_LOCK_NAME = "jasil_retention_prune"

# How often the scheduled prune runs, and the id it is registered under.
_PRUNE_INTERVAL_HOURS = 24
_PRUNE_JOB_ID = "jasil_retention_prune"


@dataclass(frozen=True)
class RecordRetention:
    """The retention windows a runtime source returns, in days.

    Attributes:
        event_log_days: Replaces ``event_log.retention_days``; the same rules apply, so ``<= 0`` disables it.
        jobs_days: Replaces ``jobs.retention_days``; the same rules apply, so ``<= 0`` disables it.
    """

    event_log_days: int
    jobs_days: int


_source: Callable[[], RecordRetention] | None = None


def configure_retention_source(source: Callable[[], RecordRetention] | None) -> None:
    """Install the callable that supplies both retention windows at run time.

    It is called once per :func:`prune_expired_records` run, under the prune lock and outside any transaction, so a
    replica that does not hold the lock never calls it. It may raise: that run then deletes nothing, and never falls
    back to the settings, whose windows may be shorter than the ones the source would have returned. Making it cheap
    is the host's job.

    Args:
        source: Returns the current windows; ``None`` reads ``event_log.retention_days`` and ``jobs.retention_days``
            from the settings again.
    """
    global _source
    _source = source


def _retention_from(source: Callable[[], RecordRetention] | None) -> RecordRetention:
    """Return the windows ``source`` supplies, or the settings' when there is none.

    Raises:
        ValueError: When the source returns a window the settings would refuse.
        Exception: Whatever the source raises.
    """
    settings = get_settings()
    if source is None:
        return RecordRetention(event_log_days=settings.event_log.retention_days, jobs_days=settings.jobs.retention_days)
    retention = source()
    # Rebuilding the settings runs their validation, so a source cannot ask for what a setting could not.
    replace(settings.event_log, retention_days=retention.event_log_days)
    replace(settings.jobs, retention_days=retention.jobs_days)
    return retention


def _is_disabled(retention: RecordRetention) -> bool:
    return retention.event_log_days <= 0 and retention.jobs_days <= 0


def prune_expired_records() -> None:
    """Prune substrate bookkeeping rows older than their retention windows.

    Call it yourself, or register it with
    :func:`schedule_retention_maintenance`. Each window is applied
    independently: ``JasilSettings.event_log.retention_days`` gates the event_log
    trail and ``JasilSettings.jobs.retention_days`` gates the durable-job tables,
    unless :func:`configure_retention_source` installed a source for both.
    No-ops when both are disabled (``<= 0``) or when another replica already
    holds the prune lock.

    Returns:
        None.

    Raises:
        ValueError: When the runtime source returns a window the settings would refuse; nothing is deleted.
        Exception: Whatever the runtime source raises, with nothing deleted, or the first failure of a delete.
    """
    source = _source  # read once, so one installed while this run starts is not called before the lock
    if source is None and _is_disabled(_retention_from(source)):
        return

    platform = platform_runtime.get_active_platform()
    with platform.lock.try_acquire(_PRUNE_LOCK_NAME) as acquired:
        if not acquired:
            logger.debug("Retention prune: another replica holds the lock; skipping")
            return
        retention = _retention_from(source)
        if _is_disabled(retention):
            return
        _run_prune(platform.clock.now(), retention.event_log_days, retention.jobs_days)


def _run_prune(now: datetime, event_log_days: int, jobs_days: int) -> None:
    """Delete prunable rows older than each table's window.

    Each table is pruned on its own short-lived session so one table's failure
    cannot roll back another's progress, and the two groups are independent: a
    failure in one is logged, the other still runs, and what was deleted is
    reported before the first failure is raised. A window of ``<= 0`` skips that
    group.

    Args:
        now: The current instant; each cutoff is ``now`` minus that table's window.
        event_log_days: Retention window for the event_log trail (days).
        jobs_days: Retention window for the durable-job tables (days).

    Returns:
        None.
    """
    # Imported here rather than at module scope: these bind to the host's
    # declarative base, so a top-level import would make ``import jasil.retention``
    # fail until ``jasil.orm.map_models`` had run.
    import jasil.event_log.crud as event_log_crud
    import jasil.jobs._attempts as job_attempts
    import jasil.jobs._worker_registry as worker_registry
    import jasil.jobs.crud as jobs_crud
    import jasil.jobs.outbox as jobs_outbox

    events = outbox = jobs = workers = attempts = 0
    failures: list[Exception] = []

    if event_log_days > 0:
        cutoff = now - timedelta(days=event_log_days)
        try:
            with jasil_orm.get_sessionmaker()() as db:
                events = event_log_crud.delete_events_before(cutoff, db=db)
        except Exception as error:
            logger.log(_failure_level(error), "Retention prune of the event_log failed: %s", type(error).__name__)
            failures.append(error)

    if jobs_days > 0:
        cutoff = now - timedelta(days=jobs_days)
        try:
            with jasil_orm.get_sessionmaker()() as db:
                outbox = jobs_outbox.delete_relayed_before(cutoff, db=db)
            # Jobs first: a failure here leaves jobs with their full history, never
            # a surviving job with its history gone.
            with jasil_orm.get_sessionmaker()() as db:
                jobs = jobs_crud.delete_completed_jobs_before(cutoff, db=db)
            with jasil_orm.get_sessionmaker()() as db:
                attempts = job_attempts.delete_attempts_before(cutoff, db=db)
            with jasil_orm.get_sessionmaker()() as db:
                workers = worker_registry.prune_worker_records_before(cutoff, db=db)
        except Exception as error:
            logger.log(
                _failure_level(error), "Retention prune of the durable-job tables failed: %s", type(error).__name__
            )
            failures.append(error)

    if events or outbox or jobs or workers or attempts:
        logger.info(
            "Retention prune: deleted %d event_log, %d relayed outbox, %d completed job, "
            "%d job attempt, and %d worker row(s)",
            events,
            outbox,
            jobs,
            attempts,
            workers,
        )
    else:
        logger.debug("Retention prune: nothing to delete")
    if failures:
        raise failures[0]


def _failure_level(error: Exception) -> int:
    """WARNING for an unreachable database, which the next pass retries; ERROR for a defect."""
    return logging.WARNING if is_database_unavailable(error) else logging.ERROR


def _prune_scheduled() -> None:
    """Run :func:`prune_expired_records` for the scheduler, which logs whatever a job raises as an error."""
    try:
        prune_expired_records()
    except Exception as error:
        log_failure(logger, "Scheduled retention prune failed", error)


def schedule_retention_maintenance(scheduler: "AsyncIOScheduler", *, run_at_startup: bool = True) -> None:
    """
    Register the recurring retention prune on the host's scheduler.

    The counterpart of :func:`jasil.jobs.service.schedule_job_maintenance`, kept
    separate because retention also prunes the event_log — so it applies to a
    deployment that never enabled durable jobs.

    Register it on every replica. The prune takes the platform's coordination
    lock, so only one of them does the work per pass. A scheduled pass never
    raises into the scheduler: its failure is logged, as a warning when the
    database is unavailable, and the next pass retries.

    Args:
        scheduler: The application scheduler to register the job on.
        run_at_startup: Run one pass as soon as the scheduler starts. On by
            default because a daily interval otherwise means a process that is
            redeployed daily never prunes at all.

    Returns:
        None.
    """
    # The system clock, not the platform's: APScheduler compares next_run_time with its own wall clock.
    starts_now = {"next_run_time": datetime.now(UTC)} if run_at_startup else {}
    scheduler.add_job(
        _prune_scheduled,
        "interval",
        hours=_PRUNE_INTERVAL_HOURS,
        id=_PRUNE_JOB_ID,
        replace_existing=True,
        misfire_grace_time=None,  # run however late: a skipped pass would wait a whole interval for the next
        **starts_now,
    )
    logger.info("Scheduled JASIL retention pruning")
