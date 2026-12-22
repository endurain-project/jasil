"""The job runner — claims durable jobs and executes their subscribers.

Records outcomes to ``processing_jobs`` only (the per-subscriber execution
state), never to ``event_log`` (which stays a one-row-per-event publication
log). A successful run marks the job ``completed``; a failure reschedules it
with backoff, or dead-letters it once the attempt ceiling is reached. A handler
that raises :class:`~jasil.jobs.DeferJob` is rescheduled for the time it names
without failing or using up an attempt; one that raises
:class:`~jasil.jobs.ContinueJob` is requeued with its failure budget restarted.
A handler that fails because storage or the database is unreachable is deferred
too, with its own backoff, until the outage has lasted
``jobs.outage_defer_max_seconds`` for that job.

A handler runs as the system, in the worker, for the event that queued it: its
audit context names the event and takes the scope the event carried, and its
correlation id is the request id that event carried, so the audit rows and
events it writes trace back to the request.
"""

import logging
import threading
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from datetime import datetime, timedelta

from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Session

import jasil.jobs.backoff as jobs_backoff
import jasil.jobs.crud as jobs_crud
from jasil._core.db_outage import is_database_unavailable, log_failure
from jasil._core.exception_chain import exception_chain
from jasil._core.job_context import job_lease
from jasil._core.timestamps import as_utc
from jasil.audit.context import event_handler_scope
from jasil.events import Event
from jasil.jobs.defer import ContinueJob, DeferJob
from jasil.jobs.heartbeat import LeaseKeeper
from jasil.jobs.models import ProcessingJob
from jasil.jobs.registry import JobHandlerRegistry, normalize_queue_selector, validate_queue_name
from jasil.providers import ClockProvider, StorageBackendUnavailableError, is_storage_unavailable

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class ClaimedJob:
    """A detached snapshot of a claimed job, safe to use after its session closes.

    Attributes:
        id: The job id.
        event_id: The originating envelope event_id.
        event_type: The domain-event channel.
        subscriber_id: The durable subscriber to run.
        source: Where the originating event came from.
        payload: The domain payload.
        metadata: Correlation context, if any.
        attempts: The claim number of this run; it fences the claim, and counts
            deferred and continued claims too.
        deferrals: Earlier claims of this job deferred by the handler or by an outage.
        continuations: Earlier claims of this job the handler ended with ``ContinueJob``.
        budget_offset: ``attempts - deferrals`` as of the last continuation.
            ``attempts - deferrals - budget_offset`` is the attempt this run is
            against ``max_attempts``.
        timestamp: The envelope's ISO-8601 publish timestamp (the enqueue time for a job from before ``rev0006``).
        schema_version: The payload-shape version carried from the envelope, so
            the handler can upgrade or refuse a payload written by another build.
        queue: Named queue from which the job was claimed.
        max_attempts: The attempt ceiling stamped on the job row.
        outage_since: The job's first deferral in its current run of outages, or None.
    """

    id: str
    event_id: str
    event_type: str
    subscriber_id: str
    source: str
    payload: dict
    metadata: dict | None
    attempts: int
    deferrals: int
    continuations: int
    budget_offset: int
    timestamp: str
    schema_version: int
    queue: str
    max_attempts: int
    outage_since: datetime | None


def _outage(error: BaseException) -> str | None:
    """Name the dependency whose outage ``error`` reports, or None when it reports none.

    The first storage or database error in ``error``'s chain decides, so a refusal or a defect raised while
    handling an earlier outage fails like any other error.
    """
    for link in exception_chain(error):
        if isinstance(link, StorageBackendUnavailableError):
            return "storage" if is_storage_unavailable(link) else None
        if isinstance(link, SQLAlchemyError):
            return "database" if is_database_unavailable(link) else None
    return None


class JobRunner:
    """Claims a batch of due jobs and runs each one's registered subscriber."""

    def __init__(
        self,
        *,
        registry: JobHandlerRegistry,
        clock: ClockProvider,
        session_factory: Callable[[], Session],
        worker_id: str,
        lease_seconds: int,
        max_runtime_seconds: float,
        heartbeat_interval_seconds: float,
        batch_size: int,
        backoff_base_seconds: float,
        backoff_max_seconds: float,
        defer_max_seconds: float = 86400,
        max_deferrals: int = 100,
        max_continuations: int = 10_000,
        queues: Iterable[str] | None = None,
        record_attempts: bool = True,
        outage_defer_max_seconds: float = 86400,
    ) -> None:
        self._record_attempts = record_attempts
        self._registry = registry
        self._clock = clock
        self._session_factory = session_factory
        self._worker_id = worker_id
        self._lease_seconds = lease_seconds
        self._batch_size = batch_size
        self._backoff_base_seconds = backoff_base_seconds
        self._backoff_max_seconds = backoff_max_seconds
        self._defer_max_seconds = defer_max_seconds
        self._max_deferrals = max_deferrals
        self._max_continuations = max_continuations
        self._outage_defer_max_seconds = outage_defer_max_seconds
        # The dependencies this worker has warned are down, so one outage logs one warning, not one per job.
        self._outages: set[str] = set()
        self._queues = normalize_queue_selector(queues)
        self._legacy_queues_backfilled = False
        self._queue_cursor: str | None = None
        self._heartbeat_interval_seconds = heartbeat_interval_seconds
        self._leases = LeaseKeeper(
            session_factory=session_factory,
            clock=clock,
            worker_id=worker_id,
            lease_seconds=lease_seconds,
            max_runtime_seconds=max_runtime_seconds,
            interval_seconds=heartbeat_interval_seconds,
            record_attempts=record_attempts,
        )

    @property
    def leases(self) -> LeaseKeeper:
        """The record of what this worker holds, renewed by the worker heartbeat."""
        return self._leases

    @property
    def heartbeat_interval_seconds(self) -> float:
        """How often the worker heartbeat renews leases and refreshes telemetry."""
        return self._heartbeat_interval_seconds

    @property
    def worker_id(self) -> str:
        """Restart-unique worker and lease-holder identity."""
        return self._worker_id

    @property
    def clock(self) -> ClockProvider:
        """Clock shared by claims and worker telemetry."""
        return self._clock

    @property
    def queues(self) -> tuple[str, ...] | None:
        """Normalized queue allowlist, or None when all queues are selected."""
        return self._queues

    def run_once(self, stop: threading.Event | None = None, on_tick: Callable[[], None] | None = None) -> int:
        """
        Claim and process one batch of due jobs.

        Args:
            stop: When set between jobs, the jobs not yet started are released
                back to the queue instead of being run, so a graceful shutdown
                does not hold them for the rest of the batch.
            on_tick: Called before each job. An exception it raises ends the
                batch, so the worker loop passes one that logs its own failures.

        Returns:
            The number of jobs processed in this batch (0 when none were due).
        """
        now = self._clock.now()
        self._backfill_legacy_queues()
        default_subscribers, excluded_subscribers = self._legacy_routing()
        with self._session_factory() as db:
            claimed = jobs_crud.claim_jobs(
                worker_id=self._worker_id,
                limit=self._batch_size,
                lease_seconds=self._lease_seconds,
                now=now,
                db=db,
                queues=self._queues,
                queue_cursor=self._queue_cursor,
                default_queue_subscribers=default_subscribers,
                excluded_default_queue_subscribers=excluded_subscribers,
                # Read on every claim, so a subscriber registered later is picked up. A job whose subscriber this
                # process lacks stays pending for a worker that has it, rather than failing here.
                subscribers=self._registry.subscriber_ids(),
                record_attempts=self._record_attempts,
            )
            snapshots = [self._snapshot(job) for job in claimed]
        if not snapshots:
            return 0
        self._queue_cursor = self._cursor_for(snapshots[-1].queue)
        logger.debug("Claimed %d durable job(s) as %s", len(snapshots), self._worker_id)
        self._leases.hold({snapshot.id: snapshot.attempts for snapshot in snapshots})
        try:
            for index, snapshot in enumerate(snapshots):
                # Before the stop check, so a stop set while it runs still keeps this job from starting.
                if on_tick is not None:
                    on_tick()
                # A DB error finishing one job must not abort the rest of the batch;
                # its lease simply expires and the reaper requeues it.
                if stop is not None and stop.is_set():
                    self._leases.release_waiting()
                    break
                try:
                    # The first job's lease was taken a moment ago; every later one
                    # has been waiting, so it is renewed (and confirmed held) first.
                    if index and not self._still_held(snapshot):
                        continue
                    if self._run_job(snapshot):
                        # This worker lost its claim or overran its cap: it is in
                        # trouble, so the rest of the batch goes back to the queue
                        # for a worker that is not.
                        self._leases.release_waiting()
                        break
                except Exception as error:
                    # An unreachable database is an outage the worker loop retries, not a defect.
                    log_failure(
                        logger,
                        "Durable job could not be finalized",
                        error,
                        extra={"job_id": snapshot.id, "subscriber": snapshot.subscriber_id},
                    )
        except BaseException:
            # The worker is stopping: the jobs still waiting go back to the queue for another worker.
            self._leases.release_waiting()
            raise
        finally:
            self._leases.clear()
        return len(snapshots)

    @staticmethod
    def _cursor_for(queue: str) -> str | None:
        """The rotation cursor for a claimed row's queue, or None when unusable.

        The name comes from the database, which may hold a row written by a host
        or an older tool. A name that is not a valid queue must restart the
        rotation rather than fail every later claim.
        """
        try:
            return validate_queue_name(queue)
        except ValueError:
            logger.warning("Durable job has a non-conforming queue name; restarting queue rotation")
            return None

    def _legacy_routing(self) -> tuple[tuple[str, ...] | None, tuple[str, ...] | None]:
        """Subscribers whose ``default``-queue rows this worker adopts or leaves.

        Read from the registry on every claim, so a subscriber registered after
        the runner was built is routed like the rest.
        """
        if self._queues is None:
            return None, None
        selected = self._registry.subscriber_ids_for_queues(self._queues)
        return selected, tuple(sorted(self._registry.subscriber_ids().difference(selected)))

    def _backfill_legacy_queues(self) -> None:
        """Retag pending ``default`` rows to their subscribers' queues, once.

        Best-effort: a failure is retried on the next batch and never stops a claim.
        """
        if self._legacy_queues_backfilled:
            return
        try:
            with self._session_factory() as db:
                moved = jobs_crud.backfill_legacy_queues(self._registry.queue_assignments(), db=db)
        except Exception as error:
            log_failure(logger, "Durable job queue backfill failed; will retry", error, level=logging.WARNING)
            return
        self._legacy_queues_backfilled = True
        if moved:
            logger.info("Moved %d pending durable job(s) to their subscribers' queues", moved)

    def _still_held(self, job: ClaimedJob) -> bool:
        """Renew the held leases; False when ``job`` is no longer this worker's.

        The batch was claimed under one lease, but jobs run in turn. A job the
        reaper already requeued belongs to another worker now and must not be run
        here as well. The same renewal routine runs on the worker heartbeat, so a
        waiting job normally has a fresh lease already; this is the confirmation
        that it is still held.
        """
        try:
            renewed = self._leases.renew()
        except Exception as error:
            # Not run: the lease is unknown, and the reaper requeues it.
            log_failure(logger, "Durable job lease could not be renewed; skipping", error, extra=self._context(job))
            self._leases.drop(job.id)
            return False
        if job.id in renewed:
            return True
        logger.warning(
            "Durable job lease was lost before its turn; skipping",
            extra=self._context(job),
        )
        return False

    def _run_job(self, job: ClaimedJob) -> bool:
        """Run one job and record its outcome.

        Returns:
            True when the job's lease was lost while it ran, abandoned past
            ``max_runtime_seconds`` or fenced after failed renewals.
        """
        lost = self._leases.begin(job.id)
        try:
            self._mark_started(job)
            lost_claim = self._execute(job, lost)
        finally:
            # After the outcome is written, so the heartbeat keeps renewing the
            # lease through the completion write.
            self._leases.finish(job.id)
        # A job this dead-lettered owes its ``on_dead_letter`` callback to the scheduled sweep, never to this
        # worker: run here, a slow callback would hold the worker and the leases of the jobs behind it.
        return lost_claim or lost.is_set()

    def _mark_started(self, job: ClaimedJob) -> None:
        """Stamp when the handler began. Best-effort: history must not stop the job."""
        if not self._record_attempts:
            return
        try:
            with self._session_factory() as db:
                jobs_crud.mark_attempt_started(
                    job.id, worker_id=self._worker_id, attempt=job.attempts, now=self._clock.now(), db=db
                )
        except Exception as error:
            log_failure(
                logger,
                "Durable job start could not be recorded",
                error,
                level=logging.WARNING,
                extra=self._context(job),
            )

    def _execute(self, job: ClaimedJob, lost: threading.Event) -> bool:
        """Run the handler and write its outcome.

        Returns:
            True when the outcome write found the claim no longer owned. This, not
            a renewal seeing the row finished, is what says the claim was lost once
            the handler has returned.
        """
        handler = self._registry.get(job.subscriber_id)
        event = self._event_from(job)
        began = self._clock.monotonic()
        try:
            if handler is None:
                raise LookupError(f"no durable handler registered for subscriber_id {job.subscriber_id!r}")
            with job_lease(lost), event_handler_scope(event):
                handler(event)
        except DeferJob as deferral:
            self._leases.finalize(job.id)
            return self._defer(job, deferral, duration_ms=self._elapsed_ms(began))
        except ContinueJob as continuation:
            self._leases.finalize(job.id)
            return self._continue(job, continuation, duration_ms=self._elapsed_ms(began))
        except Exception as error:
            self._leases.finalize(job.id)
            duration_ms = self._elapsed_ms(began)
            if (dependency := _outage(error)) is not None:
                return self._defer_outage(job, error, dependency, duration_ms=duration_ms)
            return self._fail(job, error, duration_ms=duration_ms)
        except BaseException as error:
            # SystemExit, KeyboardInterrupt, a cancellation: the worker stops, but the attempt is recorded first,
            # rather than left claimed and unexplained until its lease expires.
            self._leases.finalize(job.id)
            try:
                self._fail(job, error, duration_ms=self._elapsed_ms(began))
            except Exception as record_error:
                logger.error(
                    "Durable job failure could not be recorded", exc_info=record_error, extra=self._context(job)
                )
            raise
        self._leases.finalize(job.id)
        duration_ms = self._elapsed_ms(began)
        now = self._clock.now()
        with self._session_factory() as db:
            completed = jobs_crud.mark_job_completed(
                job.id,
                worker_id=self._worker_id,
                attempt=job.attempts,
                now=now,
                db=db,
                duration_ms=duration_ms,
                record_attempt=self._record_attempts,
            )
        if not completed:
            logger.warning(
                "Durable job completion skipped because claim ownership was lost",
                extra={**self._context(job), "duration_ms": duration_ms},
            )
        elif job.outage_since is not None and self._outages:
            # A job the outage had deferred ran to completion, so what it needed is reachable again.
            logger.info(
                "Durable job handlers reached %s again", " and ".join(sorted(self._outages)), extra=self._context(job)
            )
            self._outages.clear()
        return not completed

    def _elapsed_ms(self, began: float) -> int:
        return max(0, round((self._clock.monotonic() - began) * 1000))

    def _context(self, job: ClaimedJob) -> dict[str, object]:
        """The structured fields every job-outcome log record carries."""
        return {
            "job_id": job.id,
            "subscriber": job.subscriber_id,
            "queue": job.queue,
            "attempts": job.attempts,
            "worker_id": self._worker_id,
        }

    def _defer(self, job: ClaimedJob, deferral: DeferJob, *, duration_ms: int | None = None) -> bool:
        """Reschedule a job its handler deferred; True when the claim was no longer owned.

        Past ``max_deferrals`` the request becomes an ordinary failure.
        """
        now = self._clock.now()
        try:
            requested = (as_utc(deferral.retry_at) - now).total_seconds()
        except (AttributeError, TypeError, ValueError, OverflowError) as error:
            # The handler asked for something that is not an instant: a failure of this attempt like any other,
            # recorded with its cause, not an exception that leaves the job claimed until its lease runs out.
            problem = ValueError(f"DeferJob.retry_at is not a usable instant ({type(error).__name__})")
            return self._fail(job, problem, duration_ms=duration_ms)
        delay = jobs_backoff.defer_seconds(requested, max_seconds=self._defer_max_seconds)
        return self._reschedule(
            job,
            now=now,
            retry_at=now + timedelta(seconds=delay),
            reason=deferral.reason or str(deferral),
            duration_ms=duration_ms,
            extra={"requested_retry_at": as_utc(deferral.retry_at).isoformat()},
        )

    def _defer_outage(
        self, job: ClaimedJob, error: Exception, dependency: str, *, duration_ms: int | None = None
    ) -> bool:
        """Reschedule a job whose handler could not reach ``dependency``; True when the claim was no longer owned.

        Within ``outage_defer_max_seconds`` of the job's first outage deferral the claim is not a failure and is not
        bounded by ``max_deferrals``; it waits as long as the outage has lasted, from 30 seconds to 15 minutes. Past
        the window it is an ordinary failure that keeps the window's start, so every later outage error fails too
        and the job dead-letters once its attempts run out.
        """
        now = self._clock.now()
        since = now if job.outage_since is None else as_utc(job.outage_since)
        elapsed = (now - since).total_seconds()
        if elapsed >= self._outage_defer_max_seconds:
            return self._fail(job, error, duration_ms=duration_ms, keep_outage_since=True)
        if dependency not in self._outages:
            self._outages.add(dependency)
            logger.warning(
                "Durable job handlers cannot reach %s; deferring their jobs until it is back",
                dependency,
                extra={"error": type(error).__name__, "worker_id": self._worker_id},
            )
        delay = jobs_backoff.defer_seconds(jobs_backoff.outage_seconds(elapsed), max_seconds=self._defer_max_seconds)
        return self._reschedule(
            job,
            now=now,
            retry_at=now + timedelta(seconds=delay),
            reason=f"{dependency} unavailable: {type(error).__name__}: {error}",
            duration_ms=duration_ms,
            outage_since=since,
            extra={"outage": dependency, "outage_since": since.isoformat()},
        )

    def _reschedule(
        self,
        job: ClaimedJob,
        *,
        now: datetime,
        retry_at: datetime,
        reason: str,
        duration_ms: int | None,
        extra: dict[str, object],
        outage_since: datetime | None = None,
    ) -> bool:
        """Write a deferral and log it; True when the claim was no longer owned.

        A handler's deferral past ``max_deferrals`` becomes an ordinary failure.
        """
        with self._session_factory() as db:
            status = jobs_crud.mark_job_deferred(
                job.id,
                reason,
                worker_id=self._worker_id,
                attempt=job.attempts,
                retry_at=retry_at,
                max_deferrals=self._max_deferrals,
                now=now,
                db=db,
                duration_ms=duration_ms,
                record_attempt=self._record_attempts,
                outage_since=outage_since,
            )
        if status == jobs_crud.STATUS_DEFERRALS_EXHAUSTED:
            return self._fail(
                job,
                RuntimeError(f"deferred more than {self._max_deferrals} times: {reason}"),
                duration_ms=duration_ms,
            )
        if not status:
            logger.warning(
                "Durable job deferral skipped because claim ownership was lost",
                extra={**self._context(job), "duration_ms": duration_ms, "retry_at": retry_at.isoformat()},
            )
            return True
        logger.info(
            "Durable job deferred",
            extra={
                **self._context(job),
                "event_type": job.event_type,
                "job_status": jobs_crud.STATUS_PENDING,
                "retry_at": retry_at.isoformat(),
                "reason": reason,
                "deferrals": job.deferrals + 1,
                "duration_ms": duration_ms,
                **extra,
            },
        )
        return False

    def _continue(self, job: ClaimedJob, continuation: ContinueJob, *, duration_ms: int | None = None) -> bool:
        """Requeue a job that made progress; True when the claim was no longer owned.

        Past ``max_continuations`` the request becomes an ordinary failure.
        """
        now = self._clock.now()
        delay = jobs_backoff.defer_seconds(
            continuation.delay_seconds, max_seconds=self._defer_max_seconds, jitter=False
        )
        available_at = now + timedelta(seconds=delay)
        reason = continuation.reason or str(continuation)
        with self._session_factory() as db:
            status = jobs_crud.mark_job_continued(
                job.id,
                reason,
                worker_id=self._worker_id,
                attempt=job.attempts,
                available_at=available_at,
                max_continuations=self._max_continuations,
                now=now,
                db=db,
                duration_ms=duration_ms,
                record_attempt=self._record_attempts,
            )
        if status == jobs_crud.STATUS_CONTINUATIONS_EXHAUSTED:
            return self._fail(
                job,
                RuntimeError(f"continued more than {self._max_continuations} times: {reason}"),
                duration_ms=duration_ms,
            )
        if not status:
            logger.warning(
                "Durable job continuation skipped because claim ownership was lost",
                extra={**self._context(job), "duration_ms": duration_ms, "available_at": available_at.isoformat()},
            )
            return True
        logger.info(
            "Durable job continued",
            extra={
                **self._context(job),
                "event_type": job.event_type,
                "job_status": jobs_crud.STATUS_PENDING,
                "available_at": available_at.isoformat(),
                "reason": reason,
                "continuations": job.continuations + 1,
                "duration_ms": duration_ms,
            },
        )
        return False

    def _fail(
        self,
        job: ClaimedJob,
        error: BaseException,
        *,
        duration_ms: int | None = None,
        keep_outage_since: bool = False,
    ) -> bool:
        """Record a failure; True when the claim was no longer owned."""
        now = self._clock.now()
        with self._session_factory() as db:
            status = jobs_crud.mark_job_failed(
                job.id,
                f"{type(error).__name__}: {error}",
                worker_id=self._worker_id,
                attempt=job.attempts,
                base_seconds=self._backoff_base_seconds,
                max_seconds=self._backoff_max_seconds,
                now=now,
                db=db,
                duration_ms=duration_ms,
                record_attempt=self._record_attempts,
                keep_outage_since=keep_outage_since,
            )
        if not status:
            logger.warning(
                "Durable job failure skipped because claim ownership was lost",
                exc_info=error,
                extra={**self._context(job), "duration_ms": duration_ms},
            )
            return True
        level = logging.ERROR if status == jobs_crud.STATUS_DEAD_LETTER else logging.WARNING
        logger.log(
            level,
            "Durable job failed",
            exc_info=error,
            extra={
                **self._context(job),
                "event_type": job.event_type,
                "job_status": status,
                "duration_ms": duration_ms,
            },
        )
        return False

    def _event_from(self, job: ClaimedJob) -> Event:
        return Event(
            event_id=job.event_id,
            event_type=job.event_type,
            source=job.source,
            timestamp=job.timestamp,
            payload=job.payload,
            metadata=job.metadata or {},
            retry_count=job.attempts - job.deferrals - job.budget_offset,
            schema_version=job.schema_version,
            max_attempts=job.max_attempts,
            deferral_count=job.deferrals,
            continuation_count=job.continuations,
        )

    def _snapshot(self, job: ProcessingJob) -> ClaimedJob:
        return ClaimedJob(
            id=job.id,
            event_id=job.event_id,
            event_type=job.event_type,
            subscriber_id=job.subscriber_id,
            source=job.source,
            payload=dict(job.payload),
            metadata=dict(job.job_metadata) if job.job_metadata else None,
            attempts=job.attempts,
            deferrals=job.deferrals,
            continuations=job.continuations,
            budget_offset=job.budget_offset,
            timestamp=jobs_crud.envelope_timestamp(job),
            schema_version=job.schema_version,
            queue=job.queue,
            max_attempts=job.max_attempts,
            outage_since=job.outage_since,
        )
