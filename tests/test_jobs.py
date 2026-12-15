"""The durable-job state machine: enqueue, claim, lease, backoff, dead-letter.

This is the highest-risk logic in the library — a bug here silently drops or
duplicates derived work — so the tests drive the CRUD layer directly against a
real (SQLite) database rather than mocking it. Time is injected everywhere, so
nothing sleeps and lease expiry is exercised deterministically.
"""

import threading
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

import pytest

import jasil.jobs.crud as jobs_crud
import jasil.jobs.outbox as jobs_outbox
import jasil.jobs.relay as jobs_relay
from jasil._core.dialects import insert_ignoring_conflict
from jasil._core.timestamps import as_utc
from jasil.events import MAX_EVENT_TYPE_LENGTH, MAX_SOURCE_LENGTH, new_event
from jasil.jobs.backoff import backoff_seconds
from jasil.jobs.models import EventOutbox, ProcessingJob
from jasil.jobs.registry import MAX_SUBSCRIBER_ID_LENGTH, JobHandlerRegistry

T0 = datetime(2026, 1, 1, 12, 0, 0, tzinfo=UTC)
SUBSCRIBER = "thumbnails.generate"


class FixedClock:
    """A ``ClockProvider`` whose time only moves when a test moves it."""

    def __init__(self, now: datetime = T0) -> None:
        self._now = now

    def now(self) -> datetime:
        return self._now

    def advance(self, seconds: float) -> None:
        self._now += timedelta(seconds=seconds)


@pytest.fixture
def clock():
    return FixedClock()


@pytest.fixture
def event():
    return new_event("activity.created", {"activity_id": 7}, source="test")


def _enqueue(event, db, *, subscriber=SUBSCRIBER, queue="default", max_attempts=3, now=T0, available_at=None):
    return db.get(
        ProcessingJob,
        jobs_crud.insert_job(
            event, subscriber, queue=queue, max_attempts=max_attempts, now=now, db=db, available_at=available_at
        ),
    )


class TestEnqueue:
    def test_a_job_starts_pending_with_no_attempts(self, db, event):
        job = _enqueue(event, db)

        assert job.status == jobs_crud.STATUS_PENDING
        assert job.attempts == 0
        assert job.queue == "default"

    def test_a_named_queue_is_persisted(self, db, event):
        job = _enqueue(event, db, queue="campaign")

        assert job.queue == "campaign"

    @pytest.mark.parametrize("queue", ["", "has spaces", "has/slash", "q" * 101])
    def test_an_invalid_queue_fails_before_persistence(self, db, event, queue):
        with pytest.raises(ValueError, match="queue"):
            _enqueue(event, db, queue=queue)

        assert db.query(ProcessingJob).count() == 0

    def test_the_envelope_is_carried_onto_the_job(self, db, event):
        job = _enqueue(event, db)

        assert job.event_id == event.event_id
        assert job.event_type == "activity.created"
        assert job.payload == {"activity_id": 7}
        assert job.schema_version == event.schema_version

    def test_enqueueing_the_same_pair_twice_is_a_no_op(self, db, event):
        """``(event_id, subscriber_id)`` uniqueness is what makes the consumer
        idempotent: a re-delivered event must not run the subscriber twice."""
        _enqueue(event, db)

        duplicate = _enqueue(event, db)

        assert duplicate is None
        assert db.query(ProcessingJob).count() == 1

    def test_the_same_event_fans_out_to_distinct_subscribers(self, db, event):
        _enqueue(event, db, subscriber="a")
        _enqueue(event, db, subscriber="b")

        assert db.query(ProcessingJob).count() == 2

    def test_a_future_available_at_is_honoured(self, db, event):
        job = _enqueue(event, db, available_at=T0 + timedelta(hours=1))

        assert as_utc(job.available_at) > T0

    def test_identifiers_at_the_column_limit_round_trip(self, db):
        """Proves the limits the mint-time checks enforce really are the widths.

        SQLite ignores a VARCHAR length, so this only bites on the Postgres and
        MySQL matrix jobs — which is exactly where it needs to.
        """
        event = new_event("e" * MAX_EVENT_TYPE_LENGTH, {"k": "v"}, source="s" * MAX_SOURCE_LENGTH)

        job = _enqueue(event, db, subscriber="b" * MAX_SUBSCRIBER_ID_LENGTH)

        assert job is not None
        assert len(job.event_type) == MAX_EVENT_TYPE_LENGTH
        assert len(job.subscriber_id) == MAX_SUBSCRIBER_ID_LENGTH


class TestSubscriberRegistration:
    def test_existing_registration_uses_the_default_queue(self):
        registry = JobHandlerRegistry()

        registry.register("a.b", "sub", lambda _e: None)

        assert registry.queue_for("sub") == "default"

    def test_a_subscriber_can_select_a_named_queue(self):
        registry = JobHandlerRegistry()

        registry.register("a.b", "sub", lambda _e: None, queue="maintenance")

        assert registry.queue_for("sub") == "maintenance"

    @pytest.mark.parametrize("queue", ["", "has spaces", "has/slash", "q" * 101])
    def test_an_invalid_queue_is_refused_at_registration(self, queue):
        registry = JobHandlerRegistry()

        with pytest.raises(ValueError, match="queue"):
            registry.register("a.b", "sub", lambda _e: None, queue=queue)

        assert registry.get("sub") is None

    def test_an_over_long_subscriber_id_is_refused(self):
        """Caught at startup rather than when the relay first fans the event out."""
        with pytest.raises(ValueError, match="subscriber_id is 201 characters"):
            JobHandlerRegistry().register("a.b", "s" * 201, lambda _e: None)

    def test_an_over_long_event_type_is_refused(self):
        with pytest.raises(ValueError, match="event_type is 101 characters"):
            JobHandlerRegistry().register("e" * 101, "sub", lambda _e: None)

    def test_identifiers_at_the_limit_are_accepted(self):
        registry = JobHandlerRegistry()
        subscriber_id = "s" * MAX_SUBSCRIBER_ID_LENGTH

        registry.register("a.b", subscriber_id, lambda _e: None)

        assert registry.subscribers_for("a.b") == (subscriber_id,)

    def test_re_registering_under_another_event_type_moves_the_subscriber(self):
        """Left listed under the old type, the relay would fan its events out to the new handler."""
        registry = JobHandlerRegistry()
        registry.register("a.created", "sub", lambda _e: None)

        registry.register("b.created", "sub", lambda _e: None)

        assert (registry.subscribers_for("a.created"), registry.subscribers_for("b.created")) == ((), ("sub",))

    def test_registering_while_another_thread_reads_is_safe(self):
        """The runner reads the registry on every claim, and a subscriber may register after it started."""
        registry = JobHandlerRegistry()
        errors: list[Exception] = []
        done = threading.Event()

        def read() -> None:
            while not done.is_set():
                try:
                    registry.subscriber_ids_for_queues(["default"])
                except Exception as error:
                    errors.append(error)
                    return

        reader = threading.Thread(target=read)
        reader.start()
        try:
            for index in range(20_000):
                registry.register("a.b", f"sub-{index}", lambda _e: None)
                if errors:
                    break
        finally:
            done.set()
            reader.join(timeout=10)

        assert errors == []


class TestInsertIgnoringConflict:
    """The conflict clause, per dialect name (MySQL and MariaDB report different ones)."""

    @staticmethod
    def _session(dialect: str):
        return SimpleNamespace(get_bind=lambda _model: SimpleNamespace(dialect=SimpleNamespace(name=dialect)))

    @pytest.mark.parametrize("dialect", ["mysql", "mariadb"])
    def test_mysql_and_mariadb_ignore_a_duplicate_with_a_no_op_update(self, dialect):
        from sqlalchemy.dialects import mysql

        statement = insert_ignoring_conflict(
            ProcessingJob, {"id": "j"}, conflict_columns=["event_id", "subscriber_id"], db=self._session(dialect)
        )
        compiled = str(statement.compile(dialect=mysql.dialect()))

        assert "ON DUPLICATE KEY UPDATE event_id = jasil_processing_jobs.event_id" in compiled

    def test_an_unsupported_dialect_is_refused(self):
        with pytest.raises(RuntimeError, match="insert-or-ignore"):
            insert_ignoring_conflict(
                ProcessingJob, {"id": "j"}, conflict_columns=["event_id"], db=self._session("oracle")
            )


class TestClaim:
    def test_claiming_takes_a_lease_and_counts_the_attempt(self, db, event):
        """The attempt is counted at claim time so a worker crashing mid-run
        still consumes one, which is what bounds a crash loop."""
        _enqueue(event, db)

        claimed = jobs_crud.claim_jobs(worker_id="w1", limit=10, lease_seconds=60, now=T0, db=db)

        assert len(claimed) == 1
        assert claimed[0].status == jobs_crud.STATUS_CLAIMED
        assert claimed[0].attempts == 1

    def test_a_worker_claims_only_the_subscribers_it_names(self, db, event):
        """A job of a subscriber the worker has no handler for must stay pending, not burn an attempt."""
        other = _enqueue(event, db, subscriber="other")
        mine = _enqueue(event, db, subscriber="mine")

        claimed = jobs_crud.claim_jobs(worker_id="w1", limit=10, lease_seconds=60, now=T0, db=db, subscribers={"mine"})

        assert [job.id for job in claimed] == [mine.id]
        db.refresh(other)
        assert (other.status, other.attempts, other.locked_by) == (jobs_crud.STATUS_PENDING, 0, None)

    def test_a_worker_naming_no_subscribers_claims_nothing(self, db, event):
        job = _enqueue(event, db)

        claimed = jobs_crud.claim_jobs(worker_id="w1", limit=10, lease_seconds=60, now=T0, db=db, subscribers=())

        assert claimed == []
        db.refresh(job)
        assert (job.status, job.attempts) == (jobs_crud.STATUS_PENDING, 0)

    def test_every_returned_job_carries_this_workers_lease(self, db, event):
        """A row a competing worker won must never come back from our claim.

        Where the dialect has no ``SKIP LOCKED`` both workers select the same ids
        and the update is a compare-and-set, so the losing worker has to be handed
        nothing rather than rows stamped with someone else's lease.
        """
        _enqueue(event, db)

        claimed = jobs_crud.claim_jobs(worker_id="w1", limit=10, lease_seconds=60, now=T0, db=db)

        assert [job.locked_by for job in claimed] == ["w1"]
        # The lease *duration*, not the instant it was stamped at: MySQL's
        # DATETIME keeps whole seconds, so a persisted timestamp is not
        # guaranteed to equal the one that was written.
        assert as_utc(claimed[0].lease_expires_at) - as_utc(claimed[0].locked_at) == timedelta(seconds=60)

    def test_a_lease_taken_at_a_sub_second_instant_still_returns_its_rows(self, db, event):
        """Regression: the claim used to re-select on ``locked_at == now``.

        MySQL stores a DATETIME to the nearest second, so that equality matched
        nothing there — the worker marked a batch claimed, burned an attempt on
        each row, and was handed an empty list, over and over, until every job
        dead-lettered without ever having run. A real clock always carries
        microseconds; only the whole-second instants in this suite hid it.
        """
        _enqueue(event, db)

        claimed = jobs_crud.claim_jobs(
            worker_id="w1", limit=10, lease_seconds=60, now=T0 + timedelta(seconds=1, microseconds=654321), db=db
        )

        assert len(claimed) == 1
        assert claimed[0].status == jobs_crud.STATUS_CLAIMED

    def test_a_claimed_job_is_not_claimed_again(self, db, event):
        _enqueue(event, db)
        jobs_crud.claim_jobs(worker_id="w1", limit=10, lease_seconds=60, now=T0, db=db)

        second = jobs_crud.claim_jobs(worker_id="w2", limit=10, lease_seconds=60, now=T0, db=db)

        assert second == []

    def test_a_job_scheduled_in_the_future_is_not_claimed(self, db, event):
        _enqueue(event, db, available_at=T0 + timedelta(minutes=5))

        assert jobs_crud.claim_jobs(worker_id="w1", limit=10, lease_seconds=60, now=T0, db=db) == []

    def test_the_batch_size_is_respected(self, db):
        for index in range(5):
            _enqueue(new_event("activity.created", {"i": index}, source="test"), db)

        claimed = jobs_crud.claim_jobs(worker_id="w1", limit=2, lease_seconds=60, now=T0, db=db)

        assert len(claimed) == 2

    def test_the_oldest_available_job_is_claimed_first(self, db):
        old = new_event("activity.created", {"i": 1}, source="test")
        new = new_event("activity.created", {"i": 2}, source="test")
        _enqueue(new, db, available_at=T0 + timedelta(seconds=10))
        _enqueue(old, db, available_at=T0)

        claimed = jobs_crud.claim_jobs(worker_id="w1", limit=1, lease_seconds=60, now=T0 + timedelta(minutes=1), db=db)

        assert claimed[0].event_id == old.event_id

    def test_claiming_an_empty_queue_returns_nothing(self, db):
        assert jobs_crud.claim_jobs(worker_id="w1", limit=10, lease_seconds=60, now=T0, db=db) == []

    def test_a_selective_claim_never_takes_another_queue(self, db):
        _enqueue(new_event("activity.created", {"queue": "campaign"}, source="test"), db, queue="campaign")
        _enqueue(new_event("activity.created", {"queue": "intake"}, source="test"), db, queue="intake")

        claimed = jobs_crud.claim_jobs(worker_id="w1", limit=10, lease_seconds=60, now=T0, db=db, queues=("campaign",))

        assert [job.queue for job in claimed] == ["campaign"]
        assert db.query(ProcessingJob).filter_by(queue="intake", status=jobs_crud.STATUS_PENDING).count() == 1

    def test_an_empty_queue_selector_is_refused(self, db):
        with pytest.raises(ValueError, match="queues"):
            jobs_crud.claim_jobs(worker_id="w1", limit=10, lease_seconds=60, now=T0, db=db, queues=())

    def test_the_queue_cursor_rotates_before_returning_to_a_backlog(self, db):
        _enqueue(new_event("activity.created", {"i": 1}, source="test"), db, queue="campaign")
        _enqueue(new_event("activity.created", {"i": 2}, source="test"), db, queue="campaign")
        _enqueue(new_event("activity.created", {"i": 3}, source="test"), db, queue="intake")

        first = jobs_crud.claim_jobs(worker_id="w1", limit=1, lease_seconds=60, now=T0, db=db)
        second = jobs_crud.claim_jobs(
            worker_id="w1",
            limit=1,
            lease_seconds=60,
            now=T0,
            db=db,
            queue_cursor=first[-1].queue,
        )

        assert [first[0].queue, second[0].queue] == ["campaign", "intake"]

    def test_a_large_backlog_cannot_starve_another_queue(self, db):
        for index in range(50):
            _enqueue(new_event("activity.created", {"i": index}, source="test"), db, queue="campaign")
        intake = _enqueue(new_event("activity.created", {"i": 50}, source="test"), db, queue="intake")

        first = jobs_crud.claim_jobs(worker_id="w1", limit=10, lease_seconds=60, now=T0, db=db)
        second = jobs_crud.claim_jobs(
            worker_id="w1",
            limit=10,
            lease_seconds=60,
            now=T0,
            db=db,
            queue_cursor=first[-1].queue,
        )

        assert {job.queue for job in first} == {"campaign"}
        assert intake.id in {job.id for job in second}


class TestALostClaimRace:
    """Without SKIP LOCKED two workers can select the same pending rows; the compare-and-set picks one."""

    def test_the_loser_takes_nothing_and_records_no_attempt(self, db, event, monkeypatch):
        from sqlalchemy import update

        from jasil.jobs.models import JobAttempt

        job = _enqueue(event, db)
        select_due = jobs_crud._select_due_ids

        def won_by_another_worker_after_the_select(*args, **kwargs):
            ids = select_due(*args, **kwargs)
            db.execute(
                update(ProcessingJob)
                .where(ProcessingJob.id.in_(ids))
                .values(status=jobs_crud.STATUS_CLAIMED, locked_by="winner", attempts=1)
            )
            return ids

        monkeypatch.setattr(jobs_crud, "_select_due_ids", won_by_another_worker_after_the_select)

        claimed = jobs_crud.claim_jobs(worker_id="loser", limit=10, lease_seconds=60, now=T0, db=db)

        assert claimed == []
        stored = db.get(ProcessingJob, job.id)
        assert (stored.locked_by, stored.attempts) == ("winner", 1)
        assert db.query(JobAttempt).filter_by(worker_id="loser").count() == 0


class TestCompletion:
    def test_completing_marks_the_job_terminal(self, db, event):
        job = _enqueue(event, db)
        jobs_crud.claim_jobs(worker_id="w1", limit=10, lease_seconds=60, now=T0, db=db)

        assert jobs_crud.mark_job_completed(job.id, worker_id="w1", attempt=1, now=T0, db=db) is True

        stored = db.get(ProcessingJob, job.id)
        assert stored.status == jobs_crud.STATUS_COMPLETED
        assert stored.completed_at is not None

    def test_a_completed_job_is_never_claimed_again(self, db, event):
        job = _enqueue(event, db)
        jobs_crud.claim_jobs(worker_id="w1", limit=10, lease_seconds=60, now=T0, db=db)
        jobs_crud.mark_job_completed(job.id, worker_id="w1", attempt=1, now=T0, db=db)

        assert jobs_crud.claim_jobs(worker_id="w1", limit=10, lease_seconds=60, now=T0, db=db) == []


class TestFinishingGuardedByTheLeaseHolder:
    """A job requeued mid-run belongs to its new holder; the late worker must not finish it."""

    def _claim_then_lose(self, db, event):
        job = _enqueue(event, db)
        jobs_crud.claim_jobs(worker_id="w1", limit=10, lease_seconds=60, now=T0, db=db)
        jobs_crud.reclaim_expired_leases(now=T0 + timedelta(seconds=61), db=db)
        jobs_crud.claim_jobs(worker_id="w2", limit=10, lease_seconds=60, now=T0 + timedelta(seconds=61), db=db)
        return job

    def test_the_holder_can_complete(self, db, event):
        job = _enqueue(event, db)
        jobs_crud.claim_jobs(worker_id="w1", limit=10, lease_seconds=60, now=T0, db=db)

        assert jobs_crud.mark_job_completed(job.id, worker_id="w1", attempt=1, now=T0, db=db) is True
        assert db.get(ProcessingJob, job.id).status == jobs_crud.STATUS_COMPLETED

    def test_a_late_worker_cannot_complete(self, db, event):
        job = self._claim_then_lose(db, event)

        assert jobs_crud.mark_job_completed(job.id, worker_id="w1", attempt=1, now=T0, db=db) is False
        stored = db.get(ProcessingJob, job.id)
        assert stored.status == jobs_crud.STATUS_CLAIMED
        assert stored.locked_by == "w2"

    def test_a_late_worker_cannot_record_a_failure(self, db, event):
        job = self._claim_then_lose(db, event)

        status = jobs_crud.mark_job_failed(
            job.id, "boom", worker_id="w1", attempt=1, base_seconds=1, max_seconds=2, now=T0, db=db
        )

        assert status == ""
        stored = db.get(ProcessingJob, job.id)
        assert stored.status == jobs_crud.STATUS_CLAIMED
        assert stored.locked_by == "w2"
        assert stored.last_error != "boom"

    def test_a_finished_job_cannot_be_finished_again_by_its_old_holder(self, db, event):
        job = _enqueue(event, db)
        jobs_crud.claim_jobs(worker_id="w1", limit=10, lease_seconds=60, now=T0, db=db)
        jobs_crud.mark_job_completed(job.id, worker_id="w1", attempt=1, now=T0, db=db)

        assert (
            jobs_crud.mark_job_failed(
                job.id, "boom", worker_id="w1", attempt=1, base_seconds=1, max_seconds=2, now=T0, db=db
            )
            == ""
        )
        assert db.get(ProcessingJob, job.id).status == jobs_crud.STATUS_COMPLETED


class TestFailureAndBackoff:
    def _claim(self, db):
        return jobs_crud.claim_jobs(worker_id="w1", limit=10, lease_seconds=60, now=T0, db=db)[0]

    def test_a_failure_below_the_ceiling_reschedules_as_pending(self, db, event):
        _enqueue(event, db, max_attempts=3)
        job = self._claim(db)

        status = jobs_crud.mark_job_failed(
            job.id,
            "boom",
            worker_id="w1",
            attempt=1,
            base_seconds=10,
            max_seconds=100,
            now=T0,
            db=db,
        )

        assert status == jobs_crud.STATUS_PENDING
        assert as_utc(db.get(ProcessingJob, job.id).available_at) > T0

    def test_the_failure_reason_is_recorded(self, db, event):
        _enqueue(event, db)
        job = self._claim(db)

        jobs_crud.mark_job_failed(
            job.id,
            "downstream exploded",
            worker_id="w1",
            attempt=1,
            base_seconds=10,
            max_seconds=100,
            now=T0,
            db=db,
        )

        assert "downstream exploded" in db.get(ProcessingJob, job.id).last_error

    def test_the_lease_is_released_on_failure(self, db, event):
        _enqueue(event, db)
        job = self._claim(db)

        jobs_crud.mark_job_failed(
            job.id,
            "boom",
            worker_id="w1",
            attempt=1,
            base_seconds=10,
            max_seconds=100,
            now=T0,
            db=db,
        )

        stored = db.get(ProcessingJob, job.id)
        assert stored.locked_by is None
        assert stored.lease_expires_at is None

    def test_exhausting_the_attempt_ceiling_dead_letters(self, db, event):
        _enqueue(event, db, max_attempts=1)
        job = self._claim(db)

        status = jobs_crud.mark_job_failed(
            job.id,
            "boom",
            worker_id="w1",
            attempt=1,
            base_seconds=10,
            max_seconds=100,
            now=T0,
            db=db,
        )

        assert status == jobs_crud.STATUS_DEAD_LETTER
        assert db.get(ProcessingJob, job.id).status == jobs_crud.STATUS_DEAD_LETTER

    def test_a_dead_lettered_job_is_never_claimed_again(self, db, event):
        _enqueue(event, db, max_attempts=1)
        job = self._claim(db)
        jobs_crud.mark_job_failed(
            job.id,
            "boom",
            worker_id="w1",
            attempt=1,
            base_seconds=10,
            max_seconds=100,
            now=T0,
            db=db,
        )

        assert jobs_crud.claim_jobs(worker_id="w1", limit=10, lease_seconds=60, now=T0, db=db) == []

    def test_failing_an_unknown_job_reports_no_status(self, db):
        assert (
            jobs_crud.mark_job_failed(
                "nope",
                "boom",
                worker_id="w1",
                attempt=1,
                base_seconds=1,
                max_seconds=2,
                now=T0,
                db=db,
            )
            == ""
        )


class TestBackoffSchedule:
    def test_the_first_retry_waits_the_base_delay(self):
        assert backoff_seconds(1, base_seconds=10, max_seconds=1000, jitter=False) == 10

    @pytest.mark.parametrize(("attempts", "expected"), [(1, 10), (2, 20), (3, 40), (4, 80)])
    def test_the_delay_doubles_per_attempt(self, attempts, expected):
        assert backoff_seconds(attempts, base_seconds=10, max_seconds=10_000, jitter=False) == expected

    def test_the_delay_is_clamped_to_the_ceiling(self):
        assert backoff_seconds(20, base_seconds=10, max_seconds=100, jitter=False) == 100

    def test_a_huge_attempt_count_does_not_overflow(self):
        """The exponent is capped so ``base * 2**n`` stays finite."""
        assert backoff_seconds(10_000, base_seconds=10, max_seconds=100, jitter=False) == 100

    def test_jitter_keeps_at_least_half_the_delay(self):
        """Equal jitter spreads a burst without collapsing the delay to zero."""
        delays = [backoff_seconds(3, base_seconds=10, max_seconds=1000) for _ in range(200)]

        assert all(20 <= delay <= 40 for delay in delays)

    def test_jitter_actually_varies_the_delay(self):
        delays = {backoff_seconds(3, base_seconds=10, max_seconds=1000) for _ in range(50)}

        assert len(delays) > 1

    def test_the_delay_is_never_negative(self):
        assert backoff_seconds(0, base_seconds=0, max_seconds=0) == 0


class TestLeaseReclamation:
    def test_an_expired_lease_is_requeued(self, db, event):
        """A crashed worker must not strand its job forever."""
        _enqueue(event, db, max_attempts=3)
        jobs_crud.claim_jobs(worker_id="w1", limit=10, lease_seconds=60, now=T0, db=db)

        reclaimed = jobs_crud.reclaim_expired_leases(now=T0 + timedelta(seconds=61), db=db)

        assert reclaimed == 1
        assert db.query(ProcessingJob).one().status == jobs_crud.STATUS_PENDING

    def test_a_live_lease_is_left_alone(self, db, event):
        _enqueue(event, db)
        jobs_crud.claim_jobs(worker_id="w1", limit=10, lease_seconds=60, now=T0, db=db)

        reclaimed = jobs_crud.reclaim_expired_leases(now=T0 + timedelta(seconds=30), db=db)

        assert reclaimed == 0
        assert db.query(ProcessingJob).one().status == jobs_crud.STATUS_CLAIMED

    def test_an_expired_lease_with_no_attempts_left_is_dead_lettered(self, db, event):
        _enqueue(event, db, max_attempts=1)
        jobs_crud.claim_jobs(worker_id="w1", limit=10, lease_seconds=60, now=T0, db=db)

        jobs_crud.reclaim_expired_leases(now=T0 + timedelta(seconds=61), db=db)

        job = db.query(ProcessingJob).one()
        assert job.status == jobs_crud.STATUS_DEAD_LETTER
        # Every lease column is cleared, as on the other terminal paths.
        assert (job.locked_by, job.locked_at, job.lease_expires_at) == (None, None, None)

    def test_a_second_pass_reclaims_nothing(self, db, event):
        """The count is rows this call changed, so a losing reaper reports zero."""
        _enqueue(event, db, max_attempts=3)
        jobs_crud.claim_jobs(worker_id="w1", limit=10, lease_seconds=60, now=T0, db=db)
        expiry = T0 + timedelta(seconds=61)
        jobs_crud.reclaim_expired_leases(now=expiry, db=db)

        assert jobs_crud.reclaim_expired_leases(now=expiry, db=db) == 0

    def test_reclaiming_records_why(self, db, event):
        _enqueue(event, db, max_attempts=3)
        jobs_crud.claim_jobs(worker_id="w1", limit=10, lease_seconds=60, now=T0, db=db)

        jobs_crud.reclaim_expired_leases(now=T0 + timedelta(seconds=61), db=db)

        assert "lease expired" in db.query(ProcessingJob).one().last_error

    def test_nothing_to_reclaim_returns_zero(self, db):
        assert jobs_crud.reclaim_expired_leases(now=T0, db=db) == 0

    @pytest.mark.parametrize("outcome", ["completed", "failed"])
    def test_a_stale_owner_cannot_finalize_a_replacement_claim(self, db, event, outcome):
        job = _enqueue(event, db, max_attempts=3)
        first = jobs_crud.claim_jobs(worker_id="worker-a", limit=1, lease_seconds=60, now=T0, db=db)[0]
        reclaimed_at = T0 + timedelta(seconds=61)
        jobs_crud.reclaim_expired_leases(now=reclaimed_at, db=db)
        replacement = jobs_crud.claim_jobs(
            worker_id="worker-b",
            limit=1,
            lease_seconds=60,
            now=reclaimed_at,
            db=db,
        )[0]

        if outcome == "completed":
            finalized = jobs_crud.mark_job_completed(
                job.id,
                worker_id="worker-a",
                attempt=first.attempts,
                now=reclaimed_at,
                db=db,
            )
            assert finalized is False
        else:
            finalized = jobs_crud.mark_job_failed(
                job.id,
                "late failure",
                worker_id="worker-a",
                attempt=first.attempts,
                base_seconds=1,
                max_seconds=2,
                now=reclaimed_at,
                db=db,
            )
            assert finalized == ""

        stored = db.get(ProcessingJob, job.id)
        assert stored.status == jobs_crud.STATUS_CLAIMED
        assert stored.locked_by == "worker-b"
        assert stored.attempts == replacement.attempts


class TestDeadLetterReplay:
    def test_a_dead_lettered_job_can_be_replayed(self, db, event):
        _enqueue(event, db, max_attempts=1)
        job = jobs_crud.claim_jobs(worker_id="w1", limit=10, lease_seconds=60, now=T0, db=db)[0]
        jobs_crud.mark_job_failed(
            job.id,
            "boom",
            worker_id="w1",
            attempt=1,
            base_seconds=1,
            max_seconds=2,
            now=T0,
            db=db,
        )

        result = jobs_crud.replay_dead_letter_job(job.id, now=T0, db=db)

        assert (result.replayed, result.subscriber_id, result.event_type) == (True, job.subscriber_id, job.event_type)
        assert db.get(ProcessingJob, job.id).status == jobs_crud.STATUS_PENDING

    def test_replaying_a_job_that_is_not_dead_lettered_is_refused(self, db, event):
        job = _enqueue(event, db)

        assert jobs_crud.replay_dead_letter_job(job.id, now=T0, db=db).replayed is False

    def test_replaying_an_unknown_job_is_refused(self, db):
        assert jobs_crud.replay_dead_letter_job("nope", now=T0, db=db).replayed is False


class TestOutboxRelay:
    @pytest.fixture
    def registry(self):
        return JobHandlerRegistry()

    def test_an_outbox_row_fans_out_to_every_registered_subscriber(self, db, session_factory, event, clock, registry):
        registry.register("activity.created", "a", lambda _e: None)
        registry.register("activity.created", "b", lambda _e: None)
        jobs_outbox.add_to_outbox(event, now=T0, db=db)

        relayed = jobs_relay.relay_outbox_once(
            registry=registry, clock=clock, session_factory=session_factory, max_attempts=3, batch_size=10
        )

        assert relayed == 1
        assert {job.subscriber_id for job in db.query(ProcessingJob).all()} == {"a", "b"}

    def test_fanning_out_issues_no_select_per_job(self, db, db_engine, session_factory, clock, registry):
        """The relay never reads the jobs it inserts back, so a large batch is not three times the statements."""
        from sqlalchemy import event as sa_event

        for subscriber in ("a", "b", "c"):
            registry.register("activity.created", subscriber, lambda _e: None)
        for number in range(5):
            jobs_outbox.add_to_outbox(new_event("activity.created", {"n": number}, source="test"), now=T0, db=db)
        selects: list[str] = []
        sa_event.listen(
            db_engine,
            "before_cursor_execute",
            lambda _c, _cursor, statement, *_rest: (
                selects.append(statement) if "FROM jasil_processing_jobs" in statement else None
            ),
        )

        jobs_relay.relay_outbox_once(
            registry=registry, clock=clock, session_factory=session_factory, max_attempts=3, batch_size=10
        )

        assert [s for s in selects if s.lstrip().upper().startswith("SELECT")] == []
        assert db.query(ProcessingJob).count() == 15

    def test_each_subscribers_queue_is_stamped_on_its_job(self, db, session_factory, event, clock, registry):
        registry.register("activity.created", "a", lambda _e: None, queue="campaign")
        registry.register("activity.created", "b", lambda _e: None, queue="maintenance")
        jobs_outbox.add_to_outbox(event, now=T0, db=db)

        jobs_relay.relay_outbox_once(
            registry=registry, clock=clock, session_factory=session_factory, max_attempts=3, batch_size=10
        )

        assert {(job.subscriber_id, job.queue) for job in db.query(ProcessingJob).all()} == {
            ("a", "campaign"),
            ("b", "maintenance"),
        }

    def test_inconsistent_queue_state_rolls_the_relay_back(self, db, session_factory, event, clock, registry):
        registry.register("activity.created", "a", lambda _e: None, queue="campaign")
        registry._queues.clear()
        jobs_outbox.add_to_outbox(event, now=T0, db=db)

        with pytest.raises(LookupError, match="no queue registered"):
            jobs_relay.relay_outbox_once(
                registry=registry,
                clock=clock,
                session_factory=session_factory,
                max_attempts=3,
                batch_size=10,
            )

        db.rollback()
        assert db.query(EventOutbox).one().relayed_at is None
        assert db.query(ProcessingJob).count() == 0

    def test_a_relayed_row_is_stamped_and_not_relayed_twice(self, db, session_factory, event, clock, registry):
        registry.register("activity.created", "a", lambda _e: None)
        jobs_outbox.add_to_outbox(event, now=T0, db=db)
        jobs_relay.relay_outbox_once(
            registry=registry, clock=clock, session_factory=session_factory, max_attempts=3, batch_size=10
        )

        second = jobs_relay.relay_outbox_once(
            registry=registry, clock=clock, session_factory=session_factory, max_attempts=3, batch_size=10
        )

        assert second == 0
        assert db.query(EventOutbox).one().relayed_at is not None

    def test_relaying_is_idempotent_across_overlapping_passes(self, db, session_factory, event, clock, registry):
        """Concurrent relayers may overlap; the unique constraint dedups the
        fan-out so a subscriber still runs exactly once."""
        registry.register("activity.created", "a", lambda _e: None)
        outbox_id = jobs_outbox.add_to_outbox(event, now=T0, db=db)
        jobs_relay.relay_outbox_once(
            registry=registry, clock=clock, session_factory=session_factory, max_attempts=3, batch_size=10
        )
        db.query(EventOutbox).filter_by(id=outbox_id).update({"relayed_at": None})
        db.commit()

        jobs_relay.relay_outbox_once(
            registry=registry, clock=clock, session_factory=session_factory, max_attempts=3, batch_size=10
        )

        assert db.query(ProcessingJob).count() == 1

    def test_an_event_with_no_subscribers_is_still_marked_relayed(self, db, session_factory, event, clock, registry):
        """Otherwise the row would be retried forever."""
        jobs_outbox.add_to_outbox(event, now=T0, db=db)

        jobs_relay.relay_outbox_once(
            registry=registry, clock=clock, session_factory=session_factory, max_attempts=3, batch_size=10
        )

        assert db.query(EventOutbox).one().relayed_at is not None
        assert db.query(ProcessingJob).count() == 0

    def test_an_event_with_no_subscribers_is_reported(self, db, session_factory, event, clock, registry, caplog):
        """It was written to the outbox because the publisher saw a durable subscriber; the relaying process
        knowing none is almost always a subscriber it never registered, and the event is now dropped."""
        jobs_outbox.add_to_outbox(event, now=T0, db=db)

        with caplog.at_level("WARNING", logger="jasil.jobs.relay"):
            jobs_relay.relay_outbox_once(
                registry=registry, clock=clock, session_factory=session_factory, max_attempts=3, batch_size=10
            )

        assert f"activity.created event {event.event_id} has no durable subscriber" in caplog.text

    def test_a_failure_mid_pass_relays_nothing(self, db, session_factory, event, clock, registry, monkeypatch):
        """The pass is one transaction, so a crash cannot leave a row stamped but
        un-fanned-out — which would drop the event permanently."""
        registry.register("activity.created", "a", lambda _e: None)
        jobs_outbox.add_to_outbox(event, now=T0, db=db)

        def explode(*args, **kwargs):
            raise RuntimeError("database went away")

        monkeypatch.setattr(jobs_relay.jobs_crud, "insert_job", explode)

        with pytest.raises(RuntimeError):
            jobs_relay.relay_outbox_once(
                registry=registry, clock=clock, session_factory=session_factory, max_attempts=3, batch_size=10
            )

        db.rollback()
        assert db.query(EventOutbox).one().relayed_at is None
        assert db.query(ProcessingJob).count() == 0

    def test_the_batch_size_bounds_a_pass(self, db, session_factory, clock, registry):
        for index in range(5):
            jobs_outbox.add_to_outbox(new_event("activity.created", {"i": index}, source="test"), now=T0, db=db)

        relayed = jobs_relay.relay_outbox_once(
            registry=registry, clock=clock, session_factory=session_factory, max_attempts=3, batch_size=2
        )

        assert relayed == 2

    def test_a_first_write_returns_the_new_row_id(self, db, event):
        outbox_id = jobs_outbox.add_to_outbox(event, now=T0, db=db)

        assert db.query(EventOutbox).one().id == outbox_id

    def test_writing_the_same_event_again_inserts_nothing_and_returns_none(self, db, event):
        jobs_outbox.add_to_outbox(event, now=T0, db=db)

        assert jobs_outbox.add_to_outbox(event, now=T0, db=db) is None
        assert db.query(EventOutbox).count() == 1

    def test_the_same_event_id_with_another_payload_is_refused(self, db, event):
        jobs_outbox.add_to_outbox(event, now=T0, db=db)
        other = new_event("activity.created", {"activity_id": 8}, source="test", event_id=event.event_id)

        with pytest.raises(ValueError, match="payload") as exc_info:
            jobs_outbox.add_to_outbox(other, now=T0, db=db)

        assert "8" not in str(exc_info.value).replace(event.event_id, "")

    def test_the_same_event_with_a_uuid_in_its_payload_is_recognised_as_the_same(self, db):
        import uuid

        first = new_event("activity.created", {"id": uuid.UUID(int=1)}, source="test")
        again = new_event("activity.created", {"id": uuid.UUID(int=1)}, source="test", event_id=first.event_id)
        jobs_outbox.add_to_outbox(first, now=T0, db=db)

        assert jobs_outbox.add_to_outbox(again, now=T0, db=db) is None
        assert db.query(EventOutbox).one().payload == {"id": str(uuid.UUID(int=1))}

    def test_the_same_event_id_with_another_type_is_refused(self, db, event):
        jobs_outbox.add_to_outbox(event, now=T0, db=db)
        other = new_event("activity.deleted", event.payload, source="test", event_id=event.event_id)

        with pytest.raises(ValueError, match="event_type"):
            jobs_outbox.add_to_outbox(other, now=T0, db=db)

    def test_the_read_back_locks_the_row_only_where_a_snapshot_could_hide_it(self, db, event, monkeypatch):
        from sqlalchemy import event as sa_event
        from sqlalchemy.dialects import mysql, postgresql

        selects = []
        sa_event.listen(
            db,
            "do_orm_execute",
            lambda state: selects.append(state.statement) if state.is_select else None,
        )
        for locking in (True, False):
            monkeypatch.setattr(jobs_outbox, "needs_locking_read", lambda _bind, locking=locking: locking)
            jobs_outbox.add_to_outbox(event, now=T0, db=db)

        locked, unlocked = selects
        assert "FOR UPDATE" in str(locked.compile(dialect=mysql.dialect()))
        assert "FOR UPDATE" not in str(unlocked.compile(dialect=mysql.dialect()))
        assert "FOR UPDATE" not in str(unlocked.compile(dialect=postgresql.dialect()))

    def test_the_insert_ignores_a_duplicate_event_id_on_postgresql(self):
        from sqlalchemy.dialects import postgresql

        statement = insert_ignoring_conflict(
            EventOutbox,
            {"id": "o", "event_id": "evt-1"},
            conflict_columns=["event_id"],
            db=SimpleNamespace(get_bind=lambda _model: SimpleNamespace(dialect=SimpleNamespace(name="postgresql"))),
        )

        assert "ON CONFLICT (event_id) DO NOTHING" in str(statement.compile(dialect=postgresql.dialect()))

    def test_a_payload_that_is_not_json_native_is_refused_when_its_id_is_reused(self):
        """The comparison reads the stored JSON against the payload serialised again, with the standard library."""
        import json
        from decimal import Decimal

        from sqlalchemy import create_engine
        from sqlalchemy.orm import Session

        engine = create_engine("sqlite://", json_serializer=lambda value: json.dumps(value, default=str))
        EventOutbox.__table__.create(engine)
        event = new_event("activity.created", {"price": Decimal("1.5")}, source="test", event_id="evt-1")
        try:
            with Session(engine) as session:
                jobs_outbox.add_to_outbox(event, now=T0, db=session)

                with pytest.raises(TypeError, match="Decimal"):
                    jobs_outbox.add_to_outbox(event, now=T0, db=session)
        finally:
            engine.dispose()

    def test_an_uncommitted_outbox_write_joins_the_callers_transaction(self, db, event):
        """``commit=False`` is what makes the outbox write atomic with the
        producer's own domain change."""
        jobs_outbox.add_to_outbox(event, now=T0, db=db, commit=False)

        db.rollback()

        assert db.query(EventOutbox).count() == 0


class TestJobsSummary:
    """The durable-jobs dashboard — how an operator sees the queue.

    ``get_jobs_summary`` windows on the wall clock rather than an injected one,
    so these rows are enqueued at the real "now" instead of at ``T0``.
    """

    @pytest.fixture
    def now(self):
        """A recent instant with no sub-second part.

        MySQL's default ``DATETIME`` has no fractional-seconds precision and
        *rounds* on write, so a timestamp carrying microseconds can come back a
        whole second in the future — and then ``available_at <= now`` never
        matches and nothing is ever claimable.
        """
        return datetime.now(UTC).replace(microsecond=0) - timedelta(seconds=1)

    def test_an_empty_queue_summarises_to_nothing(self, db):
        summary = jobs_crud.get_jobs_summary(db, now=datetime.now(UTC))

        assert summary.total_jobs == 0
        assert summary.by_subscriber == []
        assert summary.recent_dead_letter == []
        assert summary.oldest_pending_seconds is None

    def test_the_window_is_reported_back(self, db):
        assert jobs_crud.get_jobs_summary(db, now=datetime.now(UTC), hours=6).window_hours == 6

    def test_jobs_are_counted_by_status(self, db, event, now):
        _enqueue(event, db, subscriber="a", now=now)
        _enqueue(event, db, subscriber="b", now=now)
        jobs_crud.claim_jobs(worker_id="w1", limit=1, lease_seconds=60, now=now, db=db)

        summary = jobs_crud.get_jobs_summary(db, now=datetime.now(UTC))

        assert summary.total_jobs == 2
        assert summary.claimed == 1
        assert summary.pending == 1

    def test_each_subscriber_gets_its_own_row(self, db, event, now):
        """A backlog is almost always one subscriber's, not the whole queue's."""
        _enqueue(event, db, subscriber="thumbnails.generate", now=now)
        _enqueue(event, db, subscriber="invoice.render", now=now)

        summary = jobs_crud.get_jobs_summary(db, now=datetime.now(UTC))

        assert [row.subscriber_id for row in summary.by_subscriber] == ["invoice.render", "thumbnails.generate"]
        assert all(row.event_type == "activity.created" for row in summary.by_subscriber)

    def test_a_completed_job_is_counted_as_such(self, db, event, now):
        job = _enqueue(event, db, now=now)
        claimed = jobs_crud.claim_jobs(worker_id="w1", limit=1, lease_seconds=60, now=now, db=db)[0]
        jobs_crud.mark_job_completed(job.id, worker_id="w1", attempt=claimed.attempts, now=now, db=db)

        summary = jobs_crud.get_jobs_summary(db, now=datetime.now(UTC))

        assert summary.completed == 1
        assert summary.by_subscriber[0].completed == 1

    def test_jobs_outside_the_window_are_excluded(self, db, event, now):
        _enqueue(event, db, now=now - timedelta(days=2))

        assert jobs_crud.get_jobs_summary(db, now=datetime.now(UTC), hours=1).total_jobs == 0

    def test_the_oldest_pending_age_is_reported(self, db, event, now):
        """The number that says whether the queue is keeping up."""
        _enqueue(event, db, now=now - timedelta(minutes=10))

        assert jobs_crud.get_jobs_summary(db, now=datetime.now(UTC)).oldest_pending_seconds > 500

    def test_a_finished_queue_has_no_pending_age(self, db, event, now):
        job = _enqueue(event, db, now=now)
        claimed = jobs_crud.claim_jobs(worker_id="w1", limit=1, lease_seconds=60, now=now, db=db)[0]
        jobs_crud.mark_job_completed(job.id, worker_id="w1", attempt=claimed.attempts, now=now, db=db)

        assert jobs_crud.get_jobs_summary(db, now=datetime.now(UTC)).oldest_pending_seconds is None

    def test_dead_letters_are_listed_for_inspection(self, db, event, now):
        job = _enqueue(event, db, max_attempts=1, now=now)
        claimed = jobs_crud.claim_jobs(worker_id="w1", limit=1, lease_seconds=60, now=now, db=db)[0]
        jobs_crud.mark_job_failed(
            job.id,
            "upstream refused",
            worker_id="w1",
            attempt=claimed.attempts,
            base_seconds=1,
            max_seconds=1,
            now=now,
            db=db,
        )

        summary = jobs_crud.get_jobs_summary(db, now=datetime.now(UTC))

        assert summary.dead_letter == 1
        assert [entry.id for entry in summary.recent_dead_letter] == [job.id]
        assert summary.recent_dead_letter[0].last_error == "upstream refused"

    def test_the_dead_letter_list_is_capped(self, db, now):
        for index in range(5):
            job = _enqueue(new_event("activity.created", {"i": index}, source="test"), db, max_attempts=1, now=now)
            claimed = jobs_crud.claim_jobs(worker_id="w1", limit=1, lease_seconds=60, now=now, db=db)[0]
            jobs_crud.mark_job_failed(
                job.id,
                "boom",
                worker_id="w1",
                attempt=claimed.attempts,
                base_seconds=1,
                max_seconds=1,
                now=now,
                db=db,
            )

        summary = jobs_crud.get_jobs_summary(db, now=datetime.now(UTC), dead_letter_limit=2)

        assert len(summary.recent_dead_letter) == 2
