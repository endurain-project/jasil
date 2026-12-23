"""Keeping a running job's lease alive: the lease keeper and the worker heartbeat.

A lease means "this worker may go this long without a sign of life", not "a
handler may run this long". These tests drive the keeper with an injected clock
and call the beat directly rather than sleeping; the one threaded test uses a
tiny interval to prove the real loop renews while a handler is blocked.
"""

import contextlib
import logging
import threading
from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import select, update

import jasil.container as container
import jasil.jobs._worker_registry as worker_registry
import jasil.jobs.crud as jobs_crud
from jasil._core.job_context import job_lease, lease_lost
from jasil._core.limits import MAX_JOB_BATCH_SIZE
from jasil.backends.clock_system import SystemClock
from jasil.backends.mail_memory import MemoryMail
from jasil.events import new_event
from jasil.jobs import LeaseLostError, raise_if_lease_lost
from jasil.jobs import lease_lost as public_lease_lost
from jasil.jobs.heartbeat import LeaseKeeper
from jasil.jobs.models import JobAttempt, JobWorker, ProcessingJob
from jasil.jobs.registry import JobHandlerRegistry
from jasil.jobs.runner import JobRunner
from jasil.jobs.worker import WorkerHeartbeat, WorkerTelemetry, run_worker
from jasil.providers import MailError, MailMessage
from jasil.settings import JasilSettings, MailSettings
from jasil.testing import FixedClock

T0 = datetime(2026, 1, 1, 12, 0, 0, tzinfo=UTC)
LEASE = 60
CAP = 600
INTERVAL = 15
WAIT_TIMEOUT = 5.0
NEVER = 3600.0


def _naive(moment: datetime) -> datetime:
    return moment.replace(tzinfo=None)


def _job(db, subscriber: str) -> ProcessingJob:
    db.rollback()  # end the read snapshot so the runner's commits are visible
    return db.query(ProcessingJob).filter_by(subscriber_id=subscriber).one()


@pytest.fixture
def clock():
    return FixedClock(moment=T0)


@pytest.fixture
def registry():
    return JobHandlerRegistry()


@pytest.fixture
def runner(registry, clock, session_factory):
    return JobRunner(
        registry=registry,
        clock=clock,
        session_factory=session_factory,
        worker_id="worker-1",
        lease_seconds=LEASE,
        max_runtime_seconds=CAP,
        heartbeat_interval_seconds=INTERVAL,
        batch_size=10,
        backoff_base_seconds=10,
        backoff_max_seconds=100,
    )


def _enqueue(db, subscriber: str) -> None:
    jobs_crud.insert_job(
        new_event("activity.created", {"id": 1}, source="test"), subscriber, max_attempts=3, now=T0, db=db
    )


def _register_both(registry, handler_for):
    for name in ("s", "t"):
        registry.register("activity.created", name, handler_for(name))


class TestLeaseRenewal:
    def test_a_beat_extends_the_running_job_and_the_ones_waiting(self, runner, registry, clock, db):
        leases = []

        def handler_for(_name):
            def handle(_event):
                if leases:
                    return
                clock.advance(30)
                runner.leases.renew()
                db.rollback()
                leases.extend(job.lease_expires_at for job in db.query(ProcessingJob).filter_by(status="claimed"))

            return handle

        _register_both(registry, handler_for)
        _enqueue(db, "s")
        _enqueue(db, "t")

        runner.run_once()

        assert len(leases) == 2
        assert {_naive(lease) for lease in leases} == {_naive(T0 + timedelta(seconds=30 + LEASE))}

    def test_a_handler_longer_than_the_lease_is_not_reclaimed(self, runner, registry, clock, db):
        reclaimed = []

        def handle(_event):
            for _ in range(3):
                clock.advance(50)  # each step is inside the lease; the total is far past it
                runner.leases.renew()
                reclaimed.append(jobs_crud.reclaim_expired_leases(now=clock.now(), db=db))

        registry.register("activity.created", "s", handle)
        _enqueue(db, "s")

        runner.run_once()

        assert reclaimed == [0, 0, 0]
        assert _job(db, "s").status == jobs_crud.STATUS_COMPLETED

    def test_without_a_beat_the_same_handler_is_reclaimed(self, runner, registry, clock, db):
        """The control: this is the double run the heartbeat exists to prevent."""
        reclaimed = []

        def handle(_event):
            clock.advance(150)
            reclaimed.append(jobs_crud.reclaim_expired_leases(now=clock.now(), db=db))

        registry.register("activity.created", "s", handle)
        _enqueue(db, "s")

        runner.run_once()

        assert reclaimed == [1]

    def test_an_idle_worker_renews_nothing(self, runner):
        assert runner.leases.renew() == set()


class TestABeatDuringTheOutcomeWrite:
    """A renewal that sees the row already finished is not a lost lease."""

    def _beat_after(self, monkeypatch, runner, name):
        original = getattr(jobs_crud, name)
        fired = []

        def wrapped(*args, **kwargs):
            result = original(*args, **kwargs)
            if not fired:
                fired.append(True)
                runner.leases.renew()  # lands after the commit, before finish()
            return result

        monkeypatch.setattr(jobs_crud, name, wrapped)

    def test_a_completed_job_does_not_release_the_rest_of_the_batch(self, runner, registry, db, monkeypatch, caplog):
        ran = []
        for name in ("s", "t"):
            registry.register("activity.created", name, lambda _e, n=name: ran.append(n))
        _enqueue(db, "s")
        _enqueue(db, "t")
        self._beat_after(monkeypatch, runner, "mark_job_completed")

        with caplog.at_level(logging.WARNING):
            runner.run_once()

        assert sorted(ran) == ["s", "t"]
        assert _job(db, "s").status == "completed"
        assert _job(db, "t").status == "completed"
        assert "lease was lost" not in caplog.text

    def test_a_failed_job_does_not_release_the_rest_of_the_batch(self, runner, registry, db, monkeypatch):
        ran = []

        def handler_for(name):
            def handle(_event):
                ran.append(name)
                if len(ran) == 1:  # whichever is claimed first fails
                    raise RuntimeError("boom")

            return handle

        _register_both(registry, handler_for)
        _enqueue(db, "s")
        _enqueue(db, "t")
        self._beat_after(monkeypatch, runner, "mark_job_failed")

        runner.run_once()

        assert sorted(ran) == ["s", "t"]
        assert _job(db, ran[0]).status == "pending"
        assert _job(db, ran[1]).status == "completed"


class TestALostLease:
    @staticmethod
    def _steal(db, subscriber):
        db.execute(update(ProcessingJob).where(ProcessingJob.subscriber_id == subscriber).values(locked_by="other"))
        db.commit()

    def test_the_handler_is_told_and_its_result_is_discarded(self, runner, registry, db):
        told = []

        def handle(_event):
            self._steal(db, "s")
            runner.leases.renew()
            told.append(lease_lost())

        registry.register("activity.created", "s", handle)
        _enqueue(db, "s")

        runner.run_once()

        job = _job(db, "s")
        assert told == [True]
        assert job.status == jobs_crud.STATUS_CLAIMED
        assert job.locked_by == "other"

    def test_the_rest_of_the_batch_goes_back_to_the_queue_unspent(self, runner, registry, db):
        ran = []

        def handler_for(name):
            def handle(_event):
                ran.append(name)
                self._steal(db, name)
                runner.leases.renew()

            return handle

        _register_both(registry, handler_for)
        _enqueue(db, "s")
        _enqueue(db, "t")

        assert runner.run_once() == 2

        (first,) = ran
        other = "t" if first == "s" else "s"
        released = _job(db, other)
        assert released.status == jobs_crud.STATUS_PENDING
        assert released.attempts == 0, "the claim of a job that never started is refunded"
        assert released.locked_by is None
        assert released.lease_expires_at is None

    def test_a_released_job_is_run_by_the_next_batch(self, runner, registry, db):
        ran = []

        def handler_for(name):
            def handle(_event):
                ran.append(name)
                if len(ran) == 1:
                    self._steal(db, name)
                    runner.leases.renew()

            return handle

        _register_both(registry, handler_for)
        _enqueue(db, "s")
        _enqueue(db, "t")

        runner.run_once()
        runner.run_once()

        assert sorted(ran) == ["s", "t"]
        other = "t" if ran[0] == "s" else "s"
        assert _job(db, other).status == jobs_crud.STATUS_COMPLETED
        assert _job(db, other).attempts == 1


class TestMaxRuntime:
    def test_an_overrunning_handler_is_signalled_and_no_longer_renewed(self, runner, registry, clock, db, caplog):
        told = []
        leases = []

        def handle(_event):
            clock.advance(CAP + 1)
            with caplog.at_level(logging.ERROR, logger="jasil.jobs.heartbeat"):
                runner.leases.renew()
            told.append(lease_lost())
            db.rollback()
            leases.append(db.query(ProcessingJob).filter_by(subscriber_id="s").one().lease_expires_at)
            clock.advance(10)
            runner.leases.renew()
            db.rollback()
            leases.append(db.query(ProcessingJob).filter_by(subscriber_id="s").one().lease_expires_at)

        registry.register("activity.created", "s", handle)
        _enqueue(db, "s")

        runner.run_once()

        assert told == [True]
        assert leases[0] == leases[1], "an abandoned job's lease is left to expire"
        assert "exceeded its maximum runtime" in caplog.text

    def test_the_waiting_jobs_are_released_rather_than_held_hostage(self, runner, registry, clock, db):
        seen_during = []

        def handler_for(name):
            def handle(_event):
                if seen_during:
                    return
                clock.advance(CAP + 1)
                runner.leases.renew()
                other = "t" if name == "s" else "s"
                seen_during.append(_job(db, other))

            return handle

        _register_both(registry, handler_for)
        _enqueue(db, "s")
        _enqueue(db, "t")

        runner.run_once()

        (waiting,) = seen_during
        assert waiting.status == jobs_crud.STATUS_PENDING
        assert waiting.attempts == 0


class TestWhenReleasingFails:
    def test_the_waiting_jobs_are_dropped_and_left_to_the_reaper(
        self, runner, registry, clock, db, monkeypatch, caplog
    ):
        """Released or not, a job this worker will not run must stop being renewed."""

        def fail(*args, **kwargs):
            raise RuntimeError("database unreachable")

        monkeypatch.setattr(jobs_crud, "release_leases", fail)

        def handler_for(name):
            def handle(_event):
                with caplog.at_level(logging.WARNING, logger="jasil.jobs.heartbeat"):
                    clock.advance(CAP + 1)
                    runner.leases.renew()

            return handle

        _register_both(registry, handler_for)
        _enqueue(db, "s")
        _enqueue(db, "t")

        runner.run_once()

        assert "could not be released; leaving them to the reaper" in caplog.text
        assert runner.leases._held == {}
        states = {_job(db, name).status for name in ("s", "t")}
        assert jobs_crud.STATUS_CLAIMED in states, "left held until the lease expires"


class TestWhenRenewalFails:
    @pytest.fixture
    def broken_renewal(self, monkeypatch):
        def fail(*args, **kwargs):
            raise RuntimeError("database unreachable")

        monkeypatch.setattr(jobs_crud, "renew_leases", fail)

    def test_the_job_is_fenced_before_its_lease_can_have_been_reclaimed(
        self, runner, registry, clock, db, broken_renewal
    ):
        told = []

        def handle(_event):
            for step in (LEASE - INTERVAL - 1, 2):  # just inside the silence window, then past it
                clock.advance(step)
                with pytest.raises(RuntimeError, match="database unreachable"):
                    runner.leases.renew()
                told.append(lease_lost())

        registry.register("activity.created", "s", handle)
        _enqueue(db, "s")

        runner.run_once()

        assert told == [False, True]

    def test_a_job_it_could_not_confirm_is_skipped_not_run(self, runner, registry, db, caplog, monkeypatch):
        ran = []

        def handler_for(name):
            def handle(_event):
                ran.append(name)

            return handle

        _register_both(registry, handler_for)
        _enqueue(db, "s")
        _enqueue(db, "t")

        def fail():
            raise RuntimeError("database unreachable")

        monkeypatch.setattr(runner.leases, "renew", fail)

        with caplog.at_level(logging.ERROR, logger="jasil.jobs.runner"):
            assert runner.run_once() == 2

        assert len(ran) == 1
        assert "lease could not be renewed; skipping" in caplog.text
        skipped = "t" if ran == ["s"] else "s"
        assert _job(db, skipped).status == jobs_crud.STATUS_CLAIMED, "its lease is left to expire, not run blind"

    def test_a_lease_lost_to_an_outage_is_a_warning_without_a_traceback(
        self, runner, registry, db, caplog, monkeypatch, postgres_error
    ):
        _register_both(registry, lambda _name: lambda _event: None)
        _enqueue(db, "s")
        _enqueue(db, "t")

        def fail():
            raise postgres_error("57P01")

        monkeypatch.setattr(runner.leases, "renew", fail)

        with caplog.at_level(logging.DEBUG, logger="jasil.jobs.runner"):
            runner.run_once()

        [record] = [record for record in caplog.records if "could not be renewed" in record.getMessage()]
        assert record.levelname == "WARNING"
        assert record.exc_info is None


class TestWorkerHeartbeat:
    class _Leases:
        def __init__(self, error=None):
            self.calls = 0
            self.error = error

        def renew(self):
            self.calls += 1
            if self.error is not None:
                raise self.error
            return set()

    class _Telemetry:
        def __init__(self):
            self.events = []

        def record_start(self):
            self.events.append("start")

        def record_heartbeat(self):
            self.events.append("heartbeat")

        def record_stop(self):
            self.events.append("stop")

    def test_one_beat_renews_leases_then_records_liveness(self):
        leases, telemetry = self._Leases(), self._Telemetry()
        heartbeat = WorkerHeartbeat(leases=leases, interval_seconds=1, telemetry=telemetry)

        heartbeat.beat()

        assert leases.calls == 1
        assert telemetry.events == ["heartbeat"]

    def test_a_renewal_failure_does_not_skip_the_registry_write(self, caplog):
        leases, telemetry = self._Leases(RuntimeError("down")), self._Telemetry()
        heartbeat = WorkerHeartbeat(leases=leases, interval_seconds=1, telemetry=telemetry)

        with caplog.at_level(logging.WARNING, logger="jasil.jobs.worker"):
            heartbeat.beat()

        assert telemetry.events == ["heartbeat"]
        assert "lease renewal failed" in caplog.text

    def test_a_registry_failure_does_not_skip_the_renewal(self, session_factory, monkeypatch, caplog):
        def fail(*args, **kwargs):
            raise RuntimeError("telemetry database unavailable")

        monkeypatch.setattr(worker_registry, "record_worker_heartbeat", fail)
        telemetry = WorkerTelemetry(
            instance_id="w", clock=FixedClock(moment=T0), session_factory=session_factory, queues=None
        )
        telemetry.record_start()
        leases = self._Leases()
        heartbeat = WorkerHeartbeat(leases=leases, interval_seconds=1, telemetry=telemetry)

        with caplog.at_level(logging.WARNING, logger="jasil.jobs.worker"):
            heartbeat.beat()

        assert leases.calls == 1
        assert "Durable worker heartbeat failed" in caplog.text

    def test_telemetry_start_and_stop_failures_are_logged_not_raised(self, session_factory, monkeypatch, caplog):
        def fail(*args, **kwargs):
            raise RuntimeError("telemetry database unavailable")

        monkeypatch.setattr(worker_registry, "record_worker_start", fail)
        monkeypatch.setattr(worker_registry, "record_worker_stop", fail)
        telemetry = WorkerTelemetry(
            instance_id="w", clock=FixedClock(moment=T0), session_factory=session_factory, queues=None
        )
        heartbeat = WorkerHeartbeat(leases=self._Leases(), interval_seconds=NEVER, telemetry=telemetry)

        with caplog.at_level(logging.WARNING, logger="jasil.jobs.worker"):
            heartbeat.start()
            assert heartbeat.stop() is True

        assert "start telemetry failed" in caplog.text
        assert "stop telemetry failed" in caplog.text

    def test_a_heartbeat_before_the_start_record_writes_nothing(self, session_factory):
        telemetry = WorkerTelemetry(
            instance_id="w", clock=FixedClock(moment=T0), session_factory=session_factory, queues=None
        )

        telemetry.record_heartbeat()

        with session_factory() as db:
            assert db.get(JobWorker, "w") is None

    def test_a_restart_after_the_thread_died_starts_a_new_one(self):
        heartbeat = WorkerHeartbeat(leases=self._Leases(), interval_seconds=NEVER)
        heartbeat.start()
        first = heartbeat._thread
        heartbeat._stop.set()
        first.join(timeout=WAIT_TIMEOUT)
        assert not first.is_alive()

        heartbeat.start()

        assert heartbeat._thread is not first
        assert heartbeat.stop() is True

    def test_it_renews_without_any_telemetry(self):
        leases = self._Leases()

        WorkerHeartbeat(leases=leases, interval_seconds=1).beat()

        assert leases.calls == 1

    @pytest.mark.parametrize("interval", [0, -1])
    def test_a_non_positive_interval_is_refused(self, interval):
        with pytest.raises(ValueError, match="heartbeat_interval_seconds"):
            WorkerHeartbeat(leases=self._Leases(), interval_seconds=interval)

    def test_starting_twice_leaves_one_thread_and_one_start_record(self):
        telemetry = self._Telemetry()
        heartbeat = WorkerHeartbeat(leases=self._Leases(), interval_seconds=NEVER, telemetry=telemetry)

        heartbeat.start()
        thread = heartbeat._thread
        heartbeat.start()

        assert heartbeat._thread is thread
        assert telemetry.events == ["start"]
        assert heartbeat.stop() is True
        assert telemetry.events == ["start", "stop"]

    def test_the_thread_is_a_daemon_and_beats_on_its_interval(self):
        class Leases(self._Leases):
            def __init__(self):
                super().__init__()
                self.twice = threading.Event()

            def renew(self):
                renewed = super().renew()
                if self.calls >= 2:
                    self.twice.set()
                return renewed

        leases = Leases()
        heartbeat = WorkerHeartbeat(leases=leases, interval_seconds=0.01)

        heartbeat.start()
        try:
            assert heartbeat._thread.daemon is True
            assert leases.twice.wait(timeout=WAIT_TIMEOUT)
        finally:
            heartbeat.stop()

        assert leases.calls >= 2
        assert heartbeat._thread is None


class TestTheRealLoop:
    """A handler blocked for many intervals keeps its lease, on real threads."""

    def test_leases_are_renewed_while_the_handler_is_blocked(self, threaded_session_factory, monkeypatch):
        renewals = []
        original = jobs_crud.renew_leases

        renewed_twice = threading.Event()

        def counting(*args, **kwargs):
            result = original(*args, **kwargs)
            renewals.append(set(result))
            if sum(1 for ids in renewals if ids) >= 2:
                renewed_twice.set()
            return result

        monkeypatch.setattr(jobs_crud, "renew_leases", counting)
        started, release = threading.Event(), threading.Event()
        registry = JobHandlerRegistry()

        def handle(_event):
            started.set()
            assert release.wait(timeout=WAIT_TIMEOUT)

        registry.register("activity.created", "s", handle)
        with threaded_session_factory() as db:
            _enqueue(db, "s")
        clock = SystemClock()
        runner = JobRunner(
            registry=registry,
            clock=clock,
            session_factory=threaded_session_factory,
            worker_id="worker-1",
            lease_seconds=LEASE,
            max_runtime_seconds=CAP,
            heartbeat_interval_seconds=0.01,
            batch_size=1,
            backoff_base_seconds=1,
            backoff_max_seconds=2,
        )
        telemetry = WorkerTelemetry(
            instance_id="worker-1", clock=clock, session_factory=threaded_session_factory, queues=None
        )
        heartbeat = WorkerHeartbeat(leases=runner.leases, interval_seconds=0.01, telemetry=telemetry)
        stop = threading.Event()
        thread = threading.Thread(
            target=run_worker,
            args=(runner,),
            kwargs={"poll_interval_seconds": NEVER, "stop": stop, "heartbeat": heartbeat},
        )

        thread.start()
        assert started.wait(timeout=WAIT_TIMEOUT)
        renewed_twice.wait(timeout=WAIT_TIMEOUT)
        stop.set()
        release.set()
        thread.join(timeout=WAIT_TIMEOUT)

        assert not thread.is_alive()
        assert sum(1 for ids in renewals if ids) >= 2, "the running job was renewed more than once"
        with threaded_session_factory() as db:
            assert db.query(ProcessingJob).one().status == jobs_crud.STATUS_COMPLETED
            assert db.get(JobWorker, "worker-1").stopped_at is not None


class TestRenewalIsSerialised:
    def test_two_threads_never_renew_at_once(self, monkeypatch):
        """The heartbeat thread and the runner's before-turn renewal share one keeper.

        The first renewal holds on until every other thread has either reached the keeper's lock or, were
        renewals not serialised, entered a renewal of its own; so the overlap is forced, not left to timing.
        """
        threads_count = 6
        active = peak = 0
        guard = threading.Lock()
        arrived: set[int] = set()
        everyone_arrived = threading.Event()

        def arrive():
            with guard:
                arrived.add(threading.get_ident())
                if len(arrived) == threads_count:
                    everyone_arrived.set()

        class ArrivalLock:
            """The keeper's lock, noting each thread that reaches it."""

            def __init__(self) -> None:
                self._lock = threading.Lock()

            def __enter__(self):
                arrive()
                return self._lock.__enter__()

            def __exit__(self, *exc_info):
                return self._lock.__exit__(*exc_info)

        def blocking_renew(job_attempts, **_kwargs):
            nonlocal active, peak
            arrive()
            with guard:
                active += 1
                peak = max(peak, active)
            assert everyone_arrived.wait(timeout=WAIT_TIMEOUT)
            with guard:
                active -= 1
            return set(job_attempts)

        monkeypatch.setattr(jobs_crud, "renew_leases", blocking_renew)
        keeper = LeaseKeeper(
            session_factory=contextlib.nullcontext,
            clock=FixedClock(moment=T0),
            worker_id="w",
            lease_seconds=LEASE,
            max_runtime_seconds=CAP,
            interval_seconds=INTERVAL,
        )
        keeper.hold({"a": 1, "b": 1})
        keeper._lock = ArrivalLock()

        threads = [threading.Thread(target=keeper.renew) for _ in range(threads_count)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=WAIT_TIMEOUT)

        assert peak == 1


class TestReleasingLeases:
    def _claim(self, db, worker, *subscribers):
        for name in subscribers:
            _enqueue(db, name)
        return {
            job.subscriber_id: job
            for job in jobs_crud.claim_jobs(worker_id=worker, limit=10, lease_seconds=LEASE, now=T0, db=db)
        }

    def test_a_held_job_returns_to_pending_with_its_attempt_refunded(self, db):
        claimed = self._claim(db, "w1", "s", "t")
        release = {claimed["s"].id: claimed["s"].attempts}

        released = jobs_crud.release_leases(release, worker_id="w1", now=T0 + timedelta(seconds=5), db=db)

        assert released == 1
        db.rollback()
        job = db.get(ProcessingJob, claimed["s"].id)
        assert (job.status, job.attempts, job.locked_by, job.lease_expires_at) == ("pending", 0, None, None)
        assert _naive(job.available_at) == _naive(T0 + timedelta(seconds=5))
        assert db.get(ProcessingJob, claimed["t"].id).status == jobs_crud.STATUS_CLAIMED

    def test_a_job_another_worker_holds_is_left_alone(self, db):
        claimed = self._claim(db, "w1", "s")

        released = jobs_crud.release_leases({claimed["s"].id: 1}, worker_id="w2", now=T0, db=db)

        assert released == 0
        db.rollback()
        assert db.get(ProcessingJob, claimed["s"].id).locked_by == "w1"

    def test_a_later_claim_of_the_same_job_is_left_alone(self, db):
        """The snapshot's attempt is part of the claim: attempt 2 is not attempt 1's to release."""
        claimed = self._claim(db, "w1", "s")
        job_id = claimed["s"].id

        released = jobs_crud.release_leases({job_id: 0}, worker_id="w1", now=T0, db=db)

        assert released == 0
        db.rollback()
        assert db.get(ProcessingJob, job_id).attempts == 1

    def test_nothing_to_release_is_a_no_op(self, db):
        assert jobs_crud.release_leases({}, worker_id="w1", now=T0, db=db) == 0


class TestAFullBatch:
    """A claim condition with one term per job exceeds SQLite's expression depth near a thousand held jobs."""

    def test_the_largest_batch_can_be_renewed_and_released(self, db):
        for number in range(MAX_JOB_BATCH_SIZE):
            jobs_crud.insert_job(
                new_event("activity.created", {"id": number}, source="test"),
                "s",
                max_attempts=3,
                now=T0,
                db=db,
                commit=False,
            )
        db.commit()
        claimed = jobs_crud.claim_jobs(worker_id="w1", limit=MAX_JOB_BATCH_SIZE, lease_seconds=LEASE, now=T0, db=db)
        held = {job.id: job.attempts for job in claimed}

        renewed = jobs_crud.renew_leases(held, worker_id="w1", lease_seconds=LEASE, now=T0, db=db)
        released = jobs_crud.release_leases(held, worker_id="w1", now=T0, db=db)

        assert (len(held), len(renewed), released) == (MAX_JOB_BATCH_SIZE,) * 3


class _RenewsAfterTheSelect:
    """A session that renews the lease right after the reaper has selected its ids.

    This is the race the reaper's expiry guard exists for, without SKIP LOCKED:
    the reaper selects an expired lease, the worker's heartbeat renews it, and the
    reaper's UPDATE then runs against a lease that is no longer expired.
    """

    def __init__(self, session, renew):
        self._session = session
        self._renew = renew
        self._calls = 0

    def execute(self, *args, **kwargs):
        result = self._session.execute(*args, **kwargs)
        self._calls += 1
        if self._calls == 1:
            ids = list(result.scalars().all()) if hasattr(result, "scalars") else []
            self._renew()
            return _Rows(ids)
        return result

    def __getattr__(self, name):
        return getattr(self._session, name)


class _Rows:
    def __init__(self, ids):
        self._ids = ids

    def scalars(self):
        return self

    def all(self):
        return self._ids


class TestTheReaperDoesNotRequeueARenewedLease:
    def test_a_lease_renewed_after_the_select_survives(self, db):
        _enqueue(db, "s")
        (job,) = jobs_crud.claim_jobs(worker_id="w1", limit=10, lease_seconds=LEASE, now=T0, db=db)
        later = T0 + timedelta(seconds=LEASE + 1)

        def renew():
            jobs_crud.renew_leases({job.id: job.attempts}, worker_id="w1", lease_seconds=LEASE, now=later, db=db)

        reclaimed = jobs_crud.reclaim_expired_leases(now=later, db=_RenewsAfterTheSelect(db, renew))

        assert reclaimed == 0
        db.rollback()
        kept = db.get(ProcessingJob, job.id)
        assert (kept.status, kept.locked_by) == (jobs_crud.STATUS_CLAIMED, "w1")

    def test_an_expired_lease_is_still_reclaimed(self, db):
        _enqueue(db, "s")
        (job,) = jobs_crud.claim_jobs(worker_id="w1", limit=10, lease_seconds=LEASE, now=T0, db=db)

        reclaimed = jobs_crud.reclaim_expired_leases(now=T0 + timedelta(seconds=LEASE + 1), db=db)

        assert reclaimed == 1
        assert db.get(ProcessingJob, job.id).status == jobs_crud.STATUS_PENDING


class _RenewsAfterTheFirstRead:
    """A session after whose first read the worker's heartbeat, on a session of its own, renews the lease.

    The heartbeat waits for a row the outcome write has locked; here it skips one, so that the test cannot block.
    """

    def __init__(self, session, session_factory, job):
        self._session, self._session_factory, self._job = session, session_factory, job
        self._read = False

    def execute(self, *args, **kwargs):
        result = self._session.execute(*args, **kwargs)
        if self._read:
            return result
        self._read = True
        result = result.freeze()()
        with self._session_factory() as heartbeat:
            free = select(ProcessingJob.id).where(ProcessingJob.id == self._job.id).with_for_update(skip_locked=True)
            if heartbeat.scalar(free) is not None:
                jobs_crud.renew_leases(
                    {self._job.id: self._job.attempts},
                    worker_id="w1",
                    lease_seconds=LEASE,
                    now=T0 + timedelta(seconds=INTERVAL),
                    db=heartbeat,
                )
        return result

    def __getattr__(self, name):
        return getattr(self._session, name)


class _AbandonsAfterTheAttemptIsRead:
    """A session after whose first read of the attempt the heartbeat, on a session of its own, closes it as abandoned.

    The heartbeat waits for a row the outcome write has locked; here it skips one, so that the test cannot block.
    """

    def __init__(self, session, session_factory, job):
        self._session, self._session_factory, self._job = session, session_factory, job
        self.reached = False

    def execute(self, statement, *args, **kwargs):
        result = self._session.execute(statement, *args, **kwargs)
        if self.reached or not (statement.is_select and JobAttempt.__table__ in statement.get_final_froms()):
            return result
        self.reached = True
        result = result.freeze()()
        with self._session_factory() as heartbeat:
            free = select(JobAttempt.id).where(JobAttempt.job_id == self._job.id).with_for_update(skip_locked=True)
            if heartbeat.scalar(free) is not None:
                jobs_crud.close_attempts(
                    {self._job.id: self._job.attempts},
                    worker_id="w1",
                    outcome=jobs_crud.OUTCOME_ABANDONED,
                    now=T0 + timedelta(seconds=INTERVAL),
                    db=heartbeat,
                )
        return result

    def __getattr__(self, name):
        return getattr(self._session, name)


class TestAnOutcomeIsRecordedWhileTheHeartbeatAbandons:
    """MariaDB 11.8 refuses to write a row that changed since the transaction read it (error 1020)."""

    @pytest.mark.parametrize(
        ("record", "outcome"),
        [
            (jobs_crud.mark_job_completed, "completed"),
            (
                lambda job, **claim: jobs_crud.mark_job_failed(job, "x", base_seconds=1, max_seconds=1, **claim),
                "failed",
            ),
        ],
        ids=["completed", "failed"],
    )
    def test_the_handlers_own_result_replaces_abandoned(self, db, session_factory, record, outcome):
        _enqueue(db, "s")
        (job,) = jobs_crud.claim_jobs(worker_id="w1", limit=1, lease_seconds=LEASE, now=T0, db=db)
        racing = _AbandonsAfterTheAttemptIsRead(db, session_factory, job)

        assert record(job.id, worker_id="w1", attempt=job.attempts, now=T0, db=racing)

        assert racing.reached
        assert db.scalars(select(JobAttempt.outcome).where(JobAttempt.job_id == job.id)).all() == [outcome]


class TestAnOutcomeIsRecordedWhileTheHeartbeatRenews:
    """MariaDB 11.8 refuses to write a row that changed since the transaction read it (error 1020)."""

    @pytest.mark.parametrize(
        ("record", "status"),
        [
            (
                lambda job, **claim: jobs_crud.mark_job_failed(job, "x", base_seconds=1, max_seconds=1, **claim),
                jobs_crud.STATUS_PENDING,
            ),
            (
                lambda job, **claim: jobs_crud.mark_job_deferred(job, "x", retry_at=T0, max_deferrals=5, **claim),
                jobs_crud.STATUS_DEFERRED,
            ),
            (
                lambda job, **claim: jobs_crud.mark_job_continued(
                    job, "x", available_at=T0, max_continuations=5, **claim
                ),
                jobs_crud.STATUS_CONTINUED,
            ),
        ],
        ids=["failed", "deferred", "continued"],
    )
    def test_the_outcome_lands(self, db, session_factory, record, status):
        _enqueue(db, "s")
        (job,) = jobs_crud.claim_jobs(worker_id="w1", limit=1, lease_seconds=LEASE, now=T0, db=db)
        racing = _RenewsAfterTheFirstRead(db, session_factory, job)

        assert record(job.id, worker_id="w1", attempt=job.attempts, now=T0, db=racing) == status

        assert _job(db, "s").status == jobs_crud.STATUS_PENDING


class TestLeaseLostSignal:
    def test_it_is_false_outside_a_job(self):
        assert lease_lost() is False

    def test_it_follows_the_event_inside_a_job(self):
        lost = threading.Event()

        with job_lease(lost):
            assert lease_lost() is False
            lost.set()
            assert lease_lost() is True

        assert lease_lost() is False

    def test_the_binding_is_restored_after_nesting(self):
        outer, inner = threading.Event(), threading.Event()
        inner.set()

        with job_lease(outer):
            with job_lease(inner):
                assert lease_lost() is True
            assert lease_lost() is False

    def test_it_is_part_of_the_public_jobs_namespace(self):
        assert public_lease_lost is lease_lost

    def test_a_handler_sees_the_signal_the_runner_bound(self, runner, registry, db):
        seen = []

        def handle(_event):
            seen.append(lease_lost())

        registry.register("activity.created", "s", handle)
        _enqueue(db, "s")

        runner.run_once()

        assert seen == [False]
        assert lease_lost() is False, "the binding does not leak past the handler"


class TestRaiseIfLeaseLost:
    """Returning early marks the job completed, so a handler that stops with work left has to raise."""

    def test_it_does_nothing_outside_a_job(self):
        raise_if_lease_lost()

    def test_it_raises_only_once_the_lease_is_lost(self):
        lost = threading.Event()

        with job_lease(lost):
            raise_if_lease_lost()
            lost.set()
            with pytest.raises(LeaseLostError, match="lease was lost"):
                raise_if_lease_lost()

    @staticmethod
    def _send_five(sent, interrupt):
        """A handler that sends five messages, skips the ones already sent, and is interrupted after two."""

        def handle(_event):
            for recipient in range(5):
                if recipient in sent:
                    continue
                raise_if_lease_lost()
                sent.append(recipient)
                if len(sent) == 2:
                    interrupt()

        return handle

    def _assert_retried_to_the_end(self, runner, clock, db, sent):
        job = _job(db, "s")
        assert sent == [0, 1]
        assert job.status == jobs_crud.STATUS_PENDING
        assert job.last_error.startswith("LeaseLostError: ")

        clock.advance(CAP)  # past the backoff
        runner.run_once()

        assert sent == [0, 1, 2, 3, 4]
        assert _job(db, "s").status == jobs_crud.STATUS_COMPLETED

    def test_a_job_stopped_past_the_runtime_cap_is_retried(self, runner, registry, clock, db):
        sent = []

        def outrun_the_cap():
            clock.advance(CAP + 1)
            runner.leases.renew()

        registry.register("activity.created", "s", self._send_five(sent, outrun_the_cap))
        _enqueue(db, "s")

        runner.run_once()

        self._assert_retried_to_the_end(runner, clock, db, sent)

    def test_a_job_stopped_by_failed_renewals_is_retried(self, runner, registry, clock, db, monkeypatch):
        sent = []

        def lose_the_database():
            def refuse():
                raise RuntimeError("database unreachable")

            with monkeypatch.context() as patch:
                patch.setattr(runner.leases, "_session_factory", refuse)
                for _ in range(LEASE // INTERVAL):
                    clock.advance(INTERVAL)
                    with contextlib.suppress(RuntimeError):
                        runner.leases.renew()

        registry.register("activity.created", "s", self._send_five(sent, lose_the_database))
        _enqueue(db, "s")

        runner.run_once()

        self._assert_retried_to_the_end(runner, clock, db, sent)

    def test_a_job_another_worker_took_is_left_to_that_worker(self, runner, registry, clock, db):
        sent = []

        def let_another_worker_take_it():
            clock.advance(LEASE + 1)
            jobs_crud.reclaim_expired_leases(now=clock.now(), db=db)
            clock.advance(CAP)
            jobs_crud.claim_jobs(worker_id="worker-2", limit=1, lease_seconds=LEASE, now=clock.now(), db=db)
            runner.leases.renew()

        registry.register("activity.created", "s", self._send_five(sent, let_another_worker_take_it))
        _enqueue(db, "s")

        runner.run_once()

        job = _job(db, "s")
        assert sent == [0, 1]
        assert (job.status, job.locked_by) == (jobs_crud.STATUS_CLAIMED, "worker-2")


class TestMailHonoursTheSignal:
    @staticmethod
    def _message():
        return MailMessage(to=["a@example.com"], subject="s", text="b")

    def test_memory_mail_records_nothing_once_the_lease_is_lost(self):
        mail = MemoryMail(clock=FixedClock(moment=T0), from_address="x@example.com")
        lost = threading.Event()
        lost.set()

        with job_lease(lost), pytest.raises(MailError, match="lease lost"):
            mail.send(self._message())

        assert mail.outbox == []

    def test_memory_mail_sends_while_the_lease_is_held(self):
        mail = MemoryMail(clock=FixedClock(moment=T0), from_address="x@example.com")

        with job_lease(threading.Event()):
            mail.send(self._message())

        assert len(mail.outbox) == 1

    def test_smtp_mail_does_not_connect_once_the_lease_is_lost(self, monkeypatch):
        settings = JasilSettings(mail=MailSettings(uri="smtps://relay.example.com", from_address="a@example.com"))
        mail = container._build_mail(settings, SystemClock())
        connections = []
        monkeypatch.setattr("socket.getaddrinfo", lambda *a, **k: connections.append(a) or [])
        lost = threading.Event()
        lost.set()

        with job_lease(lost), pytest.raises(MailError, match="lease lost"):
            mail.send(self._message())

        assert connections == []
