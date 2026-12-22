"""The job runner, the in-process bus, and the subscriber safety wrapper.

These are the three places a handler exception is caught, and each has a
different contract:

* the **runner** turns a failure into a retry or a dead-letter;
* the **in-process bus** logs the failure and returns, as the Redis consumer does;
* the **subscriber wrapper** swallows, so one bad subscriber cannot fail a request.
"""

from dataclasses import replace
from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import update
from sqlalchemy.exc import TimeoutError as PoolTimeoutError

import jasil.audit as jasil_audit
import jasil.correlation as correlation
import jasil.jobs.crud as jobs_crud
from jasil.backends.events_inprocess import InProcessEventBus
from jasil.events import META_REQUEST_ID, META_SCOPE, new_event
from jasil.jobs.defer import ContinueJob, DeferJob
from jasil.jobs.models import ProcessingJob
from jasil.jobs.registry import JobHandlerRegistry
from jasil.jobs.runner import JobRunner
from jasil.subscribers import best_effort

T0 = datetime(2026, 1, 1, 12, 0, 0, tzinfo=UTC)


def stored_job(db) -> ProcessingJob:
    """Re-read the job after the runner committed in a session of its own.

    The runner deliberately works in short-lived sessions, so this one has to
    end its read transaction to see those commits: MySQL defaults to REPEATABLE
    READ, where an open transaction keeps the snapshot it started with. Asserting
    on a stale snapshot is how a test passes for the wrong reason.
    """
    db.rollback()
    return db.query(ProcessingJob).one()


class FixedClock:
    def __init__(self, now: datetime = T0) -> None:
        self._now = now

    def now(self) -> datetime:
        return self._now

    def monotonic(self) -> float:
        return self._now.timestamp()

    def advance(self, seconds: float) -> None:
        self._now += timedelta(seconds=seconds)


class TestJobRunner:
    @pytest.fixture
    def registry(self):
        return JobHandlerRegistry()

    @pytest.fixture
    def clock(self):
        return FixedClock()

    @pytest.fixture
    def runner(self, registry, clock, session_factory):
        return JobRunner(
            registry=registry,
            clock=clock,
            session_factory=session_factory,
            worker_id="worker-1",
            lease_seconds=60,
            max_runtime_seconds=600,
            heartbeat_interval_seconds=15,
            batch_size=10,
            backoff_base_seconds=10,
            backoff_max_seconds=100,
        )

    def _enqueue(self, db, subscriber="s", queue="default", max_attempts=3, payload=None):
        event = new_event("activity.created", payload or {"id": 1}, source="test")
        return db.get(
            ProcessingJob,
            jobs_crud.insert_job(event, subscriber, queue=queue, max_attempts=max_attempts, now=T0, db=db),
        )

    def test_an_empty_queue_processes_nothing(self, runner):
        assert runner.run_once() == 0

    @pytest.mark.parametrize("exit_signal", [SystemExit(3), KeyboardInterrupt()])
    def test_a_handler_that_exits_is_recorded_failed_and_the_exit_goes_on(self, runner, registry, db, exit_signal):
        """The process is going down, but the job must not sit claimed and unexplained until its lease expires."""

        def leave(_event):
            raise exit_signal

        registry.register("activity.created", "s", leave)
        self._enqueue(db)

        with pytest.raises(type(exit_signal)):
            runner.run_once()

        job = stored_job(db)
        assert job.status == jobs_crud.STATUS_PENDING
        assert job.last_error.startswith(type(exit_signal).__name__)
        assert job.locked_by is None

    def test_the_jobs_waiting_behind_an_exiting_handler_go_back_to_the_queue(self, runner, registry, db):
        ran = []

        def leave(event):
            ran.append(event.event_id)
            raise SystemExit(3)

        registry.register("activity.created", "s", leave)
        self._enqueue(db)
        self._enqueue(db)

        with pytest.raises(SystemExit):
            runner.run_once()

        db.rollback()
        jobs = db.query(ProcessingJob).all()
        assert len(ran) == 1
        waiting = [job for job in jobs if job.event_id != ran[0]]
        assert [(job.status, job.locked_by, job.attempts) for job in waiting] == [(jobs_crud.STATUS_PENDING, None, 0)]

    def test_a_due_job_runs_its_handler(self, runner, registry, db):
        seen = []
        registry.register("activity.created", "s", seen.append)
        self._enqueue(db)

        processed = runner.run_once()

        assert processed == 1
        assert len(seen) == 1

    def test_the_handler_receives_the_rebuilt_envelope(self, runner, registry, db):
        seen = []
        registry.register("activity.created", "s", seen.append)
        self._enqueue(db)

        runner.run_once()

        assert seen[0].event_type == "activity.created"
        assert seen[0].payload == {"id": 1}

    def _record_context(self, registry, outcome=None):
        """Register a handler that records the audit context and correlation id it runs under."""
        seen = []

        def handler(event):
            seen.append((jasil_audit.get_context(), correlation.get_correlation_id()))
            if outcome is not None:
                raise outcome

        registry.register("activity.created", "s", handler)
        return seen

    def test_the_handler_runs_as_the_system_in_a_worker_for_its_event(self, runner, registry, db):
        seen = self._record_context(registry)
        job = self._enqueue(db)

        runner.run_once()

        assert seen[0][0] == jasil_audit.AuditContext(
            actor_type=jasil_audit.ActorType.SYSTEM, source=jasil_audit.Source.WORKER, event_id=job.event_id
        )

    def test_the_handler_context_wins_over_an_installed_audit_provider(self, runner, registry, db):
        """A provider that only knows about requests must not attribute a handler's rows to a user."""
        jasil_audit.configure_provider(lambda: jasil_audit.AuditContext(actor_type="user", actor_id="42"))
        seen = self._record_context(registry)
        job = self._enqueue(db)

        runner.run_once()

        assert seen[0][0] == jasil_audit.AuditContext(actor_type="system", source="worker", event_id=job.event_id)

    def test_a_handler_can_name_its_own_actor_on_top_of_the_runners_context(self, runner, registry, db):
        seen = []

        def handler(event):
            with jasil_audit.audit_context(actor_type="user", actor_id="42"):
                seen.append(jasil_audit.get_context())

        registry.register("activity.created", "s", handler)
        job = self._enqueue(db)

        runner.run_once()

        assert (seen[0].actor_id, seen[0].source, seen[0].event_id) == ("42", "worker", job.event_id)

    def test_the_handler_sees_the_originating_request_id_over_an_installed_provider(self, runner, registry, db):
        correlation.configure_provider(lambda: "from-the-worker-thread")
        seen = self._record_context(registry)
        event = new_event("activity.created", {"id": 1}, source="test", metadata={META_REQUEST_ID: "req-7"})
        jobs_crud.insert_job(event, "s", queue="default", max_attempts=3, now=T0, db=db)

        runner.run_once()

        assert seen[0][1] == "req-7"

    def test_the_handler_context_carries_the_scope_its_event_named(self, runner, registry, db):
        seen = self._record_context(registry)
        event = new_event("activity.created", {"id": 1}, source="test", metadata={META_SCOPE: "ws-1"})
        jobs_crud.insert_job(event, "s", queue="default", max_attempts=3, now=T0, db=db)

        runner.run_once()

        assert seen[0][0] == jasil_audit.AuditContext(
            actor_type="system", source="worker", event_id=event.event_id, scope="ws-1"
        )

    def test_a_scope_an_audit_row_could_not_store_fails_the_attempt(self, runner, registry, db):
        """Only an envelope built without new_event can carry one; the handler must not run unscoped."""
        seen = self._record_context(registry)
        event = new_event("activity.created", {"id": 1}, source="test")
        event.metadata[META_SCOPE] = "x" * 65
        job_id = jobs_crud.insert_job(event, "s", queue="default", max_attempts=3, now=T0, db=db)

        runner.run_once()

        db.expire_all()
        assert seen == []
        assert "scope is 65 characters" in db.get(ProcessingJob, job_id).last_error

    def test_a_job_without_a_request_id_runs_with_none(self, runner, registry, db):
        """A worker thread's leftover id or a request-scoped provider must not be stamped on the handler's rows."""
        correlation.set_correlation_id("leftover")
        correlation.configure_provider(lambda: "from-the-worker-thread")
        seen = self._record_context(registry)
        self._enqueue(db)

        runner.run_once()

        assert seen[0][1] is None

    @pytest.mark.parametrize(
        "outcome",
        [None, RuntimeError("handler failed"), DeferJob(T0 + timedelta(minutes=5)), ContinueJob()],
        ids=["completed", "failed", "deferred", "continued"],
    )
    def test_both_scopes_end_with_the_handler(self, runner, registry, db, outcome):
        correlation.set_correlation_id("ambient")
        seen = self._record_context(registry, outcome)
        self._enqueue(db)

        runner.run_once()

        assert seen[0][0].source == "worker"
        assert jasil_audit.get_context() == jasil_audit.AuditContext()
        assert correlation.get_correlation_id() == "ambient"

    def test_both_scopes_end_when_the_claim_was_lost(self, runner, registry, db, monkeypatch):
        correlation.set_correlation_id("ambient")
        seen = self._record_context(registry)
        self._enqueue(db)
        monkeypatch.setattr(jobs_crud, "mark_job_completed", lambda *args, **kwargs: False)

        runner.run_once()

        assert seen
        assert jasil_audit.get_context() == jasil_audit.AuditContext()
        assert correlation.get_correlation_id() == "ambient"

    def test_both_scopes_end_when_the_handler_exits(self, runner, registry, db):
        correlation.set_correlation_id("ambient")
        self._record_context(registry, SystemExit(3))
        self._enqueue(db)

        with pytest.raises(SystemExit):
            runner.run_once()

        assert jasil_audit.get_context() == jasil_audit.AuditContext()
        assert correlation.get_correlation_id() == "ambient"

    def test_the_handler_sees_the_publish_timestamp_not_the_enqueue_time(self, runner, registry, db):
        """The envelope's ``timestamp`` is when the event was first published, whenever its job was enqueued."""
        seen = []
        registry.register("activity.created", "s", seen.append)
        event = replace(new_event("activity.created", {"id": 1}, source="test"), timestamp="2025-12-31T23:59:00+00:00")
        jobs_crud.insert_job(event, "s", queue="default", max_attempts=3, now=T0, db=db)

        runner.run_once()

        assert seen[0].timestamp == "2025-12-31T23:59:00+00:00"

    def test_a_successful_run_completes_the_job(self, runner, registry, db):
        registry.register("activity.created", "s", lambda _e: None)
        self._enqueue(db)

        runner.run_once()

        assert stored_job(db).status == jobs_crud.STATUS_COMPLETED

    def test_a_failing_handler_reschedules_the_job(self, runner, registry, db):
        def _boom(_event):
            raise RuntimeError("handler failed")

        registry.register("activity.created", "s", _boom)
        self._enqueue(db)

        runner.run_once()

        assert stored_job(db).status == jobs_crud.STATUS_PENDING

    def test_a_failing_handler_dead_letters_once_attempts_are_exhausted(self, runner, registry, db):
        def _boom(_event):
            raise RuntimeError("handler failed")

        registry.register("activity.created", "s", _boom)
        self._enqueue(db, max_attempts=1)

        runner.run_once()

        assert stored_job(db).status == jobs_crud.STATUS_DEAD_LETTER

    @pytest.mark.parametrize(
        ("error", "recorded"),
        [
            (AssertionError(), "AssertionError: "),
            (KeyError("x"), "KeyError: 'x'"),
            (RuntimeError("down"), "RuntimeError: down"),
        ],
    )
    def test_the_recorded_error_names_its_type(self, runner, registry, db, error, recorded):
        """``str(AssertionError())`` is empty: a dead letter would carry no reason at all."""

        def _raise(_event):
            raise error

        registry.register("activity.created", "s", _raise)
        self._enqueue(db, max_attempts=1)

        runner.run_once()

        assert stored_job(db).last_error == recorded

    def test_a_handler_gone_between_the_claim_and_the_run_fails_rather_than_vanishing(
        self, runner, registry, db, monkeypatch
    ):
        """Only a registry reset mid-batch gets here: the job must surface, not silently succeed."""
        registry.register("activity.created", "s", lambda _event: None)
        self._enqueue(db, max_attempts=1)
        monkeypatch.setattr(registry, "get", lambda _subscriber_id: None)

        runner.run_once()

        job = stored_job(db)
        assert job.status == jobs_crud.STATUS_DEAD_LETTER
        assert "no durable handler" in job.last_error

    def test_a_job_of_an_unregistered_subscriber_stays_pending_for_a_worker_that_has_it(self, runner, registry, db):
        """A rolling deploy adds a subscriber: an old worker must leave its jobs alone, not dead-letter them."""
        seen = []
        registry.register("activity.created", "s", lambda event: seen.append(event.event_id))
        unknown = self._enqueue(db, subscriber="x", max_attempts=1)
        known = self._enqueue(db, subscriber="s")

        assert runner.run_once() == 1

        db.rollback()
        db.refresh(unknown)
        db.refresh(known)
        assert (unknown.status, unknown.attempts, unknown.last_error) == (jobs_crud.STATUS_PENDING, 0, None)
        assert known.status == jobs_crud.STATUS_COMPLETED
        assert seen == [known.event_id]

    def test_a_subscriber_registered_after_the_runner_was_built_is_claimed_on_the_next_batch(
        self, runner, registry, db
    ):
        self._enqueue(db, subscriber="late")
        assert runner.run_once() == 0

        seen = []
        registry.register("activity.created", "late", lambda event: seen.append(event.event_id))

        assert runner.run_once() == 1
        assert stored_job(db).status == jobs_crud.STATUS_COMPLETED
        assert len(seen) == 1

    def test_one_failing_job_does_not_abort_the_batch(self, runner, registry, db):
        """Each job is finalised independently; the rest of the batch must run."""
        seen = []
        registry.register("activity.created", "good", seen.append)
        registry.register("activity.created", "bad", lambda _e: (_ for _ in ()).throw(RuntimeError("boom")))
        event = new_event("activity.created", {"id": 1}, source="test")
        jobs_crud.insert_job(event, "good", max_attempts=3, now=T0, db=db)
        jobs_crud.insert_job(event, "bad", max_attempts=3, now=T0, db=db)

        processed = runner.run_once()

        assert processed == 2
        assert len(seen) == 1

    def test_a_finalization_error_does_not_abort_the_batch(self, runner, registry, db, monkeypatch, caplog):
        registry.register("activity.created", "s", lambda _event: None)
        self._enqueue(db, payload={"id": 1})
        self._enqueue(db, payload={"id": 2})
        finalized = []

        def finalize(job):
            finalized.append(job.id)
            if len(finalized) == 1:
                raise RuntimeError("database unavailable")

        monkeypatch.setattr(runner, "_run_job", finalize)

        with caplog.at_level("ERROR"):
            processed = runner.run_once()

        assert processed == 2
        assert len(finalized) == 2
        assert "Durable job could not be finalized" in caplog.text

    def test_an_unreachable_database_while_finalizing_is_a_warning_without_a_traceback(
        self, runner, registry, db, monkeypatch, caplog
    ):
        """A database that went down mid-batch is an outage the worker retries, not a defect."""
        registry.register("activity.created", "s", lambda _event: None)
        self._enqueue(db)

        def finalize(_job):
            raise PoolTimeoutError("QueuePool limit reached")

        monkeypatch.setattr(runner, "_run_job", finalize)

        with caplog.at_level("WARNING"):
            runner.run_once()

        (record,) = [r for r in caplog.records if r.getMessage().startswith("Durable job could not be finalized")]
        assert record.levelname == "WARNING"
        assert record.exc_info is None
        assert record.getMessage().endswith("; the database is unavailable")
        assert record.job_id

    def test_any_other_finalization_error_keeps_its_error_and_traceback(
        self, runner, registry, db, monkeypatch, caplog
    ):
        registry.register("activity.created", "s", lambda _event: None)
        self._enqueue(db)

        def finalize(_job):
            raise RuntimeError("bug")

        monkeypatch.setattr(runner, "_run_job", finalize)

        with caplog.at_level("WARNING"):
            runner.run_once()

        (record,) = [r for r in caplog.records if r.getMessage() == "Durable job could not be finalized"]
        assert record.levelname == "ERROR"
        assert record.exc_info is not None

    def test_lost_ownership_skips_successful_finalization(self, runner, registry, db, monkeypatch, caplog):
        registry.register("activity.created", "s", lambda _event: None)
        self._enqueue(db)
        monkeypatch.setattr(jobs_crud, "mark_job_completed", lambda *args, **kwargs: False)

        with caplog.at_level("WARNING"):
            runner.run_once()

        assert "completion skipped because claim ownership was lost" in caplog.text

    def test_lost_ownership_skips_failure_finalization(self, runner, registry, db, monkeypatch, caplog):
        def fail(_event):
            raise RuntimeError("handler failed")

        registry.register("activity.created", "s", fail)
        self._enqueue(db)
        monkeypatch.setattr(jobs_crud, "mark_job_failed", lambda *args, **kwargs: "")

        with caplog.at_level("WARNING"):
            runner.run_once()

        assert "failure skipped because claim ownership was lost" in caplog.text

    def test_the_batch_size_bounds_a_pass(self, registry, clock, session_factory, db):
        registry.register("activity.created", "s", lambda _e: None)
        for index in range(5):
            jobs_crud.insert_job(
                new_event("activity.created", {"i": index}, source="test"), "s", max_attempts=3, now=T0, db=db
            )
        runner = JobRunner(
            registry=registry,
            clock=clock,
            session_factory=session_factory,
            worker_id="w",
            lease_seconds=60,
            max_runtime_seconds=600,
            heartbeat_interval_seconds=15,
            batch_size=2,
            backoff_base_seconds=1,
            backoff_max_seconds=2,
        )

        assert runner.run_once() == 2

    def test_one_runner_consumes_multiple_named_queues_fairly(self, registry, clock, session_factory, db):
        seen = []
        registry.register("activity.created", "s", lambda event: seen.append(event.payload["id"]))
        self._enqueue(db, queue="campaign", payload={"id": 1})
        self._enqueue(db, queue="campaign", payload={"id": 2})
        self._enqueue(db, queue="intake", payload={"id": 3})
        runner = JobRunner(
            registry=registry,
            clock=clock,
            session_factory=session_factory,
            worker_id="w",
            lease_seconds=60,
            max_runtime_seconds=600,
            heartbeat_interval_seconds=15,
            batch_size=1,
            backoff_base_seconds=1,
            backoff_max_seconds=2,
        )

        assert [runner.run_once(), runner.run_once(), runner.run_once()] == [1, 1, 1]
        assert seen[1] == 3
        assert {seen[0], seen[2]} == {1, 2}

    def test_a_selective_runner_never_processes_another_queue(self, registry, clock, session_factory, db):
        seen = []
        registry.register("activity.created", "s", lambda event: seen.append(event.payload["id"]))
        self._enqueue(db, queue="campaign", payload={"id": 1})
        self._enqueue(db, queue="intake", payload={"id": 2})
        runner = JobRunner(
            registry=registry,
            clock=clock,
            session_factory=session_factory,
            worker_id="w",
            lease_seconds=60,
            max_runtime_seconds=600,
            heartbeat_interval_seconds=15,
            batch_size=10,
            backoff_base_seconds=1,
            backoff_max_seconds=2,
            queues=("campaign",),
        )

        assert runner.run_once() == 1
        assert seen == [1]
        db.rollback()
        assert db.query(ProcessingJob).filter_by(queue="intake", status=jobs_crud.STATUS_PENDING).count() == 1

    def test_a_selective_runner_adopts_only_its_subscribers_legacy_default_rows(
        self,
        registry,
        clock,
        session_factory,
        db,
    ):
        seen = []
        registry.register(
            "activity.created", "campaign-handler", lambda event: seen.append(event.payload["id"]), queue="campaign"
        )
        registry.register("activity.created", "default-handler", lambda event: seen.append(event.payload["id"]))
        self._enqueue(db, subscriber="campaign-handler", payload={"id": 1})
        self._enqueue(db, subscriber="default-handler", payload={"id": 2})
        campaign_runner = JobRunner(
            registry=registry,
            clock=clock,
            session_factory=session_factory,
            worker_id="campaign-worker",
            lease_seconds=60,
            max_runtime_seconds=600,
            heartbeat_interval_seconds=15,
            batch_size=10,
            backoff_base_seconds=1,
            backoff_max_seconds=2,
            queues=("campaign",),
        )
        default_runner = JobRunner(
            registry=registry,
            clock=clock,
            session_factory=session_factory,
            worker_id="default-worker",
            lease_seconds=60,
            max_runtime_seconds=600,
            heartbeat_interval_seconds=15,
            batch_size=10,
            backoff_base_seconds=1,
            backoff_max_seconds=2,
            queues=("default",),
        )

        assert default_runner.run_once() == 1
        assert seen == [2]
        assert campaign_runner.run_once() == 1
        assert seen == [2, 1]

    def test_a_legacy_default_row_is_retagged_to_its_subscribers_queue(self, registry, clock, session_factory, db):
        registry.register("activity.created", "campaign-handler", lambda _event: None, queue="campaign")
        self._enqueue(db, subscriber="campaign-handler")
        runner = self._selective_runner(registry, clock, session_factory, ("campaign",))

        assert runner.run_once() == 1

        assert stored_job(db).queue == "campaign"

    def test_a_subscriber_registered_after_the_runner_was_built_is_routed(self, registry, clock, session_factory, db):
        runner = self._selective_runner(registry, clock, session_factory, ("campaign",))
        assert runner.run_once() == 0  # the backfill has already run against an empty registry
        seen = []
        registry.register("activity.created", "late-handler", seen.append, queue="campaign")
        self._enqueue(db, subscriber="late-handler")

        assert runner.run_once() == 1
        assert len(seen) == 1

    def test_a_stored_queue_name_that_is_not_valid_does_not_wedge_the_runner(self, runner, registry, db, caplog):
        registry.register("activity.created", "s", lambda _event: None)
        bad = self._enqueue(db)
        db.execute(update(ProcessingJob).where(ProcessingJob.id == bad.id).values(queue="Not Valid"))
        db.commit()

        assert runner.run_once() == 1
        self._enqueue(db, payload={"id": 2})

        assert runner.run_once() == 1

    def _selective_runner(self, registry, clock, session_factory, queues):
        return JobRunner(
            registry=registry,
            clock=clock,
            session_factory=session_factory,
            worker_id="selective-worker",
            lease_seconds=60,
            max_runtime_seconds=600,
            heartbeat_interval_seconds=15,
            batch_size=10,
            backoff_base_seconds=1,
            backoff_max_seconds=2,
            queues=queues,
        )

    def test_a_selective_default_runner_leaves_an_unknown_subscriber_pending(
        self,
        registry,
        clock,
        session_factory,
        db,
    ):
        registry.register("activity.created", "campaign-handler", lambda _event: None, queue="campaign")
        self._enqueue(db, subscriber="removed-handler", max_attempts=1)
        runner = JobRunner(
            registry=registry,
            clock=clock,
            session_factory=session_factory,
            worker_id="default-worker",
            lease_seconds=60,
            max_runtime_seconds=600,
            heartbeat_interval_seconds=15,
            batch_size=10,
            backoff_base_seconds=1,
            backoff_max_seconds=2,
            queues=("default",),
        )

        assert runner.run_once() == 0
        job = stored_job(db)
        assert (job.status, job.attempts) == (jobs_crud.STATUS_PENDING, 0)

    def test_an_empty_queue_allowlist_is_refused(self, registry, clock, session_factory):
        with pytest.raises(ValueError, match="queues"):
            JobRunner(
                registry=registry,
                clock=clock,
                session_factory=session_factory,
                worker_id="w",
                lease_seconds=60,
                max_runtime_seconds=600,
                heartbeat_interval_seconds=15,
                batch_size=10,
                backoff_base_seconds=1,
                backoff_max_seconds=2,
                queues=(),
            )

    def test_reaping_requeues_an_expired_lease(self, runner, registry, clock, db):
        registry.register("activity.created", "s", lambda _e: None)
        self._enqueue(db)
        jobs_crud.claim_jobs(worker_id="other", limit=10, lease_seconds=60, now=T0, db=db)
        clock.advance(61)

        assert jobs_crud.reclaim_expired_leases(now=clock.now(), db=db) == 1

    def test_later_jobs_of_a_batch_get_a_fresh_lease_when_their_turn_comes(self, runner, registry, clock, db):
        leases = []

        def _handler(_event):
            clock.advance(50)  # each job eats most of the 60 s lease
            db.rollback()
            leases.append([j.lease_expires_at for j in db.query(ProcessingJob).filter_by(status="claimed")])

        registry.register("activity.created", "s", _handler)
        registry.register("activity.created", "t", _handler)
        self._enqueue(db, subscriber="s")
        self._enqueue(db, subscriber="t")

        assert runner.run_once() == 2

        # While the second job runs, its lease was renewed past the first job's 50 s.
        (second,) = leases[1]
        assert second.replace(tzinfo=None) == (T0 + timedelta(seconds=50 + 60)).replace(tzinfo=None)

    def test_a_job_whose_lease_was_lost_mid_batch_is_not_run_again(self, runner, registry, db):
        ran = []

        def _handler(name, other):
            def _run(_event):
                ran.append(name)
                db.rollback()  # fresh snapshot: the write below simulates another worker
                # The reaper requeued the other job and another worker took it.
                db.execute(
                    update(ProcessingJob).where(ProcessingJob.subscriber_id == other).values(locked_by="other-worker")
                )
                db.commit()

            return _run

        registry.register("activity.created", "s", _handler("s", "t"))
        registry.register("activity.created", "t", _handler("t", "s"))
        self._enqueue(db, subscriber="s")
        self._enqueue(db, subscriber="t")

        runner.run_once()

        assert len(ran) == 1

    def test_a_job_the_same_worker_reclaimed_mid_batch_is_not_run_from_the_old_snapshot(self, runner, registry, db):
        ran = []

        def _handler(name, other):
            def _run(_event):
                ran.append(name)
                db.rollback()  # fresh snapshot: the write below simulates another worker
                # Requeued and claimed again by this same worker: still held by it,
                # but a later attempt than the snapshot this batch holds.
                db.execute(
                    update(ProcessingJob)
                    .where(ProcessingJob.subscriber_id == other)
                    .values(attempts=ProcessingJob.attempts + 1)
                )
                db.commit()

            return _run

        registry.register("activity.created", "s", _handler("s", "t"))
        registry.register("activity.created", "t", _handler("t", "s"))
        self._enqueue(db, subscriber="s")
        self._enqueue(db, subscriber="t")

        runner.run_once()

        assert len(ran) == 1

    @pytest.mark.parametrize("fails", [False, True])
    def test_a_job_that_outran_its_lease_is_left_to_its_new_holder(self, runner, registry, db, caplog, fails):
        def _handler(_event):
            # The lease expired mid-run; the reaper requeued it and another worker took it.
            db.rollback()  # fresh snapshot: the write below simulates another worker
            db.execute(update(ProcessingJob).values(locked_by="other-worker"))
            db.commit()
            if fails:
                raise RuntimeError("boom")

        registry.register("activity.created", "s", _handler)
        self._enqueue(db)

        with caplog.at_level("WARNING", logger="jasil.jobs.runner"):
            runner.run_once()

        job = stored_job(db)
        assert job.status == jobs_crud.STATUS_CLAIMED
        assert job.locked_by == "other-worker"
        assert job.last_error is None
        assert "claim ownership was lost" in caplog.text

    @pytest.mark.parametrize("fails", [False, True])
    def test_a_job_the_same_worker_reclaimed_is_not_finished_by_the_earlier_run(
        self, runner, registry, db, caplog, fails
    ):
        def _handler(_event):
            # Requeued and claimed again by this same worker: the row still looks
            # held by it, but it is a later attempt.
            db.rollback()  # fresh snapshot: the write below simulates another worker
            db.execute(update(ProcessingJob).values(attempts=ProcessingJob.attempts + 1))
            db.commit()
            if fails:
                raise RuntimeError("boom")

        registry.register("activity.created", "s", _handler)
        self._enqueue(db)

        with caplog.at_level("WARNING", logger="jasil.jobs.runner"):
            runner.run_once()

        job = stored_job(db)
        assert job.status == jobs_crud.STATUS_CLAIMED
        assert job.attempts == 2
        assert job.last_error is None
        assert "claim ownership was lost" in caplog.text


class TestInProcessBus:
    def test_a_published_event_reaches_its_subscriber(self):
        bus = InProcessEventBus()
        seen = []
        bus.subscribe("activity.created", seen.append)

        bus.publish(new_event("activity.created", {}, source="test"))

        assert len(seen) == 1

    def test_an_event_with_no_subscribers_is_a_no_op(self):
        InProcessEventBus().publish(new_event("nobody.listening", {}, source="test"))

    def test_only_matching_subscribers_are_called(self):
        bus = InProcessEventBus()
        matching, other = [], []
        bus.subscribe("activity.created", matching.append)
        bus.subscribe("activity.deleted", other.append)

        bus.publish(new_event("activity.created", {}, source="test"))

        assert len(matching) == 1
        assert other == []

    def test_every_subscriber_for_a_type_is_called(self):
        bus = InProcessEventBus()
        first, second = [], []
        bus.subscribe("activity.created", first.append)
        bus.subscribe("activity.created", second.append)

        bus.publish(new_event("activity.created", {}, source="test"))

        assert len(first) == len(second) == 1

    def test_a_handler_exception_is_logged_not_raised(self, caplog):
        """Every handler has run by the time publish returns, so a raise would make a retrying producer run them twice."""
        bus = InProcessEventBus()
        bus.subscribe("activity.created", lambda _e: (_ for _ in ()).throw(RuntimeError("boom")))
        event = new_event("activity.created", {"secret": "payload-value"}, source="test")

        with caplog.at_level("ERROR"):
            bus.publish(event)

        records = [record for record in caplog.records if record.levelname == "ERROR"]
        assert len(records) == 1
        assert records[0].exc_info is not None
        assert event.event_type in records[0].getMessage()
        assert event.event_id in records[0].getMessage()
        assert "payload-value" not in caplog.text

    def test_every_handler_runs_when_one_raises(self):
        bus = InProcessEventBus()
        calls = []
        bus.subscribe("activity.created", lambda _e: calls.append("first"))
        bus.subscribe("activity.created", lambda _e: (_ for _ in ()).throw(RuntimeError("boom")))
        bus.subscribe("activity.created", lambda _e: calls.append("third"))

        bus.publish(new_event("activity.created", {}, source="test"))

        assert calls == ["first", "third"]

    def test_several_failures_are_logged_together(self, caplog):
        bus = InProcessEventBus()
        bus.subscribe("activity.created", lambda _e: (_ for _ in ()).throw(RuntimeError("one")))
        bus.subscribe("activity.created", lambda _e: (_ for _ in ()).throw(ValueError("two")))

        with caplog.at_level("ERROR"):
            bus.publish(new_event("activity.created", {}, source="test"))

        records = [record for record in caplog.records if record.levelname == "ERROR"]
        assert len(records) == 1
        assert [type(error) for error in records[0].exc_info[1].exceptions] == [RuntimeError, ValueError]

    def test_start_and_stop_are_no_ops(self):
        bus = InProcessEventBus()

        bus.start()
        bus.stop()


class TestInProcessBusRecording:
    """The ``local`` profile's observability path: dispatch is inline, so the
    trail goes published -> completed in one call and the intermediate
    ``processing`` state is never observed."""

    class RecordingRecorder:
        def __init__(self) -> None:
            self.published = []
            self.tracked = []
            self.failed = []

        def record_published(self, event):
            self.published.append(event)

        def record_queued(self, event):  # pragma: no cover - the bus never queues
            raise AssertionError("the bus must not record 'queued'")

        def track(self, event, *, worker_id, handler_name, record_processing=True):
            recorder = self

            class _Tracked:
                def __enter__(self):
                    recorder.tracked.append((worker_id, handler_name, record_processing))

                def __exit__(self, exc_type, exc, traceback):
                    if exc is not None:
                        recorder.failed.append(event.event_id)
                    return False

            return _Tracked()

    @pytest.fixture
    def recorder(self):
        return self.RecordingRecorder()

    @pytest.fixture
    def bus(self, recorder):
        return InProcessEventBus(recorder=recorder)

    def test_the_publication_is_recorded(self, bus, recorder):
        event = new_event("activity.created", {}, source="test")

        bus.publish(event)

        assert recorder.published == [event]

    def test_the_processing_row_is_skipped(self, bus, recorder):
        """Inline dispatch never observes it, so writing it is a wasted round-trip."""
        bus.publish(new_event("activity.created", {}, source="test"))

        assert recorder.tracked[0][2] is False

    def test_the_handler_names_are_recorded(self, bus, recorder):
        def render_invoice(_event):
            pass

        def send_receipt(_event):
            pass

        bus.subscribe("activity.created", render_invoice)
        bus.subscribe("activity.created", send_receipt)

        bus.publish(new_event("activity.created", {}, source="test"))

        assert recorder.tracked[0][1] == "render_invoice,send_receipt"

    def test_no_subscribers_means_no_handler_name(self, bus, recorder):
        bus.publish(new_event("activity.created", {}, source="test"))

        assert recorder.tracked[0][1] is None

    def test_the_subscribers_still_run(self, bus):
        seen = []
        bus.subscribe("activity.created", seen.append)

        bus.publish(new_event("activity.created", {}, source="test"))

        assert len(seen) == 1

    def test_a_failure_is_recorded_and_publish_returns(self, bus, recorder):
        event = new_event("activity.created", {}, source="test")
        bus.subscribe("activity.created", lambda _e: (_ for _ in ()).throw(RuntimeError("boom")))

        bus.publish(event)

        assert recorder.failed == [event.event_id]


class TestBestEffortSubscriber:
    def test_it_passes_the_event_through(self):
        seen = []

        best_effort(seen.append)(new_event("activity.created", {}, source="test"))

        assert len(seen) == 1

    def test_a_handler_exception_is_swallowed(self):
        """A failing side effect must never fail the request that triggered it."""

        def _boom(_event):
            raise RuntimeError("subscriber exploded")

        best_effort(_boom)(new_event("activity.created", {}, source="test"))

    def test_the_failure_is_logged_with_correlation_context(self, caplog):
        """The whole metadata dict is logged: which keys matter is host-defined,
        so the library must not pick favourites."""

        def _boom(_event):
            raise RuntimeError("subscriber exploded")

        event = new_event(
            "order.created",
            {},
            source="test",
            metadata={"request_id": "req-1", "tenant_id": 42},
        )

        with caplog.at_level("ERROR"):
            best_effort(_boom)(event)

        record = caplog.records[-1]
        assert record.event_type == "order.created"
        assert record.event_metadata == {"request_id": "req-1", "tenant_id": 42}

    def test_the_subscriber_name_is_logged(self, caplog):
        """It is what identifies which subscriber failed."""

        def my_handler(_event):
            raise RuntimeError("boom")

        with caplog.at_level("ERROR"):
            best_effort(my_handler)(new_event("order.created", {}, source="test"))

        assert caplog.records[-1].subscriber == "my_handler"

    def test_it_preserves_the_wrapped_handler_name(self):
        """The name is what identifies the subscriber in logs."""

        def my_handler(_event) -> None:
            pass

        assert best_effort(my_handler).__name__ == "my_handler"
