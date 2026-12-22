"""The operator-facing facade in front of the two CRUD modules.

What is under test is not the aggregation itself (:mod:`tests.test_jobs` and
:mod:`tests.test_event_log` cover that) but the two properties the facade exists
to provide: it is importable from anywhere in a host's import graph, and it never
commits a session the caller handed it: the reads are handed none, and the replay
leaves its write in the caller's transaction.
"""

import base64
import inspect
import json
import threading
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import event as sqlalchemy_event
from sqlalchemy import select, update
from sqlalchemy.exc import OperationalError

import jasil.admin as jasil_admin
import jasil.audit as jasil_audit
import jasil.container as container
import jasil.event_log.crud as event_log_crud
import jasil.jobs.crud as jobs_crud
import jasil.runtime as platform_runtime
import jasil.settings as settings
import jasil.testing as jasil_testing
from jasil.audit.models import AuditLog
from jasil.events import new_event
from jasil.jobs.models import JobAttempt, JobWorker, ProcessingJob

SUBSCRIBER = "invoice.render"


def _opaque_worker_cursor(value: object) -> str:
    payload = json.dumps(value, separators=(",", ":")).encode()
    return base64.urlsafe_b64encode(payload).decode().rstrip("=")


@pytest.fixture
def platform(tmp_path, session_factory, monkeypatch):
    """A real local-profile platform, published process-wide for this test only."""
    built = container.build_platform(settings.JasilSettings(data_dir=str(tmp_path)))
    monkeypatch.setattr(platform_runtime, "_active_platform", built)
    return built


@pytest.fixture
def now(platform):
    return platform.clock.now()


def _dead_letter_job(db, now) -> str:
    """Drive a job to ``dead_letter`` through the real state machine.

    The claim happens a second after the enqueue, as a polling worker's would.
    Claiming at the *same* instant is not a case that occurs in practice, and it
    is unreproducible on MySQL, whose DATETIME rounds to the nearest second and
    so can place ``available_at`` fractionally in the future.
    """
    event = new_event("order.created", {"order_id": 1}, source="api:create_order", now=now)
    job = db.get(ProcessingJob, jobs_crud.insert_job(event, SUBSCRIBER, max_attempts=1, now=now, db=db))
    claimed_at = now + timedelta(seconds=1)
    claimed = jobs_crud.claim_jobs(worker_id="worker-1", limit=10, lease_seconds=60, now=claimed_at, db=db)[0]
    jobs_crud.mark_job_failed(
        job.id,
        "boom",
        worker_id="worker-1",
        attempt=claimed.attempts,
        base_seconds=1,
        max_seconds=1,
        now=claimed_at,
        db=db,
    )
    return job.id


class TestJobsSummary:
    def test_it_reports_a_seeded_job(self, platform, db, now):
        _dead_letter_job(db, now)

        summary = jasil_admin.get_jobs_summary()

        assert summary.total_jobs == 1
        assert summary.dead_letter == 1
        assert summary.recent_dead_letter[0].subscriber_id == SUBSCRIBER

    def test_the_window_is_configurable(self, platform, db):
        assert jasil_admin.get_jobs_summary(hours=6).window_hours == 6

    def test_the_dead_letter_limit_is_configurable(self, platform, db, now):
        _dead_letter_job(db, now)

        assert jasil_admin.get_jobs_summary(dead_letter_limit=0).recent_dead_letter == []

    def test_an_empty_database_summarizes_to_zero(self, platform, db):
        assert jasil_admin.get_jobs_summary().total_jobs == 0

    def test_it_reports_queue_counts(self, platform, db, now):
        jobs_crud.insert_job(
            new_event("order.created", {"order_id": 1}, source="api:create_order"),
            SUBSCRIBER,
            queue="campaign",
            max_attempts=3,
            now=now,
            db=db,
        )

        queue = jasil_admin.get_jobs_summary().by_queue[0]

        assert queue.queue == "campaign"
        assert queue.pending == 1
        assert queue.total == 1

    def test_it_reports_backlog_older_than_the_count_window(self, platform, db, now):
        jobs_crud.insert_job(
            new_event("order.created", {"order_id": 1}, source="api:create_order"),
            SUBSCRIBER,
            queue="campaign",
            max_attempts=3,
            now=now - timedelta(days=2),
            db=db,
        )

        queue = jasil_admin.get_jobs_summary(hours=24).by_queue[0]

        assert queue.queue == "campaign"
        assert queue.total == 0
        assert queue.oldest_pending_seconds is not None
        assert queue.oldest_pending_seconds >= timedelta(days=2, seconds=-1).total_seconds()


class TestWorkersSummary:
    def test_it_derives_running_stale_and_stopped(self, platform, db, now):
        db.add_all(
            [
                JobWorker(instance_id="running", started_at=now, last_heartbeat_at=now),
                JobWorker(
                    instance_id="stale",
                    started_at=now - timedelta(hours=2),
                    last_heartbeat_at=now - timedelta(hours=1),
                ),
                JobWorker(
                    instance_id="stopped",
                    started_at=now - timedelta(hours=2),
                    last_heartbeat_at=now,
                    stopped_at=now,
                    queues=["maintenance"],
                    role="maintenance",
                    label="nightly",
                    worker_metadata={"zone": "a"},
                ),
            ]
        )
        db.commit()

        summary = jasil_admin.get_workers_summary(stale_after_seconds=60)

        assert (summary.running, summary.stale, summary.stopped) == (1, 1, 1)
        stopped = next(worker for worker in summary.workers if worker.instance_id == "stopped")
        assert stopped.queues == ["maintenance"]
        assert stopped.metadata == {"zone": "a"}

    @pytest.mark.parametrize("stale_after", [0, -1, float("nan"), float("inf"), 1e30])
    def test_an_unusable_stale_threshold_is_refused(self, platform, db, stale_after):
        with pytest.raises(ValueError, match="stale_after_seconds must be greater than zero and at most"):
            jasil_admin.get_workers_summary(stale_after_seconds=stale_after)

    def test_an_empty_registry_summarizes_to_zero(self, platform, db):
        assert jasil_admin.get_workers_summary().total_workers == 0

    def test_the_default_stale_threshold_is_three_heartbeat_intervals(self, platform, db):
        settings.configure(settings.JasilSettings(jobs=settings.JobSettings(heartbeat_interval_seconds=7)))

        assert jasil_admin.get_workers_summary().stale_after_seconds == 21

    def test_status_uses_the_platform_clock(self, platform, db):
        now = platform.clock.now()
        db.add(JobWorker(instance_id="worker-1", started_at=now, last_heartbeat_at=now))
        db.commit()

        worker = jasil_admin.get_workers_summary(stale_after_seconds=60).workers[0]

        assert worker.status == "running"

    def test_active_claims_are_derived_from_jobs_not_a_stale_heartbeat_snapshot(self, platform, db, now):
        db.add(
            JobWorker(
                instance_id="worker-1",
                started_at=now,
                last_heartbeat_at=now,
            )
        )
        db.commit()

        worker = jasil_admin.get_workers_summary().workers[0]

        assert worker.active_claimed_jobs == 0

    def test_workers_are_cursor_paginated_with_global_totals(self, platform, db, now):
        db.add_all(
            [
                JobWorker(instance_id=instance_id, started_at=now, last_heartbeat_at=now)
                for instance_id in ("worker-a", "worker-b", "worker-c")
            ]
        )
        db.commit()

        first = jasil_admin.get_workers_summary(limit=2)
        second = jasil_admin.get_workers_summary(limit=2, cursor=first.next_cursor)

        assert first.total_workers == second.total_workers == 3
        assert first.running == second.running == 3
        assert [worker.instance_id for worker in first.workers] == ["worker-c", "worker-b"]
        assert [worker.instance_id for worker in second.workers] == ["worker-a"]
        assert first.next_cursor is not None
        assert second.next_cursor is None

    @pytest.mark.parametrize("limit", [0, 501, True])
    def test_worker_page_size_is_bounded(self, platform, limit):
        with pytest.raises(ValueError, match="limit"):
            jasil_admin.get_workers_summary(limit=limit)

    @pytest.mark.parametrize("stale_after_seconds", [0, -1])
    def test_the_stale_threshold_must_be_positive(self, platform, stale_after_seconds):
        with pytest.raises(ValueError, match="stale_after_seconds"):
            jasil_admin.get_workers_summary(stale_after_seconds=stale_after_seconds)

    @pytest.mark.parametrize(
        "cursor",
        [
            "",
            "not-a-cursor",
            _opaque_worker_cursor({"started_at": "2026-01-01T00:00:00+00:00"}),
            _opaque_worker_cursor(["2026-01-01T00:00:00", "worker-1"]),
            _opaque_worker_cursor(["2026-01-01T00:00:00+00:00", ""]),
        ],
    )
    def test_an_invalid_worker_cursor_is_refused(self, platform, cursor):
        with pytest.raises(ValueError, match="cursor"):
            jasil_admin.get_workers_summary(cursor=cursor)


class TestGetWorker:
    """One worker reads exactly as the summary lists it."""

    @pytest.fixture(autouse=True)
    def clock(self, tmp_path, session_factory):
        clock = jasil_testing.FixedClock()
        jasil_testing.install_test_platform(tmp_path, clock=clock)
        return clock

    @pytest.fixture
    def workers(self, db, clock):
        now = clock.now()
        for name, beat_age, stopped in (("running", 5, False), ("stale", 3600, False), ("stopped", 3600, True)):
            at = now - timedelta(seconds=beat_age)
            db.add(
                JobWorker(
                    instance_id=name,
                    started_at=now - timedelta(hours=3),
                    last_heartbeat_at=at,
                    stopped_at=at if stopped else None,
                    queues=["mail"],
                    role="mailer",
                    label=f"{name}-1",
                    worker_metadata={"zone": "a"},
                )
            )
            for index, (outcome, hours_ago) in enumerate((("completed", 1), ("failed", 2), ("completed", 30))):
                finished_at = now - timedelta(hours=hours_ago)
                db.add(
                    JobAttempt(
                        id=f"{name}-{index}",
                        job_id=f"job-{name}-{index}",
                        event_id="event-1",
                        event_type="order.created",
                        subscriber_id=SUBSCRIBER,
                        queue="mail",
                        attempt=1,
                        worker_id=name,
                        claimed_at=finished_at,
                        finished_at=finished_at,
                        outcome=outcome,
                    )
                )
            event = new_event("order.created", {}, source="test", now=now)
            jobs_crud.insert_job(event, SUBSCRIBER, max_attempts=1, now=now, db=db)
            jobs_crud.claim_jobs(worker_id=name, limit=1, lease_seconds=60, now=now, db=db, record_attempts=False)
        db.commit()

    @pytest.mark.parametrize("name", ["running", "stale", "stopped"])
    @pytest.mark.parametrize("arguments", [{}, {"hours": 48}, {"stale_after_seconds": 1}])
    def test_it_equals_the_workers_entry_in_the_summary(self, workers, name, arguments):
        listed = {worker.instance_id: worker for worker in jasil_admin.get_workers_summary(**arguments).workers}

        assert jasil_admin.get_worker(name, **arguments) == listed[name]

    def test_it_reports_the_status_claims_and_windowed_counts(self, workers):
        found = {name: jasil_admin.get_worker(name) for name in ("running", "stale", "stopped")}

        assert {name: worker.status for name, worker in found.items()} == {
            "running": "running",
            "stale": "stale",
            "stopped": "stopped",
        }
        assert {(worker.active_claimed_jobs, worker.completed, worker.failed) for worker in found.values()} == {
            (1, 1, 1)
        }

    def test_an_unknown_worker_is_none(self, workers):
        assert jasil_admin.get_worker("nope") is None

    def test_the_counts_are_none_when_attempts_are_not_recorded(self, workers, tmp_path, clock):
        jasil_testing.install_test_platform(
            tmp_path, clock=clock, settings=settings.JasilSettings(jobs=settings.JobSettings(record_attempts=False))
        )

        worker = jasil_admin.get_worker("running")

        assert (worker.completed, worker.failed, worker.last_finished_at) == (None, None, None)

    @pytest.mark.parametrize("stale_after_seconds", [0, -1, float("nan"), float("inf")])
    def test_an_unusable_stale_threshold_is_refused(self, stale_after_seconds):
        with pytest.raises(ValueError, match="stale_after_seconds"):
            jasil_admin.get_worker("nope", stale_after_seconds=stale_after_seconds)

    @pytest.mark.parametrize("hours", [0, 8785])
    def test_a_window_out_of_range_is_refused(self, hours):
        with pytest.raises(ValueError, match="hours"):
            jasil_admin.get_worker("nope", hours=hours)


class TestTheWindowEndsAtThePlatformClock:
    """A platform clock two days ahead puts what was written just now outside a one-day window."""

    @pytest.fixture
    def ahead(self, tmp_path, session_factory):
        return jasil_testing.install_test_platform(
            tmp_path, clock=jasil_testing.FixedClock(moment=datetime.now(UTC) + timedelta(days=2))
        )

    def test_for_jobs(self, ahead, db):
        event = new_event("order.created", {}, source="api:create_order")
        jobs_crud.insert_job(event, SUBSCRIBER, max_attempts=1, now=datetime.now(UTC), db=db)

        assert jasil_admin.get_jobs_summary(hours=24).total_jobs == 0

    def test_for_the_event_log(self, ahead, db):
        event_log_crud.record_published(
            new_event("order.created", {}, source="api:create_order"), db, now=datetime.now(UTC)
        )

        assert jasil_admin.get_event_log_summary(hours=24).total_events == 0


class TestTheSummariesRefuseUnboundedArguments:
    """An unbounded window or limit reads every retained row, or overflows ``timedelta``."""

    @pytest.mark.parametrize("hours", [0, -1, 24 * 366 + 1, 10**12, True, 1.5])
    @pytest.mark.parametrize(
        "summary", [jasil_admin.get_jobs_summary, jasil_admin.get_event_log_summary, jasil_admin.get_workers_summary]
    )
    def test_the_window(self, platform, summary, hours):
        with pytest.raises(ValueError, match="hours"):
            summary(hours=hours)

    @pytest.mark.parametrize("limit", [-1, 501, True])
    @pytest.mark.parametrize(
        ("summary", "name"),
        [(jasil_admin.get_jobs_summary, "dead_letter_limit"), (jasil_admin.get_event_log_summary, "failure_limit")],
    )
    def test_the_list_limits(self, platform, summary, name, limit):
        with pytest.raises(ValueError, match=name):
            summary(**{name: limit})

    def test_the_bounds_themselves_are_accepted(self, platform, db):
        assert jasil_admin.get_jobs_summary(hours=24 * 366, dead_letter_limit=500).window_hours == 24 * 366
        assert jasil_admin.get_event_log_summary(hours=1, failure_limit=0).recent_failures == []


class TestEventLogSummary:
    def test_it_reports_a_recorded_event(self, platform, db):
        event_log_crud.record_published(
            new_event("order.created", {}, source="api:create_order"), db, now=datetime.now(UTC)
        )

        summary = jasil_admin.get_event_log_summary()

        assert summary.total_events == 1
        assert summary.by_type[0].event_type == "order.created"

    def test_the_window_is_configurable(self, platform, db):
        assert jasil_admin.get_event_log_summary(hours=6).window_hours == 6

    def test_the_failure_limit_is_configurable(self, platform, db):
        event = new_event("order.created", {}, source="api:create_order")
        event_log_crud.record_published(event, db, now=datetime.now(UTC))
        event_log_crud.mark_failed(event, "h", "boom", 5, db, now=datetime.now(UTC))

        assert jasil_admin.get_event_log_summary(failure_limit=0).recent_failures == []


class TestReplay:
    def test_a_dead_letter_job_is_requeued(self, platform, db, now):
        job_id = _dead_letter_job(db, now)

        result = jasil_admin.replay_dead_letter_job(job_id)

        assert (result.replayed, result.subscriber_id, result.event_type) == (True, SUBSCRIBER, "order.created")
        db.rollback()  # the facade committed on its own session, not this one
        assert db.get(ProcessingJob, job_id).status == jobs_crud.STATUS_PENDING

    def test_replaying_a_job_that_is_not_dead_lettered_reports_false(self, platform, db, now):
        job_id = _dead_letter_job(db, now)
        jasil_admin.replay_dead_letter_job(job_id)

        result = jasil_admin.replay_dead_letter_job(job_id)

        assert (result.replayed, result.subscriber_id, result.event_type) == (False, None, None)

    def test_an_unknown_job_reports_false(self, platform, db):
        assert jasil_admin.replay_dead_letter_job("nope").replayed is False


class TestReplayInTheCallersSession:
    """Given ``db``, the replay joins the caller's transaction as ``stage`` does: it commits or rolls back with it."""

    T0 = datetime(2026, 3, 1, 12, tzinfo=UTC)

    @pytest.fixture
    def admin_action(self, audit_env):
        return jasil_audit.get_catalog().register(
            jasil_audit.AuditAction(
                id="ops.job.replay",
                category=jasil_audit.Category.ADMIN,
                severity=jasil_audit.Severity.MEDIUM,
                description_key="audit.ops.job.replay",
                description_default="A dead-lettered job was replayed",
            )
        )

    def test_a_rollback_leaves_the_job_dead_lettered(self, db):
        job_id = _dead_letter_job(db, self.T0)

        assert jasil_admin.replay_dead_letter_job(job_id, db=db, now=self.T0).replayed is True

        db.rollback()
        assert db.get(ProcessingJob, job_id).status == jobs_crud.STATUS_DEAD_LETTER

    def test_the_callers_commit_makes_the_replay_and_its_audit_row_durable(
        self, audit_env, admin_action, db, session_factory
    ):
        audit_env.configure(app_name="ops-console")
        job_id = _dead_letter_job(db, audit_env.clock.now())

        result = jasil_admin.replay_dead_letter_job(job_id, db=db)
        with jasil_audit.audit_context(actor_type=jasil_audit.ActorType.USER, actor_id="operator-1"):
            jasil_audit.stage(db, admin_action, target_type="processing_job", target_id=job_id)
        db.commit()

        assert (result.replayed, result.subscriber_id, result.event_type) == (True, SUBSCRIBER, "order.created")
        with session_factory() as other:
            assert other.get(ProcessingJob, job_id).status == jobs_crud.STATUS_PENDING
            row = other.scalars(select(AuditLog)).one()
        assert (row.action_id, row.target_id, row.app_name) == ("ops.job.replay", job_id, "ops-console")

    def test_replaying_twice_reports_false_the_second_time(self, db):
        job_id = _dead_letter_job(db, self.T0)

        assert jasil_admin.replay_dead_letter_job(job_id, db=db, now=self.T0).replayed is True
        second = jasil_admin.replay_dead_letter_job(job_id, db=db, now=self.T0)

        assert (second.replayed, second.subscriber_id, second.event_type) == (False, None, None)

    def test_a_job_that_is_not_dead_lettered_reports_false(self, db):
        event = new_event("order.created", {"order_id": 1}, source="api:create_order", now=self.T0)
        job_id = jobs_crud.insert_job(event, SUBSCRIBER, max_attempts=1, now=self.T0, db=db)

        assert jasil_admin.replay_dead_letter_job(job_id, db=db, now=self.T0).replayed is False
        assert db.get(ProcessingJob, job_id).status == jobs_crud.STATUS_PENDING

    def test_no_platform_is_needed_when_now_is_given(self, db):
        job_id = _dead_letter_job(db, self.T0)
        assert not platform_runtime.is_platform_active()

        assert jasil_admin.replay_dead_letter_job(job_id, db=db, now=self.T0).replayed is True


class TestBulkReplay:
    T0 = datetime(2026, 3, 1, 12, tzinfo=UTC)
    DEAD = jasil_admin.JobFilters()

    @pytest.fixture(autouse=True)
    def clock(self, tmp_path, session_factory):
        clock = jasil_testing.FixedClock(moment=self.T0)
        jasil_testing.install_test_platform(tmp_path, clock=clock)
        return clock

    def _job(self, db, job_id, *, minutes_ago=1, status=jobs_crud.STATUS_DEAD_LETTER, **overrides) -> None:
        at = self.T0 - timedelta(minutes=minutes_ago)
        values = {
            "id": job_id,
            "event_id": job_id,
            "event_type": "order.created",
            "subscriber_id": SUBSCRIBER,
            "queue": "default",
            "source": "test",
            "payload": {},
            "status": status,
            "attempts": 3,
            "max_attempts": 3,
            "available_at": at,
            "created_at": at,
            "updated_at": at,
        }
        db.add(ProcessingJob(**values | overrides))
        db.commit()

    def _pending(self, session_factory) -> set[str]:
        with session_factory() as other:
            return set(other.scalars(select(ProcessingJob.id).where(ProcessingJob.status == jobs_crud.STATUS_PENDING)))

    @pytest.mark.parametrize(
        ("filters", "expected"),
        [
            ({}, {"a", "b", "c"}),
            ({"statuses": ["dead_letter"]}, {"a", "b", "c"}),
            ({"subscriber_ids": ["mail"]}, {"b"}),
            ({"queues": ["bulk"]}, {"b", "c"}),
            ({"event_types": ["user.created"]}, {"c"}),
            ({"queues": ["bulk"], "event_types": ["order.created"]}, {"b"}),
            ({"queues": []}, set()),
            ({"from_ts": T0 - timedelta(minutes=2), "to_ts": T0 - timedelta(minutes=2)}, {"b"}),
            ({"from_ts": T0 - timedelta(days=3)}, {"a", "b", "c", "old"}),
        ],
    )
    def test_it_requeues_what_the_listing_shows_and_nothing_else(self, db, session_factory, filters, expected):
        self._job(db, "a", minutes_ago=3)
        self._job(db, "b", minutes_ago=2, subscriber_id="mail", queue="bulk")
        self._job(db, "c", minutes_ago=1, event_type="user.created", queue="bulk")
        self._job(db, "old", minutes_ago=2 * 24 * 60)
        listed = {job.id for job in jasil_admin.list_jobs(jasil_admin.JobFilters(**filters)).jobs}

        result = jasil_admin.replay_dead_letter_jobs(jasil_admin.JobFilters(**filters))

        assert listed == expected
        assert self._pending(session_factory) == expected
        assert result.replayed == len(expected)

    def test_jobs_in_any_other_status_are_untouched(self, db, session_factory):
        for status in ("pending", "claimed", "completed"):
            self._job(db, status, status=status)

        assert jasil_admin.replay_dead_letter_jobs(self.DEAD).replayed == 0

        with session_factory() as other:
            rows = other.execute(select(ProcessingJob.id, ProcessingJob.status, ProcessingJob.attempts)).all()
        assert {tuple(row) for row in rows} == {(status, status, 3) for status in ("pending", "claimed", "completed")}

    def test_it_takes_the_oldest_first_up_to_the_limit(self, db, session_factory):
        for minutes in (1, 4, 2, 3):
            self._job(db, f"m{minutes}", minutes_ago=minutes)

        assert jasil_admin.replay_dead_letter_jobs(self.DEAD, limit=3).replayed == 3
        assert self._pending(session_factory) == {"m4", "m3", "m2"}
        assert jasil_admin.replay_dead_letter_jobs(self.DEAD, limit=3).replayed == 1
        assert jasil_admin.replay_dead_letter_jobs(self.DEAD, limit=3).replayed == 0

    @pytest.mark.parametrize("statuses", [[], ["pending"], ["dead_letter", "pending"], ["completed"]])
    def test_any_other_status_is_refused(self, db, session_factory, statuses):
        self._job(db, "a")

        with pytest.raises(ValueError, match="dead_letter"):
            jasil_admin.replay_dead_letter_jobs(jasil_admin.JobFilters(statuses=statuses))

        assert self._pending(session_factory) == set()

    @pytest.mark.parametrize("limit", [0, 501, True])
    def test_a_limit_out_of_range_is_refused(self, limit):
        with pytest.raises(ValueError, match="limit"):
            jasil_admin.replay_dead_letter_jobs(self.DEAD, limit=limit)

    def test_the_filters_are_required(self):
        with pytest.raises(TypeError):
            jasil_admin.replay_dead_letter_jobs()

    def test_every_column_ends_as_a_single_replay_leaves_it(self, db, session_factory):
        used = {
            "deferrals": 1,
            "continuations": 1,
            "budget_offset": 1,
            "outage_deferrals": 1,
            "outage_since": self.T0,
            "last_error": "boom",
            "locked_by": "w",
            "locked_at": self.T0,
            "lease_expires_at": self.T0,
            "completed_at": self.T0,
            "dead_letter_notified_at": self.T0,
            "dead_letter_notify_after": self.T0,
            "dead_letter_attempts": 2,
            "dead_letter_callback_error": "boom",
        }
        self._job(db, "single", **used)
        jasil_admin.replay_dead_letter_job("single")
        self._job(db, "bulk", **used)

        assert jasil_admin.replay_dead_letter_jobs(self.DEAD).replayed == 1

        with session_factory() as other:
            single, bulk = (
                {
                    column.key: getattr(other.get(ProcessingJob, name), column.key)
                    for column in ProcessingJob.__table__.columns
                    if column.key not in ("id", "event_id")
                }
                for name in ("single", "bulk")
            )
        assert bulk == single
        assert (bulk["status"], bulk["attempts"], bulk["last_error"]) == ("pending", 0, None)

    def test_with_a_session_a_rollback_undoes_every_replay(self, db, session_factory):
        self._job(db, "a")
        self._job(db, "b")

        assert jasil_admin.replay_dead_letter_jobs(self.DEAD, db=db).replayed == 2

        db.rollback()
        assert self._pending(session_factory) == set()

    def test_with_a_session_one_commit_keeps_the_replay_and_its_audit_row(self, audit_env, db, session_factory):
        action = jasil_audit.get_catalog().register(
            jasil_audit.AuditAction(
                id="ops.jobs.replay",
                category=jasil_audit.Category.ADMIN,
                severity=jasil_audit.Severity.MEDIUM,
                description_key="audit.ops.jobs.replay",
                description_default="Dead-lettered jobs were replayed",
            )
        )
        self._job(db, "a")
        self._job(db, "b")

        assert jasil_admin.replay_dead_letter_jobs(self.DEAD, db=db, now=self.T0).replayed == 2
        jasil_audit.stage(db, action, target_type="processing_job")
        db.commit()

        assert self._pending(session_factory) == {"a", "b"}
        with session_factory() as other:
            assert other.scalars(select(AuditLog)).one().action_id == "ops.jobs.replay"

    def test_now_sets_the_availability_and_the_default_range_without_a_platform(self, db):
        self._job(db, "a")
        platform_runtime.reset()

        assert jasil_admin.replay_dead_letter_jobs(self.DEAD, db=db, now=self.T0 + timedelta(days=2)).replayed == 0
        assert jasil_admin.replay_dead_letter_jobs(self.DEAD, db=db, now=self.T0).replayed == 1
        assert db.get(ProcessingJob, "a").available_at.replace(tzinfo=UTC) == self.T0

    @pytest.mark.parametrize("dead_at", [T0 - timedelta(minutes=1), None])
    def test_a_job_dead_lettered_again_after_it_was_selected_is_left_alone(
        self, db, db_engine, session_factory, dead_at
    ):
        """Another replay and another failure in between make it a new dead letter, which nobody selected."""
        self._job(db, "again", completed_at=dead_at)
        self._job(db, "same", completed_at=dead_at)
        jobs = ProcessingJob.__table__
        done = []

        def fail_it_again_before_the_replay(connection, _cursor, statement, *_rest) -> None:
            if statement.startswith("UPDATE") and not done:
                done.append(True)
                connection.execute(update(jobs).where(jobs.c.id == "again").values(completed_at=self.T0))

        sqlalchemy_event.listen(db_engine, "before_cursor_execute", fail_it_again_before_the_replay)
        try:
            result = jasil_admin.replay_dead_letter_jobs(self.DEAD)
        finally:
            sqlalchemy_event.remove(db_engine, "before_cursor_execute", fail_it_again_before_the_replay)

        assert done
        assert result.replayed == 1
        assert self._pending(session_factory) == {"same"}

    def test_two_calls_at_once_count_each_job_once(self, db, db_engine, session_factory):
        """Both select the same batch before either writes; the ``UPDATE`` decides who requeued each job."""
        if db_engine.dialect.name == "sqlite":
            pytest.skip("SQLite has a single writer; needs a real PostgreSQL, MySQL or MariaDB")
        for index in range(8):
            self._job(db, f"job-{index}", minutes_ago=index)
        both_selected = threading.Barrier(2, timeout=30)
        waited = threading.local()

        def wait_before_the_first_update(_connection, _cursor, statement, *_rest) -> None:
            if statement.startswith("UPDATE") and not hasattr(waited, "done"):
                waited.done = True
                both_selected.wait()

        sqlalchemy_event.listen(db_engine, "before_cursor_execute", wait_before_the_first_update)
        try:
            with ThreadPoolExecutor(max_workers=2) as executor:
                calls = [executor.submit(jasil_admin.replay_dead_letter_jobs, self.DEAD, limit=5) for _ in range(2)]
                counts = [call.result(timeout=60).replayed for call in calls]
        finally:
            sqlalchemy_event.remove(db_engine, "before_cursor_execute", wait_before_the_first_update)

        assert max(counts) == 5
        assert sum(counts) == len(self._pending(session_factory))


class TestBulkReplayWriteConflict:
    """MariaDB 11.8+ refuses a write to a row changed since it was read, and rolls the transaction back."""

    @pytest.fixture
    def refuse(self, tmp_path, session_factory, monkeypatch):
        """Make the first ``times`` replays fail with a MySQL server error, and count the attempts."""
        jasil_testing.install_test_platform(tmp_path)
        real = jobs_crud.replay_dead_letter_jobs
        attempts = []

        def install(times, *, code=1020):
            def replay(*args, **kwargs):
                attempts.append(kwargs["db"])
                if len(attempts) <= times:
                    raise OperationalError("UPDATE", {}, Exception(code, "refused"))
                return real(*args, **kwargs)

            monkeypatch.setattr(jobs_crud, "replay_dead_letter_jobs", replay)
            return attempts

        return install

    def test_on_its_own_session_it_starts_over_once_on_a_new_one(self, refuse, db):
        attempts = refuse(1)

        assert jasil_admin.replay_dead_letter_jobs(jasil_admin.JobFilters()).replayed == 0
        assert len(attempts) == 2
        assert attempts[0] is not attempts[1]

    def test_a_second_conflict_is_raised(self, refuse, db):
        attempts = refuse(2)

        with pytest.raises(OperationalError):
            jasil_admin.replay_dead_letter_jobs(jasil_admin.JobFilters())
        assert len(attempts) == 2

    def test_any_other_database_error_is_raised_at_once(self, refuse, db):
        attempts = refuse(1, code=1205)

        with pytest.raises(OperationalError):
            jasil_admin.replay_dead_letter_jobs(jasil_admin.JobFilters())
        assert len(attempts) == 1

    def test_in_the_callers_transaction_it_is_never_repeated(self, refuse, db):
        attempts = refuse(1)

        with pytest.raises(OperationalError):
            jasil_admin.replay_dead_letter_jobs(jasil_admin.JobFilters(), db=db)
        assert len(attempts) == 1


class TestItOwnsItsSessions:
    """The reason this facade exists rather than a re-export of the CRUD modules.

    Every function in :mod:`jasil.jobs.crud` and :mod:`jasil.event_log.crud`
    takes a session and commits it. A host wiring an admin route would naturally
    pass the one its request already holds, and so have JASIL commit work it
    never meant to commit. No read accepts a session, so that mistake is not
    available to make; the replays accept one only to leave their write uncommitted
    in it (:class:`TestReplayInTheCallersSession`, :class:`TestBulkReplay`).
    """

    @pytest.mark.parametrize(
        "function",
        [
            jasil_admin.get_jobs_summary,
            jasil_admin.get_event_log_summary,
            jasil_admin.get_workers_summary,
            jasil_admin.get_worker,
        ],
    )
    def test_no_read_accepts_a_session(self, function):
        assert "db" not in inspect.signature(function).parameters

    def test_every_entry_point_works_with_no_session_open(self, platform, session_factory, now):
        with session_factory() as seed:
            job_id = _dead_letter_job(seed, now)

        assert jasil_admin.get_jobs_summary().dead_letter == 1
        assert jasil_admin.get_event_log_summary() is not None
        assert jasil_admin.get_workers_summary() is not None
        assert jasil_admin.replay_dead_letter_job(job_id).replayed is True


class TestSchemasAreReExported:
    """A host types its routes from here, not from an internal module."""

    @pytest.mark.parametrize(
        "name",
        [
            "AttemptFilters",
            "AttemptPage",
            "DeadLetterJob",
            "EventFilters",
            "EventInfo",
            "EventLogFailure",
            "EventLogPending",
            "EventLogSummary",
            "EventPage",
            "EventTypeStats",
            "JobFilters",
            "JobInfo",
            "JobPage",
            "JobReplayResult",
            "JobQueueStats",
            "JobSubscriberStats",
            "JobsReplayResult",
            "JobsSummary",
            "WorkerInfo",
            "WorkersSummary",
        ],
    )
    def test_every_response_schema_is_reachable(self, name):
        assert hasattr(jasil_admin, name)
        assert name in jasil_admin.__all__
