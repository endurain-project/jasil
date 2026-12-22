"""PostgreSQL conformance for selective and competing durable-job workers.

The normal test matrix points the whole suite at PostgreSQL 15 to 19. These tests are
skipped on the SQLite developer default and the MySQL/MariaDB matrix jobs; no SQL
or session is mocked here.
"""

import logging
import threading
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import create_engine, text
from sqlalchemy import event as sqlalchemy_event
from sqlalchemy.orm import sessionmaker

import jasil.admin as jasil_admin
import jasil.container as container
import jasil.jobs._worker_registry as worker_registry
import jasil.jobs.crud as jobs_crud
import jasil.jobs.registry as jobs_registry
import jasil.jobs.service as jobs_service
import jasil.runtime as platform_runtime
import jasil.settings as settings
from jasil.backends.lock_pg import PgAdvisoryLock
from jasil.events import new_event
from jasil.jobs.models import ProcessingJob
from jasil.jobs.registry import JobHandlerRegistry
from jasil.jobs.runner import JobRunner
from jasil.jobs.worker import run_worker
from jasil.profile import JobWorkerMode

T0 = datetime(2026, 1, 1, 12, 0, 0, tzinfo=UTC)


@pytest.fixture(autouse=True)
def _postgres_only(db_engine):
    if db_engine.dialect.name != "postgresql":
        pytest.skip("requires the real PostgreSQL test service")


@pytest.fixture
def platform(tmp_path, monkeypatch):
    """Publish a platform for public facades that resolve the process clock."""
    built = container.build_platform(settings.JasilSettings(data_dir=str(tmp_path)))
    monkeypatch.setattr(platform_runtime, "_active_platform", built)
    return built


class FixedClock:
    def __init__(self, moment: datetime = T0) -> None:
        self._moment = moment

    def now(self) -> datetime:
        return self._moment

    def monotonic(self) -> float:
        return self._moment.timestamp()


def _runner(registry, session_factory, worker_id, *, queues, batch_size=10, clock=None):
    return JobRunner(
        registry=registry,
        clock=clock or FixedClock(),
        session_factory=session_factory,
        worker_id=worker_id,
        lease_seconds=60,
        max_runtime_seconds=600,
        heartbeat_interval_seconds=15,
        batch_size=batch_size,
        backoff_base_seconds=1,
        backoff_max_seconds=2,
        queues=queues,
    )


def _enqueue(db, *, subscriber, queue, item):
    return db.get(
        ProcessingJob,
        jobs_crud.insert_job(
            new_event("work.created", {"item": item}, source="test"),
            subscriber,
            queue=queue,
            max_attempts=3,
            now=T0,
            db=db,
        ),
    )


def test_workers_selecting_different_queues_only_run_their_own_handlers(db, session_factory):
    registry = JobHandlerRegistry()
    seen: dict[str, list[int]] = {"campaign": [], "intake": []}
    registry.register("work.created", "campaign-handler", lambda event: seen["campaign"].append(event.payload["item"]))
    registry.register("work.created", "intake-handler", lambda event: seen["intake"].append(event.payload["item"]))
    _enqueue(db, subscriber="campaign-handler", queue="campaign", item=1)
    _enqueue(db, subscriber="intake-handler", queue="intake", item=2)
    campaign = _runner(registry, session_factory, "campaign-worker", queues=("campaign",))
    intake = _runner(registry, session_factory, "intake-worker", queues=("intake",))

    with ThreadPoolExecutor(max_workers=2) as executor:
        processed = list(executor.map(lambda runner: runner.run_once(), (campaign, intake)))

    assert processed == [1, 1]
    assert seen == {"campaign": [1], "intake": [2]}


def test_legacy_default_rows_follow_current_subscriber_queues(db, session_factory):
    registry = JobHandlerRegistry()
    seen: list[int] = []
    registry.register(
        "work.created", "campaign-handler", lambda event: seen.append(event.payload["item"]), queue="campaign"
    )
    registry.register("work.created", "default-handler", lambda event: seen.append(event.payload["item"]))
    _enqueue(db, subscriber="campaign-handler", queue="default", item=1)
    _enqueue(db, subscriber="default-handler", queue="default", item=2)
    default = _runner(registry, session_factory, "default-worker", queues=("default",))
    campaign = _runner(registry, session_factory, "campaign-worker", queues=("campaign",))

    assert default.run_once() == 1
    assert seen == [2]
    assert campaign.run_once() == 1
    assert seen == [2, 1]


def test_same_queue_workers_process_each_job_once_with_skip_locked(db, db_engine, session_factory):
    registry = JobHandlerRegistry()
    seen: list[int] = []
    seen_lock = threading.Lock()

    def handle(event):
        with seen_lock:
            seen.append(event.payload["item"])

    registry.register("work.created", "handler", handle)
    for item in range(20):
        _enqueue(db, subscriber="handler", queue="campaign", item=item)
    first = _runner(registry, session_factory, "worker-1", queues=("campaign",), batch_size=10)
    second = _runner(registry, session_factory, "worker-2", queues=("campaign",), batch_size=10)
    statements: list[str] = []

    def record_statement(_connection, _cursor, statement, _parameters, _context, _executemany):
        statements.append(statement)

    sqlalchemy_event.listen(db_engine, "before_cursor_execute", record_statement)
    try:
        with ThreadPoolExecutor(max_workers=2) as executor:
            processed = list(executor.map(lambda runner: runner.run_once(), (first, second)))
    finally:
        sqlalchemy_event.remove(db_engine, "before_cursor_execute", record_statement)

    assert processed == [10, 10]
    assert sorted(seen) == list(range(20))
    assert any("FOR UPDATE SKIP LOCKED" in statement.upper() for statement in statements)
    db.rollback()
    assert db.query(ProcessingJob).filter_by(status=jobs_crud.STATUS_COMPLETED).count() == 20


def test_unselected_queue_stays_pending_until_a_matching_worker_arrives(db, session_factory):
    registry = JobHandlerRegistry()
    seen: list[int] = []
    registry.register("work.created", "handler", lambda event: seen.append(event.payload["item"]))
    _enqueue(db, subscriber="handler", queue="maintenance", item=1)

    assert _runner(registry, session_factory, "wrong-worker", queues=("campaign",)).run_once() == 0
    db.rollback()
    assert db.query(ProcessingJob).one().status == jobs_crud.STATUS_PENDING

    assert _runner(registry, session_factory, "right-worker", queues=("maintenance",)).run_once() == 1
    assert seen == [1]


def test_a_crashed_workers_lease_is_reclaimed_and_drained(db, session_factory):
    registry = JobHandlerRegistry()
    seen: list[int] = []
    registry.register("work.created", "handler", lambda event: seen.append(event.payload["item"]))
    _enqueue(db, subscriber="handler", queue="maintenance", item=1)
    claimed = jobs_crud.claim_jobs(
        worker_id="crashed-worker",
        limit=1,
        lease_seconds=60,
        now=T0,
        db=db,
        queues=("maintenance",),
    )
    assert len(claimed) == 1

    with session_factory() as reaper_session:
        assert jobs_crud.reclaim_expired_leases(now=T0 + timedelta(seconds=61), db=reaper_session) == 1

    assert (
        _runner(
            registry,
            session_factory,
            "replacement-worker",
            queues=("maintenance",),
            clock=FixedClock(T0 + timedelta(seconds=61)),
        ).run_once()
        == 1
    )
    assert seen == [1]


def test_public_standalone_worker_selects_queues_and_records_its_lifecycle(
    db,
    session_factory,
    tmp_path,
    monkeypatch,
):
    # One process stands in for the API and the worker, so the shape is declared
    # and the memory backends it would normally refuse are knowingly accepted.
    declared = settings.JasilSettings(
        data_dir=str(tmp_path),
        job_worker_mode=JobWorkerMode.STANDALONE,
        jobs=settings.JobSettings(enabled=True),
        enforce_deployment_consistency=False,
    )
    settings.configure(declared)
    platform = container.build_platform(declared)
    monkeypatch.setattr(platform_runtime, "_active_platform", platform)
    stop = threading.Event()
    seen: list[int] = []

    def handle(event):
        seen.append(event.payload["item"])
        stop.set()

    jobs_registry.registry.clear()
    jobs_registry.registry.register("work.created", "campaign-handler", handle, queue="campaign")
    jobs_registry.registry.register("work.created", "maintenance-handler", lambda _event: None, queue="maintenance")
    now = platform.clock.now() - timedelta(seconds=1)
    jobs_crud.insert_job(
        new_event("work.created", {"item": 1}, source="test"),
        "campaign-handler",
        queue="campaign",
        max_attempts=3,
        now=now,
        db=db,
    )
    jobs_crud.insert_job(
        new_event("work.created", {"item": 2}, source="test"),
        "maintenance-handler",
        queue="maintenance",
        max_attempts=3,
        now=now,
        db=db,
    )

    try:
        jobs_service.run_job_worker(
            queues=("campaign",),
            role="domain-worker",
            label="campaign-1",
            metadata={"zone": "test"},
            stop=stop,
        )
    finally:
        jobs_registry.registry.clear()

    db.rollback()
    jobs = db.query(ProcessingJob).order_by(ProcessingJob.queue).all()
    workers = jasil_admin.get_workers_summary(stale_after_seconds=60)
    assert seen == [1]
    assert [(job.queue, job.status) for job in jobs] == [
        ("campaign", jobs_crud.STATUS_COMPLETED),
        ("maintenance", jobs_crud.STATUS_PENDING),
    ]
    assert workers.total_workers == 1
    assert workers.workers[0].status == "stopped"
    assert workers.workers[0].queues == ["campaign"]


def test_heartbeat_rows_distinguish_running_stale_and_graceful_stop(db, platform):
    now = datetime.now(UTC)
    worker_registry.record_worker_start(
        "00000000-0000-4000-8000-000000000011",
        started_at=now,
        queues=("campaign",),
        role="campaign",
        label="running",
        metadata=None,
        db=db,
    )
    worker_registry.record_worker_start(
        "00000000-0000-4000-8000-000000000012",
        started_at=now - timedelta(hours=2),
        queues=None,
        role=None,
        label="stale",
        metadata=None,
        db=db,
    )
    worker_registry.record_worker_heartbeat(
        "00000000-0000-4000-8000-000000000012",
        started_at=now - timedelta(hours=2),
        now=now - timedelta(hours=1),
        queues=None,
        role=None,
        label="stale",
        metadata=None,
        db=db,
    )
    worker_registry.record_worker_start(
        "00000000-0000-4000-8000-000000000013",
        started_at=now - timedelta(minutes=5),
        queues=("maintenance",),
        role=None,
        label="stopped",
        metadata=None,
        db=db,
    )
    worker_registry.record_worker_stop(
        "00000000-0000-4000-8000-000000000013",
        now=now,
        db=db,
    )

    summary = jasil_admin.get_workers_summary(stale_after_seconds=60)

    assert (summary.running, summary.stale, summary.stopped) == (1, 1, 1)
    assert {worker.label: worker.status for worker in summary.workers} == {
        "running": "running",
        "stale": "stale",
        "stopped": "stopped",
    }


def test_queue_and_worker_admin_summaries_match_concurrent_claims(db, session_factory, platform):
    now = datetime.now(UTC)
    worker_ids = (
        "00000000-0000-4000-8000-000000000021",
        "00000000-0000-4000-8000-000000000022",
    )
    for item in range(10):
        jobs_crud.insert_job(
            new_event("work.created", {"item": item}, source="test"),
            "handler",
            queue="campaign",
            max_attempts=3,
            now=now - timedelta(seconds=1),
            db=db,
        )
    for worker_id in worker_ids:
        worker_registry.record_worker_start(
            worker_id,
            started_at=now,
            queues=("campaign",),
            role="campaign",
            label=worker_id[-2:],
            metadata=None,
            db=db,
        )

    def claim(worker_id):
        with session_factory() as claim_session:
            return len(
                jobs_crud.claim_jobs(
                    worker_id=worker_id,
                    limit=5,
                    lease_seconds=60,
                    now=now,
                    db=claim_session,
                    queues=("campaign",),
                )
            )

    with ThreadPoolExecutor(max_workers=2) as executor:
        assert sorted(executor.map(claim, worker_ids)) == [5, 5]
    jobs = jasil_admin.get_jobs_summary()
    workers = jasil_admin.get_workers_summary(stale_after_seconds=60)

    campaign = next(queue for queue in jobs.by_queue if queue.queue == "campaign")
    assert (campaign.pending, campaign.claimed) == (0, 10)
    assert sorted(worker.active_claimed_jobs for worker in workers.workers) == [5, 5]


def test_a_held_advisory_lock_leaves_no_transaction_idle(db_engine):
    """``idle_in_transaction_session_timeout`` would end the session, and the lock with it, mid-body."""
    with PgAdvisoryLock(db_engine).try_acquire("jasil-test-idle") as acquired, db_engine.connect() as probe:
        assert acquired
        states = probe.execute(
            text(
                "SELECT state FROM pg_stat_activity "
                "WHERE pid <> pg_backend_pid() AND query ILIKE '%pg_try_advisory_lock%'"
            )
        ).scalars()

        assert list(states) == ["idle"]


class _Iterations:
    """Run the real runner ``count`` times, then stop the worker loop."""

    def __init__(self, runner: JobRunner, stop: threading.Event, count: int) -> None:
        self._runner = runner
        self._stop = stop
        self._remaining = count

    def run_once(self, stop: threading.Event | None = None, on_tick: Callable[[], None] | None = None) -> int:
        self._remaining -= 1
        try:
            return self._runner.run_once(stop, on_tick)
        finally:
            if self._remaining == 0:
                self._stop.set()


def test_a_terminated_connection_is_one_warning_until_the_worker_reconnects(db_engine, database_url, caplog):
    """The worker's pooled connection is cut by the server, as when PostgreSQL restarts under it."""
    application_name = "jasil-outage-test"
    engine = create_engine(database_url, connect_args={"application_name": application_name})
    try:
        registry = JobHandlerRegistry()
        registry.register("work.created", "handler", lambda _event: None)
        runner = _runner(registry, sessionmaker(bind=engine), "outage-worker", queues=None)
        assert runner.run_once() == 0  # leaves an idle connection in the worker's pool
        with db_engine.connect() as admin:
            terminated = admin.execute(
                text("SELECT pg_terminate_backend(pid, 5000) FROM pg_stat_activity WHERE application_name = :name"),
                {"name": application_name},
            ).scalars()
            assert list(terminated) == [True]

        stop = threading.Event()
        with caplog.at_level(logging.DEBUG, logger="jasil"):
            run_worker(_Iterations(runner, stop, 2), poll_interval_seconds=0, stop=stop)
    finally:
        engine.dispose()

    assert [
        (record.levelname, record.getMessage())
        for record in caplog.records
        if record.name == "jasil.jobs.worker" and "database" in record.getMessage()
    ] == [
        ("WARNING", "Durable job worker cannot reach the database; retrying"),
        ("INFO", "Durable job worker reached the database again"),
    ]
    assert max(record.levelno for record in caplog.records) == logging.WARNING
    assert all(record.exc_info is None for record in caplog.records)
