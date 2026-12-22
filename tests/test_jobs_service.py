"""The durable-jobs wiring: worker lifecycle and the scheduled maintenance jobs.

This module is what an application actually calls, and everything in it reaches
for process-wide state — the active platform, the session factory, the durable
subscriber registry, and a module-global worker handle. The tests therefore drive
it against a real assembled platform and a real database rather than mocks; what
is asserted is the wiring, since the behaviour underneath is covered by
:mod:`tests.test_jobs`.
"""

import threading
import uuid

import pytest
from apscheduler.schedulers.asyncio import AsyncIOScheduler

import jasil.container as container
import jasil.jobs.crud as jobs_crud
import jasil.jobs.outbox as jobs_outbox
import jasil.jobs.registry as jobs_registry
import jasil.jobs.relay as jobs_relay
import jasil.jobs.service as jobs_service
import jasil.jobs.worker as jobs_worker
import jasil.orm as jasil_orm
import jasil.runtime as platform_runtime
import jasil.settings as settings
from jasil.events import new_event
from jasil.jobs.models import EventOutbox, ProcessingJob
from jasil.profile import DeploymentProfile, JobWorkerMode

WAIT_TIMEOUT = 5.0


class _BlockingRunner:
    """Holds its one iteration, like a long handler, until the test releases it."""

    def __init__(self) -> None:
        self.started = threading.Event()
        self.release = threading.Event()

    def run_once(self, stop=None, on_tick=None) -> int:
        self.started.set()
        assert self.release.wait(timeout=5)
        return 1


@pytest.fixture
def platform(tmp_path, session_factory, monkeypatch):
    """A real local-profile platform, published process-wide for this test only."""
    built = container.build_platform(settings.JasilSettings(data_dir=str(tmp_path)))
    monkeypatch.setattr(platform_runtime, "_active_platform", built)
    return built


@pytest.fixture(autouse=True)
def _clear_registry():
    """The durable-subscriber registry is a process-wide singleton."""
    yield
    jobs_registry.registry.clear()


@pytest.fixture(autouse=True)
def _clear_worker(monkeypatch):
    """So is the worker handle; a leaked thread would outlive its test."""
    monkeypatch.setattr(jobs_service, "_worker", None)
    yield
    jobs_service.stop_job_worker()


class IdleRunner:
    """A runner that touches nothing.

    The lifecycle tests are about the module-global handle, not about claiming;
    :mod:`tests.test_worker` drives the loop itself. Keeping the background
    thread away from the database also keeps it away from SQLite's per-thread
    connection, which the main thread's ``dispose()`` cannot close.
    """

    def run_once(self, stop=None, on_tick=None) -> int:
        return 0


class TestBuildRunner:
    def test_it_wires_the_runner_from_settings_and_the_platform(self, platform, session_factory):
        settings.configure(
            settings.JasilSettings(
                jobs=settings.JobSettings(lease_seconds=17, batch_size=3, heartbeat_interval_seconds=5)
            )
        )

        runner = jobs_service.build_runner()

        assert runner._lease_seconds == 17
        assert runner._batch_size == 3
        assert runner._clock is platform.clock
        assert runner._registry is jobs_registry.registry

    def test_it_wires_the_lease_timing_from_settings(self, platform, session_factory):
        settings.configure(
            settings.JasilSettings(
                jobs=settings.JobSettings(lease_seconds=90, max_runtime_seconds=500, heartbeat_interval_seconds=7)
            )
        )

        runner = jobs_service.build_runner()

        assert runner.heartbeat_interval_seconds == 7
        assert runner.leases._max_runtime_seconds == 500
        assert runner.leases._lease_seconds == 90

    def test_a_lease_of_exactly_three_beats_is_accepted(self, platform, session_factory):
        settings.configure(
            settings.JasilSettings(jobs=settings.JobSettings(lease_seconds=45, heartbeat_interval_seconds=15))
        )

        assert jobs_service.build_runner().heartbeat_interval_seconds == 15

    def test_it_passes_a_queue_allowlist_to_the_runner(self, platform, session_factory):
        runner = jobs_service.build_runner(queues=("campaign", "maintenance"))

        assert runner._queues == ("campaign", "maintenance")

    def test_omitting_queues_preserves_all_queue_consumption(self, platform, session_factory):
        assert jobs_service.build_runner()._queues is None

    def test_the_worker_id_is_restart_unique(self, platform, session_factory):
        """Each restart gets a distinct lease and telemetry identity."""
        first = jobs_service.build_runner()._worker_id
        second = jobs_service.build_runner()._worker_id

        assert uuid.UUID(first).version == 4
        assert uuid.UUID(second).version == 4
        assert first != second


class TestWorkerLifecycle:
    @pytest.fixture(autouse=True)
    def idle_runner(self, platform, session_factory, monkeypatch):
        monkeypatch.setattr(jobs_service, "build_runner", IdleRunner)
        monkeypatch.setattr(jobs_service, "_build_heartbeat", lambda *args, **kwargs: None)

    def test_starting_installs_a_worker(self):
        jobs_service.start_job_worker()

        assert jobs_service._worker is not None

    def test_starting_twice_keeps_one_worker(self):
        jobs_service.start_job_worker()
        first = jobs_service._worker

        jobs_service.start_job_worker()

        assert jobs_service._worker is first

    def test_a_retained_worker_can_be_replaced_after_its_thread_exits(self, monkeypatch):
        finished_worker = type("FinishedWorker", (), {"is_alive": False, "stop": lambda self: True})()
        monkeypatch.setattr(jobs_service, "_worker", finished_worker)

        jobs_service.start_job_worker()

        assert jobs_service._worker is not finished_worker

    def test_stopping_clears_the_worker(self):
        jobs_service.start_job_worker()

        jobs_service.stop_job_worker()

        assert jobs_service._worker is None

    def test_stopping_when_none_is_running_is_a_no_op(self):
        jobs_service.stop_job_worker()

        assert jobs_service._worker is None

    def test_a_timed_out_worker_handle_is_retained(self, monkeypatch):
        worker = type("TimedOutWorker", (), {"stop": lambda self: False})()
        monkeypatch.setattr(jobs_service, "_worker", worker)

        assert jobs_service.stop_job_worker() is False

        assert jobs_service._worker is worker

    def test_stopping_reports_that_no_worker_is_left_running(self):
        assert jobs_service.stop_job_worker() is True

        jobs_service.start_job_worker()

        assert jobs_service.stop_job_worker() is True

    def test_starting_while_a_timed_out_worker_is_still_stopping_raises(self, monkeypatch):
        """Returning would leave no worker once the old thread finishes its handler and exits."""
        stopping = jobs_worker.BackgroundWorker(_BlockingRunner(), poll_interval_seconds=0)
        stopping.start()
        assert stopping._runner.started.wait(timeout=5)
        assert stopping.stop(timeout=0.01) is False
        monkeypatch.setattr(jobs_service, "_worker", stopping)
        try:
            with pytest.raises(RuntimeError, match="still stopping"):
                jobs_service.start_job_worker()
            assert jobs_service._worker is stopping
        finally:
            stopping._runner.release.set()
            stopping._thread.join(timeout=5)

    def test_the_poll_interval_comes_from_settings(self):
        settings.configure(settings.JasilSettings(jobs=settings.JobSettings(poll_interval_seconds=0.25)))

        jobs_service.start_job_worker()

        assert jobs_service._worker._poll_interval_seconds == 0.25

    def test_sqlite_refuses_multiple_api_process_consumers(self, platform, session_factory, db_engine):
        if db_engine.dialect.name != "sqlite":
            pytest.skip("SQLite-only topology guard")
        settings.configure(settings.JasilSettings(web_workers=2))

        with pytest.raises(RuntimeError, match=r"web_workers=2 runs several API processes"):
            jobs_service.start_job_worker()

    def test_sqlite_refuses_a_distributed_deployment_even_with_one_web_worker(
        self, platform, session_factory, db_engine
    ):
        """Replicas on separate nodes cannot share one SQLite file."""
        if db_engine.dialect.name != "sqlite":
            pytest.skip("SQLite-only topology guard")
        settings.configure(settings.JasilSettings(profile=DeploymentProfile.DISTRIBUTED))

        with pytest.raises(RuntimeError, match=r"profile=distributed"):
            jobs_service.start_job_worker()

    def test_it_refuses_a_deployment_declared_standalone(self, platform, session_factory):
        """A consumer started the other way is a process the checks never counted."""
        settings.configure(settings.JasilSettings(job_worker_mode=JobWorkerMode.STANDALONE))

        with pytest.raises(RuntimeError, match=r"start_job_worker\(\) requires job_worker_mode='in_process'"):
            jobs_service.start_job_worker()

        assert jobs_service._worker is None

    def test_the_mode_is_a_contract_that_consistency_enforcement_does_not_relax(self, platform, session_factory):
        settings.configure(
            settings.JasilSettings(
                job_worker_mode=JobWorkerMode.STANDALONE,
                enforce_deployment_consistency=False,
            )
        )

        with pytest.raises(RuntimeError, match=r"run_job_worker\(\)"):
            jobs_service.start_job_worker()


class TestStandaloneWorker:
    @pytest.fixture
    def standalone(self):
        """Declare the deployment shape, as every process of a real one would."""
        configured = settings.JasilSettings(
            job_worker_mode=JobWorkerMode.STANDALONE,
            jobs=settings.JobSettings(enabled=True),
            # One process stands in for two here, so the memory backends the
            # platform fixture built are knowingly inconsistent with the shape.
            enforce_deployment_consistency=False,
        )
        settings.configure(configured)
        return configured

    def test_sqlite_is_refused(self, platform, session_factory, db_engine, standalone):
        if db_engine.dialect.name != "sqlite":
            pytest.skip("SQLite-only topology guard")
        stop = threading.Event()
        stop.set()

        with pytest.raises(RuntimeError, match=r"job_worker_mode=standalone runs job workers"):
            jobs_service.run_job_worker(queues=("campaign",), stop=stop)

    def test_it_refuses_an_in_process_deployment(self, platform, session_factory):
        """The default mode: nothing declared this process, so the checks cannot see it."""
        stop = threading.Event()
        stop.set()

        with pytest.raises(RuntimeError, match=r"run_job_worker\(\) requires job_worker_mode='standalone'"):
            jobs_service.run_job_worker(queues=("campaign",), stop=stop)

    def test_the_mode_is_a_contract_that_consistency_enforcement_does_not_relax(self, platform, session_factory):
        settings.configure(settings.JasilSettings(enforce_deployment_consistency=False))

        with pytest.raises(RuntimeError, match=r"start_job_worker\(\)"):
            jobs_service.run_job_worker(stop=threading.Event())

    def test_a_refused_worker_builds_nothing(self, platform, session_factory, monkeypatch):
        built = []
        monkeypatch.setattr(jobs_service, "build_runner", lambda **kw: built.append(kw))

        with pytest.raises(RuntimeError):
            jobs_service.run_job_worker(stop=threading.Event())

        assert built == []

    def test_an_empty_queue_allowlist_fails_before_the_loop(self, platform, session_factory, db_engine, monkeypatch):
        """On SQLite the topology refuses first; the allowlist is validated by the runner."""
        if db_engine.dialect.name == "sqlite":
            monkeypatch.setattr(jobs_service, "_ensure_job_topology", lambda *a, **k: None)
        settings.configure(settings.JasilSettings(job_worker_mode=JobWorkerMode.STANDALONE))

        with pytest.raises(ValueError, match="queues"):
            jobs_service.run_job_worker(queues=(), stop=threading.Event())

    def test_supported_topology_wires_runner_telemetry_and_stop_event(
        self,
        platform,
        session_factory,
        db_engine,
        standalone,
        monkeypatch,
    ):
        stop = threading.Event()
        captured = {}

        def record_run(runner, *, poll_interval_seconds, stop, heartbeat, on_tick):
            captured.update(
                runner=runner,
                poll_interval_seconds=poll_interval_seconds,
                stop=stop,
                heartbeat=heartbeat,
            )

        if db_engine.dialect.name == "sqlite":
            # The declared shape is knowingly unsupported on SQLite; this test is
            # about the wiring that follows the guard, which has its own tests.
            monkeypatch.setattr(jobs_service, "_ensure_job_topology", lambda *a, **k: None)
        monkeypatch.setattr(jobs_worker, "run_worker", record_run)

        jobs_service.run_job_worker(
            queues=("campaign",),
            role="domain-worker",
            label="campaign-1",
            metadata={"zone": "test"},
            stop=stop,
        )

        heartbeat = captured["heartbeat"]
        assert captured["runner"].queues == ("campaign",)
        assert heartbeat._telemetry._queues == ("campaign",)
        assert heartbeat._telemetry._role == "domain-worker"
        assert heartbeat._leases is captured["runner"].leases
        assert heartbeat._interval_seconds == captured["runner"].heartbeat_interval_seconds
        assert captured["stop"] is stop

    def test_on_tick_reaches_the_loop_and_is_optional(self, platform, session_factory, standalone, monkeypatch):
        received = []
        monkeypatch.setattr(jobs_service, "_ensure_job_topology", lambda *a, **k: None)
        monkeypatch.setattr(jobs_worker, "run_worker", lambda _runner, **kwargs: received.append(kwargs["on_tick"]))

        def on_tick():
            pass

        jobs_service.run_job_worker(on_tick=on_tick)
        jobs_service.run_job_worker()

        assert received == [on_tick, None]


class TestScheduledRelay:
    def test_it_relays_pending_outbox_rows_into_jobs(self, platform, session_factory, db):
        jobs_registry.registry.register("order.created", "invoice.render", lambda _e: None)
        jobs_outbox.add_to_outbox(new_event("order.created", {"id": 1}, source="api"), now=platform.clock.now(), db=db)

        jobs_service.relay_outbox_scheduled()

        db.rollback()
        assert db.query(ProcessingJob).one().subscriber_id == "invoice.render"

    def test_it_keeps_draining_until_the_outbox_is_empty(self, platform, session_factory, db):
        """One pass is bounded by the batch size, so a backlog needs several."""
        settings.configure(settings.JasilSettings(jobs=settings.JobSettings(batch_size=2)))
        jobs_registry.registry.register("order.created", "invoice.render", lambda _e: None)
        for index in range(5):
            jobs_outbox.add_to_outbox(
                new_event("order.created", {"id": index}, source="api"), now=platform.clock.now(), db=db
            )

        jobs_service.relay_outbox_scheduled()

        db.rollback()
        assert db.query(EventOutbox).filter(EventOutbox.relayed_at.is_(None)).count() == 0
        assert db.query(ProcessingJob).count() == 5

    def test_an_empty_outbox_costs_one_pass(self, platform, session_factory, monkeypatch):
        """It must stop at the first empty batch, not run the full bound."""
        passes = []
        monkeypatch.setattr(jobs_relay, "relay_outbox_once", lambda **kwargs: passes.append(kwargs) or 0)

        jobs_service.relay_outbox_scheduled()

        assert len(passes) == 1

    def test_one_run_is_bounded(self, platform, session_factory, monkeypatch):
        """A pathological backlog must yield rather than monopolise the scheduler."""
        passes = []
        monkeypatch.setattr(jobs_relay, "relay_outbox_once", lambda **kwargs: passes.append(kwargs) or 1)

        jobs_service.relay_outbox_scheduled()

        assert len(passes) == jobs_service._MAX_RELAY_BATCHES


class TestScheduledReaper:
    def test_it_requeues_an_expired_lease(self, platform, session_factory, db):
        event = new_event("order.created", {"id": 1}, source="api")
        now = platform.clock.now()
        jobs_crud.insert_job(event, "invoice.render", max_attempts=3, now=now, db=db)
        jobs_crud.claim_jobs(worker_id="w1", limit=10, lease_seconds=-1, now=now, db=db)

        jobs_service.reap_expired_jobs_scheduled()

        db.rollback()
        assert db.query(ProcessingJob).one().status == jobs_crud.STATUS_PENDING

    def test_a_backlog_larger_than_one_pass_is_reaped_in_one_run(self, platform, session_factory, db):
        """After a crash every claimed job expires at once; one pass of 100 a minute would take minutes."""
        now = platform.clock.now()
        for n in range(jobs_service._REAP_BATCH_SIZE + 5):
            jobs_crud.insert_job(
                new_event("order.created", {"id": n}, source="api"), "s", max_attempts=3, now=now, db=db
            )
        jobs_crud.claim_jobs(worker_id="w1", limit=1000, lease_seconds=-1, now=now, db=db)

        jobs_service.reap_expired_jobs_scheduled()

        db.rollback()
        assert db.query(ProcessingJob).filter_by(status=jobs_crud.STATUS_CLAIMED).count() == 0

    def test_one_run_is_bounded(self, platform, session_factory, monkeypatch):
        passes = []
        monkeypatch.setattr(
            jobs_crud, "reclaim_expired_leases", lambda **kwargs: passes.append(kwargs) or kwargs["limit"]
        )

        jobs_service.reap_expired_jobs_scheduled()

        assert len(passes) == jobs_service._MAX_REAP_BATCHES

    def test_it_is_quiet_when_there_is_nothing_to_reap(self, platform, session_factory, caplog):
        with caplog.at_level("INFO"):
            jobs_service.reap_expired_jobs_scheduled()

        assert "Reaped" not in caplog.text


_SCHEDULED_MAINTENANCE = pytest.mark.parametrize(
    "scheduled",
    [
        jobs_service.relay_outbox_scheduled,
        jobs_service.reap_expired_jobs_scheduled,
        jobs_service.deliver_dead_letters_scheduled,
    ],
    ids=["relay", "reaper", "dead-letters"],
)


class TestScheduledMaintenanceFailures:
    """APScheduler logs whatever a job raises at ERROR with a traceback, every interval, so nothing reaches it."""

    @_SCHEDULED_MAINTENANCE
    def test_a_stopped_database_is_a_warning_without_a_traceback(
        self, scheduled, platform, unreachable_session_factory, monkeypatch, caplog
    ):
        # A dead-letter callback to deliver, or the sweep never needs the database.
        jobs_registry.registry.register(
            "order.created", "invoice.render", lambda _e: None, on_dead_letter=lambda _e, _r: None
        )
        monkeypatch.setattr(jasil_orm, "get_sessionmaker", lambda: unreachable_session_factory)

        with caplog.at_level("DEBUG", logger="jasil"):
            scheduled()

        [record] = caplog.records
        assert record.levelname == "WARNING"
        assert record.getMessage().endswith("; the database is unavailable")
        assert record.exc_info is None

    @_SCHEDULED_MAINTENANCE
    def test_a_defect_is_an_error_with_a_traceback(self, scheduled, platform, monkeypatch, caplog):
        defect = RuntimeError("session factory misconfigured")

        def broken():
            raise defect

        monkeypatch.setattr(jasil_orm, "get_sessionmaker", broken)

        with caplog.at_level("DEBUG", logger="jasil"):
            scheduled()

        [record] = caplog.records
        assert record.levelname == "ERROR"
        assert record.exc_info[1] is defect


class TestScheduleJobMaintenance:
    @pytest.fixture
    async def scheduler(self):
        """A started-but-paused scheduler.

        It has to be started for jobs to reach the jobstore — a pending scheduler
        just queues ``add_job`` calls, where ``replace_existing`` has no meaning.
        Async, because ``AsyncIOScheduler.start`` binds the running loop, and
        paused so nothing fires while the test inspects it.
        """
        scheduler = AsyncIOScheduler()
        scheduler.start(paused=True)
        yield scheduler
        scheduler.shutdown(wait=False)

    async def test_it_registers_the_relay_and_the_reaper(self, scheduler):
        jobs_service.schedule_job_maintenance(scheduler)

        assert {job.id for job in scheduler.get_jobs()} == {
            jobs_service._RELAY_JOB_ID,
            jobs_service._REAP_JOB_ID,
            jobs_service._DEAD_LETTER_JOB_ID,
        }

    async def test_registering_twice_replaces_rather_than_duplicates(self, scheduler):
        """Otherwise a re-entrant startup would run every maintenance job twice."""
        jobs_service.schedule_job_maintenance(scheduler)

        jobs_service.schedule_job_maintenance(scheduler)

        assert len(scheduler.get_jobs()) == 3
