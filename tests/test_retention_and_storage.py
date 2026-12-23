"""Scheduled retention and the local storage backend.

Retention is single-runner across replicas and inert unless configured; the
storage backend's contract is mostly about refusing to write outside its root.
"""

import asyncio
import contextlib
import errno
import io
import json
import os
import stat
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import Mock

import pytest
from apscheduler.events import EVENT_JOB_ERROR, EVENT_JOB_EXECUTED, EVENT_JOB_MISSED
from apscheduler.schedulers.asyncio import AsyncIOScheduler
from sqlalchemy.exc import OperationalError

import jasil.backends.storage_local as storage_local
import jasil.jobs.outbox as jobs_outbox
import jasil.retention as retention
import jasil.runtime as runtime
import jasil.settings as settings
import jasil.testing as jasil_testing
from jasil.backends.clock_system import SystemClock
from jasil.backends.lock_noop import NoopLock
from jasil.backends.storage_local import LocalStorage
from jasil.event_log.models import EventLog
from jasil.events import new_event
from jasil.jobs.models import EventOutbox, JobWorker
from jasil.providers import (
    PartRef,
    ServeFile,
    StorageBackendUnavailableError,
    StorageKeyConflictError,
    StorageSizeLimitError,
    StorageUploadSessionError,
)

T0 = datetime(2026, 1, 1, 12, 0, 0, tzinfo=UTC)
OLD = T0 - timedelta(days=90)


class FixedClock:
    def now(self) -> datetime:
        return T0


class UnavailableLock:
    """Stands in for another replica already holding the prune lock."""

    @contextlib.contextmanager
    def try_acquire(self, name, ttl_seconds=None):
        yield False


class FakePlatform:
    def __init__(self, lock=None) -> None:
        self.lock = lock if lock is not None else NoopLock()
        self.clock = FixedClock()


@pytest.fixture
def platform(monkeypatch):
    installed = FakePlatform()
    monkeypatch.setattr(runtime, "_active_platform", installed)
    return installed


def _configure_retention(*, event_log_days: int, jobs_days: int) -> None:
    settings.configure(
        settings.JasilSettings(
            event_log=settings.EventLogSettings(retention_days=event_log_days),
            jobs=settings.JobSettings(retention_days=jobs_days),
        )
    )


def _old_event_log_row(db) -> None:
    db.add(
        EventLog(
            id="old",
            event_type="activity.created",
            event_source="test",
            status="completed",
            event_payload={},
            event_metadata={},
            created_at=OLD,
        )
    )
    db.commit()


def _local_object_url(storage: LocalStorage, area: str, key: str) -> str:
    relative_path = storage._resolve(area, key).relative_to(storage._base.resolve()).as_posix()
    return f"/media/{relative_path}"


def _upload_part(storage, session, part_number, data, *, size=None):
    declared_size = len(data) if size is None else size
    return storage.upload_part(session, part_number, io.BytesIO(data), size=declared_size)


class TestRetention:
    def test_it_is_inert_when_both_windows_are_disabled(self, platform, session_factory, db):
        """Retention off means keep every row forever."""
        _configure_retention(event_log_days=0, jobs_days=0)
        _old_event_log_row(db)

        retention.prune_expired_records()

        assert db.query(EventLog).count() == 1

    def test_it_prunes_the_event_log_past_its_window(self, platform, session_factory, db):
        _configure_retention(event_log_days=30, jobs_days=0)
        _old_event_log_row(db)

        retention.prune_expired_records()

        assert db.query(EventLog).count() == 0

    def test_the_two_windows_are_independent(self, platform, session_factory, db):
        """Enabling job retention alone must not prune the event_log."""
        _configure_retention(event_log_days=0, jobs_days=30)
        _old_event_log_row(db)
        outbox_id = jobs_outbox.add_to_outbox(new_event("a.b", {}, source="t"), now=OLD, db=db)
        jobs_outbox.mark_relayed(outbox_id, now=OLD, db=db)

        retention.prune_expired_records()

        assert db.query(EventLog).count() == 1
        assert db.query(EventOutbox).count() == 0

    def test_job_retention_prunes_old_stopped_and_stale_workers(self, platform, session_factory, db):
        _configure_retention(event_log_days=0, jobs_days=30)
        db.add_all(
            [
                JobWorker(instance_id="stopped", started_at=OLD, last_heartbeat_at=OLD, stopped_at=OLD),
                JobWorker(instance_id="stale", started_at=OLD, last_heartbeat_at=OLD),
                JobWorker(instance_id="running", started_at=T0, last_heartbeat_at=T0),
            ]
        )
        db.commit()

        retention.prune_expired_records()

        assert {worker.instance_id for worker in db.query(JobWorker).all()} == {"running"}

    def test_it_skips_when_another_replica_holds_the_lock(self, monkeypatch, session_factory, db):
        """Single-runner: the deletes are idempotent, but duplicating the work
        across replicas is pointless load."""
        monkeypatch.setattr(runtime, "_active_platform", FakePlatform(lock=UnavailableLock()))
        _configure_retention(event_log_days=30, jobs_days=30)
        _old_event_log_row(db)

        retention.prune_expired_records()

        assert db.query(EventLog).count() == 1

    def test_a_pass_that_deletes_nothing_is_quiet(self, platform, session_factory, db, caplog):
        _configure_retention(event_log_days=30, jobs_days=30)

        with caplog.at_level("INFO"):
            retention.prune_expired_records()

        assert "Retention prune: deleted" not in caplog.text

    def test_a_failing_event_log_prune_does_not_stop_the_job_tables_being_pruned(
        self, platform, session_factory, db, caplog, monkeypatch
    ):
        import jasil.event_log.crud as event_log_crud

        _configure_retention(event_log_days=30, jobs_days=30)
        outbox_id = jobs_outbox.add_to_outbox(new_event("a.b", {}, source="t"), now=OLD, db=db)
        jobs_outbox.mark_relayed(outbox_id, now=OLD, db=db)

        def failing(*_args, **_kwargs):
            raise RuntimeError("statement timeout")

        monkeypatch.setattr(event_log_crud, "delete_events_before", failing)

        with caplog.at_level("INFO"), pytest.raises(RuntimeError, match="statement timeout"):
            retention.prune_expired_records()

        assert db.query(EventOutbox).count() == 0
        assert "1 relayed outbox" in caplog.text  # what was deleted is reported before the failure is raised

    def test_a_pass_that_deletes_reports_what_it_removed(self, platform, session_factory, db, caplog):
        _configure_retention(event_log_days=30, jobs_days=0)
        _old_event_log_row(db)

        with caplog.at_level("INFO"):
            retention.prune_expired_records()

        assert "1 event_log" in caplog.text

    def test_a_stopped_database_is_warned_about_and_still_raised(
        self, platform, unreachable_session_factory, monkeypatch, caplog
    ):
        """A direct caller still learns the prune failed; the log does not call the outage a defect."""
        _configure_retention(event_log_days=30, jobs_days=30)
        monkeypatch.setattr(retention.jasil_orm, "get_sessionmaker", lambda: unreachable_session_factory)

        with caplog.at_level("INFO", logger="jasil"), pytest.raises(OperationalError):
            retention.prune_expired_records()

        assert [(record.levelname, record.getMessage()) for record in caplog.records] == [
            ("WARNING", "Retention prune of the event_log failed: OperationalError"),
            ("WARNING", "Retention prune of the durable-job tables failed: OperationalError"),
        ]

    def test_a_defect_is_still_an_error(self, platform, session_factory, monkeypatch, caplog):
        import jasil.event_log.crud as event_log_crud

        _configure_retention(event_log_days=30, jobs_days=0)

        def failing(*_args, **_kwargs):
            raise RuntimeError("bug")

        monkeypatch.setattr(event_log_crud, "delete_events_before", failing)

        with caplog.at_level("INFO", logger="jasil"), pytest.raises(RuntimeError):
            retention.prune_expired_records()

        [record] = caplog.records
        assert record.levelname == "ERROR"
        assert record.getMessage() == "Retention prune of the event_log failed: RuntimeError"


class TestRetentionSource:
    """A host that lets an administrator change both windows at run time supplies them through a callable."""

    @pytest.fixture(autouse=True)
    def _rows(self, platform, session_factory, db):
        """One prunable row per window, and settings that would delete both."""
        _configure_retention(event_log_days=30, jobs_days=30)
        _old_event_log_row(db)
        outbox_id = jobs_outbox.add_to_outbox(new_event("a.b", {}, source="t"), now=OLD, db=db)
        jobs_outbox.mark_relayed(outbox_id, now=OLD, db=db)

    def _left(self, db) -> tuple[int, int]:
        db.rollback()
        return db.query(EventLog).count(), db.query(EventOutbox).count()

    @pytest.mark.parametrize(
        ("windows", "left"),
        [((30, 30), (0, 0)), ((0, 30), (1, 0)), ((30, 0), (0, 1)), ((0, 0), (1, 1)), ((-1, 36_500), (1, 1))],
    )
    def test_its_windows_replace_the_settings(self, db, windows, left):
        retention.configure_retention_source(lambda: retention.RecordRetention(*windows))

        retention.prune_expired_records()

        assert self._left(db) == left

    def test_it_applies_when_the_settings_disable_both_windows(self, db):
        _configure_retention(event_log_days=0, jobs_days=0)
        retention.configure_retention_source(lambda: retention.RecordRetention(event_log_days=30, jobs_days=30))

        retention.prune_expired_records()

        assert self._left(db) == (0, 0)

    def test_a_changed_value_applies_on_the_next_run(self, db):
        windows = {"event_log_days": 0, "jobs_days": 0}
        retention.configure_retention_source(lambda: retention.RecordRetention(**windows))
        retention.prune_expired_records()
        assert self._left(db) == (1, 1)

        windows["event_log_days"] = 30
        retention.prune_expired_records()

        assert self._left(db) == (0, 1)

    def test_it_is_called_once_per_run_under_the_lock(self, monkeypatch):
        events = []

        class Lock:
            @contextlib.contextmanager
            def try_acquire(self, name):
                events.append("acquired")
                yield True
                events.append("released")

        def source():
            events.append("source")
            return retention.RecordRetention(event_log_days=30, jobs_days=30)

        monkeypatch.setattr(runtime, "_active_platform", FakePlatform(lock=Lock()))
        retention.configure_retention_source(source)

        retention.prune_expired_records()

        assert events == ["acquired", "source", "released"]

    def test_a_replica_without_the_lock_never_calls_it(self, monkeypatch, db):
        calls = []
        monkeypatch.setattr(runtime, "_active_platform", FakePlatform(lock=UnavailableLock()))
        retention.configure_retention_source(lambda: calls.append(1) or retention.RecordRetention(30, 30))

        retention.prune_expired_records()

        assert calls == []
        assert self._left(db) == (1, 1)

    def test_two_disabled_windows_end_the_run_before_any_table_is_reached(self, monkeypatch):
        """As with the settings, so a process that never mapped the models can still call it."""
        monkeypatch.setattr(retention, "_run_prune", Mock(side_effect=AssertionError("reached the tables")))
        retention.configure_retention_source(lambda: retention.RecordRetention(event_log_days=0, jobs_days=-1))

        retention.prune_expired_records()

    def test_one_installed_while_a_run_is_starting_waits_for_the_next_run(self, monkeypatch, db):
        """The check made before the lock never calls a source, not even one installed during it."""
        calls = []
        real = retention.get_settings

        def installing_a_source():
            retention.configure_retention_source(lambda: calls.append(1) or retention.RecordRetention(0, 0))
            return real()

        monkeypatch.setattr(retention, "get_settings", installing_a_source)

        retention.prune_expired_records()

        assert calls == []
        assert self._left(db) == (0, 0)

    @pytest.mark.parametrize("windows", [(36_501, 30), (30, 36_501), (float("inf"), 30)])
    def test_a_window_the_settings_would_refuse_deletes_nothing(self, db, windows):
        retention.configure_retention_source(lambda: retention.RecordRetention(*windows))

        with pytest.raises(ValueError, match="retention_days must be at most 36500"):
            retention.prune_expired_records()

        assert self._left(db) == (1, 1)

    def test_a_source_that_raises_deletes_nothing(self, db):
        def source():
            raise RuntimeError("settings table unreachable")

        retention.configure_retention_source(source)

        with pytest.raises(RuntimeError, match="settings table unreachable"):
            retention.prune_expired_records()

        assert self._left(db) == (1, 1)

    def test_the_scheduled_pass_logs_its_failure_and_the_next_one_tries_again(self, db, caplog):
        answers = iter([RuntimeError("settings table unreachable"), retention.RecordRetention(30, 30)])

        def source():
            answer = next(answers)
            if isinstance(answer, Exception):
                raise answer
            return answer

        retention.configure_retention_source(source)

        with caplog.at_level("INFO", logger="jasil"):
            retention._prune_scheduled()
        assert [(record.levelname, record.getMessage()) for record in caplog.records] == [
            ("ERROR", "Scheduled retention prune failed")
        ]
        assert self._left(db) == (1, 1)

        retention._prune_scheduled()
        assert self._left(db) == (0, 0)

    @pytest.mark.parametrize("remove", [lambda: retention.configure_retention_source(None), jasil_testing.reset_all])
    def test_removing_it_restores_the_settings(self, monkeypatch, db, remove):
        retention.configure_retention_source(lambda: retention.RecordRetention(0, 0))
        runtime.reset()  # the fake platform has nothing for reset_all to clear

        remove()
        monkeypatch.setattr(runtime, "_active_platform", FakePlatform())
        _configure_retention(event_log_days=30, jobs_days=0)
        retention.prune_expired_records()

        assert self._left(db) == (0, 1)


class TestScheduledRetentionPrune:
    """APScheduler logs whatever a job raises at ERROR with a traceback, so the scheduled prune never raises."""

    def test_a_stopped_database_is_a_warning_without_a_traceback(
        self, platform, unreachable_session_factory, monkeypatch, caplog
    ):
        _configure_retention(event_log_days=30, jobs_days=0)
        monkeypatch.setattr(retention.jasil_orm, "get_sessionmaker", lambda: unreachable_session_factory)

        with caplog.at_level("INFO", logger="jasil"):
            retention._prune_scheduled()

        assert [record.levelname for record in caplog.records] == ["WARNING", "WARNING"]
        assert caplog.records[-1].getMessage() == "Scheduled retention prune failed; the database is unavailable"
        assert all(record.exc_info is None for record in caplog.records)

    def test_a_defect_is_an_error_with_a_traceback(self, platform, session_factory, monkeypatch, caplog):
        import jasil.event_log.crud as event_log_crud

        _configure_retention(event_log_days=30, jobs_days=0)
        defect = RuntimeError("bug")

        def failing(*_args, **_kwargs):
            raise defect

        monkeypatch.setattr(event_log_crud, "delete_events_before", failing)

        with caplog.at_level("INFO", logger="jasil"):
            retention._prune_scheduled()

        assert caplog.records[-1].levelname == "ERROR"
        assert caplog.records[-1].getMessage() == "Scheduled retention prune failed"
        assert caplog.records[-1].exc_info[1] is defect


class TestScheduleRetentionMaintenance:
    """Retention is scheduled separately from durable jobs, because it also
    prunes the event_log — a deployment that never enabled jobs still needs it."""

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

    async def test_it_registers_the_prune(self, scheduler):
        retention.schedule_retention_maintenance(scheduler)

        assert [job.id for job in scheduler.get_jobs()] == [retention._PRUNE_JOB_ID]

    async def test_the_registered_job_is_the_prune(self, scheduler):
        retention.schedule_retention_maintenance(scheduler)

        assert scheduler.get_jobs()[0].func is retention._prune_scheduled

    async def test_registering_twice_replaces_rather_than_duplicates(self, scheduler):
        """Otherwise a re-entrant startup would prune twice per interval."""
        retention.schedule_retention_maintenance(scheduler)

        retention.schedule_retention_maintenance(scheduler)

        assert len(scheduler.get_jobs()) == 1

    async def test_it_runs_once_at_startup_by_default(self, scheduler):
        """A daily interval alone means a process redeployed daily never prunes."""
        retention.schedule_retention_maintenance(scheduler)

        assert scheduler.get_jobs()[0].next_run_time <= datetime.now(UTC)

    async def test_the_startup_run_can_be_declined(self, scheduler):
        retention.schedule_retention_maintenance(scheduler, run_at_startup=False)

        assert scheduler.get_jobs()[0].next_run_time > datetime.now(UTC)

    async def test_a_startup_run_the_scheduler_reaches_late_still_runs(self, monkeypatch):
        """A host may start its scheduler long after registering the job, and the next run is an interval away."""
        ran = asyncio.Event()
        outcomes = []

        def record(event):
            outcomes.append(event.code)
            ran.set()

        monkeypatch.setattr(retention, "_prune_scheduled", lambda: None)
        scheduler = AsyncIOScheduler()
        scheduler.add_listener(record, EVENT_JOB_EXECUTED | EVENT_JOB_MISSED | EVENT_JOB_ERROR)
        retention.schedule_retention_maintenance(scheduler)
        scheduler.get_jobs()[0].modify(next_run_time=datetime.now(UTC) - timedelta(minutes=1))

        scheduler.start()
        try:
            await asyncio.wait_for(ran.wait(), timeout=5)
        finally:
            scheduler.shutdown(wait=False)

        assert outcomes == [EVENT_JOB_EXECUTED]


class TestLocalStorage:
    @pytest.fixture
    def storage(self, tmp_path):
        return LocalStorage(str(tmp_path), clock=SystemClock(), url_prefix="/media")

    def test_a_key_component_too_long_for_the_filesystem_is_simply_absent_from_a_plain_area(self, tmp_path):
        """No file can have that name, so looking for one is not an outage."""
        storage = LocalStorage(str(tmp_path), clock=SystemClock(), plain_areas=frozenset({"plain"}))
        (tmp_path / "plain").mkdir()  # the filesystem only reports a long name inside an existing directory
        key = "x" * 300

        assert storage.get("plain", key) is None
        assert storage.exists("plain", key) is False
        assert storage.stat("plain", key) is None
        storage.delete("plain", key)

    def test_a_blob_round_trips(self, storage):
        storage.save("thumbnails", "1.webp", b"bytes")

        assert storage.get("thumbnails", "1.webp") == b"bytes"

    def test_saving_returns_the_key(self, storage):
        assert storage.save("thumbnails", "1.webp", b"x") == "1.webp"

    def test_plain_area_round_trips_through_visible_paths_without_identity_files(self, tmp_path):
        storage = LocalStorage(str(tmp_path), clock=SystemClock(), plain_areas=frozenset({"activity_files"}))
        area = tmp_path / "activity_files"
        path = area / "processed" / "42.fit"

        storage.save("activity_files", "processed/42.fit", b"activity")

        assert path.read_bytes() == b"activity"
        assert storage._resolve_area("activity_files").exists() is False
        assert not any(path.parent.glob("*.key"))
        assert not (tmp_path / "activity_files" / "processed" / storage_local._OBJECT_KEY_FILE).exists()
        assert storage.get("activity_files", "processed/42.fit") == b"activity"
        assert storage.open_stream("activity_files", "processed/42.fit").read() == b"activity"
        assert storage.stat("activity_files", "processed/42.fit").size == len(b"activity")
        assert storage.exists("activity_files", "processed/42.fit") is True
        assert storage.list_keys("activity_files") == ["processed/42.fit"]
        assert storage.serve("activity_files", "processed/42.fit") == ServeFile(path)
        assert storage.url("activity_files", "processed/42.fit") == "/activity_files/processed/42.fit"

    def test_plain_area_supports_streams_copy_and_prefix_deletion(self, tmp_path):
        storage = LocalStorage(str(tmp_path), clock=SystemClock(), plain_areas=frozenset({"activity_files", "archive"}))
        storage.save_stream("activity_files", "processed/42.fit", io.BytesIO(b"activity"))

        storage.copy("activity_files", "processed/42.fit", "archive", "42.fit")

        assert storage.get("archive", "42.fit") == b"activity"
        assert storage.delete_prefix("activity_files", "processed") == 1
        assert storage.list_keys("activity_files") == []

    def test_plain_area_uploads_commit_to_the_plain_layout(self, tmp_path):
        storage = LocalStorage(str(tmp_path), clock=SystemClock(), plain_areas=frozenset({"activity_files"}))
        session = storage.begin_upload("activity_files", "processed/42.fit")
        part = _upload_part(storage, session, 1, b"activity")

        assert storage.complete_upload(session, [part]) == len(b"activity")

        assert (tmp_path / "activity_files" / "processed" / "42.fit").read_bytes() == b"activity"
        assert storage.get("activity_files", "processed/42.fit") == b"activity"

    @pytest.mark.parametrize(
        ("first_key", "second_key"),
        [("a", "a/b"), ("a/b", "a")],
    )
    def test_plain_area_rejects_file_and_directory_key_conflicts(self, tmp_path, first_key, second_key):
        storage = LocalStorage(str(tmp_path), clock=SystemClock(), plain_areas=frozenset({"activity_files"}))
        storage.save("activity_files", first_key, b"first")

        with pytest.raises(StorageKeyConflictError, match="file/directory conflict"):
            storage.save("activity_files", second_key, b"second")

        assert storage.get("activity_files", first_key) == b"first"
        assert storage.exists("activity_files", second_key) is False

    @pytest.mark.parametrize("probe", ["exists", "is_dir"])
    def test_plain_conflict_checks_translate_filesystem_errors(self, tmp_path, monkeypatch, probe):
        storage = LocalStorage(str(tmp_path), clock=SystemClock(), plain_areas=frozenset({"activity_files"}))
        conflict_parent = tmp_path / "activity_files" / "a"
        conflict_parent.mkdir(parents=True)
        original_probe = getattr(Path, probe)

        def fail_conflict_probe(path):
            if path == conflict_parent:
                raise PermissionError("permission denied")
            return original_probe(path)

        monkeypatch.setattr(Path, probe, fail_conflict_probe)

        with pytest.raises(StorageBackendUnavailableError) as excinfo:
            storage.save("activity_files", "a/b", b"child")

        assert isinstance(excinfo.value.__cause__, PermissionError)
        assert excinfo.value.transient is True

    def test_plain_stream_write_rejects_file_and_directory_key_conflicts(self, tmp_path):
        storage = LocalStorage(str(tmp_path), clock=SystemClock(), plain_areas=frozenset({"activity_files"}))
        storage.save("activity_files", "a", b"parent")

        with pytest.raises(StorageKeyConflictError, match="file/directory conflict"):
            storage.save_stream("activity_files", "a/b", io.BytesIO(b"child"))

        assert storage.get("activity_files", "a") == b"parent"

    def test_failed_plain_stream_write_does_not_leave_conflicting_directories(self, tmp_path):
        storage = LocalStorage(str(tmp_path), clock=SystemClock(), plain_areas=frozenset({"activity_files"}))

        with pytest.raises(StorageSizeLimitError):
            storage.save_stream("activity_files", "a/b", io.BytesIO(b"too large"), max_bytes=1)

        assert storage.list_keys("activity_files") == []
        assert storage.save("activity_files", "a", b"parent") == "a"

    def test_plain_upload_completion_rechecks_key_conflicts(self, tmp_path):
        storage = LocalStorage(str(tmp_path), clock=SystemClock(), plain_areas=frozenset({"activity_files"}))
        session = storage.begin_upload("activity_files", "a/b")
        part = _upload_part(storage, session, 1, b"child")
        storage.save("activity_files", "a", b"parent")

        with pytest.raises(StorageKeyConflictError, match="file/directory conflict"):
            storage.complete_upload(session, [part])

        assert storage.get("activity_files", "a") == b"parent"
        storage.abort_upload(session)

    def test_failed_plain_upload_completion_does_not_leave_conflicting_directories(self, tmp_path):
        storage = LocalStorage(str(tmp_path), clock=SystemClock(), plain_areas=frozenset({"activity_files"}))
        session = storage.begin_upload("activity_files", "a/b")
        part = _upload_part(storage, session, 1, b"child")
        invalid_part = PartRef(part_number=part.part_number, size=part.size, validator="wrong")

        with pytest.raises(StorageUploadSessionError):
            storage.complete_upload(session, [invalid_part])

        assert storage.list_keys("activity_files") == []
        assert storage.save("activity_files", "a", b"parent") == "a"
        storage.abort_upload(session)

    def test_plain_area_refuses_to_create_a_conflict_with_an_opaque_fallback(self, tmp_path):
        opaque = LocalStorage(str(tmp_path), clock=SystemClock())
        opaque.save("activity_files", "a/b", b"child")
        storage = LocalStorage(str(tmp_path), clock=SystemClock(), plain_areas=frozenset({"activity_files"}))

        with pytest.raises(StorageKeyConflictError, match="file/directory conflict"):
            storage.save("activity_files", "a", b"parent")

        assert storage.get("activity_files", "a/b") == b"child"

    def test_plain_area_refuses_a_nested_opaque_ancestor(self, tmp_path):
        opaque = LocalStorage(str(tmp_path), clock=SystemClock())
        opaque.save("activity_files", "a/b", b"parent")
        storage = LocalStorage(str(tmp_path), clock=SystemClock(), plain_areas=frozenset({"activity_files"}))

        with pytest.raises(StorageKeyConflictError, match="file/directory conflict"):
            storage.save("activity_files", "a/b/c", b"child")

    def test_plain_area_reads_lists_and_migrates_opaque_objects_on_overwrite(self, tmp_path):
        opaque = LocalStorage(str(tmp_path), clock=SystemClock())
        opaque.save("activity_files", "processed/42.fit", b"old")
        storage = LocalStorage(str(tmp_path), clock=SystemClock(), plain_areas=frozenset({"activity_files"}))
        opaque_path = opaque._resolve("activity_files", "processed/42.fit")

        assert storage.get("activity_files", "processed/42.fit") == b"old"
        with storage.open_stream("activity_files", "processed/42.fit") as stream:
            assert stream.read() == b"old"
        assert storage.stat("activity_files", "processed/42.fit").size == 3
        assert storage.exists("activity_files", "processed/42.fit") is True
        assert storage.list_keys("activity_files") == ["processed/42.fit"]
        assert storage.serve("activity_files", "processed/42.fit") == ServeFile(opaque_path)
        assert ".jasil-objects/v1/" in storage.url("activity_files", "processed/42.fit")

        storage.save("activity_files", "processed/42.fit", b"new")

        plain_path = tmp_path / "activity_files" / "processed" / "42.fit"
        assert plain_path.read_bytes() == b"new"
        assert storage.get("activity_files", "processed/42.fit") == b"new"
        assert opaque_path.exists() is False

    def test_plain_stream_overwrite_migrates_an_opaque_object(self, tmp_path):
        opaque = LocalStorage(str(tmp_path), clock=SystemClock())
        opaque.save("activity_files", "processed/42.fit", b"old")
        storage = LocalStorage(str(tmp_path), clock=SystemClock(), plain_areas=frozenset({"activity_files"}))
        opaque_path = opaque._resolve("activity_files", "processed/42.fit")

        storage.save_stream("activity_files", "processed/42.fit", io.BytesIO(b"new"))

        assert (tmp_path / "activity_files" / "processed" / "42.fit").read_bytes() == b"new"
        assert opaque_path.exists() is False

    def test_plain_upload_overwrite_migrates_an_opaque_object(self, tmp_path):
        opaque = LocalStorage(str(tmp_path), clock=SystemClock())
        opaque.save("activity_files", "processed/42.fit", b"old")
        storage = LocalStorage(str(tmp_path), clock=SystemClock(), plain_areas=frozenset({"activity_files"}))
        opaque_path = opaque._resolve("activity_files", "processed/42.fit")
        session = storage.begin_upload("activity_files", "processed/42.fit")
        part = _upload_part(storage, session, 1, b"new")

        storage.complete_upload(session, [part])

        assert (tmp_path / "activity_files" / "processed" / "42.fit").read_bytes() == b"new"
        assert opaque_path.exists() is False

    def test_plain_area_delete_removes_an_opaque_only_copy(self, tmp_path):
        opaque = LocalStorage(str(tmp_path), clock=SystemClock())
        opaque.save("activity_files", "processed/42.fit", b"old")
        storage = LocalStorage(str(tmp_path), clock=SystemClock(), plain_areas=frozenset({"activity_files"}))
        opaque_path = opaque._resolve("activity_files", "processed/42.fit")

        storage.delete("activity_files", "processed/42.fit")

        assert opaque_path.exists() is False
        assert storage.exists("activity_files", "processed/42.fit") is False

    def test_plain_area_delete_reports_opaque_removal_failures(self, tmp_path, monkeypatch):
        opaque = LocalStorage(str(tmp_path), clock=SystemClock())
        opaque.save("activity_files", "processed/42.fit", b"old")
        storage = LocalStorage(str(tmp_path), clock=SystemClock(), plain_areas=frozenset({"activity_files"}))
        opaque_path = opaque._resolve("activity_files", "processed/42.fit")
        original_rename = os.rename

        def fail_opaque_rename(source, destination):
            if source == opaque_path.parent:
                raise OSError("storage unavailable")
            original_rename(source, destination)

        monkeypatch.setattr(os, "rename", fail_opaque_rename)

        with pytest.raises(StorageBackendUnavailableError):
            storage.delete("activity_files", "processed/42.fit")

        assert storage.exists("activity_files", "processed/42.fit") is True

    def test_plain_stream_temporary_file_is_not_listed(self, tmp_path, monkeypatch):
        storage = LocalStorage(str(tmp_path), clock=SystemClock(), plain_areas=frozenset({"activity_files"}))
        original_replace = os.replace

        def inspect_before_replace(source, destination):
            assert Path(source).is_relative_to(storage._upload_root())
            assert storage.list_keys("activity_files") == []
            return original_replace(source, destination)

        monkeypatch.setattr(os, "replace", inspect_before_replace)

        storage.save_stream("activity_files", "42.fit", io.BytesIO(b"activity"))

        assert storage.list_keys("activity_files") == ["42.fit"]

    def test_plain_temporary_names_cannot_be_addressed_as_objects(self, tmp_path):
        storage = LocalStorage(str(tmp_path), clock=SystemClock(), plain_areas=frozenset({"activity_files"}))
        temporary_key = f"{storage_local._WRITE_TEMP_PREFIX}{'a' * 32}.tmp"

        with pytest.raises(ValueError, match="reserved local staging name"):
            storage.save("activity_files", temporary_key, b"not an object")

    def test_plain_upload_temporary_file_is_not_listed(self, tmp_path, monkeypatch):
        storage = LocalStorage(str(tmp_path), clock=SystemClock(), plain_areas=frozenset({"activity_files"}))
        session = storage.begin_upload("activity_files", "42.fit")
        part = _upload_part(storage, session, 1, b"activity")
        original_replace = os.replace

        def inspect_before_replace(source, destination):
            assert Path(source).is_relative_to(storage._upload_root())
            assert storage.list_keys("activity_files") == []
            return original_replace(source, destination)

        monkeypatch.setattr(os, "replace", inspect_before_replace)

        storage.complete_upload(session, [part])

        assert storage.list_keys("activity_files") == ["42.fit"]

    def test_cleanup_removes_abandoned_plain_write_temporary_files(self, tmp_path):
        storage = LocalStorage(str(tmp_path), clock=SystemClock(), plain_areas=frozenset({"activity_files"}))
        staging_root = storage._upload_root()
        staging_root.mkdir()
        temporary_file = staging_root / f"{storage_local._WRITE_TEMP_PREFIX}{'a' * 32}.tmp"
        temporary_file.write_bytes(b"partial")
        os.utime(temporary_file, (0, 0))

        assert storage.cleanup_uploads(older_than_epoch=1) == 0
        assert temporary_file.exists() is False

    def test_plain_save_is_atomic_when_replacement_fails(self, tmp_path, monkeypatch):
        storage = LocalStorage(str(tmp_path), clock=SystemClock(), plain_areas=frozenset({"activity_files"}))
        storage.save("activity_files", "42.fit", b"old")
        original_replace = os.replace

        def fail_replace(source, destination):
            if destination == tmp_path / "activity_files" / "42.fit":
                raise OSError("storage unavailable")
            original_replace(source, destination)

        monkeypatch.setattr(os, "replace", fail_replace)

        with pytest.raises(StorageBackendUnavailableError):
            storage.save("activity_files", "42.fit", b"new")

        assert (tmp_path / "activity_files" / "42.fit").read_bytes() == b"old"
        temporary_pattern = f"{storage_local._WRITE_TEMP_PREFIX}*"
        assert list((tmp_path / "activity_files").glob(temporary_pattern)) == []
        assert list(storage._upload_root().glob(temporary_pattern)) == []

    def test_opaque_save_is_atomic_when_replacement_fails(self, tmp_path, monkeypatch):
        """An overwrite that fails part-way must leave the previous object, never a torn new one."""
        storage = LocalStorage(str(tmp_path), clock=SystemClock())
        storage.save("avatars", "42.webp", b"old")
        payload = storage._resolve("avatars", "42.webp")
        original_replace = os.replace

        def fail_replace(source, destination):
            if Path(destination) == payload:
                raise OSError("storage unavailable")
            original_replace(source, destination)

        monkeypatch.setattr(os, "replace", fail_replace)

        with pytest.raises(StorageBackendUnavailableError):
            storage.save("avatars", "42.webp", b"new")

        assert storage.get("avatars", "42.webp") == b"old"
        assert sorted(path.name for path in payload.parent.iterdir()) == sorted(["key", payload.name])

    def test_plain_area_delete_removes_plain_and_opaque_copies(self, tmp_path):
        storage = LocalStorage(str(tmp_path), clock=SystemClock(), plain_areas=frozenset({"activity_files"}))
        storage.save("activity_files", "processed/42.fit", b"plain")
        opaque = LocalStorage(str(tmp_path), clock=SystemClock())
        opaque.save("activity_files", "processed/42.fit", b"opaque")
        opaque_path = opaque._resolve("activity_files", "processed/42.fit")

        storage.delete("activity_files", "processed/42.fit")

        assert not (tmp_path / "activity_files" / "processed" / "42.fit").exists()
        assert opaque_path.exists() is False
        assert storage.exists("activity_files", "processed/42.fit") is False

    def test_plain_area_rejects_symlinked_paths_and_omits_symlinks_from_lists(self, tmp_path):
        storage = LocalStorage(str(tmp_path), clock=SystemClock(), plain_areas=frozenset({"activity_files"}))
        outside = tmp_path / "outside.fit"
        outside.write_bytes(b"outside")
        area = tmp_path / "activity_files"
        area.mkdir()
        (area / "linked.fit").symlink_to(outside)

        with pytest.raises(ValueError, match="symbolic link"):
            storage.get("activity_files", "linked.fit")
        assert storage.list_keys("activity_files") == []

    def test_plain_area_rejects_a_symlinked_directory_component(self, tmp_path):
        storage = LocalStorage(str(tmp_path), clock=SystemClock(), plain_areas=frozenset({"activity_files"}))
        outside = tmp_path / "outside"
        outside.mkdir()
        (tmp_path / "activity_files").mkdir()
        (tmp_path / "activity_files" / "processed").symlink_to(outside, target_is_directory=True)

        with pytest.raises(ValueError, match="symbolic link"):
            storage.save("activity_files", "processed/42.fit", b"unsafe")

    def test_plain_delete_prefix_rejects_a_symlinked_prefix(self, tmp_path):
        storage = LocalStorage(str(tmp_path), clock=SystemClock(), plain_areas=frozenset({"activity_files"}))
        outside = tmp_path / "outside"
        outside.mkdir()
        area = tmp_path / "activity_files"
        area.mkdir()
        (area / "linked").symlink_to(outside, target_is_directory=True)

        with pytest.raises(ValueError, match="symbolic link"):
            storage.delete_prefix("activity_files", "linked")

    @pytest.mark.parametrize("operation", ["save", "save_stream", "complete_upload"])
    def test_plain_writes_support_long_filename_components(self, tmp_path, operation):
        storage = LocalStorage(str(tmp_path), clock=SystemClock(), plain_areas=frozenset({"activity_files"}))
        key = "x" * 240

        if operation == "save":
            storage.save("activity_files", key, b"payload")
        elif operation == "save_stream":
            storage.save_stream("activity_files", key, io.BytesIO(b"payload"))
        else:
            session = storage.begin_upload("activity_files", key)
            part = _upload_part(storage, session, 1, b"payload")
            storage.complete_upload(session, [part])

        assert storage.get("activity_files", key) == b"payload"

    @pytest.mark.parametrize("operation", ["save", "save_stream", "complete_upload"])
    def test_plain_writes_recreate_a_parent_removed_before_atomic_replace(self, tmp_path, monkeypatch, operation):
        storage = LocalStorage(str(tmp_path), clock=SystemClock(), plain_areas=frozenset({"activity_files"}))
        key = "processed/42.fit"
        destination = tmp_path / "activity_files" / key
        payload = b"activity"

        def write():
            if operation == "save":
                storage.save("activity_files", key, payload)
            elif operation == "save_stream":
                storage.save_stream("activity_files", key, io.BytesIO(payload))
            else:
                session = storage.begin_upload("activity_files", key)
                part = _upload_part(storage, session, 1, payload)
                storage.complete_upload(session, [part])

        original_replace = os.replace
        replaced = False

        def remove_parent_then_replace(source, target):
            nonlocal replaced
            if target == destination and not replaced:
                target.parent.rmdir()
                replaced = True
                raise FileNotFoundError("destination parent was concurrently removed")
            return original_replace(source, target)

        monkeypatch.setattr(os, "replace", remove_parent_then_replace)

        write()

        assert storage.get("activity_files", key) == payload

    def test_plain_area_rejects_traversal(self, tmp_path):
        storage = LocalStorage(str(tmp_path), clock=SystemClock(), plain_areas=frozenset({"activity_files"}))

        with pytest.raises(ValueError, match="escapes base directory"):
            storage.save("activity_files", "../outside.fit", b"unsafe")

        assert not (tmp_path.parent / "outside.fit").exists()

    def test_streaming_and_byte_writes_use_the_same_file_permissions(self, storage, tmp_path):
        storage.save("thumbnails", "bytes.webp", b"x")
        storage.save_stream("thumbnails", "stream.webp", io.BytesIO(b"x"))

        byte_mode = storage._resolve("thumbnails", "bytes.webp").stat().st_mode & 0o777
        stream_mode = storage._resolve("thumbnails", "stream.webp").stat().st_mode & 0o777
        assert stream_mode == byte_mode

    def test_a_negative_stream_limit_creates_no_private_object_state(self, storage, tmp_path):
        with pytest.raises(ValueError, match="must not be negative"):
            storage.save_stream("thumbnails", "stream.webp", io.BytesIO(b"x"), max_bytes=-1)

        assert (tmp_path / storage_local._OBJECTS_DIRECTORY).exists() is False

    def test_a_symlinked_key_identity_is_not_followed_or_listed(self, storage, tmp_path):
        storage.save("thumbnails", "original.webp", b"original")
        payload = storage._resolve("thumbnails", "original.webp")
        key_file = payload.parent / storage_local._OBJECT_KEY_FILE
        key_file.unlink()
        outside = tmp_path / "outside-key"
        outside.write_text("original.webp")
        key_file.symlink_to(outside)

        with pytest.raises(StorageBackendUnavailableError, match="unsafe") as excinfo:
            storage.get("thumbnails", "original.webp")
        assert excinfo.value.transient is False  # tampering is no outage: retrying cannot repair it
        assert storage.list_keys("thumbnails") == []

    def test_an_identity_file_that_is_not_utf8_is_a_refusal(self, storage):
        storage.save("thumbnails", "original.webp", b"original")
        payload = storage._resolve("thumbnails", "original.webp")
        (payload.parent / storage_local._OBJECT_KEY_FILE).write_bytes(b"\xff\xfe")

        with pytest.raises(StorageBackendUnavailableError, match="identity is not valid") as excinfo:
            storage.get("thumbnails", "original.webp")

        assert excinfo.value.transient is False  # corrupt state is no outage: retrying cannot repair it

    def test_listing_refuses_a_symlinked_area_identity(self, storage, tmp_path):
        storage.save("thumbnails", "original.webp", b"original")
        area_file = storage._resolve_area("thumbnails").parent / storage_local._OBJECT_AREA_FILE
        area_file.unlink()
        outside = tmp_path / "outside-area"
        outside.write_text("thumbnails")
        area_file.symlink_to(outside)

        with pytest.raises(StorageBackendUnavailableError, match="area identity path is unsafe") as excinfo:
            storage.list_keys("thumbnails")
        assert excinfo.value.transient is False

    def test_listing_refuses_an_area_identity_naming_another_area(self, storage):
        storage.save("thumbnails", "original.webp", b"original")
        area_file = storage._resolve_area("thumbnails").parent / storage_local._OBJECT_AREA_FILE
        area_file.write_text("avatars")

        with pytest.raises(StorageBackendUnavailableError, match="area identity does not match") as excinfo:
            storage.list_keys("thumbnails")
        assert excinfo.value.transient is False

    def test_a_plain_area_never_follows_a_symlink_out_of_the_base_directory(self, tmp_path):
        base = tmp_path / "data"
        outside = tmp_path / "outside"
        base.mkdir()
        outside.mkdir()
        (base / "activity_files").symlink_to(outside, target_is_directory=True)
        storage = LocalStorage(str(base), clock=SystemClock(), plain_areas=frozenset({"activity_files"}))

        with pytest.raises(ValueError, match="escapes base directory"):
            storage.save("activity_files", "a.fit", b"x")

        assert list(outside.iterdir()) == []

    def test_a_symlinked_area_identity_blocks_new_writes(self, storage, tmp_path):
        storage.save("thumbnails", "original.webp", b"original")
        area_file = storage._resolve_area("thumbnails").parent / storage_local._OBJECT_AREA_FILE
        area_file.unlink()
        outside = tmp_path / "outside-area"
        outside.write_text("thumbnails")
        area_file.symlink_to(outside)

        with pytest.raises(StorageBackendUnavailableError, match="unsafe"):
            storage.save("thumbnails", "other.webp", b"other")

    def test_a_tampered_key_identity_blocks_reads_and_overwrites(self, storage):
        storage.save("thumbnails", "original.webp", b"original")
        payload = storage._resolve("thumbnails", "original.webp")
        (payload.parent / storage_local._OBJECT_KEY_FILE).write_text("different.webp")

        with pytest.raises(StorageBackendUnavailableError, match="does not match"):
            storage.get("thumbnails", "original.webp")
        with pytest.raises(StorageBackendUnavailableError, match="does not match"):
            storage.save("thumbnails", "original.webp", b"replacement")

    @pytest.mark.parametrize("component", ["foreign", "c-not-base32!", "c-MZXW6"])
    def test_invalid_private_layout_components_are_not_listed(self, storage, component):
        invalid_object = storage._resolve_area("thumbnails") / component / storage_local._OBJECT_PAYLOAD_FILE
        invalid_object.parent.mkdir(parents=True)
        invalid_object.write_bytes(b"private")
        storage.save("thumbnails", "valid.webp", b"valid")

        assert storage.list_keys("thumbnails") == ["valid.webp"]

    def test_local_stream_errors_are_provider_neutral(self):
        with pytest.raises(StorageBackendUnavailableError) as excinfo:
            storage_local._translate_local_stream_error(OSError("storage unavailable"))

        assert isinstance(excinfo.value.__cause__, OSError)
        assert storage_local._translate_local_stream_error(ValueError("not an I/O failure")) is None

    @pytest.mark.parametrize(
        ("failure", "error"),
        [(RuntimeError("loop"), ValueError), (OSError("storage unavailable"), StorageBackendUnavailableError)],
    )
    def test_object_root_resolution_failures_are_translated(self, storage, monkeypatch, failure, error):
        original_resolve = Path.resolve

        def resolve(path, *args, **kwargs):
            if path == storage._base:
                raise failure
            return original_resolve(path, *args, **kwargs)

        monkeypatch.setattr(Path, "resolve", resolve)

        with pytest.raises(error):
            storage.get("thumbnails", "1.webp")

    def test_a_resolved_path_outside_the_root_is_rejected(self, storage, monkeypatch, tmp_path):
        original_resolve = Path.resolve
        calls = 0

        def resolve(path, *args, **kwargs):
            nonlocal calls
            calls += 1
            if calls == 2:
                return tmp_path.parent / "outside"
            return original_resolve(path, *args, **kwargs)

        monkeypatch.setattr(Path, "resolve", resolve)

        with pytest.raises(ValueError, match="escapes base directory"):
            storage.get("thumbnails", "1.webp")

    def test_regular_file_metadata_failures_are_provider_neutral(self, storage):
        unavailable_path = Mock()
        unavailable_path.stat.side_effect = OSError("storage unavailable")

        with pytest.raises(StorageBackendUnavailableError) as excinfo:
            storage._is_regular_file(unavailable_path)

        assert isinstance(excinfo.value.__cause__, OSError)

    def test_a_file_outside_the_plain_areas_is_not_an_object(self, storage, tmp_path):
        """A file the host keeps under ``base_dir`` must not be servable as an object."""
        stray = tmp_path / "thumbnails" / "stray.webp"
        stray.parent.mkdir()
        stray.write_bytes(b"not an object")

        assert storage.get("thumbnails", "stray.webp") is None
        assert storage.exists("thumbnails", "stray.webp") is False
        assert storage.stat("thumbnails", "stray.webp") is None
        assert storage.list_keys("thumbnails") == []
        with pytest.raises(FileNotFoundError):
            storage.open_stream("thumbnails", "stray.webp")

    def test_deleting_never_touches_a_file_outside_the_plain_areas(self, storage, tmp_path):
        stray = tmp_path / "thumbnails" / "stray.webp"
        stray.parent.mkdir()
        stray.write_bytes(b"not an object")

        storage.delete("thumbnails", "stray.webp")
        storage.save("thumbnails", "stray.webp", b"current")

        assert stray.read_bytes() == b"not an object"
        assert storage.get("thumbnails", "stray.webp") == b"current"

    def test_pruning_tolerates_an_unresolvable_storage_root(self, storage):
        unavailable_base = Mock()
        unavailable_base.resolve.side_effect = OSError("storage unavailable")
        storage._base = unavailable_base

        storage._prune_empty_directories(Path("unused"))

    def test_a_resumable_upload_survives_backend_instances_and_commits_atomically(self, storage, tmp_path):
        storage.save("packages", "release.bin", b"previous")
        session = storage.begin_upload(
            "packages",
            "release.bin",
            max_bytes=5 * 1024 * 1024 + 4,
            content_type="application/octet-stream",
        )
        tail = _upload_part(storage, session, 2, b"tail")
        other_instance = LocalStorage(str(tmp_path), clock=SystemClock(), url_prefix="/media")
        first = _upload_part(other_instance, session, 1, b"a" * session.min_part_size)

        assert storage.get("packages", "release.bin") == b"previous"
        assert storage.list_keys("packages") == ["release.bin"]

        stored = other_instance.complete_upload(session, [first, tail])

        assert stored == session.min_part_size + 4
        assert storage.get("packages", "release.bin") == b"a" * session.min_part_size + b"tail"

    def test_reuploading_a_part_replaces_it_and_invalidates_the_old_reference(self, storage):
        session = storage.begin_upload("packages", "release.bin")
        stale = _upload_part(storage, session, 1, b"old")
        current = _upload_part(storage, session, 1, b"new")

        with pytest.raises(StorageUploadSessionError, match="does not match"):
            storage.complete_upload(session, [stale])

        assert storage.complete_upload(session, [current]) == 3
        assert storage.get("packages", "release.bin") == b"new"

    def test_a_session_size_limit_counts_every_current_part(self, storage):
        session = storage.begin_upload("packages", "release.bin", max_bytes=4)
        _upload_part(storage, session, 1, b"1234")

        with pytest.raises(StorageSizeLimitError, match="max_bytes=4"):
            _upload_part(storage, session, 2, b"5")

        replacement = _upload_part(storage, session, 1, b"12")
        assert storage.complete_upload(session, [replacement]) == 2

    def test_completion_requires_every_part_in_strict_order(self, storage):
        session = storage.begin_upload("packages", "release.bin")
        first = _upload_part(storage, session, 1, b"a" * session.min_part_size)
        second = _upload_part(storage, session, 2, b"tail")

        with pytest.raises(ValueError, match="ordered"):
            storage.complete_upload(session, [second, first])
        with pytest.raises(StorageUploadSessionError, match="every uploaded part"):
            storage.complete_upload(session, [first])

        assert storage.complete_upload(session, [first, second]) == first.size + second.size

    def test_every_non_final_part_must_meet_the_portable_minimum(self, storage):
        session = storage.begin_upload("packages", "release.bin")
        first = _upload_part(storage, session, 1, b"small")
        second = _upload_part(storage, session, 2, b"tail")

        with pytest.raises(ValueError, match="except the last"):
            storage.complete_upload(session, [first, second])

    def test_abort_is_idempotent_and_makes_the_session_terminal(self, storage):
        session = storage.begin_upload("packages", "release.bin")
        part = _upload_part(storage, session, 1, b"partial")

        storage.abort_upload(session)
        storage.abort_upload(session)

        with pytest.raises(StorageUploadSessionError, match="not active"):
            storage.complete_upload(session, [part])
        assert storage.exists("packages", "release.bin") is False

    def test_cleanup_removes_only_sessions_older_than_the_cutoff(self, tmp_path):
        """A session is aged by the clock the storage is given, so a test ages it by advancing that clock."""
        clock = jasil_testing.FixedClock()
        storage = LocalStorage(str(tmp_path), url_prefix="/media", clock=clock)
        old_session = storage.begin_upload("packages", "old.bin")
        clock.advance(10)
        current_session = storage.begin_upload("packages", "current.bin")

        assert storage.cleanup_uploads(older_than_epoch=clock.now().timestamp() - 5) == 1

        with pytest.raises(StorageUploadSessionError, match="not active"):
            _upload_part(storage, old_session, 1, b"old")
        current = _upload_part(storage, current_session, 1, b"current")
        assert storage.complete_upload(current_session, [current]) == 7

    def test_a_symlinked_staged_part_is_rejected(self, storage, tmp_path):
        session = storage.begin_upload("packages", "release.bin")
        outside = tmp_path / "outside"
        outside.write_bytes(b"outside")
        parts = tmp_path / storage_local._UPLOADS_DIRECTORY / session.session_id / storage_local._UPLOAD_PARTS_DIRECTORY
        (parts / "00001.part").symlink_to(outside)

        with pytest.raises(StorageUploadSessionError, match="unsafe"):
            _upload_part(storage, session, 2, b"data")

    def test_a_symlinked_parts_directory_is_rejected(self, storage, tmp_path):
        session = storage.begin_upload("packages", "release.bin")
        session_directory = tmp_path / storage_local._UPLOADS_DIRECTORY / session.session_id
        parts = session_directory / storage_local._UPLOAD_PARTS_DIRECTORY
        parts.rmdir()
        outside = tmp_path / "outside-parts"
        outside.mkdir()
        parts.symlink_to(outside, target_is_directory=True)

        with pytest.raises(StorageUploadSessionError, match="unsafe"):
            _upload_part(storage, session, 1, b"data")

    def test_the_private_staging_area_is_reserved(self, storage):
        with pytest.raises(ValueError, match="reserved"):
            storage.begin_upload(storage_local._UPLOADS_DIRECTORY, "release.bin")

    def test_malformed_and_mismatched_sessions_are_rejected(self, storage):
        session = storage.begin_upload("packages", "release.bin")

        with pytest.raises(StorageUploadSessionError, match="not valid"):
            _upload_part(storage, replace(session, session_id="not-a-uuid"), 1, b"data")
        with pytest.raises(StorageUploadSessionError, match="durable state"):
            _upload_part(storage, replace(session, key="other.bin"), 1, b"data")
        with pytest.raises(StorageUploadSessionError, match="not valid"):
            _upload_part(storage, replace(session, max_parts=session.max_parts - 1), 1, b"data")

    def test_a_symlinked_upload_root_is_rejected(self, tmp_path):
        base = tmp_path / "storage"
        base.mkdir()
        outside = tmp_path / "outside"
        outside.mkdir()
        (base / storage_local._UPLOADS_DIRECTORY).symlink_to(outside, target_is_directory=True)
        storage = LocalStorage(str(base), clock=SystemClock())

        with pytest.raises(StorageBackendUnavailableError, match="unsafe"):
            storage.begin_upload("packages", "release.bin")

    def test_an_upload_root_resolution_failure_is_provider_neutral(self, storage):
        unavailable_base = Mock()
        unavailable_base.resolve.side_effect = OSError("storage unavailable")
        storage._base = unavailable_base

        with pytest.raises(StorageBackendUnavailableError) as excinfo:
            storage._upload_root()

        assert isinstance(excinfo.value.__cause__, OSError)

    def test_a_symlinked_session_manifest_is_rejected(self, storage, tmp_path):
        session = storage.begin_upload("packages", "release.bin")
        manifest = tmp_path / storage_local._UPLOADS_DIRECTORY / session.session_id / storage_local._UPLOAD_MANIFEST
        manifest.unlink()
        outside = tmp_path / "outside.json"
        outside.write_text("{}")
        manifest.symlink_to(outside)

        with pytest.raises(StorageUploadSessionError, match="unsafe"):
            _upload_part(storage, session, 1, b"data")

    def test_a_corrupt_session_manifest_is_rejected(self, storage, tmp_path):
        session = storage.begin_upload("packages", "release.bin")
        manifest = tmp_path / storage_local._UPLOADS_DIRECTORY / session.session_id / storage_local._UPLOAD_MANIFEST
        manifest.write_text("{")

        with pytest.raises(StorageUploadSessionError, match="manifest is invalid"):
            _upload_part(storage, session, 1, b"data")

    def test_a_non_finite_session_timestamp_is_rejected(self, storage, tmp_path):
        session = storage.begin_upload("packages", "release.bin")
        manifest_path = (
            tmp_path / storage_local._UPLOADS_DIRECTORY / session.session_id / storage_local._UPLOAD_MANIFEST
        )
        manifest = json.loads(manifest_path.read_text())
        manifest["created_epoch"] = float("inf")
        manifest_path.write_text(json.dumps(manifest))

        with pytest.raises(StorageUploadSessionError, match="durable state"):
            _upload_part(storage, session, 1, b"data")

    def test_a_manifest_read_failure_is_provider_neutral(self, storage, monkeypatch):
        session = storage.begin_upload("packages", "release.bin")
        monkeypatch.setattr(Path, "read_text", Mock(side_effect=OSError("storage unavailable")))

        with pytest.raises(StorageBackendUnavailableError) as excinfo:
            _upload_part(storage, session, 1, b"data")

        assert isinstance(excinfo.value.__cause__, OSError)

    @pytest.mark.parametrize("staged_name", ["bad.part", "00001.part"])
    def test_invalid_staged_part_state_is_rejected(self, storage, tmp_path, staged_name):
        session = storage.begin_upload("packages", "release.bin")
        parts = tmp_path / storage_local._UPLOADS_DIRECTORY / session.session_id / storage_local._UPLOAD_PARTS_DIRECTORY
        staged = parts / staged_name
        if staged_name == "00001.part":
            staged.mkdir()
            match = "not a file"
        else:
            staged.write_bytes(b"data")
            match = "name is invalid"

        with pytest.raises(StorageUploadSessionError, match=match):
            _upload_part(storage, session, 2, b"data")

    def test_duplicate_staged_part_names_are_rejected(self, storage, tmp_path):
        session = storage.begin_upload("packages", "release.bin")
        parts = tmp_path / storage_local._UPLOADS_DIRECTORY / session.session_id / storage_local._UPLOAD_PARTS_DIRECTORY
        (parts / "00001.part").write_bytes(b"first")
        (parts / "1.part").write_bytes(b"duplicate")

        with pytest.raises(StorageUploadSessionError, match="duplicate"):
            _upload_part(storage, session, 2, b"data")

    @pytest.mark.parametrize("part_number", [0, 10_001])
    def test_part_numbers_outside_the_portable_range_are_rejected(self, storage, part_number):
        session = storage.begin_upload("packages", "release.bin")

        with pytest.raises(ValueError, match="between 1 and 10000"):
            _upload_part(storage, session, part_number, b"data")

    @pytest.mark.parametrize(
        ("parts", "error", "match"),
        [
            ([], ValueError, "At least one"),
            ([PartRef(1, 0, '"etag"')] * 10_001, ValueError, "at most"),
            ([PartRef(1, -1, '"etag"')], ValueError, "size"),
            ([PartRef(1, 0, "")], ValueError, "validator"),
        ],
    )
    def test_completion_validates_part_references_before_reading_staging(self, storage, parts, error, match):
        session = storage.begin_upload("packages", "release.bin")

        with pytest.raises(error, match=match):
            storage.complete_upload(session, parts)

    def test_completion_rechecks_the_total_limit(self, storage):
        session = storage.begin_upload("packages", "release.bin", max_bytes=1)
        part = _upload_part(storage, session, 1, b"x")

        with pytest.raises(StorageSizeLimitError, match="max_bytes=1"):
            storage.complete_upload(session, [replace(part, size=2)])

    def test_an_oversized_part_is_rejected_before_writing(self, storage, monkeypatch):
        monkeypatch.setattr(storage_local, "_UPLOAD_MAX_PART_SIZE", 3)
        session = storage.begin_upload("packages", "release.bin")

        with pytest.raises(StorageSizeLimitError, match="max_part_size=3"):
            _upload_part(storage, session, 1, b"four")

    def test_a_part_staging_failure_is_provider_neutral(self, storage, monkeypatch):
        session = storage.begin_upload("packages", "release.bin")
        original_open = Path.open

        def fail_part_staging(path, *args, **kwargs):
            if path.name.endswith(".tmp"):
                raise OSError("storage unavailable")
            return original_open(path, *args, **kwargs)

        monkeypatch.setattr(Path, "open", fail_part_staging)

        with pytest.raises(StorageBackendUnavailableError) as excinfo:
            _upload_part(storage, session, 1, b"data")

        assert isinstance(excinfo.value.__cause__, OSError)

    def test_a_part_size_change_is_rejected_before_assembly(self, storage, tmp_path):
        session = storage.begin_upload("packages", "release.bin")
        part = _upload_part(storage, session, 1, b"data")
        part_path = (
            tmp_path
            / storage_local._UPLOADS_DIRECTORY
            / session.session_id
            / storage_local._UPLOAD_PARTS_DIRECTORY
            / "00001.part"
        )
        part_path.write_bytes(b"changed")

        with pytest.raises(StorageUploadSessionError, match="size does not match"):
            storage.complete_upload(session, [part])

    @pytest.mark.parametrize(
        ("failure", "error"),
        [(FileNotFoundError(), StorageUploadSessionError), (OSError(), StorageBackendUnavailableError)],
    )
    def test_part_open_failures_are_translated_during_assembly(self, storage, monkeypatch, failure, error):
        session = storage.begin_upload("packages", "release.bin")
        part = _upload_part(storage, session, 1, b"data")
        original_open = Path.open

        def fail_part_open(path, *args, **kwargs):
            if path.name == "00001.part":
                raise failure
            return original_open(path, *args, **kwargs)

        monkeypatch.setattr(Path, "open", fail_part_open)

        with pytest.raises(error):
            storage.complete_upload(session, [part])

    def test_a_completed_object_survives_staging_cleanup_failure(self, storage, monkeypatch, caplog):
        session = storage.begin_upload("packages", "release.bin")
        part = _upload_part(storage, session, 1, b"data")
        monkeypatch.setattr(storage_local.shutil, "rmtree", Mock(side_effect=OSError("storage unavailable")))

        with caplog.at_level("WARNING"):
            assert storage.complete_upload(session, [part]) == 4

        assert storage.get("packages", "release.bin") == b"data"
        assert "Failed to remove" in caplog.text

    def test_an_abort_failure_is_provider_neutral(self, storage, monkeypatch):
        session = storage.begin_upload("packages", "release.bin")
        monkeypatch.setattr(storage_local.shutil, "rmtree", Mock(side_effect=OSError("storage unavailable")))

        with pytest.raises(StorageBackendUnavailableError) as excinfo:
            storage.abort_upload(session)

        assert isinstance(excinfo.value.__cause__, OSError)

    def test_cleanup_requires_a_finite_cutoff(self, storage):
        with pytest.raises(ValueError, match="finite"):
            storage.cleanup_uploads(older_than_epoch=float("nan"))

    def test_cleanup_of_an_uninitialized_backend_is_empty(self, storage):
        assert storage.cleanup_uploads(older_than_epoch=1_000_000_000_000.0) == 0

    def test_cleanup_listing_failures_are_provider_neutral(self, storage, monkeypatch):
        upload_root = Mock()
        upload_root.iterdir.side_effect = OSError("storage unavailable")
        monkeypatch.setattr(storage, "_upload_root", lambda: upload_root)

        with pytest.raises(StorageBackendUnavailableError) as excinfo:
            storage.cleanup_uploads(older_than_epoch=1_000_000_000_000.0)

        assert isinstance(excinfo.value.__cause__, OSError)

    def test_cleanup_ignores_non_session_entries(self, storage, tmp_path):
        upload_root = tmp_path / storage_local._UPLOADS_DIRECTORY
        upload_root.mkdir()
        (upload_root / "not-a-session").write_bytes(b"data")

        assert storage.cleanup_uploads(older_than_epoch=1_000_000_000_000.0) == 0

    def test_cleanup_uses_directory_time_for_a_corrupt_manifest(self, storage, tmp_path):
        session = storage.begin_upload("packages", "release.bin")
        session_directory = tmp_path / storage_local._UPLOADS_DIRECTORY / session.session_id
        (session_directory / storage_local._UPLOAD_MANIFEST).write_text("{")
        os.utime(session_directory, (10.0, 10.0))

        assert storage.cleanup_uploads(older_than_epoch=20.0) == 1

    def test_manifest_timestamp_tampering_cannot_postpone_cleanup(self, tmp_path):
        clock = jasil_testing.FixedClock()
        storage = LocalStorage(str(tmp_path), url_prefix="/media", clock=clock)
        session = storage.begin_upload("packages", "release.bin")
        manifest_path = (
            tmp_path / storage_local._UPLOADS_DIRECTORY / session.session_id / storage_local._UPLOAD_MANIFEST
        )
        manifest = json.loads(manifest_path.read_text())
        manifest["created_epoch"] = 1_000_000_000_000.0
        manifest_path.write_text(json.dumps(manifest))

        assert storage.cleanup_uploads(older_than_epoch=clock.now().timestamp() + 10) == 1

    @pytest.mark.parametrize("failure", [FileNotFoundError(), OSError("storage unavailable")])
    def test_cleanup_handles_removal_races_and_failures(self, storage, monkeypatch, failure):
        storage.begin_upload("packages", "release.bin")
        monkeypatch.setattr(storage_local.shutil, "rmtree", Mock(side_effect=failure))

        if isinstance(failure, FileNotFoundError):
            assert storage.cleanup_uploads(older_than_epoch=1_000_000_000_000.0) == 0
        else:
            with pytest.raises(StorageBackendUnavailableError) as excinfo:
                storage.cleanup_uploads(older_than_epoch=1_000_000_000_000.0)
            assert isinstance(excinfo.value.__cause__, OSError)

    def test_cleanup_attempts_later_sessions_before_reporting_a_failure(self, storage, monkeypatch):
        first = storage.begin_upload("packages", "first.bin")
        second = storage.begin_upload("packages", "second.bin")
        first_path = storage._upload_root() / first.session_id
        second_path = storage._upload_root() / second.session_id
        original_rmtree = storage_local.shutil.rmtree

        def remove(path, *args, **kwargs):
            if path == first_path:
                raise OSError("storage unavailable")
            return original_rmtree(path, *args, **kwargs)

        monkeypatch.setattr(storage_local.shutil, "rmtree", remove)

        with pytest.raises(StorageBackendUnavailableError):
            storage.cleanup_uploads(older_than_epoch=1_000_000_000_000.0)

        assert first_path.exists() is True
        assert second_path.exists() is False

    def test_a_missing_blob_reads_as_none(self, storage):
        assert storage.get("thumbnails", "absent.webp") is None

    def test_existence_is_reported(self, storage):
        assert storage.exists("thumbnails", "1.webp") is False

        storage.save("thumbnails", "1.webp", b"x")

        assert storage.exists("thumbnails", "1.webp") is True

    def test_deleting_removes_the_blob(self, storage):
        storage.save("thumbnails", "1.webp", b"x")

        storage.delete("thumbnails", "1.webp")

        assert storage.exists("thumbnails", "1.webp") is False

    def test_deleting_prunes_empty_directories_but_not_the_storage_root(self, storage, tmp_path):
        storage.save("thumbnails", "nested/1.webp", b"x")

        storage.delete("thumbnails", "nested/1.webp")

        assert (tmp_path / "thumbnails").exists() is False
        assert tmp_path.is_dir()

    def test_deleting_a_missing_blob_is_a_no_op(self, storage):
        storage.delete("thumbnails", "absent.webp")

    def test_areas_are_isolated(self, storage):
        storage.save("thumbnails", "1.webp", b"thumb")
        storage.save("media", "1.webp", b"media")

        assert storage.get("thumbnails", "1.webp") == b"thumb"
        assert storage.get("media", "1.webp") == b"media"

    def test_keys_are_listed_sorted(self, storage):
        for key in ("c.webp", "a.webp", "b.webp"):
            storage.save("thumbnails", key, b"x")

        assert storage.list_keys("thumbnails") == ["a.webp", "b.webp", "c.webp"]

    def test_keys_can_be_filtered_by_prefix(self, storage):
        storage.save("thumbnails", "user-1.webp", b"x")
        storage.save("thumbnails", "other.webp", b"x")

        assert storage.list_keys("thumbnails", prefix="user-") == ["user-1.webp"]

    def test_listing_an_unknown_area_is_empty(self, storage):
        assert storage.list_keys("nothing") == []

    def test_stat_reports_portable_filesystem_metadata(self, storage):
        storage.save("thumbnails", "1.webp", b"bytes", content_type="image/webp")

        metadata = storage.stat("thumbnails", "1.webp")

        assert metadata is not None
        assert metadata.size == 5
        assert metadata.modified_epoch > 0
        assert metadata.content_type is None
        assert metadata.etag is None

    def test_delete_prefix_ignores_a_symlink_outside_the_plain_areas(self, storage, tmp_path):
        storage.save("archive", "keep.webp", b"keep")
        source_area = tmp_path / "thumbnails"
        source_area.mkdir()
        (source_area / "linked").symlink_to(tmp_path / "archive", target_is_directory=True)

        assert storage.delete_prefix("thumbnails", "linked") == 0
        assert storage.list_keys("thumbnails") == []
        assert storage.get("archive", "keep.webp") == b"keep"

    def test_a_directory_has_no_object_metadata(self, storage, tmp_path):
        (tmp_path / "thumbnails" / "directory").mkdir(parents=True)

        assert storage.stat("thumbnails", "directory") is None

    @pytest.mark.parametrize("operation", ["stat", "serve", "delete_prefix"])
    def test_object_inspection_failures_are_provider_neutral(self, storage, monkeypatch, operation):
        unavailable_path = Mock()
        unavailable_path.stat.side_effect = OSError("storage unavailable")
        unavailable_path.open.side_effect = OSError("storage unavailable")
        if operation == "delete_prefix":

            def fail_to_resolve_area(_area):
                error = OSError("storage unavailable")
                raise StorageBackendUnavailableError("Local storage backend is unavailable") from error

            monkeypatch.setattr(storage, "_resolve_area", fail_to_resolve_area)
        else:
            monkeypatch.setattr(storage, "_resolve", lambda _area, _key: unavailable_path)

        with pytest.raises(StorageBackendUnavailableError) as excinfo:
            getattr(storage, operation)("thumbnails", "1.webp")

        assert isinstance(excinfo.value.__cause__, OSError)

    def test_serve_returns_a_readable_absolute_file(self, storage):
        storage.save("thumbnails", "1.webp", b"bytes")

        plan = storage.serve("thumbnails", "1.webp")

        assert isinstance(plan, ServeFile)
        assert plan.path.is_absolute()
        assert plan.path.read_bytes() == b"bytes"

    def test_a_url_is_built_from_the_prefix(self, storage):
        assert storage.url("thumbnails", "1.webp") == _local_object_url(storage, "thumbnails", "1.webp")

    @pytest.mark.parametrize(
        "key",
        [
            "a b.webp",
            "a?b.webp",
            "a#b.webp",
            "100%.webp",
        ],
    )
    def test_a_key_with_url_metacharacters_maps_to_a_safe_physical_url(self, storage, key):
        url = storage.url("thumbnails", key)

        assert url == _local_object_url(storage, "thumbnails", key)
        assert not any(character in url for character in (" ", "?", "#", "%"))

    def test_a_nested_key_maps_to_its_physical_url(self, storage):
        assert storage.url("thumbnails", "2026/01/1.webp") == _local_object_url(
            storage,
            "thumbnails",
            "2026/01/1.webp",
        )

    def test_a_requested_expiry_is_reported_as_ignored(self, storage, caplog):
        """The one place the two storage backends genuinely differ.

        S3 returns a presigned URL that stops working; this backend returns a
        path for the host's own web server and cannot expire it. A caller who
        asked for a lifetime and is silently not getting one would otherwise be
        relying on an authorization control that does not exist.
        """
        with caplog.at_level("WARNING"):
            url = storage.url("thumbnails", "1.webp", expires_in=60)

        assert url == _local_object_url(storage, "thumbnails", "1.webp")
        assert "expires_in=60 was ignored" in caplog.text
        assert "permanent" in caplog.text

    def test_the_expiry_warning_is_logged_once_per_backend(self, storage, caplog):
        """``url`` is called per serialized record; this must not flood the log."""
        with caplog.at_level("WARNING"):
            for index in range(5):
                storage.url("thumbnails", f"{index}.webp", expires_in=60)

        assert caplog.text.count("was ignored") == 1

    def test_not_asking_for_an_expiry_is_quiet(self, storage, caplog):
        """The default means "no opinion", so there is nothing to warn about."""
        with caplog.at_level("WARNING"):
            storage.url("thumbnails", "1.webp")

        assert caplog.text == ""

    def test_response_header_controls_are_reported_as_ignored(self, storage, caplog):
        with caplog.at_level("WARNING"):
            url = storage.url(
                "thumbnails",
                "1.webp",
                download_as="photo.webp",
                content_type="application/octet-stream",
            )

        assert url == _local_object_url(storage, "thumbnails", "1.webp")
        assert "download_as, content_type were ignored" in caplog.text
        assert "permanent" in caplog.text

    def test_serve_and_url_share_one_ignored_control_warning(self, storage, caplog):
        storage.save("thumbnails", "1.webp", b"bytes")

        with caplog.at_level("WARNING"):
            storage.serve("thumbnails", "1.webp", download_as="photo.webp")
            storage.url("thumbnails", "1.webp", download_as="photo.webp")

        assert caplog.text.count("was ignored") == 1

    def test_delete_prefix_prunes_its_empty_parent_directories(self, storage, tmp_path):
        storage.save("thumbnails", "packages/1/a.webp", b"a")

        assert storage.delete_prefix("thumbnails", "packages/1") == 1
        assert (tmp_path / "thumbnails").exists() is False
        assert tmp_path.is_dir()

    def test_delete_prefix_refuses_a_symlink_into_another_area(self, tmp_path):
        storage = LocalStorage(str(tmp_path), clock=SystemClock(), plain_areas=frozenset({"plain"}))
        storage.save("archive", "keep.webp", b"keep")
        source_area = tmp_path / "plain"
        source_area.mkdir()
        (source_area / "linked").symlink_to(tmp_path / "archive", target_is_directory=True)

        with pytest.raises(ValueError, match="symbolic link"):
            storage.delete_prefix("plain", "linked")

        assert storage.get("archive", "keep.webp") == b"keep"

    def test_copy_failures_are_provider_neutral(self, storage, monkeypatch):
        unavailable_path = Mock()
        unavailable_path.stat.side_effect = OSError("storage unavailable")
        monkeypatch.setattr(storage, "_resolve", lambda _area, _key: unavailable_path)

        with pytest.raises(StorageBackendUnavailableError) as excinfo:
            storage.copy("thumbnails", "source.webp", "archive", "destination.webp")

        assert isinstance(excinfo.value.__cause__, OSError)

    def test_a_missing_storage_root_is_not_reported_writable(self, tmp_path):
        storage = LocalStorage(str(tmp_path / "detached-volume"), clock=SystemClock())

        with pytest.raises(StorageBackendUnavailableError):
            storage.check_writable()

    @pytest.mark.parametrize("bad", ["../escape", "/etc/passwd", "a/../../b"])
    @pytest.mark.parametrize("field", ["area", "key"])
    def test_path_traversal_is_refused(self, storage, bad, field):
        """Keys are server-generated, but a stray value must never escape the root."""
        args = {"area": "thumbnails", "key": "1.webp", field: bad}

        with pytest.raises(ValueError, match="escapes base directory"):
            storage.save(args["area"], args["key"], b"x")

    def test_traversal_is_refused_before_any_filesystem_access(self, storage, tmp_path):
        with pytest.raises(ValueError, match="escapes base directory"):
            storage.get("../..", "passwd")

    def test_listing_refuses_a_traversing_area(self, storage):
        with pytest.raises(ValueError, match="escapes base directory"):
            storage.list_keys("../etc")

    @pytest.mark.parametrize("field", ["area", "key"])
    def test_an_empty_segment_is_refused(self, storage, field):
        """An empty segment collapses the path onto the storage root itself."""
        args = {"area": "thumbnails", "key": "1.webp", field: ""}

        with pytest.raises(ValueError, match="must not be empty"):
            storage.save(args["area"], args["key"], b"x")

    def test_an_empty_key_prefix_still_lists_the_area(self, storage):
        """The prefix is optional, unlike the area and the key."""
        storage.save("thumbnails", "1.webp", b"x")

        assert storage.list_keys("thumbnails", "") == ["1.webp"]

    def test_a_nested_key_round_trips(self, storage):
        storage.save("thumbnails", "2026/01/1.webp", b"x")

        assert storage.get("thumbnails", "2026/01/1.webp") == b"x"

    def test_a_nested_key_is_listed_by_its_full_path(self, storage):
        """``save`` creates the directories, so listing only the top level would
        hide the blob here while S3, whose listing is a flat prefix scan,
        returned it."""
        storage.save("thumbnails", "2026/01/1.webp", b"x")
        storage.save("thumbnails", "flat.webp", b"x")

        assert storage.list_keys("thumbnails") == ["2026/01/1.webp", "flat.webp"]

    def test_a_nested_key_can_be_filtered_by_its_leading_path(self, storage):
        storage.save("thumbnails", "2026/01/1.webp", b"x")
        storage.save("thumbnails", "2025/12/9.webp", b"x")

        assert storage.list_keys("thumbnails", prefix="2026/") == ["2026/01/1.webp"]

    def test_an_empty_directory_contributes_no_key(self, storage, tmp_path):
        (tmp_path / "thumbnails" / "empty").mkdir(parents=True)

        assert storage.list_keys("thumbnails") == []

    def test_a_symlink_out_of_the_area_is_not_listed(self, storage, tmp_path):
        """Following one would leak the existence of files outside the root."""
        outside = tmp_path.parent / "secret.txt"
        outside.write_text("secret")
        area = tmp_path / "thumbnails"
        area.mkdir(parents=True)
        (area / "link.webp").symlink_to(outside)

        assert storage.list_keys("thumbnails") == []

    def test_an_in_area_symlink_alias_is_not_listed(self, storage, tmp_path):
        storage.save("thumbnails", "original.webp", b"original")
        original = storage._resolve("thumbnails", "original.webp")
        alias = storage._resolve("thumbnails", "alias.webp")
        alias.parent.mkdir(parents=True)
        alias.symlink_to(original)

        assert storage.list_keys("thumbnails") == ["original.webp"]


class TestRuntimeHandle:
    def test_reading_the_platform_before_startup_explains_the_fix(self, monkeypatch):
        monkeypatch.setattr(runtime, "_active_platform", None)

        with pytest.raises(RuntimeError, match="build_platform must run at startup"):
            runtime.get_active_platform()

    def test_the_published_platform_is_returned(self, monkeypatch):
        installed = FakePlatform()
        monkeypatch.setattr(runtime, "_active_platform", None)

        runtime.set_active_platform(installed)

        assert runtime.get_active_platform() is installed
        monkeypatch.setattr(runtime, "_active_platform", None)


@pytest.mark.skipif(os.name == "nt", reason="Windows cannot open a directory for fsync")
class TestLocalStorageDurability:
    """A rename is only as durable as the bytes behind it and the directory entry it writes.

    Without a sync, a crash after a write returned can leave an empty or missing object on ext4 or XFS.
    """

    @pytest.fixture
    def storage(self, tmp_path):
        return LocalStorage(str(tmp_path), clock=SystemClock(), plain_areas=frozenset({"plain"}))

    @staticmethod
    def _record(monkeypatch, published):
        synced = []
        real = os.fsync

        def recording(descriptor):
            synced.append((stat.S_ISDIR(os.fstat(descriptor).st_mode), published()))
            real(descriptor)

        monkeypatch.setattr(os, "fsync", recording)
        return synced

    @staticmethod
    def _file_then_directory(synced) -> bool:
        """A file synced before the name existed, then a directory synced once it did."""
        return (False, False) in synced and (True, True) in synced[synced.index((False, False)) :]

    @pytest.mark.parametrize("area", ["avatars", "plain"])
    @pytest.mark.parametrize("write", ["save", "save_stream", "complete_upload"])
    def test_an_object_is_synced_before_and_after_it_is_published(self, storage, monkeypatch, area, write):
        session = storage.begin_upload(area, "1.bin") if write == "complete_upload" else None
        part = _upload_part(storage, session, 1, b"data") if session is not None else None
        synced = self._record(monkeypatch, lambda: storage.get(area, "1.bin") is not None)

        if write == "save":
            storage.save(area, "1.bin", b"data")
        elif write == "save_stream":
            storage.save_stream(area, "1.bin", io.BytesIO(b"data"))
        else:
            storage.complete_upload(session, [part])

        assert self._file_then_directory(synced), synced

    def test_the_directories_a_first_write_created_are_made_durable_too(self, storage, monkeypatch, tmp_path):
        """A new directory's name lives in its parent: syncing only the leaf can lose the whole new branch."""
        synced_directories: list[int] = []
        real = os.fsync

        def recording(descriptor):
            if stat.S_ISDIR(os.fstat(descriptor).st_mode):
                synced_directories.append(os.fstat(descriptor).st_ino)
            real(descriptor)

        monkeypatch.setattr(os, "fsync", recording)

        storage.save("avatars", "nested/1.bin", b"data")

        # The base directory already existed; it holds the name of the first directory the write created.
        assert tmp_path.stat().st_ino in synced_directories

    def test_an_upload_part_is_synced_before_and_after_it_is_published(self, storage, monkeypatch):
        session = storage.begin_upload("avatars", "1.bin")
        parts = storage._load_upload_session(session) / storage_local._UPLOAD_PARTS_DIRECTORY
        synced = self._record(monkeypatch, lambda: (parts / "00001.part").exists())

        _upload_part(storage, session, 1, b"data")

        assert self._file_then_directory(synced), synced

    def test_an_upload_session_is_synced_when_it_begins(self, storage, monkeypatch, tmp_path):
        synced = self._record(monkeypatch, lambda: True)

        storage.begin_upload("avatars", "1.bin")

        assert (False, True) in synced and (True, True) in synced


class TestLocalStorageFailedWrites:
    @pytest.fixture
    def storage(self, tmp_path):
        return LocalStorage(str(tmp_path), clock=SystemClock(), plain_areas=frozenset({"plain"}))

    @staticmethod
    def _identity_files(root):
        return [path for path in root.rglob("*") if path.name == storage_local._OBJECT_KEY_FILE]

    def test_a_refused_new_object_leaves_no_identity_files_behind(self, storage, tmp_path):
        """Each rejected upload of a fresh key used to leave a directory pair and a sidecar nothing removes."""
        with pytest.raises(StorageSizeLimitError):
            storage.save_stream("avatars", "fresh.bin", io.BytesIO(b"too long"), max_bytes=3)

        assert self._identity_files(tmp_path) == []
        assert storage.list_keys("avatars") == []

    def test_a_refused_overwrite_keeps_the_object_and_its_identity(self, storage):
        storage.save("avatars", "kept.bin", b"original")

        with pytest.raises(StorageSizeLimitError):
            storage.save_stream("avatars", "kept.bin", io.BytesIO(b"too long"), max_bytes=3)

        assert storage.get("avatars", "kept.bin") == b"original"


class TestLocalStorageListingGuards:
    def test_a_symlink_loop_in_a_plain_area_does_not_break_listing(self, tmp_path):
        storage = LocalStorage(str(tmp_path), clock=SystemClock(), plain_areas=frozenset({"plain"}))
        area = tmp_path / "plain"
        area.mkdir()
        (area / "ok.txt").write_bytes(b"x")
        (area / "loop").symlink_to("loop")

        assert storage.list_keys("plain") == ["ok.txt"]


def _folds(tmp_path: Path, written: str, other: str) -> bool:
    """Whether the filesystem under ``tmp_path`` opens ``written`` for the name ``other``."""
    probe = tmp_path / ".fold-probe"
    probe.mkdir()
    (probe / written).write_bytes(b"")
    try:
        return (probe / other).exists()
    finally:
        (probe / written).unlink()
        probe.rmdir()


class TestLocalStorageNameAliases:
    """A flat layout maps a key straight to a path, and a filesystem that folds letter case (macOS, Windows) or
    Unicode normalization (macOS) opens one file for two keys that S3 keeps apart. A key spelled differently from
    an existing name never reaches it."""

    AREA = "activity_files"

    @pytest.fixture
    def storage(self, tmp_path):
        if not _folds(tmp_path, "probe", "PROBE"):
            pytest.skip("the filesystem keeps names that differ in case apart, so they cannot alias")
        storage = LocalStorage(str(tmp_path / "data"), clock=SystemClock(), plain_areas=frozenset({self.AREA}))
        storage.save(self.AREA, "alice/Report.pdf", b"alice")
        return storage

    def test_a_read_of_another_spelling_finds_nothing(self, storage):
        assert storage.get(self.AREA, "ALICE/report.PDF") is None
        assert not storage.exists(self.AREA, "alice/report.pdf")
        assert storage.stat(self.AREA, "Alice/Report.pdf") is None
        with pytest.raises(FileNotFoundError):
            storage.open_stream(self.AREA, "alice/REPORT.pdf")
        with pytest.raises(FileNotFoundError):
            storage.serve(self.AREA, "ALICE/Report.pdf")

    @pytest.mark.parametrize("key", ["alice/report.PDF", "ALICE/other.pdf"])
    def test_a_write_of_another_spelling_is_a_conflict(self, storage, key):
        with pytest.raises(StorageKeyConflictError, match="another spelling"):
            storage.save(self.AREA, key, b"mallory")
        with pytest.raises(StorageKeyConflictError, match="another spelling"):
            storage.save_stream(self.AREA, key, io.BytesIO(b"mallory"))
        with pytest.raises(StorageKeyConflictError, match="another spelling"):
            storage.begin_upload(self.AREA, key)
        with pytest.raises(StorageKeyConflictError, match="another spelling"):
            storage.copy(self.AREA, "alice/Report.pdf", self.AREA, key)

        assert storage.get(self.AREA, "alice/Report.pdf") == b"alice"
        assert storage.list_keys(self.AREA) == ["alice/Report.pdf"]

    def test_a_delete_of_another_spelling_leaves_the_object(self, storage):
        storage.delete(self.AREA, "ALICE/report.pdf")
        assert storage.delete_prefix(self.AREA, "ALICE") == 0

        assert storage.get(self.AREA, "alice/Report.pdf") == b"alice"

    def test_a_url_for_another_spelling_is_refused(self, storage):
        """The host's web server would serve the existing file for it."""
        with pytest.raises(StorageKeyConflictError, match="another spelling"):
            storage.url(self.AREA, "ALICE/Report.pdf")

    def test_a_key_in_another_unicode_normalization_is_another_key(self, tmp_path):
        composed, decomposed = "café.txt", "café.txt"
        if not _folds(tmp_path, composed, decomposed):
            pytest.skip("the filesystem keeps Unicode normalization forms apart, so they cannot alias")
        storage = LocalStorage(str(tmp_path / "data"), clock=SystemClock(), plain_areas=frozenset({self.AREA}))
        storage.save(self.AREA, composed, b"composed")

        assert storage.get(self.AREA, decomposed) is None
        with pytest.raises(StorageKeyConflictError, match="another spelling"):
            storage.save(self.AREA, decomposed, b"decomposed")
        assert storage.get(self.AREA, composed) == b"composed"


class TestLocalStorageSpellingCheckFailures:
    """The spelling check lists directories; a listing that fails is handled like any other filesystem failure."""

    @staticmethod
    def _failing_listdir(monkeypatch, error: OSError) -> None:
        def listdir(_path):
            raise error

        monkeypatch.setattr(storage_local.os, "listdir", listdir)

    def test_a_directory_that_cannot_be_listed_makes_the_backend_unavailable(self, tmp_path, monkeypatch):
        storage = LocalStorage(str(tmp_path), clock=SystemClock(), plain_areas=frozenset({"plain"}))
        storage.save("plain", "a/b.txt", b"x")
        self._failing_listdir(monkeypatch, PermissionError("denied"))

        with pytest.raises(StorageBackendUnavailableError):
            storage.get("plain", "a/b.txt")
        with pytest.raises(StorageBackendUnavailableError):
            storage.save("plain", "a/b.txt", b"y")

    def test_a_directory_removed_while_it_is_checked_holds_nothing(self, tmp_path, monkeypatch):
        storage = LocalStorage(str(tmp_path), clock=SystemClock(), plain_areas=frozenset({"plain"}))
        storage.save("plain", "a/b.txt", b"x")
        self._failing_listdir(monkeypatch, FileNotFoundError("gone"))

        assert storage.exists("plain", "a/b.txt")


class TestLocalStorageConcurrentDelete:
    """A delete that runs between a writer's preparation and its install must not leave an unreadable payload."""

    @pytest.fixture
    def storage(self, tmp_path):
        return LocalStorage(str(tmp_path), clock=SystemClock(), url_prefix="/media")

    @pytest.mark.parametrize(
        "write",
        [
            pytest.param(lambda storage: storage.save("thumbnails", "1.webp", b"new"), id="save"),
            pytest.param(
                lambda storage: storage.save_stream("thumbnails", "1.webp", io.BytesIO(b"new")), id="save_stream"
            ),
        ],
    )
    def test_the_object_a_writer_published_stays_readable(self, storage, monkeypatch, write):
        storage.save("thumbnails", "1.webp", b"old")
        publish = storage._publish_opaque
        deleted: list[bool] = []

        def delete_then_publish(*args):
            if not deleted:
                deleted.append(True)
                storage.delete("thumbnails", "1.webp")
            publish(*args)

        monkeypatch.setattr(storage, "_publish_opaque", delete_then_publish)

        write(storage)

        monkeypatch.undo()
        assert deleted
        assert storage.get("thumbnails", "1.webp") == b"new"
        assert storage.exists("thumbnails", "1.webp")
        assert storage.list_keys("thumbnails") == ["1.webp"]


def _files_under(root: Path) -> set[str]:
    return {path.relative_to(root).as_posix() for path in root.rglob("*") if path.is_file()}


class TestLocalStoragePlainFirstWriteRace:
    """Two first writes of keys that a case-folding filesystem stores under one name must not overwrite each other:
    exactly one wins and the other raises ``StorageKeyConflictError``."""

    AREA = "activity_files"

    @pytest.fixture
    def storage(self, tmp_path):
        if not _folds(tmp_path, "probe", "PROBE"):
            pytest.skip("the filesystem keeps names that differ in case apart, so they cannot alias")
        return LocalStorage(str(tmp_path / "data"), clock=SystemClock(), plain_areas=frozenset({self.AREA}))

    @staticmethod
    def _after_first_call(monkeypatch, owner, name, action):
        """Run ``action`` once, right after the first call of ``owner.name`` returns."""
        original = getattr(owner, name)
        done: list[bool] = []

        def wrapper(*args, **kwargs):
            result = original(*args, **kwargs)
            if not done:
                done.append(True)
                action()
            return result

        monkeypatch.setattr(owner, name, wrapper)

    def test_a_write_prepared_before_another_spelling_was_stored_loses(self, storage, tmp_path, monkeypatch):
        self._after_first_call(
            monkeypatch, storage, "_prepare_object", lambda: storage.save(self.AREA, "alice/x", b"bob")
        )

        with pytest.raises(StorageKeyConflictError, match="another spelling"):
            storage.save(self.AREA, "Alice/x", b"alice")

        monkeypatch.undo()
        assert storage.get(self.AREA, "alice/x") == b"bob"
        assert _files_under(tmp_path / "data") == {"activity_files/alice/x"}

    def test_a_write_beaten_to_the_file_between_check_and_publish_loses(self, storage, tmp_path, monkeypatch):
        original = storage_local.os.link
        done: list[bool] = []

        def link_after_rival(source, destination, *args, **kwargs):
            if not done:
                done.append(True)
                storage.save(self.AREA, "u/x", b"bob")
            return original(source, destination, *args, **kwargs)

        monkeypatch.setattr(storage_local.os, "link", link_after_rival)

        with pytest.raises(StorageKeyConflictError, match="another spelling"):
            storage.save(self.AREA, "u/X", b"alice")

        monkeypatch.undo()
        assert storage.get(self.AREA, "u/x") == b"bob"
        assert _files_under(tmp_path / "data") == {"activity_files/u/x"}

    def test_a_write_beaten_to_the_directory_loses(self, storage, tmp_path, monkeypatch):
        original = storage_local._make_directories
        done: list[bool] = []

        def mkdir_after_rival(directory):
            if not done:
                done.append(True)
                storage.save(self.AREA, "alice/x", b"bob")
            original(directory)

        monkeypatch.setattr(storage_local, "_make_directories", mkdir_after_rival)

        with pytest.raises(StorageKeyConflictError, match="another spelling"):
            storage.save(self.AREA, "Alice/x", b"alice")

        monkeypatch.undo()
        assert storage.get(self.AREA, "alice/x") == b"bob"
        assert _files_under(tmp_path / "data") == {"activity_files/alice/x"}

    @pytest.mark.parametrize("via", ["save_stream", "complete_upload"])
    def test_streamed_writes_lose_and_leave_no_temporary_file(self, storage, tmp_path, monkeypatch, via):
        if via == "save_stream":

            def write():
                storage.save_stream(self.AREA, "Alice/x", io.BytesIO(b"alice"))
        else:

            def write():
                session = storage.begin_upload(self.AREA, "Alice/x")
                part = _upload_part(storage, session, 1, b"alice")
                storage.complete_upload(session, [part])

        self._after_first_call(
            monkeypatch, storage, "_prepare_object", lambda: storage.save(self.AREA, "alice/x", b"bob")
        )

        with pytest.raises(StorageKeyConflictError, match="another spelling"):
            write()

        monkeypatch.undo()
        assert storage.get(self.AREA, "alice/x") == b"bob"
        assert not [name for name in _files_under(tmp_path / "data") if name.endswith(".tmp")]

    def test_the_same_spelling_still_overwrites(self, storage):
        storage.save(self.AREA, "u/x", b"one")
        storage.save(self.AREA, "u/x", b"two")

        assert storage.get(self.AREA, "u/x") == b"two"


class TestLocalStoragePlainRequiresHardLinks:
    def test_a_filesystem_without_hard_links_cannot_write_a_plain_area(self, tmp_path, monkeypatch):
        storage = LocalStorage(str(tmp_path / "data"), clock=SystemClock(), plain_areas=frozenset({"activity_files"}))

        def refuse(*args, **kwargs):
            raise OSError(errno.EPERM, "hard links are not supported")

        monkeypatch.setattr(storage_local.os, "link", refuse)

        with pytest.raises(StorageBackendUnavailableError):
            storage.save("activity_files", "u/x", b"data")

        monkeypatch.undo()
        assert storage.get("activity_files", "u/x") is None
        assert _files_under(tmp_path / "data") == set()


class TestLocalStoragePlainPublishFailures:
    def test_a_directory_that_cannot_be_listed_when_publishing_leaves_no_temporary_file(self, tmp_path, monkeypatch):
        storage = LocalStorage(str(tmp_path / "data"), clock=SystemClock(), plain_areas=frozenset({"activity_files"}))
        original = storage._prepare_object

        def prepare_then_fail_listing(area, key):
            path = original(area, key)
            monkeypatch.setattr(storage_local.os, "listdir", lambda *_: (_ for _ in ()).throw(PermissionError()))
            return path

        monkeypatch.setattr(storage, "_prepare_object", prepare_then_fail_listing)

        with pytest.raises(StorageBackendUnavailableError):
            storage.save("activity_files", "u/x", b"data")

        monkeypatch.undo()
        assert not [name for name in _files_under(tmp_path / "data") if name.endswith(".tmp")]


class TestLocalStorageRacesOnOneKey:
    """Saves, deletes and reads of one key that overlap: a payload is always seen with the identity beside it."""

    @pytest.fixture
    def storage(self, tmp_path):
        return LocalStorage(str(tmp_path), clock=SystemClock())

    @staticmethod
    def _delete_around_the_identity_check(monkeypatch, storage, key, *, before):
        """Let another process delete the object between this one finding its payload and using it."""
        real, done = storage._verify_object_identity, []

        def verify(*args):
            if done:
                return real(*args)
            done.append(True)
            if before:
                storage.delete("docs", key)
                return real(*args)
            real(*args)
            storage.delete("docs", key)

        monkeypatch.setattr(storage, "_verify_object_identity", verify)

    @pytest.mark.parametrize("before", [True, False])
    def test_two_deletes_of_one_object_both_succeed(self, storage, monkeypatch, before):
        storage.save("docs", "k", b"x")
        self._delete_around_the_identity_check(monkeypatch, storage, "k", before=before)

        storage.delete("docs", "k")

        assert storage.exists("docs", "k") is False

    @pytest.mark.parametrize(
        ("read", "missing"),
        [
            (lambda storage: storage.get("docs", "k"), None),
            (lambda storage: storage.stat("docs", "k"), None),
            (lambda storage: storage.exists("docs", "k"), False),
        ],
        ids=["get", "stat", "exists"],
    )
    def test_an_object_deleted_while_it_is_looked_up_is_missing(self, storage, monkeypatch, read, missing):
        storage.save("docs", "k", b"x")
        self._delete_around_the_identity_check(monkeypatch, storage, "k", before=True)

        assert read(storage) is missing

    def test_an_object_replaced_between_two_looks_at_it_is_found(self, storage, monkeypatch, tmp_path):
        """Its identity is gone at the first look and its payload is back at the second."""
        storage.save("docs", "k", b"old")
        other, read_text, raced = LocalStorage(str(tmp_path), clock=SystemClock()), Path.read_text, []

        def read(path, *args, **kwargs):
            if path == storage._resolve("docs", "k").parent / "key" and not raced:
                raced.append(True)
                other.delete("docs", "k")
                try:
                    return read_text(path, *args, **kwargs)
                finally:
                    other.save("docs", "k", b"new")
            return read_text(path, *args, **kwargs)

        monkeypatch.setattr(Path, "read_text", read)

        assert storage.get("docs", "k") == b"new"
        assert raced

    def test_a_save_that_commits_while_a_delete_removes_the_old_object_survives(self, storage, monkeypatch):
        storage.save("docs", "k", b"v1")
        rename, saved = os.rename, []

        def rename_then_save(source, destination):
            rename(source, destination)
            if not saved:
                saved.append(True)
                storage.save("docs", "k", b"v2")

        monkeypatch.setattr(os, "rename", rename_then_save)

        storage.delete("docs", "k")

        monkeypatch.undo()
        assert saved
        assert storage.get("docs", "k") == b"v2"
        assert storage.list_keys("docs") == ["k"]
        storage.delete("docs", "k")
        assert not storage.exists("docs", "k")

    def test_a_delete_that_cannot_remove_the_bytes_says_so_and_cleanup_removes_them(self, storage, monkeypatch):
        storage.save("docs", "k", b"v1")

        def refuse(*_args, **_kwargs):
            raise PermissionError(errno.EACCES, "refused")

        with monkeypatch.context() as patch:
            patch.setattr(storage_local.shutil, "rmtree", refuse)
            with pytest.raises(StorageBackendUnavailableError):
                storage.delete("docs", "k")

        assert storage.exists("docs", "k") is False
        (left,) = storage._upload_root().iterdir()
        os.utime(left, (0, 0))
        storage.cleanup_uploads(older_than_epoch=1)
        assert not left.exists()

    @staticmethod
    def _upload(storage):
        session = storage.begin_upload("docs", "k")
        storage.complete_upload(session, [_upload_part(storage, session, 1, b"v1")])

    WRITES = (
        pytest.param(lambda storage: storage.save("docs", "k", b"v1"), id="save"),
        pytest.param(lambda storage: storage.save_stream("docs", "k", io.BytesIO(b"v1")), id="save_stream"),
        pytest.param(lambda storage: TestLocalStorageRacesOnOneKey._upload(storage), id="complete_upload"),
    )

    @pytest.mark.parametrize("deleted_before_step", [None, *range(8)])
    @pytest.mark.parametrize("exists", [False, True])
    @pytest.mark.parametrize("write", WRITES)
    def test_a_payload_is_never_seen_without_its_identity(
        self, storage, monkeypatch, tmp_path, write, exists, deleted_before_step
    ):
        """At no filesystem step of a write or a delete, whichever step a second delete of the key runs at."""
        if exists:
            storage.save("docs", "k", b"old")
        other = LocalStorage(str(tmp_path), clock=SystemClock())
        payload = storage._resolve("docs", "k")
        steps, torn = [], []

        def watch(owner, name):
            real = getattr(owner, name)

            def step(*args, **kwargs):
                steps.append(name)
                if len(steps) - 1 == deleted_before_step:
                    other.save("docs", "k", b"rival")
                    other.delete("docs", "k")
                result = real(*args, **kwargs)
                if payload.exists() and not (payload.parent / "key").exists():
                    torn.append(f"{name} {[str(arg) for arg in args]}")
                return result

            monkeypatch.setattr(owner, name, step)

        for owner, name in ((os, "replace"), (os, "rename"), (Path, "unlink")):
            watch(owner, name)

        write(storage)

        assert storage.get("docs", "k") == b"v1"
        storage.delete("docs", "k")
        assert storage.exists("docs", "k") is False
        assert torn == []

    @pytest.mark.parametrize("write", WRITES)
    def test_a_write_whose_object_is_deleted_at_once_leaves_nothing_behind(self, storage, monkeypatch, tmp_path, write):
        install = storage._install_object

        def install_then_delete(*args):
            install(*args)
            storage.delete("docs", "k")

        monkeypatch.setattr(storage, "_install_object", install_then_delete)

        write(storage)

        assert storage.exists("docs", "k") is False
        assert [path.name for path in tmp_path.rglob("*") if path.is_file()] == ["area"]

    @pytest.mark.parametrize("plain_areas", [frozenset(), frozenset({"docs"})], ids=["opaque", "plain"])
    @pytest.mark.parametrize("code", [None, errno.ENOENT, errno.EEXIST, errno.EINVAL])
    @pytest.mark.parametrize("write", WRITES)
    def test_a_write_recreates_a_directory_that_a_delete_prunes_while_it_is_made(
        self, tmp_path, monkeypatch, write, code, plain_areas
    ):
        """``mkdir`` itself fails when the prune hits it half-way; otherwise the rename finds no directory."""
        storage = LocalStorage(str(tmp_path), clock=SystemClock(), plain_areas=plain_areas)
        make_directories, pruned = storage_local._make_directories, set()

        def make_then_prune(directory):
            make_directories(directory)
            if directory not in pruned:
                pruned.add(directory)
                storage._prune_empty_directories(directory)
                if code is not None:
                    raise OSError(code, os.strerror(code))

        monkeypatch.setattr(storage_local, "_make_directories", make_then_prune)

        write(storage)

        assert pruned
        assert storage.get("docs", "k") == b"v1"

    @pytest.mark.parametrize("write", WRITES)
    def test_everything_is_staged_where_cleanup_finds_what_a_crash_leaves(self, storage, monkeypatch, tmp_path, write):
        """A write builds in the staging root all it moves into place, and a delete moves there what it removes."""
        staging, staged = storage._upload_root(), []

        def watch(name):
            real = getattr(os, name)

            def move(source, destination):
                for path, other in ((Path(source), Path(destination)), (Path(destination), Path(source))):
                    if other.is_relative_to(tmp_path / storage_local._OBJECTS_DIRECTORY):
                        staged.append(path)
                real(source, destination)

            monkeypatch.setattr(os, name, move)

        watch("replace")
        watch("rename")

        write(storage)
        storage.delete("docs", "k")

        assert len(staged) == 3  # the area identity, the new object's directory and the deleted one
        for index, path in enumerate(staged):
            assert path.parent == staging
            if index:
                path.mkdir()
            (path / "object" if index else path).write_bytes(b"left by a crash")
            os.utime(path, (0, 0))
        storage.cleanup_uploads(older_than_epoch=1)
        assert [path for path in staged if path.exists()] == []

    def test_a_failed_new_write_does_not_disturb_a_concurrent_save(self, storage):
        class SavesWhileItIsRead(io.BytesIO):
            def read(self, size=-1):
                storage.save("docs", "k", b"v2")
                return super().read(size)

        with pytest.raises(StorageSizeLimitError):
            storage.save_stream("docs", "k", SavesWhileItIsRead(b"too long"), max_bytes=2)

        assert storage.get("docs", "k") == b"v2"
        assert storage.list_keys("docs") == ["k"]

    def test_a_directory_that_cannot_be_moved_into_place_leaves_nothing_behind(self, storage, monkeypatch, tmp_path):
        def refuse(*_args):
            raise PermissionError(errno.EACCES, "refused")

        monkeypatch.setattr(os, "rename", refuse)

        with pytest.raises(StorageBackendUnavailableError):
            storage.save("docs", "k", b"v1")

        assert [path.name for path in tmp_path.rglob("*") if path.is_file()] == ["area"]
        assert list(storage._upload_root().iterdir()) == []


class TestLocalStorageFilesystemFailures:
    """Real filesystem faults, not stubs: a backend that cannot write must say so
    in provider-neutral terms and leave no half-written object behind."""

    @pytest.fixture
    def storage(self, tmp_path):
        return LocalStorage(str(tmp_path), clock=SystemClock(), url_prefix="/media")

    @pytest.fixture
    def read_only(self):
        """Make directories unwritable for the test, restoring them afterwards."""
        if os.name == "nt" or os.geteuid() == 0:
            pytest.skip("needs POSIX permissions enforced on the caller")
        changed: list[tuple[Path, int]] = []

        def lock(path: Path, mode: int = 0o500) -> None:
            changed.append((path, path.stat().st_mode))
            path.chmod(mode)

        yield lock
        for path, mode in reversed(changed):
            path.chmod(mode)

    @staticmethod
    def _leftovers(directory: Path) -> list[str]:
        return [entry.name for entry in directory.iterdir() if entry.name.startswith(".")]

    def test_a_new_key_in_an_unwritable_area_is_unavailable(self, storage, read_only):
        storage.save("thumbnails", "first.webp", b"x")
        keys_directory = storage._resolve("thumbnails", "first.webp").parent.parent.parent
        read_only(keys_directory)

        with pytest.raises(StorageBackendUnavailableError) as excinfo:
            storage.save("thumbnails", "second.webp", b"y")

        assert isinstance(excinfo.value.__cause__, OSError)
        assert storage.get("thumbnails", "second.webp") is None

    def test_an_identity_blocked_by_a_regular_file_is_unavailable(self, storage, tmp_path):
        """A path component that is a file, not a directory, is an I/O fault
        rather than a missing identity."""
        objects = tmp_path / storage_local._OBJECTS_DIRECTORY
        objects.write_bytes(b"not a directory")

        with pytest.raises(StorageBackendUnavailableError) as excinfo:
            storage.save("thumbnails", "1.webp", b"x")

        assert isinstance(excinfo.value.__cause__, OSError)

    def test_overwriting_in_an_unwritable_object_directory_is_unavailable(self, storage, read_only):
        storage.save("thumbnails", "1.webp", b"original")
        object_directory = storage._resolve("thumbnails", "1.webp").parent
        read_only(object_directory)

        with pytest.raises(StorageBackendUnavailableError):
            storage.save("thumbnails", "1.webp", b"replacement")

        assert storage.get("thumbnails", "1.webp") == b"original"
        assert self._leftovers(object_directory) == []

    def test_a_stream_into_an_unwritable_object_directory_is_unavailable(self, storage, read_only):
        storage.save("thumbnails", "1.webp", b"original")
        read_only(storage._resolve("thumbnails", "1.webp").parent)

        with pytest.raises(StorageBackendUnavailableError):
            storage.save_stream("thumbnails", "1.webp", io.BytesIO(b"replacement"))

        assert storage.get("thumbnails", "1.webp") == b"original"

    def test_a_stream_that_cannot_be_committed_leaves_no_temporary_file(self, storage):
        """The commit step fails when a directory squats on the payload path."""
        storage.save("thumbnails", "1.webp", b"original")
        payload = storage._resolve("thumbnails", "1.webp")
        payload.unlink()
        payload.mkdir()

        with pytest.raises(StorageBackendUnavailableError):
            storage.save_stream("thumbnails", "1.webp", io.BytesIO(b"replacement"))

        assert self._leftovers(payload.parent) == []

    def test_a_vanished_key_identity_blocks_reads_as_unavailable(self, storage):
        storage.save("thumbnails", "1.webp", b"x")
        (storage._resolve("thumbnails", "1.webp").parent / storage_local._OBJECT_KEY_FILE).unlink()

        with pytest.raises(StorageBackendUnavailableError, match="identity is unavailable"):
            storage.get("thumbnails", "1.webp")
