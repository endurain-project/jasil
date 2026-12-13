"""``ensure_partitions()`` on a real partitioned audit log: PostgreSQL, MySQL or MariaDB, whichever the suite runs on.

A host stopped for longer than ``partition_days_ahead`` starts with no partition for today, so every audit row
it writes is refused. Skipped on the SQLite developer default, whose log is a plain table. Nothing is mocked:
the migration builds the partitioned table and the routines.

The routines take today from the server's clock, which a test cannot inject. Each test reads the date before the
call it checks, so midnight UTC passing in between does not change the outcome.
"""

import contextlib
import threading
from dataclasses import replace
from datetime import UTC, date, datetime, timedelta

import pytest
from sqlalchemy import create_engine, func, select, text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.orm import sessionmaker

import jasil.audit as jasil_audit
import jasil.audit.maintenance as maintenance
import jasil.orm as jasil_orm
import jasil.runtime as runtime
import jasil.settings as jasil_settings
import jasil.testing as jasil_testing
from jasil import migrations
from jasil.audit import AuditAction, Category, Outcome, Severity
from jasil.audit.models import AuditCheckpoint
from jasil.backends.clock_system import SystemClock
from jasil.backends.lock_pg import PgAdvisoryLock

pytest.importorskip("alembic", reason="migrations require the 'migrations' extra")

_LIST = {
    "postgresql": (
        "SELECT c.relname FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid "
        "WHERE i.inhparent = 'jasil_audit_log'::regclass ORDER BY c.relname"
    ),
    "mysql": (
        "SELECT PARTITION_NAME FROM information_schema.PARTITIONS WHERE TABLE_SCHEMA = DATABASE() "
        "AND TABLE_NAME = 'jasil_audit_log' ORDER BY PARTITION_NAME"
    ),
}
_DROP = {"postgresql": "DROP TABLE {}", "mysql": "ALTER TABLE jasil_audit_log DROP PARTITION {}"}
_SCHEMA = {"postgresql": "SELECT current_schema()", "mysql": "SELECT DATABASE()"}


def _dialect(engine) -> str:
    return "postgresql" if engine.dialect.name == "postgresql" else "mysql"


def _clean(engine, mapped_base) -> None:
    mapped_base.metadata.drop_all(engine)
    with engine.begin() as connection:
        connection.exec_driver_sql(f"DROP TABLE IF EXISTS {migrations.VERSION_TABLE}")
        schema = connection.execute(text(_SCHEMA[_dialect(engine)])).scalar_one()
        for statement in maintenance._ROUTINES[engine.dialect.name].uninstall_statements(schema):
            connection.exec_driver_sql(statement)


def _partitions(engine) -> list[str]:
    with engine.connect() as connection:
        return list(connection.execute(text(_LIST[_dialect(engine)])).scalars())


def _today() -> date:
    return datetime.now(UTC).date()


def _drop_from_today(engine) -> None:
    """Leave the log as a host finds it after being stopped for longer than ``partition_days_ahead``."""
    today = f"{_today():%Y%m%d}"
    for name in _partitions(engine):
        if name[-8:] >= today:
            with engine.begin() as connection:
                connection.exec_driver_sql(_DROP[_dialect(engine)].format(name))


def _days_ahead(today: date, count: int) -> set[str]:
    """The eight digits each partition from ``today`` to ``count`` days ahead ends with."""
    return {f"{today + timedelta(days=offset):%Y%m%d}" for offset in range(count + 1)}


def _days(engine) -> set[str]:
    return {name[-8:] for name in _partitions(engine)}


def _assert_reports(today: date, count: int) -> None:
    """Assert the furthest partition reported is ``count`` days ahead of ``today``, or of a day begun since."""
    furthest = jasil_audit.get_audit_health()["furthest_partition_date"]
    assert today + timedelta(days=count) <= furthest <= _today() + timedelta(days=count)


def _configure_days_ahead(count: int) -> None:
    jasil_testing.install_test_platform(
        ".",
        clock=SystemClock(),
        settings=jasil_settings.JasilSettings(audit=jasil_settings.AuditSettings(partition_days_ahead=count)),
    )


def _stage(engine, action) -> None:
    with sessionmaker(bind=engine)() as db:
        jasil_audit.stage(db, action)
        db.commit()


def _checkpoints(engine) -> int:
    with sessionmaker(bind=engine)() as db:
        return db.scalar(select(func.count()).select_from(AuditCheckpoint))


class HeldLock:
    """Stands in for another replica already running maintenance."""

    @contextlib.contextmanager
    def try_acquire(self, name, ttl_seconds=None):
        yield False


@pytest.fixture
def engine(mapped_base, database_url):
    """The migrated database, its partitions from today on dropped."""
    engine = create_engine(database_url)
    if engine.dialect.name not in maintenance._ROUTINES:
        engine.dispose()
        pytest.skip("requires a real PostgreSQL, MySQL or MariaDB test service")
    _clean(engine, mapped_base)
    migrations.upgrade(engine)
    jasil_orm.configure_sessionmaker(sessionmaker(bind=engine, expire_on_commit=False))
    jasil_testing.install_test_platform(".", clock=SystemClock())
    _drop_from_today(engine)
    yield engine
    _clean(engine, mapped_base)
    engine.dispose()


@pytest.fixture
def action():
    return jasil_audit.get_catalog().register(
        AuditAction("shop.order.place", Category.DATA_CHANGE, Severity.LOW, "k", "d")
    )


@pytest.fixture
def refused_by_the_server(engine, monkeypatch):
    """Make the routine itself refuse the call: it accepts at most 366 days."""
    routines = maintenance._ROUTINES[engine.dialect.name]
    monkeypatch.setattr(routines, "ENSURE_CALL", routines.ENSURE_CALL.replace(":days", ":days + 400"))


class TestAfterALongStop:
    def test_a_staged_row_is_refused_until_the_partitions_are_ensured(self, engine, action):
        with pytest.raises(DBAPIError, match="no partition"):
            _stage(engine, action)

        jasil_audit.ensure_partitions()

        _stage(engine, action)
        assert jasil_audit.summary().total == 1

    def test_a_changed_catalog_syncs_once_the_partitions_are_ensured(self, engine, action):
        with pytest.raises(DBAPIError, match="no partition"):
            jasil_audit.sync_catalog()

        jasil_audit.ensure_partitions()

        assert jasil_audit.sync_catalog().added > 0

    def test_it_creates_the_configured_days_and_reports_the_furthest(self, engine):
        _configure_days_ahead(3)
        today = _today()

        jasil_audit.ensure_partitions()

        assert _days_ahead(today, 3) <= _days(engine)
        _assert_reports(today, 3)

    def test_a_second_call_changes_nothing(self, engine):
        _configure_days_ahead(4)
        jasil_audit.ensure_partitions()
        before = (_partitions(engine), jasil_audit.get_audit_health())
        _configure_days_ahead(3)  # a day less, so a day begun since the first call needs no new partition

        jasil_audit.ensure_partitions()

        assert (_partitions(engine), jasil_audit.get_audit_health()) == before

    def test_it_seals_no_checkpoint(self, engine, action):
        jasil_audit.ensure_partitions()
        platform = jasil_testing.install_test_platform(".", clock=jasil_testing.FixedClock())
        now = datetime.now(UTC)
        platform.clock.moment = now - timedelta(hours=1)
        jasil_audit.record_detached(action, outcome=Outcome.SUCCESS)
        platform.clock.moment = now

        jasil_audit.ensure_partitions()
        assert _checkpoints(engine) == 0

        jasil_audit.run_audit_maintenance()  # there was a window to seal
        assert _checkpoints(engine) > 0

    def test_it_does_nothing_when_auditing_is_off(self, engine):
        jasil_testing.install_test_platform(
            ".", settings=jasil_settings.JasilSettings(audit=jasil_settings.AuditSettings(enabled=False))
        )
        before = _partitions(engine)

        jasil_audit.ensure_partitions()

        assert _partitions(engine) == before


class TestConcurrency:
    def test_it_runs_while_another_session_holds_the_maintenance_lock(self, engine):
        # Only PostgreSQL has a lock backend of its own, so there another session really holds the lock.
        postgres = engine.dialect.name == "postgresql"
        lock = PgAdvisoryLock(engine) if postgres else HeldLock()
        runtime.set_active_platform(replace(runtime.get_active_platform(), lock=lock))
        before = _partitions(engine)
        today = _today()

        with lock.try_acquire("jasil_audit_maintenance") as acquired:
            assert acquired is postgres
            jasil_audit.run_audit_maintenance()
            assert _partitions(engine) == before  # maintenance skips its pass

            jasil_audit.ensure_partitions()

        assert _days_ahead(today, 7) <= _days(engine)

    def test_a_replica_that_creates_them_first_does_not_make_it_fail(self, engine, monkeypatch):
        """MySQL reads the partitions from the caller's snapshot, which must not predate the other's commit."""
        look_up = maintenance._partition_routines

        def another_replica_wins(db):
            routines = look_up(db)
            monkeypatch.setattr(maintenance, "_partition_routines", look_up)
            jasil_audit.ensure_partitions()
            return routines

        monkeypatch.setattr(maintenance, "_partition_routines", another_replica_wins)
        today = _today()

        jasil_audit.ensure_partitions()

        assert _days_ahead(today, 7) <= _days(engine)

    def test_simultaneous_calls_all_succeed_alongside_maintenance(self, engine, caplog):
        calls = [jasil_audit.ensure_partitions] * 5 + [jasil_audit.run_audit_maintenance]
        start = threading.Barrier(len(calls))
        errors: list[Exception] = []

        def run(call) -> None:
            start.wait()
            try:
                call()
            except Exception as error:
                errors.append(error)

        threads = [threading.Thread(target=run, args=(call,)) for call in calls]
        today = _today()
        with caplog.at_level("ERROR"):
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join()

        assert errors == []
        assert caplog.text == ""  # maintenance logs a failing step instead of raising
        assert _days_ahead(today, 7) <= _days(engine)
        _assert_reports(today, 7)


@pytest.mark.usefixtures("refused_by_the_server")
class TestFailure:
    def test_a_database_error_reaches_the_caller(self, engine):
        with pytest.raises(DBAPIError, match="between 0 and 366"):
            jasil_audit.ensure_partitions()

    def test_maintenance_logs_it_and_runs_the_remaining_steps(self, engine, caplog):
        with caplog.at_level("ERROR"):
            jasil_audit.run_audit_maintenance()

        assert "step 'partitions' failed" in caplog.text
        with sessionmaker(bind=engine)() as db:
            assert db.execute(text("SELECT retention_days FROM jasil_instance")).scalar() == 90
