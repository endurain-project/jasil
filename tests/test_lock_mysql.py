"""The MySQL and MariaDB named-lock backend, for deployments whose main database is not PostgreSQL.

Like PostgreSQL's advisory locks, ``GET_LOCK`` locks live on a *connection*, so most of the contract is about
connection handling. A fake engine pins the sequence of calls, and the failures a server cannot be asked for.
``TestOnARealServer`` runs the real thing and is skipped unless the suite is pointed at MySQL or MariaDB.
"""

import logging
from datetime import timedelta

import pytest
from sqlalchemy import create_engine, create_mock_engine, func, select, text

import jasil.event_log.crud as event_log_crud
import jasil.orm as jasil_orm
import jasil.retention as retention
import jasil.settings as settings
import jasil.testing as jasil_testing
from jasil.backends.lock_mysql import MySQLNamedLock, lock_key
from jasil.event_log.models import EventLog
from jasil.events import new_event
from jasil.providers import LockProvider


class FakeResult:
    def __init__(self, value) -> None:
        self._value = value

    def scalar(self):
        return self._value


class FakeConnection:
    """Records the SQL it is asked to run, and whether it was closed or discarded.

    ``granted`` and ``released`` are what ``GET_LOCK`` and ``RELEASE_LOCK`` answer; an exception is raised instead.
    """

    def __init__(self, *, granted=1, released=1) -> None:
        self._granted = granted
        self._released = released
        self.statements: list[tuple[str, dict]] = []
        self.options: dict = {}
        self.closed = False
        self.invalidated = False

    def execution_options(self, **options):
        self.options.update(options)
        return self

    def execute(self, statement, parameters=None):
        sql = str(statement)
        self.statements.append((sql, parameters or {}))
        answer = self._released if "RELEASE_LOCK" in sql else self._granted
        if isinstance(answer, Exception):
            raise answer
        return FakeResult(answer)

    def close(self):
        self.closed = True

    def invalidate(self):
        self.invalidated = True


class FakeEngine:
    def __init__(self, connection: FakeConnection) -> None:
        self._connection = connection
        self.connect_calls = 0

    def connect(self) -> FakeConnection:
        self.connect_calls += 1
        return self._connection


def _lock(connection: FakeConnection) -> MySQLNamedLock:
    return MySQLNamedLock(FakeEngine(connection))


def _released(connection: FakeConnection) -> bool:
    return any("RELEASE_LOCK" in sql for sql, _ in connection.statements)


class TestLockKey:
    def test_the_same_name_always_yields_the_same_key(self):
        assert lock_key("nightly-backfill") == lock_key("nightly-backfill")

    def test_names_the_server_would_fold_together_yield_different_keys(self):
        """``GET_LOCK`` ignores letter case, so the key cannot be the name itself."""
        assert len({lock_key("backfill"), lock_key("Backfill"), lock_key("prune")}) == 3

    @pytest.mark.parametrize("name", ["a", "nightly-backfill", "x" * 500, "", "sauvegarde-é"])
    def test_any_name_becomes_a_short_ascii_key(self, name):
        """A lock name holds 64 characters, 23 of which are the prefix and the database's digest."""
        key = lock_key(name)

        assert len(key) <= 64 - len("jasil:") - 16 - len(":")
        assert key.isascii() and key.isalnum()


class TestAcquisition:
    def test_it_satisfies_the_protocol(self):
        assert isinstance(_lock(FakeConnection()), LockProvider)

    @pytest.mark.parametrize(("granted", "expected"), [(1, True), (0, False)])
    def test_it_yields_whether_the_lock_was_granted(self, granted, expected):
        with _lock(FakeConnection(granted=granted)).try_acquire("backfill") as acquired:
            assert acquired is expected

    def test_it_does_not_wait_and_binds_the_key(self):
        connection = FakeConnection()

        with _lock(connection).try_acquire("backfill", ttl_seconds=30):
            pass

        sql, parameters = connection.statements[0]
        assert sql.startswith("SELECT GET_LOCK(") and sql.endswith(", 0)")
        assert parameters == {"key": lock_key("backfill")}

    def test_a_null_answer_is_an_error_not_a_lock_held_elsewhere(self):
        """``GET_LOCK`` answers NULL when it failed; reading that as "held" would skip the work in silence."""
        connection = FakeConnection(granted=None)

        with pytest.raises(RuntimeError, match="GET_LOCK failed"), _lock(connection).try_acquire("backfill"):
            pass  # pragma: no cover - the acquire raises first

        assert connection.invalidated is True
        assert connection.closed is True

    def test_a_failure_of_the_acquire_statement_discards_the_session(self):
        """The server may have granted the lock before the client saw the error, and a pooled session keeps it."""
        connection = FakeConnection(granted=OSError("cancelled"))

        with pytest.raises(OSError, match="cancelled"), _lock(connection).try_acquire("backfill"):
            pass  # pragma: no cover - the acquire raises first

        assert connection.invalidated is True
        assert connection.closed is True

    def test_one_autocommit_connection_is_held_for_the_lock(self):
        connection = FakeConnection()
        engine = FakeEngine(connection)

        with MySQLNamedLock(engine).try_acquire("backfill"):
            assert connection.options == {"isolation_level": "AUTOCOMMIT"}
            assert connection.closed is False

        assert engine.connect_calls == 1
        assert connection.closed is True


class TestRelease:
    def test_an_acquired_lock_is_released_quietly(self, caplog):
        connection = FakeConnection()

        with caplog.at_level(logging.WARNING), _lock(connection).try_acquire("backfill"):
            pass

        assert connection.statements[-1][1] == {"key": lock_key("backfill")}
        assert _released(connection)
        assert connection.invalidated is False
        assert caplog.text == ""

    def test_a_lock_that_was_never_acquired_is_not_released(self):
        connection = FakeConnection(granted=0)

        with _lock(connection).try_acquire("backfill"):
            pass

        assert not _released(connection)
        assert connection.closed is True

    def test_a_failing_body_still_releases_the_lock(self):
        connection = FakeConnection()

        with pytest.raises(RuntimeError, match="work failed"), _lock(connection).try_acquire("backfill"):
            raise RuntimeError("work failed")

        assert _released(connection)
        assert connection.closed is True

    def test_a_failed_release_is_logged_and_the_session_discarded(self, caplog):
        """A still-locked session must not return to the pool, nor the failure mask the body's own error."""
        connection = FakeConnection(released=RuntimeError("connection reset"))

        with (
            caplog.at_level(logging.ERROR),
            pytest.raises(ValueError, match="the real problem"),
            _lock(connection).try_acquire("backfill"),
        ):
            raise ValueError("the real problem")

        assert "Failed to release named lock" in caplog.text
        assert connection.invalidated is True
        assert connection.closed is True

    @pytest.mark.parametrize("answer", [0, None], ids=["held-by-another-session", "no-such-lock"])
    def test_a_lock_lost_before_release_is_logged_and_the_session_discarded(self, answer, caplog):
        connection = FakeConnection(released=answer)

        with caplog.at_level(logging.ERROR), _lock(connection).try_acquire("backfill"):
            pass

        assert "was no longer held" in caplog.text
        assert connection.invalidated is True


class TestFromMainDatabase:
    @pytest.mark.parametrize("url", ["mysql://", "mariadb://"])
    def test_it_borrows_the_engine_behind_the_session_factory(self, url, monkeypatch):
        engine = create_mock_engine(url, executor=None)
        monkeypatch.setattr(jasil_orm, "get_engine", lambda: engine)

        assert MySQLNamedLock.from_main_database()._engine is engine

    @pytest.mark.parametrize("url", ["postgresql://", "sqlite://"])
    def test_another_database_is_refused(self, url, monkeypatch):
        """``GET_LOCK`` exists on neither, so every scheduled job would fail instead of the startup."""
        monkeypatch.setattr(jasil_orm, "get_engine", lambda: create_mock_engine(url, executor=None))

        with pytest.raises(ValueError, match=r"mysql-named:// needs a MySQL or MariaDB database"):
            MySQLNamedLock.from_main_database()


@pytest.fixture
def server(db_engine):
    if db_engine.dialect.name not in ("mysql", "mariadb"):
        pytest.skip("requires the real MySQL or MariaDB test service")
    return db_engine


class TestOnARealServer:
    def test_a_second_session_is_refused_until_the_first_releases(self, server):
        lock = MySQLNamedLock(server)

        with lock.try_acquire("backfill") as first:
            with lock.try_acquire("backfill") as second:
                assert (first, second) == (True, False)
            with lock.try_acquire("prune") as other:
                assert other is True

        with lock.try_acquire("backfill") as again:
            assert again is True

    def test_the_lock_belongs_to_the_database_not_the_server(self, server):
        """Lock names are server-wide: another deployment on the server must not block this one."""
        lock = MySQLNamedLock(server)
        elsewhere = create_engine(server.url.set(database="information_schema"))
        try:
            with lock.try_acquire("backfill") as here, MySQLNamedLock(elsewhere).try_acquire("backfill") as there:
                assert (here, there) == (True, True)
        finally:
            elsewhere.dispose()

    def test_a_session_killed_during_the_body_gives_the_lock_up_and_is_reported(self, server, caplog):
        lock = MySQLNamedLock(server)

        with caplog.at_level(logging.ERROR), lock.try_acquire("backfill"):
            with server.connect() as admin:
                holder = admin.execute(
                    text(
                        "SELECT IS_USED_LOCK(CONCAT('jasil:', LEFT(SHA2(COALESCE(DATABASE(), ''), 256), 16), ':', "
                        ":key))"
                    ),
                    {"key": lock_key("backfill")},
                ).scalar_one()
                admin.exec_driver_sql(f"KILL {int(holder)}")
            assert _acquired_eventually(lock)

        assert "Failed to release named lock" in caplog.text
        with lock.try_acquire("backfill") as again:
            assert again is True

    def test_a_held_lock_leaves_no_transaction_open(self, server):
        with MySQLNamedLock(server).try_acquire("backfill"), server.connect() as probe:
            commands = probe.execute(
                text(
                    "SELECT COMMAND FROM information_schema.PROCESSLIST "
                    "WHERE ID <> CONNECTION_ID() AND DB = DATABASE() AND USER = SUBSTRING_INDEX(USER(), '@', 1)"
                )
            ).scalars()

            assert set(commands) == {"Sleep"}

    def test_the_retention_prune_runs_under_it(self, server, session_factory, tmp_path):
        """What ``postgres-advisory://`` could never do here: every pass failed on its first statement."""
        platform = jasil_testing.install_test_platform(
            tmp_path,
            settings=settings.JasilSettings(
                lock_uri="mysql-named://", event_log=settings.EventLogSettings(retention_days=30)
            ),
        )
        with session_factory() as db:
            event_log_crud.record_queued(
                new_event("order.created", {}, source="test"), db, now=platform.clock.now() - timedelta(days=31)
            )

        retention.prune_expired_records()

        with session_factory() as db:
            assert db.scalar(select(func.count()).select_from(EventLog)) == 0


def _acquired_eventually(lock: MySQLNamedLock) -> bool:
    """Whether the lock is granted once the server has finished ending the killed session."""
    for _ in range(1000):
        with lock.try_acquire("backfill") as acquired:
            if acquired:
                return True
    return False
