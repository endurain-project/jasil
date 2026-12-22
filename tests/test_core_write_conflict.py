"""Recognizing a write conflict: a transaction the server refused because its snapshot went stale.

MariaDB 11.8 refuses, with error 1020, a write to a row another transaction committed since this one read
it; older servers let the write see the newer version. The classification is built from the same exception
objects SQLAlchemy raises, wrapping the real driver errors.
"""

import sqlite3

import psycopg
import pytest
from sqlalchemy import exc

from jasil._core.write_conflict import is_write_conflict


class PyMySQLStyleOperationalError(Exception):
    """The shape of a PyMySQL or mysqlclient error: the MySQL error number first, and no SQLSTATE."""


def _mysql(errno: int) -> exc.DBAPIError:
    return exc.OperationalError("UPDATE t SET v = 1", {}, PyMySQLStyleOperationalError(errno, "mysql error"))


def _wrapped(driver_error: Exception, base: type[Exception] = psycopg.Error) -> exc.DBAPIError:
    """Wrap ``driver_error`` the way SQLAlchemy does when a statement raises it."""
    return exc.DBAPIError.instance("UPDATE t SET v = 1", {}, driver_error, base)


class TestIsWriteConflict:
    def test_error_1020_is_a_write_conflict(self):
        """ER_CHECKREAD: 'Record has changed since last read ... try restarting transaction'."""
        assert is_write_conflict(_mysql(1020)) is True

    @pytest.mark.parametrize(
        "errno",
        [
            1205,  # ER_LOCK_WAIT_TIMEOUT
            1213,  # ER_LOCK_DEADLOCK
            1062,  # ER_DUP_ENTRY
            1146,  # ER_NO_SUCH_TABLE
            2006,  # CR_SERVER_GONE_ERROR: a client error, not a server refusal
        ],
    )
    def test_other_mysql_errors_are_not_write_conflicts(self, errno):
        assert is_write_conflict(_mysql(errno)) is False

    def test_a_postgres_error_is_not_a_write_conflict(self):
        """PostgreSQL reports SQLSTATEs; its serialization failure (40001) is a different error."""
        error = _wrapped(psycopg.errors.lookup("40001")("could not serialize access"))

        assert is_write_conflict(error) is False

    def test_a_non_operational_error_is_not_a_write_conflict(self):
        error = _wrapped(sqlite3.OperationalError("database is locked"), sqlite3.Error)

        assert is_write_conflict(error) is False

    def test_an_error_without_a_driver_error_is_not_a_write_conflict(self):
        assert is_write_conflict(exc.OperationalError("UPDATE t SET v = 1", {}, None)) is False

    def test_an_error_that_is_not_from_the_database_is_not_a_write_conflict(self):
        assert is_write_conflict(RuntimeError("handler bug")) is False
