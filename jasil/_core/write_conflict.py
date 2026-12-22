"""Recognizing a write conflict: a transaction the server refused because its snapshot went stale.

MariaDB 11.8 enables ``innodb_snapshot_isolation`` by default (it is off in 10.11 and 11.4): a transaction
that read a row and then writes it after another transaction committed a change to that row is refused with
error 1020 (``ER_CHECKREAD``, "Record has changed since last read") and rolled back whole, where older
servers let the write see the newer committed version. MySQL reports the same error number. The refusal is
not a defect — the message itself says to restart the transaction — so the caller replays its unit of work
on a fresh snapshot instead of surfacing the error.
"""

from sqlalchemy.exc import OperationalError

__all__ = ["is_write_conflict"]

#: ``ER_CHECKREAD``: "Record has changed since last read in table '...'; try restarting transaction".
_WRITE_CONFLICT_CODE = 1020


def is_write_conflict(error: BaseException) -> bool:
    """Return whether ``error`` is a MySQL or MariaDB write conflict, server error 1020.

    True for an ``OperationalError`` whose driver error carries the number 1020 — PyMySQL and mysqlclient
    report server errors by number. False for anything else, PostgreSQL errors included: they report
    SQLSTATEs, and a serialization failure there is a different error with its own handling.

    Args:
        error: The exception a database call raised.

    Returns:
        True when the server refused the write because the transaction's snapshot went stale.
    """
    if not isinstance(error, OperationalError):
        return False
    driver_error = error.orig
    code = driver_error.args[0] if driver_error is not None and driver_error.args else None
    return isinstance(code, int) and code == _WRITE_CONFLICT_CODE
