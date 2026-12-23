"""MySQL and MariaDB named-lock ``LockProvider`` backend.

Selected by ``mysql-named://``, for a deployment whose main database is not PostgreSQL. ``try_acquire`` is
non-blocking (``GET_LOCK`` with a zero timeout) and holds one dedicated connection open for the lock's
lifetime, releasing it with ``RELEASE_LOCK`` on exit, so at most one replica runs a coordinated job (e.g. a
nightly backfill) at a time.

The lock lives on the main database's server, so no extra infrastructure is required. The server keeps it in
memory and does not replicate it: every replica must reach the same server for the lock to coordinate them.
"""

import hashlib
import logging
from collections.abc import Generator
from contextlib import contextmanager
from typing import Any

from sqlalchemy import text

import jasil.orm as jasil_orm

logger = logging.getLogger(__name__)

#: Lock names are server-wide, so a digest of the database's name is part of each: two databases on one server do
#: not share locks. With 40 characters of :func:`lock_key` the whole name is 63 characters; the server allows 64.
_LOCK_NAME = "CONCAT('jasil:', LEFT(SHA2(COALESCE(DATABASE(), ''), 256), 16), ':', :key)"


def lock_key(name: str) -> str:
    """Map a lock name to the 40 hexadecimal characters that stand for it in the server's lock name.

    Args:
        name: The logical lock name (e.g. ``nightly_backfill``).

    Returns:
        A deterministic digest, so every replica contends for the same lock. Hashed here because the server
        limits the length of a name, ignores its letter case and reads it in the connection's character set.
    """
    return hashlib.sha256(name.encode()).hexdigest()[:40]


class MySQLNamedLock:
    """``LockProvider`` using MySQL and MariaDB named locks (``GET_LOCK``) on the main database's server.

    ``try_acquire`` is non-blocking; it holds one connection open while the lock is held and releases it on
    exit. ``ttl_seconds`` does not apply: a named lock lives until it is released or its connection ends.
    """

    def __init__(self, engine: Any) -> None:
        self._engine = engine

    @classmethod
    def from_main_database(cls) -> "MySQLNamedLock":
        """Build against the engine the host's session factory is bound to.

        Raises:
            ValueError: When that engine is not on MySQL or MariaDB.
            RuntimeError: When the host has configured no session factory, or it has no engine.
        """
        engine = jasil_orm.get_engine()
        if engine.dialect.name not in ("mysql", "mariadb"):
            raise ValueError(
                f"lock_uri mysql-named:// needs a MySQL or MariaDB database, but the main database is "
                f"{engine.dialect.name}"
            )
        return cls(engine)

    @contextmanager
    def try_acquire(self, name: str, ttl_seconds: int | None = None) -> Generator[bool]:
        """Try ``GET_LOCK`` for ``name`` and yield whether it was taken.

        The lock is released on exit, and a failed release invalidates the connection instead of raising.
        Losing the connection while the body runs releases the lock early without interrupting the body; it is
        only seen, and logged, at release.

        Raises:
            RuntimeError: When the server could not process the request, which is not the same as the lock being held.
        """
        del ttl_seconds  # named locks are not TTL-based
        key = lock_key(name)
        # Autocommit: the lock belongs to the session, so no transaction (and snapshot) stays open for the body.
        connection = self._engine.connect().execution_options(isolation_level="AUTOCOMMIT")
        acquired = False
        try:
            try:
                granted = connection.execute(text(f"SELECT GET_LOCK({_LOCK_NAME}, 0)"), {"key": key}).scalar()
                if granted is None:
                    raise RuntimeError(f"GET_LOCK failed for lock {name!r}: the server returned NULL")
                acquired = bool(granted)
            except BaseException:
                # The server may have granted the lock before the client saw this fail, and a pooled session would
                # keep it: dropped rather than returned, as when the release fails.
                connection.invalidate()
                raise
            yield acquired
        finally:
            if acquired:
                _release(connection, key, name)
            connection.close()


def _release(connection: Any, key: str, name: str) -> None:
    """Release ``key`` on ``connection``, discarding the session when the lock was lost or the release failed.

    Either way the guarded work may have run without the lock for part of the time, so it is logged as an
    error; it is never raised, so it cannot mask the body's own exception.
    """
    try:
        released = connection.execute(text(f"SELECT RELEASE_LOCK({_LOCK_NAME})"), {"key": key}).scalar()
    except Exception as error:
        logger.error(
            "Failed to release named lock %r; the connection may have dropped while the guarded work ran, "
            "releasing the lock early",
            name,
            exc_info=error,
        )
        # Dropped rather than returned to the pool, so a session that still holds the lock is discarded with it.
        connection.invalidate()
        return
    if not released:
        logger.error("Named lock %r was no longer held when the guarded work finished", name)
        connection.invalidate()
