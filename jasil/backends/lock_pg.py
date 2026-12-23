"""PostgreSQL advisory-lock ``LockProvider`` backend.

Only imported by the composition root when ``lock_uri`` selects
``postgres-advisory://`` (the distributed-profile default), so single-process
deployments never load it. ``try_acquire`` is non-blocking
(``pg_try_advisory_lock``) and holds one dedicated connection open for the
lock's lifetime, releasing it with ``pg_advisory_unlock`` on exit — so at most
one replica runs a coordinated job (e.g. a nightly backfill) at a time.

The lock lives on the main database, so no extra infrastructure is required; the
lock name is hashed to a signed 64-bit key because ``pg_advisory_lock`` keys are
``bigint``.
"""

import hashlib
import logging
from collections.abc import Generator
from contextlib import contextmanager
from typing import Any

from sqlalchemy import text

import jasil.orm as jasil_orm

logger = logging.getLogger(__name__)


def advisory_key(name: str) -> int:
    """Map a lock name to a signed 64-bit key for ``pg_advisory_lock``.

    Args:
        name: The logical lock name (e.g. ``nightly_backfill``).

    Returns:
        A deterministic signed 64-bit integer, so every replica derives the same
        key from the same name and contends for the same lock.
    """
    return int.from_bytes(hashlib.sha256(name.encode()).digest()[:8], "big", signed=True)


class PgAdvisoryLock:
    """``LockProvider`` using PostgreSQL session-level advisory locks on the main DB.

    ``try_acquire`` is non-blocking; it holds one connection open while the lock
    is held and releases it on exit. ``ttl_seconds`` does not apply — a session
    advisory lock lives until it is unlocked or the connection is dropped.
    """

    def __init__(self, engine: Any) -> None:
        self._engine = engine

    @classmethod
    def from_main_database(cls) -> "PgAdvisoryLock":
        """Build against the engine the host's session factory is bound to.

        Raises:
            ValueError: When that engine is not on PostgreSQL.
            RuntimeError: When the host has configured no session factory, or it has no engine.
        """
        engine = jasil_orm.get_engine()
        if engine.dialect.name != "postgresql":
            raise ValueError(
                f"lock_uri postgres-advisory:// needs a PostgreSQL database, but the main database is "
                f"{engine.dialect.name}; on MySQL and MariaDB use mysql-named://"
            )
        return cls(engine)

    @contextmanager
    def try_acquire(self, name: str, ttl_seconds: int | None = None) -> Generator[bool]:
        """Try ``pg_try_advisory_lock`` for ``name`` and yield whether it was taken.

        The lock is released on exit, and a failed release invalidates the connection instead of raising.
        Losing the connection while the body runs releases the lock early without interrupting the body; it is
        only seen, and logged, at release.
        """
        del ttl_seconds  # session advisory locks are not TTL-based
        key = advisory_key(name)
        # Autocommit: the lock belongs to the session, so no transaction needs to stay open (and sit idle,
        # where ``idle_in_transaction_session_timeout`` would end the session and the lock) for the body.
        connection = self._engine.connect().execution_options(isolation_level="AUTOCOMMIT")
        acquired = False
        try:
            try:
                result = connection.execute(text("SELECT pg_try_advisory_lock(CAST(:key AS bigint))"), {"key": key})
                acquired = bool(result.scalar())
            except BaseException:
                # The server may have granted the lock before the client saw this fail, and a pooled session would
                # keep it: dropped rather than returned, as when the unlock fails.
                connection.invalidate()
                raise
            yield acquired
        finally:
            if acquired:
                _release(connection, key, name)
            connection.close()


def _release(connection: Any, key: int, name: str) -> None:
    """Unlock ``key`` on ``connection``, discarding the session when the lock was lost or the unlock failed.

    Either way the guarded work may have run without the lock for part of the time, so it is logged as an
    error; it is never raised, so it cannot mask the body's own exception.
    """
    try:
        released = connection.execute(text("SELECT pg_advisory_unlock(CAST(:key AS bigint))"), {"key": key}).scalar()
    except Exception as error:
        logger.error(
            "Failed to release advisory lock %r; the connection may have dropped while the guarded work ran, "
            "releasing the lock early",
            name,
            exc_info=error,
        )
        # Dropped rather than returned to the pool, so a session that still holds the lock is discarded with it.
        connection.invalidate()
        return
    if not released:
        logger.error("Advisory lock %r was no longer held when the guarded work finished", name)
        connection.invalidate()
