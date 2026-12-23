"""Audit maintenance: catalog sync, partitions, checkpoints and retention.

Owned by JASIL, scheduled by the host: JASIL never starts a scheduler. Call :func:`run_audit_maintenance`
yourself, or register it with :func:`schedule_audit_maintenance`, and call :func:`ensure_partitions` at startup,
before the first audit row. Maintenance is separate from
:func:`jasil.retention.prune_expired_records` and takes its own lock, so neither can block the other.

Retention here is not a ``DELETE``. On PostgreSQL, MySQL and MariaDB the log is range-partitioned by day and
expiry drops whole partitions through ``jasil_audit_drop_partitions``, which also refuses to go younger than the
retention floor and writes its own ``audit.retention.prune`` row. SQLite (development and tests) and a plain
table ``DELETE`` the rows instead and record the prune the same way. Either way retention reaches no further than
the newest sealed checkpoint allows, so it never removes rows that were never sealed, and never a window
verification would not excuse.

The process that runs this needs the maintenance grants (see :func:`jasil.audit.grants_sql`): sealing
checkpoints means reading the log.
"""

import logging
from collections.abc import Callable
from contextlib import AbstractContextManager
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from types import ModuleType
from typing import TYPE_CHECKING, Any, cast

from sqlalchemy import CursorResult, select, text, update
from sqlalchemy.engine import ScalarResult
from sqlalchemy.exc import IntegrityError, OperationalError
from sqlalchemy.orm import Session

import jasil.orm as jasil_orm
import jasil.runtime as platform_runtime
from jasil._core.pruning import bounded_delete
from jasil._core.timestamps import as_utc
from jasil._core.write_conflict import is_write_conflict
from jasil.audit import _mysql as audit_mysql
from jasil.audit import _postgres as audit_pg
from jasil.audit import checkpoints, retention, service
from jasil.audit.catalog import (
    BUILTIN_ACTIONS,
    CATALOG_SYNC,
    RETENTION_CHANGE,
    RETENTION_PRUNE,
    CatalogSyncDetails,
    RetentionChangeDetails,
    RetentionPruneDetails,
    get_catalog,
)
from jasil.audit.context import ActorType, AuditContext, Source, audit_context
from jasil.settings import AuditSettings, get_settings

if TYPE_CHECKING:
    from apscheduler.schedulers.asyncio import AsyncIOScheduler

logger = logging.getLogger(__name__)

__all__ = [
    "CatalogSyncResult",
    "ensure_partitions",
    "run_audit_maintenance",
    "schedule_audit_maintenance",
    "sync_catalog",
]

_LOCK_NAME = "jasil_audit_maintenance"
_JOB_ID = "jasil_audit_maintenance"
#: Checkpoints are sealed once a window plus its grace has passed, so this bounds how far behind they run.
_INTERVAL_MINUTES = 5

_warned_plain = False


@dataclass(frozen=True)
class CatalogSyncResult:
    """
    What a catalog synchronization changed.

    Attributes:
        added: Actions inserted.
        updated: Existing rows whose definition changed.
        deprecated: Rows marked deprecated because the action is no longer registered.
    """

    added: int = 0
    updated: int = 0
    deprecated: int = 0

    @property
    def changed(self) -> bool:
        """Whether anything was written beyond the ``last_seen_at`` stamp."""
        return bool(self.added or self.updated or self.deprecated)


def sync_catalog() -> CatalogSyncResult:
    """
    Publish this application's slice of the catalog to ``jasil_audit_actions``.

    The rows belong to the application named by ``audit.app_name``, so several applications can share one
    catalog table: each sync inserts the caller's new actions, updates its changed ones and marks ``deprecated``
    those it no longer registers, and never writes another application's rows. JASIL's own actions belong to no
    application: every sync may insert or update them, and none deprecates them. A row with no owner (one written
    before ownership existed) is claimed by the first sync whose catalog holds its id; an unclaimed row stays as it
    is. An application with no ``audit.app_name`` owns the rows with no owner, which is how a single application
    behaved before ownership existed. Rows are never deleted.

    This is how the observability product learns the catalog without importing the host's code, so call it at
    startup, after registering every action: a process that registers fewer of the application's actions would
    deprecate the rest. Safe to call from several replicas at once. A change is recorded as ``audit.catalog.sync``,
    stamped with the caller's ``app_name``, which needs a partition for today: call :func:`ensure_partitions` first.

    Returns:
        The counts of what changed; a claimed row counts as updated.

    Raises:
        ValueError: When the caller registers an id another application owns; nothing is written. Ids are unique
            across applications, so every audit row points at one definition.
        sqlalchemy.exc.SQLAlchemyError: On a database error.
        RuntimeError: When ``jasil.orm.configure_sessionmaker`` has not run, or when other syncs changed the rows
            this one read on two attempts in a row; nothing is written.
    """
    if not get_settings().audit.enabled:
        return CatalogSyncResult()
    try:
        return _sync_catalog()
    except (IntegrityError, _CatalogChangedError):
        # Another replica or application wrote the same rows first; its writes are visible now.
        return _sync_catalog()


class _CatalogChangedError(RuntimeError):
    """Another sync changed the owner of a row between this sync's read and its write."""


def _sync_catalog() -> CatalogSyncResult:
    from jasil.audit.models import AuditActionRecord

    now = service.now()
    owner = get_settings().audit.app_name
    builtins = {action.id for action in BUILTIN_ACTIONS}
    registered = {action.id: action for action in get_catalog()}
    added = updated = deprecated = 0
    with jasil_orm.get_sessionmaker()() as db:
        # Before this session writes: on SQLite it would then hold the write lock the instance row's own
        # session needs, so the row is created first.
        service.ensure_instance_id(service.engine_of(db))
        stored: ScalarResult[AuditActionRecord] = db.scalars(select(AuditActionRecord))
        existing = {row.id: row for row in stored}
        foreign = sorted(
            f"{action_id} ({row.app_name!r})"
            for action_id, row in existing.items()
            if action_id in registered and action_id not in builtins and row.app_name not in (None, owner)
        )
        if foreign:
            raise ValueError(
                f"audit catalog sync as app_name {owner!r} refused: another application owns {', '.join(foreign)}. "
                "Action ids are unique across applications; register these actions under ids of your own"
            )
        # Every write to a stored row holds only while the row keeps the owner read above, so a row another
        # application claims meanwhile is never taken over (see _write_if_owned).
        touched: dict[str | None, list[str]] = {}
        for action in registered.values():
            row = existing.get(action.id)
            app_name = None if action.id in builtins else owner
            definition: dict[str, Any] = {
                "category": action.category.value,
                "severity": action.severity.value,
                "description_key": action.description_key,
                "description_default": action.description_default,
                "deprecated": action.deprecated,
            }
            if row is None:
                db.add(
                    AuditActionRecord(
                        id=action.id, app_name=app_name, **definition, first_seen_at=now, last_seen_at=now
                    )
                )
                added += 1
                continue
            changes = {name: value for name, value in definition.items() if getattr(row, name) != value}
            if row.app_name is None and app_name is not None:
                changes["app_name"] = app_name
            if changes:
                _write_if_owned(db, [row.id], row.app_name, last_seen_at=now, **changes)
                updated += 1
            else:
                touched.setdefault(row.app_name, []).append(row.id)
        for read_owner, action_ids in touched.items():
            _write_if_owned(db, action_ids, read_owner, last_seen_at=now)
        for action_id, row in existing.items():
            mine = row.app_name == owner and action_id not in builtins
            if mine and action_id not in registered and not row.deprecated:
                _write_if_owned(db, [action_id], owner, deprecated=True)
                deprecated += 1
        result = CatalogSyncResult(added, updated, deprecated)
        if result.changed:
            with _system_context():
                service.stage(
                    db, CATALOG_SYNC, details=CatalogSyncDetails(added=added, updated=updated, deprecated=deprecated)
                )
        db.commit()
    return result


def _write_if_owned(db: Session, action_ids: list[str], read_owner: str | None, **values: Any) -> None:
    """Write ``values`` to the catalog rows ``action_ids``, provided each still has the owner the sync read.

    Raises:
        _CatalogChangedError: When one of them has another owner now; the caller's transaction is left to roll back.
    """
    from jasil.audit.models import AuditActionRecord

    owned = AuditActionRecord.app_name.is_(None) if read_owner is None else AuditActionRecord.app_name == read_owner
    statement = (
        update(AuditActionRecord)
        .where(AuditActionRecord.id.in_(action_ids), owned)
        .values(**values)
        .execution_options(synchronize_session=False)
    )
    try:
        rowcount = cast(CursorResult[Any], db.execute(statement)).rowcount
    except OperationalError as error:
        if not is_write_conflict(error):
            raise
        # MariaDB 11.8+ (innodb_snapshot_isolation) refuses the write outright where older servers let the
        # ownership predicate match nothing; both say the rows changed since this sync read them.
        rowcount = -1
    if rowcount != len(action_ids):
        raise _CatalogChangedError(
            "audit catalog sync gave up: other syncs changed the owner of the rows it read on two attempts in a row"
        )


def _system_context() -> AbstractContextManager[AuditContext]:
    return audit_context(actor_type=ActorType.SYSTEM, actor_id=None, source=Source.WORKER)


def run_audit_maintenance() -> None:
    """
    Run the audit maintenance steps once, under a lock shared by every replica.

    In order: record a change to the retention settings; create the next partitions (PostgreSQL, MySQL,
    MariaDB); seal the checkpoints that are due; apply retention. The catalog is left to
    :func:`sync_catalog`, which each application calls with every action it registers: a maintenance
    process registering fewer would deprecate the rest. Each step runs on its own
    sessions and a failure in one is logged and does not skip the others. Retention prunes only what the
    newest sealed checkpoint allows, so while sealing fails or is catching up it prunes less or nothing.
    Idempotent, and a no-op while another replica holds the lock or ``audit.enabled`` is false.

    Retention is skipped while ``audit.legal_hold`` is set or ``audit.retention_days`` is ``<= 0``. When a source
    is installed with :func:`jasil.audit.configure_retention_source`, it is called once, under the lock, and
    supplies both for every step of the run; if it raises or returns a value the settings would refuse, the
    error is logged and only the partitions step runs.

    Returns:
        None.
    """
    if not get_settings().audit.enabled:
        return
    platform = platform_runtime.get_active_platform()
    with platform.lock.try_acquire(_LOCK_NAME) as acquired:
        if not acquired:
            logger.debug("Audit maintenance: another replica holds the lock; skipping")
            return
        now = platform.clock.now()
        steps: tuple[tuple[str, Callable[[], object]], ...]
        try:
            settings = retention.effective_settings()
        except Exception:
            # Sealing records the retention and pruning applies it, so neither may run on a value never accepted.
            logger.exception("Audit maintenance: the retention source failed; only the partitions step runs")
            steps = (("partitions", ensure_partitions),)
        else:
            steps = (
                ("retention settings", lambda: _record_retention_change(settings)),
                ("partitions", ensure_partitions),
                ("checkpoints", lambda: checkpoints.seal_pending_windows(now, settings)),
                ("retention", lambda: _apply_retention(now, settings)),
            )
        for name, step in steps:
            try:
                step()
            except Exception:
                logger.exception("Audit maintenance step %r failed", name)


def _record_retention_change(settings: AuditSettings) -> None:
    """Stage ``audit.retention.change`` when the retention in ``settings`` differs from the last run's."""
    from jasil.audit.models import Instance

    with jasil_orm.get_sessionmaker()() as db:
        service.ensure_instance_id(service.engine_of(db))
        row: Instance = db.scalars(select(Instance).where(Instance.id == 1)).one()
        if row.retention_days is not None and (
            row.retention_days != settings.retention_days or row.legal_hold != settings.legal_hold
        ):
            with _system_context():
                service.stage(
                    db,
                    RETENTION_CHANGE,
                    details=RetentionChangeDetails(
                        retention_days_before=row.retention_days,
                        retention_days_after=settings.retention_days,
                        legal_hold_before=bool(row.legal_hold),
                        legal_hold_after=settings.legal_hold,
                    ),
                )
        row.retention_days = settings.retention_days
        row.legal_hold = settings.legal_hold
        db.commit()


def _on_audit_tables() -> dict[str, Any]:
    """Route a raw SQL statement to the engine of the audit tables, as their ORM statements are routed.

    A ``text()`` statement names no table, so a session built with ``binds=`` could not otherwise place it.
    """
    from jasil.audit.models import AuditLog

    return {"mapper": AuditLog}


#: The partition routines each dialect's migration installs: ``rev0006`` on PostgreSQL, ``rev0008`` on MySQL/MariaDB.
_ROUTINES: dict[str, ModuleType] = {"postgresql": audit_pg, "mysql": audit_mysql, "mariadb": audit_mysql}


def _partition_routines(db: Session) -> ModuleType | None:
    """The DDL module whose routines manage the log's partitions, or None for a plain table.

    A schema built by ``create_all`` (or on SQLite) is a plain table: there are no partitions to manage, and
    retention is a ``DELETE``. A PostgreSQL, MySQL or MariaDB schema that is plain is logged once, because it
    also lacks the append-only triggers and the retention floor.
    """
    global _warned_plain
    routines = _ROUTINES.get(db.get_bind(**_on_audit_tables()).dialect.name)
    if routines is None:
        return None
    if db.scalar(text(routines.MANAGED_SQL), bind_arguments=_on_audit_tables()) is not None:
        return routines
    if not _warned_plain:
        logger.warning(
            "jasil_audit_log is a plain table (the audit migrations have not run): it is not partitioned, and "
            "nothing keeps it append-only or enforces the retention floor"
        )
        _warned_plain = True
    return None


def ensure_partitions() -> None:
    """
    Create the missing daily partitions of ``jasil_audit_log``, from yesterday to ``partition_days_ahead`` days ahead.

    A row whose day has no partition is rejected, and a host that was stopped for longer than
    ``audit.partition_days_ahead`` starts with none for today. Call this at startup, after JASIL's migrations
    and before anything that writes an audit row: the host's own data migrations and :func:`sync_catalog`
    included. :func:`run_audit_maintenance` keeps the partitions ahead from then on.

    It takes no maintenance lock, so it is never skipped because another process holds it, and it seals no
    checkpoint. It is idempotent, and safe to call from several replicas at once and alongside
    :func:`run_audit_maintenance`; on PostgreSQL that holds at ``READ COMMITTED``, the default isolation level.
    A no-op when ``audit.enabled`` is false, on SQLite and on a plain table. It needs the maintenance grants
    (see :func:`jasil.audit.grants_sql`), because it records the furthest partition on ``jasil_instance``.

    Returns:
        None.

    Raises:
        sqlalchemy.exc.SQLAlchemyError: On a database error, a lock not granted within 10 seconds included. It
            is neither logged nor swallowed: without today's partition the next audit row would fail.
        RuntimeError: When ``jasil.orm.configure_sessionmaker`` has not run.
    """
    if not get_settings().audit.enabled:
        return
    with jasil_orm.get_sessionmaker()() as db:
        routines = _partition_routines(db)
        if routines is None:
            return
        # Ends the transaction the lookup opened. MySQL's procedure waits for its lock and then reads which
        # partitions exist, and under REPEATABLE READ an older snapshot would hide the ones another caller
        # created meanwhile, so it would add them again and fail.
        db.commit()
        service.ensure_instance_id(service.engine_of(db))
        furthest: date = db.execute(
            text(routines.ENSURE_CALL),
            {"days": get_settings().audit.partition_days_ahead},
            bind_arguments=_on_audit_tables(),
        ).scalar_one()
        service.note_maintenance(db, furthest_partition_date=furthest)
        db.commit()


def _apply_retention(now: datetime, settings: AuditSettings) -> None:
    if settings.legal_hold:
        logger.info("Audit retention: legal hold is set; nothing is pruned")
        return
    if settings.retention_days <= 0:
        return
    from jasil.audit.models import AuditCheckpoint, AuditLog

    with jasil_orm.get_sessionmaker()() as db:
        # Verification excuses an emptied window only where a checkpoint's own retention covers it, so the
        # cutoff stops at what the newest checkpoint allows: rows not yet sealed are never pruned.
        newest = db.scalars(select(AuditCheckpoint).order_by(AuditCheckpoint.window_start.desc()).limit(1)).first()
        horizon = None
        if newest is not None and not newest.legal_hold and newest.retention_days > 0:
            horizon = checkpoints.retention_horizon(newest)
        if horizon is None:
            logger.info("Audit retention: no sealed checkpoint allows a prune yet; nothing is pruned")
            return
        cutoff = min(now - timedelta(days=settings.retention_days), horizon)
        routines = _partition_routines(db)
        if routines is not None:
            # The routine's floor is measured on the database's clock; an application clock ahead of it would
            # make a cutoff at the floor look younger than the floor, and the prune be refused.
            database_now = as_utc(db.scalar(text(routines.NOW_SQL), bind_arguments=_on_audit_tables()))
            cutoff = min(cutoff, database_now - timedelta(days=settings.retention_floor_days))
            # The prune row is stamped with the platform clock, like every row sealing counts, so it can never
            # land in a window an application clock ahead of the database has already sealed.
            dropped = db.execute(
                text(routines.DROP_CALL), {"cutoff": cutoff, "prune_at": now}, bind_arguments=_on_audit_tables()
            ).scalar_one()
            db.commit()
            if dropped:
                logger.info("Audit retention: dropped %d partition(s) older than %s", dropped, cutoff.isoformat())
            return
        # Whole checkpoint windows only, as a partition drop is, so no sealed window is left half-empty. The
        # window that matters is the one that was sealed, which a later change of the window setting may
        # not match. A cutoff before the first sealed window has nothing sealed behind it to prune.
        sealed = db.scalar(
            select(AuditCheckpoint.window_start).where(
                AuditCheckpoint.window_start <= cutoff, AuditCheckpoint.window_end > cutoff
            )
        )
        if sealed is None:
            return
        cutoff = as_utc(sealed)
        if db.scalar(select(AuditLog.id).where(AuditLog.occurred_at < cutoff).limit(1)) is None:
            return
        # The accounting is committed before the rows go, so a stop in between leaves a record of a prune
        # that has not finished (harmless: the next run finishes it) and never a prune with no record.
        with _system_context():
            service.stage(db, RETENTION_PRUNE, details=RetentionPruneDetails(cutoff=cutoff, partitions_dropped=0))
        db.commit()
        deleted = bounded_delete(AuditLog, AuditLog.occurred_at < cutoff, db=db)
        logger.info("Audit retention: deleted %d row(s) older than %s", deleted, cutoff.isoformat())


def schedule_audit_maintenance(scheduler: "AsyncIOScheduler", *, run_at_startup: bool = True) -> None:
    """
    Register the recurring audit maintenance on the host's scheduler.

    Register it on every replica. The run takes a lock, so only one of them does the work per pass.

    Args:
        scheduler: The application scheduler to register the job on.
        run_at_startup: Run one pass as soon as the scheduler starts, so a process redeployed more often
            than the interval still seals checkpoints and creates partitions. It does not cover audit rows
            written before the scheduler runs: call :func:`ensure_partitions` before those.

    Returns:
        None.
    """
    # The system clock, not the platform's: APScheduler compares next_run_time with its own wall clock.
    starts_now = {"next_run_time": datetime.now(UTC)} if run_at_startup else {}
    scheduler.add_job(
        run_audit_maintenance,
        "interval",
        minutes=_INTERVAL_MINUTES,
        id=_JOB_ID,
        replace_existing=True,
        max_instances=1,
        coalesce=True,
        misfire_grace_time=None,  # run however late, rather than skip the pass
        **starts_now,
    )
    logger.info("Scheduled JASIL audit maintenance")
