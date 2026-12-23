"""JASIL's SQLAlchemy registry plumbing, session-factory helpers, and the test for an unreachable database.

**Option B (the host owns the ``Base``).** JASIL's companion tables —
``jasil_event_log``, ``jasil_processing_jobs``, ``jasil_event_outbox``,
``jasil_job_workers``, ``jasil_job_attempts``, ``jasil_audit_log``,
``jasil_audit_actions``, ``jasil_audit_checkpoints`` and ``jasil_instance`` — must
live in the same declarative registry as the host's own models so that one
``create_all`` / migration run and one metadata object cover the whole schema.
The host owns that registry; JASIL maps its models **into** it.

Host applications:

1. Own a declarative base::

       from sqlalchemy.orm import DeclarativeBase

       class Base(DeclarativeBase):
           ...  # the host's own base (naming conventions, schema, ...)

2. Map JASIL's tables into that base's registry, once, at startup::

       import jasil.orm as jasil_orm
       jasil_orm.map_models(Base)

   This must happen **before any JASIL model module is imported**. The model
   modules bind their classes to the active base at import time, so importing one
   first is a configuration error and raises. A host that would rather not own a
   base may call ``map_models()`` with no argument and use JASIL's convenience
   :data:`Base`.

   Three modules reach a model directly and therefore inherit that ordering
   constraint: :mod:`jasil.jobs.crud`, :mod:`jasil.event_log.crud` and
   :mod:`jasil.audit.models`. Import
   them inside a function, or only after ``map_models`` has run. Every other
   public entry point — :mod:`jasil.publisher`, :mod:`jasil.retention`,
   :mod:`jasil.jobs.service`, :mod:`jasil.container`, :mod:`jasil.deps`,
   :mod:`jasil.testing` — defers its model imports and is safe to import from
   anywhere, at any point in the host's import graph.

3. Register a session factory bound to their own engine::

       from sqlalchemy import create_engine
       from sqlalchemy.orm import sessionmaker

       engine = create_engine(...)
       jasil_orm.configure_sessionmaker(sessionmaker(bind=engine))

JASIL never creates the engine; the host owns the connection.

:func:`is_database_unavailable` is the test JASIL's worker and scheduled maintenance use to log an unreachable
database as a warning rather than an error; a host can apply the same rule to its own failures.
"""

import importlib
from typing import Any

from sqlalchemy import Connection
from sqlalchemy.exc import UnboundExecutionError
from sqlalchemy.orm import DeclarativeBase, Session, sessionmaker

from jasil._core.db_outage import is_database_unavailable
from jasil._core.registry import ConfigSlot

__all__ = [
    "Base",
    "configure_sessionmaker",
    "get_active_base",
    "get_engine",
    "get_sessionmaker",
    "is_database_unavailable",
    "is_models_mapped",
    "is_sessionmaker_configured",
    "jasil_table_names",
    "legacy_table_names",
    "map_models",
    "mapper_registry",
    "reset",
]


class Base(DeclarativeBase):
    """JASIL's convenience declarative base.

    Under Option B the **host** owns the registry: define your own
    :class:`~sqlalchemy.orm.DeclarativeBase` and pass it to :func:`map_models`.
    Use this default only if you would rather not own one.
    """


#: The registry behind :data:`Base`. Exposed so a host may build its own base on
#: the *same* registry (``class Base(DeclarativeBase): registry = mapper_registry``)
#: instead of passing a base to :func:`map_models`.
mapper_registry = Base.registry

# The active declarative base JASIL's models are mapped onto; ``None`` until
# ``map_models`` runs.
_active_base: type[DeclarativeBase] | None = None
# The base the model modules were imported against. They keep it for the life of the process, so it
# survives :func:`reset`: a module that is already imported is not imported again for another base.
_bound_base: type[DeclarativeBase] | None = None

# Every module defining a JASIL companion model. ``map_models`` imports each, and
# each binds its classes to the active base via ``get_active_base()``.
_MODEL_MODULES: tuple[str, ...] = (
    "jasil.audit.models",
    "jasil.event_log.models",
    "jasil.jobs.models",
)

#: Tables JASIL owns. The migrations scope every operation to these, so a host
#: sharing the registry never has its own tables added, dropped, or diffed. Every
#: name carries the ``jasil_`` prefix, so none can collide with a host's own.
_TABLE_NAMES: frozenset[str] = frozenset(
    {
        "jasil_event_log",
        "jasil_processing_jobs",
        "jasil_event_outbox",
        "jasil_job_workers",
        "jasil_job_attempts",
        "jasil_audit_log",
        "jasil_audit_actions",
        "jasil_audit_checkpoints",
        "jasil_instance",
    }
)

#: The unprefixed names JASIL's tables had up to 0.8. Only the migrations read
#: them, to rename the tables and to recognise an unversioned pre-0.9 schema; a
#: table with one of these names is otherwise the host's, never JASIL's.
_LEGACY_TABLE_NAMES: frozenset[str] = frozenset(
    {"event_log", "processing_jobs", "event_outbox", "job_workers", "job_attempts"}
)


def jasil_table_names() -> frozenset[str]:
    """Return the names of the tables JASIL owns."""
    return _TABLE_NAMES


def legacy_table_names() -> frozenset[str]:
    """Return the unprefixed table names JASIL used before 0.9.

    Not JASIL's tables any longer: a database may well hold an unrelated table
    with one of these names. They exist so the migrations can rename the old
    tables and adopt an old unversioned schema.
    """
    return _LEGACY_TABLE_NAMES


def get_active_base() -> type[DeclarativeBase]:
    """Return the declarative base JASIL's models are mapped onto.

    Model modules call this at import time to obtain their base, so importing a
    model module before :func:`map_models` is a configuration error.

    Raises:
        RuntimeError: If :func:`map_models` has not been called yet.
    """
    if _active_base is None:
        raise RuntimeError(
            "JASIL's models are not mapped yet. Call jasil.orm.map_models(YourBase) once at startup, "
            "before importing any JASIL model module (omit the base to use jasil.orm.Base). "
            "You are seeing this because something imported jasil.jobs.crud, jasil.event_log.crud, "
            "or a model module directly at import time — move that import inside a function, or map "
            "first. jasil.publisher, jasil.retention, jasil.jobs.service, jasil.container and "
            "jasil.deps are always safe to import at module scope."
        )
    return _active_base


def is_models_mapped() -> bool:
    """Return whether :func:`map_models` has been called."""
    return _active_base is not None


def map_models(base: type[DeclarativeBase] | None = None) -> None:
    """Define and map JASIL's companion tables into ``base``'s registry.

    Call once at startup, before any database use. Calling it again with the same
    base is a no-op, so a host with several entry points need not coordinate.

    Args:
        base: The host's :class:`~sqlalchemy.orm.DeclarativeBase` subclass. Omit
            it to use JASIL's own :data:`Base`.

    Raises:
        RuntimeError: If called again with a different base, also after :func:`reset`: the model modules
            stay bound to the base they were first imported against.

    A call that fails part-way (a table name the host's metadata already defines, say) leaves the models that
    were already imported mapped into ``base``; fix the cause and restart the process rather than calling it again.
    """
    global _active_base, _bound_base
    target = base if base is not None else Base
    if _active_base is not None:
        if _active_base is not target:
            raise RuntimeError("jasil.orm.map_models() was already called with a different base; call it once.")
        return
    if _bound_base is not None and _bound_base is not target:
        raise RuntimeError(
            f"JASIL's models are already bound to {_bound_base.__qualname__} in this process and cannot be "
            "mapped onto another base; map the same base again, or remap in a fresh process."
        )
    _active_base = target
    try:
        for module_name in _MODEL_MODULES:
            importlib.import_module(module_name)
            _bound_base = target
        # Resolve every mapper now so a misconfiguration fails fast at startup
        # rather than on the first query.
        target.registry.configure()
    except Exception:
        # Not a state to retry from: the modules that already imported keep their tables in the host's metadata
        # and a retry would redefine them. The host fixes the problem and restarts the process.
        _active_base = None
        raise


_session_factory: ConfigSlot[sessionmaker[Session]] = ConfigSlot(
    missing_message=(
        "JASIL has no session factory. Call jasil.orm.configure_sessionmaker(sessionmaker(bind=engine)) at startup."
    )
)


def configure_sessionmaker(factory: sessionmaker[Session]) -> None:
    """Install the host's session factory.

    Call once at startup with a ``sessionmaker`` bound to the application's
    engine, or one routing several with ``binds=``: JASIL's tables go to the
    engine its rules give the base passed to :func:`map_models`. The event-log
    recorder, the job runner, the relay, and the retention sweeps all obtain their
    sessions from it.

    Args:
        factory: A configured ``sessionmaker``.
    """
    _session_factory.configure(factory)


def get_sessionmaker() -> sessionmaker[Session]:
    """Return the installed session factory.

    Raises:
        RuntimeError: If :func:`configure_sessionmaker` has not been called.
    """
    return _session_factory.get()


def is_sessionmaker_configured() -> bool:
    """Return whether :func:`configure_sessionmaker` has been called."""
    return _session_factory.is_configured()


def get_engine() -> Any:
    """Return the engine JASIL's tables are on.

    That is the session factory's ``bind``, or, for a factory that routes engines
    with ``binds=``, the engine its rules give JASIL's models once
    :func:`map_models` has mapped them. Needed by the database-lock
    backends, which hold a dedicated connection for the lifetime of a lock and so
    cannot work through a session.

    Raises:
        RuntimeError: If :func:`configure_sessionmaker` has not been called, or
            its factory gives JASIL's tables no engine.
    """
    factory = get_sessionmaker()
    mapper = _jasil_mapper()
    with factory() as session:
        try:
            bind = session.get_bind(mapper) if mapper is not None else session.get_bind()
        except UnboundExecutionError:
            if mapper is None and factory.kw.get("binds"):
                # Its binds= rules route by model, and JASIL has no model mapped yet.
                cause = "routes engines by model and JASIL's are not mapped: call jasil.orm.map_models() first"
            else:
                cause = "gives its tables no engine: pass bind= to sessionmaker(...), or a binds= rule for their base"
            raise RuntimeError(
                f"JASIL's session factory {cause}, so capabilities needing a raw connection (the postgres-advisory "
                "and mysql-named locks) can reach it."
            ) from None
    return bind.engine if isinstance(bind, Connection) else bind


def _jasil_mapper() -> Any:
    """A mapper of one of JASIL's tables, through which a session's ``binds=`` rules route them; None before
    :func:`map_models`."""
    if _active_base is None:
        return None
    mappers = _active_base.registry.mappers
    return next((mapper for mapper in mappers if getattr(mapper.local_table, "name", None) in _TABLE_NAMES), None)


def reset() -> None:
    """Clear the mapped base and the session factory.

    For tests that need a clean process-wide state between cases; production code
    configures once at startup and never resets. The model modules stay bound to the
    base they were imported against, so :func:`map_models` afterwards accepts that
    base only.
    """
    global _active_base
    _active_base = None
    _session_factory.reset()
