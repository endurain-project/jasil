"""Startup capability report and deployment-consistency checks.

Renders how each infrastructure capability (state, storage, events, realtime, lock,
mail, geocoding, weather, isolation, clock)
is wired for a human-readable startup log, and detects fatal inconsistencies — a
deployment that *requires* a shared backend but resolves one to a process- or
node-local implementation.

Every rule asks one question of a :class:`~jasil.profile.DeploymentTopology`
rather than re-deriving the deployment's shape from raw settings: can two
processes reach this capability (``multi_process``), or two machines
(``multi_node``)? What makes a topology multi-process — the ``distributed``
profile, more than one web worker, or standalone job workers — is decided in one
place, :func:`~jasil.profile.resolve_topology`, so a new kind of process needs no
change here.

Seven consistency rules are enforced (a capability the host disabled with ``none://`` has nothing to diverge and is
exempt):

- **Cross-process backends** — ephemeral *state* (rate limiting, escalating gates,
  single-use tokens), the *event* bus and the *realtime* hint channel — must not
  resolve to process-local memory when the topology is multi-process; the stores
  and the bus would diverge silently across processes, and a hint published by
  one process (a job worker, another replica) would never reach the process
  holding the client's connection. All three share the ``memory://`` /
  ``redis://`` vocabulary and are validated by :func:`check_state_consistency`.
- **Cross-node storage** must not resolve to the local filesystem when the
  topology is multi-node (the ``distributed`` profile), where replicas run on
  separate nodes with no shared disk. Several processes of a *local* deployment
  share one host disk, so local storage stays valid there. Validated by
  :func:`check_storage_consistency`.
- **The audit sink** must not resolve to a local directory (``file://``) when the
  topology is multi-node: whichever node runs maintenance would write that day's
  checkpoint copies to its own disk, scattering them. Validated by
  :func:`check_audit_sink_consistency`.
- **The coordination lock** must not resolve to the in-process ``noop`` lock
  when the topology is multi-process, or every process would run every scheduled
  job. Validated by :func:`check_lock_consistency`.
- **Mail** must not resolve to the recording ``memory://`` backend when the
  topology is multi-process: every process would keep its own outbox and no
  message would ever be delivered. Validated by :func:`check_mail_consistency`.
- **Isolation** must not resolve to ``inline://`` when the topology is
  multi-process: a deployment of several processes is not a developer's single
  process, and inline runs untrusted work in the caller's process with no timeout
  or memory limit. Validated by :func:`check_isolation_consistency`.
- **Job workers** may not be declared standalone while durable jobs are
  disabled: the declaration would make every process stricter for consumers that
  cannot exist. Validated by :func:`check_job_worker_consistency`.

The *clock* is always the system clock, so its default is never a fatal choice
here.

:func:`check_deployment_consistency` applies all seven to a
:class:`~jasil.settings.JasilSettings`, and ``jasil.container.build_platform``
calls it at startup: an inconsistency raises unless the host sets
``enforce_deployment_consistency=False``, which downgrades it to a warning.

Pure module — no infrastructure imports, so every check runs before a single
backend has been constructed.
"""

from collections.abc import Sequence
from dataclasses import dataclass

from jasil.profile import (
    DeploymentTopology,
    JobWorkerMode,
    StateBackendKind,
    classify_state_uri,
    resolve_topology,
)
from jasil.settings import JasilSettings, RuntimeSources

# Shown in the report when a capability URI was left to the profile.
_PROFILE_DEFAULT = "profile default"

# The URI scheme with which a host disables an optional capability (storage, events, realtime).
_DISABLED_SCHEME = "none"


@dataclass(frozen=True)
class StateSource:
    """A configured source of ephemeral state.

    Attributes:
        label: The setting backing this state (e.g. ``state_uri``).
        uri: The effective storage URI.
        applies: Whether this source is active — a capability the host disabled
            cannot be misconfigured.
    """

    label: str
    uri: str
    applies: bool = True

    @property
    def backend(self) -> StateBackendKind:
        """The classified backend for this source's URI."""
        return classify_state_uri(self.uri)


@dataclass(frozen=True)
class CapabilityRow:
    """One line of the capability report.

    Attributes:
        name: Capability name (state / storage / events / realtime / lock / mail / geocoding / weather / isolation /
            clock).
        backend: The resolved backend (e.g. ``memory``, ``local``, ``system``).
        source: Where the value came from (setting name or ``profile default``).
    """

    name: str
    backend: str
    source: str


@dataclass(frozen=True)
class CapabilityReport:
    """A rendered snapshot of how each capability is wired at startup."""

    topology: DeploymentTopology
    rows: tuple[CapabilityRow, ...]

    def render(self) -> str:
        """Render the report as a multi-line, aligned string."""
        header = (
            f"Deployment profile: {self.topology.profile.value} "
            f"(web_workers={self.topology.web_workers}, "
            f"job_worker_mode={self.topology.job_worker_mode.value}, "
            f"multi_process={self.topology.multi_process}, "
            f"multi_node={self.topology.multi_node})"
        )
        width = max((len(row.name) for row in self.rows), default=0)
        lines = [f"  {row.name.ljust(width)} -> {row.backend}  (source: {row.source})" for row in self.rows]
        return "\n".join([header, *lines])


def _scheme_of(uri: str) -> str:
    """Return a URI's scheme, or ``invalid`` when it carries none: the value may hold a password."""
    scheme, separator, _ = uri.partition("://")
    return scheme if separator else "invalid"


def _is_disabled(uri: str) -> bool:
    """Whether ``uri`` disables an optional capability (storage, events, realtime) with ``none://``."""
    return _scheme_of(uri) == _DISABLED_SCHEME


def _optional_backend_of(uri: str) -> str:
    """Name the backend of an optional capability: ``disabled`` for ``none://``, else its scheme."""
    return "disabled" if _is_disabled(uri) else _scheme_of(uri)


def _mail_backend_of(uri: str | None, *, secure: bool) -> str:
    """Name the mail backend for the report without ever echoing the value.

    A mail URI is operator input that may carry a mistyped credential, and the
    report is logged before the URI is validated, so a value with no ``://`` is
    reported as ``invalid`` rather than as itself. A cleartext relay says so.
    """
    if not uri:
        return "disabled"
    scheme, separator, _ = uri.partition("://")
    if not (separator and scheme.isalnum()):
        return "invalid"
    scheme = scheme.lower()
    return f"{scheme} (cleartext)" if scheme == "smtp" and not secure else scheme


def _service_backend_of(uri: object) -> str:
    """Name the service a geocoding or weather URI selects, without ever echoing the value, which may be of any type."""
    if not uri:
        return "disabled"
    if not isinstance(uri, str):
        return "invalid"
    scheme, separator, _ = uri.partition("://")
    return scheme.lower() if separator and scheme.replace("+", "").replace("-", "").isalnum() else "invalid"


def _source_of(configured: str | None, label: str) -> str:
    """Name what supplied a capability URI: the host's setting, or the profile."""
    return label if configured else _PROFILE_DEFAULT


def _service_row(name: str, section: object, *, sourced: bool) -> CapabilityRow:
    """Report geocoding or weather. Its settings may be of any type, since a bad one disables it and no more."""
    if sourced:
        return CapabilityRow(name, "runtime", "runtime source")
    if not hasattr(section, "uri"):
        return CapabilityRow(name, "invalid", name)
    return CapabilityRow(name, _service_backend_of(section.uri), f"{name}.uri" if section.uri else "not configured")


def build_capability_report(settings: JasilSettings, sources: RuntimeSources | None = None) -> CapabilityReport:
    """Build the observational capability report for startup logging.

    Args:
        settings: The configuration the platform is being built from.
        sources: The runtime sources, when the host passed any. A sourced
            capability reports the ``runtime`` backend, since its settings are
            not known until the first call.

    Returns:
        A ``CapabilityReport`` reflecting the effective wiring: the backend each
        capability resolved to, and whether that came from an explicit setting or
        from the deployment profile's default.

    Raises:
        ValueError: When a capability URI is unset under a profile that has no
            default for it.
    """
    sources = sources if sources is not None else RuntimeSources()
    mail_row = (
        CapabilityRow("mail", "runtime", "runtime source")
        if sources.mail is not None
        else CapabilityRow(
            "mail",
            _mail_backend_of(settings.mail.uri, secure=settings.mail.secure),
            "mail.uri" if settings.mail.uri else "not configured",
        )
    )
    rows = (
        CapabilityRow("state", _scheme_of(settings.resolved_state_uri), _source_of(settings.state_uri, "state_uri")),
        CapabilityRow(
            "storage",
            _optional_backend_of(settings.resolved_storage_uri),
            _source_of(settings.storage_uri, "storage_uri"),
        ),
        CapabilityRow(
            "events", _optional_backend_of(settings.resolved_events_uri), _source_of(settings.events_uri, "events_uri")
        ),
        CapabilityRow(
            "realtime",
            _optional_backend_of(settings.resolved_realtime_uri),
            "realtime_uri"
            if settings.realtime_uri
            else f"follows events_uri ({_source_of(settings.events_uri, 'events_uri')})",
        ),
        CapabilityRow("lock", _scheme_of(settings.resolved_lock_uri), _source_of(settings.lock_uri, "lock_uri")),
        mail_row,
        _service_row("geocoding", settings.geocoding, sourced=sources.geocoding is not None),
        _service_row("weather", settings.weather, sourced=sources.weather is not None),
        CapabilityRow(
            "isolation",
            _scheme_of(settings.resolved_isolation_uri),
            _source_of(settings.isolation.uri, "isolation.uri"),
        ),
        CapabilityRow("clock", "system", "always the system clock"),
    )
    return CapabilityReport(topology=topology_of(settings), rows=rows)


def topology_of(settings: JasilSettings) -> DeploymentTopology:
    """Return the deployment topology ``settings`` describe.

    The one place that turns settings into a topology, so the report, every rule
    and the job-worker entry points agree on what shape a deployment has.

    Args:
        settings: The configuration the platform is being built from.

    Returns:
        The resolved topology.
    """
    return resolve_topology(
        profile=settings.profile,
        web_workers=settings.web_workers,
        job_worker_mode=settings.job_worker_mode,
    )


def check_deployment_consistency(settings: JasilSettings) -> list[str]:
    """Return every fatal wiring inconsistency in ``settings`` (empty when sound).

    The entry point ``build_platform`` uses: it resolves the capability URIs the
    profile would actually build from, then applies all seven rules to them.

    Args:
        settings: The configuration the platform is being built from.

    Returns:
        Human-readable issue messages; empty when the wiring is consistent.

    Raises:
        ValueError: When a capability URI is unset under a profile that has no
            default for it.
    """
    topology = topology_of(settings)
    return [
        *check_state_consistency(
            topology=topology,
            state_sources=(
                StateSource(label="state_uri", uri=settings.resolved_state_uri),
                # Disabled (``none://``), there is no bus to diverge across processes.
                StateSource(
                    label="events_uri",
                    uri=settings.resolved_events_uri,
                    applies=not _is_disabled(settings.resolved_events_uri),
                ),
                # Unset, it *is* the events URI, already checked above: flagging
                # it again would name a setting the operator never wrote.
                StateSource(
                    label="realtime_uri",
                    uri=settings.resolved_realtime_uri,
                    applies=bool(settings.realtime_uri) and not _is_disabled(settings.resolved_realtime_uri),
                ),
            ),
        ),
        *check_storage_consistency(
            topology=topology,
            storage_uri=settings.resolved_storage_uri,
            storage_label="storage_uri",
        ),
        *check_audit_sink_consistency(
            topology=topology,
            # Disabled, auditing builds no sink, so there is nothing to judge.
            sink_uri=settings.audit.external_sink_uri if settings.audit.enabled else None,
            sink_label="audit.external_sink_uri",
        ),
        *check_lock_consistency(
            topology=topology,
            lock_uri=settings.resolved_lock_uri,
            lock_label="lock_uri",
        ),
        *check_mail_consistency(
            topology=topology,
            mail_uri=settings.mail.uri,
            mail_label="mail.uri",
        ),
        *check_job_worker_consistency(
            topology=topology,
            jobs_enabled=settings.jobs.enabled,
        ),
        *check_isolation_consistency(
            topology=topology,
            isolation_uri=settings.resolved_isolation_uri,
            isolation_label="isolation.uri",
        ),
    ]


def check_state_consistency(
    *,
    topology: DeploymentTopology,
    state_sources: Sequence[StateSource],
) -> list[str]:
    """Return fatal issues for cross-process backends (empty when consistent).

    A multi-process deployment that resolves a cross-process backend to
    process-local memory is fatally misconfigured: ephemeral state (rate-limit
    counters, escalating gates, single-use tokens) and the in-process event bus
    would silently diverge across processes, and in-process realtime hints would
    never leave the process that published them. State stores, the event bus and
    the realtime channel share the ``memory://`` / ``redis://`` vocabulary, so all
    three are validated here.

    Args:
        topology: The deployment topology.
        state_sources: The active cross-process backends to validate (the
            resolved state, event-bus and realtime URIs).

    Returns:
        Human-readable issue messages; empty when consistent. The ``custom``
        profile gets no exemption: it promises no defaults, but a declared multi-process
        topology still contradicts a process-local backend.
    """
    if not topology.multi_process:
        return []
    issues: list[str] = []
    for source in state_sources:
        if not source.applies or source.backend is StateBackendKind.REDIS:
            continue
        reason = (
            "process-local memory" if source.backend is StateBackendKind.MEMORY else "an unrecognized storage scheme"
        )
        issues.append(
            f"{source.label} resolves to {reason}, but this deployment runs multiple processes "
            f"({topology.multi_process_reason}) that need a backend shared across them. Point it at "
            f"Redis (redis://...) or run a single process under the local profile."
        )
    return issues


def check_storage_consistency(
    *,
    topology: DeploymentTopology,
    storage_uri: str,
    storage_label: str,
) -> list[str]:
    """Return a fatal issue when multi-node storage resolves to local disk.

    Under the ``distributed`` profile replicas run on separate nodes that do not
    share a filesystem, so blob storage must be object storage. Several processes
    of a ``local`` deployment share one host disk, so local storage stays valid
    there and is not flagged.

    Args:
        topology: The deployment topology.
        storage_uri: The resolved blob-storage URI.
        storage_label: The setting backing blob storage (for the message).

    Returns:
        A single-item issue list when misconfigured; empty otherwise.
    """
    if not topology.multi_node:
        return []
    if not storage_uri.strip().lower().startswith("local://"):
        return []
    return [
        f"{storage_label} resolves to the local filesystem, but "
        f"profile={topology.profile.value} runs replicas on separate nodes that do "
        f"not share a disk. Point it at object storage (s3://bucket/...)."
    ]


def check_audit_sink_consistency(
    *,
    topology: DeploymentTopology,
    sink_uri: str | None,
    sink_label: str,
) -> list[str]:
    """Return a fatal issue when a multi-node deployment copies audit checkpoints to local disk.

    Under the ``distributed`` profile replicas run on separate nodes that do not
    share a filesystem, and audit maintenance runs on whichever node takes the
    lock, so a ``file://`` sink would leave each checkpoint copy on a different
    node's disk. No sink, or an object-store sink, is not flagged.

    Args:
        topology: The deployment topology.
        sink_uri: The audit external sink URI, or ``None`` when no sink is built.
        sink_label: The setting backing the sink (for the message).

    Returns:
        A single-item issue list when misconfigured; empty otherwise.
    """
    if not topology.multi_node or not sink_uri:
        return []
    if sink_uri.partition("://")[0].strip().lower() != "file":
        return []
    return [
        f"{sink_label} resolves to a local directory, but profile={topology.profile.value} runs replicas on "
        f"separate nodes that do not share a disk, so checkpoint copies would scatter across them. Point it at "
        f"object storage (s3://bucket/prefix)."
    ]


def check_lock_consistency(
    *,
    topology: DeploymentTopology,
    lock_uri: str,
    lock_label: str,
) -> list[str]:
    """Return a fatal issue when a multi-process deployment uses a no-op lock.

    The coordination lock makes scheduled and backfill work single-runner across
    processes. Whenever the topology is multi-process, an in-process ``noop://``
    lock coordinates nothing, so every process would run every interval job (the
    retention prune, a backfill, an upstream sync). Only the ``local`` profile has
    a default lock (``noop://``); ``distributed`` and ``custom`` must set one. So
    this trips on an explicit ``lock_uri="noop://"``, or on the ``local`` default
    paired with several processes. A single-process deployment has
    nothing to coordinate, so ``noop`` stays valid there.

    Args:
        topology: The deployment topology.
        lock_uri: The resolved coordination-lock URI.
        lock_label: The setting backing the lock (for the message).

    Returns:
        A single-item issue list when misconfigured; empty otherwise.
    """
    if not topology.multi_process:
        return []
    if not lock_uri.strip().lower().startswith("noop://"):
        return []
    return [
        f"{lock_label} resolves to an in-process no-op lock, but this deployment runs multiple "
        f"processes ({topology.multi_process_reason}) that would each run scheduled jobs. Point it at "
        f"the shared database lock (postgres-advisory://, or mysql-named:// on MySQL and MariaDB)."
    ]


def check_mail_consistency(
    *,
    topology: DeploymentTopology,
    mail_uri: str | None,
    mail_label: str,
) -> list[str]:
    """Return a fatal issue when a multi-process deployment records mail in memory.

    ``memory://`` keeps each message in the sending process's outbox and never
    delivers it. In a single process that is a test fixture; in a multi-process
    deployment — including a standalone job worker, whose handlers are where mail
    is sent — it is production mail silently going nowhere. Unset mail is not
    flagged: it raises on every send, so it cannot drop a message unnoticed.

    Args:
        topology: The deployment topology.
        mail_uri: The configured mail URI, or ``None`` when mail is unset.
        mail_label: The setting backing mail (for the message).

    Returns:
        A single-item issue list when misconfigured; empty otherwise.
    """
    if not mail_uri or not topology.multi_process:
        return []
    # ``build_platform`` accepts only the literal ``scheme://`` form, so this is
    # the same test the builder applies.
    if mail_uri.partition("://")[0].lower() != "memory":
        return []
    return [
        f"{mail_label} resolves to the in-memory mail recorder, but this deployment runs multiple "
        f"processes ({topology.multi_process_reason}), and no message would ever be delivered. Point it "
        f"at a relay (smtp:// or smtps://), or leave it unset."
    ]


def check_isolation_consistency(
    *,
    topology: DeploymentTopology,
    isolation_uri: str,
    isolation_label: str,
) -> list[str]:
    """Return a fatal issue when a multi-process deployment runs isolated work inline.

    ``inline://`` calls the target in the caller's thread with no timeout and no memory limit, so a hostile input
    can hold or crash the very process that serves requests. In a single process that is a developer's machine or a
    test; a deployment of several processes is not, and must use ``process://``.

    Args:
        topology: The deployment topology.
        isolation_uri: The resolved isolation URI.
        isolation_label: The setting backing isolation (for the message).

    Returns:
        A single-item issue list when misconfigured; empty otherwise.
    """
    if not topology.multi_process:
        return []
    if _scheme_of(isolation_uri.strip().lower()) != "inline":
        return []
    return [
        f"{isolation_label} resolves to inline://, which runs isolated work in the calling process with no timeout "
        f"or memory limit, but this deployment runs multiple processes ({topology.multi_process_reason}). Point it "
        f"at process://, or leave it unset."
    ]


def check_job_worker_consistency(
    *,
    topology: DeploymentTopology,
    jobs_enabled: bool,
) -> list[str]:
    """Return a fatal issue when standalone job workers are declared with jobs off.

    ``job_worker_mode=standalone`` tells every process that other processes
    consume durable jobs, which makes the other rules stricter. With
    ``jobs.enabled`` false the publisher writes no durable jobs, so there is
    nothing for such a consumer to run and the declaration would only impose
    constraints nothing justifies.

    Args:
        topology: The deployment topology.
        jobs_enabled: Whether the durable-job pipeline is enabled.

    Returns:
        A single-item issue list when contradictory; empty otherwise.
    """
    if topology.job_worker_mode is not JobWorkerMode.STANDALONE or jobs_enabled:
        return []
    return [
        "job_worker_mode=standalone declares standalone job workers, but jobs.enabled is false, "
        "so the durable-job pipeline is dormant and no worker can consume anything. Enable "
        "jobs, or leave job_worker_mode at in_process."
    ]
