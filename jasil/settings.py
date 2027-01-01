"""Host-supplied configuration for JASIL.

JASIL never reads environment variables or secret files itself. The host builds a
:class:`JasilSettings` from whatever configuration source it likes and installs
it once at startup::

    import jasil.settings as jasil_settings

    jasil_settings.configure(
        jasil_settings.JasilSettings(
            profile=jasil.DeploymentProfile.DISTRIBUTED,
            state_uri="redis://cache:6379/0",
            storage_uri="s3://bucket",
            events_uri="redis://cache:6379/1",
        )
    )

Every component reads the installed settings through :func:`get_settings`.

**Shape.** Configuration is grouped by concern — :class:`JobSettings`,
:class:`EventLogSettings`, :class:`AuditSettings`, :class:`GeocodingSettings`, :class:`WeatherSettings`,
:class:`MailSettings`, :class:`NetworkSettings`, :class:`StorageSettings`, :class:`IsolationSettings` —
rather than one flat list, so a host enabling durable jobs reads one small class.
Only the values describing the *deployment shape* sit at the top level.

**Profile defaults.** The capability URIs may be left unset, in which case
the deployment profile supplies the default: ``local`` resolves to the
single-process backends, while ``distributed`` and ``custom`` refuse to guess and
raise, because a Redis host or bucket name cannot be inferred. The one exception
is ``realtime_uri``, which follows ``events_uri`` in every profile when unset, and ``isolation.uri``, which
resolves to ``process://`` in every profile: a child process needs no host to point at.
"""

import base64
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Literal

from jasil._core.limits import (
    MAX_AUDIT_APP_NAME_LENGTH,
    MAX_AUDIT_APP_VERSION_LENGTH,
    MAX_AUDIT_RETENTION_DAYS,
    MAX_JOB_BATCH_SIZE,
    MAX_JOB_SECONDS,
    MAX_PARTITION_DAYS_AHEAD,
    MAX_RETENTION_DAYS,
)
from jasil._core.mail_problems import MailProblem, MailProblemCode, mail_problems
from jasil._core.registry import ConfigSlot
from jasil.profile import DeploymentProfile, JobWorkerMode, parse_job_worker_mode, parse_profile

__all__ = [
    "AuditSettings",
    "EventLogSettings",
    "GeocodingCredential",
    "GeocodingSettings",
    "IsolationSettings",
    "JasilSettings",
    "JobSettings",
    "MailProblem",
    "MailProblemCode",
    "MailSettings",
    "NetworkSettings",
    "RuntimeSources",
    "StorageSettings",
    "WeatherSettings",
    "configure",
    "get_settings",
    "is_configured",
    "mail_problems",
    "reset",
]


@dataclass(frozen=True)
class JobSettings:
    """Durable-job pipeline configuration.

    Attributes:
        enabled: Route events through the transactional outbox instead of the
            event bus. When false the whole jobs layer stays dormant.
        lease_seconds: How long a worker may go silent before the reaper may
            reclaim the jobs it holds. A running worker renews its leases on every
            heartbeat, so this is *not* a cap on handler runtime (see
            ``max_runtime_seconds``). Must be at least three
            ``heartbeat_interval_seconds``.
        batch_size: Maximum rows claimed or relayed per pass, 1 to 1000.
        backoff_base_seconds: First retry delay; doubles per attempt. At least 0.
        backoff_max_seconds: Ceiling for the exponential backoff; not below
            ``backoff_base_seconds``.
        defer_max_seconds: Furthest ahead a handler may defer itself with
            ``DeferJob``, or wait between passes with ``ContinueJob``; a later
            instant is clamped to it.
        max_deferrals: Deferrals a job's handler may take before a further
            ``DeferJob`` is treated as an ordinary failure. Deferrals through a
            storage or database outage do not count.
        max_continuations: Continuations a job may take before a further
            ``ContinueJob`` is treated as an ordinary failure. At least 0.
        poll_interval_seconds: Idle wait between empty polls; greater than zero.
        max_runtime_seconds: The longest a single handler is kept leased. Past it
            the job is abandoned to the reaper, the handler is told to stop
            (``jasil.jobs.lease_lost``), and the rest of the worker's batch is
            released to run elsewhere. Must not be below ``lease_seconds``.
        record_attempts: Write one ``jasil_job_attempts`` row per attempt to run a job:
            which worker ran it, when, for how long, and how it ended. On by
            default; ``False`` skips every attempt write (job processing is
            unaffected) and the attempt-derived admin fields read ``None``.
        heartbeat_interval_seconds: Interval between worker heartbeats, each of
            which renews held leases and refreshes the worker-registry row.
            Greater than zero.
        max_attempts: Attempts before a job is dead-lettered; at least 1.
        retention_days: Age at which relayed outbox rows, completed jobs, their
            attempt history, and stopped and stale worker rows are pruned. A job
            that is pending, claimed or dead-lettered keeps its whole history.
            ``<= 0`` disables pruning.
        outage_defer_max_seconds: How long a job whose handler cannot reach
            storage or the database is deferred instead of failed, counted from
            its first such deferral. Past it each outage error is an ordinary
            failure. ``0`` fails every outage error as before.
    """

    enabled: bool = False
    lease_seconds: int = 300
    max_runtime_seconds: int = 1800
    record_attempts: bool = True
    batch_size: int = 20
    backoff_base_seconds: int = 60
    backoff_max_seconds: int = 3600
    defer_max_seconds: int = 86400
    max_deferrals: int = 100
    max_continuations: int = 10_000
    poll_interval_seconds: float = 5.0
    heartbeat_interval_seconds: float = 15.0
    max_attempts: int = 5
    retention_days: int = 30
    # Last, after every field of earlier releases, so a host passing them by position keeps their meaning.
    outage_defer_max_seconds: int = 86400

    def __post_init__(self) -> None:
        """Reject values the job pipeline cannot honour, where the host configures JASIL.

        The timing rules keep a lease alive: one heartbeat renews leases and proves the worker alive, so the
        lease has to outlast several missed beats, and a handler has to be allowed at least one lease.
        ``lease_seconds >= 3 * heartbeat_interval_seconds`` is also the threshold
        ``jasil.admin.get_workers_summary`` uses to call a worker stale, so a worker is flagged stale no later
        than its leases start expiring.

        Raises:
            ValueError: When a numeric setting is out of range, or the timings cannot keep a lease alive.
        """
        for name in ("poll_interval_seconds", "heartbeat_interval_seconds"):
            # Written so that NaN, for which every comparison is false, is refused too.
            if not 0 < getattr(self, name) <= MAX_JOB_SECONDS:
                raise ValueError(
                    f"jobs.{name} must be greater than zero and at most {MAX_JOB_SECONDS}, not {getattr(self, name)}"
                )
        minimums = {
            "batch_size": 1,
            "max_attempts": 1,
            "backoff_base_seconds": 0,
            "defer_max_seconds": 0,
            "max_deferrals": 0,
            "max_continuations": 0,
            "outage_defer_max_seconds": 0,
        }
        for name, minimum in minimums.items():
            if getattr(self, name) < minimum:
                raise ValueError(f"jobs.{name} must be at least {minimum}, not {getattr(self, name)}")
        maximums = {
            "batch_size": MAX_JOB_BATCH_SIZE,
            "lease_seconds": MAX_JOB_SECONDS,
            "max_runtime_seconds": MAX_JOB_SECONDS,
            "backoff_base_seconds": MAX_JOB_SECONDS,
            "backoff_max_seconds": MAX_JOB_SECONDS,
            "defer_max_seconds": MAX_JOB_SECONDS,
            "outage_defer_max_seconds": MAX_JOB_SECONDS,
            "retention_days": MAX_RETENTION_DAYS,
        }
        for name, maximum in maximums.items():
            if getattr(self, name) > maximum:
                raise ValueError(f"jobs.{name} must be at most {maximum}, not {getattr(self, name)}")
        if self.backoff_max_seconds < self.backoff_base_seconds:
            raise ValueError(
                f"jobs.backoff_max_seconds ({self.backoff_max_seconds}) must not be below "
                f"jobs.backoff_base_seconds ({self.backoff_base_seconds})"
            )
        floor = 3 * self.heartbeat_interval_seconds
        if self.lease_seconds < floor:
            raise ValueError(
                f"jobs.lease_seconds ({self.lease_seconds}) must be at least three heartbeat intervals "
                f"({floor:g} s, from jobs.heartbeat_interval_seconds={self.heartbeat_interval_seconds:g}): "
                "a worker is renewed on its heartbeat, and two missed beats must not expire a lease"
            )
        if self.max_runtime_seconds < self.lease_seconds:
            raise ValueError(
                f"jobs.max_runtime_seconds ({self.max_runtime_seconds}) must not be below "
                f"jobs.lease_seconds ({self.lease_seconds})"
            )


@dataclass(frozen=True)
class EventLogSettings:
    """Event-observability trail configuration.

    Attributes:
        enabled: Record every event's lifecycle to the ``event_log`` table.
        retention_days: Age at which trail rows are pruned. ``<= 0`` disables
            pruning.
    """

    enabled: bool = False
    retention_days: int = 30

    def __post_init__(self) -> None:
        """Reject a retention no cutoff date can represent.

        Raises:
            ValueError: When ``retention_days`` exceeds the maximum.
        """
        if self.retention_days > MAX_RETENTION_DAYS:
            raise ValueError(
                f"event_log.retention_days must be at most {MAX_RETENTION_DAYS}, not {self.retention_days}"
            )


@dataclass(frozen=True)
class AuditSettings:
    """Audit-trail configuration (see :mod:`jasil.audit`).

    The values are checked when the object is built, so a bad one fails where the host
    configures JASIL rather than on the first audited request.

    Attributes:
        enabled: Write audit rows. When false :func:`jasil.audit.stage` and
            :func:`jasil.audit.record_detached` validate their arguments and then do nothing,
            and :func:`jasil.audit.run_audit_maintenance` is a no-op.
        retention_days: Age at which whole daily partitions are dropped. ``<= 0`` keeps every
            row. Must be at least ``retention_floor_days`` when positive, and at most 36500. The host maps its
            deployment profile onto this value; JASIL only supplies the neutral default.
        retention_floor_days: The youngest age the database-side guard will let
            ``jasil_audit_drop_partitions`` drop, whatever the caller asks for. The value used is
            the one baked into the function when migration ``rev0006`` ran; see
            :func:`jasil.audit.retention_floor_sql` to change it. Must be between 1 and 36500.
        legal_hold: Suspend all pruning.
        partition_days_ahead: How many days of daily partitions the maintenance keeps created
            ahead of today (PostgreSQL). A row whose day has no partition is rejected, so this is
            the margin by which maintenance may stop running. Must be between 1 and 366.
        checkpoint_window_minutes: Length of one tamper-evidence window. Must be at least 1 and divide a
            day (1440 minutes) evenly, so that no window straddles two daily partitions.
        checkpoint_grace_minutes: How long past its end a window waits before it is sealed, so a
            transaction that inserted a row inside it but commits later is still counted.
        signing_key: Ed25519 private key, base64 of the 32 raw bytes, used to sign checkpoints.
            ``None`` writes unsigned, hash-chained checkpoints. Needs ``jasil[audit]``.
        external_sink_uri: ``file:///directory`` or ``s3://bucket/prefix`` — a write-once copy of
            every checkpoint, kept outside the database. ``None`` keeps checkpoints in the
            database only.
        max_details_bytes: Largest serialized ``details`` payload a row may carry. Must be at
            least 1.
        app_name: Stamped on every row as ``app_name``.
        app_version: Stamped on every row as ``app_version``.
    """

    enabled: bool = True
    retention_days: int = 90
    retention_floor_days: int = 30
    legal_hold: bool = False
    partition_days_ahead: int = 7
    checkpoint_window_minutes: int = 15
    checkpoint_grace_minutes: int = 5
    signing_key: str | None = field(default=None, repr=False)
    external_sink_uri: str | None = field(default=None, repr=False)
    max_details_bytes: int = 4096
    app_name: str | None = None
    app_version: str | None = None

    def __post_init__(self) -> None:
        """Reject values the audit machinery cannot honour.

        Raises:
            ValueError: When a numeric setting is out of range, ``retention_days`` is positive
                but below ``retention_floor_days`` (every prune would be refused by the guard),
                ``app_name`` / ``app_version`` is longer than its column, or ``signing_key`` is not
                the base64 of 32 bytes.
        """
        minimums = {
            "retention_floor_days": 1,
            "partition_days_ahead": 1,
            "checkpoint_window_minutes": 1,
            "checkpoint_grace_minutes": 0,
            "max_details_bytes": 1,
        }
        for name, minimum in minimums.items():
            if getattr(self, name) < minimum:
                raise ValueError(f"audit.{name} must be at least {minimum}, not {getattr(self, name)}")
        maximums = {
            "retention_days": MAX_AUDIT_RETENTION_DAYS,
            "retention_floor_days": MAX_AUDIT_RETENTION_DAYS,
            "partition_days_ahead": MAX_PARTITION_DAYS_AHEAD,
        }
        for name, maximum in maximums.items():
            if getattr(self, name) > maximum:
                raise ValueError(f"audit.{name} must be at most {maximum}, not {getattr(self, name)}")
        if 1440 % self.checkpoint_window_minutes:
            raise ValueError(
                f"audit.checkpoint_window_minutes ({self.checkpoint_window_minutes}) must divide a day (1440) evenly"
            )
        for name, limit in (("app_name", MAX_AUDIT_APP_NAME_LENGTH), ("app_version", MAX_AUDIT_APP_VERSION_LENGTH)):
            value = getattr(self, name)
            if value is not None and len(value) > limit:
                raise ValueError(f"audit.{name} is {len(value)} characters; the limit is {limit}")
        if self.signing_key is not None:
            # Checked here, without importing ``cryptography``, so a typo fails where the host configures JASIL
            # instead of silently stopping the sealing (and the retention behind it) at the first window.
            try:
                length = len(base64.b64decode(self.signing_key, validate=True))
            except ValueError:  # binascii.Error is a ValueError
                length = -1
            if length != 32:
                raise ValueError("audit.signing_key must be the base64 of a 32-byte Ed25519 private key")
        if 0 < self.retention_days < self.retention_floor_days:
            raise ValueError(
                f"audit.retention_days ({self.retention_days}) must be at least audit.retention_floor_days "
                f"({self.retention_floor_days}), or <= 0 to keep every row"
            )


@dataclass(frozen=True)
class GeocodingCredential:
    """A secret sent with every geocoding request, and where the upstream expects it.

    Attributes:
        placement: ``"header"`` sends it as a request header, ``"query"`` as a query-string parameter. Prefer
            ``"header"`` where the service takes both: a URL is logged in more places than a header is.
        name: The header or parameter name, such as ``X-Api-Key``. ASCII letters, digits and the other characters
            a header name may hold; not one reserved for the request itself: the headers ``Host``,
            ``User-Agent``, ``Content-Length``, ``Transfer-Encoding`` and ``Connection``, or the parameters ``lat``,
            ``lon``, ``format``, ``point.lat``, ``point.lon`` and ``size``.
        value: The whole value, including any scheme the service expects (``Bearer <key>``). Printable ASCII with
            no space around it.
    """

    placement: Literal["header", "query"]
    name: str
    value: str = field(repr=False)


@dataclass(frozen=True)
class GeocodingSettings:
    """Reverse-geocoding backend configuration.

    Attributes:
        uri: ``nominatim://host[:port][/path]``, ``photon://...`` or
            ``pelias://...`` (HTTPS), or the same with ``+http``, as in
            ``photon+http://...`` (cleartext, for a self-hosted instance on a
            private network). The scheme names the API the server speaks. The
            path is what comes before ``/reverse``, in ASCII letters, digits,
            ``-``, ``.``, ``_`` and ``~``. No userinfo, query or fragment. The host
            passes SSRF validation (see :class:`NetworkSettings`). Unset
            disables the capability; so does any value that cannot be used,
            which is logged. Geocoding never fails the platform build.
        rate_limit: Maximum requests per second to the upstream, shared by every process on the platform's
            state (every process on one Redis, or the one process on ``memory://``); ``<= 0`` disables
            throttling, and a rate below one request a day disables geocoding.
        credential: The :class:`GeocodingCredential` the upstream requires, or ``None``. One that cannot be used, or
            is combined with a cleartext ``+http`` scheme, disables geocoding, which is logged.
        user_agent: ``User-Agent`` sent upstream. Nominatim's usage policy
            requires an identifying value, so hosts should set their own. One that cannot be sent disables
            geocoding, which is logged.
    """

    uri: str | None = field(default=None, repr=False)
    rate_limit: float = 1.0
    credential: GeocodingCredential | None = None
    user_agent: str = "jasil (ReverseGeocoding)"


@dataclass(frozen=True)
class WeatherSettings:
    """Weather backend configuration.

    Attributes:
        uri: ``open-meteo://`` for the hosted Open-Meteo, ``open-meteo://host[:port][/path]`` for one of your own
            (HTTPS), or ``open-meteo+http://host...`` (cleartext, for one on a private network), or
            ``visual-crossing://`` or ``openweather://``, which take no other host. The path is what comes
            before ``/v1``, in ASCII letters, digits, ``-``, ``.``, ``_`` and ``~``. No userinfo, query or fragment.
            A host of your own passes SSRF validation (see :class:`NetworkSettings`). Unset disables the capability;
            so does any value that cannot be used, which is logged. Weather never fails the platform build.
        api_key: The service's key, or ``None``. OpenWeather needs one, and so does Open-Meteo's customer host when
            ``uri`` names it. Every service takes it in the query string. Printable ASCII with no space around it.
            One that cannot be used, or is combined with a cleartext ``+http`` scheme, disables weather, which is
            logged.
        rate_limit: Maximum requests per second to the service, shared by every process on the platform's state,
            as in :class:`GeocodingSettings`; ``<= 0`` disables throttling, and a rate below one request a day
            disables weather.
        daily_limit: Most requests per UTC day, counted in the platform's state and so shared in the same way; a
            lookup past it is deferred to the next UTC midnight. On ``memory://`` a restart starts the count
            again. ``0`` means no limit, and a negative value disables weather. It counts requests, not what a
            service bills: Visual Crossing counts each past hour returned. OpenWeather bills for
            more than 1,000 a day.
        user_agent: ``User-Agent`` sent upstream. One that cannot be sent disables weather, which is logged.
    """

    uri: str | None = field(default=None, repr=False)
    api_key: str | None = field(default=None, repr=False)
    rate_limit: float = 1.0
    daily_limit: int = 1000
    user_agent: str = "jasil (Weather)"


@dataclass(frozen=True)
class MailSettings:
    """Outbound-mail backend configuration.

    Attributes:
        uri: ``memory://`` (tests), ``smtp://host[:port]`` (STARTTLS, default
            port 587) or ``smtps://host[:port]`` (implicit TLS, default port
            465). Unset disables mail: sending raises
            :class:`~jasil.providers.MailNotConfiguredError`. Credentials never
            belong in the URI. The host is trusted operator configuration and
            is not checked against the SSRF address denylist (a relay is
            normally on a private network): never derive it from user input.
            ``memory://`` is refused in a multi-process deployment (see
            ``enforce_deployment_consistency``), where no message would ever be
            delivered.
        from_address: Default sender identity, ``"addr"`` or ``"Name <addr>"``,
            used when a ``MailMessage`` sets no ``from_address``. Required for
            the SMTP schemes. Independent of ``username``.
        secure: ``True`` (the default) requires verified TLS. ``False`` sends
            over a cleartext connection and is accepted only for ``smtp://``,
            only when the host resolves exclusively to private, loopback or
            link-local addresses (re-checked on every send), and never together with ``username`` / ``password``.
            That check resolves the host while the platform is built, so it
            needs a working resolver at startup.
        username: SMTP login, when the server requires authentication.
        password: SMTP password. Required with ``username``, and the reverse.
        ehlo_hostname: Name announced in ``EHLO``. Defaults to this machine's
            hostname; set a fully qualified one for a relay that rejects a bare
            name.
    """

    uri: str | None = field(default=None, repr=False)
    from_address: str = ""
    secure: bool = True
    username: str | None = None
    password: str | None = field(default=None, repr=False)
    ehlo_hostname: str | None = None


@dataclass(frozen=True)
class NetworkSettings:
    """Outbound-egress configuration.

    Attributes:
        ssrf_allowed_hosts: Hostnames and CIDRs exempt from the SSRF address
            denylist, so a self-hosted service on a private network stays
            reachable. Every use is logged. Prefer a CIDR: a *hostname* entry
            exempts every address that name resolves to, including a cloud
            metadata endpoint.
    """

    ssrf_allowed_hosts: tuple[str, ...] = ()


@dataclass(frozen=True)
class StorageSettings:
    """Settings of the ``local://`` storage backend; ``s3://`` takes none.

    Attributes:
        local_url_prefix: URL path prefix of the links ``local://`` builds, for a
            host that serves the data directory under a path such as ``/media``.
            Empty serves from the root. Ignored for ``s3://``.
        local_plain_areas: Areas stored directly under ``data_dir`` as
            ``{data_dir}/{area}/{key}`` for human browsing. Opaque-layout objects
            in these areas remain readable until overwritten or deleted. Ignored
            for ``s3://``.
    """

    local_url_prefix: str = ""
    local_plain_areas: frozenset[str] = frozenset()


@dataclass(frozen=True)
class IsolationSettings:
    """Isolated-execution backend configuration (see :class:`~jasil.providers.IsolationProvider`).

    Attributes:
        uri: ``process://`` runs each call in a child process killed at its timeout; ``inline://`` runs it in the
            caller's thread with no timeout or memory limit, for development and tests, and is refused in a
            multi-process deployment (see ``enforce_deployment_consistency``). Unset resolves to ``process://`` in
            every profile.
        preload: Modules the ``process://`` fork server imports once when it starts, so each child starts with
            them loaded instead of importing them per call. The entrypoint (``__main__``) is preloaded before them,
            so it must start its process only under ``if __name__ == "__main__":``. The fork server is
            process-wide and starts on the first isolated call, so the first platform built in a process sets it.
            The fork server forks every child, so a module that starts threads when imported belongs here only if
            it handles a fork (numpy does).
    """

    uri: str | None = None
    preload: tuple[str, ...] = ()


# Capability defaults for the single-process profile. The distributed and custom
# profiles have no equivalent: a Redis host, bucket name, or DSN cannot be
# guessed, so leaving one unset there is a configuration error rather than a
# silent fallback to a process-local backend.
_LOCAL_DEFAULT_URIS = {
    "state_uri": "memory://",
    "storage_uri": "local://",
    "events_uri": "memory://",
    "lock_uri": "noop://",
}


@dataclass(frozen=True)
class JasilSettings:
    """The full JASIL configuration.

    Attributes:
        profile: The deployment shape; supplies the capability-URI defaults.
        web_workers: How many web-server worker processes the host runs. Only the
            *count* matters: four workers under the ``local`` profile are still
            four processes, and process-local state cannot be shared between them,
            so this drives the consistency checks as much as the profile does.
        job_worker_mode: Where durable-job consumers run: ``in_process`` (each API
            process calls ``start_job_worker``) or ``standalone`` (dedicated
            processes call ``run_job_worker``). Like ``web_workers`` it describes
            the deployment's shape, and **every process of the deployment must
            load the same value**: a standalone worker is one more process that
            reaches every capability, and the consistency checks can only see it
            if the API processes know about it too.
        enforce_deployment_consistency: Refuse to build a platform whose wiring
            contradicts its topology (see :mod:`jasil.capabilities`). Set False to
            log the issues as warnings instead — useful on a development machine
            running the distributed profile without Redis.
        data_dir: Root directory for the local storage backend.
        state_uri: ``memory://`` or ``redis://`` / ``rediss://`` / ``unix://``.
        storage_uri: ``local://``, ``s3://`` or ``none://`` (disabled).
        events_uri: ``memory://``, ``redis://`` / ``rediss://`` / ``unix://`` or ``none://`` (disabled).
        lock_uri: ``noop://``, ``postgres-advisory://`` or ``mysql-named://`` (MySQL and MariaDB), with nothing
            after ``://``.
        realtime_uri: ``memory://``, ``redis://`` / ``rediss://`` / ``unix://`` or ``none://`` (disabled)
            — the channel that carries keyed realtime hints to every process
            (see :class:`~jasil.providers.RealtimeProvider`). Unset, it follows
            the resolved ``events_uri`` in every profile — ``memory://`` under
            the ``local`` defaults, the event bus's Redis otherwise — because
            both need the same reach across processes, and a deployment
            upgrading from a release without this setting must keep building.
            Set it to put hints on a different Redis.
        events_stream: The Redis Stream key carrying best-effort events. Streams
            live in one Redis database, so two deployments sharing a database must
            use different streams (and consumer groups) or they would consume each
            other's events. Ignored for ``memory://``. For Redis it must not be empty, which
            ``build_platform`` checks.
        events_group: The Redis consumer group the event bus reads as. Replicas of
            one deployment share a group, so each event is handled once; two
            deployments reading the same stream must not. Ignored for
            ``memory://``. For Redis it must not be empty, which ``build_platform`` checks.
        realtime_channel: The Redis Pub/Sub channel carrying realtime hints.
            Pub/Sub channels are server-wide — the database number in the URI
            does not separate them — so two deployments sharing one Redis server
            must use different channels. Ignored for ``memory://``.
        jobs: Durable-job pipeline configuration.
        event_log: Event-observability trail configuration.
        audit: Audit-trail configuration.
        geocoding: Reverse-geocoding backend configuration.
        mail: Outbound-mail backend configuration.
        network: Outbound-egress configuration.
        storage: Settings of the ``local://`` storage backend.
        isolation: Isolated-execution backend configuration.
        weather: Weather backend configuration.
    """

    profile: DeploymentProfile = DeploymentProfile.LOCAL
    web_workers: int = 1
    job_worker_mode: JobWorkerMode = JobWorkerMode.IN_PROCESS
    enforce_deployment_consistency: bool = True
    data_dir: str = "data"
    state_uri: str | None = field(default=None, repr=False)
    storage_uri: str | None = field(default=None, repr=False)
    events_uri: str | None = field(default=None, repr=False)
    lock_uri: str | None = field(default=None, repr=False)
    realtime_uri: str | None = field(default=None, repr=False)
    realtime_channel: str = "jasil:realtime"
    events_stream: str = "jasil:events"
    events_group: str = "jasil"
    jobs: JobSettings = field(default_factory=JobSettings)
    event_log: EventLogSettings = field(default_factory=EventLogSettings)
    audit: AuditSettings = field(default_factory=AuditSettings)
    geocoding: GeocodingSettings = field(default_factory=GeocodingSettings)
    mail: MailSettings = field(default_factory=MailSettings)
    network: NetworkSettings = field(default_factory=NetworkSettings)
    storage: StorageSettings = field(default_factory=StorageSettings)
    isolation: IsolationSettings = field(default_factory=IsolationSettings)
    weather: WeatherSettings = field(default_factory=WeatherSettings)

    def __post_init__(self) -> None:
        """Take ``profile`` and ``job_worker_mode`` as their names too, the way the parsers read them.

        Raises:
            ValueError: When either names no profile or mode.
        """
        object.__setattr__(self, "profile", parse_profile(self.profile))
        object.__setattr__(self, "job_worker_mode", parse_job_worker_mode(self.job_worker_mode))

    def _resolve(self, name: str) -> str:
        """Return an explicit capability URI, or the profile's default.

        Raises:
            ValueError: When the URI is unset and the profile has no default.
        """
        configured = getattr(self, name)
        if configured:
            return str(configured)
        if self.profile is DeploymentProfile.LOCAL:
            return _LOCAL_DEFAULT_URIS[name]
        raise ValueError(
            f"{name} must be set explicitly for the {self.profile.value!r} deployment profile; "
            f"only the 'local' profile has a default ({_LOCAL_DEFAULT_URIS[name]})."
        )

    @property
    def resolved_state_uri(self) -> str:
        """The effective state-backend URI."""
        return self._resolve("state_uri")

    @property
    def resolved_storage_uri(self) -> str:
        """The effective storage-backend URI."""
        return self._resolve("storage_uri")

    @property
    def resolved_events_uri(self) -> str:
        """The effective event-bus URI."""
        return self._resolve("events_uri")

    @property
    def resolved_lock_uri(self) -> str:
        """The effective lock-backend URI."""
        return self._resolve("lock_uri")

    @property
    def resolved_realtime_uri(self) -> str:
        """The effective realtime-hint URI: ``realtime_uri``, else the resolved ``events_uri``.

        Raises:
            ValueError: When both are unset and the profile has no default.
        """
        return self.realtime_uri or self.resolved_events_uri

    @property
    def resolved_isolation_uri(self) -> str:
        """The effective isolation URI: ``isolation.uri``, else ``process://`` in every profile."""
        return self.isolation.uri or "process://"


_settings: ConfigSlot[JasilSettings] = ConfigSlot(default_factory=JasilSettings)


@dataclass(frozen=True)
class RuntimeSources:
    """Callables returning the current settings of capabilities the host edits at runtime.

    Passed to :func:`jasil.container.build_platform`. For a capability with a
    source, :attr:`JasilSettings.mail` / :attr:`JasilSettings.geocoding` /
    :attr:`JasilSettings.weather` are **ignored**: the platform asks the source instead and rebuilds the backend
    when the returned settings change.

    Each callable is invoked on every use of the provider (every ``send``, every
    ``reverse``, every ``lookup``), outside any lock, and may raise. Making that cheap — a
    process-local cache, a version stamp — is the host's job; JASIL has no
    refresh interval.

    Attributes:
        mail: Returns the current :class:`MailSettings`.
        geocoding: Returns the current :class:`GeocodingSettings`.
        weather: Returns the current :class:`WeatherSettings`.
    """

    mail: Callable[[], MailSettings] | None = None
    geocoding: Callable[[], GeocodingSettings] | None = None
    weather: Callable[[], WeatherSettings] | None = None


def configure(settings: JasilSettings) -> None:
    """Install the host's settings for the process.

    Args:
        settings: The configuration to install.
    """
    _settings.configure(settings)


def get_settings() -> JasilSettings:
    """Return the installed settings, or the all-defaults instance."""
    return _settings.get()


def is_configured() -> bool:
    """Return whether :func:`configure` has been called."""
    return _settings.is_configured()


def reset() -> None:
    """Restore the all-defaults settings.

    For tests; production code configures once at startup and never resets.
    """
    _settings.reset()
