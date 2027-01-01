"""The composition root: build the platform substrate from settings.

``build_platform`` resolves each capability (state, storage, events, realtime,
lock, clock) to a concrete backend based on the deployment profile and returns a
frozen ``Platform`` holding the providers. It is called once at startup and
published process-wide via ``jasil.runtime`` so both request and non-request
code resolve the same instance.

Every capability resolves its backend by URI scheme, independently of the
profile: ``memory``/``redis`` for the state URI; ``local``/``s3``/``none`` for the storage
URI; ``memory``/``redis``/``none`` for the events and realtime URIs;
``noop``/``postgres-advisory``/``mysql-named`` for the lock URI; ``process``/``inline`` for the isolation URI.
``none`` disables the capability.
The deployment profile only shapes the *defaults* those URIs resolve to (see the ``resolved_*`` properties on
:class:`~jasil.settings.JasilSettings`), so ``local``, ``distributed``, and
``custom`` all build the same way — the profile just picks memory-vs-Redis and
local-fs-vs-S3 defaults.

Before anything is constructed, the resolved wiring is checked against the
deployment topology (see :mod:`jasil.capabilities`): a combination that would
silently diverge across processes or nodes stops the build rather than becoming a
production mystery.
"""

import importlib.util
import logging
import math
import re
from collections.abc import Callable, Collection
from dataclasses import dataclass, field, replace
from types import UnionType
from urllib.parse import SplitResult, urlsplit

import jasil._core.network as network
import jasil._core.optional_deps as optional_deps
import jasil._core.redis_clients as redis_clients
import jasil._core.state_keys as state_keys
import jasil.capabilities as capabilities
from jasil._core.mail_problems import SMTP_PORTS, MailProblemCode, mail_problems
from jasil._reloading import ReloadingGeocoding, ReloadingMail, ReloadingWeather, TransientBuildError
from jasil.backends._upstream_http import credential_value_rejection_reason, user_agent_rejection_reason
from jasil.backends.clock_system import SystemClock
from jasil.backends.events_inprocess import InProcessEventBus
from jasil.backends.events_none import NullEventBus
from jasil.backends.events_redis import RedisStreamEventBus
from jasil.backends.geocoding_http import (
    HttpGeocoding,
    NullGeocoding,
    credential_rejection_reason,
    resolve_reverse_endpoint,
)
from jasil.backends.isolation_inline import InlineIsolation
from jasil.backends.isolation_process import ProcessIsolation
from jasil.backends.lock_mysql import MySQLNamedLock
from jasil.backends.lock_noop import NoopLock
from jasil.backends.lock_pg import PgAdvisoryLock
from jasil.backends.mail_memory import MemoryMail, NullMail
from jasil.backends.mail_smtp import SmtpMail
from jasil.backends.realtime_inprocess import InProcessRealtime
from jasil.backends.realtime_none import NullRealtime
from jasil.backends.state_memory import MemoryState
from jasil.backends.state_redis import RedisState
from jasil.backends.storage_local import LocalStorage
from jasil.backends.storage_none import NullStorage
from jasil.backends.weather_http import HttpWeather, NullWeather, resolve_endpoints
from jasil.profile import DeploymentProfile
from jasil.providers import (
    MAIL_SEND_DEADLINE_SECONDS,
    AuditSink,
    ClockProvider,
    EventBusProvider,
    EventRecorder,
    GeocodingProvider,
    IsolationProvider,
    LockProvider,
    MailProvider,
    RealtimeProvider,
    StateProvider,
    StorageProvider,
    WeatherProvider,
)
from jasil.settings import (
    GeocodingCredential,
    GeocodingSettings,
    JasilSettings,
    MailSettings,
    RuntimeSources,
    WeatherSettings,
    get_settings,
)

logger = logging.getLogger(__name__)

#: ``geocoding.uri`` schemes: the service each selects, and whether it is reached over HTTPS.
_GEOCODING_SCHEMES = {
    "nominatim": ("nominatim", True),
    "nominatim+http": ("nominatim", False),
    "photon": ("photon", True),
    "photon+http": ("photon", False),
    "pelias": ("pelias", True),
    "pelias+http": ("pelias", False),
}

#: ``weather.uri`` schemes, likewise.
_WEATHER_SCHEMES = {
    "open-meteo": ("open-meteo", True),
    "open-meteo+http": ("open-meteo", False),
    "visual-crossing": ("visual-crossing", True),
    "openweather": ("openweather", True),
}

#: The types the fields of each optional service's settings may hold.
_GEOCODING_TYPES: dict[str, type | UnionType] = {
    "uri": str,
    "rate_limit": int | float,
    "credential": GeocodingCredential | None,
    "user_agent": str,
}
_CREDENTIAL_TYPES: dict[str, type | UnionType] = {"placement": str, "name": str, "value": str}
_WEATHER_TYPES: dict[str, type | UnionType] = {
    "uri": str,
    "api_key": str | None,
    "rate_limit": int | float,
    "daily_limit": int,
    "user_agent": str,
}

#: The path either URI may carry: segments of unreserved characters, none of them ``.`` or ``..``.
_SERVICE_PATH_PREFIX = re.compile(r"(?:/(?!\.{1,2}(?:/|\Z))[A-Za-z0-9._~-]+)*")


@dataclass(frozen=True)
class Platform:
    """The assembled platform substrate — one instance per process.

    Attributes:
        profile: The active deployment profile.
        state: Ephemeral keyed-state provider.
        storage: Blob-storage provider. A :class:`~jasil.backends.storage_none.NullStorage` whose
            operations all raise when ``storage_uri`` is ``none://``.
        events: Publish/subscribe provider. A :class:`~jasil.backends.events_none.NullEventBus` that
            drops best-effort events when ``events_uri`` is ``none://``.
        lock: Coordination-lock provider.
        clock: Time-source provider.
        geocoding: Reverse-geocoding provider. Always present — when geocoding is
            unconfigured or misconfigured this is a no-op backend, so callers
            never branch on whether the capability exists.
        recorder: Event-log recorder, or ``None`` when event logging is disabled.
            Shared by the event bus (best-effort delivery) and the publish facade
            (durable delivery) so both paths land in the event_log dashboard.
        mail: Outbound-mail provider. Always present — when mail is unconfigured
            this is a backend whose ``send`` raises
            :class:`~jasil.providers.MailNotConfiguredError`, so a message is
            never dropped silently.
        audit_sink: Write-once external copy of the audit checkpoints, or ``None`` when
            ``audit.external_sink_uri`` is unset (or auditing is disabled).
        realtime: Cross-process keyed hint channel. Defaults to an
            :class:`~jasil.backends.realtime_inprocess.InProcessRealtime`, so a
            hand-built ``Platform`` need not supply it. The host registers its
            handler with ``subscribe`` and calls ``start`` itself (only the
            processes holding client connections need to); :meth:`close` stops it.
            A :class:`~jasil.backends.realtime_none.NullRealtime` that drops hints when
            ``realtime_uri`` (or ``events_uri``, when it is unset) is ``none://``.
        isolation: Runs a call away from the caller's process, with a timeout and a memory limit. Defaults
            to an :class:`~jasil.backends.isolation_inline.InlineIsolation`, so a hand-built ``Platform`` need
            not supply it; ``build_platform`` selects ``process://`` unless ``isolation.uri`` says otherwise.
        weather: Weather provider. Always present, as ``geocoding`` is: a no-op backend when weather is
            unconfigured or misconfigured, which is also the default of a hand-built ``Platform``.
    """

    profile: DeploymentProfile
    state: StateProvider
    storage: StorageProvider
    events: EventBusProvider
    lock: LockProvider
    clock: ClockProvider
    geocoding: GeocodingProvider = field(default_factory=NullGeocoding)
    recorder: EventRecorder | None = None
    mail: MailProvider = field(default_factory=NullMail)
    realtime: RealtimeProvider = field(default_factory=InProcessRealtime)
    audit_sink: AuditSink | None = None
    isolation: IsolationProvider = field(default_factory=InlineIsolation)
    weather: WeatherProvider = field(default_factory=NullWeather)
    # The shared Redis clients this platform's backends took, which :meth:`close` gives back. Set by
    # ``build_platform``; a platform assembled by hand took none through it and releases none.
    _shared_redis: list[redis_clients.ClientKey] = field(default_factory=list, repr=False, compare=False)

    def close(self) -> None:
        """Release what the platform owns: the bus consumer, the realtime subscriber and its Redis clients.

        Call once on shutdown, after the host has stopped producing events. Only
        the capabilities that hold something beyond the process are affected —
        the rest are pure or borrow the host's engine, which the host closes.

        Two things it deliberately does *not* stop, because the platform does not
        own them: the durable-job worker and its scheduled maintenance (see
        ``jasil.jobs.service.stop_job_worker``), and the database engine. A Redis
        client another platform in the process still uses stays open until that
        one closes too.

        Safe to call more than once, and never raises: a failure to shut a
        connection down must not mask whatever prompted the shutdown.
        """
        try:
            self.events.stop()
        except Exception as error:
            logger.warning("Failed to stop the event bus during shutdown: %r", error)
        try:
            self.realtime.stop()
        except Exception as error:
            logger.warning("Failed to stop the realtime provider during shutdown: %r", error)
        # Taken out first, so a second close has nothing left to give back.
        shared, self._shared_redis[:] = list(self._shared_redis), []
        redis_clients.release_shared_clients(shared)


def build_platform(
    settings: JasilSettings | None = None,
    *,
    clock: ClockProvider | None = None,
    sources: RuntimeSources | None = None,
) -> Platform:
    """Assemble the ``Platform`` for the configured deployment profile.

    Args:
        settings: The configuration to build from. Defaults to the settings the
            host installed via ``jasil.settings.configure``.
        clock: Time source to wire into the platform and every backend that
            reads the time: mail's ``Date``, in-memory state expiry and rate
            gates, local upload sessions, the geocoder's and weather's waits and the retry of
            a runtime source. Defaults to :class:`SystemClock`; a test helper
            passes a controllable one.
        sources: Callables returning the current mail, geocoding and/or weather settings.
            For a capability with a source, its field of ``settings`` is ignored and
            ``Platform.mail`` / ``Platform.geocoding`` / ``Platform.weather`` follow the
            source without a restart (see :class:`~jasil.settings.RuntimeSources`).
            No source is called here: the first call happens on first use.

    Returns:
        A frozen ``Platform`` wiring each provider to its selected backend.

    Raises:
        ValueError: When a capability URI uses an unsupported scheme, is unset
            under a profile that has no default for it, when the resolved
            wiring contradicts the deployment topology, when ``mail`` is
            configured incorrectly, or when a host that must be private (cleartext
            mail) does not resolve yet. That last one is transient: a later build
            may succeed, so retry it rather than treating it as a settings error.
        RuntimeError: When a selected Redis backend cannot be reached.
    """
    settings = settings if settings is not None else get_settings()
    sources = sources if sources is not None else RuntimeSources()
    _check_deployment_consistency(settings, sources)
    logger.info("JASIL platform capabilities:\n%s", capabilities.build_capability_report(settings, sources).render())
    profile = settings.profile
    # Build the recorder once and share it: the event bus records the lifecycle
    # of best-effort (bus-delivered) events, while the publish facade uses the
    # same recorder to record 'published' for durable (outbox-delivered) events
    # so the event_log dashboard never goes dark when durable jobs are enabled.
    clock = clock if clock is not None else SystemClock()
    recorder = _build_event_recorder(settings, clock)
    # Built first: it does no I/O beyond a DNS lookup (``secure=False`` only), so a
    # mistyped mail setting fails before any Redis client is connected and left open.
    mail = (
        _build_runtime_mail(settings, clock, sources.mail) if sources.mail is not None else _build_mail(settings, clock)
    )
    # No I/O either: the fork server starts on the first isolated call.
    isolation = _build_isolation(settings)
    with redis_clients.track_acquisitions() as shared_redis:
        try:
            state = _build_state(settings, clock)
            # After the state, which holds their rate gates. Neither raises for a bad setting: it disables itself.
            geocoding = (
                _build_runtime_geocoding(settings, state, clock, sources.geocoding)
                if sources.geocoding is not None
                else _build_geocoding(settings, state, clock)
            )
            weather = (
                _build_runtime_weather(settings, state, clock, sources.weather)
                if sources.weather is not None
                else _build_weather(settings, state, clock)
            )
            storage = _build_storage(settings, clock)
            events = _build_events(settings, recorder)
            lock = _build_lock(settings)
            realtime = _build_realtime(settings)
            audit_sink = _build_audit_sink(settings)
        except Exception:
            # No Platform exists to close, so give back the Redis clients the backends that did build took,
            # and only those: another platform in the process may be using the same clients.
            redis_clients.release_shared_clients(shared_redis)
            raise
    return Platform(
        profile=profile,
        state=state,
        storage=storage,
        events=events,
        lock=lock,
        clock=clock,
        geocoding=geocoding,
        mail=mail,
        recorder=recorder,
        realtime=realtime,
        audit_sink=audit_sink,
        isolation=isolation,
        weather=weather,
        _shared_redis=shared_redis,
    )


def _check_deployment_consistency(settings: JasilSettings, sources: RuntimeSources | None = None) -> None:
    """Stop a build whose wiring contradicts its topology, unless the host opted out.

    Checked before any backend is constructed, so the failure names the setting
    rather than surfacing later as a connection error — or, worse, as a
    deployment that starts happily and diverges across replicas.
    """
    # A sourced capability's static value is not what will be used.
    checked = replace(settings, mail=MailSettings()) if sources is not None and sources.mail is not None else settings
    issues = capabilities.check_deployment_consistency(checked)
    if not issues:
        return
    if not settings.enforce_deployment_consistency:
        for issue in issues:
            logger.warning("Inconsistent deployment wiring: %s", issue)
        return
    detail = "\n  - ".join(issues)
    raise ValueError(
        f"JASIL's deployment wiring is inconsistent:\n  - {detail}\n"
        "Fix the setting, or pass enforce_deployment_consistency=False to downgrade this to a warning."
    )


def _unsupported_scheme(setting: str, uri: str) -> ValueError:
    """Return the error for a URI no backend serves, naming its scheme only: the rest may hold a password."""
    scheme, separator, _ = uri.partition("://")
    if separator:
        return ValueError(f"Unsupported {setting} scheme: {scheme!r}")
    return ValueError(f"{setting} is not a scheme://... URI")


def _build_state(settings: JasilSettings, clock: ClockProvider) -> StateProvider:
    state_uri = settings.resolved_state_uri
    scheme, _, _ = state_uri.partition("://")
    if scheme == "memory":
        return MemoryState(clock)
    if scheme in ("redis", "rediss", "unix"):
        return RedisState.from_uri(state_uri)
    raise _unsupported_scheme("state_uri", state_uri)


def _build_storage(settings: JasilSettings, clock: ClockProvider) -> StorageProvider:
    storage_uri = settings.resolved_storage_uri
    scheme, separator, rest = storage_uri.partition("://")
    if not separator:  # the consistency check reads no scheme from it, so ``local`` must not build either
        raise _unsupported_scheme("storage_uri", storage_uri)
    if scheme == "local":
        # Root the backend at the configured data dir; each storage *area* is a
        # subdirectory under it.
        return LocalStorage(
            rest or settings.data_dir,
            url_prefix=settings.storage.local_url_prefix,
            clock=clock,
            plain_areas=settings.storage.local_plain_areas,
        )
    if scheme == "s3":
        # Imported lazily: boto3 is the optional `s3` extra and is absent from the
        # default image, so a top-level import would break non-S3 deployments.
        from jasil.backends.storage_s3 import S3Storage

        return S3Storage.from_uri(storage_uri)
    if scheme == "none":
        return NullStorage()
    raise _unsupported_scheme("storage_uri", storage_uri)


def _build_events(settings: JasilSettings, recorder: EventRecorder | None) -> EventBusProvider:
    events_uri = settings.resolved_events_uri
    scheme, _, _ = events_uri.partition("://")
    if scheme == "memory":
        return InProcessEventBus(recorder=recorder)
    if scheme == "none":
        return NullEventBus()
    if scheme in ("redis", "rediss", "unix"):
        if not settings.events_stream or not settings.events_group:
            raise ValueError("events_stream and events_group must not be empty")
        return RedisStreamEventBus.from_uri(
            events_uri, stream=settings.events_stream, group=settings.events_group, recorder=recorder
        )
    raise _unsupported_scheme("events_uri", events_uri)


def _build_realtime(settings: JasilSettings) -> RealtimeProvider:
    realtime_uri = settings.resolved_realtime_uri
    scheme, _, _ = realtime_uri.partition("://")
    if scheme == "memory":
        return InProcessRealtime()
    if scheme == "none":
        return NullRealtime()
    if scheme in ("redis", "rediss", "unix"):
        # Imported lazily, unlike the stream bus: nothing else needs it, and a
        # ``local`` deployment then never loads the module at all.
        from jasil.backends.realtime_redis import RedisRealtime

        return RedisRealtime.from_uri(realtime_uri, channel=settings.realtime_channel)
    raise _unsupported_scheme("realtime_uri", realtime_uri)


def _build_isolation(settings: JasilSettings) -> IsolationProvider:
    """Resolve the isolation backend; ``process://`` hands ``isolation.preload`` to the fork server.

    Raises:
        ValueError: On a value that is not a ``scheme://`` URI, an unsupported scheme, or a URI that carries more
            than its scheme.
    """
    uri = settings.resolved_isolation_uri
    scheme, separator, rest = uri.partition("://")
    # Without the separator the consistency check reads no scheme, so ``inline`` must not build inline either.
    if not separator or scheme not in ("process", "inline"):
        raise _unsupported_scheme("isolation.uri", uri)
    if rest:
        raise ValueError(f"isolation.uri takes no host or path: use {scheme}://")
    if scheme == "inline":
        logger.warning("Isolation is inline:// (calls run in the calling thread with no timeout or memory limit)")
        return InlineIsolation()
    return ProcessIsolation(preload=settings.isolation.preload)


def _build_audit_sink(settings: JasilSettings) -> AuditSink | None:
    uri = settings.audit.external_sink_uri
    if not uri or not settings.audit.enabled:
        return None
    scheme, _, _ = uri.partition("://")
    if scheme == "file":
        from jasil.backends.audit_sink_file import FileAuditSink

        return FileAuditSink.from_uri(uri)
    if scheme == "s3":
        from jasil.backends.audit_sink_storage import StorageAuditSink
        from jasil.backends.storage_s3 import S3Storage

        return StorageAuditSink(S3Storage.from_uri(uri))
    raise _unsupported_scheme("audit.external_sink_uri", uri)


def _build_event_recorder(settings: JasilSettings, clock: ClockProvider) -> EventRecorder | None:
    if not settings.event_log.enabled:
        return None
    # Imported lazily: the recorder pulls in the ORM/session layer, which the
    # pure providers/events modules deliberately do not depend on.
    from jasil.event_log.recorder import EventLogRecorder

    return EventLogRecorder(clock)


def _build_lock(settings: JasilSettings) -> LockProvider:
    lock_uri = settings.resolved_lock_uri
    scheme, separator, rest = lock_uri.partition("://")
    # Without the separator the consistency check reads no scheme, so ``noop`` must not build either.
    if not separator or scheme not in ("noop", "postgres-advisory", "mysql-named"):
        raise _unsupported_scheme("lock_uri", lock_uri)
    if rest:  # not quoted: it may hold a password
        raise ValueError(f"lock_uri takes no host or path, as the lock uses the host's engine: use {scheme}://")
    if scheme == "noop":
        return NoopLock()
    if scheme == "postgres-advisory":
        return PgAdvisoryLock.from_main_database()
    return MySQLNamedLock.from_main_database()


def _build_runtime_geocoding(
    settings: JasilSettings, state: StateProvider, clock: ClockProvider, source: Callable[[], GeocodingSettings]
) -> ReloadingGeocoding:
    """Wrap ``source`` so geocoding is rebuilt, with the captured network policy, when it changes.

    Every rebuild shares ``state``, so a reload keeps the upstream's rate budget.
    """
    return ReloadingGeocoding(
        source,
        lambda fresh: _build_geocoding(replace(settings, geocoding=fresh), state, clock, retry_unresolved=True),
        clock,
    )


def _build_runtime_weather(
    settings: JasilSettings, state: StateProvider, clock: ClockProvider, source: Callable[[], WeatherSettings]
) -> ReloadingWeather:
    """Wrap ``source`` so weather is rebuilt, with the captured network policy, when it changes.

    Every rebuild shares ``state``, so a reload keeps the service's rate and daily budgets, unless it changes the
    host they belong to, as a key added to hosted Open-Meteo does.
    """
    return ReloadingWeather(
        source,
        lambda fresh: _build_weather(replace(settings, weather=fresh), state, clock, retry_unresolved=True),
        clock,
    )


def _build_runtime_mail(
    settings: JasilSettings, clock: ClockProvider, source: Callable[[], MailSettings]
) -> ReloadingMail:
    """Wrap ``source`` so mail is rebuilt, with the captured topology and clock, when it changes."""

    def build(fresh: MailSettings) -> MailProvider:
        # The startup consistency check cannot see a value that arrives later, so
        # the same rule runs on every rebuild: a runtime edit cannot bypass it.
        issues = (
            capabilities.check_mail_consistency(
                topology=capabilities.topology_of(settings), mail_uri=fresh.uri, mail_label="mail.uri"
            )
            if fresh.uri
            else []
        )
        for issue in issues:
            if settings.enforce_deployment_consistency:
                raise ValueError(issue)
            logger.warning("Inconsistent deployment wiring: %s", issue)
        return _build_mail(replace(settings, mail=fresh), clock)

    return ReloadingMail(source, build, clock)


def _parse_service_uri(
    uri: str, *, setting: str, feature: str, schemes: dict[str, tuple[str, bool]]
) -> SplitResult | None:
    """Split the URI that selects an HTTP service, or log why it cannot be used and return None.

    The URI is never echoed, beyond its scheme: it is operator input, and keeping it out of the log costs nothing.

    Args:
        uri: The configured value.
        setting: Its name, for the log.
        feature: What the log says is disabled.
        schemes: The schemes it may have.
    """
    try:
        parts = urlsplit(uri)
        _ = parts.port  # validates the port
    except ValueError:
        logger.warning("%s is not a valid URI; %s is disabled", setting, feature)
        return None
    if parts.scheme not in schemes or "://" not in uri:
        logger.warning(
            "%s scheme %r is not supported (expected one of: %s); %s is disabled",
            setting,
            parts.scheme,
            ", ".join(schemes),
            feature,
        )
        return None
    path_prefix = parts.path.rstrip("/")
    if "@" in parts.netloc or parts.query or parts.fragment or not _SERVICE_PATH_PREFIX.fullmatch(path_prefix):
        logger.warning(
            "%s must be scheme://host[:port][/path] with a plain path and no userinfo, query or fragment; "
            "%s is disabled",
            setting,
            feature,
        )
        return None
    return parts._replace(path=path_prefix)


def _has_types(section: object, types: dict[str, type | UnionType], *, setting: str, feature: str) -> bool:
    """Whether each field holds a type it may, or log the first that does not and return False.

    Annotations are not enforced, and a host may fill its settings from an environment or a table, where a number
    arrives as text. The value is never echoed.
    """
    for name, expected in types.items():
        if not isinstance(value := getattr(section, name, None), expected):
            logger.warning("%s.%s cannot be a %s; %s is disabled", setting, name, type(value).__name__, feature)
            return False
    return True


def _can_ask_a_service(settings: JasilSettings, *, extra: str, feature: str) -> bool:
    """Whether what every HTTP service needs is there, or log what is not and return False.

    Args:
        settings: The application settings, for the allowlist a host is checked against.
        extra: The extra that installs the HTTP client for this capability.
        feature: What the log says is disabled.
    """
    if not _has_types(settings.network, {"ssrf_allowed_hosts": Collection}, setting="network", feature=feature):
        return False
    allowed_hosts = settings.network.ssrf_allowed_hosts
    # Text is a collection of text too, of its characters.
    if isinstance(allowed_hosts, str) or not all(isinstance(entry, str) for entry in allowed_hosts):
        logger.warning("network.ssrf_allowed_hosts must be a tuple of strings; %s is disabled", feature)
        return False
    if importlib.util.find_spec("requests") is None:
        # Every lookup would fail, each a final answer of nothing.
        missing = optional_deps.not_installed("requests", extra=extra, feature=feature)
        logger.warning("%s is disabled: %s", feature, missing)
        return False
    return True


def _request_interval(rate_limit: float, *, setting: str, feature: str) -> float | None:
    """Return the seconds a rate limit leaves between two requests, or log why it cannot be kept and return None."""
    try:
        rate = float(rate_limit)
    except OverflowError:  # an integer past what a float holds
        rate = math.nan
    if math.isnan(rate):
        logger.warning("%s is not a rate; %s is disabled", setting, feature)
        return None
    interval = 1.0 / rate if rate > 0 else 0.0
    if interval > state_keys.MAX_SLOT_INTERVAL_SECONDS:
        logger.warning(
            "%s allows fewer than one request a day; %s is disabled. Set it to <= 0 to disable throttling.",
            setting,
            feature,
        )
        return None
    return interval


def _build_geocoding(
    settings: JasilSettings, state: StateProvider, clock: ClockProvider, *, retry_unresolved: bool = False
) -> GeocodingProvider:
    """Resolve the reverse-geocoding backend, falling back to a no-op.

    Unlike the other capabilities this never raises on a bad configuration:
    geocoding is optional enrichment, so an unsupported scheme, an unusable
    credential, or a host that fails SSRF validation disables the capability
    rather than preventing the application from starting.

    Because a disabled capability is otherwise invisible — lookups simply return
    nothing and nothing says why — every outcome is logged at
    startup, including the successful one. An operator who set the config and saw
    no locations appear can tell from one line whether the setting was rejected
    and for what reason.

    Args:
        settings: The application settings.
        state: The platform's state, which holds the rate gate every backend for one upstream shares.
        clock: The platform clock.
        retry_unresolved: Raise :class:`TransientBuildError` instead of falling back
            when the host does not resolve, for a caller that will try again.

    Returns:
        The configured :class:`HttpGeocoding`, or :class:`NullGeocoding` when
        geocoding is unconfigured or misconfigured.
    """
    geo = settings.geocoding
    if not hasattr(geo, "uri"):
        logger.warning("geocoding cannot be a %s; reverse geocoding is disabled", type(geo).__name__)
        return NullGeocoding()
    if not geo.uri:
        # Unset means "not wanted", not "misconfigured" — so this stays quiet.
        logger.debug("Reverse geocoding is not configured; using the no-op backend")
        return NullGeocoding()
    if not _has_types(geo, _GEOCODING_TYPES, setting="geocoding", feature="reverse geocoding"):
        return NullGeocoding()
    if not _can_ask_a_service(settings, extra="geocoding", feature="reverse geocoding"):
        return NullGeocoding()
    min_interval = _request_interval(geo.rate_limit, setting="geocoding.rate_limit", feature="reverse geocoding")
    if min_interval is None:
        return NullGeocoding()
    if (rejection := user_agent_rejection_reason(geo.user_agent)) is not None:
        logger.warning("geocoding.user_agent %s; reverse geocoding is disabled", rejection)
        return NullGeocoding()

    parts = _parse_service_uri(
        geo.uri, setting="geocoding.uri", feature="reverse geocoding", schemes=_GEOCODING_SCHEMES
    )
    if parts is None:
        return NullGeocoding()
    if not parts.netloc:
        logger.warning("geocoding.uri has no host; reverse geocoding is disabled")
        return NullGeocoding()

    service, use_https = _GEOCODING_SCHEMES[parts.scheme]
    if geo.credential is not None:
        if not _has_types(
            geo.credential, _CREDENTIAL_TYPES, setting="geocoding.credential", feature="reverse geocoding"
        ):
            return NullGeocoding()
        rejection = credential_rejection_reason(geo.credential, use_https=use_https)
        if rejection is not None:
            logger.warning("geocoding.credential %s; reverse geocoding is disabled", rejection)
            return NullGeocoding()

    # Logs its own reason when it rejects the host.
    base_url, reason = resolve_reverse_endpoint(
        parts.netloc,
        use_https=use_https,
        path_prefix=parts.path,
        allowed_hosts=settings.network.ssrf_allowed_hosts,
    )
    if base_url is None:
        if retry_unresolved and network.is_unresolvable(reason):
            raise TransientBuildError("geocoding host could not be resolved")
        return NullGeocoding()

    # The host without the path, which may carry an access token.
    logger.info("Reverse geocoding enabled via %s (%s), rate limit %s/s", service, parts.netloc, geo.rate_limit)
    return HttpGeocoding(
        service,
        base_url,
        state=state,
        clock=clock,
        credential=geo.credential,
        min_interval_seconds=min_interval,
        user_agent=geo.user_agent,
    )


def _build_weather(
    settings: JasilSettings, state: StateProvider, clock: ClockProvider, *, retry_unresolved: bool = False
) -> WeatherProvider:
    """Resolve the weather backend, falling back to a no-op.

    Optional enrichment, as geocoding is, so a bad configuration disables it and says why in one line instead of
    failing the build (see :func:`_build_geocoding`).

    Args:
        settings: The application settings.
        state: The platform's state, which holds the rate and daily budgets every backend for one service shares.
        clock: The platform clock.
        retry_unresolved: Raise :class:`TransientBuildError` instead of falling back
            when the host does not resolve, for a caller that will try again.

    Returns:
        The configured :class:`HttpWeather`, or :class:`NullWeather` when weather is unconfigured or misconfigured.
    """
    weather = settings.weather
    if not hasattr(weather, "uri"):
        logger.warning("weather cannot be a %s; weather is disabled", type(weather).__name__)
        return NullWeather()
    if not weather.uri:
        # Unset means "not wanted", not "misconfigured" — so this stays quiet.
        logger.debug("Weather is not configured; using the no-op backend")
        return NullWeather()
    if not _has_types(weather, _WEATHER_TYPES, setting="weather", feature="weather"):
        return NullWeather()
    if not _can_ask_a_service(settings, extra="weather", feature="weather"):
        return NullWeather()
    min_interval = _request_interval(weather.rate_limit, setting="weather.rate_limit", feature="weather")
    if min_interval is None:
        return NullWeather()
    if weather.daily_limit < 0:
        logger.warning("weather.daily_limit is negative; weather is disabled. Set it to 0 for no limit.")
        return NullWeather()
    parts = _parse_service_uri(weather.uri, setting="weather.uri", feature="weather", schemes=_WEATHER_SCHEMES)
    if parts is None:
        return NullWeather()

    service, use_https = _WEATHER_SCHEMES[parts.scheme]
    if weather.api_key is not None:
        rejection = credential_value_rejection_reason(weather.api_key, use_https=use_https)
        if rejection is not None:
            logger.warning("weather.api_key %s; weather is disabled", rejection)
            return NullWeather()
    if (rejection := user_agent_rejection_reason(weather.user_agent)) is not None:
        logger.warning("weather.user_agent %s; weather is disabled", rejection)
        return NullWeather()

    # Logs its own reason when it rejects the host.
    endpoints, reason = resolve_endpoints(
        service,
        parts.netloc,
        use_https=use_https,
        has_key=weather.api_key is not None,
        path_prefix=parts.path,
        allowed_hosts=settings.network.ssrf_allowed_hosts,
    )
    if endpoints is None:
        if retry_unresolved and network.is_unresolvable(reason):
            raise TransientBuildError("weather host could not be resolved")
        return NullWeather()

    # The host without the path, which may carry an access token.
    logger.info(
        "Weather enabled via %s (%s), rate limit %s/s, daily limit %s",
        service,
        endpoints.host,
        weather.rate_limit,
        weather.daily_limit or "none",
    )
    return HttpWeather(
        service,
        endpoints,
        state=state,
        clock=clock,
        api_key=weather.api_key,
        min_interval_seconds=min_interval,
        daily_limit=weather.daily_limit,
        user_agent=weather.user_agent,
    )


def _build_mail(settings: JasilSettings, clock: ClockProvider) -> MailProvider:
    """Resolve the mail backend.

    Unlike geocoding, a bad mail configuration fails the build: a deployment that
    believes it can send mail and cannot is worse than one that refuses to start.
    No connection is attempted, so a mail server that is down does not block boot.
    The one network call is a DNS lookup of the host when ``secure`` is off, to
    confirm it is private; a resolver that cannot answer fails the build.

    Args:
        settings: The application settings.
        clock: The platform clock, used for the ``Date`` header.

    Returns:
        :class:`NullMail` when unset, :class:`MemoryMail` for ``memory://``,
        else :class:`SmtpMail`.

    Raises:
        ValueError: On an unsupported scheme; a URI carrying userinfo, a path, a
            query or a fragment; an invalid host or port; a missing or
            malformed ``from_address`` or ``ehlo_hostname``; ``username``
            without ``password`` (or the reverse); or ``secure=False`` outside
            its narrow case.
    """
    mail = settings.mail
    if not mail.uri:
        logger.debug("Mail is not configured; sending will raise MailNotConfiguredError")
        return NullMail()
    # The rules live in one place, shared with hosts that validate on save. A
    # multi-process memory:// is refused by the deployment-consistency check,
    # which has already run.
    problems = mail_problems(mail)
    if problems:
        if problems[0].code is MailProblemCode.CLEARTEXT_HOST_UNRESOLVABLE:
            raise TransientBuildError(problems[0].message)
        raise ValueError(problems[0].message)
    parts = urlsplit(mail.uri)
    scheme = parts.scheme
    # ``mail_problems`` has rejected an SMTP URI without a valid host.
    hostname = parts.hostname or ""
    if scheme == "memory":
        logger.warning("Mail is memory:// (messages are recorded in the process outbox, never delivered)")
        return MemoryMail(clock, mail.from_address)
    if not mail.secure:
        logger.warning("Mail over smtp:// is CLEARTEXT (mail.secure=False); use only on a trusted private network")
    if settings.jobs.enabled and settings.jobs.max_runtime_seconds <= MAIL_SEND_DEADLINE_SECONDS:
        # A running job keeps its lease, but only up to ``max_runtime_seconds``: past
        # it the job is abandoned and a send in flight is delivered by a worker that
        # no longer owns the job. Only the floor is checkable here: a handler
        # sending N messages needs N times one send.
        logger.warning(
            "jobs.max_runtime_seconds (%d) is not above the SMTP send deadline (%d s, per "
            "message); a slow send can be abandoned mid-delivery and sent again by a retry",
            settings.jobs.max_runtime_seconds,
            MAIL_SEND_DEADLINE_SECONDS,
        )
    resolved_port = parts.port or SMTP_PORTS[scheme]
    logger.info("Mail enabled via %s%s", scheme, " (authenticated)" if mail.username else "")
    return SmtpMail(
        hostname,
        resolved_port,
        implicit_tls=scheme == "smtps",
        tls=mail.secure,
        from_address=mail.from_address,
        clock=clock,
        username=mail.username,
        password=mail.password,
        local_hostname=mail.ehlo_hostname,
    )
