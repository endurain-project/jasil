"""The HTTP request a lookup backend makes to a third party, and everything that keeps it safe.

Private to the backends that ask an upstream service a question (reverse geocoding, weather). A backend
derives from :class:`UpstreamBackend`, builds its own URL and maps its own answer; what must hold whichever
service is asked is written once here: the rate gate and the shared back-off, the deadline, the size cap,
the refusal of redirects, and which failures are worth another try. It is not a general HTTP client.

Security (OWASP A10 — SSRF): the host is operator-configured, so the composition root validates it through
:func:`host_rejection_reason` before the first request, and redirects are refused on every request so a
permitted host cannot 3xx-pivot onto an internal target. The response body is read under a size cap, the
whole request under a deadline a watchdog enforces by shutting its sockets down, and failures are logged
without their message, which would carry the request URL and with it the coordinates and any credential
sent in the query string.
"""

import contextlib
import email.utils
import functools
import json
import logging
import math
import socket
import threading
import time
from collections.abc import Callable, Sequence
from contextvars import ContextVar
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any
from urllib.parse import urlsplit

import jasil._core.network as network
import jasil._core.state_keys as state_keys
from jasil.providers import ClockProvider, StateBackendUnavailableError, StateProvider

if TYPE_CHECKING:
    import requests

# Egress timeout for a single request (seconds).
_TIMEOUT_SECONDS = 10

# Cap on a response body. A useful answer is a few kilobytes;
# the limit is what stops an upstream that is hostile, compromised, or simply
# broken from exhausting memory, because reading a response buffers whatever it
# is sent and the timeout above bounds each read rather than the whole transfer.
_MAX_RESPONSE_BYTES = 1024 * 1024

# Read granularity while enforcing that cap.
_READ_CHUNK_BYTES = 8192

# Overall bound on one request, headers and body. The timeout above bounds each
# read, and restarts with every byte, so an upstream dripping one byte at a time
# would otherwise hold the caller for as long as the size cap allows. A watchdog
# shuts the request's sockets down when it passes, which ends a blocked read.
_DEADLINE_SECONDS = 30

# When to retry a request that failed in a way that may pass, when the upstream did not say.
_RETRY_BACKOFF_SECONDS = 60

# The longest back-off taken from an upstream's ``Retry-After``. The upstream is untrusted, and a 429 or 503 holds
# back every process sharing the state, so one answer must not stop lookups for longer than this.
_MAX_RETRY_AFTER_SECONDS = 3600

# The answers that ask every caller to back off: the upstream is over its limit, or not serving.
_BACK_OFF_STATUSES = frozenset({429, 503})


class _Deadline:
    """The sockets one request opened, shut down together when its deadline passes.

    Each socket is watched through a duplicate made before any TLS wrap: the wrap detaches the original from
    its descriptor, so shutting that down would reach nothing, while the duplicate still names the connection.
    A socket opened after the deadline (a slow connect hands it over late) is shut down as soon as it is
    watched, so no read on it can start. :meth:`close` releases the duplicates once the request is over.
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._sockets: list[socket.socket] = []
        self._expired = False

    def watch(self, sock: socket.socket) -> None:
        """Track a duplicate of ``sock``, shutting it down at once if the deadline has already passed."""
        watched = sock.dup()
        with self._lock:
            self._sockets.append(watched)
            expired = self._expired
        if expired:
            _shut_down(watched)

    def expire(self) -> None:
        """Mark the deadline passed and shut down every socket watched so far."""
        with self._lock:
            self._expired = True
            sockets = list(self._sockets)
        for sock in sockets:
            _shut_down(sock)

    def close(self) -> None:
        """Release the duplicates; the connections themselves are closed by their owners."""
        with self._lock:
            sockets, self._sockets = self._sockets, []
        for sock in sockets:
            sock.close()


def _shut_down(sock: socket.socket) -> None:
    with contextlib.suppress(OSError):
        sock.shutdown(socket.SHUT_RDWR)


_current_deadline: ContextVar[_Deadline | None] = ContextVar("jasil_upstream_deadline", default=None)


def _watch_current(sock: socket.socket) -> socket.socket:
    """Hand ``sock`` to the deadline of the request being made in this context, if any."""
    deadline = _current_deadline.get()
    if deadline is not None:
        deadline.watch(sock)
    return sock


@functools.cache
def _watched_adapter() -> Any:
    """Build, once, the ``requests`` adapter whose connections hand their socket to the current deadline.

    Built on first use because ``requests`` belongs to an optional extra.
    """
    from requests.adapters import HTTPAdapter
    from urllib3.connection import HTTPConnection, HTTPSConnection
    from urllib3.connectionpool import HTTPConnectionPool, HTTPSConnectionPool

    class _WatchedHTTPConnection(HTTPConnection):
        def _new_conn(self) -> socket.socket:
            return _watch_current(super()._new_conn())

    class _WatchedHTTPSConnection(HTTPSConnection):
        def _new_conn(self) -> socket.socket:
            return _watch_current(super()._new_conn())

    # ty rejects any ``ConnectionCls`` override, urllib3's own ``HTTPConnection`` included, against urllib3's
    # ``BaseHTTPConnection`` protocol (``default_socket_options`` is declared read-only there); mypy accepts it.
    class _WatchedHTTPPool(HTTPConnectionPool):
        ConnectionCls = _WatchedHTTPConnection  # ty: ignore[invalid-assignment]

    class _WatchedHTTPSPool(HTTPSConnectionPool):
        ConnectionCls = _WatchedHTTPSConnection  # ty: ignore[invalid-assignment]

    pool_classes = {"http": _WatchedHTTPPool, "https": _WatchedHTTPSPool}

    class _WatchedAdapter(HTTPAdapter):
        def init_poolmanager(self, *args: Any, **kwargs: Any) -> None:
            super().init_poolmanager(*args, **kwargs)
            self.poolmanager.pool_classes_by_scheme = pool_classes

        def proxy_manager_for(self, proxy: str, **proxy_kwargs: Any) -> Any:
            # A proxy gets a manager of its own, so it needs the watched pools too.
            manager = super().proxy_manager_for(proxy, **proxy_kwargs)
            manager.pool_classes_by_scheme = pool_classes
            return manager

    return _WatchedAdapter


def _refuse_redirect(response: "requests.Response", **_: Any) -> None:
    """Fail a request whose answer is neither a success nor an error, before anything reads its body.

    Not followed, so its body is not the answer. This is a ``requests`` response hook because a check on the returned
    response comes too late: to prepare the next request, even one that ``allow_redirects=False`` never sends,
    ``requests`` reads the whole body of a redirect, whatever its size.

    Raises:
        requests.HTTPError: When the status is 300 or more and ``raise_for_status`` would let it through.
    """
    import requests  # already imported: only a request that was sent has a response

    if response.status_code >= 300 and response.ok:
        response.close()
        raise requests.HTTPError("redirect refused", response=response)


def _failure_detail(error: Exception) -> str:
    """Describe a request failure without echoing its message.

    ``requests`` puts the full request URL in an ``HTTPError`` message, and that
    URL carries the coordinates and any query credential — so neither the
    message nor a traceback may reach the log. The type and status code are what
    an operator actually needs to tell a 401 from a 429 from a timeout.

    Args:
        error: The exception raised while performing the request.

    Returns:
        A redacted, single-line description.
    """
    status = getattr(getattr(error, "response", None), "status_code", None)
    return f"{type(error).__name__} (HTTP {status})" if status is not None else type(error).__name__


@dataclass(frozen=True)
class Answer[T]:
    """What one request came to.

    Attributes:
        value: What the upstream's answer was read as, or ``None`` when there is nothing.
        retry_at: When to ask again, set (and ``value`` is ``None``) when the request got no final answer.
    """

    value: T | None = None
    retry_at: datetime | None = None


class UpstreamBackend:
    """Base of a backend that asks one upstream service over HTTP.

    The rate limit is a gate in the platform's state, keyed by capability, service and host, so every backend on
    the same state shares one budget for that upstream: every process on one Redis, and a backend and its rebuild
    after a settings reload. A 429 or 503 holds back every backend on that gate until the upstream's
    ``Retry-After``.

    Args:
        capability: Names the capability in the state keys, e.g. ``"geocoding"``.
        label: Names it at the start of a log line, e.g. ``"Reverse-geocoding"``.
        log: The logger of the concrete backend, so its records keep that backend's name.
        service: The service asked, for the state keys and the log.
        host: The ``host[:port]`` the budget belongs to.
        state: Holds the rate gate and the upstream's back-off.
        clock: Sets ``retry_at``, reads the back-off against it, and waits out a turn within the wait bound.
        min_interval_seconds: Minimum gap between two requests to this upstream, at most a day. ``0`` disables
            throttling.
        user_agent: ``User-Agent`` sent upstream.
    """

    def __init__(
        self,
        *,
        capability: str,
        label: str,
        log: logging.Logger,
        service: str,
        host: str,
        state: StateProvider,
        clock: ClockProvider,
        min_interval_seconds: float,
        user_agent: str,
    ) -> None:
        self._label = label
        self._log = log
        self._service = service
        self._state = state
        self._clock = clock
        self._min_interval = min_interval_seconds
        self._user_agent = user_agent
        # Lower-cased: host names are case-insensitive, so two spellings of one upstream share one budget.
        self._upstream = f"{service}:{host.lower()}"
        self._gate_key = f"jasil:{capability}:gate:{self._upstream}"
        self._back_off_key = f"jasil:{capability}:back-off:{self._upstream}"

    def _ask[T](
        self,
        url: str,
        parse: Callable[[Any], T | None],
        *,
        max_wait_seconds: float,
        reservation_key: str | None,
        auth: "Callable[[requests.PreparedRequest], requests.PreparedRequest] | None" = None,
    ) -> Answer[T]:
        """Send one GET request when its turn comes, or say when to ask again.

        A 2xx answer is final, as is a request the upstream refused (another 4xx) or redirected, or an answer that
        cannot be read. A 429 or 503 retries at the upstream's ``Retry-After``, clamped to
        :data:`_MAX_RETRY_AFTER_SECONDS`; another 5xx, a 408, a timeout or a dropped connection after
        :data:`_RETRY_BACKOFF_SECONDS`.

        Args:
            url: The whole request URL. Never logged.
            parse: Reads the decoded JSON answer. What it raises makes the answer one that cannot be read.
            max_wait_seconds: The longest this call sleeps for its turn under the rate limit.
            reservation_key: Books the next turn under this name when none is free within ``max_wait_seconds``.
            auth: A ``requests`` auth hook, for a credential sent in a header.

        Returns:
            The answer. Never raises for an upstream or state failure.

        Raises:
            ValueError: When ``max_wait_seconds`` is negative or not finite, or ``reservation_key`` is empty or too
                long.
        """
        state_keys.check_max_wait(max_wait_seconds)
        if reservation_key is not None:
            state_keys.check_booking(reservation_key, name="reservation_key")
        # What is asked is deliberately not logged: it holds a location fix belonging to the host's user, and this
        # is a library — it does not get to decide that someone's whereabouts are acceptable to write to their log.
        self._log.debug("%s via %s", self._label, self._service)
        try:
            # Imported lazily: ``requests`` belongs to an optional extra, and the composition root imports the
            # backends unconditionally for their null counterparts.
            import requests
        except ImportError as error:
            self._log.error("%s via %s failed - %s", self._label, self._service, _failure_detail(error))
            return Answer()
        retry_at = self._admit(max_wait_seconds, reservation_key)
        if retry_at is not None:
            return Answer(retry_at=retry_at)
        deadline = time.monotonic() + _DEADLINE_SECONDS
        watched = _Deadline()
        finished = threading.Event()
        watchdog = threading.Thread(target=_watch, args=(watched, finished), daemon=True)
        token = _current_deadline.set(watched)
        watchdog.start()
        try:
            # A session of its own, so its connections are the watched ones and none outlives the request.
            with requests.Session() as session:
                # ``requests`` takes a proxy from the environment. Over TLS the proxy only relays the tunnel; a
                # cleartext ``+http`` request would hand it the coordinates, and the address check covered the
                # upstream's host, not the proxy's, so cleartext goes direct.
                session.trust_env = url.startswith("https://")
                adapter = _watched_adapter()()
                session.mount("http://", adapter)
                session.mount("https://", adapter)
                with session.get(
                    url,
                    headers={"User-Agent": self._user_agent},
                    auth=auth,
                    timeout=_TIMEOUT_SECONDS,
                    # A permitted host must not 3xx-pivot the request onto an
                    # internal target (SSRF defense in depth, OWASP A10).
                    allow_redirects=False,
                    hooks={"response": _refuse_redirect},
                    stream=True,
                ) as response:
                    if response.status_code in _BACK_OFF_STATUSES:
                        self._log.error("%s via %s failed - HTTP %s", self._label, self._service, response.status_code)
                        return Answer(retry_at=self._back_off(response.headers.get("Retry-After")))
                    response.raise_for_status()
                    return Answer(parse(json.loads(self._read_capped(response, deadline))))
        except Exception as error:
            self._log.error("%s via %s failed - %s", self._label, self._service, _failure_detail(error))
            seconds = self._retry_seconds(error)
            return Answer(retry_at=None if seconds is None else self._clock.now() + timedelta(seconds=seconds))
        finally:
            finished.set()
            watchdog.join()
            watched.close()
            _current_deadline.reset(token)

    def _retry_seconds(self, error: Exception) -> float | None:
        """Return how long to leave a request that failed with ``error``, or None when the failure is final."""
        return _RETRY_BACKOFF_SECONDS if _is_transient(error) else None

    def _retry_later(self) -> datetime:
        """Return when to retry a request that was not sent, or failed, for a reason that may pass."""
        return self._clock.now() + timedelta(seconds=_RETRY_BACKOFF_SECONDS)

    def _admit(self, max_wait_seconds: float, reservation_key: str | None) -> datetime | None:
        """Wait for this request's turn, or return when to retry instead of sending it.

        It is not sent while the upstream's back-off lasts, nor when no turn is free within ``max_wait_seconds``;
        with a ``reservation_key`` the next turn is then booked under it, and taken when the caller comes back.
        The back-off is read again after waiting for a turn, since a peer may have been told to back off meanwhile.
        Without the state the rate limit cannot be kept, so nothing is sent then either.
        """
        try:
            if (until := self._backed_off_until()) is not None:
                return until
            if self._min_interval <= 0:
                return None
            slot = self._state.reserve_send(
                self._gate_key, self._min_interval, max_wait_seconds=max_wait_seconds, booking=reservation_key
            )
            if not slot.reserved:
                self._log.debug("%s via %s deferred: no request slot within the wait bound", self._label, self._service)
                return self._clock.now() + timedelta(seconds=slot.wait_seconds)
            if slot.wait_seconds > 0:
                self._clock.sleep(slot.wait_seconds)
                return self._backed_off_until()
            return None
        except StateBackendUnavailableError as error:
            # An outage: the lookup is deferred, and the next try reads the gate once the state is back.
            self._log.warning(
                "%s via %s could not read its rate gate - %s", self._label, self._service, type(error).__name__
            )
        except ValueError as error:
            # A gate value the state refuses to read, which no wait fixes.
            self._log.error(
                "%s via %s could not read its rate gate - %s", self._label, self._service, type(error).__name__
            )
        return self._retry_later()

    def _backed_off_until(self) -> datetime | None:
        """Return when the upstream's longest back-off ends, while one lasts."""
        latest = self._state.index_range(self._back_off_key, limit=1)
        if latest and (until := latest[0][1]) > self._clock.now().timestamp():
            return datetime.fromtimestamp(until, UTC)
        return None

    def _back_off(self, retry_after: str | None) -> datetime:
        """Hold back every backend on this gate until the upstream's ``Retry-After``, and return that instant.

        Each back-off is a member of an index scored by its end, expiring with it, so a shorter one recorded
        after a longer one never cuts the longer one short.
        """
        now = self._clock.now()
        seconds = _retry_after_seconds(retry_after, now)
        retry_at = now + timedelta(seconds=seconds)
        if seconds > 0:
            until = retry_at.timestamp()
            try:
                self._state.index_add(self._back_off_key, repr(until), until, ttl_seconds=math.ceil(seconds))
            except StateBackendUnavailableError as error:
                self._log.warning(
                    "%s via %s could not share the upstream's back-off - %s",
                    self._label,
                    self._service,
                    type(error).__name__,
                )
        return retry_at

    @staticmethod
    def _read_capped(response: "requests.Response", deadline: float) -> bytes:
        """Read a response body, refusing one past :data:`_MAX_RESPONSE_BYTES` or past ``deadline``.

        Streamed rather than taken from ``response.content`` so an oversized body
        is abandoned partway instead of being buffered in full first.

        Args:
            response: The streamed response to drain.
            deadline: The ``time.monotonic()`` value after which the transfer is abandoned.

        Returns:
            The body bytes.

        Raises:
            ValueError: When the body exceeds the cap.
            TimeoutError: When the transfer is still running at ``deadline``, or was cut off by it.
        """
        body = bytearray()
        for chunk in response.iter_content(chunk_size=_READ_CHUNK_BYTES):
            if time.monotonic() > deadline:
                raise TimeoutError(f"response body still arriving after {_DEADLINE_SECONDS} seconds")
            body.extend(chunk)
            if len(body) > _MAX_RESPONSE_BYTES:
                raise ValueError(f"response body exceeded the {_MAX_RESPONSE_BYTES}-byte limit")
        # The watchdog ends a blocked read by closing the connection, which is also how a body of no declared length
        # ends, so one cut short looks whole.
        if time.monotonic() > deadline:
            raise TimeoutError(f"response body cut off after {_DEADLINE_SECONDS} seconds")
        return bytes(body)


def _retry_after_seconds(value: str | None, now: datetime) -> float:
    """Read a ``Retry-After`` header as seconds from ``now``, clamped to ``[0, _MAX_RETRY_AFTER_SECONDS]``.

    Takes delta-seconds or an HTTP-date; an absent or unreadable value is :data:`_RETRY_BACKOFF_SECONDS`.
    """
    if value is None:
        return _RETRY_BACKOFF_SECONDS
    value = value.strip()
    if value.isascii() and value.isdigit():
        seconds = float(value)  # a float, so an absurdly long value saturates instead of overflowing
    else:
        try:
            when = email.utils.parsedate_to_datetime(value)
        except (TypeError, ValueError):
            return _RETRY_BACKOFF_SECONDS
        # An HTTP-date is GMT; one written with "-0000" parses as naive.
        seconds = (when if when.tzinfo is not None else when.replace(tzinfo=UTC)).timestamp() - now.timestamp()
    return min(max(seconds, 0.0), _MAX_RETRY_AFTER_SECONDS)


def _is_transient(error: Exception) -> bool:
    """Whether a failed request may succeed later: a 5xx or 408, a timeout, or a connection that failed or dropped."""
    import requests  # already imported: only a request that was attempted fails this way

    status = getattr(getattr(error, "response", None), "status_code", None)
    if status is not None:
        return status >= 500 or status == 408
    return isinstance(
        error,
        (
            TimeoutError,
            ConnectionError,
            requests.Timeout,
            requests.ConnectionError,
            requests.exceptions.ChunkedEncodingError,
        ),
    )


def _watch(deadline: _Deadline, finished: threading.Event) -> None:
    """Watchdog: expire ``deadline`` unless the request finishes within :data:`_DEADLINE_SECONDS`."""
    if not finished.wait(_DEADLINE_SECONDS):
        deadline.expire()


def user_agent_rejection_reason(value: str) -> str | None:
    """Return why a ``User-Agent`` cannot be sent, or None when it can. The reason never carries the value.

    It refuses what ``requests`` and ``http.client`` do and no more: a request with one fails before it leaves, which
    would read as a final answer of nothing.
    """
    if any(char in "\r\n" or char > "\xff" for char in value) or value != value.lstrip():
        return "holds a line break or a character outside Latin-1, or starts with a space"
    return None


def credential_value_rejection_reason(value: str, *, use_https: bool) -> str | None:
    """Return why the value of a credential cannot be sent with a request, or None when it can.

    Args:
        value: The configured key, token or other secret.
        use_https: Whether the upstream is addressed over HTTPS.

    Returns:
        A short reason that never carries the value, or ``None``.
    """
    if not value or not value.isascii() or not value.isprintable() or value != value.strip():
        return "value is empty, is not printable ASCII, or has space around it"
    if not use_https:
        return "would be sent in cleartext (+http)"
    return None


def host_rejection_reason(
    host: str,
    *,
    use_https: bool,
    allowed_hosts: Sequence[str],
    label: str,
    feature: str,
    log: logging.Logger,
) -> str | None:
    """Return why an operator-configured host must not be asked, or None when it may.

    Args:
        host: The configured bare ``host[:port]`` authority.
        use_https: Whether the host is addressed over HTTPS.
        allowed_hosts: Hostnames and CIDRs exempt from the SSRF address denylist, so a self-hosted instance on a
            private network stays reachable.
        label: Names the capability at the start of the log line, e.g. ``"Reverse-geocoding"``.
        feature: What the log says is disabled, e.g. ``"reverse geocoding"``.
        log: The logger of the concrete backend.

    Returns:
        A short reason, already logged, or ``None``.
    """
    reason = network.host_rejection_reason(host, allowed_hosts=allowed_hosts, purpose=feature.replace(" ", "_"))
    if reason is not None:
        log.warning(
            "%s host %r %s; %s is disabled. A self-hosted instance on a private network must be allow-listed via "
            "the SSRF allowlist.",
            label,
            host,
            reason,
            feature,
        )
        return reason
    if use_https:
        return None
    # Cleartext carries the coordinates unencrypted, so it is for a self-hosted instance on a private network
    # only, as for mail.
    reason = network.non_public_rejection_reason(urlsplit(f"//{host}").hostname or "")
    if reason is not None:
        log.warning(
            "%s host %r %s, and cleartext (+http) needs a private host; %s is disabled. "
            "Use the https scheme for a public instance.",
            label,
            host,
            reason,
            feature,
        )
    return reason
