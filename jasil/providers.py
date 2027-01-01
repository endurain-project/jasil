"""Composable provider interfaces and complete platform capabilities.

Pure module: only stdlib typing and the event envelope. No infrastructure
(redis / boto3 / sqlalchemy) and no domain imports, so any module can depend on
these providers without pulling in a backend. Concrete backends live in
``jasil.backends`` and are selected by the composition root
(``jasil.container.build_platform``).
"""

from collections.abc import Callable, Iterator, Sequence
from contextlib import AbstractContextManager
from dataclasses import dataclass
from datetime import datetime, timedelta
from enum import StrEnum
from pathlib import Path
from typing import Any, BinaryIO, Protocol, runtime_checkable

from jasil._core.exception_chain import exception_chain
from jasil._core.realtime_envelope import MAX_KEY_LENGTH
from jasil._core.weather_query import MAX_SPAN
from jasil.events import Event

#: Cap on the length of a :class:`RealtimeProvider` hint key, in characters
#: (code points, not bytes).
MAX_REALTIME_KEY_LENGTH = MAX_KEY_LENGTH

#: Upper bound on one :meth:`MailProvider.send` through the built-in SMTP backend, in seconds. DNS lookups are not
#: counted against it, so a host sizing a lease or timeout around a send adds a margin. Import it rather than copy
#: the value, which may change in a minor release.
MAIL_SEND_DEADLINE_SECONDS = 90

#: The longest span one :meth:`WeatherProvider.lookup` takes. Split a longer one into lookups of this length.
MAX_WEATHER_SPAN: timedelta = MAX_SPAN


class StateBackendUnavailableError(RuntimeError):
    """Raised by a :class:`StateProvider` when its backing store is unreachable.

    Lets domain stores react to an infrastructure outage (e.g. surface a 503 or
    swallow a best-effort cleanup) without knowing or importing anything about
    the concrete backend (Redis). The in-memory backend never raises it.
    """


class StorageBackendUnavailableError(RuntimeError):
    """Raised when a storage backend cannot complete an operation.

    Attributes:
        transient: True when the backend could not be reached, timed out, failed or was overloaded, so the same
            call should succeed once it recovers. False when it refused the call (denied access, a missing bucket,
            bad credentials, tampered local state, storage disabled), which waiting does not change.
            :func:`is_storage_unavailable` reads it.
    """

    def __init__(self, *args: object, transient: bool = True) -> None:
        super().__init__(*args)
        self.transient = transient


def is_storage_unavailable(error: BaseException) -> bool:
    """Return whether ``error`` means storage could not be reached for now, rather than that the call is refused.

    Reads ``error`` and then each exception that led to it (its ``__cause__``, or its ``__context__``), and the
    first :class:`StorageBackendUnavailableError` among them decides by its ``transient``. So a host's error that
    wraps a storage outage is one too, and a refusal raised while handling an earlier outage is still a refusal.
    Which failures each built-in backend reports as transient may change in a minor release.

    Args:
        error: The exception a storage call, or code that made one, raised.

    Returns:
        True when storage is unreachable, failing or overloaded; False for a refusal or anything else.
    """
    nearest = next((link for link in exception_chain(error) if isinstance(link, StorageBackendUnavailableError)), None)
    return nearest is not None and nearest.transient


class StorageKeyConflictError(ValueError):
    """Raised when plain local storage cannot represent a key beside existing ones.

    That is a key and its descendants, or two keys the filesystem stores under one
    name because it folds letter case or Unicode normalization.
    """


class StorageSizeLimitError(ValueError):
    """Raised when a streaming write exceeds its configured byte limit."""


class StorageUploadSessionError(RuntimeError):
    """Raised when a resumable upload session or part reference is not active."""


class CapabilityDisabledError(RuntimeError):
    """Raised when a host uses a capability its deployment disabled with a ``none://`` URI."""


@dataclass(frozen=True)
class UploadSession:
    """Durable handle and portable limits for one resumable upload."""

    area: str
    key: str
    session_id: str
    max_bytes: int | None
    min_part_size: int
    max_part_size: int
    max_parts: int


@dataclass(frozen=True)
class PartRef:
    """Backend-validated reference to one uploaded part.

    ``validator`` is an opaque equality token. It may be a digest, an object
    storage ETag, or another backend value; callers must not interpret it.
    """

    part_number: int
    size: int
    validator: str


@dataclass(frozen=True)
class ObjectStat:
    """Metadata available without reading an object's content.

    ``content_type`` and ``etag`` are optional because portable local
    filesystems expose neither. An ETag is an opaque backend validator, not
    necessarily a digest of the object bytes.
    """

    size: int
    modified_epoch: float
    content_type: str | None = None
    etag: str | None = None


@dataclass(frozen=True)
class ServeFile:
    """Serve a local file directly, using sendfile or a reverse-proxy mapping."""

    path: Path


@dataclass(frozen=True)
class ServeRedirect:
    """Redirect the client to a backend-generated object URL."""

    url: str


@dataclass(frozen=True)
class ServeStream:
    """Proxy an object through the host using a read-once binary stream."""

    stream: BinaryIO


type ServePlan = ServeFile | ServeRedirect | ServeStream


@dataclass(frozen=True)
class TieredFailureOutcome:
    """Result of :meth:`StateProvider.record_tiered_failure`.

    Attributes:
        count: The counter value after this call.
        locked_until_epoch: Wall-clock epoch (seconds) the gate is closed until,
            or ``None`` when it is open.
        newly_locked: True only when *this* call closed (or extended) the gate.
    """

    count: int
    locked_until_epoch: int | None
    newly_locked: bool


@dataclass(frozen=True)
class SlotReservation:
    """Result of :meth:`StateProvider.reserve_slot` and :meth:`StateProvider.reserve_send`.

    Attributes:
        reserved: True when this call reserved a slot.
        wait_seconds: When ``reserved``, the seconds the caller waits before acting (``0.0`` to act at once).
            Otherwise the seconds until the caller may try again: the gate's next free slot, or its booked one.
    """

    reserved: bool
    wait_seconds: float


@runtime_checkable
class StateProvider(Protocol):
    """Ephemeral keyed state (counters, TTL flags, small blobs).

    The single seam through which domain code reads and writes short-lived
    shared state, so a store never needs to know whether it is backed by a
    process-local dict (``local``) or Redis (``distributed``). Beyond plain
    key/value access it exposes the few *atomic* primitives whose correctness
    would otherwise depend on the backend: one-winner claims and single-use values
    (``set_if_absent``, ``get_and_delete``), changes only the current holder of a
    value may make (``delete_if_equals``, ``expire_if_equals``), an escalating gate
    over repeated events (``record_tiered_failure``), a rate gate that admits one
    caller per interval (``reserve_slot``, ``reserve_send``) and an ordered index whose members
    expire one by one (``index_add``, ``index_remove``, ``index_range``).

    ``ttl_seconds`` is a positive number of seconds, or ``None`` for no expiry; zero or a negative
    value raises ``ValueError``. ``delete_prefix`` needs a non-empty prefix. A value the operation
    cannot apply to (``incr`` of a non-integer) raises ``ValueError`` on every backend; only a backend
    that cannot serve raises :class:`StateBackendUnavailableError`.

    A key holds either a plain value or an index. ``iter_keys``, ``delete`` and ``delete_prefix`` treat an
    index key like any other key, ``set`` replaces it with a plain value and ``set_if_absent`` finds it taken.
    The other plain-value operations raise ``ValueError`` on an index key, and the index operations raise it
    on a plain key. A rate gate is a plain value holding its last reserved slot.
    """

    def get(self, key: str) -> bytes | None:
        """Return the value stored under ``key``.

        Args:
            key: The state key.

        Returns:
            The stored bytes, or ``None`` when the key is absent or has expired.

        Raises:
            StateBackendUnavailableError: When the backing store is unreachable.
        """

    def set(self, key: str, value: bytes, ttl_seconds: int | None = None) -> None:
        """Store ``value`` under ``key``, replacing any existing value.

        Args:
            key: The state key.
            value: The bytes to store.
            ttl_seconds: Seconds until the key expires, or ``None`` for no expiry.

        Raises:
            ValueError: When ``ttl_seconds`` is zero or negative.
            StateBackendUnavailableError: When the backing store is unreachable.
        """

    def set_if_absent(self, key: str, value: bytes, ttl_seconds: int | None = None) -> bool:
        """Store ``value`` under ``key`` only when no live value exists, atomically.

        Args:
            key: The state key.
            value: The bytes to store.
            ttl_seconds: Seconds until the key expires, or ``None`` for no expiry.

        Returns:
            True when this call stored the value (it won the claim); False when the key already held one.

        Raises:
            ValueError: When ``ttl_seconds`` is zero or negative.
            StateBackendUnavailableError: When the backing store is unreachable.
        """

    def get_and_delete(self, key: str) -> bytes | None:
        """Return the value under ``key`` and delete it in one atomic step.

        Of several concurrent callers, at most one receives the value.

        Args:
            key: The state key.

        Returns:
            The stored bytes, or ``None`` when the key is absent or has expired.

        Raises:
            StateBackendUnavailableError: When the backing store is unreachable.
        """

    def delete_if_equals(self, key: str, expected: bytes) -> bool:
        """Delete ``key`` only while its live value equals ``expected``, atomically.

        Frees a claim only for the holder that stored it: a holder whose claim expired and was taken by another
        caller deletes nothing. The comparison is by value, so that holds only when each acquisition stores a
        value no other acquisition stores, such as a fresh job id or random token.

        Args:
            key: The state key.
            expected: The value the key must hold.

        Returns:
            True when this call deleted the key; False when it was absent, had expired or held another value.

        Raises:
            ValueError: When ``key`` holds an index.
            StateBackendUnavailableError: When the backing store is unreachable.
        """

    def expire_if_equals(self, key: str, expected: bytes, ttl_seconds: int) -> bool:
        """Restart the expiry of ``key`` only while its live value equals ``expected``, atomically.

        Renews a claim only for the holder that stored it: a holder whose claim expired and was taken by another
        caller leaves the new holder's claim alone. As for :meth:`delete_if_equals`, that holds only when each
        acquisition stores a value no other acquisition stores.

        Args:
            key: The state key.
            expected: The value the key must hold.
            ttl_seconds: Seconds from this call until the key expires.

        Returns:
            True when this call restarted the expiry; False when the key was absent, had expired or held another
            value.

        Raises:
            ValueError: When ``ttl_seconds`` is zero or negative, or ``key`` holds an index.
            StateBackendUnavailableError: When the backing store is unreachable.
        """

    def delete(self, key: str) -> None:
        """Delete ``key``; deleting an absent key is not an error.

        Args:
            key: The state key.

        Raises:
            StateBackendUnavailableError: When the backing store is unreachable.
        """

    def delete_prefix(self, prefix: str) -> int:
        """Delete every key that starts with ``prefix``.

        Args:
            prefix: A non-empty key prefix, matched literally. It must not overlap the reserved index namespace
                ``jasil:state:index-expiry:``: neither start it (``"jasil:"``) nor lie inside it.

        Returns:
            The number of keys deleted.

        Raises:
            ValueError: When ``prefix`` is empty or overlaps the reserved index namespace.
            StateBackendUnavailableError: When the backing store is unreachable.
        """

    def iter_keys(self, prefix: str) -> Iterator[str]:
        """Return an iterator over the live keys that start with ``prefix``.

        Args:
            prefix: The key prefix, matched literally; an empty prefix matches every key. On Redis that is
                every key in the database, the event stream and other applications' keys included, so name a
                prefix.

        Returns:
            An iterator over the matching keys, each once, in no guaranteed order.

        Raises:
            StateBackendUnavailableError: When the backing store is unreachable.
        """

    def incr(self, key: str, amount: int = 1, ttl_seconds: int | None = None) -> int:
        """Add ``amount`` to the integer stored under ``key`` atomically.

        A missing key counts as 0.

        Args:
            key: The counter key.
            amount: The amount to add; may be negative.
            ttl_seconds: Seconds until the key expires, restarted by this call, or ``None`` to leave any
                existing expiry unchanged.

        Returns:
            The counter value after the addition.

        Raises:
            ValueError: When ``ttl_seconds`` is zero or negative, or the stored value is not an integer.
            StateBackendUnavailableError: When the backing store is unreachable.
        """

    def record_tiered_failure(
        self,
        counter_key: str,
        gate_key: str,
        tiers: tuple[tuple[int, int], ...],
        counter_ttl_seconds: int,
    ) -> TieredFailureOutcome:
        """Count one occurrence and close a gate for longer as the count climbs.

        An escalating throttle over any repeated event — failed attempts, abusive
        requests, repeated errors; what the events *are* is the caller's. The
        call is atomic across processes. While the gate is closed it returns the
        current count **without** incrementing, so a caller that keeps arriving
        cannot push the count into a higher tier and extend its own penalty.

        Args:
            counter_key: Key of the running count, which expires
                ``counter_ttl_seconds`` after the latest occurrence.
            gate_key: Key holding the instant the gate stays closed until.
            tiers: ``(threshold, close_seconds)`` pairs in ascending threshold
                order. When the new count reaches a threshold the gate closes for
                that tier's seconds; the highest tier reached wins.
            counter_ttl_seconds: How long the count survives without a new
                occurrence.
        """

    def reserve_slot(self, key: str, interval_seconds: float, *, max_wait_seconds: float) -> SlotReservation:
        """Reserve the next free slot of the rate gate ``key``, which admits one caller per ``interval_seconds``.

        Atomically, the next free slot is now or one interval after the last slot reserved, whichever is later.
        When it is no more than ``max_wait_seconds`` away this call reserves it; otherwise it reserves nothing.
        Concurrent callers get distinct slots ``interval_seconds`` apart. Every caller reads one clock, the
        process's in memory and the server's on Redis, so callers whose own clocks disagree still share one
        gate. The key expires one interval after its last slot, so an idle gate leaves nothing behind.

        Args:
            key: The gate key.
            interval_seconds: Seconds between two slots: positive, finite and at most a day. Precise to the
                microsecond.
            max_wait_seconds: The longest wait the caller accepts: zero or more, and finite.

        Returns:
            Whether a slot was reserved, and the wait until it or, when none was, until the next free one.

        Raises:
            ValueError: When ``interval_seconds`` or ``max_wait_seconds`` is out of range, ``key`` holds an index,
                or ``key`` holds a plain value that is not a slot.
            StateBackendUnavailableError: When the backing store is unreachable.
        """

    def reserve_send(
        self, key: str, interval_seconds: float, *, max_wait_seconds: float, booking: str | None = None
    ) -> SlotReservation:
        """Clear one send through the rate gate ``key``, or book a slot for a caller that defers instead of waiting.

        The gate is the one :meth:`reserve_slot` keeps, and it also records when it last cleared a send. A send
        is cleared for the later of its slot and one interval after that last send, so no two cleared sends are
        closer than ``interval_seconds``, however late a caller comes back to a booked slot. All of it is one
        atomic step on one clock, as :meth:`reserve_slot`.

        - No booking held under ``booking``: the call takes the next free slot. When its send is no more than
          ``max_wait_seconds`` away it is cleared, and the call returns ``reserved`` with the wait. Otherwise,
          with ``booking`` named, the call books that slot under it and returns not ``reserved`` with the wait
          until then; without ``booking`` it writes nothing.
        - A booking held: its slot more than ``max_wait_seconds`` away returns not ``reserved`` with the wait
          until it, and books nothing more. A slot due sooner clears the send and uses the booking up, provided
          the send waits at most one interval past the slot (or now, when the caller is late). A caller that
          would wait longer, behind others back late at once, keeps its booking and is told when to try again.

        A booking expires a tenth of its wait and 10 minutes after its slot; an expired one is a lost slot,
        and the next call books afresh. The last send and the bookings sit under ``jasil:state:gate:``, so
        ``iter_keys`` over the gate's own prefix sees the gate alone.

        Args:
            key: The gate key.
            interval_seconds: Seconds between two sends: positive, finite and at most a day. Precise to the
                microsecond.
            max_wait_seconds: The longest wait the caller accepts before it sends: zero or more, and finite. A
                caller using a due booking may wait up to one interval past it.
            booking: Names the caller across retries (a durable job's id): a non-empty string of at most 200
                characters. ``None`` books nothing.

        Returns:
            Whether the send was cleared, and the wait until it or, when it was not, until the caller tries again.

        Raises:
            ValueError: When ``interval_seconds``, ``max_wait_seconds`` or ``booking`` is out of range, ``key``
                holds an index, or a gate value is not a slot.
            StateBackendUnavailableError: When the backing store is unreachable.
        """

    def index_add(self, key: str, member: str, score: float, ttl_seconds: int) -> None:
        """Insert ``member`` into the index ``key`` with ``score``, or replace the score it has.

        The member expires ``ttl_seconds`` after this call, and adding it again restarts that. The index key
        lasts as long as its longest-lived member, so an index nobody writes to any more leaves nothing behind.

        Args:
            key: The index key.
            member: The member to insert or replace.
            score: Its position in the index; higher scores list first.
            ttl_seconds: Seconds from this call until the member expires.

        Raises:
            ValueError: When ``ttl_seconds`` is zero or negative, ``score`` is not finite, or ``key`` holds a
                plain value.
            StateBackendUnavailableError: When the backing store is unreachable.
        """

    def index_remove(self, key: str, member: str) -> None:
        """Remove ``member`` from the index ``key``; an absent index or member is not an error.

        Args:
            key: The index key.
            member: The member to remove.

        Raises:
            ValueError: When ``key`` holds a plain value.
            StateBackendUnavailableError: When the backing store is unreachable.
        """

    def index_range(self, key: str, *, limit: int, before: tuple[float, str] | None = None) -> list[tuple[str, float]]:
        """Return a page of the live members of the index ``key``, highest score first.

        Members with equal scores list by member, descending, so the order is total and ``before`` pages
        through ties without skipping or repeating a member. An expired member is never listed.

        Args:
            key: The index key.
            limit: The most members to return; at least 1.
            before: A ``(score, member)`` keyset cursor, usually the last entry of the previous page. Only the
                members that list strictly after it are returned. ``None`` starts at the top.

        Returns:
            Up to ``limit`` ``(member, score)`` pairs, in index order; empty when the index is absent.

        Raises:
            ValueError: When ``limit`` is less than 1, the cursor's score is not finite, or ``key`` holds a plain
                value.
            StateBackendUnavailableError: When the backing store is unreachable.
        """


@runtime_checkable
class StorageObjects(Protocol):
    """Whole-object persistence, metadata, deletion, and enumeration."""

    def save(self, area: str, key: str, data: bytes, content_type: str | None = None) -> str:
        """Store ``data`` under ``area``/``key``, replacing any existing object.

        Args:
            area: The domain-owned namespace.
            key: The object key within the area.
            data: The object bytes.
            content_type: The object's media type, recorded by backends that keep one and ignored by the others.

        Returns:
            ``key``.

        Raises:
            ValueError: When ``area`` or ``key`` is not a valid storage address.
            StorageKeyConflictError: When local plain storage cannot represent ``key`` beside existing keys.
            StorageBackendUnavailableError: When the backend cannot complete the write.
        """

    def get(self, area: str, key: str) -> bytes | None:
        """Return the whole object as bytes.

        Args:
            area: The domain-owned namespace.
            key: The object key within the area.

        Returns:
            The object bytes, or ``None`` when the object does not exist.

        Raises:
            ValueError: When ``area`` or ``key`` is not a valid storage address.
            StorageBackendUnavailableError: When the backend cannot complete the read.
        """

    def stat(self, area: str, key: str) -> ObjectStat | None:
        """Return an object's metadata without reading its content.

        Args:
            area: The domain-owned namespace.
            key: The object key within the area.

        Returns:
            The object's :class:`ObjectStat`, or ``None`` when the object does not exist.

        Raises:
            ValueError: When ``area`` or ``key`` is not a valid storage address.
            StorageBackendUnavailableError: When the backend cannot complete the lookup.
        """

    def exists(self, area: str, key: str) -> bool:
        """Report whether an object exists.

        Args:
            area: The domain-owned namespace.
            key: The object key within the area.

        Returns:
            True when the object exists.

        Raises:
            ValueError: When ``area`` or ``key`` is not a valid storage address.
            StorageBackendUnavailableError: When the backend cannot complete the lookup.
        """

    def delete(self, area: str, key: str) -> None:
        """Delete an object; deleting a missing object is not an error.

        Args:
            area: The domain-owned namespace.
            key: The object key within the area.

        Raises:
            ValueError: When ``area`` or ``key`` is not a valid storage address.
            StorageBackendUnavailableError: When the backend cannot complete the delete.
        """

    def list_keys(self, area: str, prefix: str = "") -> list[str]:
        """Return the keys in an area that start with ``prefix``, sorted.

        Materializes the whole listing; use :meth:`iter_objects` for large namespaces.

        Args:
            area: The domain-owned namespace.
            prefix: A lexical key filter; empty selects every key in the area.

        Returns:
            The matching keys in ascending order.

        Raises:
            ValueError: When ``area`` or ``prefix`` is not valid.
            StorageBackendUnavailableError: When the backend cannot complete the listing.
        """

    def iter_objects(self, area: str, prefix: str = "") -> Iterator[tuple[str, float]]:
        """Lazily yield ``(key, modified_epoch)`` for the objects in an area that start with ``prefix``.

        Args:
            area: The domain-owned namespace.
            prefix: A lexical key filter; empty selects every key in the area.

        Returns:
            An iterator of keys with their modification time in epoch seconds, in no guaranteed order.

        Raises:
            ValueError: When ``area`` or ``prefix`` is not valid.
            StorageBackendUnavailableError: When the backend cannot complete the listing.
        """


@runtime_checkable
class StorageStreams(Protocol):
    """Bounded-memory object reads and writes."""

    def save_stream(
        self,
        area: str,
        key: str,
        source: BinaryIO,
        *,
        max_bytes: int | None = None,
        content_type: str | None = None,
    ) -> int:
        """Store the remaining bytes of ``source`` under ``area``/``key`` without buffering them all.

        The write is atomic: on any failure no partial new object becomes visible. ``source`` is read to
        end of stream and is not closed.

        Args:
            area: The domain-owned namespace.
            key: The object key within the area.
            source: The readable binary stream to copy from.
            max_bytes: The most bytes to accept, or ``None`` for no limit.
            content_type: The object's media type, recorded by backends that keep one and ignored by the others.

        Returns:
            The number of bytes stored.

        Raises:
            ValueError: When ``area`` or ``key`` is not a valid storage address, or ``max_bytes`` is negative.
            StorageSizeLimitError: When ``source`` yields more than ``max_bytes``.
            StorageKeyConflictError: When local plain storage cannot represent ``key`` beside existing keys.
            StorageBackendUnavailableError: When the backend cannot complete the write.
        """

    def open_stream(
        self,
        area: str,
        key: str,
        *,
        offset: int = 0,
        length: int | None = None,
    ) -> BinaryIO:
        """Open an object for reading as a read-once, non-seekable binary stream.

        The caller closes the stream.

        Args:
            area: The domain-owned namespace.
            key: The object key within the area.
            offset: The byte offset to start reading at.
            length: The most bytes to read from ``offset``, or ``None`` to read to the end.

        Returns:
            The stream positioned at ``offset``; a range past the end of the object yields no bytes.

        Raises:
            FileNotFoundError: When the object does not exist.
            ValueError: When ``area`` or ``key`` is not a valid storage address, or ``offset`` or ``length`` is
                negative.
            StorageBackendUnavailableError: When the backend cannot complete the read.
        """


@runtime_checkable
class StorageDelivery(Protocol):
    """Backend-efficient delivery without coupling to a web framework."""

    def serve(
        self,
        area: str,
        key: str,
        *,
        download_as: str | None = None,
        content_type: str | None = None,
        expires_in: int = 3600,
    ) -> ServePlan:
        """Choose how the host should deliver an object to a client.

        Args:
            area: The domain-owned namespace.
            key: The object key within the area.
            download_as: A filename that makes the client download the object, honoured only by backends that can
                enforce it.
            content_type: A response media type override, honoured only by backends that can enforce it.
            expires_in: Seconds the delivery stays valid, honoured only by backends that can enforce it.

        Returns:
            A :class:`ServeFile`, :class:`ServeRedirect` or :class:`ServeStream`.

        Raises:
            FileNotFoundError: When the object does not exist.
            ValueError: When an address or delivery control is invalid for the backend.
            StorageBackendUnavailableError: When the backend cannot complete the lookup.
        """

    def url(
        self,
        area: str,
        key: str,
        expires_in: int = 3600,
        *,
        download_as: str | None = None,
        content_type: str | None = None,
    ) -> str:
        """Return a URL for an object, without checking that the object exists.

        Args:
            area: The domain-owned namespace.
            key: The object key within the area.
            expires_in: Seconds the URL stays valid, honoured only by backends that can enforce it.
            download_as: A filename that makes the client download the object, honoured only by backends that can
                enforce it.
            content_type: A response media type override, honoured only by backends that can enforce it.

        Returns:
            The URL string.

        Raises:
            ValueError: When an address or delivery control is invalid for the backend.
            StorageKeyConflictError: When local plain storage holds an existing object under
                another spelling of ``key``, which the URL would serve.
            StorageBackendUnavailableError: When the backend cannot build the URL.
        """


@runtime_checkable
class StorageManagement(Protocol):
    """Object-set mutation and backend readiness operations."""

    def delete_prefix(self, area: str, prefix: str) -> int:
        """Delete the object at ``prefix`` and every object below ``prefix/``.

        Args:
            area: The domain-owned namespace.
            prefix: A non-empty key root; ``"pkg/1"`` never selects ``"pkg/10"``.

        Returns:
            The number of objects deleted.

        Raises:
            ValueError: When ``area`` or ``prefix`` is not valid, or ``prefix`` is empty.
            StorageBackendUnavailableError: When the backend cannot complete the delete.
        """

    def copy(self, src_area: str, src_key: str, dst_area: str, dst_key: str) -> None:
        """Copy an object inside the backend, replacing any object at the destination.

        Args:
            src_area: The source namespace.
            src_key: The source object key.
            dst_area: The destination namespace.
            dst_key: The destination object key.

        Raises:
            FileNotFoundError: When the source object does not exist.
            ValueError: When an area or key is not a valid storage address.
            StorageBackendUnavailableError: When the backend cannot complete the copy.
        """

    def check_writable(self) -> None:
        """Probe that the backend can persist objects by writing and deleting a scratch object.

        Raises:
            StorageBackendUnavailableError: When the configured store cannot persist objects.
        """


@runtime_checkable
class ResumableUploads(Protocol):
    """Durable multipart upload lifecycle and abandoned-session cleanup.

    ``upload_part`` reads ``source`` once without seeking or closing it. The
    required ``size`` must exactly match the source; short and long sources raise
    :class:`ValueError` without committing that part. A failed attempt may have
    consumed the source, so retry with a newly opened source and the same session
    and part number. Limits reported by :class:`UploadSession` are JASIL's
    built-in portability limits, shared by every built-in backend so callers
    never branch on the selected backend.
    """

    def begin_upload(
        self,
        area: str,
        key: str,
        *,
        max_bytes: int | None = None,
        content_type: str | None = None,
    ) -> UploadSession:
        """Start a resumable upload and return its durable session handle.

        Args:
            area: The domain-owned namespace.
            key: The object key the completed upload is stored under.
            max_bytes: The most bytes the finished object may hold, or ``None`` for no limit.
            content_type: The object's media type, recorded by backends that keep one and ignored by the others.

        Returns:
            The :class:`UploadSession`, carrying the portable part limits.

        Raises:
            ValueError: When ``area`` or ``key`` is not a valid storage address, or ``max_bytes`` is negative.
            StorageKeyConflictError: When local plain storage cannot represent ``key`` beside existing keys.
            StorageBackendUnavailableError: When the backend cannot create the session.
        """

    def upload_part(
        self,
        session: UploadSession,
        part_number: int,
        source: BinaryIO,
        *,
        size: int,
    ) -> PartRef:
        """Stage one part of an upload, replacing any earlier part with the same number.

        Args:
            session: The session returned by :meth:`begin_upload`.
            part_number: The part's position, from 1 to ``session.max_parts``.
            source: The readable binary stream holding the part; read once, neither seeked nor closed.
            size: The exact number of bytes ``source`` holds.

        Returns:
            The :class:`PartRef` to pass to :meth:`complete_upload`.

        Raises:
            ValueError: When ``part_number`` is out of range, or ``source`` holds fewer or more than ``size`` bytes.
            StorageSizeLimitError: When ``size`` exceeds ``session.max_part_size`` or the staged parts would exceed
                ``session.max_bytes``.
            StorageUploadSessionError: When the session is not valid or no longer active.
            StorageBackendUnavailableError: When the backend cannot stage the part.
        """

    def complete_upload(self, session: UploadSession, parts: Sequence[PartRef]) -> int:
        """Assemble the staged parts into the object and end the session.

        Args:
            session: The session returned by :meth:`begin_upload`.
            parts: A reference for every staged part, ordered by ascending part number.

        Returns:
            The size of the stored object in bytes.

        Raises:
            ValueError: When ``parts`` is empty, unordered, too long, or a part other than the last is smaller than
                ``session.min_part_size``.
            StorageSizeLimitError: When the total exceeds ``session.max_bytes``.
            StorageUploadSessionError: When the session is not active, or ``parts`` does not match the staged parts.
            StorageBackendUnavailableError: When the backend cannot complete the upload.
        """

    def abort_upload(self, session: UploadSession) -> None:
        """Discard a session and its staged parts; an already-ended session is not an error.

        Args:
            session: The session returned by :meth:`begin_upload`.

        Raises:
            StorageUploadSessionError: When the session handle is not valid.
            StorageBackendUnavailableError: When the backend cannot discard the session.
        """

    def cleanup_uploads(self, *, older_than_epoch: float) -> int:
        """Abort every session initiated before ``older_than_epoch``.

        Args:
            older_than_epoch: The cutoff, in epoch seconds; sessions started earlier are aborted.

        Returns:
            The number of sessions aborted.

        Raises:
            ValueError: When ``older_than_epoch`` is not finite.
            StorageBackendUnavailableError: When the backend cannot complete the cleanup.
        """


@runtime_checkable
class StorageProvider(
    StorageObjects,
    StorageStreams,
    StorageDelivery,
    StorageManagement,
    ResumableUploads,
    Protocol,
):
    """Complete object-storage capability assembled by :class:`Platform`.

    An area is a domain-owned namespace (e.g. ``"avatars"``, ``"exports"``) so
    one backend serves every subsystem. The database stores only the key (the
    area is a fixed constant of the calling domain); ``url`` is computed at
    serialization time so migrating local -> S3 needs no data migration.

    ``save`` and ``get`` are the simple whole-object path for small blobs.
    ``save_stream`` and ``open_stream`` are the bounded-memory path for large
    objects. Streaming writes are atomic: exceeding ``max_bytes`` raises
    :class:`StorageSizeLimitError` and never exposes a partial new object.
    Streaming reads are read-once and non-seekable on every backend. ``offset``
    and ``length`` select a byte range without requiring the returned stream to
    seek; a missing object raises :class:`FileNotFoundError`.

    Resumable writes use ``begin_upload``, one or more ``upload_part`` calls,
    then ``complete_upload`` or ``abort_upload``. Sessions are portable across
    processes sharing the configured backend and report their part constraints.
    ``cleanup_uploads`` aborts sessions initiated before a caller-owned cutoff.

    ``list_keys`` is the convenient materialized listing for small namespaces.
    ``iter_objects`` lazily yields ``(key, modified_epoch)`` for reconciliation
    jobs that may scan millions of objects and need an age guard.

    ``serve`` selects the backend's efficient delivery primitive without
    importing a web framework: local storage returns :class:`ServeFile`, S3
    returns :class:`ServeRedirect`, and a backend with neither capability may
    return :class:`ServeStream`. It verifies that the object exists first.

    ``stat`` returns size and modification time plus backend metadata when
    available. ``copy`` keeps object bytes inside the backend. ``delete_prefix``
    deletes one non-empty key root and its slash-delimited descendants, not
    adjacent lexical prefixes (``"pkg/1"`` never selects ``"pkg/10"``).

    ``check_writable`` performs a write-and-delete readiness probe and raises
    :class:`StorageBackendUnavailableError` when the configured store cannot
    persist objects.

    ``expires_in`` is **best-effort, and the one place the backends genuinely
    differ**: ``s3://`` returns a presigned URL that honours expiry (1 second to 7
    days, ``ValueError`` otherwise) and response header overrides, while
    ``local://`` returns a plain path for the host's own
    web server and cannot enforce any of them. Do not rely on these controls
    unless you know the deployment uses object storage; on local disk they are
    host policy. The local backend logs a warning the first time it is handed a
    control it cannot honour.
    """


@runtime_checkable
class EventBusProvider(Protocol):
    """Publish/subscribe — synchronous in-process, or durable via Redis Streams."""

    def publish(self, event: Event) -> None:
        """Hand ``event`` to the bus for delivery to the handlers subscribed to its ``event_type``.

        A handler that raises is logged by the bus, not raised here; an error that escapes means the event
        was not dispatched.

        Args:
            event: The event to deliver.
        """

    def subscribe(self, event_type: str, handler: Callable[[Event], None]) -> None:
        """Register ``handler`` for events of ``event_type``.

        Args:
            event_type: The event type to receive.
            handler: Called with each matching event.
        """

    def start(self) -> None:
        """Begin background delivery, for buses that have a consumer; a no-op otherwise."""

    def stop(self) -> None:
        """Stop background delivery, for buses that have a consumer; a no-op otherwise."""


@runtime_checkable
class EventRecorder(Protocol):
    """Records each event's lifecycle to durable storage for observability.

    Injected into the event bus by the composition root when event logging is
    enabled. Recording must never disrupt event processing, so implementations
    swallow and log their own storage errors. :meth:`record_published` and
    :meth:`record_queued_in` insert the initial row for a bus-delivered or
    durable-delivered event respectively. :meth:`track` wraps handler
    execution — it marks the event *processing* on entry (unless
    ``record_processing`` is False, for a synchronous single-process dispatch
    where the intermediate state is never observed) and *completed* / *failed* on
    exit, re-raising any handler exception so the bus keeps its own error
    semantics (logged by the bus in-process, logged and acked on Redis Streams).
    """

    def record_published(self, event: Event) -> None:
        """Insert the ``published`` row for a bus-delivered event.

        Args:
            event: The event being published.
        """

    def record_queued_in(self, event: Event, db: Any) -> None:
        """Stage the ``queued`` row for a durably delivered event on the caller's session, without committing.

        The row commits or rolls back with the outbox row staged beside it.

        Args:
            event: The event being queued.
            db: The caller's SQLAlchemy session.
        """

    def track(
        self,
        event: Event,
        *,
        worker_id: str,
        handler_name: str | None,
        record_processing: bool = True,
    ) -> AbstractContextManager[None]:
        """Record the processing of ``event`` around the handlers run inside the context.

        Args:
            event: The event being processed.
            worker_id: The process or consumer handling the event.
            handler_name: The subscriber or subscribers that process the event, if known.
            record_processing: Whether to write the intermediate ``processing`` state.

        Returns:
            A context manager that records ``completed`` on a normal exit, or ``failed`` and re-raises on an
            exception.
        """


class AuditSinkConflictError(RuntimeError):
    """An :class:`AuditSink` already holds different content under the name being written."""


@runtime_checkable
class AuditSink(Protocol):
    """A write-once copy of audit checkpoints, kept outside the audited database.

    ``write_once`` stores ``content`` under ``name`` and never replaces it: writing the same bytes again
    is a no-op (a retry after a crash), writing different bytes raises
    :class:`AuditSinkConflictError`. That is the property that makes the copy evidence: whoever can
    rewrite the database cannot, through this interface, rewrite what was already sent. ``read`` returns
    what is stored under ``name``, or ``None``, so a seal retried after a crash can recognise its own copy.
    """

    def write_once(self, name: str, content: bytes) -> None:
        """Store ``content`` under ``name`` unless the same bytes are already there.

        Args:
            name: The checkpoint name.
            content: The checkpoint bytes.

        Raises:
            AuditSinkConflictError: When different content is already stored under ``name``.
        """

    def read(self, name: str) -> bytes | None:
        """Return what is stored under ``name``.

        Args:
            name: The checkpoint name.

        Returns:
            The stored bytes, or ``None`` when nothing is stored under ``name``.
        """


@runtime_checkable
class LockProvider(Protocol):
    """Best-effort mutual exclusion for scheduled/backfill work."""

    def try_acquire(self, name: str, ttl_seconds: int | None = None) -> AbstractContextManager[bool]:
        """Try to take the lock ``name`` without blocking, for the duration of the ``with`` block.

        Args:
            name: The logical lock name.
            ttl_seconds: How long the lock may be held, for backends whose locks expire; backends whose locks are
                not time-based ignore it.

        Returns:
            A context manager yielding True when the lock was acquired and False when another holder has it. An
            acquired lock is released on exit.
        """


@runtime_checkable
class ClockProvider(Protocol):
    """Injectable time source for testability."""

    def now(self) -> datetime:
        """Return the current date and time."""

    def monotonic(self) -> float:
        """Return a monotonic clock reading in seconds, for measuring elapsed time."""

    def sleep(self, seconds: float) -> None:
        """Wait ``seconds`` on this clock, so :meth:`now` and :meth:`monotonic` read that much later afterwards.

        Raises:
            ValueError: When ``seconds`` is negative.
        """


@dataclass(frozen=True)
class GeocodedPlace:
    """A place resolved from coordinates. Any field may be ``None``.

    The fields are administrative levels, not any host's vocabulary, and every
    backend fills them the same way: a given level means the same thing whichever
    upstream service answered.

    Attributes:
        locality: The populated place — the city, town, village or hamlet the
            coordinate is in.
        sublocality: A subdivision of the locality (district, suburb, borough,
            neighbourhood).
        region: The first-level administrative area (state, province, region).
        country: Country name.
        country_code: ISO 3166-1 alpha-2 code, upper-case.
        display_name: The upstream's own single-line description of the place,
            for the services that supply one.

    The upstream is untrusted: a backend leaves a field ``None`` rather than pass on a value longer than 256
    characters (1024 for ``display_name``) or containing a control character.
    """

    locality: str | None = None
    sublocality: str | None = None
    region: str | None = None
    country: str | None = None
    country_code: str | None = None
    display_name: str | None = None


@dataclass(frozen=True)
class GeocodingOutcome:
    """Result of :meth:`GeocodingProvider.lookup`.

    Attributes:
        place: The resolved place, when the upstream answered with one.
        retry_at: When to ask again, set (and ``place`` is ``None``) when the lookup got no final answer: no
            request slot was free in time, the upstream throttled or failed, or the request did not get through.
            ``None`` means the answer is final: ``place``, or nothing at this coordinate.
    """

    place: GeocodedPlace | None = None
    retry_at: datetime | None = None


@runtime_checkable
class GeocodingProvider(Protocol):
    """Reverse-geocoding — turn a coordinate into a place name.

    The one seam through which domain code performs reverse geocoding, so a
    caller never knows which upstream service is configured, nor that a network
    call happens at all. That matters more here than for the other providers:
    this is an *outbound* call to a third party, so the
    egress hardening it needs (host validation, address denylist, no redirects,
    rate limiting) lives behind this interface instead of in a domain module.

    Implementations must not raise for an upstream failure — geocoding is
    best-effort enrichment, and a provider outage must never fail the caller's
    own work. ``reverse`` returns ``None`` when nothing resolves; ``lookup`` also
    says when a lookup that got no final answer is worth asking again.
    """

    def reverse(self, latitude: float, longitude: float) -> GeocodedPlace | None:
        """Resolve a coordinate to a place.

        Args:
            latitude: Latitude in decimal degrees.
            longitude: Longitude in decimal degrees.

        Returns:
            The resolved :class:`GeocodedPlace`, or ``None`` when nothing resolves or the upstream fails.
        """

    def lookup(
        self, latitude: float, longitude: float, *, max_wait_seconds: float, reservation_key: str | None = None
    ) -> GeocodingOutcome:
        """Resolve a coordinate to a place, or say when to ask again.

        Never raises for an upstream or state failure; one that may pass sets ``retry_at``.

        Args:
            latitude: Latitude in decimal degrees.
            longitude: Longitude in decimal degrees.
            max_wait_seconds: The longest this call waits for its turn under the rate limit, zero or more and
                finite. When the wait would be longer it sends nothing and returns when to retry.
            reservation_key: Names the caller across retries (a durable job's id), a non-empty string of at most
                200 characters. When no turn is free within ``max_wait_seconds`` the call books the next one under
                it and returns that as ``retry_at``; called again with the same key it runs at that turn, waiting
                at most one rate-limit interval. ``None`` books nothing.

        Returns:
            The :class:`GeocodingOutcome`: a place, a final "nothing here", or when to retry.

        Raises:
            ValueError: When ``max_wait_seconds`` is negative or not finite, or ``reservation_key`` is empty or too
                long.
        """


class WeatherCondition(StrEnum):
    """What the weather was in an hour, in the terms every service can be read into.

    The set may grow in a minor release, so treat a value you do not know as you treat ``None``. ``CLEAR`` includes a
    mainly clear sky. A service that draws no distinction reports the broader one: Visual Crossing has no
    ``DRIZZLE`` or ``FREEZING_RAIN`` and reports both as ``RAIN``, and OpenWeather's sleet is ``SNOW``.
    """

    CLEAR = "clear"
    PARTLY_CLOUDY = "partly_cloudy"
    CLOUDY = "cloudy"
    FOG = "fog"
    DRIZZLE = "drizzle"
    RAIN = "rain"
    FREEZING_RAIN = "freezing_rain"
    SNOW = "snow"
    THUNDERSTORM = "thunderstorm"


@dataclass(frozen=True)
class HourlyWeather:
    """The weather of one hour. Any value may be ``None``, but never all of them.

    Every backend fills the fields the same way: a value is in the unit below and describes this hour, whichever
    service answered and however it dates its own records. The upstream is untrusted: a value that is missing, not
    finite or not plausible is ``None``.

    Attributes:
        time: Start of the hour, timezone-aware, in UTC.
        temperature: Air temperature at ``time``, in °C.
        apparent_temperature: What it felt like, in °C.
        humidity: Relative humidity, in percent.
        wind_speed: Wind speed, in metres per second.
        wind_gust: Gust speed, in metres per second.
        wind_direction: Direction the wind comes from, in degrees clockwise from north.
        precipitation: What fell during the hour, in millimetres, snow as its water equivalent.
        condition: What fell during the hour, else the state of the sky; ``None`` when the service did not say or
            said something with no equivalent here.
        is_day: Whether ``time`` is in daylight; ``None`` when the service did not say. An hour with nothing but
            this is left out of the outcome.
    """

    time: datetime
    temperature: float | None = None
    apparent_temperature: float | None = None
    humidity: float | None = None
    wind_speed: float | None = None
    wind_gust: float | None = None
    wind_direction: float | None = None
    precipitation: float | None = None
    condition: WeatherCondition | None = None
    is_day: bool | None = None


@dataclass(frozen=True)
class WeatherOutcome:
    """Result of :meth:`WeatherProvider.lookup`.

    Attributes:
        hours: The hours the service had weather for, in order.
        source: The service that answered (``"open-meteo"``, ``"visual-crossing"``, ``"openweather"``), so that a
            host credits the right one after its settings change. A name is never changed or reused.
            ``None`` when none gave an answer that could be read.
        retry_at: When to ask again, set (and ``hours`` is empty) when the lookup got no final answer: no request
            slot was free in time, the daily limit was reached, the span ends later than a forecast reaches, the
            service throttled, failed or refused the key, or the request did not get through. ``None`` means the
            answer is final: ``hours``, or nothing available.
    """

    hours: tuple[HourlyWeather, ...] = ()
    source: str | None = None
    retry_at: datetime | None = None


@runtime_checkable
class WeatherProvider(Protocol):
    """Hourly weather at a point — past, or forecast for hours that have not ended.

    The one seam through which domain code asks for the weather, so a caller never knows which service is configured.
    As for :class:`GeocodingProvider`, it is an outbound call to a third party, which learns a place **and** a time,
    and implementations must not raise for an upstream failure.
    """

    def lookup(
        self,
        latitude: float,
        longitude: float,
        start: datetime,
        end: datetime,
        *,
        max_wait_seconds: float,
        reservation_key: str | None = None,
    ) -> WeatherOutcome:
        """Return the weather of every hour that overlaps a span, or say when to ask again.

        Never raises for an upstream or state failure; one that may pass sets ``retry_at``. One lookup is at most
        one request.

        Args:
            latitude: Latitude in decimal degrees.
            longitude: Longitude in decimal degrees.
            start: Start of the span, timezone-aware.
            end: End of the span, exclusive, timezone-aware, at most :data:`MAX_WEATHER_SPAN` after ``start``.
                Equal to ``start`` for the hour that holds that instant.
            max_wait_seconds: The longest this call waits for its turn under the rate limit, zero or more and
                finite. When the wait would be longer it sends nothing and returns when to retry.
            reservation_key: Names the caller across retries, as for :meth:`GeocodingProvider.lookup`.

        Returns:
            The :class:`WeatherOutcome`: the hours, a final "nothing available", or when to retry.

        Raises:
            ValueError: When a coordinate is not finite or out of range, ``start`` or ``end`` has no timezone,
                ``end`` is before ``start`` or more than :data:`MAX_WEATHER_SPAN` after it, ``max_wait_seconds`` is
                negative or not finite, or ``reservation_key`` is empty or too long.
        """


@dataclass(frozen=True)
class MailMessage:
    """One outbound email, already built by the host.

    Attributes:
        to: Recipient addresses, each a bare ``addr`` or ``"Name <addr>"``.
        subject: Subject line. Must not contain CR or LF.
        text: Plain-text body. At least one of ``text`` / ``html`` is required.
        html: HTML body. With ``text`` as well, the message is
            ``multipart/alternative``.
        reply_to: Optional single ``Reply-To`` address.
        from_address: The sender of this message, ``addr`` or ``"Name <addr>"``,
            in place of the configured ``mail.from_address``: the ``From``
            header, the envelope sender (its bare address) and the domain of
            a generated ``Message-ID``. The relay decides which senders it accepts;
            never derive this from untrusted input.
        list_unsubscribe: Optional RFC 8058 one-click unsubscribe URL: an
            absolute ``https`` URL of printable ASCII, at most 978 characters,
            without spaces, ``<``, ``>`` or ``,``. The message then carries
            ``List-Unsubscribe`` and ``List-Unsubscribe-Post``. The URL must
            accept a POST with no login, and the relay must DKIM-sign the
            ``List-Unsubscribe`` header.
        message_id: Optional ``Message-ID``, so the host can store the key it
            will find in the relay's logs before sending. ``"<left@right>"``,
            each side dot-separated printable ASCII without whitespace, quotes,
            brackets or parentheses, at most 250 characters; ``right`` is
            normally a domain the host controls. ``send`` returns it unchanged.
            When ``None`` one is generated on the sender's domain. The host keeps
            it unique: reuse it only to retry the same message, never for
            different content. It is visible to the recipient, every relay and
            anyone the message is forwarded to, so make it an opaque value (a
            random token), never one derived from personal data. A relay may
            replace it with its own.
    """

    to: Sequence[str]
    subject: str
    text: str | None = None
    html: str | None = None
    reply_to: str | None = None
    from_address: str | None = None
    list_unsubscribe: str | None = None
    message_id: str | None = None

    def __hash__(self) -> int:
        # ``to`` is usually a list, which the generated hash cannot digest.
        recipients = (self.to,) if isinstance(self.to, str) else tuple(self.to)
        return hash(
            (
                recipients,
                self.subject,
                self.text,
                self.html,
                self.reply_to,
                self.from_address,
                self.list_unsubscribe,
                self.message_id,
            )
        )


class MailFailure(StrEnum):
    """Which step of a send failed, so a host can react without parsing the message.

    Members may be added in a minor release; a member is never renamed or reused.
    """

    #: Not classified: the default for a :class:`MailError` raised without a kind.
    OTHER = "other"
    #: The server refused the credentials.
    AUTH_FAILED = "auth_failed"
    #: The server lacks something the send requires: STARTTLS, AUTH, or an AUTH mechanism ``smtplib`` implements.
    UNSUPPORTED = "unsupported"
    #: ``MAIL FROM`` was refused. Only a permanent (5xx) refusal means the sender itself is unusable; a 4xx is
    #: usually rate limiting.
    SENDER_REFUSED = "sender_refused"
    #: Every recipient was refused, or the server closed the session (421) while recipients were offered.
    RECIPIENT_REFUSED = "recipient_refused"
    #: The server refused the message at ``DATA`` or at its end (content, size or policy).
    MESSAGE_REJECTED = "message_rejected"
    #: No session could be opened: DNS, a refused or failed connect, a greeting other than 220, or a cleartext relay
    #: that no longer resolves to a private address.
    UNREACHABLE = "unreachable"
    #: The TLS handshake failed (certificate, hostname or protocol).
    TLS_FAILED = "tls_failed"
    #: The connection broke after the session was established.
    CONNECTION_LOST = "connection_lost"
    #: The send ran past `MAIL_SEND_DEADLINE_SECONDS`.
    DEADLINE = "deadline"
    #: The durable job sending the message lost its lease; nothing was sent.
    LEASE_LOST = "lease_lost"
    #: Runtime mail settings could not be loaded or verified; retry later.
    SETTINGS_UNAVAILABLE = "settings_unavailable"
    #: No mail backend is configured (:class:`MailNotConfiguredError`).
    NOT_CONFIGURED = "not_configured"


class MailError(RuntimeError):
    """A message could not be handed to the mail server.

    The message carries a failure category and, when there is one, the SMTP
    status code — never an address, a subject, a body or server-supplied text,
    because a job runner persists ``str(error)`` and logs it.

    Attributes:
        status: The SMTP status code, or ``None`` when the failure had none
            (unreachable server, TLS failure, deadline).
        kind: The step that failed.
        delivery_unknown: ``True`` when the connection was lost, or the deadline
            fired, after the message body started going out: the server may have
            accepted it, so a retry may deliver it twice. ``False`` means the
            message was not accepted.
        message_id: The ``Message-ID`` of the message that failed, angle brackets
            included, when the message was built before the failure; the key to
            look it up in the relay's logs. Never part of ``str(error)``.
    """

    def __init__(
        self,
        message: str,
        *,
        status: int | None = None,
        kind: MailFailure = MailFailure.OTHER,
        delivery_unknown: bool = False,
        message_id: str | None = None,
    ) -> None:
        super().__init__(message)
        self.status = status
        self.kind = kind
        self.delivery_unknown = delivery_unknown
        self.message_id = message_id

    @property
    def permanent(self) -> bool:
        """True for a 5xx reply: the server will refuse a retry the same way."""
        return self.status is not None and 500 <= self.status < 600


class MailNotConfiguredError(MailError):
    """Mail was sent while no backend is configured; its ``kind`` is :attr:`MailFailure.NOT_CONFIGURED`."""

    def __init__(self, message: str, *, status: int | None = None) -> None:
        super().__init__(message, status=status, kind=MailFailure.NOT_CONFIGURED)


@runtime_checkable
class MailProvider(Protocol):
    """Outbound email — hand a built message to a mail server.

    Unlike geocoding, mail is not best-effort enrichment: a silently dropped
    message is a bug, and a raised exception is what makes a durable job retry.

    ``send`` returns the ``Message-ID`` the backend assigned, angle brackets
    included, exactly as it appears in the header.

    Raises:
        MailError: On any delivery failure (:class:`MailNotConfiguredError` when
            no backend is configured).
        ValueError: On an invalid message — no recipient, no body, a malformed
            address, or CR/LF in a header value. A programming error, not a
            delivery error.
    """

    def send(self, message: MailMessage) -> str:
        """Hand ``message`` to the mail server.

        Args:
            message: The built message.

        Returns:
            The ``Message-ID`` the backend assigned, angle brackets included.
        """


@runtime_checkable
class RealtimeProvider(Protocol):
    """Cross-process "something changed, refetch" hints addressed by an opaque key.

    The host owns the live connections (a WebSocket or SSE endpoint, its auth and
    its connection registry); this provider only carries a small hint from
    whichever process noticed the change — an API replica, a dedicated job
    worker — to *every* process that may hold the connection it is for. The
    ``key`` names the audience of a hint; its meaning is entirely the host's (a
    user id, a device id, a cache name, ...) and JASIL does no per-key routing or
    filtering. Each receiving process looks the key up in its own registry and
    pushes or drops.

    **The contract — a hint is a latency optimisation, never the record:**

    - Delivery is **best-effort, at-most-once and unordered**. A hint can be
      lost (a replica reconnecting to Redis, a restart, a full socket buffer)
      or arrive after a later one. The receiver must treat it as "go and look",
      never as the data itself, and must stay correct if it never arrives.
    - **Transport failures never raise** out of :meth:`notify`: Redis being
      down is logged and the hint dropped, so a request or job never fails
      because a push could not be sent.
    - **Programmer errors do raise** ``ValueError``: a ``key`` that is not a
      ``str``, an empty ``key``, a ``key`` over
      :data:`MAX_REALTIME_KEY_LENGTH` (256) characters (code points, not
      bytes), a ``key`` or ``hint`` holding an unpaired Unicode surrogate, a
      ``hint`` that is not a JSON-serialisable ``dict``, or an envelope over the
      backend's size cap (4096 bytes by default). Every backend validates the
      same way, so the bug surfaces in a local test.
    - The ``key`` appears in the warning logged when a hint is dropped, so do
      not put a secret (a token, a session id) in it.
    - **Every started process receives every hint**, including the ones it
      published itself. There is no per-key routing, no topic, no
      acknowledgement and no history.

    Methods:
        notify: Publish a hint. Synchronous and thread-safe; works in a
            process that never calls :meth:`start` (a job worker that only
            publishes).
        subscribe: Register a local delivery callback, called as
            ``handler(key, hint)``. Register before :meth:`start`; several
            handlers may be registered. Handlers run on the provider's
            subscriber thread (on the caller's thread for the in-process
            backend), so keep them short and hand anything slow to the host's
            own loop. A handler that raises is logged and skipped.
        start: Begin receiving. Idempotent.
        stop: Stop receiving and wait for the subscriber to finish.
            Idempotent and never raises.
    """

    def notify(self, key: str, hint: dict) -> None:
        """Publish a best-effort hint for the opaque audience ``key``.

        Transport failures drop the hint without raising; publishing does not
        require :meth:`start`.

        Raises:
            ValueError: When the key or hint violates this provider's validation
                rules, or the encoded envelope exceeds the backend's byte cap.
        """

    def subscribe(self, handler: Callable[[str, dict], None]) -> None:
        """Register ``handler(key, hint)`` for all received keys before :meth:`start`.

        Callbacks run on the subscriber thread, or on the caller's thread for
        the in-process backend. Handler exceptions do not stop other handlers.
        """

    def start(self) -> None:
        """Begin receiving hints; idempotent."""

    def stop(self) -> None:
        """Stop receiving hints and wait for the subscriber to finish; idempotent and never raises."""


class IsolationError(RuntimeError):
    """An isolated call ended without a result of its own: the base of the failures :class:`IsolationProvider` adds.

    An exception the target raises itself is not wrapped in one: it reaches the caller as its own type.
    """


class IsolationTimeoutError(IsolationError):
    """The isolated call ran past its wall-clock timeout and was stopped."""


class IsolationCpuLimitError(IsolationError):
    """The isolated call spent more CPU time than its limit and was stopped.

    The CPU time pure work spends depends on its input alone, so this says the input made the work run too long; a
    wall-clock :class:`IsolationTimeoutError`, which a busy host also reaches, does not.
    """


class IsolationMemoryError(IsolationError):
    """The isolated call ran out of memory: it hit its memory limit, or the machine had none left."""


class IsolationCrashedError(IsolationError):
    """The isolated call ended without delivering a result or an exception.

    The process exited or was killed by a signal before it answered, or the result or exception could not be
    pickled across the boundary.

    Attributes:
        exitcode: The exit status the process ended with, or ``None`` when a signal ended it or when the call
            answered and its result or exception could not be pickled or rebuilt (on every backend).
        signal: The number of the signal that killed the process, or ``None``.
    """

    def __init__(self, message: str, *, exitcode: int | None = None, signal: int | None = None) -> None:
        super().__init__(message)
        self.exitcode = exitcode
        self.signal = signal


@runtime_checkable
class IsolationProvider(Protocol):
    """Run one call away from the caller's process, with a hard timeout and a memory limit.

    For pure work on untrusted input (parsing an uploaded file) that may run forever, exhaust memory, hold the GIL
    or crash: the caller gets the result, its exception, or a distinct :class:`IsolationError`, and its own process
    is unaffected.

    **The contract** — the same for every backend, so a caller does not change when the backend does:

    - ``target`` is a module-level callable and every argument and the result are picklable: a backend that
      isolates passes them by value, so neither side may rely on sharing an object with the other. Only
      positional arguments are passed.
    - An exception the target raises reaches the caller with its type and message. It is pickled too: one that
      cannot be pickled, or rebuilt, is an :class:`IsolationCrashedError`.
    - The call is synchronous and blocks the calling thread. A backend adds no concurrency and no pool; the
      caller's own threads bound how many calls run at once.

    The backend decides what isolation the limits buy: ``process://`` enforces the timeout, the memory limit and the
    CPU-time limit, ``inline://`` none of them.
    """

    def run[R, *Ts](
        self,
        target: Callable[[*Ts], R],
        /,
        *args: *Ts,
        timeout: float,
        memory_limit: int | None = None,
        cpu_limit: int | None = None,
    ) -> R:
        """Call ``target(*args)`` in isolation and return its result.

        Args:
            target: The module-level callable to run.
            *args: Its positional arguments.
            timeout: Seconds the call may take, wall clock, start included; a positive, finite number.
            memory_limit: Bytes of memory the call may use, or ``None`` for no limit; a positive integer.
            cpu_limit: Seconds of CPU time the call may spend, or ``None`` for no limit; a positive integer. Set
                ``timeout`` above it, so work that keeps the CPU busy reaches this limit first and only a stall
                reaches the wall-clock deadline.

        Returns:
            What ``target`` returned.

        Raises:
            IsolationTimeoutError: When the call ran past ``timeout``.
            IsolationCpuLimitError: When the call spent more than ``cpu_limit`` of CPU time.
            IsolationMemoryError: When the call ran out of memory.
            IsolationCrashedError: When the call ended without a result or an exception it could deliver.
            ValueError: When ``timeout``, ``memory_limit`` or ``cpu_limit`` is out of range.
            TypeError: When an argument cannot be pickled. A ``target`` that cannot be pickled by name raises what
                ``pickle`` raises for it: ``pickle.PicklingError`` for a lambda, and for a nested function too
                from Python 3.14 (``AttributeError`` before).
        """
