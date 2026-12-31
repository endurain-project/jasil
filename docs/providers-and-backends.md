# Providers & backends

A **provider** is a protocol your domain code depends on. A **backend** is a
concrete implementation of one. The composition root
(`jasil.container.build_platform`) is the only place that decides which backend
serves which provider, so everything else stays swappable.

```
domain code  ──depends on──▶  jasil.providers  ◀──implements──  jasil.backends
                                                                      ▲
                                                          selected by │
                                                       jasil.container┘
```

This is enforced, not merely intended: import contracts fail the build if
`jasil.providers` ever imports a backend, or if anything outside the composition
root selects one. That invariant is what keeps `import jasil` from dragging in
`redis` or `boto3`.

## StateProvider

Ephemeral keyed state: counters, TTL flags, small blobs.

| Backend | URI | Notes |
|---|---|---|
| `MemoryState` | `memory://` | Process-local dict with per-key TTL. Not shared across workers. |
| `RedisState` | `redis://`, `rediss://`, `unix://` | Shared across workers and replicas. |

```python
platform.state.set("session:abc", b"payload", ttl_seconds=3600)
platform.state.get("session:abc")  # b"payload" | None
platform.state.incr("rate:1.2.3.4", ttl_seconds=60)
```

Beyond plain key/value access it exposes the primitives whose correctness would
otherwise depend on the backend:

- **`set_if_absent(key, value, ttl_seconds=None)`** — atomic claim. Returns `True` for
  exactly one caller.
- **`get_and_delete(key)`** — atomic read-and-consume, for single-use tokens.
- **`delete_if_equals(key, expected)`** and **`expire_if_equals(key, expected, ttl_seconds)`**
  — free or renew a claim only while it still holds the value you stored, so a
  holder whose claim expired and was taken by someone else leaves the new claim
  alone. Each returns whether it acted. Under the lock in memory, one Lua script on
  Redis. They compare values, not acquisitions, so store a value unique to each
  acquisition (a fresh job id or random token): a holder that stored the same
  bytes as the next one would free or renew that one's claim.
- **`iter_keys(prefix)`** — the live keys under a literal prefix. An empty prefix
  matches every key, on Redis every key in the database, so name one.
- **`record_tiered_failure(counter_key, gate_key, tiers, counter_ttl_seconds)`**
  — an atomic escalating gate over any repeated event (failed attempts, abusive
  requests, repeated errors; what they are is yours). Each call counts one
  occurrence, and when the count reaches a tier's threshold the gate closes for
  that tier's seconds. Under a lock in memory, as a Lua script on Redis. While
  the gate is closed a call gets the count back *without* incrementing, so
  hammering cannot push the count into the next tier and extend its own penalty.

### Rate gates

`reserve_slot(key, interval_seconds, *, max_wait_seconds)` admits one caller per
interval, across every process sharing the state. Each call takes the next free
slot: now, or one interval after the last slot reserved, whichever is later. When
that slot is no more than `max_wait_seconds` away the call reserves it and returns
a `SlotReservation(reserved=True, wait_seconds=...)`. The caller waits that long
before it acts, or acts at once on `0.0`. Otherwise the call reserves nothing and
returns `reserved=False` with the wait until the next free slot.

```python
from jasil import SlotReservation

slot = platform.state.reserve_slot("upstream:gate", 0.5, max_wait_seconds=5)
if slot.reserved:
    platform.clock.sleep(slot.wait_seconds)
    call_the_upstream()
```

- Concurrent callers get distinct slots one interval apart; none shares one.
- `interval_seconds` is positive, finite and at most a day, precise to the
  microsecond (`0.01` for 100 a second). `max_wait_seconds` is zero or more and
  finite.
- Every caller reads one clock: the process's monotonic clock in memory, and the
  server's `TIME` on Redis, inside the one Lua script. Replicas whose own clocks
  disagree still share one gate.
- The gate is a plain value holding the last slot in whole microseconds. It
  expires one interval after that slot, so an idle gate leaves nothing behind. It
  raises `ValueError` on an index key, or a plain value that is not an integer.
- Each call is O(1): under the lock in memory, one Lua script on Redis.

`reserve_send(key, interval_seconds, *, max_wait_seconds, booking=None)` is the
same gate for a caller that sends once it is through, and may defer rather than
wait. It shares the slot pointer `reserve_slot` keeps, and also records the
instant it last cleared a send, so no two sends it clears are closer than the
interval.

- **No booking held.** The call takes the next free slot. The send goes at the
  later of that slot and one interval after the last send. When that is within
  `max_wait_seconds` the call returns `reserved=True` with the wait.
  - Otherwise, with `booking` named, it books that slot under the name and
    returns `reserved=False` with the wait until then.
  - Without `booking` it writes nothing.
- **A booking held** under that name, from an earlier call:
  - A slot more than `max_wait_seconds` away returns `reserved=False` with the
    wait until it, and books nothing more.
  - A slot due within the wait clears the send and uses the booking up. The send
    waits at most one interval past the slot, or past now when the caller is
    late.
  - A caller back late at the same moment as others, which would wait longer,
    keeps its booking and gets `reserved=False` with when to try again.
- **Booking lifetime.** A booking lasts until a tenth of its wait plus 10 minutes
  after its slot. Once it expires the slot is lost, and the next call with that
  name books afresh.
- **Naming.** `booking` is a non-empty string of at most 200 characters, such as
  a durable job's id. Use one name per caller that will come back.
- **Order.** Bookings and immediate sends share one queue, first come first served.
  A backlog that books far ahead also delays a caller that cannot defer.

```python
from datetime import timedelta

from jasil.jobs import DeferJob

slot = platform.state.reserve_send("upstream:gate", 1.0, max_wait_seconds=0, booking=event.event_id)
if not slot.reserved:
    raise DeferJob(platform.clock.now() + timedelta(seconds=slot.wait_seconds))
platform.clock.sleep(slot.wait_seconds)  # at most one interval
call_the_upstream()
```

The last send and the bookings sit under the reserved prefix `jasil:state:gate:`, so
`iter_keys` over the gate's own prefix sees only the gate. Each call is O(1): under
the lock in memory, one Lua script on Redis, on the same single clock as
`reserve_slot`.

The geocoding and weather rate limits are two of these gates; see
[GeocodingProvider](#geocodingprovider).

### Ordered indexes

An index is a key holding members ordered by score, each member with its own
expiry. One index per owner answers "this owner's entries, newest first, page by
page" at the cost of that index alone, where `iter_keys` walks every key on the
server.

```python
state = platform.state
state.index_add("jobs:owner:42", str(job_id), created_at.timestamp(), ttl_seconds=3600)
page = state.index_range("jobs:owner:42", limit=20)  # [(member, score), ...]
member, score = page[-1]
next_page = state.index_range("jobs:owner:42", limit=20, before=(score, member))
state.index_remove("jobs:owner:42", str(job_id))
```

- **`index_add(key, member, score, ttl_seconds)`** inserts a member or replaces
  its score. The member expires `ttl_seconds` after the call, and adding it again
  restarts that. The score must be finite.
- **`index_remove(key, member)`** removes a member; an absent index or member is
  not an error.
- **`index_range(key, *, limit, before=None)`** returns up to `limit` live
  members, highest score first and, at equal scores, member descending, so the
  order is total. `before` is an exclusive `(score, member)` keyset cursor; it
  pages through ties without skipping or repeating a member, and need not name a
  member still in the index. Build it from the score `index_range` returned, or
  from the same `float` you added: scores round-trip exactly.

An expired member is never listed, whether or not it has been cleaned up yet.
Every call drops the expired members of the index it touches, and the index key
expires with its longest-lived member, so an owner nobody writes to any more
leaves nothing behind. Each call is atomic: under the lock in memory, one Lua
script on Redis.

| Call | Memory | Redis |
|---|---|---|
| `index_add`, `index_remove` | O(n) in the index | O(log n + e) |
| `index_range` | O(n) in the index | O(log n + limit + t + e) |

Here n is the size of that one index, e the expired members the call drops (each
is dropped once) and t the members tied at the cursor's score. No call depends on
the rest of the keyspace.

A key holds either a plain value or an index. `iter_keys`, `delete` and
`delete_prefix` treat an index key like any other key, and count it once.
`set` replaces an index with a plain value and `set_if_absent` finds an index
key taken. The other plain-value operations raise `ValueError` on an index key,
and the index operations raise it on a plain key, on both backends.

On Redis an index is two sorted sets: the scores under the index key, and the
member deadlines under `jasil:state:index-expiry:` followed by the index key.
That prefix is reserved for JASIL; keep your own keys out of it. Because the
deadlines sit outside your prefix, `iter_keys` and `delete_prefix` over your
prefix see only the index key, as in memory. `delete_prefix` refuses, on both
backends, a prefix that would reach the deadlines: one that starts the reserved
prefix (`"jasil:"`) or lies inside it. Deleting them would leave their indexes
with members that never expire on their own. Deadlines left behind when you
`delete` an index expire with it, and the next index call on that key discards
them. Deadlines are set from the calling process's clock, as
`record_tiered_failure` is, so keep the replicas' clocks synchronised.

!!! note "One conformance suite, both backends"
    The two backends are held to a single shared test suite, because a
    behavioural difference between them is a bug that only appears after you
    switch profile — the worst time to find it.

A Redis outage surfaces as `StateBackendUnavailableError`, never as a redis-py
exception, so domain code catching it needs no knowledge of the backend. The
memory backend never raises it.

Both backends refuse the same arguments with `ValueError`: a `ttl_seconds` of
zero or less (pass `None` for no expiry), an empty `delete_prefix` prefix (on
Redis it would match every key in the database) or one that overlaps the reserved
index namespace, an index score or cursor score
that is not finite, an `index_range` limit below 1, a `reserve_slot` interval or
wait bound out of range, and an operation the stored
value does not support, such as `incr` of a non-integer, an index operation on a
plain key or, on Redis, a key that holds another type. Counters are signed 64-bit integers on both: an `incr` or
`record_tiered_failure` whose stored value, amount or result falls outside that
range raises `ValueError` and leaves the counter unchanged.

## StorageProvider

Object storage addressed by a key within a named *area*. The whole-object API is
kept for small blobs, while the streaming API handles packages and other objects
that must not be materialized in memory.

`StorageProvider` is the complete capability installed on `Platform.storage`,
so every URI-selected backend implements the same behavior. Domain services and
small test doubles can depend on only the slice they use:

| Protocol | Responsibility |
|---|---|
| `StorageObjects` | Whole-object persistence, metadata, deletion, and enumeration. |
| `StorageStreams` | Bounded-memory reads and writes. |
| `StorageDelivery` | Framework-neutral serving plans and URLs. |
| `StorageManagement` | Copying, subtree deletion, and readiness. |
| `ResumableUploads` | Durable multipart upload sessions and cleanup. |

| Backend | URI | Notes |
|---|---|---|
| `LocalStorage` | `local://`, `local://<path>` | Logical objects in a private versioned filesystem layout. |
| `S3Storage` | `s3://<bucket>` | Key prefix per area. Requires the `s3` extra. |
| `NullStorage` | `none://` | Storage disabled: every method raises `StorageBackendUnavailableError`. |

`s3://<bucket>[/prefix]` takes two optional query parameters: `region`, and
`endpoint_url` for an S3-compatible store (MinIO, R2, Ceph). `endpoint_url` must be
`https://`, or `http://` to a host that resolves only to private addresses:
request signatures, objects and presigned URLs cross that connection. When the
URI gives none, an endpoint boto3 takes from `AWS_ENDPOINT_URL`,
`AWS_ENDPOINT_URL_S3` or the AWS config file is held to the same rule. The host
is checked once, when the backend is built, and not again for each request. The client
waits at most 10 seconds to connect and 60 seconds for each read.

```python
platform.storage.save("avatars", "42.webp", data)
platform.storage.get("avatars", "42.webp")  # bytes | None
platform.storage.url("avatars", "42.webp")
platform.storage.list_keys("avatars", prefix="42-")
platform.storage.stat("avatars", "42.webp")
platform.storage.copy("avatars", "42.webp", "archive", "42.webp")
platform.storage.delete_prefix("packages", "release/42")

with source.open("rb") as stream:
    stored = platform.storage.save_stream(
        "packages",
        "release.zip",
        stream,
        max_bytes=20 * 1024**3,
        content_type="application/zip",
    )

with platform.storage.open_stream("packages", "release.zip", offset=1024, length=4096) as stream:
    chunk = stream.read()

session = platform.storage.begin_upload(
    "packages",
    "release.zip",
    max_bytes=20 * 1024**3,
    content_type="application/zip",
)
parts = [
    platform.storage.upload_part(session, 1, first_stream, size=first_size),
    platform.storage.upload_part(session, 2, final_stream, size=final_size),
]
stored = platform.storage.complete_upload(session, parts)
```

An area is one domain-owned namespace component; hierarchy belongs in the key.
This keeps `(area, key)` boundaries unambiguous on every backend. Store only the
key in your database. `url` is computed at serialization time, so migrating
local to S3 needs no data migration.

The logical namespace permits both an object and its descendants, such as
`release/1` and `release/1/archive.bin`. S3 supports that directly. Local
storage maps each logical object to a leaf file under
`.jasil-objects/v1` using a fixed-depth SHA-256 address plus verified area and
key sidecars. This avoids file/directory, path-length, case-folding,
Unicode-normalization, and private-marker collisions; a digest collision or
tampered sidecar is rejected rather than aliased. The physical path is private
and may change in a future major layout version; use `serve()` or `url()` rather
than constructing it.

For local installs that need ordinary files, opt selected areas into the plain
layout with `StorageSettings(local_plain_areas=frozenset({"activity_files"}))`.
Those objects live at `{data_dir}/{area}/{key}`; all other areas continue to use
the private layout. The setting is ignored by S3. In a plain area, a key and one
of its descendants (for example, `a` and `a/b`) cannot both be stored because a
filesystem path cannot be both a file and a directory. Nor can two keys that the
filesystem stores under one name: on one that folds letter case or Unicode
normalization (macOS, Windows), `alice/Report.pdf` and `ALICE/report.PDF`. The
conflicting write raises `StorageKeyConflictError`. A key is matched against the
names on disk exactly, so a read of the other spelling finds nothing, `delete()`
leaves the existing object alone, and `url()` raises `StorageKeyConflictError`
rather than return a path the web server would answer with the existing file.
A plain area publishes each new object with a hard link, so that of two simultaneous first
writes of such keys exactly one wins; the filesystem must support hard links, or writes to the
area fail with `StorageBackendUnavailableError`.
These are the only differences in key namespace semantics between a plain local
area and S3; non-conflicting keys keep the same provider API and behavior.

Plain-area reads and listings also find objects still in the private hashed
layout. A plain copy takes precedence when both exist; `serve()` and `url()` use
the existing copy until an overwrite writes to the plain path, then the hashed
copy is removed. `delete()` removes both copies. Plain writes use atomic
replacement and stage under the private upload namespace when it is on the same
filesystem; internal temporary filenames are reserved and excluded from listings.
Plain writes do not create identity sidecars. Because the area is explicitly
opted in, regular files placed under its directory are included in storage
listings. Path traversal and symlinks remain rejected.

While hashed-layout objects remain in a plain area, each write scans that opaque
area to detect descendant-key conflicts; hashed paths cannot be queried by key
prefix. Write latency therefore grows with the number of unmigrated objects.
Overwrite those objects into the plain layout before relying on write latency in
a large area.

Unlike the private layout, plain paths inherit the host filesystem's path-length
limit. Matching a key exactly lists each directory along its path on every
operation, so latency grows with the number of entries in those directories.

Outside the selected plain areas, `{data_dir}/{area}` is never consulted, so no other
file under `data_dir` can be served as an object.

### Streaming contract

- `save_stream` reads `source` once and never seeks it. Both backends enforce
    `max_bytes` while reading. On a breach they raise `StorageSizeLimitError`, and
    no partial new object is visible: local disk removes its temporary file and S3
    calls `AbortMultipartUpload`. The previous object, if any, stays in place.
- On S3, `save_stream` stores at most 78.125 GiB: it uploads in parts of 8 MiB, and
    S3 accepts 10,000 of them. A longer stream fails only once that much has been
    uploaded, with a `StorageBackendUnavailableError` whose `transient` is False, and
    leaves no partial object. Use a [resumable upload](#resumable-upload-contract)
    for a larger object, since its parts may be up to 5 GiB each.
- Every local write (`save`, `save_stream`, an upload part, `complete_upload`)
    goes to a temporary file that is flushed to disk before an atomic rename
    publishes it, and the directory holding the new name is synced after, so a
    write that returned survives a crash. A crash in the middle of a write or a
    delete can leave a temporary file or directory under `.jasil-upload-sessions`;
    it is never listed or served, and
    [`cleanup_uploads`](#resumable-upload-contract) removes it. If `data_dir` spans
    several filesystems, a file bound for another one is staged beside the object
    instead, and a leftover there stays.
- `open_stream` returns a read-once, non-seekable binary stream on **both**
    backends. Always close it, normally with `with`. A missing object raises
    `FileNotFoundError`; it never becomes an empty stream.
- `offset` and `length` select a range before the stream is returned. This is the
    primitive a host uses for HTTP range responses without assuming the stream can
    seek. A zero `length`, or an offset beyond the end, yields an empty stream for
    an object that exists. Negative values raise `ValueError`.

S3 uses multipart upload rather than `upload_fileobj`. This is deliberate: the
latter cannot provide the same mid-stream limit guarantee for an unknown-length,
non-seekable source. There is no local/S3 divergence in `max_bytes` behavior.

### Resumable upload contract

`begin_upload` creates durable staging state and returns an `UploadSession` with
an opaque `session_id`. Persist that value as trusted server-side state when an
upload spans requests.
Do not let an untrusted client construct or alter its target, total limit, or
part constraints. A session can be resumed by another process configured with
the same local root or S3 bucket and prefix. It is not portable across backend
changes or different storage configurations.

The returned session reports JASIL's built-in portability limits. They use the
common denominator supported by local and S3-compatible storage so application
code never branches by backend:

- Part numbers are integers from 1 through 10,000. Parts may be uploaded out of
    order or concurrently, and uploading the same number again atomically
    replaces that part. Wait for every part call to finish before completion or
    cleanup.
- A part is at most 5 GiB. At completion, every part except the final one must
    be at least 5 MiB. The final part may be smaller or empty.
- `upload_part(session, part_number, source, size=...)` reads a non-seekable
    binary source once. `size` is required and must exactly match the source: a
    short or longer source raises `ValueError` and leaves the session available
    for a replacement upload. The caller owns and closes the source. A failed
    attempt may have consumed it, so retry with a newly opened source and the
    same session and part number. Local storage writes the part straight to its
    staging file. S3 stages it first, in memory up to 8 MiB and in a temporary
    file (under `TMPDIR`) beyond that, so the client can checksum it and resend
    it after a transient failure: allow temporary disk for the largest part in
    flight.
- `PartRef` records the part number, actual byte size, and an opaque
    `validator`. The validator may internally be a digest, an S3 ETag, or
    another backend token; callers compare or persist it but never interpret
    it. Pass the current reference for every uploaded part to
    `complete_upload`, exactly once and in ascending part-number order. A
    replaced part invalidates its old reference.
- `max_bytes` is checked against the currently visible staged parts before each
    part upload and authoritatively against the complete part set. Parallel calls
    can temporarily stage more than the limit when they race on the same observed
    set, but completion refuses the aggregate. A breach raises
    `StorageSizeLimitError` without changing the destination object.

An active upload is not an object: `exists`, `stat`, `list_keys`, and
`iter_objects` do not expose it. `complete_upload` validates every reference,
assembles the object atomically, returns its byte count, and consumes the
session. The previous destination remains visible until that commit. Local
storage uses durable manifests and atomic part files under the reserved
`.jasil-upload-sessions` directory. S3 stores private session manifests under
the same reserved namespace and maps their opaque IDs to native multipart upload
IDs. Both backends reserve that area name so switching backends cannot expose
session state as ordinary objects. `.jasil-objects` is also reserved for the
local physical layout, and so is every other area whose name starts with
`.jasil-`, in any letter case (a case-insensitive filesystem would otherwise
reach the reserved directories under another spelling).

`upload_part` and `complete_upload` raise `StorageUploadSessionError` for an
unknown, cleaned, completed, mismatched, or foreign session and for a stale part
reference. `abort_upload` is idempotent, including after completion or cleanup.
`complete_upload` is terminal but not retry-idempotent: if its response is lost,
inspect the destination with `stat` before deciding how the host should recover.

Sessions do not expire automatically. Call
`cleanup_uploads(older_than_epoch=cutoff)` from host-owned maintenance to abort
uploads initiated before an epoch cutoff; it returns the number removed. On local
storage it also removes the temporary files that a crash left behind, whichever
method was writing, so call it even if you never use resumable uploads. The
cutoff is based on initiation time, not the last uploaded part, so choose a
window longer than any valid upload. Local storage takes the initiation time
from the platform clock; S3 takes it from the manifest's `LastModified`, which
the S3 server sets. Cleanup attempts every eligible session
before reporting a provider-neutral backend failure; retry the pass after the
backend recovers. S3 cleanup covers every multipart upload
registered by a JASIL session manifest and leaves `save_stream`, managed copy,
and independently initiated multipart work untouched. If the process dies in
the narrow interval after S3 creates a native multipart upload but before its
manifest is stored, only the bucket's incomplete-multipart lifecycle policy can
remove that unregistered upload. Configure that policy as a final safety net.

### Serving plans and metadata

`serve(area, key, ...)` tells a host how the selected backend can serve an
object efficiently without importing Starlette, FastAPI, or another web
framework:

- `ServeFile(path)` is returned by local storage. The absolute path can be
    passed to a framework file response, used with `sendfile`, or mapped to an
    internal `X-Accel-Redirect` or `X-Sendfile` target. It remains the object's
    local address while that object exists, but it is not a snapshot: deleting or
    replacing the object after plan creation changes what a later open sees. Do
    not expose the raw filesystem path as a public URL.
- `ServeRedirect(url)` is returned by S3. The URL is presigned with the requested
    expiry, download disposition, and response content type, so object bytes do
    not pass through the application process.
- `ServeStream(stream)` is the complete-contract fallback for a custom backend
    that can do neither. The host owns and must close the read-once stream.

Both built-in backends verify existence before returning a plan, so a missing
object raises `FileNotFoundError`. S3 performs a `HeadObject` before signing its
redirect. As with any path or URL handed to another component, deletion can
still race with the eventual response.

!!! danger "`ServeFile` controls belong to the host"
        Local storage cannot enforce `expires_in`, `download_as`, or `content_type`.
        Apply the filename and media type when constructing the framework response,
        and enforce authorization before serving the path. `serve()` and `url()`
        share the same one-warning-per-backend behavior when a caller requests a
        control that local storage cannot honour.

`stat(area, key)` returns `ObjectStat(size, modified_epoch, content_type, etag)`
without reading object content, or `None` when the object is absent. Size and
modification time are available on both backends and agree with `save_stream`
and `iter_objects`. S3 also returns its stored content type and ETag. Portable
local filesystems expose neither, so both fields are `None` locally even when
`save` received a content type. JASIL does not create hidden metadata sidecars
or depend on non-portable filesystem extended attributes. Treat an ETag as an
opaque backend validator, not necessarily a content digest.

### Object management

`copy(src_area, src_key, dst_area, dst_key)` overwrites the destination while
leaving the source intact. Local storage copies through the same atomic
temporary-file path as `save_stream`. S3 uses boto3's managed server-side copy,
which automatically switches to multipart copy for large objects; bytes never
round-trip through the application process.

`delete_prefix(area, prefix)` requires a non-empty key root and returns the
number of objects removed. Its matching is deliberately hierarchical rather
than lexical: it removes the exact key and slash-delimited descendants, so
`delete_prefix("packages", "pkg/1")` never removes `pkg/10` or `pkg/1-old`.
S3 deletes in batches of at most 1,000 objects. Local storage removes the
matching subtree, and both `delete` and `delete_prefix` prune directories they
leave empty without removing the configured storage root.

### Reconciliation and readiness

`list_keys` remains the convenient materialized, sorted listing for small
namespaces. `iter_objects(area, prefix)` is the reconciliation path: it lazily
yields `(key, modified_epoch)` without collecting the namespace first. The epoch
comes from `st_mtime` locally and S3 `LastModified`; use it as an age guard before
deleting an object that has no database row.

`check_writable()` performs a write-and-delete probe. S3 uses a unique private
probe key. Local storage requires the configured root to exist, then creates a
temporary file inside it; it deliberately does not recreate a missing root, so a
missing volume path is not reported ready. Failures raise
`StorageBackendUnavailableError`.

With `storage_uri="none://"` storage is disabled and every method raises
`StorageBackendUnavailableError`, `check_writable` included, so a readiness probe built on it fails. `storage_uri`
does not affect `audit.external_sink_uri`: the S3 audit sink builds its own client.

This probe lives on `StorageProvider`, not on `Platform.health()`. The operation
being promised is specifically "this object store can persist and remove a
blob". A platform-wide readiness result would need host policy about which
capabilities are required and whether degraded events or state should fail the
process. Adding speculative methods to every provider would define none of that.
A host can aggregate `check_writable()` with future capability-specific probes
without changing this contract.

S3 client failures and local filesystem failures surface as
`StorageBackendUnavailableError`, never as botocore or backend-specific
exceptions. `StorageSizeLimitError` is reserved for `max_bytes` breaches.

The error's `transient` attribute tells an outage from a refusal. It is True when
the backend could not be reached, timed out, failed or was overloaded, so the same
call should succeed once it recovers: on S3 a connection failure, a timeout, a 5xx,
408 or 429 answer, a throttling or retry-later code, or a conflict with a concurrent
request (`ConditionalRequestConflict`, `OperationAborted`). It is False when the backend
refused the call: on S3 any other 4xx (`AccessDenied`, `NoSuchBucket`,
`InvalidAccessKeyId`, `SignatureDoesNotMatch`), missing credentials or region, or a
malformed 2xx body; locally a tampered identity file; and always for disabled
storage. A local filesystem error is transient. A backend you supply that raises
the error without `transient=False` reports an outage.

`jasil.providers.is_storage_unavailable(error)` reads it through the exception
chain, so it also answers for an error of your own raised `from` a storage one. The
first `StorageBackendUnavailableError` in the chain decides, so a refusal raised
while handling an earlier outage is still a refusal:

```python
import jasil.providers as jasil_providers

try:
    delete_user_files(user_id)
except Exception as error:
    if not jasil_providers.is_storage_unavailable(error):
        raise  # a refusal or a bug: fail loudly
    respond_service_unavailable()
```

Durable jobs use it to [defer a job through a storage outage](durable-jobs.md#storage-and-database-outages)
instead of spending its attempts. Which failures each built-in backend reports as
transient may change in a minor release.

!!! warning "Traversal and aliases are rejected"
    Area, key, source, destination, and deletion-prefix values are validated
    before backend I/O. Addresses must be canonical slash-delimited paths: an
    absolute path, a `.` or `..` component, a repeated or trailing separator,
    or any backslash raises `ValueError`, and so does a control character, U+FFFE or
    U+FFFF (which XML 1.0 cannot carry), or a value over 1024 bytes in UTF-8,
    S3's key limit (on S3 the bucket prefix and area count toward it too). Dots inside a component, such as
    `.metadata.json`, remain valid. Keys are expected to be server-generated,
    but a stray value must never escape or alias another address. Local storage
    also rejects object addresses that traverse symbolic links and omits symlink
    aliases from listings, preserving area and subtree boundaries if the storage
    tree is modified outside JASIL.

!!! danger "URL controls are honoured by S3 only"
    In addition to the plain-area key/descendant limitation above, this is a
    delivery-contract difference between the backends. `s3://` returns a
    presigned URL (Signature Version 4) that honours `expires_in`, `download_as`,
    and `content_type`; `expires_in` must be between 1 second and 7 days, the
    longest a Signature Version 4 URL can live, or `url` raises `ValueError`.
    `download_as` pins an `attachment` content disposition, so an untrusted
    object is downloaded rather than rendered inline. `local://` returns a plain
    path for **your** web server to serve and cannot enforce any of those controls
    — JASIL does not run that server and holds no key to sign with.

    So `url(area, key, expires_in=60)` is a one-minute link on S3 and a forever
    link on local disk; `download_as` and `content_type` are likewise host policy
    on local disk. Do not rely on these controls unless you know the deployment
    uses object storage. The local backend logs one warning per instance the
    first time it is given a control it cannot honour.

## EventBusProvider

| Backend | URI | Notes |
|---|---|---|
| `InProcessEventBus` | `memory://` | Synchronous. `publish` runs subscribers inline. |
| `RedisStreamEventBus` | `redis://`, `rediss://`, `unix://` | Redis Streams with a consumer group. |
| `NullEventBus` | `none://` | Event bus disabled: `publish` drops the event, `subscribe` raises `CapabilityDisabledError`. |

With `events_uri="none://"` the bus is disabled. Best-effort publishes are dropped (logged at debug) and
`subscribe` raises `CapabilityDisabledError`, since a best-effort subscriber would never run. Durable delivery through
the outbox is unaffected, and an injected event recorder records nothing for the dropped events.

In-process dispatch is a direct function call. Every handler of the event runs
even when one raises; the bus logs the failure (several together as an
`ExceptionGroup`) and `publish` returns normally. Under Redis Streams, replicas
form one consumer group, giving competing-consumer semantics: each derived
computation runs once per event across the cluster, while in-process fan-out to
every handler of an event type happens on whichever replica claims the entry.

Redis delivery is best-effort, at most once per event. Every handler runs, as the
system under the event's correlation id and audit context (the same scopes a
[durable handler](durable-jobs.md#the-context-a-handler-runs-in) gets), even
when one raises, the failure is logged and recorded in the event log, and the
entry is acked either way: the consumer reads with `XREADGROUP ... >`, which
only returns entries no one has claimed, so an entry left pending would never be
processed and would only grow the pending-entries list. An entry claimed by a
consumer that then crashed stays pending. If Redis loses the consumer group (a
restart without persistence, or a flush), the consumer creates it again and
reads the stream from its start.

!!! warning "A failed handler is not retried"
    Nothing redelivers an event a handler failed on, and the stream is capped at
    roughly 10 000 entries, so a consumer that is down for long enough also
    misses the oldest ones. This is why [`best_effort`](events-and-outbox.md)
    swallows handler exceptions. If losing an event matters, enable
    [durable jobs](durable-jobs.md): publishing then routes through the
    transactional outbox and `jasil_processing_jobs`, which have the retry,
    backoff and dead-letter path this bus deliberately does not.

## LockProvider

| Backend | URI | Notes |
|---|---|---|
| `NoopLock` | `noop://` | Always acquires. Correct for one process. |
| `PgAdvisoryLock` | `postgres-advisory://` | Session-level advisory locks on the host's PostgreSQL database. |
| `MySQLNamedLock` | `mysql-named://` | Named locks (`GET_LOCK`) on the host's MySQL or MariaDB server. |

```python
with platform.lock.try_acquire("nightly-backfill") as acquired:
    if acquired:
        run_backfill()
```

`try_acquire` is non-blocking — it yields `False` rather than waiting, so a
replica that loses the race simply skips the work. The two database backends need no
infrastructure beyond the database you already have. Each works only on its own
database: `build_platform` raises `ValueError` when the engine behind
`configure_sessionmaker` is on another one.

- On PostgreSQL the lock name is hashed to a signed 64-bit key, because
  `pg_advisory_lock` keys are `bigint`.
- On MySQL and MariaDB it is hashed together with the database's name, because lock
  names there are server-wide and at most 64 characters. Two databases on one server
  do not share locks.

The lock is held on a connection in autocommit mode, so no transaction sits open (and
idle) while the guarded work runs, and PostgreSQL's `idle_in_transaction_session_timeout`
cannot end the session and release the lock underneath it. That connection sends nothing
until the work is done, so on MySQL and MariaDB keep `wait_timeout` (8 hours by default)
above the longest guarded work. It comes from your
engine's pool and stays checked out for the whole body, so a pool that is
exhausted makes `try_acquire` wait for `pool_timeout` and then raise instead of
yielding `False`, and a body that opens sessions from the same engine competes
with the lock for a slot. Size the pool for one extra connection per lock held.

The lock lasts as long as that connection. If the connection drops while the
guarded work runs (a database restart, a failover, a network cut), the server
releases the lock and another replica may start the same work. The body is not
interrupted: JASIL sees the loss only when it releases the lock, and logs it at
`ERROR`. Make the guarded work idempotent, as you would for any scheduled job.

MySQL and MariaDB do not replicate named locks. Where replicas may write to different
servers (Galera, multi-primary Group Replication), each server grants the lock on its
own; send every replica's JASIL connections to one server.

## ClockProvider

`SystemClock` returns timezone-aware UTC from `now()` and `time.monotonic()` from `monotonic()`, and blocks in
`time.sleep` for `sleep(seconds)`. A host that supplies its own clock implements all three. The clock exists so time
can be injected in tests without patching `datetime` or `time` globally. The modules that stamp or compare rows take
"now" from the platform, and so does every in-process backend `build_platform` builds:

- `memory://` state, for key and index expiry, the `reserve_slot` and `reserve_send` gates, and the lockout deadline
  of `record_tiered_failure`;
- local storage, for the initiation time of a resumable upload session;
- the HTTP geocoder and the weather backend, for the wait before their turn, and which UTC day a weather
  request counts against;
- a mail, geocoding or weather source, for the retry of settings that could not be verified.

`jasil.testing.FixedClock` advances instead of blocking in `sleep`, so a test moves through all of these with
`advance`.

`RedisState` does not take the clock. It sends the deadlines of its indexes and of the `record_tiered_failure`
lockout from the process clock (`time.time()`), and its rate gates read the server's clock (`TIME`). fakeredis
expires keys and answers `TIME` from `time.time()`, so a test of Redis timing patches `time.time`.

## GeocodingProvider

| Backend | Notes |
|---|---|
| `NullGeocoding` | Resolves nothing. Selected when geocoding is unconfigured or misconfigured. |
| `HttpGeocoding` | Any server that speaks the Nominatim, Photon or Pelias API, chosen by the `geocoding.uri` scheme: `nominatim://`, `photon://` or `pelias://`, each with a `+http` form (`photon+http://`) for a cleartext instance on a private network. Requires the `geocoding` extra; without it geocoding is disabled, logged. |

`reverse(latitude, longitude)` returns a `GeocodedPlace` or `None`. Its fields are
administrative levels, filled the same way whichever service answered:
`locality` (the city, town, village or hamlet), `sublocality` (district, suburb),
`region` (state or province), `country`, `country_code` (ISO 3166-1 alpha-2) and
`display_name` (where the service supplies one). Map them onto your own
vocabulary in your own code.

### Servers that need a key or a path

The scheme says which API the server speaks. The host, the path before `/reverse` and the
credential are configuration, so a hosted service needs no backend of its own:

```python
from jasil.settings import GeocodingCredential, GeocodingSettings

# ChibiGeo: the Photon API under a path, with the key in a header.
chibigeo = GeocodingSettings(
    uri="photon://app.chibigeo.com/v1/photon",
    credential=GeocodingCredential(placement="header", name="X-Api-Key", value=api_key),
)

# geocode.maps.co: the Nominatim API, with a bearer token.
maps_co = GeocodingSettings(
    uri="nominatim://geocode.maps.co",
    credential=GeocodingCredential(placement="header", name="Authorization", value=f"Bearer {api_key}"),
)

# Geocode Earth: the Pelias API, which it serves under /v1, with the key in the query string.
geocode_earth = GeocodingSettings(
    uri="pelias://api.geocode.earth/v1",
    credential=GeocodingCredential(placement="query", name="api_key", value=api_key),
)
```

A Pelias server of your own also answers under `/v1`, so its URI ends in it too. The credential fields
and what is refused are in [Configuration](configuration.md#geocodingcredential).

A service that answers 403 when a quota runs out, as Geocode Earth does for its monthly one, looks the
same as one refusing the key: the lookup's answer is final and is not retried. Watch for `HTTP 403` in
the log.

### Lookups that say when to retry

`reverse` returns `None` for "nothing here" and for "the upstream failed" alike.
`lookup(latitude, longitude, *, max_wait_seconds)` tells them apart. It returns a
`GeocodingOutcome(place, retry_at)`:

- `place` set: the upstream answered with a place.
- both `None`: the answer is final. There is nothing at this coordinate, or the
  request is one a retry would not change.
- `retry_at` set (`place` is `None`): no final answer yet; ask again at
  `retry_at`, a timezone-aware UTC instant.

```python
from jasil.jobs import DeferJob

outcome = platform.geocoding.lookup(latitude, longitude, max_wait_seconds=5)
if outcome.retry_at is not None:
    raise DeferJob(outcome.retry_at, reason="geocoding not available yet")
save_place(outcome.place)  # None: nothing to resolve here
```

| What happened | `lookup` returns |
|---|---|
| A 2xx answer with a place | `place` |
| A 2xx answer with nothing usable, or one that cannot be read | final: both `None` |
| Another 4xx (400, 401, 403, 404, ...) or a 3xx (redirects are refused) | final: both `None`, logged |
| No request slot free within `max_wait_seconds` | `retry_at` = when the next slot frees, or the slot booked under `reservation_key`; nothing is sent |
| 429 or 503 | `retry_at` from `Retry-After` (seconds or an HTTP-date), clamped to 1 hour; 60 seconds when absent or unreadable |
| Another 5xx, a 408, a timeout, a refused or dropped connection, the 30-second deadline | `retry_at` 60 seconds ahead |
| The state is unreachable | `retry_at` 60 seconds ahead; nothing is sent |

`lookup` never raises for an upstream or state failure. A `max_wait_seconds` that
is negative or not finite raises `ValueError`, and so does a `reservation_key`
that is empty or longer than 200 characters. `reverse` is `lookup` with a
60-second wait bound, returning its `place`. `NullGeocoding.lookup` always returns
a final `GeocodingOutcome(None, None)`.

### One rate limit for the whole deployment

`geocoding.rate_limit` is enforced by a [rate gate](#rate-gates) in the platform's
state, under `jasil:geocoding:gate:{service}:{host}`, where host is the upstream's
`host[:port]`, lower-cased, without the path. Every backend for the same upstream on the same state
shares one budget:

- With Redis state, every process on that Redis, API replicas and workers alike,
  sends at most `rate_limit` requests a second in total.
- With `memory://` state it is shared within the process, which is the only
  process a `memory://` deployment has.
- A settings reload builds a new backend on the same gate, so it keeps the budget.

Each lookup costs one `index_range` of the back-off and, with a rate limit, one
[`reserve_send`](#rate-gates) before it sends. A request that waits for its slot
sleeps in the calling thread, through the platform clock's `sleep`.

### Booking a turn instead of sleeping

A durable job that would otherwise sleep for its turn can pass
`reservation_key`, a name it keeps across retries such as its job's id, and
`max_wait_seconds=0`:

```python
from jasil.jobs import DeferJob

outcome = platform.geocoding.lookup(latitude, longitude, max_wait_seconds=0, reservation_key=event.event_id)
if outcome.retry_at is not None:
    raise DeferJob(outcome.retry_at, reason="geocoding turn booked")
save_place(outcome.place)
```

When no turn is free, the lookup books the next one under that key and returns it
as `retry_at`. Called again with the same key, it runs at that turn, or waits at
most one rate-limit interval for it if others came back at the same moment.
A backlog of deferred lookups therefore holds no worker asleep, and each runs once
at a turn of its own, instead of every deferred lookup waking at the same instant
and deferring again. An upstream back-off still holds a booked lookup until it
ends.

Bookings and other lookups share one queue, first come first served. A large
booked backlog also delays a `reverse()` call, which gives up after 60 seconds.

A 429 or 503 holds back every backend on that gate, not only the one that got it.
Each back-off is a member of an [ordered index](#ordered-indexes) under
`jasil:geocoding:back-off:{service}:{host}`, scored by and expiring at its
`Retry-After` instant, so a shorter back-off recorded after a longer one never
cuts it short. Until the longest one ends, lookups return its `retry_at` without
sending, including a lookup that was already waiting for its slot when the
back-off arrived. An upstream that keeps being called after a 429 may ban the
client. Each lookup reads the back-off with one `index_range`, again after any
wait for its slot.

Geocoding never fails startup, and neither does [weather](#weatherprovider): an unsupported
scheme, an unusable credential, or a host that fails SSRF validation disables the
capability and logs why, rather than preventing the application from starting.
"Disabled" is an explicit backend so callers never branch on whether the
capability exists.

!!! danger "Outbound hosts are SSRF-checked"
    An operator-configured host is validated before the first request: every
    address it resolves to must be public unicast, and redirects are refused on
    every request so a permitted host cannot 3xx-pivot onto an internal target.
    See [Configuration](configuration.md#networksettings) for the allowlist
    escape hatch.

Geocoding settings can also come from a runtime source: see
[Runtime sources](configuration.md#runtime-sources). `Platform.geocoding` is then a
reloading provider that rebuilds when the settings change; it satisfies the same
protocol. When the source fails and nothing worked before, or the host could not
be resolved, `reverse` returns `None` and `lookup` returns a `retry_at` 30 seconds
ahead.

## WeatherProvider

The hourly weather at a point, past or forecast.

| Backend | Notes |
|---|---|
| `NullWeather` | Knows nothing. Selected when weather is unconfigured or misconfigured. |
| `HttpWeather` | Open-Meteo, hosted or your own, Visual Crossing or OpenWeather, chosen by the [`weather.uri`](configuration.md#weathersettings) scheme. Requires the `weather` extra; without it weather is disabled, logged. |

```python
from jasil.jobs import DeferJob

outcome = platform.weather.lookup(latitude, longitude, start, end, max_wait_seconds=0, reservation_key=event.event_id)
if outcome.retry_at is not None:
    raise DeferJob(outcome.retry_at, reason="weather not available yet")
save_weather(outcome.hours, credit=outcome.source)  # no hours: nothing available
```

`lookup` returns a `WeatherOutcome(hours, source, retry_at)`:

- `hours`: an `HourlyWeather` for every hour that overlaps the span, in order. `end` is exclusive, so 10:40 to
  11:20 is two hours and 10:00 to 11:00 is one. An hour the service has nothing for is left out.
- `source`: `"open-meteo"`, `"visual-crossing"` or `"openweather"`, the service that answered. Store it beside the
  weather: it says whom to credit, also after the settings change.
- `retry_at`: no final answer yet; ask again at this timezone-aware UTC instant. `hours` is then empty.

`max_wait_seconds` and `reservation_key` work as they do for [geocoding](#booking-a-turn-instead-of-sleeping). A
naive `start` or `end`, an `end` before `start`, a span over 12 hours or a coordinate out of range raises
`ValueError`, on every backend.

### Spans over 12 hours

One lookup is at most one request, which keeps a rate limit, a daily limit and a retry simple, so its span is at
most `jasil.providers.MAX_WEATHER_SPAN`. Split a longer one, and save each part before asking for the next: a job
that is deferred then does not ask again for what it already has.

```python
from datetime import UTC

from jasil.providers import MAX_WEATHER_SPAN

start, end = start.astimezone(UTC), end.astimezone(UTC)
while start < end:
    part_end = min(start + MAX_WEATHER_SPAN, end)
    outcome = platform.weather.lookup(latitude, longitude, start, part_end, max_wait_seconds=5)
    ...  # defer, or save the part
    start = part_end
```

Start the parts on the hour, or the hour where two of them meet is in both. Split in UTC, as here: in a local
timezone, `start + MAX_WEATHER_SPAN` is an hour more or less than 12 where the clocks change.

### What the values mean

They mean the same whichever service answered, gusts aside. JASIL converts the units, and moves what fell to the hour
it fell in, since every service dates that by the hour's end. Visual Crossing and OpenWeather do not document this: it
was found by comparing their past records with the hourly totals of US weather stations.

| Field | Meaning |
|---|---|
| `time` | Start of the hour, UTC. |
| `temperature`, `apparent_temperature` | °C. |
| `humidity` | Percent. |
| `wind_speed`, `wind_gust` | Metres per second. |
| `wind_direction` | Degrees the wind comes from. |
| `precipitation` | Millimetres in the hour, snow as its water equivalent. |
| `condition` | A `WeatherCondition`: what fell during the hour, else the sky. |
| `is_day` | Whether `time` is in daylight. |

Any of them but `time` may be `None`: the service did not say, or said something that is not a plausible value or has
no equivalent here. The services differ in what they can say:

- Visual Crossing reports drizzle and freezing rain as `RAIN`, and gives no sky for a windy hour, whose
  `condition` is `None` unless something fell in it.
- `wind_gust` is the strongest of the hour in Open-Meteo's forecast, for the last 90 days and the days ahead. In its
  archive, and from the other services, it is the gust at the start of the hour. OpenWeather often has none.
- OpenWeather reports sleet as `SNOW`, and mist, haze, smoke and dust as `None`. It sometimes reports light rain with
  no amount, which leaves `precipitation` as `None` beside a `condition` of `RAIN`.
- `is_day` is a value of its own from Open-Meteo. From Visual Crossing it is read off the icon, which has a day
  and a night form only for a clear or partly cloudy sky and for showers, so it is often `None`. OpenWeather's
  icons always have one.

An hour that has not ended yet, or was in the future when asked, holds a **forecast**, and `lookup` returns it as a
final answer. Wait until the span is over by an hour or more if you want what happened. A forecast reaches 13 days
ahead, and OpenWeather's 46 hours: a span that ends later is deferred until it comes within reach.

### When a lookup is worth repeating

As for [geocoding](#lookups-that-say-when-to-retry), with four additions:

| What happened | `lookup` returns |
|---|---|
| 401, 402 or 403, or 400 from Open-Meteo when a key is set | `retry_at` an hour ahead, logged. The service refused the key or the plan, which says nothing about the weather, so a backfill with an expired key does not mark everything as having none. Other lookups are not held back. |
| The daily limit is reached | `retry_at` at the next UTC midnight; nothing is sent |
| The span starts before the service's records do | final: no hours; nothing is sent |
| The span ends later than the forecast reaches | `retry_at` when the forecast reaches all of it; nothing is sent |

Watch the log for `HTTP 401`, or `HTTP 400` from Open-Meteo, which is its answer to a key it does not know: every
lookup asks again once an hour until someone fixes the key. A job that defers each time fails once it has used up
[`jobs.max_deferrals`](configuration.md#jobsettings), after about four days by default.

### A limit on the day's requests

`weather.daily_limit` caps what a service can cost you. Requests are counted in the platform's state, under
`jasil:weather:daily:{service}:{host}:{date}`, so with Redis state the whole deployment shares the count. On
`memory://` it is the process's own and starts again when it restarts. A request is counted just before it is sent;
a lookup deferred by the rate limit, a back-off or this limit is not. While the state is unavailable nothing is
sent, since the limit could not be kept.

It counts requests, not what the service bills:

- **Visual Crossing** counts each past hour as a record. A lookup returns the hours of its span and one more, up to 14
  records, so the 1,000 records a day of its free plan are about 70 lookups of the longest span, or over 300 of one
  hour. It counts them over any 24 hours and `daily_limit` over a UTC day, so lookups late on one day and early on the
  next can come to twice the limit. Half of it always fits.
- **Open-Meteo** counts one lookup as one call.
- **OpenWeather** counts one lookup as one call. The first 1,000 a day are free and the rest are billed, up to a daily
  limit you set in your account, which is 2,000 until you change it. Lower that too: it also counts what else uses
  the account.

### The services

| | Open-Meteo | Visual Crossing | OpenWeather |
|---|---|---|---|
| Key | None needed for the free service. A key selects the customer hosts, where weather older than 90 days needs the Professional plan or higher. | Optional, but **software that others install needs one**: its terms do not let each installation ask without a key, free and open-source software included, unless Visual Crossing has agreed in writing. Without a key there is no published allowance. | Required, with the separate One Call API subscription, which asks for payment details. The free plan of the other APIs is not enough. |
| Reaches back to | 1940 | 1970 | 1979 |
| Free use | Non-commercial only: 600 calls a minute, 5,000 an hour, 10,000 a day, 300,000 a month | 1,000 records in any 24 hours, with a key | 1,000 calls a day |
| You must show | "Weather data by Open-Meteo.com", linked, beside the data, with a link to its licence (CC BY 4.0) and a note that the data was changed: JASIL moves rain and gusts to the hour they fell in | "Weather data provided by Visual Crossing Weather", linked where possible, beside the data and not on a separate credits page, on every plan but Corporate and Enterprise | "Weather data provided by OpenWeather", linked, with its logo |

Showing the credit is the host's job, and `source` says which one. The terms are the services' own and may change;
read them before you turn weather on.

An Open-Meteo server of your own answers for weather older than 90 days from the historical datasets you have
downloaded to it. Without them such a lookup is a final answer of nothing.

!!! danger "Coordinates and times leave your deployment"
    Each lookup tells a third party that someone was at a place at a time. Round the coordinates before you ask:
    weather hardly changes over a kilometre. See the [threat model](security/threat-model.md).

## MailProvider

```python
platform.mail.send(MailMessage(to=["a@example.com"], subject="Hi", text="Hello"))
```

| Backend | Selected by | Notes |
|---|---|---|
| `NullMail` | `mail.uri` unset | `send` raises `MailNotConfiguredError`. |
| `MemoryMail` | `memory://` | Records each `MailMessage` in a public `outbox` list. For tests; refused in a multi-process deployment. |
| `SmtpMail` | `smtp://host[:port]` / `smtps://host[:port]` | STARTTLS (default port 587) or implicit TLS (465). Standard library only — no extra. |

`send` returns the `Message-ID` header of the message it built, angle brackets
included. It raises `MailError` on any delivery failure — mail is not
best-effort, so a raised error is what makes a durable job retry — and
`ValueError` for an invalid message (no recipient, no body, a malformed address,
CR/LF in a header value). `MemoryMail` validates through the same builder as
`SmtpMail`, so a test fails on the message production would reject.

!!! danger "TLS is verified unless you opt out, narrowly"
    `smtp://` refuses a server that does not offer STARTTLS rather than falling
    back, certificates and hostnames are verified, and AUTH is sent only after
    TLS is up. `mail.secure = False` sends in cleartext, and is accepted only
    for `smtp://` to a host resolving exclusively to private, loopback or
    link-local addresses, and never with credentials. A bad configuration fails
    `build_platform`; no connection is made at startup, only a DNS lookup of a
    cleartext host.

`MailError` messages carry a failure category and SMTP status code only — never
an address, subject, body or server text.

A `MailError` also tells a host what to do next without parsing its message:

| Attribute | Meaning |
|---|---|
| `status` / `permanent` | The SMTP status code, and whether it is a 5xx. |
| `kind` | A `MailFailure` naming the step that failed (table below). |
| `delivery_unknown` | `True` when the connection was lost, or the send deadline fired, after the body started going out. The server may have accepted the message, so a retry may deliver it twice; reconcile with the relay's logs instead. `False` means the message was not accepted. |
| `message_id` | The `Message-ID` of the message that failed, set on every failure after the message was built. Look it up in the relay's or provider's logs. It is never part of `str(error)`. |

| `MailFailure` | Raised when | Typical reaction |
|---|---|---|
| `auth_failed` | The server refused the credentials. | Fix the configuration; alert an operator. |
| `unsupported` | The server lacks STARTTLS, AUTH, or an AUTH mechanism `smtplib` implements. | Fix the configuration. |
| `sender_refused` | `MAIL FROM` was refused. | When `permanent`, stop using that sender; a 4xx is usually rate limiting. |
| `recipient_refused` | Every recipient was refused, or the server closed the session (421) during `RCPT`. | When `permanent`, record it against the recipient. |
| `message_rejected` | The server refused the message at `DATA` or at its end (content, size, policy). | When `permanent`, do not retry the same content. |
| `unreachable` | DNS, a refused or failed connect, a greeting other than 220, a reply over 64 KiB before the session was established, or a cleartext relay that no longer resolves to a private address. | Retry later. |
| `tls_failed` | The TLS handshake failed. | Check the relay's certificate and name. |
| `connection_lost` | The connection broke, or a reply over 64 KiB ended it, after the session was established. | Retry, unless `delivery_unknown`. |
| `deadline` | The send ran past `MAIL_SEND_DEADLINE_SECONDS`. | Retry, unless `delivery_unknown`. |
| `lease_lost` | The durable job lost its lease; nothing was sent. | Let it propagate, so the job is retried unless another worker has taken it. Returning can mark it completed. |
| `settings_unavailable` | Runtime mail settings could not be loaded or verified. | Retry later. |
| `not_configured` | No backend is configured (`MailNotConfiguredError`). | Configure `mail.uri`. |
| `other` | Anything else, and a `MailError` raised without a kind. | Treat by `status`. |

Members may be added in a minor release; a member is never renamed or reused.

One `SmtpMail` send is bounded by `MAIL_SEND_DEADLINE_SECONDS` (90 seconds; DNS
lookups are not counted). Import it to size a lease or timeout around a send
rather than copying the value, which may change in a minor release.

The sender is the message's `from_address` when set, otherwise the configured
`mail.from_address`; either way it is independent of the SMTP `username`: relays
such as Brevo log you in as a generated identity and reject a `From` that is not
a verified sender. A per-message sender lets one platform send as several
identities (per team, brand or campaign) through the same relay; JASIL keeps no
allowlist, so take it from your own configuration, never from user input. The
`From` header keeps any display name; the envelope sender is the bare address,
and a generated `Message-ID` uses the sender's domain. If a server refuses *some* recipients the send succeeds and a
warning logs the refused count, because failing would make a retry re-send to
recipients that already received it. Every recipient of a message is visible in
`To`, and a refused one is only counted in that warning — send one message per
recipient when either matters.

### One-click unsubscribe

Gmail, Yahoo and other mailbox providers require bulk senders to offer RFC 8058
one-click unsubscribe. Set `MailMessage.list_unsubscribe` to the recipient's
unsubscribe URL:

```python
platform.mail.send(
    MailMessage(
        to=["a@example.com"],
        subject="News",
        text="...",
        list_unsubscribe="https://example.com/unsubscribe?token=...",
    )
)
```

The message then carries `List-Unsubscribe: <url>` and
`List-Unsubscribe-Post: List-Unsubscribe=One-Click`. The URL must be an absolute
`https` URL of printable ASCII, at most 978 characters, without spaces, `<`, `>`
or `,`; anything else is a `ValueError` that does not echo it. The header is
written on one line, never folded or encoded, so a mailbox provider reads the URL
as written.

Two things stay with the host and the relay: the URL must unsubscribe on a `POST`
with no login or cookie (that is what `One-Click` promises), and the relay must
DKIM-sign the message covering `List-Unsubscribe`, which RFC 8058 requires.
`mailto:` unsubscribe is not supported.

### Choosing the Message-ID

`send` generates a `Message-ID` on the sender's domain unless the message brings
its own. Set `MailMessage.message_id` to store the key before sending, so a crash
between `send` and recording its result still leaves you a key to look the message
up in the relay's or provider's logs:

```python
platform.mail.send(
    MailMessage(to=["a@example.com"], subject="Hi", text="Hello", message_id="<9f2c41d07a8e@mail.example.com>")
)
```

- The format is `<left@right>`, each side dot-separated printable ASCII without
  whitespace, quotes, brackets or parentheses, at most 250 characters (the RFC 5322
  `msg-id` without its obsolete and domain-literal forms). Anything else is a
  `ValueError` that does not echo it. `send` returns the value unchanged.
- Make it an opaque value, such as a random token stored with the delivery, and
  put a domain you control on the right. The `Message-ID` is visible to the
  recipient, every relay and anyone the message is forwarded to: never derive it
  from an address or other personal data, and do not use an unsalted hash of one.
- Keeping it unique is the host's job. Reuse it only to retry the same message,
  never for different content.
- Some mailbox providers show two copies with the same `Message-ID` as one, but
  nothing guarantees it: a retry with the same ID can still be delivered twice.
- Some relays replace the `Message-ID` with their own (Amazon SES does). Check
  what yours does before relying on the ID appearing in its logs or in bounces.

### Runtime-configured mail

`build_platform(settings, sources=RuntimeSources(mail=load_mail))` makes
`Platform.mail` follow the settings `load_mail()` returns, without a restart. The
failure behaviour is in [Runtime sources](configuration.md#runtime-sources).
`mail_problems(mail_settings)` validates a `MailSettings` without building a
backend and returns a list of `MailProblem(code, field, message)`; `code` is a
`MailProblemCode`:

`invalid_uri`, `unsupported_scheme`, `uri_carries_credentials`,
`uri_has_extra_parts`, `invalid_host`, `invalid_port`, `missing_from_address`,
`invalid_from_address`, `invalid_ehlo_hostname`, `credentials_incomplete`,
`credentials_not_ascii`, `memory_has_host`, `memory_cleartext_unsupported`,
`cleartext_with_implicit_tls`, `cleartext_with_credentials`,
`cleartext_public_host`, `cleartext_host_unresolvable` (the lookup failed: transient, so a startup build fails with it and a
runtime source retries it).

## RealtimeProvider

Carries a small "something changed, refetch" hint from whichever process
noticed the change to **every** process that may hold the live connection it is
for. The host keeps the WebSocket or SSE endpoint, its auth and its connection
registry; JASIL only moves the hint between processes.

The `key` names the hint's audience and is an opaque string: a user id, a device
id, an organisation, a cache name. Its meaning belongs entirely to the host, and
JASIL does no routing or filtering on it. It must be a non-empty `str` of at most
256 characters (`MAX_REALTIME_KEY_LENGTH`; code points, not bytes) with no unpaired Unicode surrogate. The
key appears in the warning logged when a hint is dropped, so do not put a secret
(a token, a session id) in it.

```python
# At startup, in every process that holds client connections:
platform.realtime.subscribe(lambda key, hint: connections.push(key, hint))
platform.realtime.start()

# Anywhere — a route, a durable-job handler, a standalone worker that never started it:
platform.realtime.notify(str(account.id), {"kind": "order.updated", "id": order.id})
```

| Backend | URI | Notes |
|---|---|---|
| `InProcessRealtime` | `memory://` | `notify` calls the handlers inline on the caller's thread. `start` / `stop` are no-ops. |
| `RedisRealtime` | `redis://`, `rediss://`, `unix://` | Redis Pub/Sub on one channel (`realtime_channel`, default `jasil:realtime`; server-wide, so unique per deployment). Every started process receives every hint. |
| `NullRealtime` | `none://` | Realtime disabled: `notify` validates the hint, then drops it; `subscribe` raises `CapabilityDisabledError`. |

`realtime_uri` follows `events_uri` when unset, so an existing deployment needs
no new setting. For the same reason `events_uri="none://"` alone also disables realtime; set `realtime_uri`
explicitly to keep realtime without a bus.

!!! warning "A hint is a latency optimisation, never the record"
    - Delivery is **best-effort, at-most-once and unordered**. A replica that is
      reconnecting to Redis misses what was published meanwhile, and nothing
      replays it. The client must treat a hint as "go and look", and must stay
      correct — through polling or a refetch on reconnect — if it never arrives.
    - **Transport failures never raise** out of `notify`: Redis being down
      is logged and the hint dropped, so a request or job never fails over a push.
    - **Programmer errors do raise** `ValueError`: a `key` that is not a
      `str`, an empty `key`, a `key` over 256 characters, a `key` or `hint`
      holding an unpaired Unicode surrogate, a `hint` that is not a
      JSON-serialisable `dict`, or an envelope over 4096 bytes. Both backends
      validate identically, so the bug shows up in a local test. A received
      hint that breaks these rules is logged and dropped, never delivered.
    - **Every started process receives every hint**, its own included. Filter by
      your connection registry; there is no per-key routing, topic, ack or
      history.

Handlers run on the provider's subscriber thread (`InProcessRealtime`: on the
publisher's thread). Keep them short — on an async server, hand the hint to the
event loop with `loop.call_soon_threadsafe` — and note that a handler that
raises is logged and skipped, never retried. A hint arrives as JSON decodes it:
tuples become lists and keys become strings, in both backends, and a
`uuid.UUID` anywhere in a hint arrives as its string.

The Redis subscriber holds a **dedicated** connection, not one from the shared
pool, reconnects with capped exponential backoff and jitter, and PINGs an idle
subscription so a silently dead connection is replaced within about a minute.
Pub/Sub channels are **server-wide**: the database number in the URI does not
separate them, so two deployments sharing one Redis server must not share the
channel name. `Platform.close()` (and `jasil.lifecycle.shutdown()`) stops the
subscriber.

In a test, `jasil.testing.capture_hints(platform)` returns a list that collects
every hint published afterwards as `(key, hint)`. It needs the in-process backend and raises `TypeError`
otherwise.

## IsolationProvider

Runs one call away from the caller's process, with a hard timeout, a memory
limit and a CPU-time limit. It is for pure work on untrusted input, such as parsing an uploaded file,
that may loop forever, exhaust memory, hold the GIL or crash. Python cannot kill
a thread, but it can kill a process.

```python
from myapp.parsing import parse_activity  # a module-level function

summary = platform.isolation.run(parse_activity, path, sport, timeout=120.0, memory_limit=2 * 1024**3, cpu_limit=60)
```

`run(target, /, *args, timeout, memory_limit=None, cpu_limit=None)` returns
what `target` returned, re-raises what it raised, or raises one of these, all
subclasses of `IsolationError` (a `RuntimeError`):

| Error | When |
|---|---|
| `IsolationTimeoutError` | The call ran past `timeout`, wall clock. Its process was killed, and is reaped in the background. |
| `IsolationCpuLimitError` | The call spent more than `cpu_limit` seconds of CPU time and was ended. It is not an `IsolationCrashedError`. |
| `IsolationMemoryError` | The call ran out of memory: it hit `memory_limit`, or the machine had none left. |
| `IsolationCrashedError` | The call ended without delivering a result or an exception. The process exited (`exitcode`) or was killed by a signal (`signal`), or the result or exception could not be pickled or rebuilt (neither is set). |

The contract is the same for every backend, so a caller does not change when
the backend does:

- `target` is a **module-level callable**, and every argument and the result are
  **picklable**: `process://` passes them by value, so neither side may rely on
  sharing an object with the other. Only positional arguments are passed.
- An exception the target raises reaches the caller with its **type and
  message**, and the child's traceback as an exception note. It is pickled too:
  one that cannot be pickled or rebuilt is an `IsolationCrashedError`.
- `timeout` is wall-clock seconds, the child's start included, and is required.
  `run` returns by the deadline whatever stalls. `memory_limit` is in bytes and
  `cpu_limit` in whole seconds of CPU time; `None` sets no limit.
- The call is **synchronous** and blocks the calling thread. There is no pool
  and no added concurrency, so the caller's own threads bound how many calls
  run at once.

| Backend | URI | Notes |
|---|---|---|
| `ProcessIsolation` | `process://` | One child process per call, killed at the timeout. The default in every profile. |
| `InlineIsolation` | `inline://` | Runs the call in the calling thread with no timeout, no memory or CPU-time limit and no isolation. For development and tests; refused in a multi-process deployment. |

### How `process://` runs a call

- **One child per call.** A helper thread starts it, reads its answer and reaps
  it, so no zombie is left; the caller waits for the answer only until the
  deadline. The child is a daemon, so the parent ends it when the parent exits
  normally.
- **The deadline holds whatever stalls:** starting the child (pickling the
  target and its arguments, or waiting for the fork server and its preload), the
  child's run, or the transfer of its answer, a child that stops part-way through
  included. At the deadline the caller kills the child, or the helper kills it
  the moment it exists, and the helper reaps it in the background. If the target
  forks a process that keeps the pipe's write end open, the helper waits for that
  process; the caller does not. The helper unpickles the answer, which runs the
  result's own code: a result whose reconstruction never returns holds the
  helper thread, but not the caller, which times out, nor the child, which is
  reaped on its own thread.
- **The threaded parent is never forked.** On POSIX the child comes from an
  explicit `forkserver` context: a fresh, single-threaded interpreter that forks
  each child. It is the default start method only from Python 3.14. Where there
  is no fork server (Windows), `spawn` starts each child from scratch.
- **Waiting does not hold the GIL.** The caller waits on an event and the helper
  on the child's pipe and exit sentinel, so the parent's other threads keep
  running.
- **At the timeout only that child is killed**, with `SIGKILL`, and other calls
  in flight are untouched. The caller gets an answer as soon as it arrives; a
  child that has not exited by the deadline is killed then.
- **Not a sandbox.** The parent unpickles the child's answer. `process://`
  contains work that runs away, exhausts memory or crashes, but a child taken
  over through an exploit could send a pickle that runs code in the parent.
- **Not killed:** processes the target starts itself. Daemon children cannot
  start `multiprocessing` children. A parent killed with `SIGKILL` cannot end its
  children, so a call in flight then runs until it finishes on its own.
- **A crash's exit status can read 255 under concurrent calls.** Starting a
  child polls every other child of the process, and CPython's fork-server
  `Popen.poll` takes no lock: when that poll and the reaping helper read one
  child's status at once, the second reader stores 255. Rarely, an
  `IsolationCrashedError` then carries `exitcode=255` and no `signal` instead of
  the child's own code or signal. A child ended for running past its CPU-time
  limit is then reported as that crash, not as an `IsolationCpuLimitError`.

### Preloading modules

Each child imports what its target needs. A child forked from a fork server
that has already imported those modules skips that cost. List them in
`isolation.preload`; the entrypoint is preloaded before them (see below):

```python
import jasil.settings as jasil_settings

jasil_settings.configure(
    jasil_settings.JasilSettings(
        isolation=jasil_settings.IsolationSettings(preload=("numpy", "myapp.parsing")),
    )
)
```

Time to start a child, run a target that imports numpy, fitdecode and
defusedxml, and get its answer (median of 30, Python 3.15 on an 8-core aarch64
Linux machine):

| Start method | Per call |
|---|---|
| fork server, modules preloaded | 7 ms |
| fork server, nothing preloaded | 41 ms |
| `spawn` | 80 ms |

`build_platform` hands the preload to the fork server, and the fork server
starts on the first isolated call. Building the platform at startup is therefore
the hook: no other call is needed. The fork server is **process-wide** and reads
the preload only when it starts, so the last non-empty preload set before the
first isolated call wins. A preload set after the fork server is running, or under `spawn`, has no
effect.

The first isolated call in a process waits for the fork server to start and
import the preload, within its own timeout: allow for that, or make a short
warm-up call when each worker starts. The fork server is not started earlier.
One started in a process that then forks its workers, as a pre-fork server such
as gunicorn with `--preload` does, belongs to that parent, and every isolated
call in the workers fails with `ChildProcessError`. For the same reason, make no
isolated call in such a parent before it forks.

**The entrypoint stays preloaded.** CPython's fork server preloads `__main__`,
the script the process was started from, by default. A child forked from a fork
server without it imports the entrypoint again, as `__mp_main__`, before its
target runs, and an entrypoint such as a worker script imports the whole
application. Setting a preload replaces CPython's default, so `process://` hands
the fork server `["__main__", *preload]`. This puts one requirement on the
entrypoint: it must start its process only under
`if __name__ == "__main__":`. One that does not runs a second copy of itself
inside the fork server, which then never starts a child. The fork server finds
the entrypoint by its file, so this covers a script or a console script; one run
with `python -m package.module` is imported again by every child.
Python 3.12, and 3.13 before the fix for CPython issue gh-126631, never preload
`__main__` in the fork server, CPython's own default included, so there every
child imports the entrypoint again whatever the preload.

**A module the fork server could not import is logged.** CPython skips a
preloaded module that fails to import there without reporting it, and each child
then imports it itself, slower but not wrong. Each child checks, before its
target runs, which preloaded modules it started without, and `ProcessIsolation`
logs a WARNING naming each one, once. The same WARNING appears when the fork
server was already started with another preload. The import error itself is
raised in the fork server: import the module in a fresh interpreter to see it.
On Python 3.12 to 3.14, an error other than `ImportError` there stops the fork
server, and every isolated call then fails to start.

Every child is forked from the fork server, so a module that **starts threads
when imported** belongs in the preload only if it handles a fork. numpy does:
OpenBLAS starts one thread per core at import and registers fork handlers that
start them again in the child. Linear algebra in children forked from a fork
server that preloaded numpy was checked to work. A module that does not handle
a fork can deadlock its children; leave it out and let each child import it.

### Memory limits

On Linux, `process://` caps the child's data segment with `RLIMIT_DATA` before
the target runs. It sets the soft and the hard limit, so the target cannot raise
it back. Since Linux 4.7 that limit counts every private writable mapping, so an
allocation past it fails with `MemoryError`, whether it goes through `malloc` or
`mmap`, numpy's included.

`RLIMIT_AS` is not used because it charges memory the child never uses. What
each one counted for the same child (`VmSize` and `VmData` in
`/proc/self/status`):

| Memory added to the child | `RLIMIT_AS` | `RLIMIT_DATA` |
|---|---|---|
| 8 threads (glibc reserves 64 MiB of address space per thread arena) | +577 MiB | +97 MiB |
| A 1 GiB file mapped read-only | +1024 MiB | 0 |
| `import numpy`, 8 OpenBLAS threads | +352 MiB | +320 MiB |
| `import numpy`, `OPENBLAS_NUM_THREADS=1` | +72 MiB | +40 MiB |

Both refuse an oversized numpy array at the same size. Only `RLIMIT_AS` also
refuses work over reserved address space and file mappings.

Keep three things in mind when sizing the limit:

- **It covers the whole child**: the interpreter, the preloaded modules and their
  buffers, not only the target's own data. OpenBLAS allocates a buffer per core
  when numpy is imported. Set `OPENBLAS_NUM_THREADS=1` in the host's environment
  when the target needs no parallel linear algebra.
- **It is not resident memory.** Memory that is reserved writable but never
  touched counts, and Linux has no limit on resident memory a process can set
  on itself.
- **Not every allocation failure is a `MemoryError`.** Native code that does not
  check `malloc` may crash instead, which is an `IsolationCrashedError` carrying
  `SIGSEGV` or `SIGABRT`. The kernel's OOM killer, or a container's memory
  limit, ends the child with `SIGKILL`, which is a crash too.

No other platform has a process limit that holds for `mmap`, so outside Linux
`memory_limit` is checked and then **not applied**, and `ProcessIsolation` logs
a WARNING when it is built.

### CPU-time limits

A wall-clock timeout cannot tell two failures apart. The CPU time a pure call
spends depends on its input alone, so work that runs past a CPU budget is the
input's doing: refuse the input and do not retry. A loaded host, a slow fork
server start or a stalled transfer also reaches the wall-clock deadline, which
says nothing about the input: retry later. `cpu_limit` separates them:

| Error | Means | Typical response |
|---|---|---|
| `IsolationCpuLimitError` | The work spent more than `cpu_limit` of CPU time. | Refuse the input. |
| `IsolationTimeoutError` | The call did not finish within `timeout`, wall clock. | Retry later. |

Set `timeout` above `cpu_limit`, so work that keeps the CPU busy reaches the
CPU-time limit first and only a stall reaches the deadline. `run` does not
refuse a `cpu_limit` at or above `timeout`: the limit counts the CPU time of
every thread in the child, so work that runs on several cores can spend more
CPU time than wall-clock time, and a larger `cpu_limit` can be what it needs.

On POSIX, `process://` sets `RLIMIT_CPU` in the child before the target runs.
The kernel sends `SIGXCPU` at the soft limit, which ends a Python process, and
`SIGKILL` at the hard limit a second later, for a target that handles
`SIGXCPU`. A child ended by `SIGXCPU` raises `IsolationCpuLimitError`,
also when the limit was one the host set on its own process and `cpu_limit` was
`None`. A child ended by `SIGKILL` is an `IsolationCrashedError`, as an
out-of-memory kill is. A lower hard limit already in force stays, and the target
cannot raise either limit back.

The child also sets `RLIMIT_CORE` to 0, so the core dump that `SIGXCPU` asks for
by default writes no core file. When `core_pattern` pipes core dumps to a
handler, the kernel hands it the dump regardless, and the handler decides what
to keep.

Keep two things in mind when sizing the limit:

- **It starts when the target does.** The kernel counts the child's CPU time
  since it was forked, so the soft limit is `cpu_limit` past the CPU time the
  child spent before the target runs (unpickling the arguments, importing
  modules that were not preloaded), rounded up to a whole second: at least
  `cpu_limit` seconds and less than `cpu_limit + 1` from there. Everything the
  child does from then on counts: every thread, a thread started by an imported
  module included, and pickling the result or the exception to send it back.
  A lower hard limit already in force caps both limits, so the child can then
  get less than `cpu_limit` and no second between `SIGXCPU` and `SIGKILL`.
- **It is whole seconds**, as the kernel counts it, so `cpu_limit` is an `int`.

Windows has no CPU-time limit a process can set on itself, so there `cpu_limit`
is checked and then **not applied**, and `ProcessIsolation` logs a WARNING when
it is built.

### `inline://`

The call runs in the caller's thread: no timeout, no memory or CPU-time limit,
and a crash takes the caller's process with it. `timeout`, `memory_limit` and
`cpu_limit` are checked as `process://` checks them, then ignored. It still checks the rest of the contract.
The target and its arguments are pickled before the call, and the result is
pickled and rebuilt after it, so a lambda or a result that could not be sent
back fails in a test, not first in production. The check is plain `pickle`, so
a socket or a pipe connection is refused: `process://` may pass one to the
child by its descriptor, but the contract does not cover it. An exception that could not be
pickled and rebuilt is an `IsolationCrashedError`. The pickling is only a
check, so the target gets the caller's own objects: code that mutates an
argument works here and not on `process://`. A `MemoryError` is the process's own and propagates as itself.

`jasil.testing.install_test_platform` selects `inline://` when `isolation.uri`
is unset, so a host's tests start no processes. The exception is settings that
describe a multi-process deployment and enforce consistency, where `inline://`
would fail the build: the URI then resolves to `process://`, and isolated calls
start processes.

## Writing your own backend

A backend is any object satisfying the protocol. The provider protocols are
`runtime_checkable`; no concrete backend has to inherit from them. Depend on a
narrow storage protocol when a service uses only one slice:

```python
from typing import BinaryIO

from jasil.providers import StorageStreams


def persist_export(storage: StorageStreams, source: BinaryIO) -> int:
    return storage.save_stream("exports", "latest.bin", source)
```

The complete custom backend shape used by `Platform.storage` is:

```python
from collections.abc import Iterator, Sequence
from typing import BinaryIO

from jasil.providers import ObjectStat, PartRef, ServePlan, UploadSession


class MyStorage:
    def save(self, area: str, key: str, data: bytes, content_type: str | None = None) -> str: ...
    def save_stream(
        self,
        area: str,
        key: str,
        source: BinaryIO,
        *,
        max_bytes: int | None = None,
        content_type: str | None = None,
    ) -> int: ...
    def begin_upload(
        self,
        area: str,
        key: str,
        *,
        max_bytes: int | None = None,
        content_type: str | None = None,
    ) -> UploadSession: ...
    def upload_part(
        self,
        session: UploadSession,
        part_number: int,
        source: BinaryIO,
        *,
        size: int,
    ) -> PartRef: ...
    def complete_upload(self, session: UploadSession, parts: Sequence[PartRef]) -> int: ...
    def abort_upload(self, session: UploadSession) -> None: ...
    def cleanup_uploads(self, *, older_than_epoch: float) -> int: ...
    def get(self, area: str, key: str) -> bytes | None: ...
    def open_stream(
        self,
        area: str,
        key: str,
        *,
        offset: int = 0,
        length: int | None = None,
    ) -> BinaryIO: ...
    def stat(self, area: str, key: str) -> ObjectStat | None: ...
    def serve(
        self,
        area: str,
        key: str,
        *,
        download_as: str | None = None,
        content_type: str | None = None,
        expires_in: int = 3600,
    ) -> ServePlan: ...
    def exists(self, area: str, key: str) -> bool: ...
    def delete(self, area: str, key: str) -> None: ...
    def delete_prefix(self, area: str, prefix: str) -> int: ...
    def copy(self, src_area: str, src_key: str, dst_area: str, dst_key: str) -> None: ...
    def list_keys(self, area: str, prefix: str = "") -> list[str]: ...
    def iter_objects(self, area: str, prefix: str = "") -> Iterator[tuple[str, float]]: ...
    def check_writable(self) -> None: ...
    def url(
        self,
        area: str,
        key: str,
        expires_in: int = 3600,
        *,
        download_as: str | None = None,
        content_type: str | None = None,
    ) -> str: ...
```

Every member shown is required only for the complete `StorageProvider`
aggregate. Each narrow protocol contains the corresponding subset. Protocol
expansions are intentional pre-1.0 breaks: runtime checks against
`StorageProvider` reject an older custom backend until it implements the complete
contract. JASIL chooses one complete platform capability over optional feature
checks that would make callers branch by backend.

Construct the `Platform` yourself to use it, rather than going through
`build_platform`:

```python
from jasil.container import Platform

platform = Platform(
    profile=...,
    state=...,
    storage=MyStorage(),
    events=...,
    lock=...,
    clock=...,
    geocoding=...,
    weather=...,  # optional; defaults to NullWeather()
    mail=...,
    realtime=...,  # optional; defaults to InProcessRealtime()
    recorder=None,
)
```

## AuditSink

A write-once copy of the [audit checkpoints](audit.md#the-external-sink), kept outside the audited database.
`Platform.audit_sink` is `None` unless `audit.external_sink_uri` is set and auditing is enabled.

| Backend | URI | Notes |
|---|---|---|
| `FileAuditSink` | `file:///absolute/directory` | Exclusive-create, read-only files. |
| `StorageAuditSink` | `s3://bucket/prefix` | Over the S3 storage backend; use a separate bucket with Object Lock and a default retention period. |

`write_once(name, content)` never replaces an object: the same bytes again are a no-op, different bytes raise
`AuditSinkConflictError`. `read(name)` returns the stored bytes, or `None` when there is none.
