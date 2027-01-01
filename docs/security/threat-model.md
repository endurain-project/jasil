# Threat model

What JASIL defends against, how, and — just as importantly — what it leaves to
you. A substrate sits underneath your domain code, so the boundary between "the
library handles this" and "you handle this" has to be explicit rather than
assumed.

JASIL's attack surface is narrow by design: it serves no requests, and it makes
exactly **three** kinds of outbound call to a third party, each only when configured:
reverse geocoding, weather, and SMTP. Most of what follows is about
values flowing *through* it from your application.

## Server-side request forgery (CWE-918)

**Where.** Reverse geocoding and weather are the capabilities that dial a host JASIL did
not choose and then return its response (SMTP is covered under
[Outbound mail](#outbound-mail)). The host is operator-configured, which makes it attacker-influenced
whenever configuration is.

**Mitigations.** Both capabilities make their requests through the same code, so each of these holds for
both. The hosts of the hosted weather services are fixed in JASIL and are not looked up first.

- The configured value must be a bare `host[:port]`. One carrying a scheme,
  path, or credentials is refused, because it would otherwise be interpolated
  into a URL — `evil.example.com/x` becomes `https://evil.example.com/x/reverse`,
  whose hostname check passes.
- Every A/AAAA record the name resolves to must be public unicast. A single
  private, loopback, link-local, multicast, unspecified, reserved, or otherwise
  not globally reachable answer (such as the shared address space
  `100.64.0.0/10`) rejects the host. Requiring *all* answers defeats a name that
  mixes public and private addresses in one lookup; it does not defeat one that
  changes its answer after the check (see the limits below).
- Redirects are refused on every request, so a permitted host cannot `3xx`-pivot
  onto an internal target.
- An `https` request goes through the egress proxy the environment names
  (`HTTPS_PROXY`, `ALL_PROXY`), as `requests` does by default. The proxy resolves
  and dials the upstream's host itself, so the address check does not cover that
  connection; the proxy is yours to trust. The cleartext `+http` forms never use a
  proxy, which would read the coordinates.
- The response body is read under a 1 MiB cap, streamed, so a hostile upstream
  cannot exhaust memory. The request, headers and body, runs under a 30-second
  deadline: a watchdog shuts its sockets down when it passes, which ends a blocked
  read, so an upstream dripping its reply a byte at a time cannot hold the caller
  past it. Name resolution and the connect are outside it: each connect attempt is
  bounded by the 10-second timeout, and resolution by the system resolver.
- On Windows `shutdown` does not wake a thread blocked in `recv`, so the watchdog
  cannot interrupt a read there: only the per-read timeout bounds a stalled
  upstream, and one dripping a byte at a time is not cut off at the deadline. The
  same holds for the SMTP deadline below.
- Failures are logged by exception type and status code only. The `requests`
  error message embeds the request URL, which carries the coordinates and a
  credential with `placement="query"`, and for weather the times and the key.
- A `GeocodingCredential` is never sent in cleartext (a `+http` scheme with one
  disables geocoding) nor to a redirect target, and a `.netrc` login for the host
  does not replace a header credential. One with a line break or another character
  a header may not hold is refused, so it cannot add a header of its own. The
  startup line names the host without its path, which may hold a token.
- `WeatherSettings.api_key` is excluded from `repr`, and is never sent in cleartext or to a
  redirect target. The services take it in the query string only, so it is part of the URL. A `.netrc`
  login is never sent to a weather service.

**Escape hatch.** `NetworkSettings.ssrf_allowed_hosts` exempts hostnames and
CIDRs so a self-hosted instance on a private network stays reachable. Every use
is logged. Prefer a CIDR: a *hostname* entry exempts every address that name
resolves to — including a cloud metadata endpoint — and taking one logs at
`WARNING` saying so.

**Limits you should know.**

- The check is **time-of-check, performed once**, while the platform is
  assembled. A name that resolves publicly at startup and privately afterwards
  is not caught. What *is* caught is the case that matters for an
  operator-supplied setting: a host that was already internal when configured.
- The reverse direction matters more for the cleartext `+http` forms: a host that
  was private when configured is checked once, and every later request re-resolves
  the name. If its record later points at a public address, the coordinates travel
  unencrypted to it. Mail re-resolves and dials the address it validated on every
  send; geocoding and weather do not, so keep `+http` for an address you control.
- `socket.getaddrinfo` takes no timeout, so resolution is bounded by your
  resolver configuration rather than by JASIL. At startup this shows up as a
  slow boot rather than a hung request.
- `urllib3` logs each request line at `DEBUG`: the path, and the query string with the
  coordinates and a credential with `placement="query"`, or for weather the coordinates, the
  times and the key. JASIL keeps them out of its own
  log lines, but a host that turns the root logger to `DEBUG` writes them. Keep `urllib3`
  at `INFO` or above in production, and send a credential in a header where the service
  takes one.
- The text an upstream returns is untrusted: a place name longer than 256
  characters (1024 for `display_name`) or containing a control character is
  dropped, not passed on. A weather value is passed on only as a number within what weather can
  be, a member of `WeatherCondition` or a boolean, never as the upstream's text.
- **A weather lookup discloses more than a place.** The service receives coordinates **and**
  the time someone was there, tied to your server's address and key. JASIL sends the
  coordinates it is given, to six decimals: rounding them first is the host's decision.

## Outbound mail

**Header injection (CWE-93).** Addresses are parsed, never concatenated; the
`SMTP` email policy rejects CR/LF in a header value; and `MailMessage` has no
field through which a caller could set an arbitrary header. The one header
written unfolded, `List-Unsubscribe`, takes only an `https` URL of printable ASCII
without spaces, `<`, `>` or `,`, so it cannot carry a line break or a second URL.

**Sender spoofing.** `MailMessage.from_address` lets the host choose the sender
of each message. JASIL validates it as one address and keeps no allowlist: the
relay decides which senders or domains an account may use. A host that took the
sender from user input would let a user send as any identity the relay accepts,
so it must come from the host's own configuration.

**Transport.** TLS is verified by default; `smtp://` refuses a server that does
not offer STARTTLS rather than downgrading, and AUTH is sent only after TLS is
up. The one opt-out, `mail.secure = False`, is cleartext and is accepted only for
`smtp://`, only when the host resolves exclusively to private, loopback or
link-local addresses (IPv6 ranges a gateway carries to a public IPv4 host, NAT64,
Teredo and 6to4, do not count), and never with credentials. The check runs at startup and
again on every send, and the connection goes to the address that was checked
rather than to the name, so a DNS change cannot redirect cleartext mail to a
public host. Every
socket operation has a fixed timeout, and a whole send has a 90-second deadline
that a watchdog enforces by shutting the socket down — a per-read timeout alone
would let a relay that drips its replies hold a send open indefinitely. The
deadline covers the TLS handshake and every read after the connection is made;
the DNS lookup and the TCP connect (30 seconds per address) are bounded by their
own timeouts only. Each server reply is read under a 64 KiB cap, and a longer one
ends the send: `smtplib` limits the length of a line but not how many lines a
reply has, and the greeting and first EHLO reply arrive before TLS, so anyone on
the path could otherwise stream one reply into memory until the deadline.

**Personal data and secrets in logs and job rows.** The job runner persists
`str(error)` and logs `exc_info`, so `MailError` carries only a category and an
SMTP status code and is raised `from None`. Log lines record the recipient count,
`Message-ID` and outcome, never addresses, subjects or bodies. A host-supplied
`MailMessage.message_id` is logged and travels with the message to every relay and
recipient, so it must be opaque and never derived from personal data; JASIL checks
its format only. The password is
excluded from `repr(settings)`, and credentials are refused in the URI so they
cannot end up in a logged string.

**The SSRF address denylist is not applied to the SMTP host — a decision, not an
omission.** The denylist exists for geocoding and weather because those backends fetch a
response from an operator-named host and hand it to the caller. A mail relay is
normally on a private network or loopback, and the SMTP backend returns nothing
from the server to its caller.

## Path traversal (CWE-22)

**Where.** Every storage call is addressed by a caller-supplied `(area, key)`
pair.

**Mitigations.**

- Both segments are validated before any filesystem or client access: empty,
  absolute, dot-component, parent-traversing, repeated-separator,
  trailing-separator, backslash-bearing, control-character-bearing (U+FFFE and U+FFFF
  included), over-1024-byte and, for an area, reserved `.jasil-` values raise `ValueError`. The check
  is pure and shared, so **both** backends enforce one canonical slash-delimited
  grammar. Without it, local paths normalize aliases such as `.` and `a//b`
  while S3 preserves them as distinct literal keys. An area is exactly one
  component, so `(area="a/b", key="c")` cannot collapse onto
  `(area="a", key="b/c")` in an object-store key.
- The local backend additionally resolves the final path and requires it to stay
  under the base directory, and never follows a symlink out of an area when
  listing. Logical objects use a reserved fixed-depth digest layout with
  verified identity sidecars, avoiding path-length and file/directory collisions
  between a key and its descendants without trusting the digest alone.
  Resumable parts live under a separate reserved private staging directory;
  session manifests and part files are validated before they are read, and
  symbolic-link aliases are rejected.
- The plain layout maps a key straight to a path, and a filesystem that
  folds letter case or Unicode normalization (macOS, Windows) would open one file
  for keys S3 keeps apart, so one user's `Alice/x` could read or overwrite another's
  `alice/x`. Every existing component of such a path must be listed by its
  directory exactly as the key spells it: a read of another spelling finds nothing,
  and a write or `url()` of it raises `StorageKeyConflictError`.
  A plain area publishes a new object with a hard link, which fails if the name exists under any
  spelling, so two simultaneous first writes cannot overwrite each other; the filesystem must support
  hard links.
- URLs percent-encode the area and key, so a key holding `?`, `#`, or `%` cannot
  alter the URL it lands in.

A conformance suite runs the same rules against both backends, so they cannot
drift apart.

**Limit.** The symlink and base-directory checks run on the path before the
operation, and the operation then walks the path again. They hold against a storage
tree that is static or changed in advance, not against a process with write access
to the tree that swaps a path component for a symlink in between. Write access to
the data directory is already the operator's trust boundary, so keep it to JASIL's
own process.

## Pattern injection into the state store (CWE-77)

**Where.** `StateProvider.delete_prefix` and `iter_keys` take a literal key
prefix. Redis matches `SCAN` patterns as globs, so a prefix is not a literal to
it.

**Mitigation.** Glob metacharacters (`\ * ? [ ]`) are escaped before the prefix
becomes a pattern. Unescaped, `delete_prefix("*")` would empty the keyspace and
`iter_keys("user:[1]")` would match keys the caller never named while missing the
one it did — while the in-memory backend, which compares with `startswith`,
matched only the literal.

If you build a prefix from a tenant or user identifier, you do not control the
characters in it. This is the mitigation that makes that safe.

## Secrets in transit through the pipeline (CWE-532)

**Where.** An event's `payload` and `metadata` are stored and transmitted
**verbatim** — to `jasil_event_outbox`, `jasil_processing_jobs`, and `jasil_event_log`, serialized
onto the Redis stream, and `metadata` is logged in full when a best-effort
subscriber fails.

**This is not mitigated, deliberately** — the substrate cannot know which of your
keys are sensitive. Carry identifiers, not secrets and not blobs. See
[Events & outbox](../events-and-outbox.md#what-not-to-put-in-one).

JASIL does not sanitise the values it logs. It bounds the *length* of the
identifiers it persists (`event_type`, `source`, `subscriber_id`), which are
developer-authored, but a `metadata` dict is yours and reaches the log intact.

The same holds for failure text. A handler's exception message is stored,
truncated to 4000 characters, in `jasil_processing_jobs.last_error` and, one row per
attempt, in `jasil_job_attempts.error`, and `jasil.admin.get_job` returns it. Do not
put a secret in an exception message, and keep `jasil.admin` behind the host's own
authorization.

## SQL injection (CWE-89)

**Not a surface.** Every query is SQLAlchemy Core or ORM with bound parameters.
The raw SQL in the package (the advisory-lock, named-lock and migration-lock statements, the
audit maintenance calls) passes every value as a bound parameter. The audit DDL
and `grants_sql` / `retention_floor_sql` render role, schema and application names into SQL,
always as quoted identifiers or literals; a schema name holding `$` is refused,
since it could end a dollar-quoted function body. Table and column names are
never interpolated from input.

## Resource exhaustion (CWE-400)

- Retention pruning deletes in bounded batches with a cap on batches per pass, so
  a backlog cannot hold locks on a hot table.
- Job claims and outbox relays are batch-size limited.
- Stored failure text is truncated; the joined subscriber list is clamped to its
  column width.
- The geocoding and weather response bodies are capped (above), after decompression.
- A geocoding or weather upstream's `Retry-After` is clamped to one hour. A 429 or 503 holds
  back every process sharing the state, so an upstream that is hostile or broken
  can pause that capability for at most an hour per answer, and never forever.
- `weather.daily_limit` bounds the requests a weather service gets in a day, and so its bill.
  It is as durable as the platform's state: a restart on `memory://`, or a flushed Redis,
  starts the count again, so set a cap in the service's own account too where it has one.
- Streaming and resumable storage writes accept a host-owned `max_bytes` limit.
  Resumable parts are read under an exact declared size and never buffered whole
  in memory: S3 stages a part in memory up to 8 MiB and in a temporary file
  beyond that, so allow temporary disk for the largest part in flight. JASIL's built-in portability limits cap parts at 5 GiB and part
  numbers at 10,000. Active parts remain backend resources until completion,
  abort, or explicit `cleanup_uploads` maintenance. Parallel part calls may
  temporarily stage more than the session limit because completion is the
  authoritative aggregate check. S3 cleanup follows JASIL-owned manifests and
  cannot abort unrelated multipart operations. Configure an S3
  incomplete-multipart lifecycle rule as a final safety net for a process death
  between native upload creation and manifest persistence.
- Work on untrusted input that a host runs through `platform.isolation`
  (`process://`) is bounded by a wall-clock timeout, after which its child process
  is killed, and on Linux by a memory limit. A crash ends only the child. The
  host chooses the limits and runs the call; JASIL bounds nothing the host runs
  directly. It is not a sandbox: the parent unpickles the child's answer, so a
  child taken over through an exploit in the code it runs could run code in the
  parent. See [IsolationProvider](../providers-and-backends.md#isolationprovider).
- `jasil.local_pool.BoundedPool` caps the background jobs a process holds and
  refuses past the cap, so a burst of uploads cannot queue work without limit.

What is **not** bounded: event `payload` and `metadata` size. A producer can
write an arbitrarily large payload into the outbox. JASIL also does not limit
the number of upload sessions a caller can begin; authenticate and rate-limit
that host endpoint, bound its request concurrency, retain session handles as
trusted server-side state, and run cleanup with a cutoff longer than a valid
upload.

## Duplicate execution

Delivery is **at-least-once**, never exactly-once. A durable subscriber can run
twice for the same event — after a lease expires, after a crash mid-batch, or on
a replay.

**Mitigations.** `(event_id, subscriber_id)` uniqueness makes the fan-out
idempotent; the claim is a compare-and-set so two workers cannot take the same
row; a running worker's heartbeat renews its leases, so a slow healthy handler is
not requeued and run a second time; a handler whose lease is lost is signalled
(`jasil.jobs.raise_if_lease_lost`); and once another worker has taken the job, the
claim's worker-id and attempt guard discards the first one's result. What remains is a database partition, a handler
that ignores the signal mid-side-effect, and a handler abandoned past
`jobs.max_runtime_seconds`.

**Yours.** Subscriber handlers must be idempotent. If running one twice would
double-charge, double-send, or double-count, that is a correctness bug in the
handler, not in the queue.

## Caller-supplied event ids

A producer may pass its own `event_id`, and the outbox keeps one row per id. An
id an attacker chooses or can guess lets one producer's event suppress another's
of the same type: if the attacker publishes first, the legitimate event reuses
the id and is refused, a denial of that event. A deterministic id is
guessable, so an id handed back as a `202` polling handle must not be what
authorizes reading the operation.

**Mitigations.** A reused id is accepted only when the stored row has the same
`event_type` and payload; otherwise it raises `ValueError` and the unit of work
rolls back. An id is at most 36 characters of lowercase `a-z`, `0-9`, `.`, `_`
and `-`, so it compares the same under every database collation and cannot carry
a line break or control character into a log line. The error names the field and
never echoes the payload. On the bus route, where nothing dedups, a reused id
never rewrites the event-log row of a durable event or of another event type.

**Yours.** Never pass untrusted input, such as an `Idempotency-Key` header, as
`event_id`. Derive it server-side, namespaced per tenant or user (for example
`uuid5` over tenant, event type and key), and authorize status lookups by owner.

## Tampering with the audit trail

**Guarded.** `jasil_audit_log` is append-only for every role but its owner: `UPDATE`, `DELETE` and `TRUNCATE` are
rejected by triggers, retention drops whole partitions through a `SECURITY DEFINER` function that refuses a cutoff
inside a floor fixed in the database, and the recommended grants give the application `INSERT` only. Signed,
hash-chained checkpoints over fixed windows, copied to a write-once sink, make a change by anyone else detectable
(`verify_checkpoints`). An audited change and its row share a transaction, so a change cannot happen unrecorded.

`audit.legal_hold` is enforced by JASIL's maintenance, not by the database: a role with `EXECUTE` on
`jasil_audit_drop_partitions` can drop partitions older than the floor during a hold. Revoke that right for the hold
when it must bind every role ([Retention](../audit.md#retention)). The S3 sink writes each checkpoint with a
conditional `PutObject`; only a bucket policy requiring that condition stops another holder of its credentials from
replacing one.

**Guarded on PostgreSQL: a second application's catalog writes.** A reader that also writes its own rows
(`grants_sql(..., reader_app_name=...)`) gets `INSERT` on the log, which the triggers keep append-only, and
`INSERT` and `UPDATE` on `jasil_audit_actions`. Row-level security limits those catalog writes to the rows whose
`app_name` is its own and to JASIL's own actions, so it cannot redefine, claim or deprecate another application's
action. JASIL enforces this with policies rather than with a `SECURITY DEFINER` routine for the catalog write. A
routine would take the caller's `app_name` as an argument, so it could not tell which application is calling unless
every role had a routine of its own. It would also have to repeat the sync in PL/pgSQL and in a MySQL procedure. The
policies bind the role to its `app_name` in the database itself, and the sync stays one portable implementation. The
trade-offs:

- the policies name the reader's role and `app_name` and JASIL's own actions, so they are rerun with `grants_sql`
  whenever one of these changes;
- the table owner, a superuser and a `BYPASSRLS` role ignore them, and any other role writing the catalog needs a
  policy of its own;
- the reader may still claim a row no application owns yet (never one of JASIL's own actions), and rewrite the
  definition of one of JASIL's own actions. Upgrade the host first, so its sync claims its rows before a second
  application starts.

Row-level security stays on when the list names no writing reader, so a role an earlier list named as the reader, and
that keeps its table grants, writes no catalog row.

The catalog only describes rows; every audit row copies its category and severity, so a rewritten definition changes
no row and no checkpoint.

**Yours on MySQL and MariaDB: a second application's catalog writes.** They have no row-level security, so there the
reader's `INSERT` and `UPDATE` on `jasil_audit_actions` cover every row. `sync_catalog()` keeps to its own rows, but a
reader running its own SQL can rewrite or deprecate another application's catalog definitions (not the log, which the
triggers keep append-only, nor the checkpoints). Pass `reader_app_name` there only for a reader you trust with the
catalog.

**Yours: default privileges.** `grants_sql` revokes on the four tables, not on the daily partitions, which are
separate tables created by `jasil_audit_ensure_partitions`. A role that inherits `ALTER DEFAULT PRIVILEGES ... GRANT
SELECT ON TABLES` for the audit schema can read a partition directly although it is refused the parent. Do not let
default privileges cover the audit schema, or revoke on the partitions after they are created.

**Yours.** Nothing stops the table owner or a database superuser: they can disable the triggers and rewrite rows,
checkpoints and chain together, and if they delete a period's checkpoints the application re-seals and signs the
rewritten rows with its own key. Against them only the external sink holds the original checkpoints. Keep the sink
and the signing key outside the database operators' reach, and reconcile the sink with the database, and verify,
somewhere they do not control. See
[Audit trail → What this does not do](../audit.md#what-this-does-not-do).

**Yours on MySQL and MariaDB.** The same guards hold there (`rev0008`), with these differences. `TRUNCATE` skips
triggers, so only the missing `DROP` privilege keeps the application from emptying the log, and a table grant cannot
take away a database-wide one: an account with `ALL` (or `DROP`, `ALTER`, `TRIGGER`) on the whole database can
truncate the log, drop its partitions or its triggers. Give the runtime, reader and maintenance accounts only what
`grants_sql(..., dialect="mysql")` lists, and nothing on `database.*`. The first partition has no lower bound, so a
row back-dated before it is accepted rather than rejected; a row added to a window already sealed fails
`verify_checkpoints`. An account that may create temporary tables could shadow `jasil_audit_log` for its own session
inside the procedures, which then fail rather than drop anything; `grants_sql` grants no `CREATE TEMPORARY TABLES`.

**Yours, too: stalling maintenance.** PostgreSQL advisory locks are open to every role that can connect,
the observability product's reader role included. Holding the key of JASIL's maintenance lock makes every
replica skip audit maintenance; holding the partition functions' lock makes them fail after their 10-second
`lock_timeout`. Where `PUBLIC` may still create tables in the audit schema, as it may in the `public` schema of a
database upgraded from PostgreSQL 14 or older, or created from such a cluster's upgraded `template1`, anyone can
also create a table under a future partition's name, which `jasil_audit_ensure_partitions` then refuses. MySQL
and MariaDB named locks (`GET_LOCK`), the `mysql-named://` maintenance lock included, are open to every account
of the server in the same way. Either way maintenance makes no
new partitions (`ensure_partitions()` does not take the maintenance lock, but it does take the functions' lock,
and raises), and once `partition_days_ahead` days pass, audited writes fail. Check the audit schema's privileges
(`\dn+` in `psql`) rather than inferring them from the server version, revoke `CREATE` on it from `PUBLIC`, keep
database logins to the roles that need them, and alert on `get_audit_health()`: a `furthest_partition_date`
closer
than `partition_days_ahead`, or a `last_checkpoint_at` falling behind, is the symptom.

## Out of scope

These are real risks that JASIL deliberately does not address, because it cannot:

| Risk | Why it is yours |
|---|---|
| Authentication and authorization on `jasil.admin` | It exposes operational data and a state-changing replay. JASIL has no notion of who is calling. |
| Serving and restricting local storage paths and URLs | They cannot expire or enforce response headers; JASIL neither runs that web server nor holds a key to sign with. Authorize every request, apply headers in the host response, and never expose a `ServeFile` filesystem path as a public URL. See [providers & backends](../providers-and-backends.md#storageprovider). |
| Namespacing keys and areas per tenant | The substrate sees opaque strings; only you know the tenancy boundary. |
| Securing the database and Redis themselves | Network policy, TLS, and credentials belong to the deployment. JASIL never creates the engine. |
| Rate limiting inbound requests | JASIL serves no requests. It provides the atomic primitives (`incr`, `set_if_absent`, `record_tiered_failure`) a limiter needs. |
| Vulnerabilities in an application *using* JASIL | Reported to that application. |

## Reporting

See [SECURITY.md](https://github.com/endurain-project/jasil/blob/main/SECURITY.md)
for the disclosure process and what is in scope.
