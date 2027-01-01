# Configuration

JASIL never reads environment variables or secret files. The host builds a
`JasilSettings` from whatever source it likes — env vars, a config file, a
secrets manager — and installs it once at startup:

```python
import jasil
import jasil.settings as jasil_settings

jasil_settings.configure(
    jasil_settings.JasilSettings(
        profile=jasil.DeploymentProfile.DISTRIBUTED,
        state_uri="redis://cache:6379/0",
        events_uri="redis://cache:6379/1",
        storage_uri="s3://my-bucket",
        lock_uri="postgres-advisory://",
    )
)
```

Every component reads the installed settings through `get_settings()`. Settings
are **immutable** — frozen dataclasses — so one component cannot mutate
configuration another has already read.

Calling `configure()` is optional. With nothing installed, `get_settings()`
returns an all-defaults instance, which is a working single-process deployment.

## Shape

Configuration is grouped by concern rather than being one flat list, so enabling
durable jobs means reading one small class instead of scanning forty unrelated
fields.

### Top level — `JasilSettings`

| Field | Default | Meaning |
|---|---|---|
| `profile` | `DeploymentProfile.LOCAL` | The deployment shape. Supplies capability-URI defaults. A name (`"distributed"`, case and surrounding space ignored) is parsed too; an unknown one raises `ValueError`. |
| `web_workers` | `1` | How many web-server worker processes you run. Drives the [consistency checks](deployment-profiles.md#consistency-checks) as much as the profile does. |
| `job_worker_mode` | `JobWorkerMode.IN_PROCESS` | Where durable-job consumers run: `in_process` (each API process calls `start_job_worker()`) or `standalone` (dedicated processes call `run_job_worker()`). A fact about the shape, not a count: **load the same value in every process.** Drives the [consistency checks](deployment-profiles.md#job-workers-are-processes-too); `standalone` requires `jobs.enabled`. A name is parsed too, as for `profile`; `jasil.profile.parse_job_worker_mode` parses an environment value. |
| `enforce_deployment_consistency` | `True` | Refuse to build a platform whose wiring contradicts its topology. `False` logs the issues as warnings instead. |
| `data_dir` | `"data"` | Root directory for the local storage backend. |
| `state_uri` | `None` | `memory://`, or `redis://` / `rediss://` / `unix://`. |
| `storage_uri` | `None` | `local://` or `s3://`; `none://` disables storage. |
| `events_uri` | `None` | `memory://`, or `redis://` / `rediss://` / `unix://`; `none://` disables the event bus (and realtime, unless `realtime_uri` is set). |
| `lock_uri` | `None` | `noop://`, `postgres-advisory://` on PostgreSQL, or `mysql-named://` on MySQL and MariaDB. Nothing may follow `://`: the lock uses the engine you configured. |
| `realtime_uri` | `None` | `memory://`, `redis://` / `rediss://` / `unix://`, or `none://` to disable realtime: the channel carrying [realtime hints](providers-and-backends.md#realtimeprovider) to every process. Unset, it follows the resolved `events_uri` in every profile, so it is `memory://` under the `local` defaults and the event bus's Redis otherwise. `memory://` is refused in a multi-process deployment. |
| `realtime_channel` | `"jasil:realtime"` | The Redis Pub/Sub channel carrying realtime hints. Pub/Sub channels are server-wide (the database number does not separate them), so deployments sharing one Redis server must set different channels. Ignored for `memory://`. |
| `events_stream` | `"jasil:events"` | The Redis Stream key carrying best-effort events. Streams live in one Redis database, so two deployments sharing a database must use different streams. Must not be empty for Redis, checked when the platform is built (as is `events_group`); ignored for `memory://`. |
| `events_group` | `"jasil"` | The Redis consumer group the event bus reads as. Replicas of one deployment share it, so each event is handled once; deployments reading the same stream must not. Must not be empty for Redis, checked when the platform is built; ignored for `memory://`. |
| `jobs` | `JobSettings()` | Durable-job pipeline. |
| `event_log` | `EventLogSettings()` | Observability trail. |
| `audit` | `AuditSettings()` | [Audit trail](audit.md). |
| `geocoding` | `GeocodingSettings()` | Reverse-geocoding backend. |
| `storage` | `StorageSettings()` | Options of the `local://` storage backend. |
| `mail` | `MailSettings()` | Outbound mail backend. |
| `network` | `NetworkSettings()` | Outbound egress. |
| `weather` | `WeatherSettings()` | [Weather](providers-and-backends.md#weatherprovider) backend. |
| `isolation` | `IsolationSettings()` | [Isolated execution](providers-and-backends.md#isolationprovider). |

### `JobSettings`

| Field | Default | Meaning |
|---|---|---|
| `enabled` | `False` | Route events through the outbox instead of the bus. |
| `lease_seconds` | `300` | How long a worker may go **silent** before the reaper may reclaim the jobs it holds. A running worker renews its leases on every heartbeat, so this is not a cap on handler runtime. At least three `heartbeat_interval_seconds`. |
| `max_runtime_seconds` | `1800` | The longest a single handler is kept leased. Past it the job is abandoned to the reaper, the handler is signalled (`jasil.jobs.lease_lost`), and the rest of the batch is released. Not below `lease_seconds`. |
| `batch_size` | `20` | Maximum rows claimed or relayed per pass, 1 to 1000. |
| `backoff_base_seconds` | `60` | First retry delay; doubles per attempt. At least 0. |
| `backoff_max_seconds` | `3600` | Ceiling for the exponential backoff. Not below `backoff_base_seconds`. |
| `defer_max_seconds` | `86400` | Furthest ahead a handler may [defer itself](durable-jobs.md#deferring-a-job) with `DeferJob`, or wait between passes with [`ContinueJob`](durable-jobs.md#continuing-a-job); a later instant is clamped to it (jitter included). |
| `max_deferrals` | `100` | Deferrals a job's handler may take, at least 0. The next `DeferJob` is then an ordinary failure, so a job cannot defer forever. Deferrals through a [storage or database outage](durable-jobs.md#storage-and-database-outages) do not count. |
| `max_continuations` | `10000` | Continuations a job may take, at least 0. The next `ContinueJob` is then an ordinary failure, so a job cannot continue forever. |
| `poll_interval_seconds` | `5.0` | Idle wait between empty polls; greater than zero. |
| `record_attempts` | `True` | Write one `jasil_job_attempts` row per attempt to run a job: worker, timing, outcome, error. `False` skips every attempt write and the attempt-derived admin fields read `None`. See [Job attempts](observability.md#job-attempts). |
| `heartbeat_interval_seconds` | `15.0` | Interval between worker heartbeats. Each beat renews the leases the worker holds and refreshes its registry row. The default stale threshold is three intervals. Greater than zero. |
| `max_attempts` | `5` | Attempts before a job is dead-lettered; at least 1. |
| `retention_days` | `30` | Age at which relayed outbox rows, completed jobs, their attempt history, and stopped/stale worker rows are pruned. A job's history goes after the job row itself is pruned; pending, claimed and dead-lettered jobs keep theirs. `<= 0` disables. |
| `outage_defer_max_seconds` | `86400` | How long a job whose handler cannot reach storage or the database is [deferred instead of failed](durable-jobs.md#storage-and-database-outages), counted from its first such deferral. Past it each outage error is an ordinary failure. `0` fails every outage error as before. |

Every range above is checked when the object is built, so a value the pipeline cannot honour raises `ValueError` where you configure JASIL, not when a worker starts. Durations (`lease_seconds`, `max_runtime_seconds`, `backoff_*_seconds`, `defer_max_seconds`, `outage_defer_max_seconds` and the two intervals) are at most one year (`31536000` seconds), and `retention_days` at most `36500`.

### `EventLogSettings`

| Field | Default | Meaning |
|---|---|---|
| `enabled` | `False` | Record every event's lifecycle to `jasil_event_log`. |
| `retention_days` | `30` | Age at which trail rows are pruned. `<= 0` disables; at most `36500`. |

Both `jobs.enabled` and `event_log.enabled` default to **off**, because both
write to the database. A library should not start writing to your database
because you installed it.

### `AuditSettings`

The [audit trail](audit.md). Unlike the two above it defaults to **on**, because it writes nothing until the host
calls `stage` or `record_detached`. Numeric values are checked when the object is built (a bad one raises
`ValueError`), and so is `signing_key`; `external_sink_uri` is checked when `build_platform` constructs the audit
sink.

| Field | Default | Meaning |
|---|---|---|
| `enabled` | `True` | Write audit rows. `False` still validates every call, then writes nothing; maintenance does nothing. |
| `retention_days` | `90` | Age at which whole daily partitions are dropped. `<= 0` keeps every row. When positive it must be at least `retention_floor_days`; at most `36500`. Your deployment profiles map onto this value; JASIL supplies only the neutral default. |
| `retention_floor_days` | `30` | The youngest cutoff the database-side guard `jasil_audit_drop_partitions` accepts. **Baked into the function when migration `rev0006` runs**; changing the setting later does not change the guard (see [the retention floor](audit.md#the-retention-floor)). Between `1` and `36500`. |
| `legal_hold` | `False` | Suspend all pruning. |
| `partition_days_ahead` | `7` | Days of daily partitions maintenance keeps created ahead of today (PostgreSQL). A row whose day has none is rejected, so this is the margin by which maintenance may stop. Between `1` and `366`. |
| `checkpoint_window_minutes` | `15` | Length of a tamper-evidence window. At least `1`, and it must divide a day (1440). |
| `checkpoint_grace_minutes` | `5` | How long past its end a window waits before it is sealed. At least `0`; longer than your longest audited transaction plus replica clock skew. |
| `signing_key` | `None` | Ed25519 private key, base64 of the 32 raw bytes. `None` writes unsigned, hash-chained checkpoints. A value that is not base64 of 32 bytes raises `ValueError` when the settings are built. Needs `jasil[audit]`. Not shown in `repr`. |
| `external_sink_uri` | `None` | `file:///directory` or `s3://bucket/prefix`: a write-once copy of every checkpoint kept outside the database. |
| `max_details_bytes` | `4096` | Largest serialized `details` payload a row may carry. At least `1`. |
| `app_name`, `app_version` | `None` | Stamped on every row. At most `100` and `50` characters; a longer value raises `ValueError` when the settings are built. |

### `GeocodingSettings`

| Field | Default | Meaning |
|---|---|---|
| `uri` | `None` | `nominatim://host[:port][/path]`, `photon://…` or `pelias://…` (HTTPS), or `nominatim+http://…`, `photon+http://…` or `pelias+http://…` (cleartext, for a self-hosted instance on a private network: refused for a host that resolves to any public address, and a private host must also be listed in `network.ssrf_allowed_hosts`). The scheme names the API the server speaks, not the vendor. The path is what comes before `/reverse`, which JASIL appends: ASCII letters, digits and `-._~`, with no `.` or `..` segment. No userinfo, query or fragment. The host is SSRF-checked. Unset disables the capability; so does any value that cannot be used, which is logged. |
| `rate_limit` | `1.0` | Maximum requests per second to the upstream, for every process sharing the platform's state: with Redis state the whole deployment, with `memory://` the one process. Set it to the provider's limit (Nominatim's public instance allows one request a second). `<= 0` disables throttling; a rate below one request a day disables geocoding, logged. See [One rate limit for the whole deployment](providers-and-backends.md#one-rate-limit-for-the-whole-deployment). |
| `credential` | `None` | The [`GeocodingCredential`](#geocodingcredential) the server requires. One that cannot be used disables geocoding, logged. |
| `user_agent` | `"jasil (ReverseGeocoding)"` | Nominatim's usage policy requires an identifying value — set your own. A line break, a character outside Latin-1 or a leading space cannot be sent, and disables geocoding, logged. |

### `GeocodingCredential`

| Field | Default | Meaning |
|---|---|---|
| `placement` | required | `"header"` or `"query"`: where the server expects the secret. Prefer `"header"` where it takes both, since a URL reaches more logs. |
| `name` | required | The header or query parameter name. There is no default, because services differ. Refused when it is not a valid header name, or is reserved for the request itself: the headers `Host`, `User-Agent`, `Content-Length`, `Transfer-Encoding` and `Connection`, or the parameters `lat`, `lon`, `format`, `point.lat`, `point.lon` and `size`. |
| `value` | required | The whole value, including a scheme such as `Bearer`. Printable ASCII with no space around it. Not shown in `repr`. |

A credential is never sent in cleartext: with a `+http` scheme it disables geocoding, so a
self-hosted server that requires a key needs TLS, on a private network too.
See [Servers that need a key or a path](providers-and-backends.md#servers-that-need-a-key-or-a-path) for examples.

### `WeatherSettings`

| Field | Default | Meaning |
|---|---|---|
| `uri` | `None` | The service and, for Open-Meteo, optionally a host of your own; see the table below. Unset disables the capability; so does any value that cannot be used, which is logged. |
| `api_key` | `None` | The service's key. Printable ASCII with no space around it; an empty string is refused, so pass `None` for no key. Visual Crossing works without one, but not for software that others install: see [The services](providers-and-backends.md#the-services). One that cannot be used, or is combined with `open-meteo+http://`, disables weather, logged. Not shown in `repr`. |
| `rate_limit` | `1.0` | Maximum requests per second to the service, shared like [`geocoding.rate_limit`](#geocodingsettings). `<= 0` disables throttling; a rate below one request a day disables weather, logged. |
| `daily_limit` | `1000` | Most requests per UTC day, shared in the same way. A lookup past it is deferred to the next UTC midnight. `0` means no limit; a negative value disables weather, logged. Visual Crossing bills by the hour returned, not by the request, so its free plan needs a lower one. OpenWeather bills for more than 1,000 a day. See [A limit on the day's requests](providers-and-backends.md#a-limit-on-the-days-requests). |
| `user_agent` | `"jasil (Weather)"` | Sent with every request. Set your own. A line break, a character outside Latin-1 or a leading space cannot be sent, and disables weather, logged. |

| `uri` | Service |
|---|---|
| `open-meteo://` | Open-Meteo's hosted service. With an `api_key` JASIL uses its customer hosts. Naming `customer-api.open-meteo.com` without a key disables weather, logged. Its other hosts, such as the archive's, cannot be named. |
| `open-meteo://host[:port][/path]` | An Open-Meteo server of your own, over HTTPS. The path is what comes before `/v1`, under the same rules as in `geocoding.uri`. The host is SSRF-checked. |
| `open-meteo+http://host[:port][/path]` | The same in cleartext, for a private network only: refused for a host that resolves to any public address, and a private host must also be listed in `network.ssrf_allowed_hosts`. |
| `visual-crossing://` | Visual Crossing. Any other host is refused. |
| `openweather://` | OpenWeather, through its One Call API 4.0. Needs an `api_key` with the One Call subscription; without a key weather is disabled, logged. Any other host is refused. |

### `StorageSettings`

Settings of the `local://` backend; `s3://` takes none.

| Field | Default | Meaning |
|---|---|---|
| `local_url_prefix` | `""` | URL path prefix of the links `local://` builds, for a host serving the data directory under a path such as `/media`. |
| `local_plain_areas` | `frozenset()` | Areas intentionally stored as browsable files at `{data_dir}/{area}/{key}`. Other areas stay in the private hashed layout, and other files under `data_dir` cannot be served as objects. Ignored for `s3://`. |

### `MailSettings`

| Field | Default | Meaning |
|---|---|---|
| `uri` | `None` | `memory://`, `smtp://host[:port]` (STARTTLS, port 587) or `smtps://host[:port]` (implicit TLS, port 465). Unset disables mail: `send` raises `MailNotConfiguredError`. No userinfo, path, query or fragment. The host is a DNS name or an IP literal. `memory://` is refused in a multi-process deployment. |
| `secure` | `True` | Verified TLS. `False` allows cleartext `smtp://` and only to a host that resolves exclusively to private, loopback or link-local addresses (re-checked on every send, and the connection is pinned to the checked addresses, tried in order; the shared address space `100.64.0.0/10` used by carrier-grade NAT and Tailscale is not private for this purpose), with no `username` / `password`; anything else, including `memory://`, fails `build_platform`. |
| `from_address` | `""` | `"addr"` or `"Name <addr>"`: the default sender, used when a `MailMessage` sets no `from_address`. Required for the SMTP schemes. Independent of `username`. |
| `username` | `None` | SMTP login. Must be set together with `password`. |
| `password` | `None` | SMTP password. Hidden from `repr`. |
| `ehlo_hostname` | `None` | Name announced in `EHLO`. Defaults to the machine's hostname; set a fully qualified one for a relay that rejects a bare name. |

Host names follow RFC 1123, so a name with an underscore (some Docker Compose
service names) is refused for `uri` and `ehlo_hostname`; use an IP literal or a
network alias without one.

A bad value fails `build_platform` with `ValueError`; no connection is attempted
at startup, so a mail server that is down does not block boot. With
`secure = False` the host is resolved at startup to confirm it is private, so
that one case does need a working DNS resolver to boot.

### `NetworkSettings`

| Field | Default | Meaning |
|---|---|---|
| `ssrf_allowed_hosts` | `()` | Hostnames and CIDRs exempt from the SSRF address denylist. |

### `IsolationSettings`

| Field | Default | Meaning |
|---|---|---|
| `uri` | `None` | `process://` runs each call in a child process killed at its timeout; `inline://` runs it in the calling thread with no timeout or memory limit, for development and tests. Unset resolves to `process://` in every profile (`JasilSettings.resolved_isolation_uri`). The scheme alone: `process://host` is refused, and so is a value without `://`. `inline://` is refused in a multi-process deployment. |
| `preload` | `()` | Modules the `process://` fork server imports once when it starts, so each child starts with them loaded. See [Preloading modules](providers-and-backends.md#preloading-modules). |

## Capability URIs

Each capability resolves its backend by URI scheme, independently of the profile:

| Capability | Schemes |
|---|---|
| `state_uri` | `memory://`, `redis://`, `rediss://`, `unix://` |
| `storage_uri` | `local://`, `local://<path>`, `s3://<bucket>[/<prefix>][?region=...&endpoint_url=...]`, `none://` (disabled) |
| `events_uri` | `memory://`, `redis://`, `rediss://`, `unix://`, `none://` (disabled) |
| `realtime_uri` | `memory://`, `redis://`, `rediss://`, `unix://`, `none://` (disabled); unset, it follows `events_uri` |
| `lock_uri` | `noop://`, `postgres-advisory://`, `mysql-named://` |
| `isolation.uri` | `process://`, `inline://`; unset, `process://` in every profile |

An unrecognised scheme raises `ValueError` at startup. Failing to start beats
silently running on the wrong backend.

### Profile defaults

Leaving a URI unset falls back to the profile's default:

| Profile | `state` | `storage` | `events` | `lock` |
|---|---|---|---|---|
| `local` | `memory://` | `local://` | `memory://` | `noop://` |
| `distributed` | **required** | **required** | **required** | **required** |
| `custom` | **required** | **required** | **required** | **required** |

!!! danger "Non-local profiles refuse to guess"
    A Redis host or bucket name cannot be inferred, and defaulting to a
    process-local backend across replicas would mean each one silently keeping
    its own copy of state that is supposed to be shared. So an unset URI under
    `distributed` or `custom` raises `ValueError` at startup rather than
    starting a deployment that looks healthy and is not.

## Runtime sources

Everything above is read once, at startup. Mail, geocoding and weather can instead follow
settings a host's operators edit while it runs (stored in the host's database,
say), without a restart. The host supplies a callable that returns the current
settings; JASIL decides when to rebuild the backend, caches it, reports it, and
defines what happens when something fails. JASIL learns nothing about where the
settings are stored, how they are encrypted or who edits them.

```python
from jasil.settings import RuntimeSources

platform = jasil_container.build_platform(settings, sources=RuntimeSources(mail=load_mail))
```

`load_mail` is a plain callable returning a `MailSettings`; `geocoding=` and `weather=` take
one returning a `GeocodingSettings` or a `WeatherSettings`. A capability with a source ignores
`JasilSettings.mail` / `.geocoding` / `.weather`; a capability without one is built once from them, exactly as before.

### The contract

- **Called on every use** of the provider: every `send`, `reverse` and `lookup`. There is
  no refresh interval, so the host owns making the call cheap. A process-local
  cache with a short expiry is the usual shape; a version stamp the host bumps on
  save and checks with one cheap read works too. Each process must notice an
  edit on its own: JASIL has no push invalidation.
- **Not called by `build_platform`.** The host may not be able to read its store
  yet (migrations have not run). The first call is the first `send`, `reverse` or `lookup`.
- **May raise.** The failure table below says what happens.
- Called outside JASIL's lock, from whichever thread is sending.

JASIL compares what the source returns with what the cached backend was built
from (including the mail `password`, the geocoding credential and the weather key, which are hidden from `repr` but still
compared), and rebuilds only on a difference. The result of a build, backend or
rejection, is cached, so a bad configuration is logged once per change and not on
every call. The same bad value arriving again after a different one is logged
again.

### Failure behaviour

| Situation | Mail | Geocoding |
|---|---|---|
| The source raises, and the last build produced a working backend | That backend is used, **including its credentials, for as long as the source keeps failing**: revoking them in a store that is down does not take effect until it answers. A warning logs on the first failure of a run, debug after, until the source works again. | Same. |
| The source raises, and there is no working backend (never loaded, or the last settings were rejected) | `send` raises `MailError("Mail settings could not be loaded")`, retryable, the original exception deliberately not chained (its text may carry a secret). | `reverse` returns `None`; `lookup` returns a `retry_at` 30 seconds ahead. |
| The settings are invalid | `send` raises `MailNotConfiguredError` whose message carries the reason (never a setting's value), also logged once. The previous backend and its credentials are **never** reused. | `NullGeocoding`; the reason is logged once, as at startup. |
| The relay or geocoding host does not resolve (mail `secure=False`, geocoding) | `send` raises a plain `MailError`, retryable. The build is retried after 30 seconds, not remembered as a rejection. | `reverse` returns `None` and `lookup` a `retry_at` 30 seconds ahead; the build is retried after 30 seconds. |
| The settings are unset (`uri` empty) | As `NullMail`: `send` raises `MailNotConfiguredError`. | As `NullGeocoding`. |

Weather behaves as geocoding's `lookup` does in every row, with `NullWeather` for `NullGeocoding`.
Only a custom `open-meteo://` host is resolved; the services' own hosts are not.

Both mail errors have no SMTP status, so a durable job retries either one.

### Consistency on every rebuild

The startup deployment-consistency check ignores `settings.mail` when mail has a
source, since that value is not what will be used. The same rule runs on every
rebuild instead: a `memory://` URI arriving from the source in a multi-process
deployment is rejected (`MailNotConfiguredError`) when
`enforce_deployment_consistency` is on, and built with a warning when it is off.
A runtime edit cannot bypass the rule.

### Validating on save

`jasil.settings.mail_problems(mail_settings)` lists every problem with a
`MailSettings` without building a backend, one `MailProblem(code, field, message)`
each, so an admin form can reject a bad edit instead of storing it. It is the same
set of rules the builder applies. With `secure=False` on `smtp://` it resolves the
host to confirm it is private, so it needs a working resolver. The messages never
echo a value. The one rule it leaves out is the multi-process `memory://` one,
which needs the topology.

### Good to know

- A geocoding rebuild creates a new `HttpGeocoding` on the same rate gate in the
  platform's state, so an edit does not reset the rate budget.
- A weather rebuild likewise keeps the service's rate and daily budgets, unless the edit changes the service or its
  host. Adding a key to `open-meteo://`, or removing it, does: its customers have a host of their own.
- A `memory://` mail source gets a fresh, empty outbox on every rebuild.
- A rebuild happens under a lock, once per change, so concurrent senders wait for
  it. For `secure=False` that includes one DNS lookup.
- Nothing is held open between uses, so `Platform.close()` has nothing extra to release.

### What is not reloadable

State, storage, events, the lock and realtime describe the deployment's shape:
which processes exist and what they share. Changing one under a running process
would silently split it from its peers, so they stay static and a change needs a
deploy. Mail, geocoding and weather are leaves: nothing depends on their identity.

## Host integration

Three seams the host wires once at startup, in this order:

```python
import jasil.correlation as correlation
import jasil.orm as jasil_orm
import jasil.settings as jasil_settings

# 1. The ORM: you own the base and the engine.
jasil_orm.map_models(Base)
jasil_orm.configure_sessionmaker(sessionmaker(bind=engine))

# 2. Settings.
jasil_settings.configure(jasil_settings.JasilSettings(...))

# 3. Optional: where the correlation id comes from.
correlation.configure_provider(my_middleware.get_request_id)
```

A host that uses the audit trail then runs the JASIL migrations, calls `jasil.audit.ensure_partitions()`, and only after
that writes audit rows; see [Startup order](audit.md#startup-order).

`map_models` must run **before any JASIL model module is imported** — importing
one beforehand raises a `RuntimeError` telling you so.

In practice that constrains the model modules and the internals that use them:

| Module | Safe to import at module scope? |
|---|---|
| `jasil.jobs.models`, `jasil.event_log.models`, `jasil.audit.models`, `jasil.jobs.crud`, `jasil.event_log.crud` | **No** — import them inside a function, or after `map_models` has run. |
| The durable-job and event-log internals: `jasil.jobs.runner`, `worker`, `heartbeat`, `relay`, `outbox`, `dead_letter`, and `jasil.event_log.recorder` | **No**, for the same reason. |
| everything else, including `jasil.audit`, `jasil.publisher`, `jasil.retention`, `jasil.jobs.service`, `jasil.jobs.registry`, `jasil.admin`, `jasil.migrations`, `jasil.container`, `jasil.deps`, `jasil.testing` | Yes, from anywhere. |

That split matters because `jasil.publisher` is imported by every module that
publishes an event, deep in your import graph and long before any startup hook
runs. It defers its model imports so `from jasil.publisher import publish` at the
top of a domain module always works.

### Databases

JASIL runs its whole suite against **SQLite**, **PostgreSQL** and **MySQL** on
every change, so all three are supported rather than merely expected to work.
JASIL never creates the engine — whichever you hand it through
`configure_sessionmaker` is the one it uses.

A host with several databases can route engines with
`sessionmaker(binds={Base: engine, OtherBase: other_engine})` instead of one
`bind=`. JASIL's tables then go to the engine the rules give the base you passed
to `map_models`, and so do its raw SQL, its dialect checks and the engine the
`postgres-advisory` or `mysql-named` lock connects with. Keep them on the database of the domain
tables that publish events: the outbox row commits atomically with your change
only when both are in the same database.

What differs between them is handled internally, but two consequences are worth
knowing:

| | Consequence |
|---|---|
| **`FOR UPDATE SKIP LOCKED`** | Available on every supported PostgreSQL, MySQL and MariaDB version. Where it is missing (MySQL before 8.0.1, MariaDB before 10.6), concurrent workers and relayers fall back to a compare-and-set claim plus the idempotent fan-out, which is correct but does more redundant work. |
| **Timestamp precision** | JASIL's timestamp columns keep microseconds on every database: `DATETIME(6)` on MySQL and MariaDB once migration `rev0012` has run. Before it they are `DATETIME`, which stores whole seconds and *rounds*, so a persisted timestamp can differ from the one written by up to half a second, in either direction. |

### Logging

There is nothing to configure. JASIL uses `logging.getLogger(__name__)`
throughout, so records propagate to whatever handlers you have already
configured. Structured fields arrive via `extra`.

### Correlation ids

With no provider installed, `jasil.correlation` uses a module-local context
variable you can set yourself:

```python
correlation.set_correlation_id(request_id)
```

A provider that raises is treated as "no id" rather than propagating — a
correlation id is diagnostic metadata and must never break publishing.

Work that runs outside the request it belongs to opens a scope, which wins over
both the provider and the context variable until the block ends. `None` means
the block has no id. Durable job handlers already run in one, under the request id
of the event that queued them (see [Durable jobs](durable-jobs.md#the-context-a-handler-runs-in)):

```python
with correlation.correlation_scope(request_id):
    ...
```
