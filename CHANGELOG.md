# Changelog

All notable changes to JASIL are documented here.

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

What counts as a breaking change — and what does not — is defined in [API stability](docs/api-stability.md). In short: the `jasil` namespace, the capability provider protocols, the event envelope, the capability URI schemes, and the database schema of JASIL's own tables are covered by SemVer; anything under `jasil._core`, log message text, and the wording of error messages are not.

## [0.34.0] - 2027-01-01

This release adds hourly weather, from Open-Meteo, Visual Crossing or OpenWeather, and fixes faults in reverse geocoding that lost lookups for good or stopped the application from starting. Nothing existing is removed, and there is no migration to run.

### Added

- **`Platform.weather`**, a `jasil.providers.WeatherProvider`. `lookup(latitude, longitude, start, end, *, max_wait_seconds, reservation_key=None)` returns a `WeatherOutcome`: an `HourlyWeather` for each hour that overlaps the span, the service that answered, or when to ask again. It is off until `weather.uri` is set, and a bad setting disables it and logs why, as for geocoding. A lookup covers at most `MAX_WEATHER_SPAN`, 12 hours. See [WeatherProvider](docs/providers-and-backends.md#weatherprovider).
- **`jasil.settings.WeatherSettings`** and **`JasilSettings.weather`**, with the `open-meteo://`, `open-meteo+http://`, `visual-crossing://` and `openweather://` schemes. `daily_limit` caps the requests of a UTC day across the deployment, 1,000 unless you change it. See [Configuration](docs/configuration.md#weathersettings).
- **`RuntimeSources.weather`**, to follow weather settings edited at runtime, and **`jasil.deps.get_weather`**.
- **The `weather` extra**, with the same packages as `geocoding`. `all` already has them.

The services require you to credit them where you show their data, and each lookup gives them a place and a time: see the [integration checklist](docs/security/integration-checklist.md#outbound-egress) before turning weather on.

### Changed

- **Higher minimum dependency versions for four extras**: `boto3>=1.45.8` (`s3`), `psycopg[binary]>=3.3.11` (`postgres`), `apscheduler>=3.11.4` (`jobs`) and `fastapi>=0.168.5` (`fastapi`); `all` follows.
- Refreshed the locked dependency graph, in all extras and groups, to the newest releases allowed by the supply-chain cooldown, and raised the changed direct minimums to their locked versions. Every pinned GitHub Action, and the uv that builds the release (0.14.0), was already on its newest release.

### Fixed

- **A `geocoding.user_agent` that cannot be sent disables geocoding and logs why.** With a line break, a character outside Latin-1 (such as an en dash) or a leading space, every lookup failed before it left and was a final answer of no place, while the startup log said geocoding was enabled. Any other text is still sent as it is.
- **A geocoding setting of the wrong type disables geocoding and logs which**, instead of failing `build_platform` with a `TypeError` or `AttributeError`: for example a `rate_limit` read from the environment as text, `geocoding=None`, or a `network.ssrf_allowed_hosts` that is `None` or holds an entry that is not text. That includes some values that used to work: a `network.ssrf_allowed_hosts` that is one string or a generator instead of a tuple, a `user_agent` of `None`, which sent the HTTP library's own (leave the field out for JASIL's default), a `user_agent` of `bytes`, and a `rate_limit` that is neither an `int` nor a `float`, such as a `Fraction`. A `rate_limit` of NaN, which used to turn throttling off, disables geocoding too.
- **A geocoding request the server answers with 408 (request timeout) is worth repeating**: `lookup` returns a `retry_at` 60 seconds ahead, as for any other timeout, where it used to be a final answer of no place.
- **A geocoding request cut off by the 30-second deadline is always worth repeating.** When the server had declared no length for its answer, or never finished its headers, the cut looked like an empty answer, and `lookup` returned a final answer of no place instead of a `retry_at`.
- **Geocoding configured without the `geocoding` extra is disabled, and the log names the extra.** The startup log used to say it was enabled, and every lookup then failed.
- **The body of a redirect is no longer read as a geocoding answer.** A redirect was never followed, but one with a body in the right shape gave a place. It is now final, as documented, and logged with its status.
- **The body of a redirect from a geocoding server is no longer downloaded.** It was read whole into memory, past the 1 MiB cap on an answer, so a hostile or compromised server could exhaust a worker's memory.
- **A callable in `RuntimeSources` that is false is followed**, such as a cache that is empty when the platform is built. Mail and geocoding used the static settings instead.

## [0.33.0] - 2026-12-23

This release makes JASIL work with any reverse geocoding server that speaks the Nominatim, Photon or Pelias API, gives MySQL and MariaDB a coordination lock, and fixes failures that went unreported or appeared only when two calls overlapped, in audit, jobs, events and storage.

**It is breaking for some hosts**; read **Upgrading** if yours:

- uses geocode.maps.co, or sets `GeocodingSettings.api_key`;
- sets `lock_uri="postgres-advisory://"` on a database other than PostgreSQL, or a `storage_uri` or `lock_uri` that is not a plain `scheme://...` value;
- builds `AuditFilters` from request input;
- still uses what 0.8 and older releases needed: `local_legacy_layout`, an event recorder of its own, `JobHandlerRegistry.queue_assignments()`, or running 0.7 processes.

**A host on MySQL or MariaDB with separate database roles must check its audit grants now, whether or not it upgrades**: see the first item of **Upgrading**. There is no migration to run.

### Added

- **`pelias://` and `pelias+http://`**, for a server that speaks the Pelias API, such as `pelias://api.geocode.earth/v1`.
- **`geocoding.uri` takes a path**, such as `photon://app.chibigeo.com/v1/photon`. JASIL appends `/reverse` to it. The rate limit is still shared per service and host, whatever the path.
- **`jasil.settings.GeocodingCredential(placement, name, value)`** and **`GeocodingSettings.credential`**: a secret sent with every geocoding request, in a header or a query parameter of the given name. One that cannot be used, or is combined with a cleartext `+http` scheme, disables geocoding and logs why. See [Servers that need a key or a path](docs/providers-and-backends.md#servers-that-need-a-key-or-a-path).
- **`lock_uri="mysql-named://"`**, a coordination lock for MySQL and MariaDB, built on `GET_LOCK`. Until now a deployment of several processes on those databases had no lock that worked: `noop://` is refused there and `postgres-advisory://` runs PostgreSQL functions. See [LockProvider](docs/providers-and-backends.md#lockprovider).
- **`jasil.jobs.raise_if_lease_lost()`** and the **`LeaseLostError`** it raises: a handler that loops calls it between units of work, to stop once its job has lost its lease and have the job retried. Use it instead of returning when `lease_lost()` is true, as the documentation used to advise: the worker may still hold the job then, and returning marks it completed with work left undone. See [Long-running handlers](docs/durable-jobs.md#long-running-handlers).

### Changed

- **BREAKING: `build_platform` refuses three kinds of `storage_uri` and `lock_uri` that it used to accept**, with a `ValueError`; see **Upgrading**:
  - `postgres-advisory://` on a database other than PostgreSQL. The platform was built, and then every retention prune and audit maintenance run failed when it took the lock.
  - Either URI without `://`, such as `local` or `noop`. It was accepted, but the startup check that refuses local storage on several nodes, or no lock across several processes, did not recognise it, so such a deployment started.
  - A `lock_uri` with anything after `://`, such as `postgres-advisory://user:password@host/db`. The address was ignored: the lock always uses the engine the host configured. The error does not quote it.
- **BREAKING: `jasil.audit.AuditFilters` refuses a filter it does not know** with a Pydantic `ValidationError`. A misspelled filter was ignored, so the page listed rows it should have left out.
- **BREAKING: `EventRecorder.record_queued_in(event, db)` is a required method of the protocol** and replaces `record_queued(event)`, which is removed. It stages the `queued` row on the caller's session. It was optional, and the publisher fell back to `record_queued` without it.
- **A pending job that a selective worker takes from the `default` queue keeps `default` as its queue.** The worker still adopts the `default` rows of its subscribers on every claim, but no longer moves them to the subscriber's queue once at startup, so the job, its attempts and the summaries show `default`, and the adopted rows of all its queues share one turn in the queue rotation.
- The startup line that reports geocoding as enabled names the host, no longer the whole URL.

### Removed

- **The `geocode://` scheme.** geocode.maps.co speaks the Nominatim API, so it is now `nominatim://geocode.maps.co`.
- **`GeocodingSettings.api_key`**, replaced by `credential`.
- **`StorageSettings.local_legacy_layout`.** Objects in the flat `{data_dir}/{area}/{key}` layout, written by 0.3 and earlier, are read only in areas listed in `local_plain_areas`.
- **Reading version 1 realtime envelopes**, which only 0.7 writes. They are logged and ignored, like any other unknown version.
- **`JobHandlerRegistry.queue_assignments()`**, which only the removed startup step used.

### Fixed

- **On MySQL and MariaDB, audit maintenance no longer takes a partitioned log for a plain table when its account lost the `EXECUTE` grants**, as it does when `rev0015` recreates the procedures. `ensure_partitions()` returned without creating a partition, and each retention pass recorded an `audit.retention.prune` entry for a prune that then failed. Both now fail with the server's `execute command denied`.
- **`verify_checkpoints` checks every window that overlaps the range**, not only the ones that lie wholly inside it. A window that crossed the boundary of two consecutive ranges was checked by neither, so a change to its rows went unreported, and a range inside one window was `ok` without checking anything. Such a window is now checked whole and is in both reports. If you verified a longer history in parts whose boundaries were not window boundaries, verify it again.
- **Audit `details` given as an instance of a subclass of the action's `details_model` store only the fields that model declares.** The fields added by the subclass were stored as well, although undeclared keys are documented as dropped.
- **On MySQL and MariaDB, the filters of the audit and admin functions match the exact text**: `list_entries`, `summary(app_names=...)`, `list_jobs`, `list_events`, `list_attempts` and `replay_dead_letter_jobs`. They ignored case and accents, so a filter on the scope `acme` also returned the rows of `ACME`, and a replay could also requeue the jobs of a subscriber whose name differs only in case.
- **The startup pass of `schedule_retention_maintenance` and `schedule_audit_maintenance` runs even when the scheduler starts late.** If that was more than a second after the call, APScheduler skipped the pass. The next retention prune was then a day away, so a process redeployed daily might never prune. A later pass that is delayed now runs too.
- **On MariaDB 11.8 or newer, the outcome of a job is recorded even when the heartbeat writes to the same job at that moment**, to renew its lease or to close an attempt that outran `jobs.max_runtime_seconds`. The database refused the write with error 1020, and the job stayed claimed until its lease expired.
- **A job or event error that holds a NUL character or an unpaired surrogate is stored**, with those characters replaced by U+FFFD. PostgreSQL refuses the first and no database driver encodes the second, so the failure was not recorded and the job stayed claimed until its lease expired. An unpaired surrogate in the user agent or IP address of an `AuditContext` is replaced in the same way.
- **A failed `publish(db=...)` no longer costs the caller its pending changes.** When PostgreSQL refused the event, for example for a NUL character in the payload, the caller's transaction was left aborted: the next query failed, and a commit appeared to succeed but discarded the changes. The event is now staged in a savepoint, so the transaction stays usable, as documented. An event that failed after its outbox row was staged also no longer leaves that row behind.
- **The Redis event consumer survives any error while it reads or acks**, such as an entry that is not valid UTF-8. An error that did not come from the Redis client ended its thread, and the process handled no more events until it restarted.
- **Local storage: saves, deletes and reads of one key that overlap no longer fail**, in one process or several. They could raise `StorageBackendUnavailableError` when a delete removed a file or directory that another call was using, and a save could leave a stray identity file behind. An object now appears and disappears as a whole: deleting one that another call is deleting succeeds, and reading it reports it missing. The layout on disk is unchanged.
- **Local storage: `cleanup_uploads` removes the temporary files that a crash left in any area**, not only in the plain ones. The others are now staged under `.jasil-upload-sessions` too. Files that earlier releases left beside an object, named `.object.` or `.key.` and 32 hexadecimal digits, are not removed.
- **Local storage: deleting a key too long for the filesystem from a plain area does nothing**, like deleting any other missing object. It raised `StorageBackendUnavailableError` marked transient, so a job that retries an outage retried it for nothing.
- **S3: a conflict with a concurrent request (`ConditionalRequestConflict`, `OperationAborted`) is marked transient**, so a durable job waits and retries it as an outage. It was marked as a refusal.
- **`InProcessRealtime(max_bytes=...)` delivers a hint over the default 4096 bytes when the cap allows it.** The hint was accepted and then dropped with a warning.
- **`repr(JasilSettings(...))` no longer shows `lock_uri`**, which may hold a password, like the other capability URIs.

### Upgrading

- **A host on MySQL or MariaDB that gives its accounts the grants of `jasil.audit.grants_sql`** runs those statements again, as the owner of the tables, if it has not since migration `rev0015` (0.30.0). Do it now, on the release you run: it needs no upgrade. `rev0015` recreates the audit procedures, which removes the `EXECUTE` grants of both the runtime and the maintenance role, and the notes of 0.30.0 named only the maintenance role. No migration can restore them, because the server keeps no record of who held them.
  - Without them, 0.30 to 0.32 create no audit partitions and say so only with the warning `jasil_audit_log is a plain table`. `get_audit_health()["furthest_partition_date"]` stops advancing, and audited writes fail once that day has passed, 7 days after the last partition was created by default.
  - From 0.33.0 `ensure_partitions()` raises instead, so a host that calls it at startup does not start until the grants are back. As before, call it as the maintenance role or the owner of the tables: the runtime role may not update `jasil_instance`.
  - Not affected: PostgreSQL, SQLite, and accounts that own the procedures or hold `EXECUTE` on the whole database.
- **A host on geocode.maps.co** replaces `GeocodingSettings(uri="geocode://", api_key=key)` with:

  ```python
  GeocodingSettings(
      uri="nominatim://geocode.maps.co",
      credential=GeocodingCredential(placement="header", name="Authorization", value=f"Bearer {key}"),
  )
  ```

  `placement="query", name="api_key", value=key` sends the key where earlier releases did. The host is now resolved and checked while the platform is built, like any other, so that needs working DNS.
- **A host that passes `api_key` for Nominatim or Photon** drops the argument. It was ignored; a `credential` is sent to whichever server `uri` names.
- **A host that sets `lock_uri="postgres-advisory://"` on a database other than PostgreSQL** changes it, or it does not start: to `mysql-named://` on MySQL and MariaDB, or to `noop://` for a single process on SQLite. Its scheduled retention and audit maintenance have not run so far, so the first run may have a backlog to delete; if audit partitions ran out meanwhile, call `jasil.audit.ensure_partitions()` at startup, before anything writes an audit row.
- **A host that sets `storage_uri` or `lock_uri` without `://`** adds it: `local://`, `none://`, `noop://`, `postgres-advisory://`.
- **A host whose `lock_uri` has anything after `://`** removes it: `postgres-advisory://`, `mysql-named://` or `noop://`. The lock keeps using the same database as before.
- **A host that builds `AuditFilters` from request input** removes the keys that are not filters, or handles the `ValidationError`.
- **A host with durable handlers that return when `jasil.jobs.lease_lost()` is true** replaces the check with `jasil.jobs.raise_if_lease_lost()`. On an earlier release, raise any exception there instead. A handler that catches the `MailError` of kind `lease_lost` lets it propagate.
- **A host that sets `local_legacy_layout=True`** moves its flat objects to the private layout before upgrading, or they stay on disk but become unreachable:
  1. Stop every process that writes to storage: a write that lands between the read and the save below would be overwritten with the older bytes.
  2. On the release you are upgrading from, with the option still on, run `storage.save(area, key, storage.get(area, key))` for each key of `storage.list_keys(area)`, in every area that holds flat objects. Each save removes the flat copy.
  3. Check that no object is left under `{data_dir}/{area}`. A flat copy that could not be removed is logged as a warning.
  4. Upgrade, remove the option and start the processes again.

  To keep an area as browsable files, add it to `local_plain_areas` after the move, not instead of it. A plain area reads the flat copy first where the old option read the private one first, so a key with both would return its older bytes.
- **A host that supplies its own `EventRecorder`** implements `record_queued_in(event, db)`, writing the row on `db` without committing it.
- **A host still running 0.7 processes** stops them before upgrading, or the realtime hints they send are lost.

## [0.32.0] - 2026-12-22

This release lets a host detect a standalone worker whose loop is stuck, so an orchestrator can restart it. It is additive, and there is no migration to run.

### Added

- **`jasil.jobs.service.run_job_worker(..., on_tick=None)`**, a callback for a liveness probe. The worker calls it on the loop's own thread before each batch and before each job, also while the database is unreachable, and never while a handler runs. The heartbeat cannot show a stuck loop, because it runs on its own thread. An `Exception` the callback raises is logged once per run of consecutive failures, and the worker carries on. See [Worker liveness](docs/durable-jobs.md#worker-liveness).

## [0.31.0] - 2026-12-22

This release lets an operator tool list and filter jobs, events and attempts, read one worker, and replay many dead letters at once. Event log and job retention can now change while the system runs. Everything is additive, and there is no migration to run.

### Added

- **`jasil.admin.list_jobs`, `list_events` and `list_attempts`**, paged listings, newest first, with filters (`JobFilters`, `EventFilters`, `AttemptFilters`). `list_events` can filter by `request_id`, and `list_attempts` finds a job that failed and then succeeded on a retry. The time range defaults to the last 24 hours and may cover at most 366 days. Payloads are never returned. See [Listing jobs, events and attempts](docs/observability.md#listing-jobs-events-and-attempts).
- **`jasil.admin.replay_dead_letter_jobs(filters, *, limit=100, db=None, now=None)`** replays the oldest dead letters matching a `JobFilters`, up to `limit`. With `db` it joins the caller's transaction, so one audit row can record the whole batch. See [Replaying many dead letters](docs/durable-jobs.md#replaying-many-dead-letters).
- **`jasil.admin.get_worker(instance_id)`** returns one worker with the same values `get_workers_summary` lists for it, or `None`.
- **`jasil.retention.configure_retention_source`** and `RecordRetention`: a callable that supplies the event log and job retention windows at run time instead of the settings. When it raises or returns a refused value, that run deletes nothing. See [Changing retention at run time](docs/observability.md#changing-retention-at-run-time).

## [0.30.0] - 2026-12-22

This release raises the oldest database servers JASIL supports to versions their upstream projects still maintain, and makes it work on the newest ones: MySQL 9.7 can run the migrations and audit maintenance, and `sync_catalog()` handles the write conflicts MariaDB 11.8 and newer report. Check your database version before upgrading, and run migration `rev0015` (see **Upgrading**).

### Changed

- **The audit trail on PostgreSQL needs PostgreSQL 15 or newer**, up from 13. PostgreSQL 13 and 14 are past their upstream end of life. CI now runs the suite against PostgreSQL 15, 16, 17, 18 and 19.
- **On MySQL and MariaDB, JASIL needs MySQL 8.4 or newer or MariaDB 10.11 or newer**, up from MySQL 8.0.1 and MariaDB 10.6, which are past their upstream (community) end of life. This applies to the jobs database and to the audit trail (migration `rev0008`). CI now runs the suite against MySQL 8.4 and 9.7 and MariaDB 10.11, 11.4, 11.8 and 12.3.
- **[API stability](docs/api-stability.md#database-versions) now states which database server versions are supported**: those their upstream project still supports (for MySQL and MariaDB, the LTS releases). Dropping a version past its upstream end of life is not a breaking change.
- **Higher minimum dependency versions for four extras**: `redis>=8.2.1` (`redis`), `boto3>=1.45.0` (`s3`), `fastapi>=0.168.1` (`fastapi`) and `urllib3>=2.8.1` (`geocoding`); `all` follows.

### Fixed

- **MySQL 9.7 runs the migrations and the audit partition routines again.** MySQL 9.7 moved `MD5()` to an optional component that is not installed by default, so every migration run and every call of `jasil_audit_ensure_partitions` and `jasil_audit_drop_partitions` failed with `FUNCTION jasil.MD5 does not exist`. The `GET_LOCK` names built from the database name now hash it with `SHA2(..., 256)` truncated to MD5's 32 hex characters, which keeps every name inside the 64-character limit. Migration `rev0015` recreates the two audit procedures on existing databases with the new names; fresh installs get them from `rev0008` directly.
- **On MariaDB 11.8 and 12.3, `sync_catalog()` no longer fails when another sync writes the rows it read.** MariaDB 11.8 enables `innodb_snapshot_isolation` by default and then refuses a write to a row another transaction committed since this one read it — error 1020, rolling back the whole transaction — where older servers let the write through and the ownership predicate simply matches nothing. The sync already treated a write that matched nothing as the rows having changed under it and starts over once; the refusal is now treated as the same condition, so it retries on a fresh snapshot and still raises `RuntimeError` with nothing written when the rows change under it twice.

### Upgrading

- **Run migration `rev0015`.** On MySQL and MariaDB it recreates the two audit procedures so their lock names no longer call `MD5()`; on other databases it does nothing. After it runs, re-run `jasil.audit.grants_sql` for the maintenance role (dropping a procedure removes its `EXECUTE` grants). The retention floor of the installed procedure is kept. See [Audit trail → Upgrading](docs/audit.md#upgrading).
- **On MySQL and MariaDB, run the migrations and audit maintenance with only one release's processes up.** The lock names change with this release, so processes of the previous release and of this one running side by side take different migration and procedure locks.

## [0.29.0] - 2026-12-15

This release lets more than one application share a JASIL database and audit trail, each writing its own rows. The catalog becomes owned per application, so two applications that sync no longer deprecate each other's actions. `grants_sql` can let a reader also append its own rows. A dead-lettered job can be replayed inside the caller's transaction, so the replay and its audit row commit together. Audit entries can be filtered by application. Nothing existing breaks; run migration `rev0014`, and upgrade every host process before a second application syncs its catalog (see **Upgrading**).

### Added

- **`jasil_audit_actions.app_name`** (migration `rev0014`), the application that owns each catalog row, set from `audit.app_name`. `AuditActionInfo.app_name` returns it from `list_catalog()`. JASIL's own actions belong to no application and keep `None`. See [Publishing the catalog](docs/audit.md#publishing-the-catalog).
- **`grants_sql(..., reader_app_name=None)`.** With the reader's `audit.app_name`, the reader role also gets `INSERT` on `jasil_audit_log` and `INSERT`, `UPDATE` on `jasil_audit_actions`, for rows of its own. It still gets only `SELECT` on the checkpoints and the instance row, and no routine.
  - On PostgreSQL the statements turn on row-level security for `jasil_audit_actions`, with or without `reader_app_name`. Every role reads every row, the runtime and maintenance roles write any row, and the reader writes only its own rows and JASIL's actions; it can claim neither one of JASIL's actions nor another application's row.
  - Without `reader_app_name` they drop only the reader's policies, so a role an earlier list named as the reader writes no catalog row, and the list still converges.
  - MySQL and MariaDB have no row-level security, so there the reader's catalog grant covers the whole table; the threat model says what that leaves open.
  - See [A reader that writes its own rows](docs/audit.md#a-reader-that-writes-its-own-rows).
- **`jasil.admin.replay_dead_letter_job(job_id, *, db=None, now=None)`.**
  - With `db`, the replay joins the caller's transaction and is not committed, as `jasil.audit.stage` is: the caller's commit makes the replay and its audit row durable together, and a rollback undoes both.
  - With `now`, no published platform is needed.
  - Without either, it behaves as before.
- **`JobReplayResult.subscriber_id` and `event_type`**: when `replayed` is true, the requeued job's subscriber and event type, read by the statement that requeued it (`UPDATE ... RETURNING`, or a locking read just before it on MySQL and MariaDB). See [Replaying a dead letter](docs/durable-jobs.md#replaying-a-dead-letter).
- **`AuditFilters.app_names`** and **`summary(hours, *, app_names=None)`** select the rows written by the named applications. No index is added: like every filter, it applies within a time range of at most 31 days.

### Changed

- **`sync_catalog()` writes only the caller's rows.**
  - It inserts, updates and deprecates the rows of the application named by `audit.app_name`, and never another application's.
  - Every sync may insert or update JASIL's own actions, and none deprecates them.
  - The first sync whose catalog holds the id of a row with no owner claims that row, and the claim counts as an update. A row nobody claims stays as it is.
  - Registering an id that another application owns makes the sync raise `ValueError`, and it writes nothing.
  - An application with no `audit.app_name` owns the rows with no owner, so a single application without a name behaves as before.
  - A sync writes a row only while it keeps the owner the sync read. When another replica or application changed it meanwhile, the sync starts over once, and raises `RuntimeError` with nothing written if the rows changed again.
- Refreshed the locked dependency graph, in all extras and groups, to the newest releases allowed by the supply-chain cooldown, and raised the changed direct minimums to their locked versions: `boto3` 1.44.20, `fastapi` 0.165.2 and `psycopg` 3.3.10 among the runtime extras, and `boto3-stubs`, `hypothesis` and `ty` in the development groups. uv's `required-version` floor is now 0.13.7, the release Dependabot bundles; a higher floor would stop its update jobs. Every pinned GitHub Action is on its newest release except `github/codeql-action` v4.39.7, which is still inside the cooldown.

### Upgrading

- **Run migration `rev0014`.** It adds the nullable `app_name` to `jasil_audit_actions`; existing rows start with none. Downgrading drops it, and on PostgreSQL first drops the catalog's row-level security policies: run `grants_sql` without `reader_app_name` afterwards.
- **Upgrade every host process before a second application syncs its catalog.** A process of the previous release still deprecates every catalog row it does not register, the second application's included. Release order: JASIL first, then the host on 0.29, then the second application.
- **A host that sets `audit.app_name` claims the rows it registers on its first sync.** An action it stops registering in the same deploy keeps no owner, so no sync deprecates it. Mark it `deprecated=True` in the catalog instead of removing it.
- **A second application that writes rows needs `grants_sql(..., reader_app_name=...)`**, run again as the table owner.
- **On PostgreSQL, running `grants_sql` turns on row-level security for `jasil_audit_actions`.** The runtime and maintenance roles it names, the table owner, superusers and `BYPASSRLS` roles still write any catalog row; any other role that syncs the catalog needs a policy of its own.

## [0.28.0] - 2026-12-13

This release adds a startup call that creates the audit log's partitions, so a host that was stopped for longer than `audit.partition_days_ahead` can start again. Nothing existing changes, and there is no migration.

### Added

- **`jasil.audit.ensure_partitions()`** creates the missing daily partitions of `jasil_audit_log`, from yesterday to `audit.partition_days_ahead` days ahead. A host stopped for longer than that has none for today, so its first audit row is rejected; when the catalog changed, that is the one `sync_catalog()` writes. See [Startup order](docs/audit.md#startup-order).
  - It raises on failure, takes no maintenance lock and seals no checkpoint. `run_audit_maintenance()` does its partitions step with it, and behaves as before.
  - It is idempotent and safe to call from several replicas at once. On PostgreSQL that holds at `READ COMMITTED`, the default.
  - It does nothing when `audit.enabled` is false, on SQLite and on a plain table.
  - It needs the maintenance grants, because it records the furthest partition on `jasil_instance`.

### Changed

- Refreshed the locked dependency graph, in all extras and groups, to the newest releases allowed by the supply-chain cooldown, and raised the changed direct minimums to their locked versions: `sqlalchemy` 2.1.10, `boto3` 1.44.19, `fastapi` 0.165.1 and `cryptography` 51.0.1 among the runtime dependencies and extras.
- Updated the pinned GitHub Actions to their newest releases: `github/codeql-action` 4.39.6 and `astral-sh/attest-action` 0.0.8. Every other action was already on its newest release.

### Upgrading

- Call `ensure_partitions()` at startup, after JASIL's migrations and before anything that writes an audit row: your own data migrations and `sync_catalog()` included. `schedule_audit_maintenance(run_at_startup=True)` does not cover those rows, because its first pass waits for the scheduler.

## [0.27.1] - 2026-12-07

### Fixed

- **`process://` no longer counts the child's startup CPU time against `cpu_limit`.** `RLIMIT_CPU` counts the child's CPU time since it was forked, so the time it spent unpickling the target and importing a module that was not preloaded counted against the target's budget. When that came to more than `cpu_limit + 1` seconds, on a slow import or a loaded host, the kernel killed the child with `SIGKILL` at once and `run` raised `IsolationCrashedError` instead of `IsolationCpuLimitError`. The child now sets the soft limit to `cpu_limit` past the CPU time it has already used, rounded up to a whole second, and the hard limit a second later; a lower hard limit already in force still caps both. See [CPU-time limits](docs/providers-and-backends.md#cpu-time-limits).

## [0.27.0] - 2026-12-07

This release adds a CPU-time limit to isolated calls and keeps the entrypoint in the fork server's preload, the two things a host needed to run its own isolated work on `IsolationProvider`. A host that sets `isolation.preload` should check its entrypoint; see **Upgrading**.

### Added

- **`IsolationProvider.run` takes `cpu_limit`**, whole seconds of CPU time the call may spend; `None`, the default, sets no limit, as before. It is validated like `memory_limit`. See [CPU-time limits](docs/providers-and-backends.md#cpu-time-limits).
  - A call that runs past it raises **`IsolationCpuLimitError`**, a new subclass of `IsolationError` exported from `jasil`. It is not an `IsolationCrashedError`, so a host can refuse the input, which made the work spin, and retry an `IsolationTimeoutError`, which a busy host also reaches.
  - `run` does not refuse a `cpu_limit` at or above `timeout`: the limit counts every thread, so parallel work can spend more CPU time than wall-clock time. Set `timeout` above `cpu_limit` for single-threaded work.
- **`process://` applies it on POSIX** with `RLIMIT_CPU` in the child before the target runs: `SIGXCPU` at `cpu_limit` ends the child, and `SIGKILL` a second later ends one that handles the signal. The child sets `RLIMIT_CORE` to 0 with it, so it writes no core file. On Windows `cpu_limit` is not applied, and the backend logs a WARNING when built. `inline://` checks it and ignores it, as it does the other limits.

### Changed

- **`process://` keeps the entrypoint in the fork server's preload.** Setting `isolation.preload` replaced CPython's default preload of `["__main__"]`, so every child imported the entrypoint again, as `__mp_main__`, before its target ran. The fork server now gets `["__main__", *preload]`. Python 3.12, and 3.13 before the fix for CPython issue gh-126631, never preload `__main__`, so there each child still imports the entrypoint. See [Preloading modules](docs/providers-and-backends.md#preloading-modules).
- **A preloaded module the fork server did not import is logged.** CPython skips one that fails to import there without a word. Each child now names, before its target runs, the preloaded modules it started without, and `ProcessIsolation` logs a WARNING for each, once.
- The WARNING `ProcessIsolation` logs outside Linux no longer says that only the timeout is enforced.
- Refreshed the locked dependency graph, in all extras and groups, to the newest releases allowed by the supply-chain cooldown, and raised the changed direct minimums to their locked versions: `boto3` 1.44.14, `boto3-stubs` 1.44.13, `hypothesis` 6.170.24 and `ty` 0.0.113. Updated the pinned `astral-sh/setup-uv` to 10.4.2; every other GitHub Action was already on its newest release.

### Upgrading

- **A host that sets `isolation.preload` must start its process only under `if __name__ == "__main__":`** in its entrypoint, as CPython already requires when no preload is set. An entrypoint without that guard now runs a second copy of itself inside the fork server, which then never starts a child.

## [0.26.0] - 2026-12-07

This release adds isolated execution, a capability for running pure work on untrusted input away from the caller's process, and moves a bounded in-process thread pool into JASIL. Nothing existing changes: a platform built from the same settings gains `Platform.isolation` on `process://`, and no extra is needed.

### Added

- **`IsolationProvider`, a new capability on `Platform.isolation`.** `run(target, /, *args, timeout, memory_limit=None)` calls a module-level `target` with picklable arguments away from the caller's process and returns its picklable result. See [IsolationProvider](docs/providers-and-backends.md#isolationprovider).
  - An exception the target raises reaches the caller with its type and message, and the child's traceback as an exception note.
  - The backend's own failures are `IsolationTimeoutError`, `IsolationMemoryError` and `IsolationCrashedError` (with `exitcode` and `signal`), all subclasses of `IsolationError` (a `RuntimeError`). They are exported from `jasil`.
- **`process://`**, the default in every profile, runs each call in its own daemon child process, which it kills at the timeout.
  - The child comes from an explicit `forkserver` context on POSIX, or from `spawn` where there is no fork server. The threaded parent is never forked.
  - The call returns by its timeout whatever stalls: starting the child (pickling, or waiting for the fork server and its preload), its run, or the transfer of its answer. Only that child is killed, and a helper thread reaps it in the background. While the caller waits, the GIL is free for the parent's other threads.
  - On Linux the child caps its memory with `RLIMIT_DATA` before the target runs. Outside Linux `memory_limit` is not applied, and the backend logs a WARNING when built.
- **`inline://`** runs the call in the calling thread with no timeout, memory limit or isolation, for development and tests. It still checks the contract: a call, result or exception that plain `pickle` cannot pickle and rebuild is refused.
- **`IsolationSettings`** (`JasilSettings.isolation`):
  - `uri`: `process://` or `inline://`. Unset, it resolves to `process://` (`JasilSettings.resolved_isolation_uri`).
  - `preload`: modules the fork server imports once, so each child starts with them loaded. Measured on Python 3.15, a child that imports numpy, fitdecode and defusedxml starts in 7 ms with them preloaded, against 41 ms without and 80 ms under `spawn`. `build_platform` hands the preload to the fork server, which starts on the first isolated call. See [Preloading modules](docs/providers-and-backends.md#preloading-modules).
- **A seventh deployment-consistency rule**, `jasil.capabilities.check_isolation_consistency`: `inline://` is refused in a multi-process deployment. The startup report has an `isolation` row.
- **`jasil.local_pool.BoundedPool`** (with **`PoolFullError`**), a thread pool for background work without durable jobs. It holds at most `max_pending` jobs, running and queued together, and refuses one past that. See [Background work without durable jobs](docs/durable-jobs.md#background-work-without-durable-jobs).
  - Its threads start on the first job and again after `shutdown()`, which cancels every queued job at once; `shutdown(wait=True)` also waits for jobs on threads an earlier shutdown released.
  - `submit_if_running` takes a job only while the threads run, so a chain of jobs that each queue the next one ends at shutdown.
  - A job's slot is free before its done callbacks run, so a callback can submit the next job.
  - Each job runs under a copy of the submitter's `contextvars` context, which an optional `prepare_context` hook adjusts first.
  - An exception that escapes a job is logged at ERROR with the pool's and the job's name.
  - Moved from Endurain. `PoolFullError` is a `RuntimeError` here; the host maps it to its own 503.

### Changed

- `jasil.testing.install_test_platform` selects `inline://` when `isolation.uri` is unset, unless the settings describe a multi-process deployment that enforces consistency. A host's tests then start no processes.
- Refreshed the locked dependency graph, in all extras and groups, to the newest releases allowed by the supply-chain cooldown, uv included (0.13.10 in the lock; `required-version` already admits the newest 0.13 release). Raised every minimum to its locked version: `sqlalchemy` 2.1.9, `pydantic` 2.14.4, `redis` 8.2.0, `boto3` 1.44.12 and `fastapi` 0.165.0 among the runtime extras.
- Updated the pinned GitHub Actions to their newest releases outside the cooldown: `astral-sh/setup-uv` 10.4.0, `github/codeql-action` 4.39.5 and `ossf/scorecard-action` 2.6.0. Every other action was already on its newest release.

## [0.25.0] - 2026-11-24

**Breaking for a host that implements `ClockProvider` itself**: the protocol has a new method, `sleep`. Under `jasil.testing.install_test_platform`, `memory://` state now stands still until the test advances the clock; see **Upgrading**.

### Added

- **`ClockProvider.sleep(seconds)`** waits on the clock. `SystemClock` blocks in `time.sleep`. `jasil.testing.FixedClock.sleep` advances the clock instead, and refuses a negative length as `time.sleep` does.

### Changed

- **Every in-process backend reads the platform clock**, so a test that installs a `FixedClock` drives it with `advance` instead of sleeping. In production `SystemClock` reads the same clocks as before.
  - `memory://` state uses it for key and index expiry, for the `reserve_slot` and `reserve_send` gates (a booked turn is taken once the clock reaches it), and for the lockout deadline of `record_tiered_failure`.
  - Local storage stamps the initiation time of a resumable upload session, which `cleanup_uploads` compares with its cutoff, from the clock's wall time.
  - The HTTP geocoder waits for a turn within `max_wait_seconds` with the clock's `sleep`.
  - A mail or geocoding source whose settings could not be verified is retried on the clock.
- The backend constructors `MemoryState(clock)` and `LocalStorage(base_dir, ..., clock=...)` take the clock as a required argument. Backend classes are not covered by SemVer; `build_platform` passes the platform clock.

### Upgrading

- **A host that implements `ClockProvider` must add `sleep(seconds)`.** Its clock stops passing `isinstance(clock, ClockProvider)` until it does.
- **A host test on `install_test_platform` advances the `FixedClock` instead of waiting.** A `memory://` key, a rate-gate turn or a `record_tiered_failure` lockout no longer lapses in real time, and a lockout's `locked_until_epoch` is measured from the `FixedClock`, not from `time.time()`.

## [0.24.2] - 2026-11-24

### Changed

- **An unreachable Redis is logged as a warning, not an error**, as an unreachable database is since 0.23. A lost, refused or timed-out connection, or a server still loading its dataset, counts as unreachable; a refused login does not. See [When Redis is unreachable](docs/observability.md#when-redis-is-unreachable).
  - The Redis event bus consumer logs "Event bus consumer cannot reach Redis; retrying" at WARNING, once per outage and without a traceback, instead of "Event bus consumer poll failed" at ERROR. Any other failure keeps that ERROR and its traceback, now also when it follows an outage in the same streak, so a consumer group lost while Redis was down is no longer logged only at DEBUG. An outage that follows another failure still logs its WARNING.
  - A stream entry the consumer cannot ack because Redis is unreachable is logged at WARNING without a traceback.
  - The HTTP geocoder logs a rate gate it cannot read, and an upstream back-off it cannot share, at WARNING when the state backend is unavailable. The Redis state backend reports a refused command (`NOPERM`, `READONLY`, out of memory) as unavailable too, so those are WARNINGs there. A rate-gate value the state refuses to read (`ValueError`) stays an ERROR.

## [0.24.1] - 2026-11-24

### Fixed

- **A database lost while staging the `queued` event-log row is raised to the producer.** `record_queued_in` swallowed every error of its savepoint write, including a lost connection. The producer's transaction was gone with the connection, so its commit raised `PendingRollbackError`, which `jasil.orm.is_database_unavailable` does not report as an outage. An error for which `is_database_unavailable` is true now propagates from `publish_committing`, `publish_on_commit` and their batch forms as itself, usually an `OperationalError` (`publish` with a `db` logs and swallows it, like any other failure). Any other event-log error is still logged and swallowed.

## [0.24.0] - 2026-11-23

This release lets durable jobs and geocoding ride out a dependency that is down or rate-limited, rather than spend their retries on it. A storage or database outage defers a durable job instead of using up its attempts, and a geocoding lookup can book its rate-limit turn instead of sleeping for it. **It is breaking for a host that implements `StateProvider` itself**: the protocol has a new method, `reserve_send`, and such a backend must add it (and stops passing `isinstance(backend, StateProvider)` until it does). Hosts that use the built-in backends need no change apart from running migration `rev0013`; see **Upgrading**.

### Added

- **`jasil.providers.is_storage_unavailable(error)`** says whether a failure means storage could not be reached for now, rather than that the call was refused. It is the storage counterpart of `jasil.orm.is_database_unavailable`. It reads the exception chain (`__cause__`, or `__context__` unless suppressed), so a host error raised `from` a storage one counts. The first storage error in the chain decides, so a refusal raised while handling an earlier outage is still a refusal. Which failures each built-in backend reports as transient may change in a minor release.
- **`StorageBackendUnavailableError` has a `transient` attribute**, set by a keyword argument that defaults to `True`.
  - The S3 backend sets it for a connection failure, a timeout, a 5xx, 408 or 429 answer, and a throttling or retry-later code.
  - It clears it for any other refusal: `AccessDenied`, `NoSuchBucket`, `InvalidAccessKeyId`, `SignatureDoesNotMatch`, missing credentials or region, and a malformed 2xx body. A refusal from S3 now reads "S3 storage backend refused the request".
  - Local storage clears it for a tampered or undecodable identity file, and disabled storage (`none://`) always clears it.
  - The exception hierarchy is unchanged, so every `except StorageBackendUnavailableError` still catches both.
- **`jobs.outage_defer_max_seconds`** (default 86400): how long a durable job whose handler cannot reach storage or the database is deferred instead of failed, counted from its first such deferral. `0` turns outage deferral off.
- **`StateProvider.reserve_send(key, interval_seconds, *, max_wait_seconds, booking=None)`** clears one send through a rate gate, or books a slot for a caller that defers instead of waiting.
  - It shares the slot pointer of `reserve_slot` and also records the gate's last send, so no two sends it clears are closer than the interval, however late a booked caller comes back.
  - A caller back for its booking before the slot keeps it, and nothing new is booked. A due booking is used up, with a wait of at most one interval. An expired booking is a lost slot, and the next call books afresh.
  - The last send and the bookings live under the reserved prefix `jasil:state:gate:`.
  - See [Rate gates](docs/providers-and-backends.md#rate-gates).
- **`GeocodingProvider.lookup(..., reservation_key=None)`.** With a key, a lookup that finds no turn free within `max_wait_seconds` books the next one and returns it as `retry_at`. Called again with the same key, it runs at that turn. A durable job passes its id with `max_wait_seconds=0`, so a backlog of lookups holds no worker asleep and does not wake together to defer again. See [Booking a turn instead of sleeping](docs/providers-and-backends.md#booking-a-turn-instead-of-sleeping).
- Migration `rev0013` adds two columns to `jasil_processing_jobs`. The nullable `outage_since` is the start of a job's outage window. `outage_deferrals` counts the deferrals made in an outage, so `max_deferrals` bounds only the handler's own `DeferJob`.

### Changed

- **A storage or database outage defers durable jobs instead of spending their attempts.** Before, a handler that raised `StorageBackendUnavailableError` failed like any other exception. With `max_attempts=5` and a 5-second backoff base, a job dead-lettered after about a minute of S3 outage.
  - Now an error whose nearest storage or database error, in the error or its chain, is an outage (`is_storage_unavailable` or `is_database_unavailable`) returns the job to `pending`. It counts against neither `max_attempts` nor `max_deferrals`, and the job never dead-letters or runs `on_dead_letter` while it defers.
  - The wait is as long as the outage has lasted for that job, from 30 seconds to 15 minutes, with up to 10% jitter, and never more than `jobs.defer_max_seconds`.
  - Past `jobs.outage_defer_max_seconds` each outage error is an ordinary failure again.
  - An outage deferral counts in `deferrals` and `Event.deferral_count`.
- **An outage is logged once, not once per job.** Each worker logs one WARNING per outage, without a traceback, and an INFO when a deferred job completes. A job whose outcome cannot be written because the database is unreachable is logged as "Durable job could not be finalized; the database is unavailable" at WARNING, without a traceback, instead of ERROR.
- **The HTTP geocoder gates every request through `reserve_send`**, so the last-send rule holds for booked and unbooked lookups alike.
- Refreshed the locked dependency graph, in all extras and groups, to the newest releases allowed by the supply-chain cooldown, and raised the `fastapi` minimum to `0.163.1` to match. Every other minimum already named its locked version, and every pinned GitHub Action was already on its newest release outside the cooldown.

### Upgrading

- **Run migration `rev0013`.**
  - It adds two columns to `jasil_processing_jobs`: the nullable `outage_since`, and `outage_deferrals`, which existing rows start at 0.
  - It also rewords the comment on `deferrals`, except on SQLite, which keeps no column comments. On MySQL and MariaDB that is a `MODIFY COLUMN` restating the column.
- **A host that implements `StateProvider` must add `reserve_send`.** A host that implements `GeocodingProvider` needs the new `reservation_key` keyword only once code calls its `lookup` with one. JASIL never does: the reloading provider passes the keyword on only to the built-in backends it builds. As with any new optional keyword, add it before your own code starts passing a key.
- **During a rolling deploy, processes of the previous release:**
  - fail an outage error as before, and count every deferral against `max_deferrals`;
  - keep to the same geocoding slot order through `reserve_slot`, but their sends do not check the last send, so for that window a booked lookup sent late can come closer than one interval to one of theirs.
- Code that catches `StorageBackendUnavailableError` still catches refusals too. To answer a refusal differently from an outage (a 500 rather than a 503), check `is_storage_unavailable(error)`.

## [0.23.0] - 2026-11-21

### Added

- **`jasil.orm.is_database_unavailable(error)`** says whether a failure means the database could not be reached rather than that something is broken. It returns True for an exhausted pool, a connection SQLAlchemy invalidated as a disconnect, PostgreSQL SQLSTATE class `08`, `57P01`, `57P02`, `57P03` and `53300`, a PostgreSQL `OperationalError` with no SQLSTATE, and a MySQL client error (2000–2999). A host can use it to log its own failures by the same rule. Which errors it returns True for may change in a minor release.

### Changed

- **An unreachable database is logged as a warning, not an error.** While PostgreSQL was stopped, the job worker logged "Durable job worker iteration failed" with a traceback on every poll. APScheduler logged the relay, reaper and retention prune at ERROR with a traceback on every interval. The lease renewal, dead-letter sweep and heartbeat logged tracebacks on every beat. Now the worker logs one WARNING per outage and one INFO when the database is back. The others log a WARNING without a traceback that ends "; the database is unavailable". Any other failure keeps its ERROR and its traceback. `relay_outbox_scheduled`, `reap_expired_jobs_scheduled` and the scheduled retention prune no longer raise into APScheduler. `prune_expired_records` still raises when called directly. No change is needed in the host.
- Refreshed every dependency minimum, in all extras and groups, and the locked dependency graph to the newest releases allowed by the supply-chain cooldown. The runtime minimums are now `sqlalchemy>=2.1.8` and `pydantic>=2.14.3`. In the extras they are `boto3>=1.44.3`, `psycopg[binary]>=3.3.9`, `fastapi>=0.163.0`, `urllib3>=2.8.0`, `alembic>=1.20.1` and `cryptography>=50.0.2`. The release build uses uv 0.13.8. The pinned GitHub Actions were already on their newest releases outside the cooldown.

## [0.22.3] - 2026-11-20

### Fixed

- **Migration runs started together on PostgreSQL no longer deadlock.** A run waiting for the migration lock blocked in `pg_advisory_lock`, holding a snapshot that the running revision's `CREATE INDEX CONCURRENTLY` waits for, so one of the two failed with `deadlock detected` (or `LockNotAvailable` under a `lock_timeout` shorter than `deadlock_timeout`). A waiting run now asks for the lock with `pg_try_advisory_lock` every half second, outside a transaction, and after an hour fails with `RuntimeError` naming the lock, as MySQL and MariaDB already did. `adopt_existing_schema` ends its inspection transaction before it records the revision, so it waits for the lock outside one too. No change is needed in the host.

## [0.22.2] - 2026-11-19

### Fixed

- Added Pyhton 3.15 support in project metadata

## [0.22.1] - 2026-11-18

### Fixed

- **`seal_pending_windows` no longer fails with `DetachedInstanceError` on a session factory that expires on commit.** The sealing loop read the stored checkpoint's hash after the session that committed it had closed, which fails with SQLAlchemy's default `expire_on_commit=True`, so no checkpoint chain could advance past its first window. It now reads the hash before the commit, still chaining onto the hash of the copy the sink returned. No change is needed in the host.

## [0.22.0] - 2026-11-15

This release makes the geocoding rate limit hold for the whole deployment instead of each process, and lets a caller tell a lookup worth retrying from a final "nothing here". **It is breaking for a host that implements `StateProvider` or `GeocodingProvider` itself**: each protocol has a new method (`reserve_slot`, `lookup`), and such a backend must add it (and stops passing `isinstance(backend, StateProvider)` or `isinstance(backend, GeocodingProvider)` until it does). Hosts that use the built-in backends need no change; a deployment that divided `geocoding.rate_limit` by its number of processes should set it back to the provider's limit. No migration is added.

### Added

- **`StateProvider.reserve_slot(key, interval_seconds, *, max_wait_seconds)`**, a rate gate that admits one caller per interval across every process sharing the state. It reserves the next free slot (now, or one interval after the last one) when that slot is within `max_wait_seconds` and returns a `SlotReservation(reserved, wait_seconds)`: the wait before acting, or, when it reserved nothing, the wait until the next free slot. Concurrent callers get distinct slots. Redis reads the server's `TIME` in one Lua script, so replicas with skewed clocks share one gate; memory uses the process's monotonic clock under its lock. The interval is positive, finite, at most a day and precise to the microsecond. The gate is a plain value that expires one interval after its last slot. `SlotReservation` is exported from `jasil`. See [Rate gates](docs/providers-and-backends.md#rate-gates).
- **`GeocodingProvider.lookup(latitude, longitude, *, max_wait_seconds)`** returns a `GeocodingOutcome(place, retry_at)` from `jasil.providers`. `retry_at` is set when the lookup got no final answer: no request slot was free within `max_wait_seconds`, the upstream answered 429 or 503 (its `Retry-After`, clamped to one hour, else 60 seconds), another 5xx, a timeout or a connection failure (60 seconds), the platform state was unreachable, or, for a runtime-sourced provider, the settings could not be loaded or the host could not be resolved (30 seconds). Both fields `None` is a final "nothing here". It never raises for an upstream or state failure, and raises `ValueError` for a `max_wait_seconds` that is negative or not finite. A durable handler can raise `DeferJob(outcome.retry_at)` instead of recording a miss. See [Lookups that say when to retry](docs/providers-and-backends.md#lookups-that-say-when-to-retry).

### Changed

- **The geocoding rate limit is shared by every process on the platform's state.** `HttpGeocoding` reserves each request's slot from a gate under `jasil:geocoding:gate:{service}:{host}` (the host lower-cased), so with Redis state `geocoding.rate_limit` holds for the whole deployment, and a settings reload keeps the budget instead of resetting it. With `memory://` state it holds for the one process, as before. A 429 or 503 now holds back every process on that gate until the upstream's `Retry-After`, including a request already waiting for its slot. Each back-off is a member of an ordered index under `jasil:geocoding:back-off:{service}:{host}` that expires at its own instant, so the longest one always holds. See [One rate limit for the whole deployment](docs/providers-and-backends.md#one-rate-limit-for-the-whole-deployment).
- **`reverse` waits at most 60 seconds for its slot**, then returns `None` without sending. It waited as long as the queue of callers in its process before.
- **A `geocoding.rate_limit` below one request a day disables geocoding**, with a warning, since a rate gate's interval is at most a day.
- **The platform builds geocoding after the state**, which holds its rate gate.

## [0.21.0] - 2026-11-15

This release adds an ordered index with per-member expiry and compare-and-delete and compare-and-expire to `StateProvider`. **It is breaking for a host that implements `StateProvider` itself**: the protocol has five new methods, and such a backend must add them (and stops passing `isinstance(backend, StateProvider)` until it does). Hosts that use the built-in `MemoryState` and `RedisState` need no change unless they call `delete_prefix` with a prefix such as `"jasil:"`, which is now refused; see **Changed**. No migration is added.

### Added

- **Ordered state indexes.** `StateProvider.index_add(key, member, score, ttl_seconds)`, `index_remove(key, member)` and `index_range(key, *, limit, before=None)` keep members ordered by score, highest first and member descending at equal scores, each member with its own expiry. `index_range` pages with an exclusive `(score, member)` keyset cursor. An expired member is never listed, and the index key expires with its longest-lived member. Each call is atomic and costs O(n) in that one index in memory and O(log n + limit) on Redis, never a walk of the whole keyspace as `iter_keys` is. An index key is listed by `iter_keys` and removed by `delete` and `delete_prefix` like any other key. `set` replaces it, `set_if_absent` finds it taken, and the other plain-value operations raise `ValueError` on it, as the index operations do on a plain key. On Redis the member deadlines live in a second sorted set under the reserved prefix `jasil:state:index-expiry:`. See [Ordered indexes](docs/providers-and-backends.md#ordered-indexes).
- **`StateProvider.delete_if_equals(key, expected)` and `expire_if_equals(key, expected, ttl_seconds)`** free or renew a key only while its live value equals `expected`, atomically, and return whether they did. A claim holder whose claim expired and was taken by another caller no longer frees or overwrites the new claim between a `get` and a `delete` or `set`. They compare values, so each acquisition must store a value of its own, such as a fresh job id or random token. See [Providers and backends](docs/providers-and-backends.md#stateprovider).

### Changed

- **`StateProvider.delete_prefix` refuses a prefix that overlaps the reserved index namespace `jasil:state:index-expiry:`**, one that starts it (`"jasil:"`, `"j"`) or lies inside it, with `ValueError` on both backends. On Redis such a prefix would delete index deadlines and keep their indexes, whose members would then never expire on their own. Other `jasil:` prefixes, such as `"jasil:other:"`, are still accepted.

## [0.20.0] - 2026-11-12

This release lets an event's payload and metadata, and a realtime hint, hold UUIDs. It also updates the locked development dependencies and the pinned `uv` of the publish workflow. Nothing in the public API is removed or renamed, and no migration is added.

### Added

- **An event's payload and metadata may hold UUIDs.** A `uuid.UUID` anywhere in them (a value, a nested dict, list or tuple, or a dict key) is replaced by its canonical string when the `Event` is built. It raised `TypeError` at the write before: on the Redis bus, in the outbox, in durable jobs and in the event log. Every route now delivers the same `str`, so a handler never sees a `UUID` on one route and a `str` on another. A dict holding a UUID key and the string of that UUID as another key raises `ValueError` instead of silently merging the two entries. Other values JSON cannot encode are still refused. See [Events and the outbox](docs/events-and-outbox.md).
- **A realtime hint may hold UUIDs.** `RealtimeProvider.notify` sends a `uuid.UUID` anywhere in a hint as its string, on both backends. It raised `ValueError` ("hint is not JSON-serialisable") before; a hint dict with a UUID key and the string of that UUID as another key still raises `ValueError`. See [Providers and backends](docs/providers-and-backends.md).

### Changed

- **Updated the locked dependencies and raised the development-group floors to match.** `uv.lock` moves to the newest releases outside the 7-day cooldown (among them SQLAlchemy 2.1.8, Pydantic 2.14.3, psycopg 3.3.8, boto3 1.43.124 and ty 0.0.97), and the `ty`, `boto3`, `boto3-stubs` and `test-db` `psycopg` floors follow. The runtime and extras floors are unchanged, so installing JASIL accepts the same versions as before. The publish workflow pins `uv` 0.13.7, up from 0.13.6.

## [0.19.0] - 2026-11-09

This release lets a host partition its audit trail by tenant: an audit row carries an opaque `scope`, checkpoints cover it, and an event can hand it to the handlers that process it. Durable and Redis bus event handlers now run in one consistent context, a handler's failure no longer makes the in-process `publish()` report a failure, and a durable-job worker never claims a job it has no handler for. On MySQL and MariaDB timestamps keep microseconds. Four security issues are fixed, in mail headers, local storage, storage keys and geocoding, along with races in local storage and errors in Redis state, S3, audit checkpoints, cursors and migrations. Two migrations are added (`rev0011`, `rev0012`), and some values and filesystems that were accepted before are refused; see **Upgrading**.

### Added

- **An opaque, host-defined `scope` on audit rows.** `AuditContext.scope` names the partition a row belongs to (an organisation, workspace, project or customer id). JASIL never parses it or uses it to authorize anything. See [Scope](docs/audit.md#scope). ([#39](https://github.com/endurain-project/jasil/issues/39))
    - It is checked like the other ids (at most 64 characters, no NUL character), stored in the new `jasil_audit_log.scope` column with an index on `(scope, occurred_at)`, returned as `AuditEntry.scope` and matched by `AuditFilters.scope`.
    - Checkpoints cover it. A checkpoint records the format it was sealed in, in the new `jasil_audit_checkpoints.format_version`: format 2, which this release seals, hashes `scope` with the rest of the row; format 1, which every earlier checkpoint is, hashes the row without it. `verify_checkpoints` hashes each window in its own format, so windows sealed before the upgrade keep verifying. The format is part of what a checkpoint signs, and the external sink's copy records it as `v`. See [Tamper evidence](docs/audit.md#tamper-evidence).
    - An event carries it to its handlers in the new metadata key `jasil.events.META_SCOPE` (`"scope"`), as it carries the correlation id in `META_REQUEST_ID`. `new_event` raises `TypeError` for a value that is neither a string nor `None`, and `ValueError` for one longer than 64 characters or holding a NUL character; `publish()` catches that, logs it and returns `None`, as for any invalid event. The publisher does not set it. See [Durable jobs](docs/durable-jobs.md#the-context-a-handler-runs-in).

### Changed

- **Handlers on the Redis Streams bus run as the system working for the event, as durable handlers do.** Each runs under the event's `request_id` as its correlation id and an audit context of actor `system`, source `worker`, the event's id and its `scope`. Redis bus handlers ran with no context, so the events they published lost the request id and their audit rows were recorded as an anonymous API call. A Redis entry whose stored `scope` is invalid is logged, recorded as failed and acked without running its handlers. In-process handlers still run inline under the publisher's ambient context, so their audit attribution is the caller's.
- **The in-process event bus logs a handler's failure instead of raising it**, as the Redis consumer does, so `publish()` returns the event's id once the handlers have run. It returned `None` when any handler raised, although the others had run, so a producer retrying on `None` ran them twice. The event log still records the failure.
- **A durable-job worker claims only the jobs of subscribers it registered.** A worker that claimed a job it had no handler for failed it on every attempt until it was dead-lettered, as an older worker would during a rolling deploy that adds a subscriber. Such a job now stays pending until a worker that registered its subscriber claims it, and shows as backlog in the jobs summary meanwhile. See [Durable jobs](docs/durable-jobs.md).
- **Timestamps keep microseconds on MySQL and MariaDB.** Every JASIL timestamp column was a whole-second `DATETIME` there, which rounded the fraction away, so a stored `occurred_at` did not equal the one written (`get_entry` with an in-memory timestamp missed the row) and rows within one second were ordered by id alone. The columns are now `DATETIME(6)` with `CURRENT_TIMESTAMP(6)` defaults (migration `rev0012`); other databases are unchanged.
- New checkpoints are sealed in format 2, so the hash of a window holding the same rows differs from what 0.18 sealed, and the external sink's copies carry `"v": 2`. A tool that recomputes hashes or checks signatures outside JASIL must hash `scope` as the last column and use the message prefix `jasil-audit-checkpoint-v2` for format 2 windows.
- `AuditContext` raises `TypeError` for a text field (`actor_id`, `credential_type`, `credential_id`, `on_behalf_of_id`, `ip_address`, `user_agent`, `event_id`, `scope`) that is neither a string nor `None`, instead of accepting a value such as a dict that failed later at insert.

### Security

- **A `list_unsubscribe` URL is sent exactly as it was checked.** The header decoded RFC 2047 encoded-words before writing, so a URL holding `=?utf-8?q?...?=` passed the check and went out with a second URL or, on Python before 3.12.5, a line break that starts a new header. On later Pythons the line break made the send raise `HeaderWriteError` after authenticating, with the header in the message.
- **Concurrent first writes to a plain local storage area can no longer overwrite each other under another spelling.** The spelling check ran before the write, so two keys that differ only in letter case or Unicode normalization (`Alice/x`, `alice/x`) written at the same time on a filesystem that folds them could both pass it and land in one file. A new object is now published with a hard link, which fails when the name exists under any spelling, and the losing write raises `StorageKeyConflictError`. Plain areas therefore need a filesystem with hard links.
- **Storage keys and areas may no longer contain U+FFFE or U+FFFF**, which XML 1.0 cannot carry: S3 could not list or batch-delete such a key, so one could make `delete_prefix` fail for its prefix. Both backends raise `ValueError`, as for a control character.
- **The `geocoding` extra requires `urllib3>=2.6.0`.** The 1 MiB cap on a geocoding response relies on urllib3 decompressing a streamed body chunk by chunk, which releases before 2.6.0 do not do (CVE-2025-66471), so a compressed response could expand far past the cap in memory. `requests` alone accepted those releases.

### Fixed

- **Local storage:** a `delete`, or a failed write of a new key, racing a save of the same key no longer leaves the saved object unreadable and undeletable; removing an object's identity file now restores it when a concurrent save has installed the object meanwhile.
- **Audit checkpoints:** a window resealed after a crash in the older format its external sink copy records no longer breaks the chain of the window sealed after it in the same run, which chained onto a hash that was never stored and reported `broken_chain` (signed, it could not be repaired).
- **Redis state:** `RedisState.incr` with `ttl_seconds` no longer sets the expiry when Redis refuses the increment (a value that is not an integer, or past the 64-bit range), which deleted a key that never expired; the increment and the expiry run in one Lua script.
- **S3:** a response botocore cannot parse (`ResponseParserError`, for example from a proxy or an S3-compatible store) is raised as `StorageBackendUnavailableError` like every other S3 failure; it escaped the error mapping, and listings also missed `Boto3Error`.
- **Correlation:** a correlation id provider returning something other than a string or `None` is treated as "no id" and logged once, like one that raises. Its value reached the event's metadata, so every publish failed and returned `None`.
- **Cursors:** a pagination cursor carrying a non-UTC offset decodes to the same instant in UTC, and one whose offset puts it outside the representable range is refused with `ValueError` like any other invalid cursor instead of raising `OverflowError`.
- **Migrations:** `jasil.migrations.downgrade()` works on a fresh install that stopped before `rev0003`; it looked for unprefixed tables. The table prefix of an upgrade or downgrade is now decided while the migration lock is held, so a concurrent first install on MySQL no longer fails with `SchemaCompatibilityError` for tables another process was creating.

### Upgrading

- **Run migrations `rev0011` and `rev0012`.** See [Audit trail](docs/audit.md#upgrading).
    - `rev0011` adds `jasil_audit_log.scope` and its index, and `jasil_audit_checkpoints.format_version`, which is 1 for every checkpoint already sealed. On PostgreSQL the index is built partition by partition, `CONCURRENTLY`, after the columns commit, so audit writes continue; a script rendered with `--sql` builds it with one plain `CREATE INDEX`, which blocks writes to the log while it runs. Processes of the previous release keep working during a rolling deploy: their rows have no scope, and the checkpoints their maintenance seals are format 1, which verify but do not cover `scope`. Downgrading drops both columns and every `scope` with them, and windows sealed in format 2 then report `row_mismatch`.
    - `rev0012` alters every JASIL timestamp column to `DATETIME(6)` on MySQL and MariaDB, one `ALTER TABLE` per table. Each rebuilds its table and blocks writes to it until done (the audit log included), so schedule it; on other databases it does nothing. Downgrading rounds every stored fraction to the second, so windows sealed over rows with a fraction then report `row_mismatch`.
- **Upgrade every process that verifies checkpoints (`verify_checkpoints`, or your own check of the sink copies) before, or together with, the ones that seal them.** A 0.18 verifier hashes the rows without `scope` and checks the format 1 signature prefix, so it reports a window sealed in format 2 as `row_mismatch` or a bad signature, except an empty window, which it may report `ok`; an error is not a reliable sign of an old verifier. 0.19 verifies windows sealed by 0.18.
- On MySQL and MariaDB, `adopt_existing_schema` cannot tell a schema that already has `rev0012`'s `DATETIME(6)` columns from one that does not, because it does not compare their precision. It is only reachable for a schema migrated to `rev0011` or later whose `jasil_alembic_version` table was lost, which it stamps at `rev0012` without converting, and a `rev0012` that stopped part way leaves the same gap. After adopting, check every timestamp column, not only `occurred_at`: `SELECT table_name, column_name FROM information_schema.COLUMNS WHERE table_schema = DATABASE() AND table_name IN ('jasil_event_log', 'jasil_event_outbox', 'jasil_processing_jobs', 'jasil_job_workers', 'jasil_job_attempts', 'jasil_audit_log', 'jasil_audit_actions', 'jasil_audit_checkpoints', 'jasil_instance') AND data_type = 'datetime' AND datetime_precision = 0`. If it returns rows, set the version back without converting anything, with `UPDATE jasil_alembic_version SET version_num = 'rev0011'`, and call `migrations.upgrade(engine)`; the upgrade widens each column and keeps the fractions already stored. Do not use `migrations.downgrade`, which rounds them away. See [Audit trail](docs/audit.md#upgrading).
- If your events already carry a `"scope"` metadata key, it now has to be a string of at most 64 characters with no NUL character, or `None`, and durable and Redis bus handlers stamp it on their audit rows. Rename your key if it means something else.
- A plain local storage area must sit on a filesystem with hard links (APFS, NTFS, ext4, XFS and most others; not FAT or exFAT): a write there now fails with `StorageBackendUnavailableError` otherwise.
- A storage key or area containing U+FFFE or U+FFFF is now refused; rename any stored object whose key holds one before upgrading.
- Register every durable subscriber in every worker process, as before: a job is now claimed only by a worker that registered its subscriber, and waits pending while none runs.
- Code that calls `platform.events.publish()` directly no longer receives an in-process handler's exception; it is logged and recorded in the event log.

## [0.18.0] - 2026-11-08

This release gives the host control over each mail message and tells it what happened when a send fails: a message can set its own sender, `Message-ID` and one-click unsubscribe, and a `MailError` names the step that failed and whether the message may still have been delivered. JASIL also works with a host that routes several databases through `sessionmaker(binds=...)`, and a durable-job worker that does not stop in time no longer has its platform closed under it. Four security issues are fixed, in local storage, SMTP, S3 and geocoding. No migration is added, but three of the security fixes refuse a configuration or key that was accepted before, and restarting a worker that is still stopping now raises; see **Upgrading**.

### Added

- **Per-message mail options on `MailMessage`.** See [MailProvider](docs/providers-and-backends.md#mailprovider).
    - `from_address` sets the sender of one message (`From`, envelope sender and `Message-ID` domain); `mail.from_address` becomes the default. It is validated like the configured sender and JASIL keeps no allowlist, so take it from your own configuration, never from user input. ([#54](https://github.com/endurain-project/jasil/issues/54))
    - `list_unsubscribe` adds RFC 8058 one-click unsubscribe, which Gmail and Yahoo require of bulk senders: an `https` URL of at most 978 printable ASCII characters, sent unfolded as `List-Unsubscribe` with `List-Unsubscribe-Post: List-Unsubscribe=One-Click`. See [One-click unsubscribe](docs/providers-and-backends.md#one-click-unsubscribe). ([#56](https://github.com/endurain-project/jasil/issues/56))
    - `message_id` supplies the `Message-ID`, so the host can store it before sending and find the message in the relay's logs even if the process dies before recording the result. It must be an RFC 5322 dot-atom `<left@right>` of at most 250 characters, and opaque, never derived from personal data; without it one is generated as before. See [Choosing the Message-ID](docs/providers-and-backends.md#choosing-the-message-id). ([#55](https://github.com/endurain-project/jasil/issues/55))
- **A `MailError` says why a send failed and whether the message may have been delivered.** `kind` is a new `jasil.providers.MailFailure` naming the failed step (`auth_failed`, `sender_refused`, `recipient_refused`, `message_rejected`, `unreachable`, `connection_lost`, `deadline`, ...); `delivery_unknown` is `True` only when the connection was lost, or the deadline fired, after the body started going out; and `message_id` is set on every failure after the message was built. All three are keyword-only with defaults, so existing code is unaffected. ([#52](https://github.com/endurain-project/jasil/issues/52), [#53](https://github.com/endurain-project/jasil/issues/53))
- **`jasil.providers.MAIL_SEND_DEADLINE_SECONDS`** is public: the upper bound on one SMTP `send` (90 seconds, DNS lookups excepted), to size a lease or timeout around a send. The value may change in a minor release. ([#57](https://github.com/endurain-project/jasil/issues/57))
- **Hosts with several databases.** A session factory built with `sessionmaker(binds={Base: engine, ...})` instead of `bind=` works: JASIL's statements, its dialect checks (`SKIP LOCKED`, the idempotent insert) and the audit maintenance SQL go to the engine the rules give the base passed to `map_models`, and `jasil.orm.get_engine()` returns that engine. Keep JASIL's tables in the database of the domain tables that publish events, so the outbox commits with them. See [Configuration](docs/configuration.md#databases).

### Changed

- `SmtpMail` sends `MAIL FROM`, `RCPT TO` and `DATA` itself instead of through `smtplib`'s `send_message`, so it knows which step failed. The conversation on the wire is unchanged, including the `SIZE` declaration and success with a warning when only some recipients are refused; a refused `MAIL FROM` is reported as a sender refusal rather than a rejected message.
- **A durable-job worker that does not stop in time keeps its platform.** When a handler outlives the stop's join timeout, `jasil.lifecycle.shutdown()` logs a warning and leaves the platform open and published for it, instead of closing it so the handler failed and used one of its job's attempts; exiting the process, or calling `shutdown()` again once the handler is done, releases it. `jasil.jobs.service.stop_job_worker()` returns `False` in that case and `True` once no worker is left running (it returned `None`), and `start_job_worker()` raises `RuntimeError` while that worker is still finishing, where it returned without starting one.
- `jasil.orm.get_engine()` returns the engine of a session factory bound to a `Connection`, rather than the connection.

### Removed

- `jasil.container.SMTP_SEND_DEADLINE_SECONDS`, which was not covered; use `jasil.providers.MAIL_SEND_DEADLINE_SECONDS`.
- Internal helpers outside the API-stability contract that nothing used: `jasil.jobs.crud.enqueue_job` (use `insert_job`) and the `job_ids` parameter of `jasil.jobs.dead_letter.deliver_dead_letters` and `jasil.jobs.crud.claim_dead_letter_callbacks`.

### Security

- **Plain local storage areas keep keys that differ only in letter case or Unicode normalization apart.** On a filesystem that folds them (macOS, Windows), `alice/Report.pdf` and `ALICE/report.PDF` opened one file, so one key could read, overwrite or delete another's object. A key is now matched against the names on disk exactly, in plain areas and in the legacy layout: a read of the other spelling finds nothing, `delete` leaves the existing object alone, and a write or `url()` raises `StorageKeyConflictError`. Every plain-area operation lists the directories along the key's path to do so. See [StorageProvider](docs/providers-and-backends.md#storageprovider).
- **`SmtpMail` caps each server reply at 64 KiB.** `smtplib` limits the length of a reply line but not how many lines a reply has, so a relay, or anyone on the path before STARTTLS, could stream one reply into memory until the send deadline. A longer reply ends the send with a `MailError` of kind `unreachable` before the session is established and `connection_lost` after.
- **An S3 endpoint from the AWS configuration is held to the cleartext rule.** With no `endpoint_url` in the URI, boto3 takes one from `AWS_ENDPOINT_URL`, `AWS_ENDPOINT_URL_S3` or the AWS config file, and an `http://` one to a public host was accepted, so signatures, objects and presigned URLs crossed the internet unencrypted. It must now be `https://`, or `http://` to a private host, as in the URI. The check runs once, when the backend is built.
- **Cleartext geocoding (`+http`) never goes through an environment proxy.** `requests` took one from `HTTP_PROXY`, so the coordinates went unencrypted to a host the address check never saw. `https` requests still use the environment's egress proxy.

### Fixed

- `MemoryState.incr` and `MemoryState.record_tiered_failure` refuse a stored value, an amount or a result outside the signed 64-bit range with `ValueError`, leaving the counter unchanged, as Redis does.
- An event payload upgrader receives a copy of the payload, so one that edits its dict in place no longer changes the payload the event's other handlers read.
- Downgrading past `rev0003` refuses, before renaming anything, when one of the host's tables has one of the old unprefixed names, instead of failing part-way.
- The `rev0008` upgrade notes for MySQL and MariaDB said processes of the previous release are unaffected. They are not; see **Upgrading**.

### Upgrading

- Three security fixes refuse something 0.17.0 accepted, which [API stability](docs/api-stability.md) lets a security fix do in a minor release. Check each before upgrading:
    - An S3 endpoint taken from `AWS_ENDPOINT_URL`, `AWS_ENDPOINT_URL_S3` or the AWS config file must be `https://`, or `http://` to a host that resolves only to private addresses; otherwise building the platform raises `ValueError`. Change the endpoint first.
    - A `+http` geocoder is no longer reached through `HTTP_PROXY`, so it must be reachable directly.
    - In a plain local storage area on macOS or Windows, a key that differs from an existing one only in letter case or Unicode normalization now raises `StorageKeyConflictError` on write and finds nothing on read. If your keys can differ that way, choose one spelling, for example lowercase.
- Restart code that calls `start_job_worker()` after a `stop_job_worker()` that returned `False` now gets `RuntimeError` while the old worker finishes its handler; call it again once `stop_job_worker()` returns `True`.
- Upgrading MySQL or MariaDB from 0.15 or earlier: upgrade every process that runs audit maintenance together with migration `rev0008`. The older maintenance treats the audit log as a plain table, so the new trigger refuses its row `DELETE` on every pass, each time after it has committed an `audit.retention.prune` entry for a prune that did not happen, and it never creates partitions, so inserts fail once the ones `rev0008` created run out (`audit.partition_days_ahead` days, 7 by default) unless a process of 0.16 or later runs maintenance. See [Audit trail](docs/audit.md#upgrading).

## [0.17.0] - 2026-11-04

This release fixes the first audit write on a fresh SQLite database failing with `database is locked`. Migration `rev0010` creates the `jasil_instance` row, and `ensure_instance_id` is now public.

### Added

- **`jasil.audit.ensure_instance_id(engine)`** is public. Call it once at startup, or after `create_all` in a test suite, so the first audited write finds the `jasil_instance` row. See [Audit trail](docs/audit.md#the-two-write-paths).
- **Migration `rev0010`** creates the `jasil_instance` row if it is missing and keeps one that exists. A database migrated to it never creates the row on the first audited write. Previous-release processes are unaffected during a rolling deploy, and the downgrade leaves the row.

### Fixed

- The first audit write on a fresh SQLite database no longer fails with `database is locked` from `sync_catalog()`, which now creates the instance row before its own session writes. A `create_all` database whose first write is a `stage()` after another write in the same transaction still needs `ensure_instance_id` first. ([#50](https://github.com/endurain-project/jasil/issues/50))

### Upgrading

- Run migration `rev0010`. It only inserts the `jasil_instance` row when it is missing, so nothing is locked or rebuilt, and processes of the previous release keep working while it applies. A script rendered with `--sql` seeds nothing, because its id would be shared by every database it runs on. A database built with `create_all` runs no migration: call `jasil.audit.ensure_instance_id(engine)` once at startup.

## [0.16.0] - 2026-11-04

This release brings the audit trail's guarantees to MySQL and MariaDB, lets a service switch off the capabilities it does not use, and lets a publisher choose the id of the events it publishes. One change is breaking: `retention_floor_sql` returns a list. Migrations `rev0008` and `rev0009` need attention before you deploy; see **Upgrading**.

### Added

- **The audit trail on MySQL and MariaDB gets PostgreSQL's guarantees.** Migration `rev0008` (MySQL 8.0.1+, MariaDB 10.6+) partitions `jasil_audit_log` by UTC day (`RANGE COLUMNS(occurred_at)`, partitions `pYYYYMMDD`), rejects `UPDATE` and `DELETE` with triggers, and adds the `SQL SECURITY DEFINER` procedures `jasil_audit_ensure_partitions(days_ahead)` and `jasil_audit_drop_partitions(cutoff, prune_at)`, which drop whole partitions, refuse a cutoff inside the retention floor baked in from `audit.retention_floor_days`, and record the prune. `run_audit_maintenance` creates and drops partitions through them, as on PostgreSQL, and logs once when a MySQL audit log is still a plain table. `adopt_existing_schema` reports a MySQL audit log missing any of them, and adopts a plain one from a database at `rev0006` or `rev0007` at `rev0007`. A MySQL schema built by `create_all` with this release is refused, as on PostgreSQL, because it already has the `rev0009` outbox index; build a new database with `upgrade`. See [Audit trail](docs/audit.md#on-mysql-and-mariadb).
- **`dialect="mysql"` on `grants_sql` and `retention_floor_sql`**, for MySQL and MariaDB. The MySQL grants only grant: MariaDB cannot revoke a privilege that was never granted. See [Roles and grants](docs/audit.md#roles-and-grants).
- **`none://` disables storage, the event bus or realtime hints.** `storage_uri`, `events_uri` and `realtime_uri` accept `none://` for a service that does not use the capability. Storage methods raise `StorageBackendUnavailableError`; best-effort publishes are dropped (logged at debug) and `subscribe` raises the new public `CapabilityDisabledError`; durable delivery through the outbox is unaffected. An unset `realtime_uri` follows `events_uri`, so `events_uri="none://"` alone disables realtime. The capability report shows `disabled`, and the deployment consistency checks skip a disabled capability. `state_uri` and `lock_uri` do not accept it. See [Providers and backends](docs/providers-and-backends.md#eventbusprovider).
- **Publishing with a known event id.** `publish`, `publish_committing` and `publish_on_commit` take `event_id` and return it (`str | None`); `publish_many_committing` and `publish_many_on_commit` take `event_id_for`, a callable from a payload to an id or `None` like `metadata_for`, and return one entry per payload in order (`list[str | None]`). An entry is `None` for an event the best-effort route could not publish during the call; on the durable route a failure raises, so every entry is an id. On the durable route the outbox keeps one row per `event_id` (unique index `uq_jasil_event_outbox_event_id`, migration `rev0009`): staging an id already there writes nothing, records nothing in the event log and returns the id, provided the stored row has the same `event_type` and payload. A different `event_type` or payload under the same id raises `ValueError` (the message names the field, never the payload), which `publish` logs and swallows. An explicit id is at most 36 characters of lowercase `a-z`, `0-9`, `.`, `_` and `-` (the rule queue names follow, so ids compare the same under every collation), and any other is refused with `ValueError` before anything is committed or staged. A payload published under an id that is already stored must be JSON-native, or the comparison raises `TypeError`. The guarantee lasts while the outbox row does, until `jobs.retention_days` prunes it; the bus route does not dedup; and a payload that differs between repeats is refused, so derive it deterministically from the id. See [Events and the outbox](docs/events-and-outbox.md#publishing-with-a-known-id).

### Changed

- **Breaking:** `retention_floor_sql` returns `list[str]`, the statements to run in order (one on PostgreSQL), because MySQL needs `DROP PROCEDURE` before `CREATE PROCEDURE`. Run each one where you ran the single statement.
- The publish functions return the event's id (or a list of them) where they returned `None`. Additive: a caller that ignored the result is unaffected.
- `jasil.jobs.outbox.add_to_outbox` returns `None` when a row for the event's id already exists, and raises `ValueError` when that row has a different `event_type` or payload.
- The event log keeps one row per event id without logging a warning for a repeat: `record_published` ignores an id that already has a row, and the `processing` / `completed` / `failed` transitions update only a row of the same `event_type` that is not `queued`, so a bus event never rewrites a durable event's row or another event type's. `jasil.event_log.crud.mark_processing`, `mark_completed` and `mark_failed` take the `Event` instead of its id.
- SQLite is documented as a development and test database for the audit trail; MySQL and MariaDB are no longer.
- Dependencies are refreshed across the runtime, development and docs groups, and the dependency cooldown is shortened from 30 to 7 days.

### Upgrading

- On MySQL and MariaDB, run migration `rev0008` as the account that should own the audit procedures. With binary logging on (the MySQL 8 default) creating its triggers needs `SUPER` or `log_bin_trust_function_creators=1`, or the revision fails. Partitioning rebuilds the audit log, blocking writes to it while its rows are copied. It cannot be rendered with `--sql`. Upgrade every process that runs audit maintenance together with it: the maintenance of the previous release cannot prune a partitioned log and never creates its partitions (corrected in 0.18.0; see [Audit trail](docs/audit.md#upgrading)). Then grant the accounts with `grants_sql(..., dialect="mysql")`. Other databases are unchanged.
- Run migration `rev0009` before deploying the producers of this release: it adds the unique index on `jasil_event_outbox.event_id` that a reused event id relies on. Processes of the previous release always mint a fresh UUIDv4 id and keep working while it applies. The build fails if the outbox already holds two rows with the same `event_id`, which only a host that wrote rows with `jasil.jobs.outbox.add_to_outbox` directly can have: remove the duplicates and run it again. On PostgreSQL the index is built `CONCURRENTLY`, so producers keep writing; with your own Alembic history set `transaction_per_migration=True`.
- If you call `retention_floor_sql`, run every statement of the list it now returns.

## [0.15.0] - 2026-11-01

### Added

- **Durable job handlers run in an audit context and under their request id.** The runner opens `audit_context(actor_type="system", source="worker", event_id=...)` around every handler, so an audit row staged in a handler names the event that caused it instead of an anonymous API call, and a `correlation_scope` with the `request_id` the event carried, so the handler's audit rows and events trace back to the originating request even in a host that installed a correlation provider. Both scopes win over an installed provider and close however the handler ends, `ContinueJob` included. A handler that knows who it acts for opens its own `audit_context(...)` on top. See [Durable jobs](docs/durable-jobs.md#the-context-a-handler-runs-in).
- **`jasil.correlation.correlation_scope(value)`.** A block whose correlation id wins over an installed provider and over `set_correlation_id`; `None` means the block has no id. See [Configuration](docs/configuration.md#correlation-ids).
- **`ContinueJob`.** A durable handler that made progress and has work left raises `jasil.jobs.ContinueJob(delay_seconds=0.0, reason=None)` to requeue itself for the rest, for work drained in bounded passes such as rate-limited sends, paginated exports or large imports. The job returns to `pending`, available `delay_seconds` from now (clamped to between 0 and `jobs.defer_max_seconds`, no jitter), with its lease cleared and `last_error` set to the reason. It does not count against `jobs.max_deferrals`, and it restarts the failure budget, so `max_attempts` bounds the failures since the last continuation rather than the length of a long run. After the new `jobs.max_continuations` (default `10000`) continuations the next `ContinueJob` is an ordinary failure. Applied only while the worker still owns the claim. Recorded as a `continued` attempt outcome and logged at `INFO`. A `delay_seconds` that is not a finite number raises `ValueError`. See [Continuing a job](docs/durable-jobs.md#continuing-a-job).
- `Event.continuation_count`, and `continuations` on `JobDetail` and the admin `DeadLetterJob`.
- `jasil.jobs.crud.mark_job_continued`.
- **Audit retention source.** `jasil.audit.configure_retention_source(fn)` installs a callable returning an `AuditRetention(retention_days, legal_hold)`, for a retention an administrator edits while the system runs. `run_audit_maintenance` calls it once per run and uses that value for the retention-change record, the checkpoints it seals and the prune, in place of `audit.retention_days` and `audit.legal_hold`. A value `AuditSettings` would refuse, or a source that raises, is logged and the run seals and prunes nothing. `None` restores the settings; `jasil.audit.reset` and `jasil.testing.reset_all` remove it. See [Audit trail](docs/audit.md#retention-the-host-edits-at-run-time).

### Changed

- An audit row staged in a durable job handler now says `system`/`worker` with the handler's `event_id`, and carries the originating request id, where it used to say `anonymous`/`api` with no event or request id (or whatever the host's providers returned in the worker thread). A handler that set `set_context(...)` / `set_correlation_id(...)` itself must use `audit_context(...)` / `correlation_scope(...)` instead: the runner's scopes win over both.
- `new_event`, and so every publish, raises `TypeError` when `metadata["request_id"]` (`META_REQUEST_ID`) is neither a string nor `None`. Such a value would have become a durable handler's correlation id and failed every audit row it staged. Envelopes rebuilt from stored rows are not checked, so a row written before this release is still handled.
- Migration `rev0007` adds `jasil_processing_jobs.continuations` and `budget_offset` (both default 0). The budget against `max_attempts` is now `attempts - deferrals - budget_offset`, used by failures, the reaper and `Event.retry_count`; a continuation sets `budget_offset` to `attempts - deferrals`. Without continuations nothing changes. Run the migration before deploying; processes of the previous release neither read nor write the columns, and would count the claims before a job's last continuation as attempts.

No breaking changes: `ContinueJob` is opt-in, and a job that never continues behaves exactly as before.

## [0.14.0] - 2026-10-30

This release adds the audit trail and hardens the substrate around it: durable jobs, publishing, migrations, storage, the event buses and the outbound calls. The audit trail writes nothing until the host calls its API, and every addition is optional. The breaking changes are listed under **Upgrading**.

### Upgrading

1. **State.** Stop passing `ttl_seconds=0` (or a negative value) to `StateProvider.set`, `set_if_absent` or `incr`: pass `None` for no expiry. `delete_prefix("")` is refused too.
2. **Redis event bus.** If anything recovers stuck entries from the stream with `XPENDING` / `XAUTOCLAIM`, drop it: a failed entry is now acked, and durable jobs are the retrying path.
3. **Job settings.** Check your `JobSettings`: every field is validated when the object is built, so a value the pipeline cannot honour raises where you configure JASIL instead of when a worker starts, or not at all.
4. **Dead-letter callbacks.** Register `on_dead_letter` callbacks in the process that runs `schedule_job_maintenance`: the scheduled sweep is now the only thing that calls them.
5. **Migrations.** If you run JASIL's revisions from your own Alembic history, set `transaction_per_migration=True` in your `env.py`: on PostgreSQL `rev0002`, `rev0004` and `rev0006` commit before building their indexes concurrently. If your declarative base's `MetaData` names a `schema`, drop it: `upgrade`, `downgrade` and `adopt_existing_schema` refuse such a base. `adopt_existing_schema` also refuses schemas it used to accept (see **Changed**).
6. **Storage.** Rename any storage area that starts with `.jasil-` in any letter case, such as `.JASIL-exports`. Areas, keys and prefixes with a control character or longer than 1024 UTF-8 bytes are refused, and an S3 `url` / `serve` with `expires_in` outside 1 second to 7 days raises `ValueError`.
7. **Outbound hosts.** If a reverse-geocoding host resolves to the shared address space `100.64.0.0/10` or an IPv6 site-local address, add it to the SSRF allowlist. Use `nominatim://` or `photon://`, not the `+http` forms, for a geocoding host on the internet; an `https://` S3 `endpoint_url` unless the store is on your private network; and `smtps://` or a private address rather than cleartext mail to a 6to4 (`2002::/16`) address.
8. **Publishing.** Catch or prevent an `event_type` longer than 100 characters or a `source` longer than 50 passed to `publish_committing`, `publish_on_commit` and their batch forms: they raise `ValueError` before committing, where the best-effort route used to commit, log the failure and drop the event.
9. **Events.** Pass a `dict` as the `payload` and `metadata` of every event: `new_event` and `Event` raise `TypeError` for anything else.
10. **Deployment profiles.** A `custom` deployment that declares several processes (`web_workers` above 1, or standalone job workers) must not resolve state, the event bus, the realtime channel, the lock or mail to `memory://` or `noop://`; set those URIs to shared backends, or declare a single process.
11. **Admin dashboards.** Publish a platform before calling `jasil.admin.get_jobs_summary` or `get_event_log_summary`, which now measure their window from its clock. All three summaries take `hours` from 1 to 8784, and the two list limits from 0 to 500.

### Added

- **Audit trail (`jasil.audit`).** A complete, append-only record of who did what, written synchronously on the caller's own session so the audit row and the change commit or roll back together, identically with or without durable jobs. `stage(db, action, ...)` / `stage_many` add the row to the caller's session and never commit; they **fail closed** (validation and storage errors propagate). `record_detached(action, outcome=..., ...)` writes on a session of its own for denials, failed logins and CLI commands and **fails open** (logged without the row's values, counted, never raised); `get_audit_health()` reports `write_failures`, `last_failure_at`, `furthest_partition_date` and `last_checkpoint_at`. Every timestamp comes from the platform clock. See [Audit trail](docs/audit.md).
  - **Catalog.** `AuditAction`, `AuditCatalog`, `get_catalog()`, `Category`, `Severity`, `Outcome`. Ids are `<module>.<resource>.<verb>`, stable forever; `details` are validated against a versioned `details_model` and capped at `audit.max_details_bytes`, and a NUL character or a number that is not finite is refused in a target or in `details` (PostgreSQL cannot store either, so the outcome is the same on every dialect). A description is limited to the widths of its columns, 200 and 500 characters. The substrate registers `audit.retention.prune`, `audit.retention.change`, `audit.integrity.violation` and `audit.catalog.sync`. `sync_catalog()` publishes the catalog to `jasil_audit_actions` for readers that cannot import the host's code; the application that registers every action calls it at startup.
  - **Context.** `AuditContext`, `set_context`, `get_context`, `audit_context(...)`, `configure_provider`: a `ContextVar` modelled on `jasil.correlation`. `request_id` is always read from `jasil.correlation`. Ids and `credential_type` are checked against their columns and refuse a NUL character; the client address and user agent are clipped, with a NUL replaced. A provider that raises is logged by exception type and the row is written without its context.
  - **Query surface.** `list_entries` (keyset-paginated, always time-bounded to at most 31 days, fourteen filters), `get_entry`, `summary`, `list_catalog` and `verify_checkpoints`, with Pydantic schemas. `verify_checkpoints` covers at most 366 days per call and takes one public key or a list of them, so a trail signed across a key rotation, pruned windows included, verifies in one call. It reports a gap between checkpoints even when every checkpoint inside the range was deleted, and rows dated before the first checkpoint.
  - **Maintenance.** `run_audit_maintenance()` and `schedule_audit_maintenance(scheduler, run_at_startup=True)`: retention-change record, partitions, checkpoints, retention, each step isolated, under its own lock. Scheduled by the host, like `jasil.retention`. It never syncs the catalog, so it can run in a process that registers only JASIL's own actions.
  - **Tamper evidence.** Signed (Ed25519), hash-chained checkpoints over fixed windows with a grace period, stored in `jasil_audit_checkpoints` and optionally copied to a write-once external sink: `AuditSink` (`write_once`, `read`) / `AuditSinkConflictError` in `jasil.providers`, `Platform.audit_sink` (default `None`), and the `file://` and `s3://` backends selected by `audit.external_sink_uri`. The `s3://` sink writes each checkpoint with a conditional `PutObject` (`If-None-Match: *`), so a bucket policy can deny every overwrite; a store without conditional writes fails every seal. The `distributed` profile refuses a `file://` sink, whose copies would scatter across nodes' disks (`jasil.capabilities.check_audit_sink_consistency`). `audit.legal_hold` binds JASIL's maintenance; the database function enforces only the retention floor (see [Retention](docs/audit.md#retention) for a hold the database enforces). Each checkpoint signs the `retention_days` and `legal_hold` in force when it was sealed: verification excuses an emptied window only where a checkpoint's signed retention covers it, and retention never prunes past what the newest sealed checkpoint allows, so never a row that was not sealed. A seal retried after a crash between the sink and the database write stores the copy the sink already holds. New optional extra `jasil[audit]` (`cryptography`); unsigned, hash-chained checkpoints need nothing.
  - **Settings.** `AuditSettings` (`JasilSettings.audit`): `enabled`, `retention_days` (90), `retention_floor_days` (30), `legal_hold`, `partition_days_ahead` (7), `checkpoint_window_minutes` (15), `checkpoint_grace_minutes` (5), `signing_key`, `external_sink_uri`, `max_details_bytes` (4096), `app_name` (at most 100 characters), `app_version` (at most 50), all validated when the object is built, `signing_key` included (base64 of 32 bytes).
  - **SQL for the host.** `grants_sql(runtime_role, reader_role, *, maintenance_role=None, schema=None)` and `retention_floor_sql(floor_days, schema=...)` (the schema is required).
  - **Testing.** `jasil.testing.capture_audit()` / `AuditCapture` (with `assert_audited`), working with `audit.enabled = False` and in both `JOBS_ENABLED` modes; `reset_all()` also resets the audit state.
- **Migration `rev0006`.** Adds `jasil_audit_log`, `jasil_audit_actions`, `jasil_audit_checkpoints` and `jasil_instance`. On PostgreSQL (13 or newer) the log is range-partitioned by day, `UPDATE`, `DELETE` and `TRUNCATE` are rejected by triggers, and two `SECURITY DEFINER` functions (`jasil_audit_ensure_partitions`, `jasil_audit_drop_partitions`) manage the partitions whatever the caller's `TimeZone`, `DateStyle` or `standard_conforming_strings`. The latter, `jasil_audit_drop_partitions(cutoff, prune_at)`, refuses a cutoff inside a retention floor baked in from `audit.retention_floor_days` when the migration runs, and drops whole partitions only; it stamps its `audit.retention.prune` row `prune_at`, which maintenance sets to the platform clock's instant (the database's `now()` when omitted), so the row never lands in a window an application clock ahead of the database has already sealed; both wait at most 10 seconds for a lock. Other dialects get a plain table. The revision also adds the nullable `jasil_processing_jobs.event_timestamp`, so a durable subscriber's (and an `on_dead_letter` callback's) envelope carries the event's publish `timestamp`, as documented, rather than the time its job was enqueued, and indexes `jasil_processing_jobs.created_at` for the jobs dashboard, `CONCURRENTLY` on PostgreSQL. Run it as the role that should own the audit table and functions; to render it as SQL, pass `-x schema=<name>`. Processes of the previous release keep running while it applies. Downgrading drops the audit trail.
- `new_event` takes `now`, the instant to stamp; the publish functions pass the platform clock's.

### Changed

- **BREAKING: `StateProvider` backends refuse the arguments they used to read differently.** A `ttl_seconds` of zero or less raises `ValueError` (memory took it as already expired, Redis as no expiry, so a computed TTL of 0 made a permanent key), and so does `delete_prefix("")` (on Redis it deleted every key in the database, the event stream included). On Redis, a command refused for the key's value (`WRONGTYPE`, `incr` of a non-integer) raises `ValueError`, as on memory, instead of `StateBackendUnavailableError`; a server condition (a read-only replica, out of memory, `MISCONF`, `BUSY`, `NOREPLICAS`) is still `StateBackendUnavailableError`.
- **BREAKING: the event buses run every handler, and the Redis bus acks a failed entry.** A handler that raises no longer keeps the event from the handlers after it. In process, the failure then reaches the publisher as before (several together as an `ExceptionGroup`). On Redis it is logged and recorded, and the entry is acked: left pending it was never read again and only grew the pending-entries list. The Redis bus is documented as what it is, best-effort and at most once per event.
- **BREAKING: `JobSettings` validates every field when it is built.** `batch_size` is 1 to 1000, `poll_interval_seconds` and `heartbeat_interval_seconds` are greater than zero, `max_attempts` is at least 1, `backoff_base_seconds`, `defer_max_seconds` and `max_deferrals` are at least 0, and `backoff_max_seconds` is not below `backoff_base_seconds`; the lease and runtime rules that `build_runner` checked are checked here too. Durations (`lease_seconds`, `max_runtime_seconds`, both backoff fields, `defer_max_seconds` and the two intervals) are at most a year and `retention_days` at most 36500, here and in the new `EventLogSettings` validation, so no value overflows a date at run time; NaN is refused. A zero poll interval made an idle worker poll the database in a hot loop.
- **BREAKING: the `custom` profile is held to the state, lock and mail rules.** It was exempt from refusing `memory://` state, event bus and realtime channel, a `noop://` lock and `memory://` mail in a deployment that declares several processes. It promises no defaults, but the rules compare the URIs you set with the topology you declared, and a process-local backend contradicts several processes under any profile: lockout counters split per process, scheduled jobs run once per process, mail is dropped.
- **BREAKING: `Event` refuses a `payload` or `metadata` that is not a dict** with `TypeError`, in `new_event` and when an `Event` is built by hand. A list stored in the outbox failed the relay's read on every pass and stalled every event queued behind it.
- **BREAKING: `on_dead_letter` callbacks run only in the scheduled sweep**, every 60 seconds, never in the worker that dead-lettered the job: a slow or hung callback held the worker and the leases of the jobs behind it in its batch. The delivery limits (10 deliveries, jobs dead-lettered in the last 7 days) are documented.
- **BREAKING: storage addresses are stricter.** Every area whose name starts with `.jasil-`, in any letter case, is reserved; a case-insensitive filesystem reached the private directories under another spelling. A control character in an area, key or prefix, or one longer than 1024 UTF-8 bytes, is refused on both backends (on S3 the bucket prefix and area count toward the limit): S3 refused them as an outage, and local disk stored keys S3 could not.
- **BREAKING: migrations refuse what they cannot honour.** `upgrade`, `downgrade` and `adopt_existing_schema` refuse a base whose `MetaData` names a `schema`, since the migrations create JASIL's tables in the connection's default schema. `adopt_existing_schema` also refuses a `NOT NULL` column missing its database default, a missing named `CHECK` constraint, an unexpected unique index, and, on PostgreSQL, an audit log without its partitions, append-only triggers or functions: each breaks a guarantee `upgrade()` would not restore.
- **BREAKING: outbound calls reach fewer addresses.** The reverse-geocoding address check refuses every address that is not globally reachable, including the shared address space `100.64.0.0/10` (where one cloud serves instance metadata) and IPv6 site-local. `nominatim+http://` and `photon+http://` are refused for a host that resolves to a public address, and an S3 `endpoint_url` must be `https://`, or `http://` to a host that resolves only to private addresses. Cleartext mail no longer counts a 6to4 (`2002::/16`) address as private.
- **BREAKING: the admin dashboards are bounded and follow the platform clock.** `jasil.admin.get_jobs_summary`, `get_event_log_summary` and `get_workers_summary` take `hours` from 1 to 8784 (366 days), and the two list limits from 0 to 500: an unbounded window read every retained row, and a huge one overflowed. The jobs and event-log summaries measure their window from the platform clock and raise `RuntimeError` when no platform is published.
- **BREAKING: publishing refuses an over-long `event_type` or `source`.** `publish_committing`, `publish_on_commit` and their batch forms raise `ValueError` for an `event_type` or `source` longer than its column before committing or staging anything, on the best-effort route as on the durable one, which used to commit, then log the failure and drop the event. Events are stamped by the platform clock. A failed publish is logged by exception type, and the driver error it wraps, without the message or traceback: a SQLAlchemy error's text carries the statement parameters, which are the event's payload and metadata.
- **Migrations run safely beside a running release.** `jasil.migrations.upgrade` commits each revision on its own and holds a database lock for the run (PostgreSQL, MySQL and MariaDB), so replicas starting together no longer collide. On PostgreSQL `rev0002`, `rev0004` and `rev0006` build their `jasil_processing_jobs` indexes `CONCURRENTLY`, so the previous release's workers keep claiming jobs, and a run that fails resumes from the last committed revision, including a fresh install interrupted after its first revision and one interrupted in an index build (SQLite and MySQL commit each statement, so a revision that fails part-way cannot be re-run there; see [When a migration fails](docs/observability.md#when-a-migration-fails)). `verify_schema_current` accepts, with a warning, a revision only a newer JASIL records, so a previous-release replica restarting during a rolling deploy starts.
- **Durable jobs.** A job's stored failure reason (`last_error`, the attempt history and the `error` an `on_dead_letter` callback receives) is `"<ExceptionType>: <message>"`, so an exception with an empty message still names the failure. The outbox relay logs a warning when an event has no durable subscriber registered in its process, which marks it relayed with no jobs.
- **Event log.** `jasil_event_log` timestamps (`created_at`, `processed_at`, `completed_at`) come from the platform clock in UTC instead of the database's `now()`, which on MySQL is the session time zone's local time read back as UTC. Rows written by a previous release keep the database's value.
- **Storage.** Local storage flushes each write to disk before the rename that publishes it and syncs the directory after, so a write that returned survives a crash; writes are slower for it. The S3 client waits at most 10 seconds to connect and 60 seconds for each read.
- `jasil.orm.map_models` refuses, after `reset()`, a different base from the one JASIL's models were first imported against, instead of mapping no tables into it.
- [API stability](docs/api-stability.md) classifies every exported name. It now lists `jasil.deps.get_geocoding`, `jasil.orm.jasil_table_names` / `legacy_table_names` / `is_models_mapped` / `is_sessionmaker_configured`, `jasil.settings.is_configured`, `jasil.migrations.jasil_include_object` / `VERSION_TABLE`, `jasil.capabilities.build_capability_report` with its `CapabilityReport` / `CapabilityRow` and `StateSource`, and `jasil.profile.StateBackendKind`, and states that the other exported helpers and the backend classes are not covered.

### Removed

- `JobRunner.reap_once`, which no scheduled job called; the reaper is `schedule_job_maintenance`'s job. Also the internal `jasil.jobs.crud.get_job` and `reclaim_expired_leases_detailed`, and `jasil.backends.geocoding_http.build_reverse_endpoint`.

### Fixed

- **Durable jobs.** A durable handler that raises `SystemExit`, `KeyboardInterrupt` or a cancellation has its failure recorded and the rest of its batch returned to `pending` before the exception ends the worker, which logs it at `ERROR`; the job stayed claimed until its lease expired. A `DeferJob` whose `retry_at` is not a usable instant fails the attempt, with the cause recorded, instead of leaving the job claimed until its lease runs out. The scheduled reaper reclaims expired leases in batches of 100 until none are left, up to 10 000 a run, instead of 100 a minute. A dead-letter callback delivery claimed before a replay can no longer settle the delivery of the job's next dead letter, and the reaper's dead-letter path clears `locked_at` like every other terminal path. Renewing or releasing a batch of about a thousand held claims no longer exceeds SQLite's expression depth. The outbox relay issues no `SELECT` per job it inserts. `JobHandlerRegistry` is safe to use from several threads, and registering a subscriber again under another event type moves it instead of leaving it listed under both. `supports_skip_locked` and the durable-job enqueue recognise the `mariadb` dialect name, so a `mariadb+...` URL gets `SKIP LOCKED` and no longer fails every enqueue.
- **Publishing.** `publish_on_commit` dispatches the payload as it was when published: a dict changed before the commit no longer changes the event. `publish_many_committing` no longer raises after the domain commit when `metadata_for` fails on the best-effort path; that event is logged and skipped.
- **Event log and retention.** `record_queued_in` flushes the caller's own pending rows before its savepoint, so a constraint violation of theirs surfaces as itself instead of being logged as an event-log failure and leaving the session unusable. A failing event-log prune no longer stops the job tables being pruned, and what was deleted is still reported.
- **Redis event bus.** The consumer recreates its consumer group when Redis has lost it (a restart without persistence, or a flush) instead of failing every poll. A failed ack is logged and the rest of the batch still handled. A restart after a `stop()` that timed out no longer revives the old consumer thread, two concurrent `start()` calls start one consumer, and a handler may stop the bus it runs on. While Redis is down the consumer backs off from 1 to 30 seconds and logs one traceback per outage instead of one per second. An envelope is serialized before it is recorded `published`, so one that cannot be sent leaves no row behind.
- **Redis clients.** `Platform.close()`, and a failed `build_platform()`, give back only the clients that platform took; a client is closed when no platform in the process uses it. Another platform's clients were closed under it.
- **Realtime.** A hint nested past the JSON parser's depth is ignored instead of tearing down every subscriber's connection, and one sent that deep raises `ValueError` as documented. A payload over the envelope cap that another publisher put on the channel is ignored before it is parsed.
- **State and locks.** `MemoryState` sweeps expired keys on a write at most once a minute; a key that expired without being read again stayed in memory for the life of the process. `MemoryState.delete_prefix` counts only keys that were still alive and `MemoryState.incr` refuses what Redis would (padding, underscores, a leading plus or zero), so the two backends agree. `RedisState.incr` with a TTL sends `INCRBY` and `EXPIRE` in one transaction, so a failure between them cannot leave a counter that never expires, and `iter_keys` lists each key once and skips one that is not text. `PgAdvisoryLock` holds its lock on an autocommit connection, so `idle_in_transaction_session_timeout` cannot end the session and release the lock under the guarded work, and logs at `ERROR` and discards the connection when the lock was lost before release or the acquire statement failed.
- **Storage.** `LocalStorage.save` writes through a temporary file and an atomic rename, as `save_stream` does, so a failed overwrite leaves the previous object instead of a torn one. A `save` racing a `delete` of the same key can no longer publish a payload without its identity file, which made `get`, `exists` and `delete` fail until the key was saved again. A refused or failed write of a new key leaves no identity file or directory behind. Listing skips a symbolic link before resolving it, so a link loop cannot make a whole area unlistable. A first write syncs the parent of each directory it created. With `legacy_layout=True`, a key component too long for the filesystem is absent rather than an outage. S3 presigned URLs are signed with Signature Version 4, which SSE-KMS objects and SigV4-only stores require, and `download_as` and `content_type` refuse any control character, not only CR and LF. S3 `upload_part` works against a plain-`http://` endpoint (it raised `AttributeError` there), botocore can resend a part after a transient failure, and a source shorter or longer than `size` raises `ValueError` before any request is sent; the part is staged in memory up to 8 MiB and in a temporary file beyond that, so allow temporary disk for the largest part in flight. S3 `cleanup_uploads` goes on with the rest of the sessions after one it cannot read, abort or delete, and reports what failed afterwards as `StorageBackendUnavailableError` with the cause chained; an invalid manifest is named in the log. `s3://user:secret@bucket` and an `endpoint_url` with credentials are refused, since the secret became the bucket name and reached botocore's errors.
- **Reverse geocoding and network checks.** Reverse geocoding has an overall 30-second deadline on top of the per-read timeout: a watchdog shuts the request's sockets down when it passes, headers included, TLS and proxied connections too, so an upstream dripping its reply cannot hold the caller for hours. (On Windows `shutdown` does not wake a blocked read, so only the per-read timeout applies there.) The address checks refuse 6to4, Teredo and NAT64 local-use addresses, and treat the globally reachable corners of `2001::/23` as public for cleartext mail, on every supported interpreter. A place name from the upstream longer than 256 characters (1024 for `display_name`) or containing a control character is dropped.
- **Validation.** A hostname (`mail.ehlo_hostname`, a geocoding host) is matched as ASCII and as a whole: a trailing newline and letters such as the Kelvin sign passed and then failed every send. A mail URI with a control character or space anywhere in it is refused, so `mem\nory://` cannot slip past the multi-process memory-mail check.
- **Composition.** `lifecycle.shutdown` and `Platform.close` log and continue when closing the platform or stopping the realtime provider raises, as documented. A reloading provider no longer lets a slow older read of the settings overwrite a newer backend. A `redis://` or `s3://` URI without its extra names the extra to install instead of a bare `ModuleNotFoundError`. A correlation-id provider that raises is logged once, by exception type. `check_length` no longer echoes the refused value. `install_test_platform` roots an explicit `local://<path>` storage URI in `data_dir`.
- **Secrets.** A malformed capability URI is no longer echoed, password included, by the "Unsupported scheme" errors, the startup report or a Redis client error. `state_uri`, `events_uri`, `realtime_uri`, `storage_uri`, `mail.uri`, `geocoding.uri` and `audit.external_sink_uri` are left out of the settings' `repr`. A `MailError` raised because the mail settings source failed no longer chains the source's exception, whose text may carry a secret from the host's store.
- **Settings.** `JasilSettings` takes `profile` and `job_worker_mode` as their names too (`"distributed"`), and refuses a misspelt one; a plain string passed every deployment check unmatched.

## [0.13.0] - 2026-10-27

### Added

- `LocalStorage(..., plain_areas=...)` and `StorageSettings.local_plain_areas` opt selected local-storage areas into readable `{data_dir}/{area}/{key}` paths. Other areas retain the private hashed layout, and S3 ignores the setting. Plain areas read and list older hashed-layout objects and migrate them to the plain path on overwrite; delete removes both copies. Plain writes are atomic and do not create identity sidecars.
- `StorageKeyConflictError` reports a file/directory key conflict in plain local areas. Unlike S3, plain local storage cannot store both `a` and `a/b` in the same area.

No breaking changes: plain areas are opt-in and the default local layout is unchanged.

## [0.12.0] - 2026-10-26

### Added

- **`DeferJob`.** A durable handler raises `jasil.jobs.DeferJob(retry_at, reason=None)` to run again later without failing. The job returns to `pending` with `available_at = retry_at` and its lease cleared, `last_error` set to the reason, and the claim is **not** counted against `max_attempts`; it never dead-letters and never runs `on_dead_letter`. `retry_at` is clamped to between now and the new `jobs.defer_max_seconds` (default `86400`) with up to 10% jitter, and after `jobs.max_deferrals` (default `100`) deferrals the next `DeferJob` is an ordinary failure. Applied only while the worker still owns the claim. Recorded as a `deferred` attempt outcome and logged at `INFO`.
- `Event.deferral_count`, and `deferrals` on `JobDetail` and the admin `DeadLetterJob`.
- `jasil.jobs.crud.mark_job_deferred`.

### Changed

- Migration `rev0005` adds `jasil_processing_jobs.deferrals` (default 0). `attempts` still counts every claim; the budget against `max_attempts` is `attempts - deferrals`, used by failures, the reaper and `Event.retry_count`. Without deferrals nothing changes. Run the migration before deploying; processes of the previous release neither read nor write the column, and would count a deferred claim as an attempt.

No breaking changes: `DeferJob` is opt-in, and a job that is never deferred behaves exactly as before.

## [0.11.0] - 2026-10-24

### Added

- **Dead-letter hook.** `JobHandlerRegistry.register(..., on_dead_letter=callback)` registers `callback(event, error)`, called once a subscriber's job has become `dead_letter`: the handler raised on its last attempt, the lease expired, or the reaper recovered a crashed worker. It runs in the worker or reaper process after the transition is committed; an exception is logged and swallowed. Delivery is **at least once** (callbacks must be idempotent), tracked by the new `jasil_processing_jobs.dead_letter_notified_at` column (plus `dead_letter_notify_after`, `dead_letter_attempts` and `dead_letter_callback_error` for the claim lease, retry backoff and diagnosis) and a sweep run by its own scheduled job (`jasil_dead_letter_delivery`, so slow callbacks never hold up the lease reaper). Each delivery is claimed with its own lease when its callback starts, its outcome is written only while that claim is still live, a callback that keeps failing is given up on after 10 deliveries, and the sweep ignores jobs dead-lettered more than 7 days ago. `replay_dead_letter_job` clears it. Also `JobHandlerRegistry.dead_letter_callback` / `dead_letter_subscriber_ids`, and `DeadLetterCallback`.
- **Authoritative attempt counts.** `Event.max_attempts`, and the `Event.attempt` and `Event.is_last_attempt` properties, are filled for durable handlers from the job row, the same values that decide dead-lettering. `attempt` is 1-based and equals `retry_count` inside a durable handler. Handlers no longer need to compare `retry_count` with a setting, which is wrong for jobs enqueued under a different `max_attempts`.
- `jasil.jobs.crud.reclaim_expired_leases_detailed`, which also returns the ids it dead-lettered.

### Changed

- Migration `rev0004` adds an `idx_jasil_processing_jobs_dead_letter` index and the `dead_letter_notified_at`, `dead_letter_notify_after`, `dead_letter_attempts` and `dead_letter_callback_error` columns and stamps existing dead letters so they are not called back. Run it before deploying; processes of the previous release neither read nor write the column.

No breaking changes: `on_dead_letter` is optional, and a handler registered without it behaves as before.

## [0.10.1] - 2026-10-22

### Fixed

- A subscriber without a `__name__` (a `functools.partial` or a callable object) no longer raises `AttributeError` from the event-recording or the subscriber-failure logging path; its `repr` is used instead.

### Changed

- `@contextmanager` functions are annotated `Generator[...]` rather than `Iterator[...]`, as typeshed now prefers. No runtime change.
- Development: the Astral `ty` type checker runs beside mypy as an advisory CI job (`jasil (ty, advisory)`); mypy remains the gate.

No breaking changes.

## [0.10.0] - 2026-10-22

### Added

- **Runtime-configured mail and geocoding.** `RuntimeSources(mail=..., geocoding=...)` holds callables that return the current `MailSettings` / `GeocodingSettings`; pass it as `build_platform(settings, sources=...)`. `Platform.mail` / `Platform.geocoding` then follow the source without a restart: the backend is rebuilt only when the returned settings change, the outcome (backend or rejection) is cached so a bad configuration is logged once per change, and a source that raises falls back to the backend the latest settings built, if it works (mail raises a retryable `MailError` and geocoding returns `None` when there is none). Invalid mail settings raise `MailNotConfiguredError` and never reuse earlier credentials. A host that does not resolve (`secure=False` mail, geocoding) is retried after 30 seconds instead of being remembered as rejected; mail raises a plain retryable `MailError` meanwhile. The multi-process `memory://` rule is applied on every rebuild. `build_platform` never calls a source; the first call is the first use. State, storage, events, lock and realtime stay static. See [Runtime sources](docs/configuration.md#runtime-sources).
- `mail_problems(mail_settings)`, `MailProblem` and `MailProblemCode` in `jasil.settings`: validate mail settings without building a backend, for a host that checks operator input on save. The builder now raises the first reported problem, so there is one copy of the rules.
- The startup capability report gains a `geocoding` row, and reports a sourced capability as `runtime` / `runtime source`.
- `jasil.testing.install_test_platform(..., sources=)`; `memory_mail` follows a sourced `memory://` backend.

No breaking changes: a host that passes no sources sees no difference, apart from the extra `geocoding` line in the startup log (anything parsing that output should expect it).

## [0.9.0] - 2026-10-22

A release about not assuming the application JASIL was extracted from. Several defaults, names and value shapes were Endurain's; they are now neutral. Most of it is breaking; read **Upgrading** first.

### Upgrading

1. **Stop every process running 0.8 or earlier**, then run `migrations.upgrade(engine)` (or `adopt_existing_schema` then `upgrade`). Revision `rev0003` renames JASIL's tables, and the old code looks the old names up, so a rolling deployment across it is not possible.
2. Update anything of yours that names the tables (reports, dashboards, raw SQL): see the new names below.
3. Replace the `GeocodingSettings` fields and read the new `GeocodedPlace` fields (below).
4. If you have objects in the flat `{data_dir}/{area}/{key}` layout, set `StorageSettings(local_legacy_layout=True)`. It is now off by default.

### Changed

- **BREAKING: every JASIL table, index and constraint is prefixed `jasil_`.** `event_log`, `event_outbox`, `processing_jobs`, `job_workers` and `job_attempts` become `jasil_event_log`, `jasil_event_outbox`, `jasil_processing_jobs`, `jasil_job_workers` and `jasil_job_attempts`; indexes read `idx_jasil_...` and the unique constraint `uq_jasil_processing_jobs_event_subscriber`. The tables live in the host's database and registry, and a generic name could collide with the host's own. No column or row changes.
  - Migration `rev0003` renames each table with its indexes, unique constraint and, on PostgreSQL, primary-key index. PostgreSQL renames in place (instant); SQLite and MySQL recreate the indexes under the new names. Downgrading restores the old names and fails if a table of the host's has since taken one.
  - A **fresh** database is created with the final names directly, so a host that already owns a table called `event_log` can install JASIL, and the rename never touches an unprefixed table when a prefixed one exists. This holds for `jasil.migrations.upgrade()` only: a host that runs JASIL's revisions from its own Alembic history gets the unprefixed tables from `rev0001` first, which `rev0003` then renames, so a host table of the same name still collides there.
  - `adopt_existing_schema` recognises an unversioned pre-0.9 schema (at least two of `event_log`, `event_outbox`, `processing_jobs`) and adopts it at its old revision for `upgrade()` to rename; a lone unprefixed `event_log` is taken to be the host's and left alone. PostgreSQL adoption checks the GIN index under whichever name its schema has.
  - `jasil.orm.jasil_table_names()` returns the new names; `jasil.orm.legacy_table_names()` returns the old ones, for migration tooling. `jasil.migrations.jasil_include_object` no longer includes the unprefixed names, so a host's own `event_log` is never diffed or dropped.
- **BREAKING: `GeocodedPlace` carries administrative levels, not one application's vocabulary.** `city` / `town` / `country` become `locality`, `sublocality`, `region`, `country`, `country_code` (ISO 3166-1 alpha-2, upper-case) and `display_name`. Every service is mapped onto the same levels: for Nominatim and geocode.maps.co, `locality` is the first of city, town, village, municipality or hamlet and `sublocality` the first of suburb, city_district, borough, neighbourhood or quarter; for Photon, `locality` is the first of city, town or village and `sublocality` the first of district or suburb. Previously Photon's `district` was reported as `city` and its `city` as `town`, and Nominatim's `town` as "the district". Map the levels onto your own terms in your own code.
- **BREAKING: `GeocodingSettings` is configured by a URI like every other capability.** `provider`, `nominatim_host`, `nominatim_use_https`, `photon_host` and `photon_use_https` are replaced by `uri`: `nominatim://host[:port]` or `photon://host[:port]` (HTTPS), `nominatim+http://...` or `photon+http://...` (cleartext), or `geocode://` (geocode.maps.co; needs `api_key`). An unusable value still disables geocoding and is logged rather than failing startup. `api_key` is now excluded from the settings' `repr`.
- **BREAKING: the flat `{data_dir}/{area}/{key}` storage layout is off by default.** `LocalStorage` used to fall back to it for every read, listing and delete, so any other file under the data directory could be served as an object. It is now opt-in with `LocalStorage(..., legacy_layout=True)` or `StorageSettings(local_legacy_layout=True)`; with it off, an overwrite or delete leaves a flat-layout copy of the key in place. Hosts holding objects written by JASIL 0.3 or earlier, or by the application JASIL was extracted from, need it.
- `StateProvider.record_tiered_failure` and `TieredFailureOutcome` are documented as the general escalating-gate primitive they are, with the argument semantics written out, instead of as a login lockout. No signature or behaviour changes.

### Added

- `JasilSettings.events_stream` (default `jasil:events`) and `events_group` (default `jasil`) name the Redis Stream and consumer group of the event bus, so two deployments sharing a Redis database no longer consume each other's events. Empty values fail the build. Defaults are unchanged.
- `StorageSettings` (`JasilSettings.storage`) with `local_url_prefix`, which sets the prefix of `local://` URLs (the backend always accepted one; nothing could set it), and `local_legacy_layout`.
- `jasil.deps.get_geocoding`, beside the dependency for every other provider.

## [0.8.0] - 2026-10-22

### Added

- `jasil.providers.MAX_REALTIME_KEY_LENGTH` (256), the cap `notify` enforces on a key.

### Changed

- **BREAKING: the realtime hint channel is addressed by an opaque string key, not a user id.** `RealtimeProvider.notify_user(user_id: int, hint)` is now `notify(key: str, hint)`, and `subscribe` handlers are called as `handler(key: str, hint)`. The `key` names the audience (a user id, device id, organisation, cache name, ...); its meaning belongs to the host and JASIL does no per-key routing. There is no deprecated `notify_user` alias. A host that used integer user ids passes `str(user_id)` and parses it back in its handler.
- `notify` raises `ValueError` for a `key` that is not a `str`, is empty, is over 256 characters (`MAX_REALTIME_KEY_LENGTH`, counted in code points), or holds an unpaired Unicode surrogate, in addition to the existing hint and envelope-size checks. Both backends validate identically.
- A received envelope whose `key` or `hint` holds an unpaired Unicode surrogate (sent JSON-escaped), or whose `hint` holds `NaN` / infinity, is logged and dropped instead of reaching the handlers, so a subscriber never sees a hint that `notify` would have refused.
- The `key` appears in the warning logged when a publish fails; do not put a secret in it.
- **BREAKING: the realtime wire envelope is now version 2**, `{"v": 2, "key": "<str>", "hint": {...}}`. Version 1 envelopes from 0.7.0 replicas are still read, with `str(user_id)` as the key, so a rolling upgrade loses no hints in that direction; 0.7.0 replicas ignore version 2, so hints published by already-upgraded processes do not reach not-yet-upgraded ones until the rollout finishes.
- `jasil.testing.capture_hints` returns `list[tuple[str, dict]]` of `(key, hint)`.
- Development tooling moves to uv 0.13: `[tool.uv] required-version` is now `>=0.13.5,<0.14`, the locked `uv` is 0.13.5, and the release build pins the same version. uv is development-only and does not affect installed packages.
- CI now also runs the default SQLite test matrix on Python 3.15, in addition to 3.12, 3.13 and 3.14. The supported Python versions are unchanged.

## [0.7.0] - 2026-10-21

### Added

- **Realtime hint capability.** `RealtimeProvider` (`notify_user(user_id, hint)`, `subscribe(handler)`, `start()`, `stop()`) carries a small per-user "something changed, refetch" hint to every process of the deployment, so a host can push to a browser connection held by any replica, including from a standalone job worker that holds no connections. The host keeps the WebSocket/SSE endpoint, auth and connection registry. Delivery is best-effort, at-most-once and unordered: a hint is a latency optimisation, never the record. Transport failures never raise from `notify_user`; a hint that is not a JSON-serialisable `dict`, a non-`int` `user_id`, or an envelope over 4096 bytes raises `ValueError`. Exported from `jasil`.
- **Realtime backends.** `InProcessRealtime` (`memory://`) delivers inline on the caller's thread. `RedisRealtime` (`redis://`, `rediss://`, `unix://`, the `redis` extra) uses Pub/Sub on one channel (`jasil:realtime`), not the event bus's consumer group, so every started process receives every hint. Its subscriber runs on a daemon thread with a dedicated connection, reconnects with capped exponential backoff and jitter, and PINGs an idle subscription to replace a silently dead one. The wire envelope is `{"v": 1, "user_id": ..., "hint": {...}}`; unknown versions and malformed payloads are logged and ignored. The Redis module is imported only when `realtime_uri` selects Redis.
- **`JasilSettings.realtime_channel`** (default `jasil:realtime`) names the Redis Pub/Sub channel, so deployments sharing one Redis server can isolate their hints.
- **`JasilSettings.realtime_uri`** and `resolved_realtime_uri`. Unset, it follows the resolved `events_uri` in every profile (`memory://` under the `local` defaults), so no existing deployment needs a new setting.
- **`Platform.realtime`**, defaulting to `InProcessRealtime()` so a hand-built `Platform` need not supply it. `Platform.close()` (and so `jasil.lifecycle.shutdown()`) stops it and never raises. `jasil.deps.get_realtime` exposes it to routes, and the startup capability report gains a `realtime` row.
- **Testing helpers.** `jasil.testing.capture_hints(platform)` returns a list collecting every hint published afterwards. `install_test_platform` defaults an unset `realtime_uri` to `memory://` (unless that would fail an enforced multi-process build), and `reset_all` clears the handlers of the active in-process provider.

### Changed

- Refreshed the Python dependency minimums and the locked dependency graph to the newest releases allowed by the supply-chain cooldown. Runtime floors rise to `sqlalchemy>=2.0.54`, `boto3>=1.43.98` (the `s3` extra) and `psycopg[binary]>=3.3.6` (the `postgres` extra).
- The cross-process consistency rule now also covers an explicit `realtime_uri`: `memory://` in a multi-process deployment (`profile=distributed`, `web_workers > 1`, or `job_worker_mode=standalone`) fails the build, or warns with `enforce_deployment_consistency=False`. An unset `realtime_uri` is judged as `events_uri`, which it follows.

### Security

- `certifi` is locked at 2026.10.19, which fixes PYSEC-2026-4320. It is a runtime transitive dependency of `requests` and `botocore`, so the fix is exempt from the cooldown until it ages out of the window. The cooldown exemptions for `cryptography`, `urllib3` and `virtualenv` are removed now that their fixes are older than the window.

## [0.6.1] - 2026-10-18

### Changed

- **`adopt_existing_schema` adopts an older-baseline schema.** Unversioned JASIL tables are matched against the head schema first, as before, then against each earlier revision's schema, newest first. The first exact match is recorded as the database's revision and `True` is returned, so the `upgrade()` that follows applies the later revisions. A database created at `rev0001` (no `queue` column, no `job_workers` or `job_attempts`) is now adopted at `rev0001` instead of being rejected as a partial schema. No match still raises `SchemaCompatibilityError`, now naming the closest revision and listing its differences. An empty database or one that already records a revision still returns `False`. Each older schema is derived from that migration's own `downgrade`, never maintained separately, and a migration using an operation the derivation does not understand fails loudly. There is no schema change.

### Fixed

- **The `queued` event-log row now commits with the outbox row.** `publish_on_commit` and `publish_many_on_commit` used to write the `queued` row on a separate session, so it could be committed when the caller's transaction rolled back, or be missing when it committed. The row is now staged on the caller's session, inside a savepoint, so it commits or rolls back with the outbox row beside it; a storage error is logged and swallowed without poisoning the caller's transaction. `EventLogRecorder.record_queued_in(event, db)` is the new session-aware method, and `event_log.crud.record_queued` takes a keyword-only `commit` (default `True`, unchanged). `EventRecorder` gains no required method: the publisher uses `record_queued_in` when a recorder offers it and otherwise falls back to `record_queued`, so third-party recorders keep working.

## [0.6.0] - 2026-09-15

### Upgrade notes

- **Run the `rev0002` migration before deploying.** It adds the `queue` column (backfilled, with a database-side `default` so writers from the previous release keep working during a rolling deployment), the `job_workers` registry and the `job_attempts` table. Claiming a job writes its attempt row, and with `jobs.record_attempts` off the reaper and the retention prune still touch the table.
- **Standalone workers must declare themselves.** Set `job_worker_mode=standalone` in every process of the deployment (API and workers alike) and call `run_job_worker()`. `start_job_worker()` now requires `in_process` (the default).
- **Review `jobs.lease_seconds`.** It now means how long a worker may go silent, not the longest a handler may run. Startup refuses `lease_seconds` below three `heartbeat_interval_seconds`, and `max_runtime_seconds` below `lease_seconds`.

### Added

- **Named durable-job queues.** Subscriber registrations default to `default` and can select a validated queue; the relay persists it, all-queue workers rotate fairly, and selective workers claim only an explicit non-empty allowlist. Selective workers adopt only their subscribers' legacy `default` rows, and selective `default` workers exclude subscribers assigned to named queues. A worker retags pending legacy `default` rows to their subscribers' queues once at its first claim, and re-reads the registry on every claim. `run_job_worker()` is the supported blocking standalone-worker API.
- **Standalone worker mode.** `JasilSettings.job_worker_mode` (`JobWorkerMode.IN_PROCESS` by default, or `STANDALONE`), with `jasil.profile.parse_job_worker_mode` for an environment value, declares where durable-job consumers run. A standalone worker is one more process reaching state, the event bus, the lock and mail, so declaring it makes every consistency rule see it. `start_job_worker()` requires `in_process` and `run_job_worker()` requires `standalone`; starting the wrong one raises `RuntimeError` even with `enforce_deployment_consistency=False`.
- **Worker registry.** A portable `job_workers` table with restart-unique instance ids (the same UUID keys leases and telemetry), bounded heartbeats that stay live during handlers, graceful-stop timestamps, queue selection, optional host metadata (16 KiB bound), active-claim counts, derived running/stale/stopped status, bounded retention, and cursor-paginated public reads through `jasil.admin`.
- **Lease renewal and runtime cap.** One heartbeat per worker (`jobs.heartbeat_interval_seconds`) renews the lease of the running job and of the jobs still waiting in its batch, and refreshes the registry row. A slow but healthy handler is no longer requeued and run twice, and a `stale` worker is one whose leases are about to expire. `JobSettings.max_runtime_seconds` (default 1800) is the longest a single handler is kept leased: past it the job is abandoned to the reaper, the handler is signalled, an `ERROR` is logged, and the rest of the batch is released back to the queue without spending an attempt. Completion and failure are guarded by worker id plus attempt generation, so a handler that outlives its lease cannot overwrite a replacement worker's claim.
- **`jasil.jobs.lease_lost()`**: a handler's cooperative signal that its lease is gone (stolen, abandoned past the runtime cap, or fenced after failed renewals). `False` outside a durable job. `SmtpMail` and `MemoryMail` check it themselves and raise `MailError` instead of sending.
- **Per-attempt job history.** The `job_attempts` table holds one row per attempt with its job, event, subscriber, queue, attempt number, worker instance, claimed/started/finished times, handler duration (monotonic clock), outcome and error, written in the same transaction as the state change it describes. Outcomes: `completed`, `failed`, `dead_letter`, `lease_expired`, `superseded` (a handler finished after its job was taken: it ran twice), `released` and `abandoned`. `jobs.record_attempts` (on by default) switches the writes off; attempt-derived fields then read `None`, never `0`. `jobs.retention_days` also prunes attempts older than the window, once their job is pruned; the history of `pending`, `claimed` and `dead_letter` jobs is kept.
- **Admin reads.** `jasil.admin.get_job`, `get_event_jobs` and `get_worker_attempts` answer "what happened to this job?", "which worker processed this event, for each subscriber?" and "what has this worker been doing?". `get_jobs_summary` gains per-subscriber and per-queue `avg_duration_ms`, `max_duration_ms`, fixed-boundary `duration_buckets` and `superseded`, and each dead letter's `last_worker_id`. `get_workers_summary` gains `hours`, per-worker outcome counts and `last_finished_at`, and `claimed_by_stale_workers`.
- **Observability.** Job-outcome log records carry `worker_id`, `queue`, `attempts` and `duration_ms`. The reaper's expired-lease warning carries a `workers` breakdown, so a crash names the worker that went silent.
- **Mail capability.** `MailProvider.send(MailMessage) -> str` returns the `Message-ID`. Delivery failures raise `MailError` (`MailNotConfiguredError` when unconfigured), whose `status` and `permanent` expose the SMTP status so a handler can stop retrying a 5xx; an invalid message raises `ValueError`. `Platform.mail` defaults to a `NullMail`, and `jasil.deps.get_mail` and a `mail` row in the startup capability report are added.
- **Mail backends.** `MailSettings` and `JasilSettings.mail`, with URI-selected backends: unset (disabled), `memory://` (records to `outbox`), `smtp://` (STARTTLS) and `smtps://` (implicit TLS). TLS is verified by default; `MailSettings.secure = False` permits cleartext `smtp://` only to a private/loopback relay and never with credentials. `MailSettings.ehlo_hostname` overrides the name announced in `EHLO`. Standard library only, no new dependency.
- **Testing helpers.** `jasil.testing.MemoryMail` and `memory_mail(platform)` for a typed outbox, with `MemoryMail.clear()`. `build_platform(..., clock=...)` lets a test helper supply the clock the backends stamp time with. `install_test_platform` defaults an unset or empty `mail.uri` to `memory://`, except in a multi-process deployment that enforces consistency. `Platform.geocoding` and `Platform.recorder` default to `NullGeocoding()` and `None`, so a hand-built `Platform` need not supply them.
- **Transactional publishing.** `jasil.publisher.publish_on_commit` and `publish_many_on_commit` publish a domain event without owning the commit, so a function that publishes can be composed with other writes in one atomic unit of work. `publish_committing` and `publish_many_committing` are unchanged; hosts can adopt the new functions incrementally.
  - **Durable route:** the outbox row is staged on the session immediately, uncommitted, and commits or rolls back with the caller's domain rows. A staging failure raises.
  - **Best-effort route:** the event is minted at publish time (capturing the ambient request id) and dispatched on the bus only after the session's outermost transaction commits, in publish order. Events from a rolled-back SAVEPOINT, or a rolled-back or closed transaction, are never dispatched; events from a released SAVEPOINT wait for the outermost commit. Dispatch failures are logged and swallowed. Pending events live in `Session.info`, so sessions never see each other's.
  - Publishing starts the session's transaction if none is active; an empty `publish_many_on_commit` is a no-op. Only synchronous `Session` objects are supported; anything else (an `AsyncSession`, a `scoped_session` proxy) raises `TypeError`.
- **Deployment topology.** `DeploymentTopology.multi_process`, `multi_node` and `multi_process_causes`, and `jasil.capabilities.topology_of(settings)`, the one place settings become a topology. Consistency refusals say what made the deployment multi-process (`profile=distributed`, `web_workers=N`, `job_worker_mode=standalone`), and the startup capability report shows `job_worker_mode`, `multi_process` and `multi_node`.
- **New consistency rules.** `jasil.capabilities.check_mail_consistency` refuses `memory://` mail in a multi-process deployment, where no message would be delivered. `jasil.capabilities.check_job_worker_consistency` refuses `job_worker_mode=standalone` while `jobs.enabled` is false.

### Changed

- **Breaking (0.x):** every consistency rule takes the resolved topology instead of its raw inputs. `check_state_consistency`, `check_lock_consistency`, `check_storage_consistency` and `check_mail_consistency` take `topology=` in place of `profile=` and `web_workers=` (pass `topology_of(settings)`), and `resolve_topology` takes keyword-only `profile`, `web_workers` and `job_worker_mode`. `DeploymentTopology.requires_shared_state` is removed: use `multi_process` for state, the lock and mail, and `multi_node` for storage.
- **Breaking (0.x):** `run_job_worker()` requires `job_worker_mode=standalone`, and `start_job_worker()` requires `in_process`. Existing deployments that call `run_job_worker()` must set `job_worker_mode=standalone` in every process.
- `jobs.lease_seconds` now means how long a worker may go silent before its jobs are reclaimed. `build_runner` (both worker entry points) refuses `lease_seconds` below three `heartbeat_interval_seconds`, a non-positive `heartbeat_interval_seconds`, and a `max_runtime_seconds` below `lease_seconds`. The mail lease warning at startup is keyed on `max_runtime_seconds`.
- SQLite is limited to one API process with one in-process all-queue consumer. A durable-job consumer is refused on SQLite whenever the configured topology is multi-process, which includes `profile=distributed` with a single web worker; standalone selective workers require a concurrency-capable database such as PostgreSQL.
- Internal, not covered by SemVer: `JobRunner` requires `max_runtime_seconds` and `heartbeat_interval_seconds`, and `run_worker` / `BackgroundWorker` take `heartbeat=`. Hosts use `build_runner`, `start_job_worker` and `run_job_worker`.

### Fixed

- An IPv4-mapped IPv6 address (`::ffff:a.b.c.d`) is now judged by its embedded IPv4 address in the outbound-host check, so a public address is no longer refused on Python 3.12.0-3.12.3.

### Tested

- Real PostgreSQL conformance for selective and competing workers, `FOR UPDATE SKIP LOCKED`, deferred queue draining, lease recovery, worker lifecycle status, and queue/worker summaries under concurrent claims.

## [0.5.1]

### Changed

- Refreshed all Python dependency minimums and the locked dependency graph to the newest releases allowed by the supply-chain cooldown.
- Updated pinned GitHub Actions to their latest releases: `astral-sh/setup-uv`, `github/codeql-action`, `actions/upload-artifact`, `actions/download-artifact`, and `ossf/scorecard-action`.

### Security

- Updated `urllib3` to 2.8.0, which fixes PYSEC-2026-4175, PYSEC-2026-4176, and PYSEC-2026-4177. It is exempted from the supply-chain cooldown until the release ages out of the window.

## [0.5.0]

### Breaking

- `jasil.migrations.stamp` has been removed because it could certify an incompatible physical schema. Hosts adopting complete, unversioned JASIL tables must use `adopt_existing_schema(engine)`, which validates the installed head schema before recording its revision and fails closed on partial or incompatible tables.

### Added

- `jasil.migrations.adopt_existing_schema` safely adopts complete, compatible, unversioned JASIL tables without requiring hosts to know a migration revision or duplicate JASIL's schema definition.
- `jasil.migrations.SchemaCompatibilityError` reports actionable physical-schema differences before adoption without modifying or repairing the database.

### Changed

- Refreshed all Python dependency minimums and the locked dependency graph to the current tested baseline allowed by the supply-chain cooldown.
- Updated pinned GitHub Actions to their latest releases except `astral-sh/setup-uv`, which remains unchanged together with the project's uv constraints.

## [0.4.0]

### Breaking

- `StorageProvider` now requires `begin_upload`, `upload_part`, `complete_upload`, `abort_upload`, and `cleanup_uploads`. This intentional pre-1.0 protocol expansion requires third-party storage backends to implement the resumable lifecycle before they satisfy the runtime-checkable protocol.
- Storage areas, keys, and prefixes must now be canonical slash-delimited paths. Dot components, repeated or trailing separators, and backslashes are rejected before I/O so local path normalization cannot address or delete a different object set than S3. Areas are single namespace components; hierarchy belongs in keys, preserving the area/key boundary on every backend.
- `UploadSession` exposes an opaque `session_id`; native backend upload IDs stay private.
- `PartRef` exposes an opaque `validator` instead of the S3-shaped `etag` name, and `upload_part` accepts an exact-size, read-once `BinaryIO` instead of buffering a whole part as `bytes`.
- `.jasil-objects` and `.jasil-upload-sessions` are reserved area names used by private backend state.

### Added

- Durable resumable upload sessions with provider-neutral `UploadSession` and size-bearing `PartRef` values. Parts can arrive out of order, replacement is atomic, completion validates every current reference in ascending order, and the destination changes only when completion succeeds.
- Portable multipart constraints and session-wide `max_bytes` enforcement on both built-in backends. The 5 MiB minimum, 5 GiB maximum, and 10,000-part cap are JASIL's built-in portability limits. Invalid, cleaned, completed, or foreign sessions raise `StorageUploadSessionError` without leaking filesystem or S3 exceptions.
- Bounded-memory part uploads from non-seekable sources with required exact byte sizes and retryable short/long-source failures.
- Cross-process local sessions backed by private filesystem staging, and S3 sessions backed directly by native multipart upload operations.
- Idempotent upload aborts and explicit age-based cleanup for abandoned local and S3 sessions.
- Composable `StorageObjects`, `StorageStreams`, `StorageDelivery`, `StorageManagement`, and `ResumableUploads` protocols. `StorageProvider` remains their complete aggregate on `Platform.storage`.

### Changed

- Local storage uses a private versioned leaf-file layout so an object can coexist with descendant keys, matching S3. Objects written by JASIL 0.3 and earlier remain readable and migrate when overwritten.
- S3 resumable sessions persist private manifests that map opaque session IDs to native multipart uploads. Cleanup follows only those manifests and no longer risks aborting unrelated multipart work under the configured prefix.

## [0.3.0]

### Breaking

- `StorageProvider` now requires `serve`, `stat`, `copy`, and `delete_prefix`. This is another intentional pre-1.0 protocol expansion: existing calls remain source-compatible, but third-party storage backends must implement the new members before they satisfy the runtime-checkable protocol.

### Added

- Framework-neutral serving plans. Local storage returns `ServeFile` for zero-copy file responses and reverse-proxy handoff, S3 returns a presigned `ServeRedirect`, and custom backends may return `ServeStream`. Both built-in backends verify object existence before creating a plan.
- `ObjectStat` metadata with size and modification time on both backends, plus content type and ETag where the backend exposes them. Portable local filesystems return `None` for the latter two fields.
- Backend-native object copying. Local copies remain atomic, while S3 uses boto3's managed copy so large objects switch to multipart copy without passing bytes through the application process.
- Boundary-safe subtree deletion with `delete_prefix`, returning the number of objects removed and batching S3 deletions at 1,000 keys per request.

### Changed

- Local `delete` and `delete_prefix` now prune empty directories while retaining the configured storage root.
- Local object operations reject filesystem paths that traverse symbolic links, and listings omit symlink aliases, preserving area and subtree boundaries if the storage tree is modified outside JASIL.

## [0.2.0]

### Breaking

- `StorageProvider` now requires `save_stream`, range-aware `open_stream`, `iter_objects`, and `check_writable`, and widens `url` with optional response controls. This is intentionally slated for the next minor release: provider protocols are runtime-checkable and custom backends are supported, so adding required members breaks those backends even though existing callers of `save`, `get`, and `url` remain source-compatible. The new members are not optional capability checks; third-party storage backends must implement the complete contract.

### Added

- Bounded-memory storage I/O. `save_stream` consumes non-seekable sources and enforces `max_bytes` mid-stream; local disk writes through a temporary file, while S3 uses multipart upload and aborts it on failure. `open_stream` returns the same read-once, non-seekable stream contract on both backends and supports `offset`/`length` range selection. Missing objects raise `FileNotFoundError`.
- Lazy reconciliation via `iter_objects`, yielding each key with its modification epoch, and a storage-specific `check_writable` readiness probe.
- `StorageBackendUnavailableError` hides local filesystem and botocore failures, and `StorageSizeLimitError` identifies a streaming size-limit breach.
- S3 presigned URLs accept `download_as` and `content_type`, allowing a host to force attachment download and pin the response media type for untrusted blobs.

### Changed

- The local backend warns once when URL expiry or response-header controls are requested, because those controls belong to the host web server for `local://`. Existing whole-object `save`/`get` behavior remains available for small blobs.

## [0.1.1]

### Security

- The reverse-geocoding backend no longer logs the coordinates it was asked to resolve. A latitude/longitude pair is a location fix belonging to the host's user, and a library does not get to decide that belongs in someone's log. The debug line still names the upstream service, which is what it was useful for. Only the `geocoding` extra reached this, and only at `DEBUG`.

### Changed

- Development lockfile only: `cryptography` moved to `50.0.0` for CVE-2026-69247. It is reached through the `hatch` toolchain and is not a dependency of JASIL or any of its extras, so no installed copy of `0.1.0` ever contained it.

## [0.1.0]

First release. Extracted from [Endurain](https://github.com/endurain-project/endurain),
where this code ran in production as an internal `infra` package. The API is
still settling: `0.x` releases may break it, and the SemVer guarantees in
[API stability](docs/api-stability.md) begin at `1.0.0`.

### Added

**Capability providers and backends**

- `StateProvider` — ephemeral keyed state with TTLs, backed by process-local memory (`memory://`) or Redis (`redis://` / `rediss://` / `unix://`). Beyond plain key/value access it exposes the atomic primitives correctness actually depends on — `set_if_absent`, `get_and_delete`, and `record_tiered_failure` (an atomic tiered lockout, implemented under a lock in memory and as a Lua script on Redis) — so a store behaves identically on either backend.
- `StorageProvider` — opaque blob storage addressed by `(area, key)`, backed by the local filesystem (`local://`) or S3-compatible object storage (`s3://`). Both backends refuse the same addresses — empty, absolute, or containing a `..` component — before touching a disk or a client, so the contract a caller sees does not change with the deployment. `list_keys` is recursive on both, so a nested key is listed wherever it is stored.
- `EventBusProvider` — synchronous in-process dispatch (`memory://`) or Redis Streams with a consumer group (`redis://`), giving competing-consumer semantics across replicas.
- `LockProvider` — a no-op lock (`noop://`) or PostgreSQL session-level advisory locks (`postgres-advisory://`), which need no infrastructure beyond the database the host already has.
- `ClockProvider` and `GeocodingProvider`, the latter covering Nominatim, Photon, and geocode.maps.co behind one interface.
- A Redis outage surfaces to callers as `StateBackendUnavailableError`, so domain code never imports or catches a redis-py exception.

**Deployment profiles**

- `local`, `distributed`, and `custom` profiles. The profile supplies the default for each capability URI, and the `local` profile is the zero-config default: memory state, local disk, in-process events, no-op lock.
- `distributed` and `custom` **refuse to start** when a capability URI is unset rather than falling back to a process-local backend, which across replicas would diverge silently — the failure the profile system exists to prevent.
- A startup capability report showing how each capability resolved and why, plus consistency checks that reject a multi-process topology wired to process-local state. `build_platform()` runs both before it constructs a single backend; set `enforce_deployment_consistency=False` to downgrade a refusal to a warning.

**Events**

- One immutable `Event` envelope with an ISO-8601 UTC timestamp, a UUIDv4 id stable across retries, and a caller-owned `metadata` dict.
- `event_id`, `event_type` and `source` are length-checked when the envelope is minted, and `subscriber_id` when a durable subscriber registers, so a value too long for the column it is persisted in raises at the producing call site instead of failing at the write — where PostgreSQL and MySQL raise, SQLite does not, and the publish seam swallows the failure either way. `payload` and `metadata` are deliberately *not* capped; see the events documentation for what belongs in them.
- Payload schema versioning: `VersionedPayload` carries a `SCHEMA_VERSION` and per-step `UPGRADERS`. A payload written by an older build is walked forward one version at a time; one written by a *newer* build is refused rather than silently misread — the failure mode during a rolling deploy.
- `publisher.publish` is the single publish seam. Delivery failures are logged and swallowed so a publish never breaks the producer.
- `publish_committing` / `publish_many_committing` own the commit ordering, so durable delivery can be made atomic with the caller's domain write.
- `subscribers.best_effort` wraps a raising handler into a swallowing bus subscriber, so derived work can never fail the request that produced the event.

**Durable jobs**

- A transactional outbox relayed into leased per-subscriber jobs, with exponential backoff (equal jitter, to avoid a retry stampede), an attempt ceiling, and a dead-letter queue with replay.
- Idempotent consumers: `(event_id, subscriber_id)` uniqueness is enforced by the database, so a re-delivered event never runs a subscriber twice.
- Lease reclamation returns work stranded by a crashed worker; an attempt is counted at claim time, which is what bounds a crash loop.
- A worker's identity is bounded to the width of the lease column it is written to. When a long hostname forces truncation it carries a digest of the full value, so two machines sharing a hostname prefix never collapse onto one lease holder — which would hand each of them the other's claimed rows.
- On PostgreSQL, claiming and relaying use `FOR UPDATE SKIP LOCKED` so concurrent workers and relayers take disjoint batches with no coordinating lock.
- `DurableSubscriberNet` declares the reconciliation net — a scheduled backfill, or a documented exemption — that every subscriber writing durable derived state owes, since delivery is at-least-once but not guaranteed. `assert_nets_complete` holds the whole registry to it, so a missing net fails your own test suite rather than surfacing in production.

**Observability**

- An `event_log` table recording each event's lifecycle, written by the bus and the publish facade, with dashboard aggregates.
- Identifiers that are too long for the column they are persisted in are refused at the producing call site; derived, diagnostic values (failure text, the joined subscriber list, a worker identity) are truncated with a marker instead, so a reader can tell the value was cut.
- Retention pruning in bounded batches, on independently configurable windows. In-flight rows and dead-letters are never pruned. Register it with `jasil.retention.schedule_retention_maintenance(scheduler)`, the counterpart of `jasil.jobs.service.schedule_job_maintenance` — separate because retention also covers the `event_log`, so it applies without durable jobs.

**Host integration**

- The **host** owns the declarative base and the engine. JASIL maps its tables into the host's registry via `map_models(Base)` and takes a session factory via `configure_sessionmaker(...)`. JASIL never creates an engine. `map_models` must run before `jasil.jobs.crud` or `jasil.event_log.crud` is imported; every other public module — `jasil.publisher` above all, which every producer imports at module scope — defers its model imports and is safe to import from anywhere in the host's import graph.
- `jasil.settings` — immutable, grouped configuration installed by the host. JASIL reads no environment variables and no secret files.
- `jasil.correlation` — a pluggable correlation-id provider, defaulting to a module-local context variable, so events carry the host's request id.
- Packaged Alembic revisions (`jasil[migrations]`) on their own version table, `jasil_alembic_version`, scoped to JASIL's tables so the host's Alembic history and tables are never touched.
- FastAPI dependency helpers behind the `fastapi` extra, resolving `app.state.platform` when the host attached one and otherwise the process-wide platform, so the quick-start wiring needs nothing extra.
- `jasil.admin` — the operator-facing surface: `get_jobs_summary`, `get_event_log_summary`, and `replay_dead_letter_job`, plus the response schemas. Importable from anywhere in the host's import graph and takes no session, so an admin route cannot hand JASIL its own open transaction. The CRUD modules behind it stay internal.
- `jasil.testing` — `FixedClock`, `install_test_platform`, and `reset_all`, so a host's suite does not have to rediscover which process-wide slots JASIL installs. `reset_all` deliberately leaves the ORM mapping in place; model modules capture the declarative base at import time.
- `Platform.close()` releases what the platform owns — the event-bus consumer thread and the shared Redis clients — and never raises, so a shutdown failure cannot mask whatever prompted the shutdown. The durable-job worker and the host's engine are stopped separately, because the platform does not own them.
- `jasil.lifecycle.shutdown()` composes the two halves of that in the order that matters — the worker stops before the bus its subscribers publish through — so a host does not have to know the ordering. Idempotent, safe before anything has started, and never raises.

**Packaging**

- A core install requires only `sqlalchemy` and `pydantic`. Every backend client lives behind an extra (`redis`, `s3`, `postgres`, `jobs`, `fastapi`, `geocoding`, `migrations`, `all`) and is imported lazily, so a single-process deployment loads none of them.
- Ships `py.typed`.

### Security

- SSRF guard on every outbound host JASIL dials on the host's behalf. All resolved addresses must be public unicast — a single private, loopback, link-local, or reserved answer rejects the host, which is what defends against DNS rebinding. An allowlist escape hatch exists for self-hosted services on private networks, and every use of it is logged for audit. Configured values must be a bare `host[:port]`, so one carrying a scheme or path cannot redirect a request elsewhere. An allowlist entry that is a *hostname* exempts every address that name resolves to, so taking one is logged at `WARNING` naming the address and recommending a CIDR; a CIDR exemption logs at `INFO`.
- The geocoding backend refuses redirects, so a permitted host cannot 3xx-pivot onto an internal target. Its response body is read under a size cap, and its failures are logged by exception type and status code only: `requests` puts the request URL in an error message, and that URL carries the API key.
- The Redis state backend escapes glob metacharacters before turning a caller's key prefix into a `SCAN`/`MATCH` pattern, so a prefix holding `*`, `?` or `[...]` matches only itself and never widens onto keys the caller did not name. A prefix built from a tenant or user identifier is therefore safe.
- The local storage backend rejects absolute and parent-traversal area and key values before any filesystem access, and percent-encodes both into the URL it returns, so a key holding `?`, `#` or `%` cannot alter the URL it lands in.

[0.8.0]: https://github.com/endurain-project/jasil/releases/tag/v0.8.0
[0.7.0]: https://github.com/endurain-project/jasil/releases/tag/v0.7.0
[0.6.0]: https://github.com/endurain-project/jasil/releases/tag/v0.6.0
[0.5.1]: https://github.com/endurain-project/jasil/releases/tag/v0.5.1
[0.5.0]: https://github.com/endurain-project/jasil/releases/tag/v0.5.0
[0.4.0]: https://github.com/endurain-project/jasil/releases/tag/v0.4.0
[0.3.0]: https://github.com/endurain-project/jasil/releases/tag/v0.3.0
[0.2.0]: https://github.com/endurain-project/jasil/releases/tag/v0.2.0
[0.1.1]: https://github.com/endurain-project/jasil/releases/tag/v0.1.1
[0.1.0]: https://github.com/endurain-project/jasil/releases/tag/v0.1.0
