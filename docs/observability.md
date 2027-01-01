# Observability

JASIL owns five operational tables — and four more for the [audit trail](audit.md) — every one named with a `jasil_` prefix so none can collide with a table of your own. The event, outbox and job
tables only grow until [retention](#retention) prunes them; the worker registry updates one row per restart-unique
instance. This page covers
what goes in them, how to create them, and how to bound their growth.

| Table | Written by | Purpose |
|---|---|---|
| `jasil_event_log` | The bus and the publish facade | One row per event, recording its lifecycle. |
| `jasil_event_outbox` | The publish facade | Staged events awaiting relay. |
| `jasil_processing_jobs` | The relay and the worker | One row per `(event, subscriber)`. |
| `jasil_job_workers` | Durable workers | Identity, queue selection, heartbeat, stop time, and metadata. |
| `jasil_job_attempts` | Durable workers | One row per attempt to run a job. See [Job attempts](#job-attempts). |

The audit trail's `jasil_audit_log`, `jasil_audit_actions`, `jasil_audit_checkpoints` and `jasil_instance` are covered in [Audit trail](audit.md); they share the migrations below and are *not* pruned by `jasil.retention`.

## The event log

```python
jasil_settings.configure(
    jasil_settings.JasilSettings(
        event_log=jasil_settings.EventLogSettings(enabled=True),
    )
)
```

Off by default, because it writes to your database.

Each row records what was published, whether it was processed, by which worker,
how long it took, and why it failed:

| Status | Meaning |
|---|---|
| `published` | Written, dispatch not finished. On the Redis bus a row that stays `published` can also be an `XADD` that failed after the row was written; the publisher logs that failure. |
| `queued` | Handed to the durable job queue (terminal here; execution is tracked in `jasil_processing_jobs` and `jasil_job_attempts`). |
| `processing` | A consumer picked it up. |
| `completed` | Handlers succeeded. |
| `failed` | A handler raised. |
| `dead_letter` | Reserved: JASIL never writes it. A durable job that is dead-lettered is tracked in `jasil_processing_jobs` and `jasil_job_attempts`, and the Redis bus acks a failed entry after one attempt. |

!!! note "Best-effort by design"
    Every write opens its own short-lived session and swallows any storage error,
    except the `queued` row staged beside the outbox row, which joins the
    producer's transaction in a savepoint. A database hiccup degrades
    observability rather than breaking event processing — the trail is never the
    source of truth. A database that becomes unavailable during the `queued` write
    is raised to the producer instead: the savepoint goes with its connection, and
    so does the producer's transaction.

Because the durable route bypasses the bus, an event handed to the outbox is
recorded `queued` explicitly. Otherwise the dashboard would go dark exactly when
durable jobs are switched on.

!!! note "A durable event stays `queued`"
    The event log is a publication log: one row per event, written when it is
    published. A durable event fans out to one job per subscriber, on different
    queues and workers, so there is no single status its row could honestly hold,
    and every job finishing would update the same row. Its outcome is the state
    of those jobs: call `jasil.admin.get_event_jobs(event_id)` to see, for each
    subscriber, which worker ran it and how it ended.

`jasil.admin.get_event_log_summary()` gives counts by type and status,
recent failures, and throughput over a window. It is the counterpart of
`jasil.admin.get_jobs_summary()`, and like it takes no session — see
[durable jobs](durable-jobs.md#dead-letters). To list or filter single events, see
[Listing jobs, events and attempts](#listing-jobs-events-and-attempts).

## Worker registry

JASIL owns worker identity and persistence because it already owns claims,
sessions, clocks, and worker start/stop. Each in-process or standalone worker
gets a UUIDv4 instance id on startup and records:

- start, latest heartbeat, and graceful-stop timestamps;
- its selected queues (`null` means all queues);
- optional host-supplied role, label, and neutral metadata, capped at 16 KiB of
    serialized JSON.

Public summaries derive active claim counts directly from `jasil_processing_jobs`, so
reaping a crashed worker cannot leave phantom load on the dashboard.

A dedicated heartbeat thread beats every `heartbeat_interval_seconds`, not on
every empty poll, and keeps running while a handler is blocked. Each beat does two
independent things: it renews the leases of the jobs the worker holds, and it
refreshes the worker's registry row. One signal therefore means both "this worker
is alive" and "this worker still holds these jobs", so a worker reported `stale`
is one whose leases are about to expire. The registry write is best-effort: a
database error is logged and job execution continues.

```python
import jasil.admin as jasil_admin

workers = jasil_admin.get_workers_summary(limit=100)
next_page = jasil_admin.get_workers_summary(limit=100, cursor=workers.next_cursor)
queues = jasil_admin.get_jobs_summary().by_queue
worker = jasil_admin.get_worker(instance_id)  # one worker, or None when it is unknown
```

`get_worker` returns exactly what `get_workers_summary` lists for that worker, with the same defaults, and skips
the fleet totals.

Queue counts use the requested summary window. Backlog age considers every
currently pending or claimed job, so a queue with only older unfinished work
still appears with zero windowed jobs and a non-null `oldest_pending_seconds`.

The admin facade uses synchronous database sessions. A synchronous framework
route may call it directly; an asynchronous route must run it through the
framework's thread-pool helper so database I/O does not block the event loop.

Status is derived when read:

| Status | Meaning |
|---|---|
| `running` | No graceful stop and heartbeat age is within the threshold. |
| `stale` | No graceful stop and heartbeat age exceeds the threshold. |
| `stopped` | The worker recorded a graceful stop. |

`running` proves that the process and its leases are alive, not that the worker loop
is progressing: the heartbeat has its own thread and keeps beating while a handler
is stuck. To detect a stuck loop, use the `on_tick` callback of `run_job_worker`; see
[Worker liveness](durable-jobs.md#worker-liveness).

The default stale threshold is three configured heartbeat intervals; an
operator can pass `stale_after_seconds=` explicitly. Status totals cover every
retained worker, while `workers` is a cursor-paginated page of 100 by default and
500 at most. This is telemetry, not a health policy. The host owns HTTP routes,
authentication, authorization, UI, alerts, and whether any worker state affects
a container health endpoint. JASIL ships no route or UI and never changes host
health automatically.

## Job attempts

`jasil_processing_jobs` says where a job is *now*. `jasil_job_attempts` keeps what happened:
one row for every attempt to run it. A worker opens the row in the transaction
that claims the job, and whichever path ends that claim closes it in the same
transaction as the job's own state change, so the history can never disagree with
the job.

| Outcome | Meaning |
|---|---|
| `completed` | The handler succeeded and this claim recorded it. |
| `failed` | The handler raised; the job was rescheduled with backoff. |
| `deferred` | The handler raised `DeferJob`: the job was rescheduled for its `retry_at` and the attempt was not consumed. Not a failure, so alert on `failed`, not on this. |
| `continued` | The handler raised `ContinueJob`: it made progress and the job was requeued for its next pass, with the failure budget restarted. Not a failure. |
| `dead_letter` | The handler raised on the last attempt. |
| `lease_expired` | The lease ran out with no result: the worker died or went silent. |
| `superseded` | The handler finished **after** its job had been taken: it ran twice. |
| `released` | Claimed but never run; returned to `pending` with the attempt refunded. |
| `abandoned` | Exceeded `max_runtime_seconds`; signalled and left to the reaper. |

`superseded` is the one to alert on. It is the only durable record that a side
effect (an email) may have happened twice, and it keeps the late handler's
duration and error. Each row records the job, event, subscriber and queue (copied,
so statistics survive the job being pruned), the attempt number, the worker
instance, and when it was claimed, started and finished. `duration_ms` is the
handler's own time, from the monotonic clock. A replayed dead letter starts again
at attempt 1; order history by claim time.

```python
import jasil.admin as jasil_admin

job = jasil_admin.get_job(job_id)  # the job and its attempts, newest first
for attempt in job.history:
    print(attempt.attempt, attempt.worker_id, attempt.outcome, attempt.duration_ms, attempt.error)

event = jasil_admin.get_event_jobs(event_id)  # every subscriber's job for one event
page = jasil_admin.get_worker_attempts(instance_id, limit=100)  # what one worker has done
more = jasil_admin.get_worker_attempts(instance_id, cursor=page.next_cursor)
```

The summaries carry it too. `get_jobs_summary()` adds, per subscriber and queue,
`avg_duration_ms`, `max_duration_ms`, `duration_buckets` and `superseded` (over
the window), and each dead letter's `last_worker_id`. `get_workers_summary()`
adds each worker's `completed`, `failed`, `dead_lettered`, `lease_expired`, `superseded`,
`released` and `abandoned` counts and `last_finished_at`, and, for the whole fleet,
`claimed_by_stale_workers`: jobs waiting out a lease behind a worker that stopped
beating, which is the number to watch during a crash.

**Duration buckets.** An average hides a slow tail and a maximum shows only that
it exists, so completed attempts are also counted in six fixed ranges:

| Field | Range |
|---|---|
| `under_100ms` | below 100 ms |
| `under_1s` | 100 ms up to 1 s |
| `under_10s` | 1 s up to 10 s |
| `under_1m` | 10 s up to 1 min |
| `under_5m` | 1 min up to 5 min |
| `over_5m` | 5 min and over |

The boundaries are fixed, so two deployments' dashboards are comparable, and they
sit near the 90-second SMTP deadline and the default 5-minute lease. There are no
percentiles: they are not portable SQL across SQLite, PostgreSQL and MySQL/MariaDB.
A host that needs them computes them from the `duration_ms` log field.

**Turning it off.** `jobs.record_attempts` (on by default) can be set to `False`
for a very high-volume deployment. Nothing is written then and job processing is
unaffected, and the reads say so: attempt-derived summary fields are `None`
rather than `0`, and `attempts_recorded` is `False`, so "not recorded" is never
mistaken for "nothing happened". The reaper still closes any attempt left open
from before the switch.

**Metrics.** JASIL exports none. The admin reads are bounded and importable
anywhere, so a host maps them into its own metrics system (for example
`superseded` and `claimed_by_stale_workers` as alerts) from a scheduled job or a
metrics route.

## Listing jobs, events and attempts

The summaries count; three listings return the rows behind the counts, newest first:

| Function | Filters | Time column |
|---|---|---|
| `list_jobs` | `statuses`, `subscriber_ids`, `queues`, `event_types` | `created_at` |
| `list_events` | `statuses`, `event_types`, `request_id` | `created_at` |
| `list_attempts` | `outcomes`, `subscriber_ids`, `queues`, `event_types`, `worker_id` | `claimed_at` |

A filter matches the exact text on every database: case, accents and trailing spaces count.

```python
from datetime import timedelta

import jasil.admin as jasil_admin

# Every event one request published, over the last week.
events = jasil_admin.list_events(
    jasil_admin.EventFilters(request_id=request_id, from_ts=now - timedelta(days=7), to_ts=now)
)

# Jobs that failed at least once, including those a retry then completed.
filters = jasil_admin.AttemptFilters(outcomes=["failed"], from_ts=now - timedelta(days=1), to_ts=now)
page = jasil_admin.list_attempts(filters)
while page.next_cursor is not None:
    page = jasil_admin.list_attempts(filters, cursor=page.next_cursor)
```

All three work the same way:

- **Every filter narrows.** `None` is no filter, an empty list matches nothing, and an unknown filter name is refused.
- **The time range is always bounded.** `from_ts` and `to_ts` are inclusive. `to_ts` defaults to now and `from_ts` to
  24 hours before `to_ts`, so set them to look further back, a `request_id` search included. A range longer than
  366 days raises `ValueError`.
- **Pages are 100 rows by default and 500 at most.** Pass `next_cursor` back with the same filters; it is `None` after
  the last page. A row never moves between pages, because its time column never changes after the insert. The
  *default* range does move with the clock, so set both ends to walk one fixed selection. There is no total count.
- **Payloads are not returned**, nor read from the database. Error messages and `event_metadata` are, so protect the
  listings as you do the summaries (see [the admin surface](security/integration-checklist.md#the-admin-surface)).

A durable event's final status in `list_events` is `queued`; its outcome is in `get_event_jobs(event_id)`.
An open attempt has no outcome, so `list_attempts` returns it only when `outcomes` is not set. An attempt stays listed
after its job is pruned, until retention removes it too, and `attempts_recorded` is `False` when this process does not
record attempts.

To replay the dead letters a `JobFilters` selects, see
[Replaying many dead letters](durable-jobs.md#replaying-many-dead-letters).

## Migrations

The tables ship as packaged Alembic revisions behind the `migrations` extra:

```python
import jasil.orm as jasil_orm
from jasil import migrations

jasil_orm.map_models(Base)  # the metadata must exist first
migrations.adopt_existing_schema(engine)  # validate legacy unversioned tables
migrations.upgrade(engine)  # create or upgrade JASIL's tables
migrations.verify_schema_current(engine)  # fail fast if not migrated
```

| Function | Use |
|---|---|
| `upgrade(engine)` | Create or upgrade to head. Run at deploy time. Each revision commits on its own, and on PostgreSQL the indexes on `jasil_processing_jobs` are built `CONCURRENTLY`, so the previous release's workers keep claiming jobs while it runs. The `ALTER TABLE ... ADD COLUMN` statements still take a brief exclusive lock on that table, and if a long transaction holds it every claim queues behind them, so run the upgrade when none is open. If a run fails, run it again: it resumes from the last revision that committed, and finishes or rebuilds an interrupted index build. On PostgreSQL and MySQL, processes upgrading at once take turns on a database lock, and the later ones find nothing left to do (one that waits more than an hour for its turn fails with `RuntimeError`); SQLite serves a single process and is not locked. |
| `downgrade(engine, "base")` | Drop JASIL's tables. |
| `adopt_existing_schema(engine)` | Validate and adopt unversioned JASIL tables at head or an earlier revision. |
| `head_revision()` | The newest revision shipped in this package. |
| `db_revision(engine)` | What the database currently records. |
| `verify_schema_current(engine)` | Raise unless the database is at head or at a revision a newer release recorded. |

`verify_schema_current` is a useful fail-fast at startup — it turns "forgot to
migrate" into a clear message at boot rather than a confusing query error later.
A revision this release does not ship was recorded by a newer JASIL, so during a
rolling deploy a restarting replica of the previous release logs a warning and
starts instead of refusing.

A host that uses the audit trail calls `jasil.audit.ensure_partitions()` next, before its own data migrations or
anything else that writes an audit row; see [Startup order](audit.md#startup-order).

!!! note "Revision `rev0006` (0.14): the audit trail, and two changes to jobs"
    - Adds `jasil_audit_log`, `jasil_audit_actions`, `jasil_audit_checkpoints` and `jasil_instance`. On
      PostgreSQL it also partitions the log by day, installs the append-only triggers and creates
      the two `SECURITY DEFINER` functions, so run it as the role that should own them. Details in
      [Audit trail → Upgrading](audit.md#upgrading).
    - Adds the nullable `jasil_processing_jobs.event_timestamp`, so a durable subscriber's envelope carries the
      event's publish `timestamp` rather than the time its job was enqueued. Jobs written before it, or by a
      previous-release process during a rollout, have none and keep the enqueue time.
    - Indexes `jasil_processing_jobs.created_at`, which `get_jobs_summary` filters its window on. On
      PostgreSQL the index is built `CONCURRENTLY`, after the rest of the revision has committed.

    Processes of the previous release are unaffected and keep running while it applies.

!!! note "Revision `rev0009`: one outbox row per event id"
    Adds the unique index `uq_jasil_event_outbox_event_id` on `jasil_event_outbox.event_id`, which makes
    publishing an id that is already staged a no-op (see
    [Publishing with a known id](events-and-outbox.md#publishing-with-a-known-id)). Building it fails if the
    outbox already holds two rows with the same `event_id`, which only a host that wrote rows with
    `jasil.jobs.outbox.add_to_outbox` directly can have: remove the duplicates and run it again. On PostgreSQL the
    index is built `CONCURRENTLY`, so producers keep writing; a failed build leaves an invalid index that the next
    run drops and builds again. Processes of the previous release always mint a fresh UUIDv4 and keep running
    while it applies.

!!! note "Revision `rev0012`: microsecond timestamps on MySQL and MariaDB"
    MySQL and MariaDB only; other databases already keep microseconds and the revision does nothing there. Every
    timestamp column of JASIL's tables becomes `DATETIME(6)` (it was `DATETIME`, which rounds to whole seconds),
    with one `ALTER TABLE` per table. Each one rebuilds its table and blocks writes to it until it finishes, the
    audit log and `jasil_processing_jobs` included, so schedule it for a quiet period. Processes of the previous
    release keep running against the converted tables. Downgrading rounds every stored timestamp to whole seconds,
    so audit checkpoints sealed over rows with a fraction then report `row_mismatch`.

!!! note "One schema: the connection's default"
    The migrations create JASIL's tables in the connection's default schema. `upgrade`, `downgrade` and
    `adopt_existing_schema` refuse a base whose `MetaData` names a `schema`, because the models would then look
    for the tables somewhere else; point the connection's `search_path` (or default database) at the schema
    you want instead.

!!! note "It will not touch your tables"
    JASIL's migrations use their own version table, `jasil_alembic_version`, so
    they never collide with your Alembic history. Every operation is scoped to
    JASIL's own tables, so autogenerate cannot propose dropping yours — even
    though both live in the same registry.

### Upgrading from 0.8 or earlier: the `jasil_` prefix

Up to 0.8 the tables had no prefix (`event_log`, `event_outbox`,
`processing_jobs`, `job_workers`, `job_attempts`). Revision `rev0003` renames each
table, its indexes and its unique constraint to the `jasil_` names. No column or
row changes.

- **Stop every process running 0.8 or earlier before `upgrade()`.** The old code
  looks the old names up, so a rolling deployment across this revision is not
  possible. This is the one revision that is not forward-compatible with the
  previous release.
- PostgreSQL renames in place and is instant. SQLite and MySQL rename the table
  and recreate its indexes; on SQLite the table carrying the unique constraint is
  rebuilt.
- A **fresh** database is created with the final names directly, so a host that
  already has a table called `event_log` of its own can install JASIL. The rename
  only ever touches an unprefixed table when no prefixed one exists.
- `adopt_existing_schema()` recognises an unversioned pre-0.9 schema (at least two
  of `event_log`, `event_outbox` and `processing_jobs`) and adopts it at its old
  revision; `upgrade()` then renames it. A lone unprefixed `event_log` is taken to
  be yours and is left alone.
- Anything of yours that names the old tables (a reporting query, a dashboard)
  must be updated. Downgrading `rev0003` restores the old names, and refuses,
  before renaming anything, if a table of yours has since taken one.

### Adopting existing tables

`adopt_existing_schema()` is only for a database where JASIL's tables already
exist but `jasil_alembic_version` does not record a revision. It compares their
columns, types, nullability, primary keys, unique constraints, required indexes,
named `CHECK` constraints, and the presence of a database default on every
`NOT NULL` column that has one (a previous release's writers rely on it), with the
schema of the installed migration head. If that does not match
exactly, it tries each earlier revision's schema, newest first, and records the
first exact match (the newest, if two describe the same schema). It returns
`True` only when this call recorded a revision. PostgreSQL adoption also
requires the metadata GIN index and its PostgreSQL-specific definition, and an
audit log partitioned with its append-only triggers and both `jasil_audit_*`
functions, as `rev0006` builds it: one made by `create_all` is refused, because
`upgrade()` would never add them afterwards. On MySQL and MariaDB a plain audit log
is adopted at `rev0007`, but only with the outbox as it was then: a schema
`create_all` builds with this release is refused too.

Adopting an older revision leaves the database behind head, so always call
`upgrade()` next: it applies the revisions after the recorded one. That is how a
host whose own migrations created the tables at an earlier JASIL revision (for
example `event_log`, `event_outbox` and `processing_jobs` in the `rev0001`
shape) catches up without copying JASIL's DDL into its own history.

An empty database is left unversioned for `upgrade()` to create. A schema that
matches no revision raises `SchemaCompatibilityError` without changing it or
recording a revision; the message names the closest revision and lists its
differences. Unexpected tables, columns and unique indexes are incompatible;
additional ordinary non-unique indexes are allowed because they do not change
JASIL's write contract. JASIL never repairs an incompatible schema automatically.

!!! note "Tables your host created itself"
    Create them in exactly the shape of a revision JASIL ships (same columns,
    types, nullability, database defaults, primary keys, unique constraints,
    `CHECK` constraint and index names), at
    that revision or at head. If your host evolved them differently, migrate
    them to a shipped revision's shape in your own history first; adoption never
    guesses and there is no public way to stamp an arbitrary revision. A host
    that copied a later revision's DDL by hand can delete that copy: adoption
    plus `upgrade()` now applies it.

Do not guess or hardcode a JASIL revision identifier. The adoption API owns the
shipped revisions and all expected schema details. Calling it again after a
successful adoption is a no-op.

### Prefer one unified history?

Point your own `env.py` at your `Base.metadata` and add JASIL's `versions`
directory to your `version_locations`. The self-contained runner above needs no
host wiring, but it is not mandatory.

One limit of the unified history: only `jasil.migrations.upgrade()` creates a
fresh database with the `jasil_` names directly. Run from your own history,
`rev0001` creates the unprefixed tables and `rev0003` renames them, so a table of
yours called `event_log` (or another old name) still collides on a fresh
install. Create JASIL's tables with `upgrade()` first if that applies to you.

Set `transaction_per_migration=True` in your `env.py` too. On PostgreSQL `rev0002`,
`rev0004` and `rev0006` commit their other changes before building their
`jasil_processing_jobs` indexes `CONCURRENTLY`, and `rev0009` commits before building
its `jasil_event_outbox` index the same way; inside one transaction for the whole
run, that commit would also commit every revision before them.

To render the SQL instead of running it (`alembic upgrade --sql`), pass
`-x schema=<name>`: on PostgreSQL `rev0006` creates its audit functions in the
schema its tables go into, and offline there is no database to ask. Name the
schema the connection that runs the script creates tables in.

### When a migration fails

On PostgreSQL a failed revision rolls back and `upgrade()` resumes from it. A
revision that fails while building its indexes `CONCURRENTLY` keeps the changes it
committed before the build, and `upgrade()` carries on from there. SQLite and MySQL
commit each `CREATE`, `ALTER` and `DROP` on its own, so a revision that fails
part-way leaves the statements before the failure applied and the revision
unrecorded, and running it again fails on what already exists. Restore the
database from the backup taken before the upgrade, or undo the failed revision's
applied statements by hand, then run `upgrade()` again. A SQLite development
database is simply recreated.

Downgrades drop columns with `ALTER TABLE ... DROP COLUMN`, which SQLite supports
from 3.35. Check `sqlite3.sqlite_version` before downgrading a SQLite database.

## Retention

The append-only rows and retained worker instances grow without bound unless
pruned. Pruning runs on a schedule:

```python
jasil_settings.configure(
    jasil_settings.JasilSettings(
        event_log=jasil_settings.EventLogSettings(retention_days=30),
        jobs=jasil_settings.JobSettings(retention_days=30),
    )
)
```

```python
import jasil.retention as jasil_retention

jasil_retention.schedule_retention_maintenance(scheduler)
```

That registers a daily prune on your APScheduler instance and runs one pass as
the scheduler starts — without the startup pass, a daily interval means a process
that is redeployed daily never prunes at all. Pass `run_at_startup=False` to skip
it, or call `jasil_retention.prune_expired_records()` yourself if you schedule
work some other way.

Register it on **every** replica, like the durable-job maintenance. The two are
separate calls because retention also prunes the `jasil_event_log`, so it applies to a
deployment that never enabled durable jobs.

The two windows are independent, and `<= 0` disables either.

### Changing retention at run time

The settings are fixed at startup. A host that lets an administrator change retention while the system runs installs a
source that supplies both windows instead:

```python
import jasil.retention as jasil_retention


def current_retention() -> jasil_retention.RecordRetention:
    return jasil_retention.RecordRetention(event_log_days=load_event_log_days(), jobs_days=load_jobs_days())


jasil_retention.configure_retention_source(current_retention)  # None reads the settings again
```

`load_event_log_days` and `load_jobs_days` stand for the host's own lookups. While a source is installed,
`event_log.retention_days` and `jobs.retention_days` are ignored. `prune_expired_records` calls the source once per
run, under the prune lock (a replica that does not hold the lock never calls it), and uses that one value for the whole
run, so a change applies from the next run. Install it in every process that prunes. Keep it cheap; it may raise.

`<= 0` disables that window and a value above 36500 is refused, as in the settings. When the source raises or returns a
refused value, nothing is deleted: the run never falls back to the settings, which may be shorter than what the
administrator chose. `prune_expired_records` raises; the scheduled pass logs the failure and tries again on its next
run.

The audit trail has its own source, [`jasil.audit.configure_retention_source`](audit.md#retention).

### What is deleted, and what never is

| Deleted | Kept |
|---|---|
| Any `jasil_event_log` row past the window | Unrelayed `jasil_event_outbox` rows — pending work |
| Relayed `jasil_event_outbox` rows | `pending` / `claimed` jobs — in flight |
| `completed` jobs | `dead_letter` jobs — human-actionable |
| Stopped or stale worker rows past job retention | Recent/running worker rows |
| `jasil_job_attempts` past the window whose job row no longer exists | Attempts of every job that still exists, whatever its status |

Every `jasil_event_log` row is prunable regardless of status: it is a safe-to-lose
observability trail, and nothing in it is a source of truth. The job tables are
the opposite — pruning an in-flight row would silently drop derived work, so
status is checked on every delete.

Deletes run in **bounded batches**, each committed separately, so a prune pass
never holds locks on a hot table long enough to block the relay or a worker.
There is also a cap on batches per pass; a pathological backlog is drained across
several passes rather than blocking the scheduler.

Pruning takes the platform lock, so only one replica does the work — the deletes
are idempotent, but duplicating them is pointless load.

## Logging

JASIL uses `logging.getLogger(__name__)` throughout — no configuration, no
adapter. Records propagate to whatever handlers you have set up, and structured
fields arrive via `extra`. The failure record of a best-effort subscriber carries:

```python
{"event_type": ..., "event_id": ..., "subscriber": ..., "event_metadata": {...}}
```

Every job-outcome record from `jasil.jobs.runner` carries `job_id`, `subscriber`,
`worker_id`, `queue`, `attempts` and, once the handler has run, `duration_ms`,
so a log line names the worker that ran the job. The reaper's "Reaped N expired
job lease(s)" warning carries `workers`, a `{instance id: count}` breakdown, so a
crash names the worker that went silent. The keys are not covered by SemVer, but
alerts are built on them, so they are listed here.

Loggers are named after their module (`jasil.publisher`, `jasil.jobs.runner`,
`jasil._core.network`, …), so you can raise or lower verbosity per subsystem.

### When the database is unreachable

ERROR means a defect that someone has to fix. A database that is down, restarting
or out of connection slots is a degraded dependency instead: once it is back,
nothing is wrong. The job worker, its heartbeat, the lease renewal, the write of a
job's outcome ("Durable job could not be finalized"), the scheduled relay, reaper
and dead-letter sweep, and the scheduled retention prune log it as a WARNING
without a traceback, with the exception's class name in `error`:

- The worker loop logs "Durable job worker cannot reach the database; retrying"
  once per outage, and "Durable job worker reached the database again" at INFO
  after the first iteration that succeeds.
- The others end their message with "; the database is unavailable", once per
  attempt.

Any other failure keeps its ERROR and its traceback. The scheduled maintenance
functions never raise into APScheduler, which would log the exception as an error
on every interval. `prune_expired_records` still raises when you call it yourself.

The test is `jasil.orm.is_database_unavailable(error)`. Use it in your own error
handling to keep the two rules in step:

```python
import logging

import jasil.orm as jasil_orm

logger = logging.getLogger(__name__)

try:
    run_report()
except Exception as error:
    if not jasil_orm.is_database_unavailable(error):
        raise
    logger.warning("Report skipped; the database is unavailable", extra={"error": type(error).__name__})
```

It returns True for:

- an exhausted connection pool (`sqlalchemy.exc.TimeoutError`);
- a connection SQLAlchemy invalidated as a disconnect;
- with a driver that reports a SQLSTATE (psycopg, psycopg2, PyMySQL), class `08`,
  `57P01`, `57P02`, `57P03` or `53300`, or an `OperationalError` with no SQLSTATE at
  all (every server error has one, so a missing one means the connection was lost or
  refused);
- with a MySQL driver that reports only error numbers (mysqlclient), an
  `OperationalError` with a client error number (2000–2999). A deadlock or a lock-wait
  timeout is a server error and stays False.

### When Redis is unreachable

The same rule holds for Redis. A lost, refused or timed-out connection, or a
server still loading its dataset, is logged as a WARNING without a traceback:

- The Redis event bus consumer logs "Event bus consumer cannot reach Redis;
  retrying" once per outage, with the exception's class name in `error`, and
  "Event bus consumer recovered" at INFO once a poll succeeds. An entry it cannot
  ack in an outage stays pending and is logged at WARNING too.
- The HTTP geocoder and the weather backend log a rate gate they cannot read, or
  an upstream back-off they cannot share, because the state backend is unavailable,
  and defer the lookup. The weather backend does the same for its daily count.

In the event bus, a refused login, a lost consumer group (`NOGROUP`, which means
Redis came back without its data) and any other Redis error keep their ERROR and
traceback. Those two see Redis only through the state backend, which reports
every Redis failure but a refused value as unavailable, so a refused command
(`NOPERM`, `READONLY`, out of memory) is a WARNING there too. Only a rate-gate
value or a daily count that cannot be read keeps its ERROR.

One worth routing deliberately: `jasil._core.network` logs every time the SSRF
allowlist permits a private destination, at INFO for a CIDR entry and at WARNING
for a hostname entry. That is an audit trail — it tells you what the exception is
being used for.
