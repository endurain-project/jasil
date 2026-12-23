# Durable jobs

The event bus is best-effort: a failed handler is logged and the event is gone.
Durable jobs are the other option — every `(event, subscriber)` pair becomes a
database row that is retried with backoff and dead-lettered if it never succeeds.

Requires the `jobs` extra and a database.

```python
import jasil.settings as jasil_settings

jasil_settings.configure(
    jasil_settings.JasilSettings(
        jobs=jasil_settings.JobSettings(enabled=True),
    )
)
```

## The pipeline

```
publish(..., db=session)
      │
      ▼
 jasil_event_outbox ─────relay─────▶ jasil_processing_jobs ─────worker─────▶ subscriber
  (one row per         (one row per                    (claim, run,
   event)               event × subscriber)             complete or fail)
```

Two stages, deliberately. The producer writes **one** row and returns; fanning
out to N subscribers happens later, off the request path. The fan-out is
idempotent, so re-running the relay is harmless.

## Registering a subscriber

```python
import jasil.jobs.registry as jobs_registry

jobs_registry.registry.register("order.created", "invoice.render", render_invoice)
```

The `subscriber_id` is a stable identifier independent of the Python module
path — it is stored on every job row, so renaming a module must not orphan
queued work.

The handler must **raise** on failure. That is what drives retry. Returning
normally completes the job. A handler that is only *waiting* (a rate limit that
clears in a few minutes) raises [`DeferJob`](#deferring-a-job) instead, which
reschedules the job without failing it. A handler that made progress and has work
left raises [`ContinueJob`](#continuing-a-job) to requeue itself for the rest.

Every registration has a named queue. Existing calls use `default`; select one
when the subscriber is registered when independent worker capacity matters:

```python
jobs_registry.registry.register(
    "order.created",
    "invoice.render",
    render_invoice,
    queue="campaign",
)
```

Queue ownership belongs to the subscriber rather than the event. One event can
fan out to several subscribers on different queues, and the relay stamps each
subscriber's queue on its own job. Names are 1–100 lowercase ASCII characters:
letters, digits, `.`, `_`, and `-`, starting with a letter or a digit; an invalid
name raises before persistence. Registering a `subscriber_id` again replaces its
handler, queue and callback, and moves it to the new event type if it was
registered under another one.

### The context a handler runs in

The runner opens two scopes around every handler, closed however the handler
ends (returning, raising, deferring, continuing, or the worker losing its claim):

- **Audit context:** `actor_type=system`, `source=worker`, `event_id` set to the
  event that queued the job, `scope` set to the event's `META_SCOPE` metadata
  (see [Scope](audit.md#scope)), and every other field empty. An audit row staged
  in the handler is attributed to that event instead of to an anonymous API call.
- **Correlation id:** the `request_id` the event carried in its metadata, or
  `None` when it carried none. Audit rows and events written in the handler carry
  the id of the request that started the chain.

Both scopes win over an installed provider and over `set_context` /
`set_correlation_id`, which know nothing about the request a queued job came
from. Best-effort handlers on the Redis event bus run in the same two scopes. A handler that knows who it acts for
opens its own block on top; it keeps `source`, `event_id` and `scope`:

```python
import jasil.audit as jasil_audit


def render_invoice(event):
    with jasil_audit.audit_context(actor_type="user", actor_id=event.payload["user_id"]):
        ...
```

### Attempt counts

A durable handler's `Event` carries the attempt it is running, computed from the
job row by the same comparison that dead-letters the job:

| Field | Meaning |
|---|---|
| `event.attempt` | The 1-based attempt: `1` on the first run. Equal to `event.retry_count` inside a durable handler. `None` outside one. |
| `event.max_attempts` | The ceiling stamped on the job when it was enqueued. A later change to the `max_attempts` setting does not alter jobs already queued. |
| `event.is_last_attempt` | `True` when a failure now dead-letters the job (`attempt >= max_attempts`). |
| `event.deferral_count` | How many earlier runs of this job were [deferred](#deferring-a-job), by the handler or by the runner during an [outage](#storage-and-database-outages). They are not attempts, so they are not in `attempt` or `retry_count`. `0` on a first run. |
| `event.continuation_count` | How many earlier runs of this job the handler [continued](#continuing-a-job). Each restarts the attempt count, so `attempt` counts only the runs since the last one. `0` on a first run. |

Use `event.is_last_attempt` rather than comparing `retry_count` with a setting.
A replay (`replay_dead_letter_job`) restarts all three counts.

### Deferring a job

A handler that meets a transient, time-bounded condition can say *when* to run
again instead of failing. Raise `DeferJob`:

```python
from datetime import UTC, datetime, timedelta

from jasil.jobs import DeferJob


def send_digest(event):
    try:
        provider.send(event.payload)
    except ProviderRateLimited as limited:
        # The provider says its limit clears in N seconds.
        raise DeferJob(
            datetime.now(UTC) + timedelta(seconds=limited.retry_after),
            reason=f"provider rate limited for {limited.retry_after}s",
        ) from limited
```

It is **not a failure**. The runner returns the job to `pending`, available from
`retry_at`, with its lease cleared and `last_error` set to `reason`. The claim
does **not** count against `max_attempts`, so a job may be deferred more often
than it has attempts, and a deferral never dead-letters or runs `on_dead_letter`.
It is recorded as a `deferred` [attempt](observability.md#job-attempts) and logged
at `INFO` (`retry_at`, `reason` and `deferrals` in the log context), never `ERROR`.

Guard rails, so a bad value cannot park or spin a job:

- `retry_at` is clamped to between now and `jobs.defer_max_seconds` ahead
  (default 86400). A naive `datetime` is read as UTC.
- Up to 10% of the delay is added as jitter, so jobs deferred to the same instant
  do not wake together. The ceiling is applied after the jitter.
- After `jobs.max_deferrals` deferrals (default 100) the next `DeferJob` is
  treated as an ordinary failure, with the usual backoff and dead-lettering, so a
  job cannot defer forever. `0` disables deferral.
- Like any write by the runner it applies only while the worker still owns the
  claim; a lost claim is logged and changes nothing.

The handler's side effects before it raises are not rolled back, so the handler
stays idempotent, as for any retry. Do not sleep in a handler to wait out a
condition: that holds a lease and a worker slot. Defer instead.

### Storage and database outages

A handler that fails because storage or the database is unreachable is deferred
by the runner, as if it had raised `DeferJob`, rather than failed. Without this an
outage of a minute spends every attempt of every job that touches storage and
dead-letters them all.

The runner checks the exception and each one that led to it (`__cause__`, or
`__context__` unless `raise ... from None` suppressed it), so a host error wrapping
the outage counts too. The first storage or database error in that chain decides,
so a refusal or a defect raised while handling an earlier outage fails as usual:

- **Storage:** `jasil.providers.is_storage_unavailable(error)` is true, meaning a
  `StorageBackendUnavailableError` whose `transient` is set. The S3 backend sets it
  for a connection failure, a timeout, a 5xx, 408 or 429 answer, and a throttling
  or retry-later code (`SlowDown`, `RequestTimeout`, `Throttling...`,
  `ConditionalRequestConflict`). It clears it
  for a refusal that waiting does not change: `AccessDenied`, `NoSuchBucket`, bad
  credentials, a missing region, a malformed 2xx body. Local storage clears it for
  tampered identity files, and disabled storage (`none://`) always clears it. A
  refusal fails as before, so a misconfiguration still fails fast.
- **Database:** `jasil.orm.is_database_unavailable(error)` is true. Writing the
  deferral needs the database, so this helps with a blip the database has
  recovered from by the time the handler ends. While it is still down the write
  fails, and the job waits for its lease to expire, as for any worker that cannot
  record an outcome.

An outage deferral:

- Returns the job to `pending` and counts in `deferrals`, so it does not count
  against `max_attempts`, never dead-letters and never runs `on_dead_letter`.
- Neither is bounded by `jobs.max_deferrals` nor counts against it: it is also
  counted in `jasil_processing_jobs.outage_deferrals`, and `max_deferrals` bounds
  `deferrals - outage_deferrals`, the handler's own. `jobs.outage_defer_max_seconds`
  (default 86400) bounds it instead, counted from the job's first outage deferral,
  which is kept in `jasil_processing_jobs.outage_since`. Past that window each outage error
  is an ordinary failure, with the usual backoff, and the job dead-letters once its
  attempts run out. `0` turns outage deferral off.
- Waits as long as the outage has lasted for that job: 30 seconds at first, then
  about twice as long each time, up to 15 minutes, plus up to 10% jitter, and never
  more than `jobs.defer_max_seconds`.
- Is recorded as a `deferred` attempt. `last_error` starts with `storage
  unavailable:` or `database unavailable:`. Each one is logged at `INFO` as
  "Durable job deferred", with `outage` and `outage_since` in the log context.

A claim that ends any other way (completed, failed with another error, deferred
by the handler, continued) clears `outage_since`, so a later outage gets a window
of its own. A replay clears it too.

Each worker logs one `WARNING` per outage, without a traceback: "Durable job
handlers cannot reach storage; deferring their jobs until it is back", with the
exception's class in `error`. When a job the outage deferred completes, it logs
"Durable job handlers reached storage again" at `INFO`, and the next outage warns
again.

### Continuing a job

A handler that works through a large backlog in bounded passes (rate-limited
sends, a paginated export, a large import) does one pass, then requeues itself
for the rest, so the worker stays free for other jobs in between. Raise
`ContinueJob` once the pass has settled something:

```python
from jasil.jobs import ContinueJob


def send_campaign(event):
    sent = send_next_batch(event.payload["campaign_id"], limit=25)
    if sent == 25:
        raise ContinueJob(delay_seconds=2, reason=f"sent {sent}, more to send")
```

The runner returns the job to `pending`, available `delay_seconds` from now
(default `0`), with its lease cleared and `last_error` set to `reason`. A
continuation is neither a failure nor a deferral:

- It does not count against `jobs.max_deferrals`, so a long run is not cut short
  by the guard meant for a stuck handler.
- It restarts the failure budget: `max_attempts` bounds the failures since the
  last continuation, not the length of the run. The next run is attempt 1 again.
- The delay is clamped to between 0 and `jobs.defer_max_seconds`, with no jitter.
  A delay that is not a finite number raises `ValueError` from `ContinueJob`
  itself, which fails the attempt.
- After `jobs.max_continuations` continuations (default 10 000) the next
  `ContinueJob` is treated as an ordinary failure, so a handler that continues
  without making progress cannot loop forever. `0` disables continuation.
- Like any write by the runner it applies only while the worker still owns the
  claim; a lost claim is logged and changes nothing.

It is recorded as a `continued` [attempt](observability.md#job-attempts) and
logged at `INFO` (`available_at`, `reason` and `continuations` in the log
context). Use `DeferJob`, not `ContinueJob`, when the pass made no progress
because something is in the way. The side effects of each pass must be
idempotent, as for any retry.

### Reacting to a dead letter

A handler that drives user-visible state, such as an import that shows as "queued",
needs that state to reach a terminal value when JASIL gives up on the job. Register
an `on_dead_letter` callback beside the handler:

```python
import jasil.jobs.registry as jobs_registry


def import_profile(event):
    run_import(event.payload["import_id"])  # raises on failure


def close_import(event, error):
    # Idempotent: set a terminal state, never append or increment.
    with session_factory() as db:
        record = db.get(ProfileImport, event.payload["import_id"])
        if record is not None and record.state not in {"done", "failed"}:
            record.state = "failed"
            record.detail = error or "gave up"
            db.commit()


jobs_registry.registry.register(
    "profile.import.requested",
    "profile.import",
    import_profile,
    on_dead_letter=close_import,
)
```

`callback(event, error)` is called after the job has become `dead_letter`,
whichever way it got there: the handler raised on its last attempt, the lease
expired on the last attempt, or the reaper recovered a worker that died.
`event` is the job's envelope with its final `retry_count` and `max_attempts`;
`error` is the stored last failure reason (`str | None`); for an exception it is
`"<ExceptionType>: <message>"`, so it names the failure even when the message is empty.

* **At least once, within bounds.** Delivery is recorded in `dead_letter_notified_at`
  only after the callback returns. A crash, or a callback that raises, leaves the
  callback owed and a later sweep calls it again, after a backoff that starts at 60
  seconds and doubles per failure up to an hour. Each delivery first claims the job
  with a 5-minute lease, so two sweeps do not run it together. The count and the last
  failure are kept in `dead_letter_attempts` and `dead_letter_callback_error`. Two
  limits bound the retries: after 10 deliveries that raised, the callback is given up
  on, and the sweep only picks up jobs dead-lettered in the last 7 days, so a callback
  added to a subscriber later does not fire for its old history and one owed while no
  process registered it for a week is not called. Either way the job keeps
  `dead_letter_notified_at` NULL, so a query for owed notifications still finds it.
  **Make the callback idempotent.**
* **In the scheduled sweep, never in the worker.** The sweep that
  `schedule_job_maintenance` runs every 60 seconds delivers it, so it arrives within
  about a minute of the dead letter, after the dead-letter is committed and in no
  session of the failed handler. The worker never waits for a callback, so a slow or
  hung one cannot hold a worker or the leases of the jobs behind it. An exception from
  it is logged and swallowed; the job stays `dead_letter`.
* **Keep it short.** The sweep runs callbacks one at a time and waits for each, so
  give any network call its own timeout. A callback that outlasts its 5-minute lease
  may be started a second time by another process.
* **Check your own state.** A handler that finishes after its lease was taken still
  writes its result, but the job stays `dead_letter`. The callback may then run for
  work that succeeded, so read the app's record before overwriting it.
* **Replay.** `replay_dead_letter_job` clears the record, and the callback runs
  again only if the job dead-letters again.
* **Register it where the maintenance runs.** The callback lives in the process-local
  registry. A process that did not register it never delivers or consumes the
  notification, so register subscribers, callbacks included, in every process that
  runs `schedule_job_maintenance`. A job whose subscriber has no callback in the process
  doing the sweep is skipped without a log line.
* **Dead letters before this feature** are not called back; the migration marks them
  as delivered.

A subscriber registered without `on_dead_letter` behaves exactly as before. Registering a `subscriber_id` again
without it removes an earlier callback.

## The job state machine

```
enqueue ──▶ pending ──claim──▶ claimed ──success──────────────▶ completed
              ▲                   │
              │                   ├──failure, attempts left──▶ pending, after a backoff
              │                   ├──deferred (DeferJob)─────▶ pending, at retry_at; not an attempt
              │                   ├──continued (ContinueJob)─▶ pending, after its delay; budget restarts
              │                   ├──released, never started─▶ pending at once; attempt refunded
              │                   ├──failure, ceiling hit────▶ dead_letter
              │                   └──lease expired───────────▶ pending | dead_letter
              │
              └──────── replay ◀──────── dead_letter
```

A claim is **released** when the worker will not run it: a batch is claimed up
front, and a worker that stops early (shutdown, a lost lease, or a run past
`max_runtime_seconds`) returns the jobs it has not started.

| Status | Meaning |
|---|---|
| `pending` | Waiting to be claimed, no earlier than `available_at`. |
| `claimed` | Leased to a worker until `lease_expires_at`. |
| `completed` | Terminal. Prunable. |
| `dead_letter` | Terminal. Kept for operator review; never pruned. |

### Claiming

A worker claims a batch of due jobs, taking a time-bounded lease. On PostgreSQL
the claim uses `FOR UPDATE SKIP LOCKED`, so concurrent workers take disjoint
batches with no coordinating lock; MySQL and MariaDB do the same where the server supports it. Where the clause is
unavailable (SQLite) the claim is a compare-and-set on `status`, and only the worker that wins a row runs it.

A worker can select a non-empty queue allowlist. Omitting it consumes every
queue, preserving the original behavior. A selective claim includes the queue
predicate in the locked query, so it cannot lease work from another queue.
Workers consuming several queues rotate their queue cursor between batches; a
permanently busy queue cannot starve another one indefinitely.
Rotation considers only the worker's allowlist. Queues outside it are never
claimed by that worker and need another matching worker.

!!! warning "Moving a subscriber to another queue"
    A job keeps the queue it was enqueued on. Only rows carrying the database
    default `default` queue follow their subscriber to its currently assigned
    queue. If a subscriber moves from queue `a` to `b` and no worker still selects
    `a`, its pending rows on `a` wait forever. Keep a worker on the old queue until
    it drains, or reassign the rows once:
    `UPDATE jasil_processing_jobs SET queue = 'b' WHERE queue = 'a' AND subscriber_id = '<id>' AND status = 'pending'`.

!!! note "The attempt is counted at claim time"
    Not at completion. A worker that crashes mid-run still consumes an attempt,
    which is what bounds a crash loop — otherwise a job that reliably kills its
    worker would be retried forever.

### Failure and backoff

A failed job is rescheduled with an exponentially growing delay:
`base_seconds * 2 ** (attempts - 1)`, clamped to `backoff_max_seconds`.

**Equal jitter** is applied: the delay is randomised to between 50% and 100% of
the computed value. Without it, a batch of jobs that failed together during a
downstream outage would all retry at the same instant and stampede the recovering
dependency.

Once `attempts` reaches `max_attempts`, the job becomes `dead_letter`.

A handler that raises `SystemExit`, `KeyboardInterrupt` or a cancellation is a
failure too, recorded like any other, but the exception is then re-raised: the
jobs still waiting in that batch go back to `pending` and the worker stops, with an
`ERROR` log line. Nothing restarts an in-process worker, so do not use these to end
a job.

Only real attempts count. A run the handler [deferred](#deferring-a-job) with
`DeferJob` is neither a failure nor an attempt: `jasil_processing_jobs.attempts`
still counts every claim (it identifies the claim), `deferrals` counts the
deferred ones, and the budget spent against `max_attempts`, and the exponent of
the backoff above, is `attempts - deferrals - budget_offset`. A run the handler
[continued](#continuing-a-job) sets `budget_offset` to `attempts - deferrals`, so
only the claims after the last continuation count; `continuations` counts the
continued runs. The reaper uses the same budget.

### Lease reclamation

A worker that dies holds its lease until it expires. The reaper returns those
jobs to `pending` — or dead-letters them if they have no attempts left — so work
is never stranded by a crash.

A *running* worker does not lose its leases. Its heartbeat renews every lease it
holds, the running job's and the waiting jobs' of its batch, on each beat, so
`lease_seconds` is how long a worker may go **silent**, not how long a handler may
run. See [Long-running handlers](#long-running-handlers).

One reaper run reclaims up to 10 000 expired leases, in transactions of 100, so a
crash that expires a whole batch is recovered within a minute.

**Keep the hosts' clocks synchronised.** A lease's expiry is written with the
claiming worker's clock and compared with the reaper's, which may run on another
host. A reaper whose clock runs ahead by more than `lease_seconds` minus
`heartbeat_interval_seconds` reclaims leases that are still being renewed, and
the job runs twice. Run NTP, or your platform's time sync, everywhere a worker or
the scheduler runs.

## Idempotency

`(event_id, subscriber_id)` is **unique in the database**. A repeated enqueue is a
no-op, so a subscriber never runs twice for the same event even if the relay
overlaps with another replica's.

This is a database constraint rather than relay logic on purpose: it holds under
concurrency, restarts, and manual intervention.

The outbox has the same guarantee one step earlier: `event_id` is unique in
`jasil_event_outbox`, so publishing an id that is already staged writes nothing
(see [Publishing with a known id](events-and-outbox.md#publishing-with-a-known-id)).
Both hold only while the rows exist: relayed outbox rows and completed jobs are
pruned after `jobs.retention_days`, after which the same id is a new event.

## Reconciliation nets

Durable is not the same as guaranteed. A Redis-Streams consumer can drop a
message, a provider can be briefly down, and some write paths persist rows
without publishing anything at all. A subscriber that writes **durable** derived
state therefore needs a scheduled backfill that re-derives whatever the create
path missed.

Declare one per subscriber:

```python
from jasil.jobs.reconciliation import DurableSubscriberNet

NETS = [
    DurableSubscriberNet("invoice.render", backfill=backfill_missing_invoices),
    DurableSubscriberNet("cache.warm", backfill=None, exempt_reason="rebuilt on read"),
]
```

Exactly one of `backfill` / `exempt_reason` must be set — both or neither raises `ValueError` at
construction. A subscriber with no net and no stated reason is one whose derived
state goes missing silently, which is the failure the type exists to prevent.

Hold every subscriber to it with one conformance test:

```python
import jasil.jobs.registry as jobs_registry
from jasil.jobs.reconciliation import assert_nets_complete


def test_every_durable_subscriber_declares_a_net():
    assert_nets_complete(ALL_NETS, registry=jobs_registry.registry)
```

Import every subscriber module first, or the registry will be empty and the test
will pass by vacuum. `undeclared_subscribers` is the same check as a plain query
when you want to report the gap rather than fail on it.

## Running the workers

### Local: one process and SQLite

```python
import jasil.jobs.service as jobs_service

jobs_service.start_job_worker()  # in-process worker thread
jobs_service.schedule_job_maintenance(scheduler)  # relay, reaper and dead-letter delivery on APScheduler
```

This worker consumes all named queues serially and rotates the starting queue
between batches for process-lifetime fairness. SQLite supports exactly this
topology: one process and one in-process consumer. JASIL refuses to start a
consumer on SQLite when the configured deployment is multi-process — several
`web_workers`, `profile=distributed`, or `job_worker_mode=standalone` — because it
has enough information to know those shapes are unsafe. `start_job_worker()`
requires `job_worker_mode=in_process`, which is the default.

### Distributed: API plumbing and PostgreSQL workers

The API process schedules the relay, reaper and dead-letter delivery but does not start a domain-job
consumer:

```python
jobs_service.schedule_job_maintenance(scheduler)
```

Declare the shape with `job_worker_mode=standalone`, and load it in the API
processes as well as the workers: a worker is one more process reaching state,
events, the lock and mail, and the API's own startup checks can only refuse a
wiring the workers cannot share if it knows they exist. Standalone worker
processes then use the supported blocking entry point, which requires that mode.
It must run in a dedicated worker process, never on an API request or event-loop
thread:

```python
import signal
import threading

import jasil.jobs.service as jobs_service

stop = threading.Event()
signal.signal(signal.SIGTERM, lambda *_: stop.set())

jobs_service.run_job_worker(
    queues=("campaign", "intake"),
    role="domain-worker",
    label="campaign-intake-1",
    metadata={"zone": "eu-1"},
    stop=stop,
)
```

Pass one queue per process group when each queue needs independent concurrency.
Run several processes with the same queue to get competing consumers; PostgreSQL
claims remain `FOR UPDATE SKIP LOCKED`, so each job is processed once per claim.
Omit `queues` to consume all queues, and never pass an empty allowlist.

#### Worker liveness

To let an orchestrator restart a stuck worker, pass `on_tick`. The worker calls it
on the loop's own thread, before each batch and before each job, so an idle worker
ticks about every `poll_interval_seconds`. Record the time, and compare its age in
your probe:

```python
import threading
import time

import jasil.jobs.service as jobs_service
from jasil.settings import get_settings

LIVENESS_MARGIN_SECONDS = 120

stop = threading.Event()
last_tick = time.monotonic()  # set before the worker starts, which writes to the database before its first tick


def on_tick():
    global last_tick
    last_tick = time.monotonic()


def is_live():
    """Answer your probe, from another thread of this process."""
    limit = get_settings().jobs.max_runtime_seconds + LIVENESS_MARGIN_SECONDS
    return time.monotonic() - last_tick < limit


jobs_service.run_job_worker(stop=stop, on_tick=on_tick)
```

- **No tick happens while a handler runs**, so the gap can be as long as one job.
  Allow `max_runtime_seconds` plus a margin. The margin covers
  `poll_interval_seconds` and the database calls around the handler, each of which
  can wait for its connect or statement timeout during an outage.
- **Ticks continue while the database is unreachable.** The loop is alive and
  retrying, and a restart would not help. For the same reason, do not read the
  database in the probe.
- **Keep the callback fast, and never block in it:** the loop waits for it. If it
  raises an `Exception`, the worker logs it, once per run of consecutive failures,
  and carries on.

JASIL ships no probe endpoint and no threshold; the host owns both. `on_tick` is not
available on `start_job_worker()`.

While a deploy moves a subscriber from `default` to a named queue, a relay still
running the old code writes its jobs to `default`. A selective worker also adopts
those rows when the subscriber is now registered to one of its selected queues. It does not adopt
rows belonging to a subscriber that is genuinely registered to `default`, so
queue isolation remains intact. Conversely, a selective `default` worker excludes
rows of subscribers now assigned to a named queue; the two workers cannot race
for the same row. An adopted row keeps `default` as its queue in the job, its
attempts and the summaries. In the queue rotation, adopted rows take their turn
as `default`, oldest first, whichever queue their subscribers are assigned to.

A worker claims only the jobs of subscribers registered in its own process. A job
whose subscriber no running worker has registered (a subscriber added by a rolling
deploy, for example) stays `pending` with its attempts untouched, and shows as
backlog in the jobs summary until a worker that registered it runs; it is not
dead-lettered. Registrations are read on every claim, so a subscriber registered
after the worker started is picked up on its next batch.

The `default` routing rules above are decided from the same registrations,
so register every durable subscriber, even those the worker will not consume,
before it starts: a selective worker that has not registered a subscriber cannot
tell that a `default` row belongs to another queue, and leaves it pending
for the worker that can. Alternatively, let the `default` queue drain before
rolling out.

The relay and reaper may run on every API replica. Their locking and the
idempotent `(event_id, subscriber_id)` fan-out make a single-runner lock
unnecessary. The relay fans an event out to the durable subscribers registered
**in its own process**, so register every durable subscriber in each process
that runs it, the API processes included. An event it finds no subscriber for is
marked relayed with no jobs and logged as a warning.

Durable jobs use the database only; Redis is not a job-queue dependency.

## Dead letters

Dead-lettered jobs are rare and human-actionable, so they are never pruned.

### Replaying a dead letter

Once the cause is fixed:

```python
import jasil.admin as jasil_admin

jasil_admin.replay_dead_letter_job(job_id)
```

which returns the job to `pending` with a fresh attempt budget, on a session of its own that it commits. Only a job
in `dead_letter` is replayed: the result's `replayed` is `False` for any other, a second replay included. When it is
`True`, `subscriber_id` and `event_type` name the job it requeued, read by the statement that requeued it
(`UPDATE ... RETURNING`, or a locking read just before it on MySQL and MariaDB), so no other read can race it.

To audit the replay, pass your session as `db`. The replay then joins your transaction instead of committing, as
[`jasil.audit.stage`](audit.md#the-two-write-paths) does, so your commit makes the replay and its audit row durable
together and a rollback undoes both. `now` sets when the job becomes available again; with it, no published platform
is needed:

```python
import jasil.admin as jasil_admin
import jasil.audit as jasil_audit

with session_factory() as db:
    result = jasil_admin.replay_dead_letter_job(job_id, db=db, now=clock.now())
    if result.replayed:
        jasil_audit.stage(
            db,
            JOB_REPLAY,  # an action your application registered
            target_type="processing_job",
            target_id=job_id,
            details=JobReplayDetails(subscriber_id=result.subscriber_id, event_type=result.event_type),
        )
    db.commit()
```

### Replaying many dead letters

`replay_dead_letter_jobs` replays every dead letter that matches a `JobFilters`, the same filters
[`list_jobs`](observability.md#listing-jobs-events-and-attempts) takes, so an operator can look at a selection and then
replay it. Set `from_ts` and `to_ts`: they default to the last 24 hours by `created_at`, which misses older dead
letters and moves between the two calls.

It replays the oldest first, at most `limit` jobs per call (100 by default, 500 at most), so repeat the call for more.
Only jobs in `dead_letter` are touched, and `statuses` may only be left unset or set to `["dead_letter"]`. Each job is
reset exactly as a single replay resets it.

As with one job, pass your session as `db` to audit the replay. One audit row then records the whole batch, in the
transaction that makes it durable:

```python
import jasil.admin as jasil_admin
import jasil.audit as jasil_audit

filters = jasil_admin.JobFilters(subscriber_ids=["invoice.render"], from_ts=from_ts, to_ts=to_ts)

with session_factory() as db:
    result = jasil_admin.replay_dead_letter_jobs(filters, limit=500, db=db, now=clock.now())
    if result.replayed:
        jasil_audit.stage(
            db,
            JOBS_REPLAY,  # an action your application registered
            target_type="processing_job",
            details=JobsReplayDetails(
                subscriber_ids=filters.subscriber_ids,
                from_ts=filters.from_ts,
                to_ts=filters.to_ts,
                replayed=result.replayed,
            ),
        )
    db.commit()
```

`replayed` is the number of jobs this call requeued. Two calls at once never requeue or count a job twice; when they
select the same jobs, one of them counts fewer, possibly 0, although more dead letters match.

!!! note "MariaDB 11.8 and newer can refuse the write"
    When another transaction changes a selected job first, the server refuses the write with error 1020 and rolls the
    whole transaction back. On its own session the replay starts over once. With `db` it does not, because your own
    work was rolled back too: the `sqlalchemy.exc.OperationalError` reaches you, and you repeat the whole transaction.

### Inspecting jobs and workers

`jasil_admin.get_jobs_summary()` gives counts by status and queue, recent
throughput, backlog age, handler durations, and the dead-letter list (each with
the worker that ran its last attempt) for an operations dashboard.
`jasil_admin.get_job(job_id)` returns a job's attempt history, newest first and up to `attempt_limit` (default 50):
which worker ran each attempt, how long it took, and why it failed.
`jasil_admin.get_workers_summary()` reports running, stale, and gracefully
stopped worker instances one bounded page at a time; pass its `next_cursor` into
the next call. See [Observability](observability.md#worker-registry).

!!! note "Why `jasil.admin` and not `jasil.jobs.crud`"
    The CRUD layer is where these queries live, but it is the wrong thing to wire
    a route to: it reaches a model at import time (so it cannot be imported
    before `map_models` has run) and every function commits the session it is
    given. `jasil.admin` is importable from anywhere and its reads take no
    session, so an admin route cannot accidentally hand JASIL its own open
    transaction; the replays take one only to leave their write uncommitted in it.

## Sending mail

There is no separate mail queue: durable jobs are the queue. Publish an event,
and have a durable subscriber call `platform.mail.send(...)`. A raised
`MailError` gets backoff, retries and the dead-letter queue like any other
failure.

- **Give mail its own named queue.** Register the mail subscriber with
  `queue="mail"` (or similar), so a slow relay cannot hold up other subscribers'
  jobs. The isolation comes from a dedicated worker group calling
  `run_job_worker(queues=("mail",))`: the single local consumer still runs mail
  serially with everything else.
- **Mail needs a real relay once workers are standalone.** The handler runs in
  the worker process, so that process's `mail.uri` is the one that sends.
  `memory://` there would record every message in that process's memory and
  complete the job with nothing delivered. With
  [`job_worker_mode=standalone`](deployment-profiles.md#job-workers-are-processes-too)
  declared, the consistency checks refuse that wiring at startup, in the API and
  in the workers.
- **An unconfigured mail backend is retried too.** `MailNotConfiguredError` is a
  `MailError`, so a job on a deployment with no `mail.uri` uses its whole retry
  budget before dead-lettering. Catch it in the handler if that is not wanted.
- **Delivery is at-least-once.** A retry after a lost acknowledgement sends the
  message twice. A `MailError` with `delivery_unknown` set lost its connection
  after the body went out, so the message may already have been delivered; a
  handler that must not send twice catches it, records `message_id`, and does
  not retry.
- **Size `jobs.max_runtime_seconds` for the whole handler, not one send.** One
  SMTP send can take up to `jasil.providers.MAIL_SEND_DEADLINE_SECONDS` (90
  seconds), and the DNS lookups before it are not counted against that deadline. A handler that sends N messages
  can take N times that. The worker's heartbeat keeps the job's lease alive while it runs, so the
  lease itself no longer needs to be that long; the cap is
  `max_runtime_seconds` (default 30 minutes). Past it the job is abandoned and a
  retry may deliver the same message again.
- **A lost lease stops the send.** The mail backends check
  [`jasil.jobs.lease_lost()`](#long-running-handlers) before connecting, so a
  handler that loops over recipients does not keep sending after its job has lost
  its lease. Let that `MailError` propagate, so the job is retried. Give a dedicated mail worker group a small `jobs.batch_size`,
  so one process does not hold claimed messages while the rest of the group sits
  idle.
- **Do not put secrets or rendered bodies in the event payload.** Payloads are
  stored verbatim and dead-lettered rows are never pruned. Carry identifiers and
  build the message inside the handler.

## Tuning

| Setting | Raise it when | Lower it when |
|---|---|---|
| `batch_size` | Throughput is the bottleneck | Individual jobs are slow or heavy |
| `lease_seconds` | Heartbeats are slow or the database is flaky | Crashed workers strand work too long |
| `max_runtime_seconds` | Handlers legitimately run for a long time | A hung handler should be abandoned sooner |
| `max_attempts` | Failures are usually transient | Failures are usually permanent |
| `backoff_base_seconds` | The dependency needs time to recover | Retries should be prompt |
| `poll_interval_seconds` | The queue is usually empty | Latency matters |
| `heartbeat_interval_seconds` | Heartbeat write volume matters | Faster stale detection, or a shorter lease, matters |

`lease_seconds` is how long a worker may go silent. One heartbeat renews leases
and proves the worker alive, so it must be at least **three**
`heartbeat_interval_seconds` (two missed beats must not expire a lease), and
`max_runtime_seconds` must not be below it; `JobSettings` refuses anything else
when it is built. A worker is therefore reported stale no later than its leases start
expiring.

A late worker finalizes with its worker id and attempt generation, so even a
handler that outlives its lease cannot overwrite the replacement worker's newer
claim.

### Long-running handlers

A handler may run far longer than `lease_seconds`. While it does, the worker's
heartbeat renews the job's lease, so the reaper leaves it alone and it is not run
twice. Three things bound that:

- **`max_runtime_seconds`.** Past it the job is **abandoned**: it is no longer
  renewed, the handler is signalled, an `ERROR` is logged, and the rest of the
  worker's batch is released back to the queue (no attempt is spent on jobs that
  never started) instead of waiting behind a worker that is stuck. Python cannot
  kill a thread, so a truly hung handler still occupies its worker; the log is the
  operator's signal, and a standalone worker can also be restarted by a
  [liveness probe](#worker-liveness).
- **Self-fencing.** If renewals fail for almost a whole lease (the database is
  unreachable), the handler is signalled *before* another worker can have
  reclaimed the job. Only a renewal that *fails* counts: one that hangs holds the
  worker, which waits for it before starting each job. Give the engine a connect
  timeout and a statement timeout (PostgreSQL `statement_timeout`; on MySQL, whose
  `max_execution_time` covers only `SELECT`, a driver read timeout such as
  PyMySQL's `read_timeout`) well below
  `heartbeat_interval_seconds`, so a stalled database fails a renewal instead.
- **A stolen lease.** If the job is found to belong to another worker, the handler
  is signalled and its result is discarded.

In the first two cases the handler is signalled but not fenced: this worker may still
hold the claim when the handler ends, and its result is then recorded as usual. A
handler that finished its work anyway is completed. One that stops with work left must
**raise, not return**, because returning marks the job completed and the rest is never
done.

The signal is cooperative. A handler that loops, or does several side effects,
should call `raise_if_lease_lost()` between units of work:

```python
import jasil.jobs


def send_digest(event):
    for recipient in recipients_of(event):
        jasil.jobs.raise_if_lease_lost()
        platform.mail.send(build_message(recipient))
```

It raises `jasil.jobs.LeaseLostError`, which fails the attempt like any other
exception: the job is retried with backoff, or left alone if another worker has taken
it. Do not swallow it in a broad `except Exception` inside the loop. The retry starts
the handler from the beginning, so record which units are done, and for a backlog that
does not fit in `max_runtime_seconds` work in bounded passes with
[`ContinueJob`](#continuing-a-job) instead.

`lease_lost()` returns the same signal as a `bool`, for a handler that has to clean up
before it raises. Outside a durable job it is `False` and `raise_if_lease_lost()` does
nothing. The mail backends check the signal themselves and raise `MailError`. A `ContextVar` does not follow work a handler hands to its own
threads unless it copies the context (`contextvars.copy_context()`).

Delivery remains at-least-once: a handler that ignores the signal mid-send, or a
database partition, can still produce a duplicate side effect, so handlers must
stay idempotent.

Queue rotation is intentionally in-memory and resets when a worker process
restarts. It prevents starvation across batches in a healthy process; it is not
a global scheduling guarantee across repeated crashes or deployments. Use
queue-specific process groups when queues require independent capacity.

## Background work without durable jobs

With durable jobs off, background work runs on threads of the host's process,
and nothing retries it. `jasil.local_pool.BoundedPool` keeps that work bounded.
It counts the jobs it holds, running and queued together, and refuses one past
`max_pending` with `PoolFullError`, so the caller can answer with a 503 or drop
the job instead of queueing it without limit.

```python
import jasil.local_pool

imports = jasil.local_pool.BoundedPool(
    "activity-import",
    workers=2,
    max_pending=8,
    prepare_context=forget_current_request,  # the host's own: clears what must not follow the job
)

imports.require_capacity()  # refuse before accepting an upload
future = imports.submit(import_activity, upload_id)
```

| Method | Behaviour |
|---|---|
| `submit(run, *args, **kwargs)` | Queue the job, or raise `PoolFullError` at once when the pool is full. |
| `submit_waiting(wait_seconds, run, ...)` | Wait up to `wait_seconds` (non-negative and finite) for a slot, then raise `PoolFullError`. |
| `submit_if_running(run, ...)` | Queue the job only while the threads are running, and return `None` after `shutdown()`. For a job that queues its own continuation, so the chain ends at shutdown. |
| `has_capacity()` / `require_capacity()` | Advisory checks. Another thread may take the slot before you submit. |
| `shutdown(*, wait=False)` | Stop taking jobs on the current threads, cancel the queued ones, which free their slots at once, and release the threads. With `wait=True`, wait for the jobs still running, including those on threads an earlier shutdown released. |

- **Threads start on the first job**, and a submit after `shutdown()` starts them
  again. `submit_if_running` does not, so a chain ends at shutdown instead of
  starting threads the interpreter would wait for at exit; it also returns `None`
  when a shutdown lands while it prepares the job, even if new threads have
  started since, and for a job running on threads a shutdown released, which
  cannot continue on the new ones.
- **`workers` holds across a restart.** A job still running on threads a
  shutdown released counts against it. The pool keeps its own queue and hands a
  job to a thread only when a worker is free, so a job that waits is on no
  thread, and a later `shutdown()` cancels it.
- **Each job runs under a copy of the submitter's `contextvars` context**, so a
  correlation id or request id still reaches its logs. `prepare_context` runs
  inside that copy, on the submitting thread, before the job is queued. Clear
  there what belongs to the request and not to the job, such as the request an
  audit trail reads its actor from. The submitter's own context is untouched.
- **A slot is released when the job ends**, however it ended, before its future is settled, so a done callback may submit the next job; or when it leaves
  the queue unrun. `shutdown()` frees the slots of the jobs it cancels at once.
  A job its submitter cancelled while queued keeps its slot until the pool
  reaches it and skips it, so the queue never holds more than `max_pending`
  jobs. A cancelled job's callbacks run outside the pool's locks, so one may
  call back into the pool. An exception that escapes a job is logged at ERROR
  with the pool's and the job's name, so nobody has to read the future.
- `PoolFullError` is a `RuntimeError`. Map it to your own "service unavailable"
  answer.
- `workers` must be at least 1 and `max_pending` at least `workers`; anything
  else raises `ValueError`.

The pool is in-process and does not survive a restart: a queued job is lost
with the process. Work that must not be lost belongs in a durable job.
