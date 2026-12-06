"""A bounded in-process thread pool, for background work that has no durable worker to run it.

Without durable jobs, background work runs on threads of the host's process. An unbounded queue lets a burst of
work, or a few long jobs, hold every thread while the queue behind them grows without limit. :class:`BoundedPool`
counts the jobs it holds, running and queued together, and refuses one past that bound with :class:`PoolFullError`,
so the caller can answer (an HTTP 503) or drop the job instead of queueing it indefinitely.

Stdlib only, and it imports nothing else from JASIL: a host uses it whatever backends it selects.
"""

import contextvars
import logging
import threading
from collections import deque
from collections.abc import Callable
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import dataclass, field
from typing import Any

__all__ = ["BoundedPool", "PoolFullError"]

logger = logging.getLogger(__name__)


class PoolFullError(RuntimeError):
    """A :class:`BoundedPool` already holds its limit of jobs; the job was not taken."""


class _NotRunningError(Exception):
    """The pool has no running threads and the job may not start them; the job was not taken."""


def _given_up() -> None:
    """Stand in for the body of a job the executor refused, so its queued wrapper keeps no payload alive."""


@dataclass(eq=False)
class _Job:
    """A job the pool holds: what to run, the future its submitter holds and its name for the log."""

    label: str
    call: Callable[[], Any]
    future: Future[Any] = field(default_factory=Future)
    abandoned: bool = False  # the executor refused it: it never runs, and ``call`` is dropped


class BoundedPool:
    """Thread pool that holds at most ``max_pending`` jobs, running and queued together.

    Each job runs under a copy of the submitter's ``contextvars`` context, so a request id or correlation id set by
    the submitter still reaches the job's logs. ``prepare_context`` runs inside that copy first, to clear what must
    not follow the job, such as the HTTP request a host's audit trail reads its actor from. The threads start on
    the first job, and :meth:`shutdown` lets a later job start them again.

    The pool keeps its own queue and hands a job to a thread only when fewer than ``workers`` jobs run, so a job
    that waits is never on a thread and :meth:`shutdown` cancels it whatever generation of threads is running.

    Attributes:
        name: Names the pool's threads and its log lines.
    """

    def __init__(
        self,
        name: str,
        *,
        workers: int,
        max_pending: int,
        prepare_context: Callable[[], object] | None = None,
    ) -> None:
        """Create a pool; no thread starts until the first job.

        Args:
            name: Thread name prefix, and the pool's label in log lines and in :class:`PoolFullError`.
            workers: Jobs that run at the same time; at least 1.
            max_pending: Jobs held at once, running and queued; at least ``workers``.
            prepare_context: Called with no arguments inside each job's copy of the submitter's context, on the
                submitting thread, before the job is queued. What it sets or clears affects that job alone.

        Raises:
            ValueError: When ``workers`` is below 1 or ``max_pending`` below ``workers``.
        """
        if workers < 1:
            raise ValueError(f"workers must be at least 1, not {workers}")
        if max_pending < workers:
            raise ValueError(f"max_pending ({max_pending}) must be at least workers ({workers})")
        self.name = name
        self._workers = workers
        self._max_pending = max_pending
        self._prepare_context = prepare_context
        # Everything below is guarded by ``_changed``.
        self._pending = 0
        self._queue: deque[_Job] = deque()
        self._active = 0
        self._executor: ThreadPoolExecutor | None = None
        # The executor whose thread is running a job, for ``submit_if_running`` to tell whose chain it continues.
        self._local = threading.local()
        # Running jobs per executor, and the shut-down executors that still have one, for a waited shutdown to join.
        self._busy: dict[ThreadPoolExecutor, int] = {}
        self._released: set[ThreadPoolExecutor] = set()
        self._changed = threading.Condition()

    def has_capacity(self) -> bool:
        """Report whether a job would be accepted now.

        Advisory: another thread may take the slot before the caller submits.

        Returns:
            True when fewer than ``max_pending`` jobs are held.
        """
        with self._changed:
            return self._pending < self._max_pending

    def require_capacity(self) -> None:
        """Refuse up front when the pool holds its limit, so a caller can answer before it commits to a job.

        Advisory, like :meth:`has_capacity`; :meth:`submit` is the check that holds.

        Raises:
            PoolFullError: When the pool holds ``max_pending`` jobs.
        """
        if not self.has_capacity():
            raise self._full()

    def submit[**P, R](self, run: Callable[P, R], /, *args: P.args, **kwargs: P.kwargs) -> Future[R]:
        """Run a job on the pool, or refuse it at once when the pool holds its limit.

        Args:
            run: The job body.
            *args: Arguments for the job body.
            **kwargs: Keyword arguments for the job body.

        Returns:
            The job's future. A failure is logged when the job ends, so nobody has to read it.

        Raises:
            PoolFullError: When the pool holds ``max_pending`` jobs.
        """
        return self.submit_waiting(0, run, *args, **kwargs)

    def submit_waiting[**P, R](
        self, wait_seconds: float, run: Callable[P, R], /, *args: P.args, **kwargs: P.kwargs
    ) -> Future[R]:
        """Run a job on the pool, waiting for a slot when the pool holds its limit.

        Args:
            wait_seconds: How long to wait for a slot when the pool is full; ``0`` refuses at once.
            run: The job body.
            *args: Arguments for the job body.
            **kwargs: Keyword arguments for the job body.

        Returns:
            The job's future. A failure is logged when the job ends, so nobody has to read it.

        Raises:
            PoolFullError: When the pool still holds ``max_pending`` jobs after the wait.
            ValueError: When ``wait_seconds`` is not a non-negative, finite number.
        """
        # Written so that NaN, for which every comparison is false, is refused too.
        if not 0 <= wait_seconds < float("inf"):
            raise ValueError(f"wait_seconds must be a non-negative, finite number of seconds, not {wait_seconds!r}")
        return self._hand_over(wait_seconds, True, run, *args, **kwargs)

    def submit_if_running[**P, R](self, run: Callable[P, R], /, *args: P.args, **kwargs: P.kwargs) -> Future[R] | None:
        """Run a job on the pool's running threads, without starting them again after :meth:`shutdown`.

        For a job that queues its own continuation: once the pool is shut down the chain ends, instead of starting
        threads the interpreter would wait for at exit. A shutdown that lands while the job is prepared ends it
        too, even if a later submit has started new threads since, and a job running on threads a shutdown released
        cannot continue on the new ones.

        Args:
            run: The job body.
            *args: Arguments for the job body.
            **kwargs: Keyword arguments for the job body.

        Returns:
            The job's future, or ``None`` when the pool has no running threads and the job was not taken.

        Raises:
            PoolFullError: When the pool is running and holds ``max_pending`` jobs.
        """
        try:
            return self._hand_over(0, False, run, *args, **kwargs)
        except _NotRunningError:
            return None

    def shutdown(self, *, wait: bool = False) -> None:
        """Stop accepting jobs on the current threads, cancel the queued ones and release the threads.

        A later submit starts new threads; :meth:`submit_if_running` does not. Jobs still running on released
        threads count against ``workers`` until they end, and a job queued behind them runs once they do.

        Args:
            wait: Whether to wait for the jobs still running, those on threads an earlier shutdown released included.
        """
        with self._changed:
            executor, self._executor = self._executor, None
            if executor is not None and self._busy.get(executor):
                self._released.add(executor)
            cancelled = list(self._queue)
            self._queue.clear()
            self._pending -= len(cancelled)
            self._changed.notify_all()
            joinable = set(self._released)
            if executor is not None:
                joinable.add(executor)
        # Outside the lock: cancelling runs the submitter's callbacks, and one may call back into the pool.
        for job in cancelled:
            job.future.cancel()
            job.future.set_running_or_notify_cancel()  # wakes whoever waits on the future
        for stopped in joinable:
            stopped.shutdown(wait=wait)

    def _full(self) -> PoolFullError:
        """Build the error for a pool that holds its limit."""
        return PoolFullError(f"Too many {self.name} jobs in progress; try again shortly")

    def _hand_over[**P, R](
        self, wait_seconds: float, start: bool, run: Callable[P, R], /, *args: P.args, **kwargs: P.kwargs
    ) -> Future[R]:
        """Take a slot and queue a job on it, under a prepared copy of the submitter's context.

        The slot is taken and the job queued under the pool's lock, so a :meth:`shutdown` lands before or after the
        whole hand-over, never between the slot and the queue. A job the executor accepted and then failed on (it
        could not start a thread) is given up: it holds no slot and its body never runs.

        The slot is given back when the job ends, before its future is settled, or when it leaves the queue unrun:
        cancelled by :meth:`shutdown`, or by its submitter and then skipped, so what the queue holds stays within
        ``max_pending``.

        Args:
            wait_seconds: How long to wait for a slot when the pool is full; ``0`` refuses at once.
            start: Whether to start the threads when none run.
            run: The job body.
            *args: Arguments for the job body.
            **kwargs: Keyword arguments for the job body.

        Returns:
            The job's future.

        Raises:
            PoolFullError: When the pool still holds ``max_pending`` jobs after the wait.
            _NotRunningError: When no threads run and ``start`` is false; the job was not taken.
        """
        name = getattr(run, "__name__", None)
        label = name if name is not None else repr(run)
        owner: ThreadPoolExecutor | None = None
        if not start:
            # The threads this continuation belongs to: those of the job that submits it, else the current ones.
            # Checked before the caller's hook runs, and again at the hand-over.
            with self._changed:
                owner = getattr(self._local, "executor", None) or self._executor
                if owner is None or owner is not self._executor:
                    raise _NotRunningError
        context = contextvars.copy_context()
        if self._prepare_context is not None:
            context.run(self._prepare_context)
        job = _Job(label, lambda: context.run(run, *args, **kwargs))
        with self._changed:
            # Before the capacity check: a stopped pool declines a continuation whether or not it is full.
            if not start and owner is not self._executor:
                raise _NotRunningError
            # Waited for only when asked to: ``wait_for`` releases the lock even with no time to wait, and a
            # shutdown let in then could leave a continuation to start new threads.
            if self._pending >= self._max_pending and not (
                wait_seconds and self._changed.wait_for(lambda: self._pending < self._max_pending, wait_seconds)
            ):
                raise self._full()
            if self._executor is None:
                self._executor = ThreadPoolExecutor(max_workers=self._workers, thread_name_prefix=self.name)
            self._queue.append(job)
            self._pending += 1
            failed = self._dispatch()
        self._refuse([refusal for refusal in failed if refusal[0] is not job])
        for refused, error in failed:
            if refused is job:
                raise error
        return job.future

    def _dispatch(self) -> list[tuple[_Job, BaseException]]:
        """Hand queued jobs to the current threads while fewer than ``workers`` run; the caller holds the lock.

        Returns:
            The jobs the executor could not take, each with what interrupted or refused it, already out of the
            pool's books and holding no payload. Their futures are for the caller to settle once it has left the
            lock; after an interrupt (not an ``Exception``) no further job is handed over.
        """
        failed: list[tuple[_Job, BaseException]] = []
        while self._queue and self._active < self._workers and self._executor is not None:
            job, executor = self._queue.popleft(), self._executor
            self._active += 1
            self._busy[executor] = self._busy.get(executor, 0) + 1
            try:
                executor.submit(self._run, executor, job)
            except BaseException as error:  # no thread could start, or an interrupt; the executor may have queued it
                job.abandoned = True
                job.call = _given_up  # the executor's queue may keep the wrapper, and with it the job, indefinitely
                self._ended(executor)
                failed.append((job, error))
                if not isinstance(error, Exception):
                    break
        return failed

    def _ended(self, executor: ThreadPoolExecutor) -> None:
        """Take a finished or refused job off the books and wake a submitter waiting for a slot; lock held."""
        self._active -= 1
        self._pending -= 1
        self._busy[executor] -= 1
        if not self._busy[executor]:
            del self._busy[executor]
            self._released.discard(executor)
        self._changed.notify()

    def _run(self, executor: ThreadPoolExecutor, job: _Job) -> None:
        """Run one job on a pool thread, give its slot back, settle its future and start the next queued job.

        The slot goes back before the future is settled, so a done callback of the job finds it free.

        Args:
            executor: The executor whose thread runs the job.
            job: The job; skipped when it was given up, cancelled by its submitter, or not started before a
                :meth:`shutdown` released the threads.
        """
        with self._changed:
            if job.abandoned:
                return
            stale = executor is not self._executor
            # Under the lock, so a shutdown either finds the job running or cancels it: never both, never neither.
            running = not stale and job.future.set_running_or_notify_cancel()
        if stale:  # a shutdown released these threads before the job started: it is cancelled like a queued one
            job.future.cancel()
            job.future.set_running_or_notify_cancel()  # wakes whoever waits on the future
        result: object = None
        error: BaseException | None = None
        if running:
            self._local.executor = executor
            try:
                result = job.call()
            except BaseException as raised:  # the job's outcome, handed to its future as the executor would
                error = raised
            finally:
                self._local.executor = None
        with self._changed:
            self._ended(executor)
            failed = self._dispatch()
        try:
            if error is not None:
                job.future.set_exception(error)
                logger.error("Job %s of pool %s failed", job.label, self.name, exc_info=error)
            elif running:
                job.future.set_result(result)
        finally:
            self._refuse(failed)

    def _refuse(self, failed: list[tuple[_Job, BaseException]]) -> None:
        """Fail the futures of jobs the executor could not take, then log them; a cancelled future is only closed.

        Every future is settled before anything is logged, so a logging failure leaves none pending.

        Args:
            failed: The refused jobs, each with what refused it, already out of the pool's books.
        """
        refused = []
        for job, error in failed:
            if job.future.set_running_or_notify_cancel():  # False for a future its submitter cancelled
                job.future.set_exception(error)
                refused.append((job, error))
        for job, error in refused:
            logger.error("Job %s of pool %s was refused by its threads", job.label, self.name, exc_info=error)
