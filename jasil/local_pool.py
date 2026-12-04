"""A bounded in-process thread pool, for background work that has no durable worker to run it.

Without durable jobs, background work runs on threads of the host's process. An unbounded queue lets a burst of
work, or a few long jobs, hold every thread while the queue behind them grows without limit. :class:`BoundedPool`
counts the jobs it holds, running and queued together, and refuses one past that bound with :class:`PoolFullError`,
so the caller can answer (an HTTP 503) or drop the job instead of queueing it indefinitely.

Stdlib only, and it imports nothing else from JASIL: a host uses it whatever backends it selects.
"""

import contextvars
import functools
import logging
import threading
from collections.abc import Callable
from concurrent.futures import Future, ThreadPoolExecutor

__all__ = ["BoundedPool", "PoolFullError"]

logger = logging.getLogger(__name__)


class PoolFullError(RuntimeError):
    """A :class:`BoundedPool` already holds its limit of jobs; the job was not taken."""


class _NotRunningError(Exception):
    """The pool has no running threads and the job may not start them; the job was not taken."""


class BoundedPool:
    """Thread pool that holds at most ``max_pending`` jobs, running and queued together.

    Each job runs under a copy of the submitter's ``contextvars`` context, so a request id or correlation id set by
    the submitter still reaches the job's logs. ``prepare_context`` runs inside that copy first, to clear what must
    not follow the job, such as the HTTP request a host's audit trail reads its actor from. The threads start on
    the first job, and :meth:`shutdown` lets a later job start them again.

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
        self._pending = 0
        self._executor: ThreadPoolExecutor | None = None
        # Executors a shutdown released whose threads may still run a job, for a later waited shutdown to join.
        self._released: list[ThreadPoolExecutor] = []
        # Holds ``workers`` across executors, so jobs on released threads and on new ones never exceed it together.
        self._running = threading.BoundedSemaphore(workers)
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
        """
        return self._hand_over(wait_seconds, True, run, *args, **kwargs)

    def submit_if_running[**P, R](self, run: Callable[P, R], /, *args: P.args, **kwargs: P.kwargs) -> Future[R] | None:
        """Run a job on the pool's running threads, without starting them again after :meth:`shutdown`.

        For a job that queues its own continuation: once the pool is shut down the chain ends, instead of starting
        threads the interpreter would wait for at exit.

        Args:
            run: The job body.
            *args: Arguments for the job body.
            **kwargs: Keyword arguments for the job body.

        Returns:
            The job's future, or ``None`` when the pool has no running threads and the job was not taken.

        Raises:
            PoolFullError: When the pool holds ``max_pending`` jobs.
        """
        try:
            return self._hand_over(0, False, run, *args, **kwargs)
        except _NotRunningError:
            return None

    def shutdown(self, *, wait: bool = False) -> None:
        """Stop accepting jobs on the current threads, cancel the queued ones and release the threads.

        A later submit starts new threads; :meth:`submit_if_running` does not. Jobs still running on released
        threads count against ``workers`` until they end.

        Args:
            wait: Whether to wait for the jobs still running, those on threads an earlier shutdown released included.
        """
        with self._changed:
            if self._executor is not None:
                self._released.append(self._executor)
                self._executor = None
            released = list(self._released)
        for executor in released:
            executor.shutdown(wait=wait, cancel_futures=True)
        if wait:
            with self._changed:
                self._released = [executor for executor in self._released if executor not in released]

    def _full(self) -> PoolFullError:
        """Build the error for a pool that holds its limit."""
        return PoolFullError(f"Too many {self.name} jobs in progress; try again shortly")

    def _hand_over[**P, R](
        self, wait_seconds: float, start: bool, run: Callable[P, R], /, *args: P.args, **kwargs: P.kwargs
    ) -> Future[R]:
        """Take a slot and queue a job on it, under a prepared copy of the submitter's context.

        The slot is taken and the job queued under the pool's lock, so a :meth:`shutdown` lands before or after the
        whole hand-over, never between the slot and the queue. A job the executor queued and then failed on (it
        could not start a thread) is given up: it holds no slot and its body never runs.

        The caller gets the pool's own future, not the executor's, and the slot is given back when the job leaves
        the executor's queue: run, skipped because its future was cancelled, or cancelled by :meth:`shutdown`. A job
        cancelled while queued keeps its slot until then, so what the queue holds stays within ``max_pending``.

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
        label = getattr(run, "__name__", repr(run))
        context = contextvars.copy_context()
        if self._prepare_context is not None:
            context.run(self._prepare_context)
        future: Future[R] = Future()
        handed_over = False

        def job() -> None:
            # The submitter holds the lock until it knows whether the hand-over succeeded.
            with self._changed:
                if not handed_over:
                    return
            with self._running:
                if not future.set_running_or_notify_cancel():
                    return
                try:
                    result = context.run(run, *args, **kwargs)
                except BaseException as error:  # the job's outcome, handed to its future as the executor would
                    future.set_exception(error)
                else:
                    future.set_result(result)

        with self._changed:
            if not self._changed.wait_for(lambda: self._pending < self._max_pending, timeout=wait_seconds):
                raise self._full()
            executor = self._executor
            if executor is None:
                if not start:
                    raise _NotRunningError
                executor = self._executor = ThreadPoolExecutor(max_workers=self._workers, thread_name_prefix=self.name)
            queued = executor.submit(job)
            self._pending += 1
            handed_over = True
        queued.add_done_callback(functools.partial(self._finished, label, future))
        return future

    def _release(self) -> None:
        """Give a slot back and wake a submitter waiting for one."""
        with self._changed:
            self._pending -= 1
            self._changed.notify()

    def _finished[T](self, job: str, future: Future[T], queued: Future[None]) -> None:
        """Give back the slot of a job that left the executor's queue, and log an exception that escaped it.

        Args:
            job: The job body's name, for the log line.
            future: The job's future, as its submitter holds it.
            queued: The executor's future for the job: done once the job left the queue.
        """
        self._release()
        if queued.cancelled():  # shutdown cancelled it before it ran
            future.cancel()
        if future.cancelled():
            return
        error = future.exception()
        if error is not None:
            logger.error("Job %s of pool %s failed", job, self.name, exc_info=error)
