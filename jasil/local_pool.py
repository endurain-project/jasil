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
        # Re-entrant (an RLock): submit_if_running takes a slot while it holds the condition.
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
        return self._hand_over(self._take_slot(wait_seconds), run, *args, **kwargs)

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
        with self._changed:
            if self._executor is None:
                return None
            executor = self._take_slot(0)
        return self._hand_over(executor, run, *args, **kwargs)

    def shutdown(self, *, wait: bool = False) -> None:
        """Stop accepting jobs on the current threads, cancel the queued ones and release the threads.

        A later submit starts new threads; :meth:`submit_if_running` does not.

        Args:
            wait: Whether to wait for the jobs still running.
        """
        with self._changed:
            executor, self._executor = self._executor, None
        if executor is not None:
            executor.shutdown(wait=wait, cancel_futures=True)

    def _full(self) -> PoolFullError:
        """Build the error for a pool that holds its limit."""
        return PoolFullError(f"Too many {self.name} jobs in progress; try again shortly")

    def _take_slot(self, wait_seconds: float) -> ThreadPoolExecutor:
        """Take a slot for a job, starting the threads when none run.

        Args:
            wait_seconds: How long to wait for a slot when the pool is full; ``0`` refuses at once.

        Returns:
            The executor the job is to run on.

        Raises:
            PoolFullError: When the pool still holds ``max_pending`` jobs after the wait.
        """
        with self._changed:
            if not self._changed.wait_for(lambda: self._pending < self._max_pending, timeout=wait_seconds):
                raise self._full()
            self._pending += 1
            executor = self._executor
            if executor is None:
                executor = self._executor = ThreadPoolExecutor(max_workers=self._workers, thread_name_prefix=self.name)
            return executor

    def _hand_over[**P, R](
        self, executor: ThreadPoolExecutor, run: Callable[P, R], /, *args: P.args, **kwargs: P.kwargs
    ) -> Future[R]:
        """Queue a job that holds a slot on ``executor``, under a prepared copy of the submitter's context.

        The slot is given back if the job never reaches the executor: ``prepare_context`` raised, or the executor
        refused it.

        Returns:
            The job's future.
        """
        try:
            context = contextvars.copy_context()
            if self._prepare_context is not None:
                context.run(self._prepare_context)

            def job() -> R:
                return context.run(run, *args, **kwargs)

            future = executor.submit(job)
        except BaseException:
            self._release()
            raise
        future.add_done_callback(functools.partial(self._finished, getattr(run, "__name__", repr(run))))
        return future

    def _release(self) -> None:
        """Give a slot back and wake a submitter waiting for one."""
        with self._changed:
            self._pending -= 1
            self._changed.notify()

    def _finished(self, job: str, future: Future[object]) -> None:
        """Give the job's slot back and log an exception that escaped it.

        Args:
            job: The job body's name, for the log line.
            future: The finished job.
        """
        self._release()
        if future.cancelled():
            return
        error = future.exception()
        if error is not None:
            logger.error("Job %s of pool %s failed", job, self.name, exc_info=error)
