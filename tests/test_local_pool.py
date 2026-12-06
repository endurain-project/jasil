"""The bounded local thread pool: its bound, its lazy threads, the submitter's context and a failed job's log."""

import concurrent.futures
import contextvars
import logging
import math
import threading

import pytest

import jasil.local_pool as local_pool
from jasil.local_pool import BoundedPool, PoolFullError

_request: contextvars.ContextVar[str | None] = contextvars.ContextVar("request", default=None)
_request_id: contextvars.ContextVar[str | None] = contextvars.ContextVar("request_id", default=None)


@pytest.fixture
def pool():
    pool = BoundedPool("test-pool", workers=1, max_pending=2)
    yield pool
    pool.shutdown(wait=True)


class _Blocker:
    """A job that holds its thread until released."""

    def __init__(self) -> None:
        self.started = threading.Event()
        self.release = threading.Event()

    def __call__(self) -> None:
        self.started.set()
        self.release.wait(timeout=30)


def _fill(pool: BoundedPool) -> _Blocker:
    """Hold the one thread with a blocker and the one queue slot with a no-op job."""
    blocker = _Blocker()
    pool.submit(blocker)
    blocker.started.wait(timeout=30)
    pool.submit(lambda: None)
    return blocker


class TestTheBound:
    def test_runs_a_job_and_returns_its_result(self, pool):
        assert pool.submit(lambda value: value * 2, 21).result(timeout=30) == 42

    def test_passes_keyword_arguments_to_the_job(self, pool):
        assert pool.submit(lambda *, value: value, value="kw").result(timeout=30) == "kw"

    def test_refuses_a_job_past_the_bound_and_takes_one_again_when_a_job_finishes(self, pool):
        blocker = _fill(pool)

        assert not pool.has_capacity()
        with pytest.raises(PoolFullError, match="test-pool"):
            pool.submit(lambda: None)

        blocker.release.set()
        assert pool.submit_waiting(30, lambda: "ok").result(timeout=30) == "ok"

    def test_the_error_is_a_runtime_error(self):
        assert issubclass(PoolFullError, RuntimeError)

    def test_require_capacity_refuses_a_full_pool_without_taking_a_slot(self, pool):
        blocker = _Blocker()
        pool.submit(blocker)
        blocker.started.wait(timeout=30)
        pool.require_capacity()
        pool.submit(lambda: None)

        with pytest.raises(PoolFullError):
            pool.require_capacity()
        blocker.release.set()

    def test_waits_for_a_slot_when_asked_to(self, pool):
        blocker = _fill(pool)
        result: dict[str, object] = {}
        waiter = threading.Thread(target=lambda: result.update(job=pool.submit_waiting(30, lambda: "late")))
        waiter.start()

        blocker.release.set()
        waiter.join(timeout=30)

        assert result["job"].result(timeout=30) == "late"

    def test_a_wait_that_ends_with_the_pool_still_full_is_refused(self, pool, monkeypatch):
        blocker = _fill(pool)
        waited: list[float | None] = []

        def wait_for(predicate, timeout=None):
            assert not predicate()  # the pool is full, so the wait is for a slot that is not there
            waited.append(timeout)
            return False

        monkeypatch.setattr(pool._changed, "wait_for", wait_for)

        with pytest.raises(PoolFullError):
            pool.submit_waiting(7.5, lambda: None)
        assert waited == [7.5]
        assert pool._pending == 2
        blocker.release.set()

    def test_a_failing_job_frees_its_slot(self, pool):
        def boom() -> None:
            raise RuntimeError("nope")

        with pytest.raises(RuntimeError):
            pool.submit(boom).result(timeout=30)

        assert pool.submit(lambda: 1).result(timeout=30) == 1
        assert pool.has_capacity()

    def test_a_job_the_executor_refuses_frees_its_slot(self, pool, monkeypatch):
        pool.submit(lambda: None).result(timeout=30)
        _wait_until_idle(pool)
        monkeypatch.setattr(pool._executor, "submit", _refuse)

        with pytest.raises(RuntimeError, match="refused"):
            pool.submit(lambda: None)

        assert pool._pending == 0

    def test_a_job_queued_by_a_submit_that_then_failed_never_runs(self, pool, monkeypatch):
        """The executor can queue the job and then fail to start a thread for it: the job is refused, not run."""
        pool.submit(lambda: None).result(timeout=30)
        _wait_until_idle(pool)
        executor = pool._executor
        submit = executor.submit

        def queue_then_fail(*job):
            submit(*job)
            raise RuntimeError("can't start new thread")

        ran = threading.Event()
        monkeypatch.setattr(executor, "submit", queue_then_fail)
        with pytest.raises(RuntimeError, match="new thread"):
            pool.submit(ran.set)
        monkeypatch.setattr(executor, "submit", submit)

        # One worker runs the queue in order, so the refused job has been dequeued once this one ran.
        pool.submit(lambda: None).result(timeout=30)
        _wait_until_idle(pool)
        assert not ran.is_set()

    def test_a_job_whose_name_cannot_be_read_is_refused_before_it_is_queued(self, pool):
        class Unnamed:
            def __call__(self) -> None:
                raise AssertionError("must not run")

            def __repr__(self) -> str:
                raise LookupError("no repr")

        with pytest.raises(LookupError):
            pool.submit(Unnamed())

        assert pool._pending == 0

    @pytest.mark.parametrize(
        ("workers", "max_pending"),
        [pytest.param(0, 1, id="no-workers"), pytest.param(2, 1, id="bound-below-workers")],
    )
    def test_a_bound_it_cannot_honour_is_refused(self, workers, max_pending):
        with pytest.raises(ValueError, match=r"workers|max_pending"):
            BoundedPool("bad", workers=workers, max_pending=max_pending)


def _refuse(*_args, **_kwargs):
    raise RuntimeError("refused")


def _wait_until_idle(pool: BoundedPool) -> None:
    """Wait until every job's slot is back and its thread has settled the outcome."""
    with pool._changed:
        assert pool._changed.wait_for(lambda: pool._pending == 0, timeout=30)


class TestTheThreads:
    def test_no_thread_starts_before_the_first_job(self):
        pool = BoundedPool("lazy", workers=1, max_pending=1)

        assert pool._executor is None

    def test_starts_again_after_a_shutdown(self, pool):
        pool.submit(lambda: None).result(timeout=30)
        pool.shutdown(wait=True)

        assert pool.submit(lambda: "restarted").result(timeout=30) == "restarted"

    def test_shutdown_cancels_queued_jobs_and_frees_their_slots(self, pool):
        blocker = _Blocker()
        pool.submit(blocker)
        blocker.started.wait(timeout=30)
        queued = pool.submit(lambda: None)

        pool.shutdown()
        blocker.release.set()

        assert queued.cancelled()
        assert pool.has_capacity()

    def test_a_cancelled_job_holds_its_slot_until_it_leaves_the_queue(self, pool):
        blocker, ran = _Blocker(), threading.Event()
        pool.submit(blocker)
        blocker.started.wait(timeout=30)
        queued = pool.submit(ran.set)

        assert queued.cancel()
        assert not pool.has_capacity()

        blocker.release.set()
        _wait_until_idle(pool)
        assert not ran.is_set()

    def test_shutting_down_a_pool_that_never_ran_is_a_no_op(self):
        BoundedPool("idle", workers=1, max_pending=1).shutdown()

    def test_submit_if_running_runs_a_follow_up_on_the_running_threads(self, pool):
        follow_up = pool.submit(lambda: pool.submit_if_running(lambda: "follow-up")).result(timeout=30)

        assert follow_up is not None
        assert follow_up.result(timeout=30) == "follow-up"

    def test_submit_if_running_neither_runs_nor_starts_the_threads_after_a_shutdown(self, pool):
        pool.submit(lambda: None).result(timeout=30)
        pool.shutdown(wait=True)

        assert pool.submit_if_running(lambda: "late") is None
        assert pool.has_capacity()
        assert pool._executor is None

    def test_submit_if_running_declines_when_a_shutdown_lands_while_it_prepares_the_job(self, pool):
        pool.submit(lambda: None).result(timeout=30)
        _wait_until_idle(pool)
        pool._prepare_context = lambda: pool.shutdown(wait=True)

        assert pool.submit_if_running(lambda: "late") is None
        assert pool._pending == 0

    def test_the_worker_limit_holds_across_a_restart(self, pool):
        blocker = _Blocker()
        pool.submit(blocker)
        blocker.started.wait(timeout=30)
        pool.shutdown()
        replacement = pool.submit(lambda: "done")

        # The old job still owns the only worker, so the replacement waits in the pool's queue, on no thread.
        assert len(pool._queue) == 1
        assert not replacement.running()
        blocker.release.set()

        assert replacement.result(timeout=30) == "done"

    def test_a_shutdown_cancels_a_job_that_waited_for_a_worker_across_a_restart(self, pool):
        blocker = _Blocker()
        pool.submit(blocker)
        blocker.started.wait(timeout=30)
        pool.shutdown()
        waiting = pool.submit(lambda: "never")

        pool.shutdown()
        blocker.release.set()

        assert waiting.cancelled()

    def test_a_shutdown_wakes_whoever_waits_on_a_cancelled_job(self, pool):
        blocker = _Blocker()
        pool.submit(blocker)
        blocker.started.wait(timeout=30)
        queued = pool.submit(lambda: None)

        pool.shutdown()
        done, not_done = concurrent.futures.wait([queued], timeout=30)

        assert done == {queued} and not not_done
        blocker.release.set()

    def test_a_callback_of_a_cancelled_job_may_shut_the_pool_down(self, pool):
        blocker = _Blocker()
        pool.submit(blocker)
        blocker.started.wait(timeout=30)
        queued = pool.submit(lambda: None)
        queued.add_done_callback(lambda _: pool.shutdown())

        shutdown = threading.Thread(target=pool.shutdown)
        shutdown.start()
        shutdown.join(timeout=30)

        assert not shutdown.is_alive()
        blocker.release.set()

    def test_a_continuation_prepared_before_a_shutdown_is_not_taken_by_a_later_executor(self, pool):
        pool.submit(lambda: None).result(timeout=30)
        _wait_until_idle(pool)

        def stop_then_restart() -> None:
            pool._prepare_context = None
            pool.shutdown(wait=True)
            pool.submit(lambda: None).result(timeout=30)

        pool._prepare_context = stop_then_restart

        assert pool.submit_if_running(lambda: "late") is None

    def test_a_job_handed_to_threads_that_a_shutdown_released_before_it_started_is_cancelled(self, pool, monkeypatch):
        pool.submit(lambda: None).result(timeout=30)
        _wait_until_idle(pool)
        handed: list[tuple] = []
        monkeypatch.setattr(pool._executor, "submit", lambda *call: handed.append(call))
        ran = threading.Event()
        job = pool.submit(ran.set)

        pool.shutdown()
        function, *arguments = handed[0]
        function(*arguments)

        assert job.cancelled() and not ran.is_set()
        assert pool._pending == 0

    def test_a_refused_job_whose_submitter_cancelled_it_is_closed_and_wakes_its_waiters(self, pool, monkeypatch):
        pool.submit(lambda: None).result(timeout=30)
        _wait_until_idle(pool)
        executor, real, handed = pool._executor, pool._executor.submit, []

        def hand_over_once_then_refuse(*call):
            if handed:
                raise RuntimeError("refused")
            handed.append(real(*call))
            return handed[0]

        monkeypatch.setattr(executor, "submit", hand_over_once_then_refuse)
        blocker = _Blocker()
        pool.submit(blocker)
        blocker.started.wait(timeout=30)
        cancelled = pool.submit(lambda: None)
        assert cancelled.cancel()

        blocker.release.set()
        # The executor's future for the blocker's thread covers the refusal it settles at its end.
        assert handed[0].result(timeout=30) is None
        done, not_done = concurrent.futures.wait([cancelled], timeout=30)

        assert done == {cancelled} and not not_done

    def test_a_refused_job_is_failed_and_logged(self, pool, monkeypatch, caplog):
        pool.submit(lambda: None).result(timeout=30)
        _wait_until_idle(pool)
        executor, real, handed = pool._executor, pool._executor.submit, []

        def hand_over_once_then_refuse(*call):
            if handed:
                raise RuntimeError("refused")
            handed.append(real(*call))
            return handed[0]

        monkeypatch.setattr(executor, "submit", hand_over_once_then_refuse)
        blocker = _Blocker()
        pool.submit(blocker)
        blocker.started.wait(timeout=30)
        queued = pool.submit(lambda: None)

        with caplog.at_level(logging.ERROR, logger=local_pool.__name__):
            blocker.release.set()
            # The executor's future for the blocker's thread covers the refusal it settles and logs at its end.
            assert handed[0].result(timeout=30) is None

        with pytest.raises(RuntimeError, match="refused"):
            queued.result(timeout=30)
        assert "refused by its threads" in caplog.text

    def test_submit_if_running_declines_a_stopped_pool_before_calling_the_hook(self):
        def broken() -> None:
            raise LookupError("hook failed")

        pool = BoundedPool("hook", workers=1, max_pending=1, prepare_context=broken)

        assert pool.submit_if_running(lambda: None) is None

    def test_a_job_on_released_threads_cannot_continue_on_the_restarted_pool(self, pool):
        blocker, outcome = _Blocker(), []

        def first() -> None:
            blocker()
            try:
                outcome.append(pool.submit_if_running(lambda: None))
            except PoolFullError as error:
                outcome.append(error)

        pool.submit(first)
        blocker.started.wait(timeout=30)
        pool.shutdown()
        restarted = pool.submit(lambda: "b")
        blocker.release.set()

        assert restarted.result(timeout=30) == "b"
        _wait_until_idle(pool)
        assert outcome == [None]

    def test_a_job_the_executor_refuses_keeps_no_payload_alive(self, pool, monkeypatch):
        pool.submit(lambda: None).result(timeout=30)
        _wait_until_idle(pool)
        handed = []

        def queue_then_fail(*call):
            handed.append(call)
            raise RuntimeError("can't start new thread")

        monkeypatch.setattr(pool._executor, "submit", queue_then_fail)
        payload = object()
        with pytest.raises(RuntimeError):
            pool.submit(lambda: payload)

        (_, _, job) = handed[0]
        assert job.call() is None

    def test_an_interrupted_hand_over_is_rolled_back(self, pool, monkeypatch):
        pool.submit(lambda: None).result(timeout=30)
        _wait_until_idle(pool)
        executor = pool._executor
        submit = executor.submit

        def interrupted(*_call):
            raise KeyboardInterrupt

        monkeypatch.setattr(executor, "submit", interrupted)
        with pytest.raises(KeyboardInterrupt):
            pool.submit(lambda: None)
        assert pool._pending == 0 and pool._active == 0

        monkeypatch.setattr(executor, "submit", submit)
        assert pool.submit(lambda: "again").result(timeout=30) == "again"

    def test_a_failing_log_handler_cannot_leave_a_job_pending_or_hold_its_slot(self, pool):
        class Raising(logging.Handler):
            def emit(self, record: logging.LogRecord) -> None:
                raise RuntimeError("handler failed")

        def boom() -> None:
            raise ValueError("job failed")

        handler = Raising()
        local_pool.logger.addHandler(handler)
        try:
            future = pool.submit(boom)
            with pytest.raises(ValueError):
                future.result(timeout=30)
            _wait_until_idle(pool)
        finally:
            local_pool.logger.removeHandler(handler)

        assert pool.has_capacity() and pool._active == 0

    def test_a_done_callback_finds_the_slot_of_its_own_job_free(self):
        pool = BoundedPool("test", workers=1, max_pending=1)
        outcome, called = [], threading.Event()

        def follow_up(_future) -> None:
            try:
                outcome.append(pool.submit(lambda: "next"))
            except PoolFullError as error:
                outcome.append(error)
            called.set()

        blocker = _Blocker()
        try:
            # Held until the callback is registered, so the callback runs on the job's thread as the job ends.
            pool.submit(blocker).add_done_callback(follow_up)
            blocker.started.wait(timeout=30)
            blocker.release.set()
            assert called.wait(timeout=30)
            assert isinstance(outcome[0], concurrent.futures.Future)
            assert outcome[0].result(timeout=30) == "next"
        finally:
            pool.shutdown(wait=True)

    def test_an_executor_whose_jobs_all_ended_is_not_kept(self, pool):
        pool.submit(lambda: None).result(timeout=30)
        _wait_until_idle(pool)
        pool.shutdown()
        blocker = _Blocker()
        pool.submit(blocker)
        blocker.started.wait(timeout=30)
        pool.shutdown()
        assert len(pool._released) == 1

        blocker.release.set()
        _wait_until_idle(pool)

        assert pool._released == set()

    def test_a_waited_shutdown_also_waits_for_threads_an_earlier_shutdown_released(self, pool, monkeypatch):
        blocker, threads = _Blocker(), []

        def job() -> None:
            threads.append(threading.current_thread())
            blocker()

        pool.submit(job)
        blocker.started.wait(timeout=30)
        released = pool._executor
        shutdown = released.shutdown

        def release_then_shut_down(*, wait: bool) -> None:
            if wait:
                blocker.release.set()
            shutdown(wait=wait)

        monkeypatch.setattr(released, "shutdown", release_then_shut_down)
        try:
            pool.shutdown()
            pool.shutdown(wait=True)

            assert not threads[0].is_alive()
        finally:
            blocker.release.set()

    def test_submit_if_running_declines_a_stopped_pool_even_when_it_is_full(self):
        pool = BoundedPool("test", workers=1, max_pending=1)
        declined: list[object] = []
        blocker = _Blocker()

        def job() -> None:
            blocker()
            declined.append(pool.submit_if_running(lambda: None))

        pool.submit(job)
        blocker.started.wait(timeout=30)
        pool.shutdown()
        blocker.release.set()
        pool.shutdown(wait=True)

        assert declined == [None]

    def test_a_callable_with_a_name_is_accepted_whatever_its_repr_does(self, pool):
        class Named:
            __name__ = "cleanup"

            def __call__(self) -> str:
                return "ran"

            def __repr__(self) -> str:
                raise LookupError("no repr")

        assert pool.submit(Named()).result(timeout=30) == "ran"

    def test_submit_if_running_refuses_a_full_pool(self, pool):
        blocker = _fill(pool)

        with pytest.raises(PoolFullError):
            pool.submit_if_running(lambda: None)
        blocker.release.set()

    def test_submit_if_running_on_a_full_pool_never_lets_a_shutdown_in_before_the_hand_over(self, pool, monkeypatch):
        """A shutdown let in while the continuation waits for a slot would free one, and the continuation would then
        start new threads. Any wait on the pool's condition stands in for that shutdown here."""
        blocker = _fill(pool)
        shut_down = threading.Thread(target=pool.shutdown)
        wait = pool._changed.wait

        def shut_down_while_released(timeout: float | None = None) -> bool:
            shut_down.start()  # takes the lock once ``wait`` releases it, and its notify ends the wait
            return wait(timeout=30)

        monkeypatch.setattr(pool._changed, "wait", shut_down_while_released)
        try:
            with pytest.raises(PoolFullError):
                pool.submit_if_running(lambda: None)
            assert not shut_down.is_alive() and shut_down.ident is None
        finally:
            blocker.release.set()
            if shut_down.ident is not None:
                shut_down.join(timeout=30)

    @pytest.mark.parametrize("wait_seconds", [-1, -0.5, math.nan, math.inf])
    def test_submit_waiting_refuses_a_wait_that_is_not_a_non_negative_finite_number(self, pool, wait_seconds):
        """``-1`` would wait for a slot indefinitely, and the others fail inside ``threading``."""
        with pytest.raises(ValueError, match="wait_seconds"):
            pool.submit_waiting(wait_seconds, lambda: None)


class TestTheSubmittersContext:
    def test_jobs_run_under_a_copy_of_the_submitters_context(self, pool):
        token = _request_id.set("req-1")
        try:
            assert pool.submit(_request_id.get).result(timeout=30) == "req-1"
        finally:
            _request_id.reset(token)

    def test_prepare_context_runs_in_the_jobs_copy_only(self):
        pool = BoundedPool("hook", workers=1, max_pending=1, prepare_context=lambda: _request.set(None))
        request, request_id = _request.set("user request"), _request_id.set("req-42")
        try:
            seen = pool.submit(lambda: (_request.get(), _request_id.get())).result(timeout=30)

            assert seen == (None, "req-42")
            assert _request.get() == "user request"
        finally:
            _request.reset(request)
            _request_id.reset(request_id)
            pool.shutdown(wait=True)

    def test_a_failing_prepare_context_refuses_the_job_and_frees_its_slot(self):
        def broken() -> None:
            raise LookupError("hook failed")

        pool = BoundedPool("hook", workers=1, max_pending=1, prepare_context=broken)

        with pytest.raises(LookupError):
            pool.submit(lambda: None)

        assert pool.has_capacity()


class TestAFailedJobIsLogged:
    def test_an_escaped_exception_is_logged_at_error_with_the_pool_and_job(self, pool, caplog):
        def import_activity() -> None:
            raise RuntimeError("parse failed")

        with caplog.at_level(logging.ERROR, logger=local_pool.__name__):
            future = pool.submit(import_activity)
            with pytest.raises(RuntimeError):
                future.result(timeout=30)
            pool.shutdown(wait=True)

        (record,) = caplog.records
        assert record.levelno == logging.ERROR
        assert "test-pool" in record.getMessage() and "import_activity" in record.getMessage()
        assert record.exc_info is not None and isinstance(record.exc_info[1], RuntimeError)

    def test_a_cancelled_job_is_not_logged(self, pool, caplog):
        blocker = _Blocker()
        pool.submit(blocker)
        blocker.started.wait(timeout=30)
        pool.submit(lambda: None)

        with caplog.at_level(logging.ERROR, logger=local_pool.__name__):
            pool.shutdown()
            blocker.release.set()
            pool.shutdown(wait=True)

        assert caplog.records == []
