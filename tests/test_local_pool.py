"""The bounded local thread pool: its bound, its lazy threads, the submitter's context and a failed job's log."""

import contextvars
import logging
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
        waited: list[float | None] = []

        def wait_for(_predicate, timeout=None):
            waited.append(timeout)
            return False

        monkeypatch.setattr(pool._changed, "wait_for", wait_for)

        with pytest.raises(PoolFullError):
            pool.submit_waiting(7.5, lambda: None)
        assert waited == [7.5]
        assert pool._pending == 0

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
        executor = pool._executor
        submit = executor.submit

        def queue_then_fail(job):
            submit(job)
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
    """Wait until every job's slot is back: a future reports done before its callbacks have run."""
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
        blocker, running = _Blocker(), threading.Event()

        def first() -> None:
            running.set()
            blocker()
            running.clear()

        pool.submit(first)
        blocker.started.wait(timeout=30)
        pool.shutdown()
        overlapped = pool.submit(running.is_set)
        blocker.release.set()

        assert overlapped.result(timeout=30) is False

    def test_a_waited_shutdown_also_waits_for_threads_an_earlier_shutdown_released(self, pool, monkeypatch):
        blocker, threads = _Blocker(), []

        def job() -> None:
            threads.append(threading.current_thread())
            blocker()

        pool.submit(job)
        blocker.started.wait(timeout=30)
        released = pool._executor
        shutdown = released.shutdown

        def release_then_shut_down(*, wait: bool, cancel_futures: bool) -> None:
            if wait:
                blocker.release.set()
            shutdown(wait=wait, cancel_futures=cancel_futures)

        monkeypatch.setattr(released, "shutdown", release_then_shut_down)
        try:
            pool.shutdown()
            pool.shutdown(wait=True)

            assert not threads[0].is_alive()
        finally:
            blocker.release.set()

    def test_submit_if_running_refuses_a_full_pool(self, pool):
        blocker = _fill(pool)

        with pytest.raises(PoolFullError):
            pool.submit_if_running(lambda: None)
        blocker.release.set()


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
