"""The isolation backends: ``process://`` runs each call in a child it can kill, ``inline://`` in the caller.

The ``process://`` tests start real child processes and wait on real wall-clock timeouts, which no injected clock
can stand in for: what is under test is that the operating system kills and reaps the child. The timeouts are kept
short and no test sleeps; a test that needs a child to hold still parks it on a ``multiprocessing`` event.

The targets are module-level functions, so the child can import them by name, as a host's would be.
"""

import logging
import math
import multiprocessing
import os
import signal
import socket
import struct
import subprocess
import sys
import textwrap
import threading
import time
import types
from collections.abc import Callable
from multiprocessing.process import BaseProcess
from pathlib import Path

import pytest

import jasil.backends.isolation_process as isolation_process
from jasil.backends.isolation_inline import InlineIsolation
from jasil.backends.isolation_process import ProcessIsolation
from jasil.providers import (
    IsolationCpuLimitError,
    IsolationCrashedError,
    IsolationError,
    IsolationMemoryError,
    IsolationProvider,
    IsolationTimeoutError,
)

MiB = 1024 * 1024

#: The process that imported this module: the fork server when the module is preloaded, else each child.
IMPORTED_IN = os.getpid()

linux_only = pytest.mark.skipif(sys.platform != "linux", reason="memory limits are applied on Linux only")
posix_only = pytest.mark.skipif(os.name != "posix", reason="needs POSIX signals and a fork server")


def _add(left: int, right: int) -> int:
    return left + right


def _fail(message: str) -> None:
    raise ValueError(message)


def _spin(pid_file: str) -> None:
    Path(pid_file).write_text(str(os.getpid()))
    while True:
        pass


def _allocate(size: int) -> int:
    return len(bytearray(size))


def _exit_with(code: int) -> None:
    os._exit(code)


def _kill_self() -> None:
    os.kill(os.getpid(), signal.SIGKILL)


def _return_a_lock() -> object:
    return threading.Lock()


def _raise_carrying_a_lock() -> None:
    raise ValueError(threading.Lock())


class _NeedsTwoArgumentsError(Exception):
    """Pickles, but cannot be rebuilt: unpickling calls ``__init__`` with the one formatted argument."""

    def __init__(self, first: str, second: str) -> None:
        super().__init__(f"{first} {second}")


def _raise_unrebuildable() -> None:
    raise _NeedsTwoArgumentsError("a", "b")


def _return_unrebuildable() -> object:
    return _NeedsTwoArgumentsError("a", "b")


class _RefusesToBeCopied:
    """Pickles and rebuilds, so ``process://`` returns it; only ``copy.deepcopy`` refuses it."""

    def __deepcopy__(self, memo: dict) -> "_RefusesToBeCopied":
        raise RuntimeError("no deep copies")


def _return_a_result_that_refuses_deepcopy() -> object:
    return _RefusesToBeCopied()


class _CannotTakeANoteError(Exception):
    """Runs out of memory when the child adds the traceback note, as formatting it can near the limit."""

    def add_note(self, note: str, /) -> None:
        raise MemoryError


def _raise_one_that_cannot_take_a_note() -> None:
    raise _CannotTakeANoteError("bad input")


def _wait_for(event) -> str:
    event.wait()
    return "released"


def _linger_after_returning() -> int:
    # A non-daemon thread keeps the interpreter from exiting once the result is sent.
    threading.Thread(target=threading.Event().wait).start()
    return 1


def _is_daemon() -> bool:
    return multiprocessing.current_process().daemon


def _imported_in() -> tuple[int, int]:
    return IMPORTED_IN, os.getpid()


def _thread_ident() -> int:
    return threading.get_ident()


def _rlimits_in_force() -> tuple[tuple[int, int], tuple[int, int], float]:
    """The CPU-time and core-file limits, and the CPU time this child has used so far."""
    import resource

    usage = resource.getrusage(resource.RUSAGE_SELF)
    return (
        resource.getrlimit(resource.RLIMIT_CPU),
        resource.getrlimit(resource.RLIMIT_CORE),
        usage.ru_utime + usage.ru_stime,
    )


def _entrypoint_imported_in() -> tuple[int, int]:
    """Where the entrypoint script of the interpreter that made the call was imported, and this child's pid."""
    return sys.modules["__main__"].IMPORTED_IN, os.getpid()


def _busy() -> int:
    return sum(range(2_000_000))


class _StallsWhilePickled:
    """An argument whose pickling, done by ``process.start()`` in the parent, waits for ``release``."""

    def __init__(self, release: threading.Event, value: str) -> None:
        self.release = release
        self.value = value

    def __reduce__(self) -> tuple[type[str], tuple[str]]:
        self.release.wait()
        return (str, (self.value,))


_REBUILD_STARTED = threading.Event()
_REBUILD_RELEASE = threading.Event()


def _rebuild_when_released() -> str:
    _REBUILD_STARTED.set()
    _REBUILD_RELEASE.wait()
    return "rebuilt"


class _StallsWhenRebuilt:
    """A result that pickles in the child and stalls while it is unpickled in the parent."""

    def __reduce__(self) -> tuple[Callable[[], str], tuple[()]]:
        return (_rebuild_when_released, ())


def _return_a_result_that_stalls_when_rebuilt() -> object:
    return _StallsWhenRebuilt()


def _send_part_of_a_frame(sender, *_) -> None:
    """Stands in for the child's entry point: announce a 1 KiB message, write one byte of it and hold still."""
    os.write(sender.fileno(), struct.pack("!i", 1024) + b"x")
    threading.Event().wait()


def _wait_for_reaping() -> None:
    """Wait for the threads that reap abandoned and lingering children in the background.

    One of them may start another before it ends (the helper hands a child still exiting to its own reaper), so this
    looks again until none is left.
    """
    while threads := [thread for thread in threading.enumerate() if thread.name.startswith("jasil-isolation-")]:
        for thread in threads:
            thread.join(timeout=30)
            assert not thread.is_alive(), f"{thread.name} did not finish"


def _gone(pid: int) -> bool:
    """Whether ``pid`` has exited and been reaped: a zombie still answers signal 0."""
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return True
    return False


@pytest.fixture(scope="module")
def isolation() -> ProcessIsolation:
    return ProcessIsolation()


class TestTheContract:
    @pytest.mark.parametrize("backend", [ProcessIsolation, InlineIsolation])
    def test_both_backends_are_isolation_providers(self, backend):
        assert isinstance(backend(), IsolationProvider)

    @pytest.mark.parametrize(
        "error", [IsolationTimeoutError, IsolationCpuLimitError, IsolationMemoryError, IsolationCrashedError]
    )
    def test_every_failure_is_an_isolation_error(self, error):
        assert issubclass(error, IsolationError)
        assert issubclass(IsolationError, RuntimeError)

    def test_running_past_the_cpu_limit_is_not_a_crash(self):
        assert not issubclass(IsolationCpuLimitError, IsolationCrashedError)

    @pytest.mark.parametrize("backend", [ProcessIsolation, InlineIsolation])
    @pytest.mark.parametrize("timeout", [0, -1, math.nan, math.inf])
    def test_a_timeout_that_is_not_a_positive_finite_number_is_refused(self, backend, timeout):
        with pytest.raises(ValueError, match="timeout"):
            backend().run(_add, 1, 2, timeout=timeout)

    @pytest.mark.parametrize("backend", [ProcessIsolation, InlineIsolation])
    @pytest.mark.parametrize("memory_limit", [0, -1, True, 1.5])
    def test_a_memory_limit_that_is_not_a_positive_integer_is_refused(self, backend, memory_limit):
        with pytest.raises(ValueError, match="memory_limit"):
            backend().run(_add, 1, 2, timeout=5, memory_limit=memory_limit)

    @pytest.mark.parametrize("backend", [ProcessIsolation, InlineIsolation])
    @pytest.mark.parametrize("cpu_limit", [0, -1, True, 1.5, math.nan])
    def test_a_cpu_limit_that_is_not_a_positive_integer_is_refused(self, backend, cpu_limit):
        with pytest.raises(ValueError, match="cpu_limit"):
            backend().run(_add, 1, 2, timeout=5, cpu_limit=cpu_limit)

    @pytest.mark.parametrize("backend", [ProcessIsolation, InlineIsolation])
    def test_an_argument_that_cannot_be_pickled_is_refused_before_the_call(self, backend):
        with pytest.raises(TypeError, match="pickle"):
            backend().run(_return_a_lock_from, threading.Lock(), timeout=5)

    def test_a_crash_carries_its_exit_code_and_signal(self):
        error = IsolationCrashedError("ended", exitcode=3)

        assert (error.exitcode, error.signal, str(error)) == (3, None, "ended")


def _return_a_lock_from(lock: object) -> object:
    return lock


@posix_only
class TestProcessIsolation:
    def test_returns_the_targets_result(self, isolation):
        assert isolation.run(_add, 2, 3, timeout=30) == 5

    def test_reraises_the_targets_exception_with_its_type_and_message(self, isolation):
        with pytest.raises(ValueError) as caught:
            isolation.run(_fail, "bad input", timeout=30)

        assert str(caught.value) == "bad input"
        assert any("_fail" in note for note in caught.value.__notes__)

    def test_a_busy_target_is_killed_at_the_timeout_and_reaped(self, isolation, tmp_path):
        pid_file = tmp_path / "pid"
        started = time.monotonic()

        with pytest.raises(IsolationTimeoutError, match=r"within 0\.5 s"):
            isolation.run(_spin, str(pid_file), timeout=0.5)

        assert time.monotonic() - started < 0.5 + 5
        _wait_for_reaping()
        assert _gone(int(pid_file.read_text()))
        assert multiprocessing.active_children() == []

    def test_a_start_that_stalls_is_bounded_by_the_timeout_and_its_late_child_killed(self, isolation, tmp_path):
        release = threading.Event()
        started = time.monotonic()

        with pytest.raises(IsolationTimeoutError):
            isolation.run(_spin, _StallsWhilePickled(release, str(tmp_path / "pid")), timeout=0.5)

        assert time.monotonic() - started < 0.5 + 5
        release.set()
        _wait_for_reaping()
        assert multiprocessing.active_children() == []

    def test_a_child_that_stops_partway_through_its_answer_is_killed_at_the_timeout(self, isolation, monkeypatch):
        monkeypatch.setattr(isolation_process, "_run_child", _send_part_of_a_frame)
        started = time.monotonic()

        with pytest.raises(IsolationTimeoutError):
            isolation.run(_add, 1, 2, timeout=0.5)

        assert time.monotonic() - started < 0.5 + 5
        _wait_for_reaping()
        assert multiprocessing.active_children() == []

    def test_a_child_whose_result_stalls_when_rebuilt_is_released_before_the_result_is(self, isolation, monkeypatch):
        _REBUILD_STARTED.clear()
        _REBUILD_RELEASE.clear()
        closed = threading.Event()
        close = BaseProcess.close

        def close_and_signal(process) -> None:
            close(process)
            closed.set()

        monkeypatch.setattr(BaseProcess, "close", close_and_signal)
        outcome: dict[str, object] = {}
        # A deadline no startup reaches, so reconstruction starts on every runner and the call is still waiting.
        caller = threading.Thread(
            target=lambda: outcome.update(result=isolation.run(_return_a_result_that_stalls_when_rebuilt, timeout=60))
        )
        caller.start()
        try:
            assert _REBUILD_STARTED.wait(timeout=30)
            assert closed.wait(timeout=30)
            assert caller.is_alive()  # the child was closed while its result was still being rebuilt
        finally:
            _REBUILD_RELEASE.set()
            caller.join(timeout=30)
            _wait_for_reaping()

        assert outcome == {"result": "rebuilt"}

    def test_killing_one_call_leaves_another_running(self, isolation, tmp_path):
        release = multiprocessing.get_context(isolation.start_method).Event()
        outcome: dict[str, object] = {}
        other = threading.Thread(target=lambda: outcome.update(result=isolation.run(_wait_for, release, timeout=60)))
        other.start()

        with pytest.raises(IsolationTimeoutError):
            isolation.run(_spin, str(tmp_path / "pid"), timeout=0.5)
        release.set()
        other.join(timeout=60)

        assert outcome == {"result": "released"}

    def test_other_threads_keep_running_while_one_waits(self, isolation, tmp_path):
        waiting = threading.Event()
        done = threading.Event()
        progress = 0

        def count() -> None:
            nonlocal progress
            waiting.wait()
            while not done.is_set():
                progress += 1

        counter = threading.Thread(target=count)
        counter.start()
        waiting.set()
        try:
            with pytest.raises(IsolationTimeoutError):
                isolation.run(_spin, str(tmp_path / "pid"), timeout=0.5)
        finally:
            done.set()
            counter.join()

        # Half a second of a pure-Python loop counts into the millions; a waiter holding the GIL would starve it.
        assert progress > 10_000

    def test_a_result_is_returned_at_once_and_a_child_that_does_not_exit_is_killed_at_the_deadline(self, isolation):
        started = time.monotonic()

        assert isolation.run(_linger_after_returning, timeout=3) == 1
        assert time.monotonic() - started < 3
        _wait_for_reaping()
        assert multiprocessing.active_children() == []

    @linux_only
    def test_an_allocation_past_the_limit_is_a_memory_error(self, isolation):
        with pytest.raises(IsolationMemoryError, match="memory limit"):
            isolation.run(_allocate, 2048 * MiB, timeout=30, memory_limit=512 * MiB)

    @linux_only
    def test_an_allocation_within_the_limit_succeeds(self, isolation):
        assert isolation.run(_allocate, 16 * MiB, timeout=30, memory_limit=512 * MiB) == 16 * MiB

    def test_a_target_past_its_cpu_limit_is_a_cpu_limit_error_not_a_crash(self, isolation, tmp_path):
        with pytest.raises(IsolationCpuLimitError, match="CPU-time limit of 1 s") as caught:
            isolation.run(_spin, str(tmp_path / "pid"), timeout=30, cpu_limit=1)

        assert type(caught.value) is IsolationCpuLimitError
        _wait_for_reaping()
        assert multiprocessing.active_children() == []

    def test_the_target_runs_under_the_cpu_limit_with_core_files_disabled(self, isolation):
        (soft, hard), core, used = isolation.run(_rlimits_in_force, timeout=30, cpu_limit=7)

        # The soft limit is 7 s past the CPU time used before it was set, rounded up: the target has 7 s to 8 s left,
        # less what it spent since then.
        assert 6 < soft - used < 8
        assert hard == soft + 1
        assert core == (0, 0)

    def test_cpu_time_the_child_spends_before_the_target_runs_does_not_count_against_the_limit(self, tmp_path):
        """Run as a script in a fresh interpreter, so the fork server's path holds a module it does not preload."""
        (tmp_path / "slow_to_import.py").write_text(
            textwrap.dedent(
                """
                import sys
                import time

                # Only in the isolated child, which imports the entrypoint as __mp_main__ before it unpickles the
                # target and so imports this module: there it spends more than cpu_limit + 1 seconds.
                if sys.modules["__main__"].__name__ != "__main__":
                    end = time.process_time() + 2.5
                    while time.process_time() < end:
                        pass


                def spin():
                    while True:
                        pass
                """
            )
        )
        entrypoint = tmp_path / "entrypoint.py"
        entrypoint.write_text(
            textwrap.dedent(
                f"""
                import sys

                # The repository root: CI runs the suite with jasil importable only through pytest's pythonpath.
                sys.path.insert(1, {str(Path(__file__).parents[1])!r})

                if __name__ == "__main__":
                    from jasil.backends.isolation_process import ProcessIsolation
                    import slow_to_import

                    try:
                        ProcessIsolation().run(slow_to_import.spin, timeout=30, cpu_limit=1)
                    except Exception as error:
                        print(type(error).__name__, error)
                """
            )
        )

        completed = subprocess.run(  # noqa: S603 - the interpreter running this suite, with a fixed script
            [sys.executable, str(entrypoint)], capture_output=True, text=True, timeout=120, check=True
        )

        assert completed.stdout.startswith("IsolationCpuLimitError "), completed.stdout

    def test_a_stall_within_the_cpu_limit_is_a_timeout(self, isolation):
        never_set = multiprocessing.get_context(isolation.start_method).Event()

        with pytest.raises(IsolationTimeoutError, match=r"within 0\.5 s"):
            isolation.run(_wait_for, never_set, timeout=0.5, cpu_limit=30)

        _wait_for_reaping()
        assert multiprocessing.active_children() == []

    def test_an_exit_is_a_crash_with_its_exit_code(self, isolation):
        with pytest.raises(IsolationCrashedError, match="exit code 3") as caught:
            isolation.run(_exit_with, 3, timeout=30)

        assert (caught.value.exitcode, caught.value.signal) == (3, None)

    def test_a_signal_is_a_crash_with_its_signal(self, isolation):
        with pytest.raises(IsolationCrashedError, match="SIGKILL") as caught:
            isolation.run(_kill_self, timeout=30)

        assert (caught.value.exitcode, caught.value.signal) == (None, signal.SIGKILL)

    def test_a_result_that_cannot_be_pickled_is_a_crash(self, isolation):
        with pytest.raises(IsolationCrashedError, match="result of type 'lock'"):
            isolation.run(_return_a_lock, timeout=30)

    def test_an_exception_that_cannot_be_pickled_is_a_crash(self, isolation):
        with pytest.raises(IsolationCrashedError, match="exception of type 'ValueError'"):
            isolation.run(_raise_carrying_a_lock, timeout=30)

    def test_an_exception_that_cannot_be_rebuilt_is_a_crash(self, isolation):
        with pytest.raises(IsolationCrashedError, match="could not be read") as caught:
            isolation.run(_raise_unrebuildable, timeout=30)

        assert isinstance(caught.value.__cause__, TypeError)

    def test_a_result_that_cannot_be_rebuilt_is_a_crash(self, isolation):
        with pytest.raises(IsolationCrashedError, match="could not be read"):
            isolation.run(_return_unrebuildable, timeout=30)

    def test_the_child_is_a_daemon(self, isolation):
        assert isolation.run(_is_daemon, timeout=30) is True

    def test_posix_uses_a_fork_server(self, isolation):
        assert isolation.start_method == "forkserver"

    def test_spawn_is_used_where_there_is_no_fork_server(self, monkeypatch):
        monkeypatch.setattr(multiprocessing, "get_all_start_methods", lambda: ["spawn"])

        backend = ProcessIsolation(preload=("json",))

        assert backend.start_method == "spawn"
        assert backend.run(_add, 1, 1, timeout=60) == 2

    def test_the_preload_is_handed_to_the_fork_server(self, monkeypatch):
        handed: list[list[str]] = []
        monkeypatch.setattr(
            multiprocessing.context.ForkServerContext, "set_forkserver_preload", lambda _, names: handed.append(names)
        )

        ProcessIsolation(preload=("json", "decimal"))
        ProcessIsolation()

        assert handed == [["__main__", "json", "decimal"]]

    @pytest.mark.skipif(
        sys.version_info < (3, 14),
        reason="CPython's fork server never preloads __main__ before 3.14 (gh-126631; fixed late in 3.13)",
    )
    def test_the_entrypoint_is_imported_once_in_the_fork_server_alongside_the_preload(self, tmp_path):
        """Run as a script in a fresh interpreter: the fork server preloads ``__main__`` from its file."""
        entrypoint = tmp_path / "entrypoint.py"
        entrypoint.write_text(
            textwrap.dedent(
                f"""
                import os
                import sys

                IMPORTED_IN = os.getpid()
                # The repository root too: CI runs the suite with jasil importable only through pytest's pythonpath.
                sys.path[:0] = [{str(Path(__file__).parents[1])!r}, {str(Path(__file__).parent)!r}]

                if __name__ == "__main__":
                    from jasil.backends.isolation_process import ProcessIsolation
                    import test_isolation

                    isolation = ProcessIsolation(preload=("json",))
                    first = isolation.run(test_isolation._entrypoint_imported_in, timeout=60)
                    second = isolation.run(test_isolation._entrypoint_imported_in, timeout=60)
                    print(first[0] == second[0] and first[0] not in (os.getpid(), first[1], second[1]))
                """
            )
        )

        completed = subprocess.run(  # noqa: S603 - the interpreter running this suite, with a fixed script
            [sys.executable, str(entrypoint)], capture_output=True, text=True, timeout=120, check=True
        )

        assert completed.stdout.strip() == "True"

    def test_a_preloaded_module_the_fork_server_lacks_is_logged_once(self, monkeypatch, caplog):
        # This suite's fork server is shared: name the modules without handing them to it.
        monkeypatch.setattr(multiprocessing.context.ForkServerContext, "set_forkserver_preload", lambda *_: None)
        backend = ProcessIsolation(preload=("os", "jasil_not_preloaded"))

        with caplog.at_level(logging.WARNING, logger=isolation_process.__name__):
            assert backend.run(_add, 1, 1, timeout=30) == 2
            assert backend.run(_add, 1, 2, timeout=30) == 3

        unloaded = [record for record in caplog.records if "not imported by the fork server" in record.getMessage()]
        assert [record.args for record in unloaded] == [("jasil_not_preloaded",)]

    def test_preloaded_modules_are_imported_once_in_the_fork_server(self):
        """Run in a fresh interpreter: the fork server is process-wide and this suite's has long started."""
        script = textwrap.dedent(
            f"""
            import sys
            sys.path.insert(0, {str(Path(__file__).parent)!r})
            from jasil.backends.isolation_process import ProcessIsolation
            import test_isolation
            isolation = ProcessIsolation(preload=("test_isolation",))
            first = isolation.run(test_isolation._imported_in, timeout=60)
            second = isolation.run(test_isolation._imported_in, timeout=60)
            print(first[0] == second[0] and first[0] not in (first[1], second[1]))
            """
        )

        completed = subprocess.run(  # noqa: S603 - the interpreter running this suite, with a fixed script
            [sys.executable, "-c", script], capture_output=True, text=True, timeout=120, check=True
        )

        assert completed.stdout.strip() == "True"


class TestProcessIsolationOutsideLinux:
    def test_a_warning_says_memory_limits_are_not_applied(self, monkeypatch, caplog):
        monkeypatch.setattr(isolation_process, "_APPLIES_MEMORY_LIMIT", False)

        with caplog.at_level(logging.WARNING, logger=isolation_process.__name__):
            ProcessIsolation()

        assert "memory limits are not applied" in caplog.text

    def test_the_child_applies_no_limit(self, monkeypatch):
        monkeypatch.setattr(isolation_process, "_APPLIES_MEMORY_LIMIT", False)
        monkeypatch.setattr(isolation_process, "_limit_memory", _must_not_be_called)

        assert _child_outcome(_add, (1, 2), 64 * MiB) == (isolation_process._RESULT, 3)


class TestProcessIsolationOutsidePosix:
    def test_a_warning_says_cpu_time_limits_are_not_applied(self, monkeypatch, caplog):
        monkeypatch.setattr(isolation_process, "_APPLIES_CPU_LIMIT", False)

        with caplog.at_level(logging.WARNING, logger=isolation_process.__name__):
            ProcessIsolation()

        assert "CPU-time limits are not applied" in caplog.text

    def test_the_child_applies_no_cpu_limit(self, monkeypatch):
        monkeypatch.setattr(isolation_process, "_APPLIES_CPU_LIMIT", False)
        monkeypatch.setattr(isolation_process, "_limit_cpu", _must_not_be_called)

        assert _child_outcome(_add, (1, 2), cpu_limit=5) == (isolation_process._RESULT, 3)


def _must_not_be_called(_: int) -> None:
    raise AssertionError("no limit is applied on this platform")


def _child_message(target, args, memory_limit=None, cpu_limit=None, preload=()):
    """Run the child's entry point in this process and return the whole message it sends."""
    receiver, sender = multiprocessing.Pipe(duplex=False)
    isolation_process._run_child(sender, target, args, memory_limit, cpu_limit, preload)
    with receiver:
        return receiver.recv()


def _child_outcome(target, args, memory_limit=None, cpu_limit=None):
    """Run the child's entry point in this process and return what it sends: its kind and value."""
    kind, value, _ = _child_message(target, args, memory_limit, cpu_limit)
    return kind, value


class TestTheChildEntryPoint:
    """The child's side, run in-process: coverage does not follow a forked child."""

    def test_it_sends_the_result(self):
        assert _child_outcome(_add, (2, 2)) == (isolation_process._RESULT, 4)

    def test_it_sends_the_exception_with_the_traceback_as_a_note(self):
        kind, error = _child_outcome(_fail, ("no",))

        assert kind == isolation_process._RAISED
        assert isinstance(error, ValueError) and str(error) == "no"
        assert "Traceback" in error.__notes__[-1]

    def test_it_reports_running_out_of_memory(self):
        assert _child_outcome(_raise_memory_error, ()) == (isolation_process._OUT_OF_MEMORY, None)

    def test_it_reports_running_out_of_memory_while_it_notes_the_traceback(self):
        assert _child_outcome(_raise_one_that_cannot_take_a_note, ()) == (isolation_process._OUT_OF_MEMORY, None)

    def test_it_reports_a_result_it_cannot_send(self):
        kind, reason = _child_outcome(_return_a_lock, ())

        assert kind == isolation_process._UNSENDABLE
        assert "result of type 'lock'" in reason

    def test_it_reports_running_out_of_memory_while_sending(self):
        receiver, sender = multiprocessing.Pipe(duplex=False)

        isolation_process._run_child(_OutOfMemoryOnce(sender), _add, (1, 1), None, None, ("jasil_not_preloaded",))

        with receiver:
            assert receiver.recv() == (isolation_process._OUT_OF_MEMORY, None, ("jasil_not_preloaded",))

    def test_it_names_the_preloaded_modules_it_started_without(self):
        message = _child_message(_add, (1, 1), preload=("__main__", "os", "jasil_not_preloaded"))

        assert message == (isolation_process._RESULT, 2, ("jasil_not_preloaded",))

    @posix_only
    def test_a_child_that_closed_its_pipe_unanswered_has_no_message(self):
        receiver, sender = multiprocessing.Pipe(duplex=False)
        sender.close()
        sentinel, exit_signal = os.pipe()
        os.close(exit_signal)
        exited = types.SimpleNamespace(sentinel=sentinel)

        try:
            with receiver:
                assert isolation_process._receive(receiver, exited) is None
        finally:
            os.close(sentinel)

    @posix_only
    def test_an_exit_with_the_pipe_still_open_elsewhere_has_no_message(self):
        """A process the target started may hold the write end: nothing to read, and no read that would block."""
        receiver, sender = multiprocessing.Pipe(duplex=False)
        sentinel, exit_signal = os.pipe()
        os.close(exit_signal)
        exited = types.SimpleNamespace(sentinel=sentinel)

        try:
            with receiver, sender:
                assert isolation_process._receive(receiver, exited) is None
        finally:
            os.close(sentinel)

    def test_a_signal_with_no_name_is_reported_by_number(self):
        error = isolation_process._crashed("ended", -200)

        assert (error.signal, error.exitcode, str(error)) == (200, None, "ended (killed by signal 200)")

    @pytest.mark.parametrize(
        ("message", "match"),
        [
            ((isolation_process._UNSENDABLE, "the result cannot be pickled"), "could not send its answer"),
            ((isolation_process._UNREADABLE, EOFError("cut short")), "could not be read"),
        ],
    )
    def test_an_answer_that_was_not_delivered_carries_no_exit_code(self, message, match):
        """The child answered, and its exit is reaped on another thread: whatever code it has by then is not news."""
        with pytest.raises(IsolationCrashedError, match=match) as caught:
            isolation_process._outcome(message, 0, _add, 5, None, None)

        assert (caught.value.exitcode, caught.value.signal) == (None, None)
        assert "exit code" not in str(caught.value)

    @posix_only
    @pytest.mark.parametrize(("cpu_limit", "match"), [(2, "its CPU-time limit of 2 s"), (None, "a CPU-time limit")])
    def test_an_end_by_sigxcpu_is_a_cpu_limit_error(self, cpu_limit, match):
        with pytest.raises(IsolationCpuLimitError, match=match):
            isolation_process._outcome(None, -signal.SIGXCPU, _add, 5, None, cpu_limit)

    @posix_only
    def test_it_limits_its_cpu_time_before_the_target_runs(self, monkeypatch):
        applied: list[int] = []
        monkeypatch.setattr(isolation_process, "_limit_cpu", lambda limit: applied.append(limit))

        _child_outcome(_add, (1, 1), cpu_limit=3)

        assert applied == [3]

    @linux_only
    def test_it_caps_its_data_segment_before_the_target_runs(self, monkeypatch):
        applied: list[int] = []
        monkeypatch.setattr(isolation_process, "_limit_memory", lambda limit: applied.append(limit))

        _child_outcome(_add, (1, 1), 64 * MiB)

        assert applied == [64 * MiB]


def _raise_memory_error() -> None:
    raise MemoryError


class _OutOfMemoryOnce:
    """A connection whose first ``send`` runs out of memory while pickling, as a large result can."""

    def __init__(self, connection) -> None:
        self._connection = connection
        self._failed = False

    def __enter__(self):
        return self

    def __exit__(self, *_exc) -> None:
        self._connection.close()

    def send(self, message) -> None:
        if not self._failed:
            self._failed = True
            raise MemoryError
        self._connection.send(message)


@linux_only
class TestTheMemoryLimit:
    def test_it_sets_the_soft_and_hard_data_limit(self, monkeypatch):
        set_to: list[tuple[int, tuple[int, int]]] = []
        resource = pytest.importorskip("resource")
        monkeypatch.setattr(resource, "getrlimit", lambda _: (resource.RLIM_INFINITY, resource.RLIM_INFINITY))
        monkeypatch.setattr(resource, "setrlimit", lambda kind, limits: set_to.append((kind, limits)))

        isolation_process._limit_memory(64 * MiB)

        assert set_to == [(resource.RLIMIT_DATA, (64 * MiB, 64 * MiB))]

    def test_a_lower_hard_limit_stays_in_force(self, monkeypatch):
        set_to: list[tuple[int, int]] = []
        resource = pytest.importorskip("resource")
        monkeypatch.setattr(resource, "getrlimit", lambda _: (resource.RLIM_INFINITY, 32 * MiB))
        monkeypatch.setattr(resource, "setrlimit", lambda _, limits: set_to.append(limits))

        isolation_process._limit_memory(64 * MiB)

        assert set_to == [(32 * MiB, 32 * MiB)]


def _cpu_used(user: float, system: float, who: int | None = None) -> types.SimpleNamespace:
    """A ``getrusage`` result with these CPU times, refusing any process but this one when ``who`` is given."""
    import resource

    assert who in (None, resource.RUSAGE_SELF)
    return types.SimpleNamespace(ru_utime=user, ru_stime=system)


@posix_only
class TestTheCpuLimit:
    def test_it_sets_the_soft_and_hard_cpu_limit_and_disables_core_files(self, monkeypatch):
        set_to: list[tuple[int, tuple[int, int]]] = []
        resource = pytest.importorskip("resource")
        monkeypatch.setattr(resource, "getrlimit", lambda _: (resource.RLIM_INFINITY, resource.RLIM_INFINITY))
        monkeypatch.setattr(resource, "setrlimit", lambda kind, limits: set_to.append((kind, limits)))

        monkeypatch.setattr(resource, "getrusage", lambda _: _cpu_used(0.0, 0.0))

        isolation_process._limit_cpu(5)

        assert set_to == [(resource.RLIMIT_CPU, (5, 6)), (resource.RLIMIT_CORE, (0, 0))]

    @pytest.mark.parametrize(
        ("user", "system", "expected"), [(1.5, 0.8, (8, 9)), (2.0, 1.0, (8, 9)), (0.01, 0, (6, 7))]
    )
    def test_the_cpu_time_already_used_is_added_rounded_up(self, monkeypatch, user, system, expected):
        set_to: list[tuple[int, tuple[int, int]]] = []
        resource = pytest.importorskip("resource")
        monkeypatch.setattr(resource, "getrlimit", lambda _: (resource.RLIM_INFINITY, resource.RLIM_INFINITY))
        monkeypatch.setattr(resource, "setrlimit", lambda kind, limits: set_to.append((kind, limits)))
        monkeypatch.setattr(resource, "getrusage", lambda who: _cpu_used(user, system, who))

        isolation_process._limit_cpu(5)

        assert set_to[0] == (resource.RLIMIT_CPU, expected)

    @pytest.mark.parametrize(("hard", "expected"), [(5, (5, 5)), (12, (12, 12)), (13, (12, 13))])
    def test_a_lower_hard_limit_stays_in_force(self, monkeypatch, hard, expected):
        set_to: list[tuple[int, int]] = []
        resource = pytest.importorskip("resource")
        monkeypatch.setattr(resource, "getrlimit", lambda _: (resource.RLIM_INFINITY, hard))
        monkeypatch.setattr(resource, "getrusage", lambda _: _cpu_used(1.2, 0.3))
        monkeypatch.setattr(resource, "setrlimit", lambda kind, limits: set_to.append(limits))

        isolation_process._limit_cpu(10)

        assert set_to[0] == expected


class TestInlineIsolation:
    def test_runs_in_the_calling_thread(self):
        assert InlineIsolation().run(_thread_ident, timeout=5) == threading.get_ident()

    def test_ignores_the_timeout_and_the_limits(self):
        assert InlineIsolation().run(_busy, timeout=1e-9, memory_limit=1, cpu_limit=1) == sum(range(2_000_000))

    def test_reraises_the_targets_exception(self):
        with pytest.raises(ValueError) as caught:
            InlineIsolation().run(_fail, "bad input", timeout=5)

        assert str(caught.value) == "bad input"

    def test_a_result_that_cannot_be_pickled_is_a_crash_as_in_a_child(self):
        with pytest.raises(IsolationCrashedError, match="result of type 'lock'") as caught:
            InlineIsolation().run(_return_a_lock, timeout=5)

        assert (caught.value.exitcode, caught.value.signal) == (None, None)

    def test_an_exception_that_cannot_be_pickled_is_a_crash_as_in_a_child(self):
        with pytest.raises(IsolationCrashedError, match="exception of type 'ValueError'") as caught:
            InlineIsolation().run(_raise_carrying_a_lock, timeout=5)

        assert isinstance(caught.value.__cause__, ValueError)

    def test_an_exception_that_cannot_be_rebuilt_is_a_crash_as_in_a_child(self):
        with pytest.raises(IsolationCrashedError, match="exception of type '_NeedsTwoArgumentsError'") as caught:
            InlineIsolation().run(_raise_unrebuildable, timeout=5)

        assert isinstance(caught.value.__cause__, _NeedsTwoArgumentsError)

    def test_a_result_that_cannot_be_rebuilt_is_a_crash_as_in_a_child(self):
        with pytest.raises(IsolationCrashedError, match="result of type '_NeedsTwoArgumentsError'"):
            InlineIsolation().run(_return_unrebuildable, timeout=5)

    def test_a_result_that_only_refuses_deepcopy_is_returned_as_process_returns_it(self):
        result = InlineIsolation().run(_return_a_result_that_refuses_deepcopy, timeout=5)

        assert isinstance(result, _RefusesToBeCopied)

    def test_refuses_a_socket_argument_as_the_contract_requires(self):
        """A socket is not picklable: only ``multiprocessing``'s descriptor passing moves one, which the contract does
        not offer. Checked with that machinery, each call would leave a duplicate descriptor registered for a transfer
        that never comes."""
        left, right = socket.socketpair()
        with left, right, pytest.raises(TypeError, match="pickle"):
            InlineIsolation().run(repr, left, timeout=5)
