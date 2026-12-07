"""``process://`` isolation backend: each call runs in a child process that can be killed.

Python cannot kill a thread, so work that may never end runs in a child: one per call, killed at the timeout. Every
step that can block (starting the child, which pickles the target and its arguments and may wait for the fork server
and its preload; reading the answer; unpickling it) runs on a helper thread, and the caller only waits for that
thread's outcome until the deadline, so the call returns by its deadline whatever stalls. At the deadline the caller
kills the child, or has the helper kill it the moment it exists, and the helper reaps it in the background. A child
that answered is not waited for: its own thread reaps it, killing it at the deadline if it has not exited by then,
whether or not unpickling the answer ever returns. Unpickling runs the result's own code on the helper thread, which
cannot be stopped: a result whose reconstruction never returns holds that thread, and nothing else.

**Start method.** An explicit ``forkserver`` context on POSIX, ``spawn`` where there is no fork server (Windows).
The threaded parent is never forked: the fork server is a fresh single-threaded interpreter, started on the first
call, that forks each child. Modules named in the preload are imported once in the fork server, so a child starts
with them already loaded; the first call in a process waits for that import, within its timeout. The preload has to
be set before the fork server starts, and the fork server is process-wide, so the last non-empty preload set
before the first isolated call wins; ``spawn`` has no server and ignores it. The fork server is not started early:
one started in a process that then forks its workers belongs to that parent, and every isolated call in the workers
would fail.

**The entrypoint is preloaded too.** CPython's own preload is ``["__main__"]``: the fork server imports the script the
process was started from, as ``__mp_main__``, so a child does not run it again before its target. Setting a preload
replaces that list, so the backend sets ``["__main__", *preload]``. Python 3.12, and 3.13 before the fix for
gh-126631, never preload ``__main__``, so there every child runs the entrypoint again. CPython skips a preloaded
module that fails to import without a word, so each child, before its target runs, names the preloaded modules it
started without, and the parent logs each one once.

**Memory limit.** On Linux the child caps its data segment with ``RLIMIT_DATA`` before the target runs: since
Linux 4.7 it counts every private writable mapping, so an allocation through ``malloc`` or ``mmap`` (numpy's
included) past the limit fails with ``MemoryError``. ``RLIMIT_AS`` is not used: it also counts address space that
is reserved but unused (64 MiB malloc arenas per thread) and read-only file mappings, so it refuses work far below
its figure. The limit covers the whole child, interpreter and preloaded modules included. No other platform has a
limit that holds for ``mmap``, so elsewhere ``memory_limit`` is not applied, which the backend logs when built.

**CPU-time limit.** On POSIX the child sets ``RLIMIT_CPU`` before the target runs: the kernel sends ``SIGXCPU`` at the
soft limit, which ends a Python process, and ``SIGKILL`` at the hard limit a second later, for a target that handles
``SIGXCPU``. A child ended by ``SIGXCPU`` is an :class:`~jasil.providers.IsolationCpuLimitError`, not a crash. The
child sets ``RLIMIT_CORE`` to 0 with it, so the signal's default core dump writes no core file. The limit counts the
CPU time of every thread of the child since it was forked, so the child sets it past the CPU time it has already
spent unpickling the target and importing its module, rounded up to a whole second. From there every thread counts,
pickling the answer included, for at least ``cpu_limit`` seconds unless a lower hard limit is already in force, which
caps both limits. Windows has no such limit, so there ``cpu_limit`` is not applied, which the backend logs when built.

Every child is a daemon, so the parent ends any still running when it exits normally.

**Exit status under concurrent calls.** ``Process.start()`` polls every other child of the process, and CPython's
fork-server ``Popen.poll`` reads a child's status without a lock: when it and a helper's reap read one child at once,
the second reader stores 255. A crash then rarely reports exit code 255 instead of the child's own code or signal, and
a child ended by ``SIGXCPU`` is then reported as that crash rather than as running past its CPU-time limit.
Holding one lock across every start and status read would prevent it, but a start that stalls would then stall
every other call's start, so the race is left to CPython.
"""

import logging
import math
import multiprocessing
import os
import signal
import sys
import threading
import time
import traceback
from collections.abc import Callable, Sequence
from multiprocessing.connection import Connection, wait
from multiprocessing.process import BaseProcess
from multiprocessing.reduction import ForkingPickler
from typing import TYPE_CHECKING, Any

from jasil.providers import IsolationCpuLimitError, IsolationCrashedError, IsolationMemoryError, IsolationTimeoutError

if TYPE_CHECKING:
    # For the annotation only: ``ForkServerContext`` exists only on POSIX.
    from multiprocessing.context import ForkServerContext, SpawnContext

logger = logging.getLogger(__name__)

# Only Linux has a memory limit that holds for ``mmap`` too (``RLIMIT_DATA``, see the module docstring).
_APPLIES_MEMORY_LIMIT = sys.platform == "linux"
# ``RLIMIT_CPU`` is POSIX; elsewhere there is no ``resource`` module.
_APPLIES_CPU_LIMIT = os.name == "posix"

# What the child sends back: a tag, then the result, the exception or a description of what could not be sent, then
# the preloaded modules it started without.
_RESULT = "result"
_RAISED = "raised"
_OUT_OF_MEMORY = "out_of_memory"
_UNSENDABLE = "unsendable"
# Not sent by the child: the parent could not read or unpickle what it sent, or the deadline passed first.
_UNREADABLE = "unreadable"
_TIMED_OUT = "timed_out"


class ProcessIsolation:
    """``IsolationProvider`` that runs each call in a child process it kills at the timeout.

    Attributes:
        start_method: ``"forkserver"``, or ``"spawn"`` where the platform has no fork server.
    """

    def __init__(self, *, preload: Sequence[str] = ()) -> None:
        """Choose the start method and hand ``preload``, after the entrypoint, to the fork server.

        Args:
            preload: Modules the fork server imports once when it starts, so each child starts with them loaded.
                The entrypoint (``__main__``) is preloaded before them. Ignored under ``spawn``, and when this
                process's fork server is already running.
        """
        self._context: ForkServerContext | SpawnContext = (
            multiprocessing.get_context("forkserver")
            if "forkserver" in multiprocessing.get_all_start_methods()
            else multiprocessing.get_context("spawn")
        )
        self.start_method = self._context.get_start_method()
        self._preload: tuple[str, ...] = ()
        if preload and self.start_method == "forkserver":
            self._preload = tuple(preload)
            self._context.set_forkserver_preload(["__main__", *preload])
        self._reported_unloaded: set[str] = set()
        self._report_lock = threading.Lock()
        if not _APPLIES_MEMORY_LIMIT:
            logger.warning(
                "Isolated calls run in a child process, but memory limits are not applied on %s", sys.platform
            )
        if not _APPLIES_CPU_LIMIT:
            logger.warning(
                "Isolated calls run in a child process, but CPU-time limits are not applied on %s", sys.platform
            )

    def run[R, *Ts](
        self,
        target: Callable[[*Ts], R],
        /,
        *args: *Ts,
        timeout: float,
        memory_limit: int | None = None,
        cpu_limit: int | None = None,
    ) -> R:
        """Call ``target(*args)`` in a child process and return its result.

        Args:
            target: The module-level callable to run.
            *args: Its positional arguments.
            timeout: Seconds the call may take, wall clock, the child's start included; the call returns by then
                whatever stalls.
            memory_limit: Bytes the child may hold in private writable memory (Linux), or ``None``.
            cpu_limit: Seconds of CPU time the target may spend (POSIX), or ``None``.

        Returns:
            What ``target`` returned.

        Raises:
            IsolationTimeoutError: When the call ran past ``timeout``; the child was killed, and is reaped in the
                background.
            IsolationCpuLimitError: When the child was ended for spending more than ``cpu_limit`` of CPU time.
            IsolationMemoryError: When the child ran out of memory.
            IsolationCrashedError: When the child ended without a result or an exception it could deliver.
            ValueError: When ``timeout``, ``memory_limit`` or ``cpu_limit`` is out of range.
            TypeError: When an argument cannot be pickled.
        """
        _check_limits(timeout, memory_limit, cpu_limit)
        deadline = time.monotonic() + timeout
        name = f"jasil-isolation-{_name_of(target)}"
        receiver, sender = self._context.Pipe(duplex=False)
        process = self._context.Process(
            target=_run_child,
            args=(sender, target, args, memory_limit, cpu_limit, self._preload),
            name=name,
            daemon=True,
        )
        call = _Call(process, receiver, sender, deadline)
        threading.Thread(target=call.carry_out, name=name, daemon=True).start()
        if not call.settled.wait(max(0.0, deadline - time.monotonic())):
            call.abandon()
            return _outcome((_TIMED_OUT, None), None, target, timeout, memory_limit, cpu_limit)
        if call.start_error is not None:
            raise call.start_error
        self._report_unloaded(call.unloaded)
        return _outcome(call.message, call.exitcode, target, timeout, memory_limit, cpu_limit)

    def _report_unloaded(self, names: tuple[str, ...]) -> None:
        """Log each preloaded module a child started without, once: the fork server did not import it."""
        with self._report_lock:
            new = [name for name in names if name not in self._reported_unloaded]
            self._reported_unloaded.update(new)
        for name in new:
            logger.warning(
                "Preloaded module %s was not imported by the fork server, so each isolated call imports it itself; "
                "it failed to import there, or the fork server was started with another preload",
                name,
            )


class _Call:
    """One isolated call's blocking steps, carried out on a helper thread the caller stops waiting for at the deadline.

    The child is signalled only under the lock, and reaped only once no signal can follow, so a kill never reaches a
    process id the system has already handed to another process.

    Attributes:
        settled: Set once the outcome is known: the child answered, ended without an answer, or could not start.
        message: The child's message, or ``None`` when it ended without one.
        unloaded: The preloaded modules the child said it started without.
        exitcode: The child's exit code once it is reaped; read by the caller only when there is no message.
        start_error: What ``process.start()`` raised, such as the ``TypeError`` for an argument that cannot be pickled.
    """

    def __init__(self, process: BaseProcess, receiver: Connection, sender: Connection, deadline: float) -> None:
        self._process = process
        self._receiver = receiver
        self._sender = sender
        self._deadline = deadline
        self._lock = threading.Lock()
        self._started = False
        self._abandoned = False
        self._signals_done = False
        self.settled = threading.Event()
        self.message: tuple[str, Any] | None = None
        self.unloaded: tuple[str, ...] = ()
        self.exitcode: int | None = None
        self.start_error: BaseException | None = None

    def carry_out(self) -> None:
        """Start the child, read its answer, settle the outcome and reap the child."""
        try:
            try:
                # On POSIX the target and its arguments are pickled before any child exists, so a refusal leaves
                # no child behind; under Windows ``spawn`` the child exists first and exits when its pipe closes.
                self._process.start()
            finally:
                self._sender.close()
        except BaseException as error:  # handed to the caller, which raises it as run() would have
            self._receiver.close()
            self.start_error = error
            self.settled.set()
            return
        with self._lock:
            self._started = True
            abandoned = self._abandoned
        if abandoned:
            self._kill_unless_exited()
        frame: bytes | None = None
        try:
            frame = _receive(self._receiver, self._process)
            answered = frame is not None
        except Exception as error:  # the pipe failed part-way through the message
            self.message = (_UNREADABLE, error)
            answered = True
        finally:
            self._receiver.close()
        if not answered:
            self._reap()
            self.settled.set()
            return
        # Unpickling the answer runs the result's own code, which may never return, and must not keep the child's
        # process and pipe from being released. A child that has already exited is reaped at once; one still
        # running is reaped on its own thread.
        if wait([self._process.sentinel], timeout=0):
            self._reap()
        else:
            threading.Thread(target=self._reap, name=f"{self._process.name}-reap", daemon=True).start()
        if frame is not None:
            self.message, self.unloaded = _rebuild(frame)
        self.settled.set()

    def _reap(self) -> None:
        """Give a child that answered, or ended without answering, until the deadline to exit, then reap it."""
        wait([self._process.sentinel], timeout=max(0.0, self._deadline - time.monotonic()))
        self._kill_unless_exited()
        self._process.join()
        self.exitcode = self._process.exitcode
        self._process.close()

    def abandon(self) -> None:
        """Give up on the call at its deadline: kill the child, or have the helper kill it once it exists."""
        with self._lock:
            self._abandoned = True
            started = self._started
        if started:
            self._kill_unless_exited()

    def _kill_unless_exited(self) -> None:
        """Kill the child unless it has exited or was killed already; no signal is sent after the first call."""
        with self._lock:
            if not self._signals_done and self._process.exitcode is None:
                self._process.kill()
            self._signals_done = True


def _check_limits(timeout: float, memory_limit: int | None, cpu_limit: int | None) -> None:
    """Refuse a ``timeout``, ``memory_limit`` or ``cpu_limit`` the backend cannot honour.

    Raises:
        ValueError: When ``timeout`` is not a positive, finite number, or ``memory_limit`` or ``cpu_limit`` is not a
            positive int.
    """
    # Written so that NaN, for which every comparison is false, is refused too.
    if not 0 < timeout < float("inf"):
        raise ValueError(f"timeout must be a positive, finite number of seconds, not {timeout!r}")
    if memory_limit is not None and (type(memory_limit) is not int or memory_limit <= 0):
        raise ValueError(f"memory_limit must be a positive number of bytes or None, not {memory_limit!r}")
    # Whole seconds: the kernel's CPU-time limit counts no finer.
    if cpu_limit is not None and (type(cpu_limit) is not int or cpu_limit <= 0):
        raise ValueError(f"cpu_limit must be a positive whole number of seconds or None, not {cpu_limit!r}")


def _name_of(target: Callable[..., object]) -> str:
    """Name ``target`` for a process name and an error message."""
    return getattr(target, "__qualname__", type(target).__qualname__)


def _receive(receiver: Connection, process: BaseProcess) -> bytes | None:
    """Wait until the child answers or exits and read its message whole, without unpickling it.

    Killing the child at the deadline ends a wait or a read part-way.

    Returns:
        The child's message as bytes; ``None`` when the child exited without one.

    Raises:
        OSError: When the pipe failed while the message was read.
    """
    wait([receiver, process.sentinel])
    # Polled rather than read: when the child exits unanswered, a process it started may still hold the write end,
    # and a blocking read would wait on that process past the deadline.
    if not receiver.poll():
        return None
    try:
        return receiver.recv_bytes()
    except EOFError:
        return None


def _rebuild(frame: bytes) -> tuple[tuple[str, Any], tuple[str, ...]]:
    """Unpickle the child's message, as ``Connection.recv`` does.

    Returns:
        The tag and its value, and the preloaded modules the child started without; ``(_UNREADABLE, error)`` and no
        modules when the message does not unpickle.
    """
    try:
        kind, value, unloaded = ForkingPickler.loads(frame)
    except Exception as error:  # a result class that does not rebuild in this process
        return (_UNREADABLE, error), ()
    return (kind, value), unloaded


def _outcome(
    message: tuple[str, Any] | None,
    exitcode: int | None,
    target: Callable[..., object],
    timeout: float,
    memory_limit: int | None,
    cpu_limit: int | None,
) -> Any:
    """Return the child's result, or raise what its message or its exit means.

    ``exitcode`` is used only when the child sent no message. A child that answered is reaped on its own thread, so
    its exit code may not be known yet, and an answer that was not delivered is reported without one. A child ended
    by ``SIGXCPU`` ran past a CPU-time limit: its own, or one the host set on the process without ``cpu_limit``.
    """
    name = _name_of(target)
    if message is None:
        if exitcode is not None and exitcode < 0 and _signal_name(-exitcode) == "SIGXCPU":
            limit = f"its CPU-time limit of {cpu_limit} s" if cpu_limit is not None else "a CPU-time limit"
            raise IsolationCpuLimitError(f"Isolated call to {name} ran past {limit}")
        raise _crashed(f"Isolated call to {name} ended without a result", exitcode)
    kind, value = message
    if kind == _RESULT:
        return value
    if kind == _RAISED:
        raise value
    if kind == _TIMED_OUT:
        raise IsolationTimeoutError(f"Isolated call to {name} did not finish within {timeout:g} s")
    if kind == _OUT_OF_MEMORY:
        limit = f"its memory limit of {memory_limit} bytes" if memory_limit is not None else "memory"
        raise IsolationMemoryError(f"Isolated call to {name} ran out of {limit}")
    if kind == _UNSENDABLE:
        raise IsolationCrashedError(f"Isolated call to {name} could not send its answer: {value}")
    raise IsolationCrashedError(f"Isolated call to {name} sent an answer that could not be read") from value


def _crashed(message: str, exitcode: int | None) -> IsolationCrashedError:
    """Build the crash error for a child that ended with ``exitcode`` (negative: the signal that killed it)."""
    if exitcode is not None and exitcode < 0:
        number = -exitcode
        return IsolationCrashedError(f"{message} (killed by {_signal_name(number)})", signal=number)
    return IsolationCrashedError(f"{message} (exit code {exitcode})", exitcode=exitcode)


def _signal_name(number: int) -> str:
    """Name signal ``number``, such as ``SIGKILL``, or ``signal <number>`` when it has no name here."""
    try:
        return signal.Signals(number).name
    except ValueError:
        return f"signal {number}"


def _run_child(
    sender: Connection,
    target: Callable[..., object],
    args: tuple[object, ...],
    memory_limit: int | None,
    cpu_limit: int | None,
    preload: tuple[str, ...],
) -> None:
    """The child's entry point: apply the limits, call the target and send back what happened.

    The message also names the modules in ``preload`` the child started without, checked before the target can
    import them.
    """
    unloaded = tuple(name for name in preload if name not in sys.modules)
    message: tuple[str, object]
    try:
        if memory_limit is not None and _APPLIES_MEMORY_LIMIT:
            _limit_memory(memory_limit)
        if cpu_limit is not None and _APPLIES_CPU_LIMIT:
            _limit_cpu(cpu_limit)
        message = (_RESULT, target(*args))
    except MemoryError:
        # Not sent as itself: it is the limit at work, and the frames it holds are released on leaving this block.
        message = (_OUT_OF_MEMORY, None)
    except Exception as error:  # everything the target raises goes back to the caller; SystemExit ends the child
        message = _raised(error)
    # ``send`` pickles the whole message before it writes a byte, so a refusal leaves the pipe clean for another.
    with sender:
        try:
            sender.send((*message, unloaded))
        except MemoryError:
            sender.send((_OUT_OF_MEMORY, None, unloaded))
        except Exception as error:  # pickling refused the result or the exception
            what = "result" if message[0] == _RESULT else "exception"
            reason = f"the {what} of type {type(message[1]).__qualname__!r} cannot be pickled ({error})"
            sender.send((_UNSENDABLE, reason, unloaded))


def _raised(error: Exception) -> tuple[str, object]:
    """Note the child's traceback on ``error`` for the caller; out of memory if the note cannot be built.

    Formatting the traceback allocates while the target's frames still hold what it allocated, so near the memory
    limit it can run out: the call then ran out of memory, as when the target itself did.
    """
    try:
        error.add_note(f"Traceback in the isolated process:\n{''.join(traceback.format_exception(error))}")
    except MemoryError:
        return (_OUT_OF_MEMORY, None)
    return (_RAISED, error)


def _limit_memory(limit: int) -> None:
    """Cap this process's data segment (``RLIMIT_DATA``) at ``limit`` bytes, or at a lower hard limit in force.

    The hard limit is lowered too, so the target cannot raise it back.
    """
    import resource  # Unix-only; this runs on Linux alone

    _, hard = resource.getrlimit(resource.RLIMIT_DATA)
    capped = limit if hard == resource.RLIM_INFINITY else min(limit, hard)
    resource.setrlimit(resource.RLIMIT_DATA, (capped, capped))


def _limit_cpu(limit: int) -> None:
    """End this process once it spends ``limit`` more seconds of CPU time (``RLIMIT_CPU``), writing no core file.

    ``RLIMIT_CPU`` counts all the CPU time the process has used since it was forked, so the soft limit is ``limit``
    past the time used already (unpickling the target and importing its module), rounded up to a whole second. The
    soft limit sends ``SIGXCPU``; the hard limit, a second later, sends ``SIGKILL`` to a target that handles it. A
    lower hard limit in force caps both, so the process may then get less than ``limit`` seconds and no second's
    grace, and the target cannot raise either limit back. ``RLIMIT_CORE`` is set to 0.
    """
    import resource  # Unix-only; this runs on POSIX alone

    usage = resource.getrusage(resource.RUSAGE_SELF)
    soft = math.ceil(usage.ru_utime + usage.ru_stime) + limit
    ceiling = soft + 1
    _, hard = resource.getrlimit(resource.RLIMIT_CPU)
    if hard != resource.RLIM_INFINITY:
        soft, ceiling = min(soft, hard), min(ceiling, hard)
    resource.setrlimit(resource.RLIMIT_CPU, (soft, ceiling))
    resource.setrlimit(resource.RLIMIT_CORE, (0, 0))
