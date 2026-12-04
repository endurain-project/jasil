"""``process://`` isolation backend: each call runs in a child process that can be killed.

Python cannot kill a thread, so work that may never end runs in a child: one per call, started from the caller's
thread, killed at the timeout and reaped before the call returns. The caller waits on the child's pipe and its exit
sentinel, which releases the GIL, so the parent's other threads keep running.

**Start method.** An explicit ``forkserver`` context on POSIX, ``spawn`` where there is no fork server (Windows).
The threaded parent is never forked: the fork server is a fresh single-threaded interpreter, started on the first
call, that forks each child. Modules named in the preload are imported once in the fork server, so a child starts
with them already loaded. The preload has to be set before the fork server starts, and the fork server is
process-wide, so the first platform built in a process sets it; ``spawn`` has no server and ignores it.

**Memory limit.** On Linux the child caps its data segment with ``RLIMIT_DATA`` before the target runs: since
Linux 4.7 it counts every private writable mapping, so an allocation through ``malloc`` or ``mmap`` (numpy's
included) past the limit fails with ``MemoryError``. ``RLIMIT_AS`` is not used: it also counts address space that
is reserved but unused (64 MiB malloc arenas per thread) and read-only file mappings, so it refuses work far below
its figure. The limit covers the whole child, interpreter and preloaded modules included. No other platform has a
limit that holds for ``mmap``, so elsewhere ``memory_limit`` is not applied, which the backend logs when built.

Every child is a daemon, so the parent ends any still running when it exits normally.
"""

import logging
import multiprocessing
import signal
import sys
import time
import traceback
from collections.abc import Callable, Sequence
from multiprocessing.connection import Connection, wait
from multiprocessing.context import ForkServerContext, SpawnContext
from multiprocessing.process import BaseProcess
from typing import Any

from jasil.providers import IsolationCrashedError, IsolationMemoryError, IsolationTimeoutError

logger = logging.getLogger(__name__)

# What the child sends back: a tag, then the result, the exception or a description of what could not be sent.
_RESULT = "result"
_RAISED = "raised"
_OUT_OF_MEMORY = "out_of_memory"
_UNSENDABLE = "unsendable"
# Not sent by the child: the parent could not unpickle what it sent, or the deadline passed first.
_UNREADABLE = "unreadable"
_TIMED_OUT = "timed_out"


class ProcessIsolation:
    """``IsolationProvider`` that runs each call in a child process it kills at the timeout.

    Attributes:
        start_method: ``"forkserver"``, or ``"spawn"`` where the platform has no fork server.
    """

    def __init__(self, *, preload: Sequence[str] = ()) -> None:
        """Choose the start method and hand ``preload`` to the fork server.

        Args:
            preload: Modules the fork server imports once when it starts, so each child starts with them loaded.
                Ignored under ``spawn``, and when this process's fork server is already running.
        """
        self._context: ForkServerContext | SpawnContext = (
            multiprocessing.get_context("forkserver")
            if "forkserver" in multiprocessing.get_all_start_methods()
            else multiprocessing.get_context("spawn")
        )
        self.start_method = self._context.get_start_method()
        if preload and self.start_method == "forkserver":
            self._context.set_forkserver_preload(list(preload))
        if sys.platform != "linux":
            logger.warning(
                "Isolated calls run in a child process, but memory limits are not applied on %s; "
                "only the timeout is enforced",
                sys.platform,
            )

    def run[R, *Ts](
        self,
        target: Callable[[*Ts], R],
        /,
        *args: *Ts,
        timeout: float,
        memory_limit: int | None = None,
    ) -> R:
        """Call ``target(*args)`` in a child process and return its result.

        Args:
            target: The module-level callable to run.
            *args: Its positional arguments.
            timeout: Seconds the call may take, wall clock, the child's start included.
            memory_limit: Bytes the child may hold in private writable memory (Linux), or ``None``.

        Returns:
            What ``target`` returned.

        Raises:
            IsolationTimeoutError: When the call ran past ``timeout``; the child was killed and reaped.
            IsolationMemoryError: When the child ran out of memory.
            IsolationCrashedError: When the child ended without a result or an exception it could deliver.
            ValueError: When ``timeout`` or ``memory_limit`` is out of range.
            TypeError: When an argument cannot be pickled.
        """
        _check_limits(timeout, memory_limit)
        deadline = time.monotonic() + timeout
        receiver, sender = self._context.Pipe(duplex=False)
        process = self._context.Process(
            target=_run_child,
            args=(sender, target, args, memory_limit),
            name=f"jasil-isolation-{_name_of(target)}",
            daemon=True,
        )
        try:
            # Pickles the target and its arguments before any child exists, so a refusal leaves no child behind.
            process.start()
        except BaseException:
            receiver.close()
            raise
        finally:
            sender.close()
        try:
            message = _receive(receiver, process, deadline)
        finally:
            receiver.close()
            _reap(process, deadline)
        exitcode = process.exitcode
        process.close()
        return _outcome(message, exitcode, target, timeout, memory_limit)


def _check_limits(timeout: float, memory_limit: int | None) -> None:
    """Refuse a ``timeout`` or ``memory_limit`` the backend cannot honour.

    Raises:
        ValueError: When ``timeout`` is not a positive, finite number, or ``memory_limit`` is not a positive int.
    """
    # Written so that NaN, for which every comparison is false, is refused too.
    if not 0 < timeout < float("inf"):
        raise ValueError(f"timeout must be a positive, finite number of seconds, not {timeout!r}")
    if memory_limit is not None and (type(memory_limit) is not int or memory_limit <= 0):
        raise ValueError(f"memory_limit must be a positive number of bytes or None, not {memory_limit!r}")


def _name_of(target: Callable[..., object]) -> str:
    """Name ``target`` for a process name and an error message."""
    return getattr(target, "__qualname__", type(target).__qualname__)


def _receive(receiver: Connection, process: BaseProcess, deadline: float) -> tuple[str, Any] | None:
    """Wait until the child answers, exits or runs out of time.

    Returns:
        The child's message; ``(_TIMED_OUT, None)`` when the deadline passed first; ``(_UNREADABLE, error)`` when
        the message could not be unpickled; ``None`` when the child exited without one.
    """
    if not wait([receiver, process.sentinel], timeout=max(0.0, deadline - time.monotonic())):
        return (_TIMED_OUT, None)
    # Polled rather than read: when the child exits unanswered, a process it started may still hold the write end,
    # and a blocking read would wait on that process past the deadline.
    if not receiver.poll():
        return None
    try:
        message: tuple[str, Any] = receiver.recv()
    except EOFError:
        return None
    except Exception as error:  # the bytes arrived but do not unpickle here: an exception class that cannot be rebuilt
        return (_UNREADABLE, error)
    return message


def _reap(process: BaseProcess, deadline: float) -> None:
    """Wait for the child to exit until the deadline, then kill it, and reap it either way."""
    process.join(max(0.0, deadline - time.monotonic()))
    if process.exitcode is None:
        process.kill()
        process.join()


def _outcome(
    message: tuple[str, Any] | None,
    exitcode: int | None,
    target: Callable[..., object],
    timeout: float,
    memory_limit: int | None,
) -> Any:
    """Return the child's result, or raise what its message or its exit means.

    A child that answered is judged by its answer, even when it then had to be killed for not exiting in time.
    """
    name = _name_of(target)
    if message is None:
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
        raise _crashed(f"Isolated call to {name} could not send its answer: {value}", exitcode)
    raise _crashed(f"Isolated call to {name} sent an answer that could not be read", exitcode) from value


def _crashed(message: str, exitcode: int | None) -> IsolationCrashedError:
    """Build the crash error for a child that ended with ``exitcode`` (negative: the signal that killed it)."""
    if exitcode is not None and exitcode < 0:
        number = -exitcode
        try:
            label = signal.Signals(number).name
        except ValueError:
            label = f"signal {number}"
        return IsolationCrashedError(f"{message} (killed by {label})", signal=number)
    return IsolationCrashedError(f"{message} (exit code {exitcode})", exitcode=exitcode)


def _run_child(
    sender: Connection, target: Callable[..., object], args: tuple[object, ...], memory_limit: int | None
) -> None:
    """The child's entry point: apply the memory limit, call the target and send back what happened."""
    message: tuple[str, object]
    try:
        if memory_limit is not None and sys.platform == "linux":
            _limit_memory(memory_limit)
        message = (_RESULT, target(*args))
    except MemoryError:
        # Not sent as itself: it is the limit at work, and the frames it holds are released on leaving this block.
        message = (_OUT_OF_MEMORY, None)
    except Exception as error:  # everything the target raises goes back to the caller; SystemExit ends the child
        error.add_note(f"Traceback in the isolated process:\n{''.join(traceback.format_exception(error))}")
        message = (_RAISED, error)
    # ``send`` pickles the whole message before it writes a byte, so a refusal leaves the pipe clean for another.
    with sender:
        try:
            sender.send(message)
        except MemoryError:
            sender.send((_OUT_OF_MEMORY, None))
        except Exception as error:  # pickling refused the result or the exception
            what = "result" if message[0] == _RESULT else "exception"
            reason = f"the {what} of type {type(message[1]).__qualname__!r} cannot be pickled ({error})"
            sender.send((_UNSENDABLE, reason))


def _limit_memory(limit: int) -> None:
    """Cap this process's data segment (``RLIMIT_DATA``) at ``limit`` bytes, or at a lower hard limit in force.

    The hard limit is lowered too, so the target cannot raise it back.
    """
    import resource  # Unix-only; this runs on Linux alone

    _, hard = resource.getrlimit(resource.RLIMIT_DATA)
    capped = limit if hard == resource.RLIM_INFINITY else min(limit, hard)
    resource.setrlimit(resource.RLIMIT_DATA, (capped, capped))
