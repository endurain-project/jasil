"""``inline://`` isolation backend: the call runs in the caller's thread, for development and tests.

It isolates nothing: no timeout, no memory or CPU-time limit, and a crash takes the caller's process with it. What it checks is
the rest of the contract, so code tested on it fails here where it would fail on ``process://``: the target and its
arguments are pickled before the call, and the result after it is pickled and rebuilt, so a lambda or a result that
could not be sent back is refused, and an exception that could not cross a process boundary is an
:class:`~jasil.providers.IsolationCrashedError`. The pickled bytes and the rebuilt copy are only a check: the target
gets the caller's own objects and the caller the target's, so code that mutates an argument works here and not on
``process://``. A ``MemoryError`` is the caller's own and propagates as itself.

The check is plain :mod:`pickle`, the picklability the contract asks for. ``multiprocessing`` can also hand a child a
socket or a pipe connection by passing its descriptor, but that is outside the contract, and pickling one that way
here would register a duplicate descriptor for a transfer that never comes.
"""

import pickle
from collections.abc import Callable
from multiprocessing.reduction import ForkingPickler

from jasil.providers import IsolationCrashedError


class InlineIsolation:
    """``IsolationProvider`` that calls the target in the caller's thread and enforces no limit."""

    def run[R, *Ts](
        self,
        target: Callable[[*Ts], R],
        /,
        *args: *Ts,
        timeout: float,
        memory_limit: int | None = None,
        cpu_limit: int | None = None,
    ) -> R:
        """Call ``target(*args)`` in this thread, once the call is known to pickle, and return its result.

        Args:
            target: The module-level callable to run.
            *args: Its positional arguments.
            timeout: Checked like ``process://`` checks it, then ignored.
            memory_limit: Checked like ``process://`` checks it, then ignored.
            cpu_limit: Checked like ``process://`` checks it, then ignored.

        Returns:
            What ``target`` returned.

        Raises:
            IsolationCrashedError: When the result, or the exception the target raised, cannot be pickled and
                rebuilt.
            ValueError: When ``timeout``, ``memory_limit`` or ``cpu_limit`` is out of range.
            TypeError: When an argument cannot be pickled.
        """
        # Written so that NaN, for which every comparison is false, is refused too.
        if not 0 < timeout < float("inf"):
            raise ValueError(f"timeout must be a positive, finite number of seconds, not {timeout!r}")
        if memory_limit is not None and (type(memory_limit) is not int or memory_limit <= 0):
            raise ValueError(f"memory_limit must be a positive number of bytes or None, not {memory_limit!r}")
        if cpu_limit is not None and (type(cpu_limit) is not int or cpu_limit <= 0):
            raise ValueError(f"cpu_limit must be a positive whole number of seconds or None, not {cpu_limit!r}")
        pickle.dumps((target, args))
        try:
            result = target(*args)
        except Exception as error:
            try:
                _check_sendable(error)
            except Exception as refusal:
                raise IsolationCrashedError(
                    f"Isolated call to {_name_of(target)} could not send its answer: the exception of type "
                    f"{type(error).__qualname__!r} cannot be pickled and rebuilt ({refusal})"
                ) from error
            raise
        try:
            _check_sendable(result)
        except Exception as refusal:
            raise IsolationCrashedError(
                f"Isolated call to {_name_of(target)} could not send its answer: the result of type "
                f"{type(result).__qualname__!r} cannot be pickled and rebuilt ({refusal})"
            ) from refusal
        return result


def _check_sendable(value: object) -> None:
    """Pickle ``value`` and rebuild it, as a child's answer is pickled in the child and rebuilt in the caller.

    Unpickling calls the same constructor the caller's side of ``process://`` does, so an exception whose
    ``__init__`` does not accept its own ``args`` is refused here too.

    Raises:
        Exception: Whatever pickling or rebuilding raised.
    """
    ForkingPickler.loads(pickle.dumps(value))


def _name_of(target: Callable[..., object]) -> str:
    """Name ``target`` for an error message."""
    return getattr(target, "__qualname__", type(target).__qualname__)
