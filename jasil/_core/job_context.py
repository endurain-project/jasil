"""The signal a running durable job can read: has its lease been lost?

A worker cannot stop a handler, but it can tell it to stop. While a job runs, the
runner binds an event to the handler's context; the worker's heartbeat sets it
when this worker no longer holds the job (the row was requeued and may be running
elsewhere), when the job outran ``jobs.max_runtime_seconds``, or when renewal has
failed for so long that the lease must be assumed gone.

Lives in ``_core`` so a backend (mail, say) can read it without importing the
jobs package, which touches the ORM at import. Pure: no I/O, no infrastructure.

A ``ContextVar`` does not follow work a handler hands to its own threads unless
the handler copies the context (``contextvars.copy_context()``).
"""

import contextvars
import threading
from collections.abc import Generator
from contextlib import contextmanager

__all__ = ["LeaseLostError", "job_lease", "lease_lost", "raise_if_lease_lost"]

_lease_lost: contextvars.ContextVar[threading.Event | None] = contextvars.ContextVar(
    "jasil_job_lease_lost", default=None
)


class LeaseLostError(Exception):
    """Raised by :func:`raise_if_lease_lost` to end a handler whose job lost its lease before the work was done.

    The runner treats it as any other failure: the job is retried with backoff, or left alone when another
    worker has taken it.
    """


def lease_lost() -> bool:
    """Whether the durable job running in this context has lost its lease.

    A handler with work left must not answer True by returning: this worker may still hold the claim (the
    job outran ``jobs.max_runtime_seconds``, or its renewals failed), and a normal return then marks the job
    completed. :func:`raise_if_lease_lost` ends the handler safely; use this one to clean up first.

    Returns:
        True once the lease is gone. Always False outside a durable job.
    """
    event = _lease_lost.get()
    return event is not None and event.is_set()


def raise_if_lease_lost() -> None:
    """End the handler if the durable job running in this context has lost its lease.

    A handler that loops, or has several side effects, calls this between units of work. The job is then
    retried, unless another worker has taken it and is running it already. Does nothing while the lease is
    held, and outside a durable job.

    Raises:
        LeaseLostError: Once the lease is gone.
    """
    if lease_lost():
        raise LeaseLostError("the job's lease was lost before the handler finished")


@contextmanager
def job_lease(lost: threading.Event) -> Generator[None]:
    """Bind ``lost`` as the lease-lost signal of the enclosed handler call.

    Args:
        lost: The event the worker's heartbeat sets when the lease is lost.
    """
    token = _lease_lost.set(lost)
    try:
        yield
    finally:
        _lease_lost.reset(token)
