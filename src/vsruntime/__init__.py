"""VS Agent Runtime: durable execution for agents and backends.

Handlers are ordinary async Python. Every step they take is written to a
journal, so an invocation survives crashes and restarts, waits for days
without holding a worker, and carries on where it stopped.
"""
from .context import Callback, Context, DurableFuture, Handle, Session, current_context
from .saga import Saga
from .durable import durable_step
from .errors import (Cancelled, CompensationFailed, Conflict, InvocationFailed, LeaseLost, NonDeterminismError, NotAllowed, NotFound,
                     OutcomeUnknown, Rejected, RuntimeFault, StepFailed, TerminalError, WaitTimeout)
from .retry import NO_RETRY, RetryPolicy
from .runtime import Runtime, acting_as
from .store import open_store
from .worker import Worker

__version__ = "0.4.0"

__all__ = [
    "Runtime", "acting_as", "Worker", "Context", "current_context", "durable_step", "DurableFuture", "Handle", "Callback", "Session", "Saga", "CompensationFailed", "NotAllowed", "RetryPolicy", "NO_RETRY",
    "open_store", "RuntimeFault", "TerminalError", "StepFailed", "InvocationFailed", "Cancelled",
    "WaitTimeout", "Rejected", "OutcomeUnknown", "NonDeterminismError", "LeaseLost", "NotFound", "Conflict",
    "__version__",
]
