"""Errors raised by the runtime and by handlers."""
from __future__ import annotations

from typing import Any


class RuntimeFault(Exception):
    """Base class for every error the runtime raises."""


class TerminalError(RuntimeFault):
    """A failure that must not be retried.

    Raise it from a handler or a step to stop retries. It is recorded in the
    journal, so a replay raises it again at the same place, and a handler can
    catch it to undo earlier steps.
    """

    code = "terminal"

    def __init__(self, message: str = "", *, code: str | None = None, data: Any = None):
        super().__init__(message)
        self.message = message
        if code is not None:
            self.code = code
        self.data = data

    def to_json(self) -> dict:
        return {"code": self.code, "message": self.message, "data": self.data}

    @staticmethod
    def from_json(doc: dict | None) -> "TerminalError":
        doc = doc or {}
        cls = _BY_CODE.get(doc.get("code"), TerminalError)
        err = cls(doc.get("message", ""), data=doc.get("data"))
        err.code = doc.get("code", cls.code)
        return err


class StepFailed(TerminalError):
    """A step failed and will not be tried again."""
    code = "step_failed"


class InvocationFailed(TerminalError):
    """An invocation this code waited for did not complete."""
    code = "invocation_failed"


class Cancelled(TerminalError):
    """The invocation was cancelled. Catch it to undo earlier steps."""
    code = "cancelled"


class WaitTimeout(TerminalError):
    """A wait with a time limit ran out."""
    code = "timeout"


class Rejected(TerminalError):
    """A callback or a promise was rejected by whoever answered it."""
    code = "rejected"


_BY_CODE = {c.code: c for c in (TerminalError, StepFailed, InvocationFailed, Cancelled, WaitTimeout, Rejected)}


class OutcomeUnknown(RuntimeFault):
    """Raise from an at-most-once step when it cannot tell whether the action
    happened (for example a send that timed out). The invocation is paused for
    a person to decide; it is never run again by itself."""


class NonDeterminismError(RuntimeFault):
    """On replay the handler asked for something different from what the
    journal recorded. The handler code changed, or it is not deterministic."""


class LeaseLost(RuntimeFault):
    """Another worker took over this invocation; this run must stop."""


class CompensationFailed(TerminalError):
    """A saga failed, and at least one of its undo steps failed as well.
    ``data`` holds the original error under ``cause`` and the undo steps that failed under ``failed``."""


class NotFound(RuntimeFault):
    pass


class NotAllowed(RuntimeFault):
    """The caller is not one of those who may do this."""


class Conflict(RuntimeFault):
    pass


class _Suspend(BaseException):
    """Internal: the invocation is parked until something wakes it."""


class _Retry(BaseException):
    """Internal: run the invocation again after a delay."""

    def __init__(self, delay: float, error: str = ""):
        self.delay = delay
        self.error = error


class _Pause(BaseException):
    """Internal: stop here until a person resumes the invocation."""

    def __init__(self, reason: str = "", stored: bool = False, alert: bool = False):
        self.reason = reason
        self.stored = stored
        self.alert = alert


class _Continue(BaseException):
    """Internal: end this run and start the invocation again with a fresh journal and a new input."""

    def __init__(self, input=None):
        self.input = input
