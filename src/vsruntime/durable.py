"""Make any function a durable step, wherever it is called from.

Agent frameworks call your tools and your model client from inside their own
loop, where there is no context to pass along. Decorate those functions and
they find the context of the handler they are running under:

    @durable_step
    async def search(query: str) -> list: ...

    @durable_step(at_most_once=True)
    async def send_email(to: str, body: str) -> str: ...

Inside a handler each call is journaled: after a crash it returns the recorded
result instead of acting again. Outside a handler the function runs as usual.

Called from inside a step that is already running (a whole agent loop run as
one step, because another program runs the loop), the call is remembered
within that step instead: when the step is tried again, a call with the same
arguments returns what it returned before. See ``Context.memo``.

A cancellation raised out of a decorated function cannot be absorbed by the
code that called it. If a framework turns it into a message for its model and
carries on, the next decorated function raises it again and the invocation
still ends as cancelled.

For a replay to follow the same path, everything that decides what happens
next must be a step. In an agent that means the model call as well as the
tools: wrap both.
"""
from __future__ import annotations

import dataclasses
import functools
import hashlib
import inspect
import json
from typing import Any, Callable

from .context import CONTROL_ERRORS, _IN_STEP, current_context
from .retry import RetryPolicy


def _codec(returns: Any) -> tuple[Callable | None, Callable | None]:
    """How to turn a return type into JSON data and back."""
    if returns is None:
        return None, None
    if hasattr(returns, "model_validate"):                       # pydantic
        return (lambda v: v.model_dump(mode="json")), returns.model_validate
    if dataclasses.is_dataclass(returns):
        return dataclasses.asdict, (lambda d: returns(**d))
    raise TypeError("returns must be a pydantic model or a dataclass; for anything else give encode and decode")


def durable_step(fn: Callable | None = None, *, name: str | None = None, retry: RetryPolicy | None = None,
                 at_most_once: bool = False, timeout: float | None = None, returns: Any = None,
                 encode: Callable[[Any], Any] | None = None, decode: Callable[[Any], Any] | None = None):
    """Decorate a function so each call is one journaled step.

    The result must be JSON data. If it is a pydantic model or a dataclass,
    say so with ``returns=TheType``; for any other type give ``encode`` and
    ``decode``. The other options are those of ``Context.step``.

    The decorated function is always async.
    """

    def decorate(f: Callable):
        step_name = name or getattr(f, "__name__", "step")
        enc, dec = (encode, decode) if (encode or decode) else _codec(returns)

        async def plain(*args, **kwargs):
            result = f(*args, **kwargs)
            return await result if inspect.isawaitable(result) else result

        @functools.wraps(f)
        async def wrapper(*args, **kwargs):
            ctx = current_context()
            if ctx is None:
                return await plain(*args, **kwargs)
            if _IN_STEP.get() or ctx._steps:
                step = ctx._current_step()
                if step is None:
                    return await plain(*args, **kwargs)
                try:
                    said = json.dumps([args, kwargs], sort_keys=True, default=repr)
                except (TypeError, ValueError):
                    said = repr((args, kwargs))
                key = ctx._memo_key(step[0], f"{step_name}:{hashlib.sha256(said.encode()).hexdigest()[:16]}")
                return await ctx.memo(key, functools.partial(plain, *args, **kwargs), at_most_once=at_most_once,
                                      encode=enc, decode=dec)
            ctx._check_escaped()
            try:
                return await ctx.step(step_name, functools.partial(f, *args, **kwargs), retry=retry,
                                      at_most_once=at_most_once, timeout=timeout, encode=enc, decode=dec)
            except CONTROL_ERRORS as exc:
                ctx._escaped(exc)
                raise

        wrapper.__wrapped__ = f
        return wrapper

    return decorate(fn) if fn is not None else decorate
