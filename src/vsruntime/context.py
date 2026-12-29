"""The context a handler receives: every durable operation goes through it.

A handler is ordinary Python. Each operation on the context is written to the
invocation's journal. When the invocation runs again (after a crash, a retry,
or a wait), the handler starts from the top and each operation returns what the
journal recorded instead of acting again, until it reaches the first operation
that has not happened yet.

To wait for several things at once, create futures and pass them to
``wait_any`` or ``wait_all``. Steps started side by side (with
``asyncio.gather``) run at the same time; their places in the journal are
fixed in the order they were started, so a replay reads them back the same.
"""
from __future__ import annotations

import asyncio
import inspect
import json
import random
import sys
import uuid
from contextlib import asynccontextmanager
from contextvars import ContextVar
from functools import partial
from typing import Any, Awaitable, Callable

from .errors import (Cancelled, InvocationFailed, LeaseLost, NonDeterminismError, OutcomeUnknown, Rejected,
                     StepFailed, TerminalError, WaitTimeout, _Continue, _Pause, _Retry, _Suspend)
from . import tracing
from .retry import RetryPolicy


_CURRENT: ContextVar["Context | None"] = ContextVar("vsruntime_context", default=None)
_STEP: ContextVar[tuple | None] = ContextVar("vsruntime_step", default=None)       # (name, tries so far, entry, data)

#: Errors that end or redirect an invocation. Code between a durable function
#: and the handler (an agent framework's tool runner) must not absorb them.
CONTROL_ERRORS = (Cancelled, NonDeterminismError, LeaseLost)


def _being_handled(exc: BaseException) -> bool:
    """True when ``exc`` (or another error of its kind) is the error the calling code is handling
    right now: we were called from inside its ``except`` or ``finally`` block."""
    seen, now = set(), sys.exc_info()[1]
    while now is not None and id(now) not in seen:
        if now is exc or type(now) is type(exc):
            return True
        seen.add(id(now))
        now = now.__cause__ or now.__context__
    return False
_IN_STEP: ContextVar[bool] = ContextVar("vsruntime_in_step", default=False)


def current_context() -> "Context | None":
    """The context of the handler this code is running under, or None outside a handler."""
    return _CURRENT.get()


def _plain(value: Any, what: str) -> Any:
    """Return ``value`` as plain JSON data, or refuse it."""
    try:
        return json.loads(json.dumps(value))
    except (TypeError, ValueError) as exc:
        raise TerminalError(f"{what} is not JSON data: {exc}", code="not_json") from exc


class DurableFuture:
    """Something the invocation can wait for. Await it, or give several to
    ``ctx.wait_any`` / ``ctx.wait_all``."""

    kind = ""

    def __init__(self, ctx: "Context", idx: int, name: str):
        self._ctx = ctx
        self.idx = idx
        self.name = name

    @property
    def _entry(self) -> dict:
        return self._ctx._entries[self.idx]

    @property
    def done(self) -> bool:
        return self._entry["status"] != "pending"

    def __await__(self):
        return self._ctx._await(self).__await__()

    def _wake_at(self) -> float | None:
        return None

    async def _poll(self) -> None:
        raise NotImplementedError

    def _value(self) -> Any:
        raise NotImplementedError

    def _check(self) -> dict:
        e = self._entry
        if e["status"] == "cancelled":
            self._ctx._cancel_seen = True
            raise Cancelled("invocation cancelled")
        return e


class Timer(DurableFuture):
    kind = "sleep"

    def _wake_at(self) -> float | None:
        return self._entry["data"]["wake_at"]

    async def _poll(self) -> None:
        if self._ctx._now() >= self._wake_at():
            await self._ctx._put(self.idx, self.kind, self.name, "done", data=self._entry["data"])

    def _value(self) -> None:
        self._check()
        return None


class SignalFuture(DurableFuture):
    kind = "signal"

    def _wake_at(self) -> float | None:
        return (self._entry["data"] or {}).get("deadline")

    async def _poll(self) -> None:
        c = self._ctx
        data = self._entry["data"]
        e = await c._db(c._store.try_signal, c.invocation_id, c._epoch, self.idx, self.name, data, c._now())
        if e is not None:
            c._entries[self.idx] = e
        elif self._wake_at() is not None and c._now() >= self._wake_at():
            await c._put(self.idx, self.kind, self.name, "done", data=data, value={"timeout": True})

    def _value(self) -> Any:
        v = self._check()["value"]
        if v.get("timeout"):
            raise WaitTimeout(f"nothing arrived for '{self.name}' within the time limit")
        if v.get("error"):
            raise TerminalError.from_json(v["error"])
        return v.get("payload")


class Handle(DurableFuture):
    """A wait on another invocation. ``await handle`` gives its result."""

    kind = "call"

    def __init__(self, ctx: "Context", idx: int, name: str, kind: str = "call"):
        super().__init__(ctx, idx, name)
        self.kind = kind

    @property
    def invocation_id(self) -> str:
        return self._entry["data"]["child_id"]

    @property
    def _owned(self) -> bool:
        return bool(self._entry["data"].get("owned"))

    async def _poll(self) -> None:
        c = self._ctx
        e = await c._db(c._store.try_child, c.invocation_id, c._epoch, self.idx, self.kind, self.name,
                        self._entry["data"], c._now())
        if e is not None:
            c._entries[self.idx] = e

    def _value(self) -> Any:
        v = self._check()["value"]
        if v["status"] == "completed":
            return v["result"]
        err = v.get("error") or {}
        message = err.get("message") or f"invocation {self.invocation_id} ended as {v['status']}"
        raise InvocationFailed(message, data={"invocation_id": self.invocation_id, "status": v["status"], "error": err})


class PromiseFuture(DurableFuture):
    kind = "promise"

    async def _poll(self) -> None:
        c = self._ctx
        e = await c._db(c._store.try_promise, c.invocation_id, c._epoch, self.idx, self.name, c._now())
        if e is not None:
            c._entries[self.idx] = e

    def _value(self) -> Any:
        v = self._check()["value"]
        if v.get("error"):
            raise TerminalError.from_json(v["error"])
        return v.get("value")


class Callback:
    """A one-time address to hand to an outside system or a person.

    Give ``callback.id`` away; whoever holds it answers with
    ``runtime.resolve_callback`` or ``runtime.reject_callback``.
    """

    def __init__(self, ctx: "Context", n: int):
        self._ctx = ctx
        self._name = f"__cb{n}"
        self.id = f"{ctx.invocation_id}.cb{n}"

    async def future(self, timeout: float | None = None) -> SignalFuture:
        return await self._ctx.signal_future(self._name, timeout=timeout)

    async def result(self, timeout: float | None = None) -> Any:
        return await (await self.future(timeout))


class State:
    """Values kept for the key of an entity or a workflow."""

    def __init__(self, ctx: "Context"):
        self._ctx = ctx

    def _need_key(self) -> None:
        if self._ctx.key is None:
            raise TerminalError("state belongs to a key: only entity and workflow handlers have it", code="no_state")

    def _need_write(self) -> None:
        self._need_key()
        if not self._ctx._spec.writes_state:
            raise TerminalError("this handler shares its key with others and may only read state", code="read_only")

    async def get(self, name: str, default: Any = None) -> Any:
        c = self._ctx
        self._need_key()
        async with c._op():
            idx, e = c._next("state_get", name)
            if e is None:
                c._check_pause()
                e, flags = await c._db(c._store.state_read, c.invocation_id, c._epoch, idx, name, c._now())
                c._entries[idx] = e
                c._set_flags(flags)
            return e["value"]["value"] if e["value"]["found"] else default

    async def keys(self) -> list[str]:
        c = self._ctx
        self._need_key()
        async with c._op():
            idx, e = c._next("state_keys", "")
            if e is None:
                c._check_pause()
                e, flags = await c._db(c._store.state_read, c.invocation_id, c._epoch, idx, None, c._now())
                c._entries[idx] = e
                c._set_flags(flags)
            return list(e["value"]["names"])

    async def set(self, name: str, value: Any) -> None:
        await self._write("state_set", name, [("set", name, _plain(value, f"state '{name}'"))])

    async def delete(self, name: str) -> None:
        await self._write("state_delete", name, [("delete", name)])

    async def clear(self) -> None:
        await self._write("state_clear", "", [("clear",)])

    async def _write(self, kind: str, name: str, ops: list) -> None:
        c = self._ctx
        self._need_write()
        async with c._op():
            idx, e = c._next(kind, name)
            if e is None:
                c._check_pause()
                await c._put(idx, kind, name, "done", state_ops=ops)


class Session:
    """A conversation kept under an id. Every call is journaled, so a replay sees the same history."""

    def __init__(self, ctx: "Context", sid: str, retention: float | None = None):
        if not sid or len(sid) > 200:
            raise ValueError("a session id is 1 to 200 characters")
        self._ctx = ctx
        self.id = sid
        self.retention = retention

    async def _read(self, limit: int | None) -> dict:
        c = self._ctx
        async with c._op():
            idx, e = c._next("session_read", self.id)
            if e is None:
                c._check_pause()
                e, flags = await c._db(c._store.session_read_entry, c.invocation_id, c._epoch, idx, self.id, limit, c._now())
                c._entries[idx] = e
                c._set_flags(flags)
            return e["value"]

    async def _write(self, ops: list) -> None:
        c = self._ctx
        async with c._op():
            idx, e = c._next("session_write", self.id)
            if e is None:
                c._check_pause()
                if self.retention is not None:
                    ops = [("retention", self.retention), *ops]
                await c._put(idx, "session_write", self.id, "done", session={"id": self.id, "ops": ops, "retention": self.retention})

    async def history(self, limit: int | None = None) -> dict:
        """``{"summary": text or None, "messages": [...], "count": n}``: the summary of what was folded
        away, and the latest ``limit`` messages (all, if left out)."""
        d = await self._read(limit)
        return {"summary": d["summary"], "messages": [m["message"] for m in d["messages"]], "count": d["count"]}

    async def messages(self, limit: int | None = None) -> list:
        return (await self.history(limit))["messages"]

    async def context(self, limit: int | None = None) -> list:
        """The history as the start of a model's input: the summary (as a system message), then the messages."""
        h = await self.history(limit)
        head = [{"role": "system", "content": "Summary of the earlier conversation:\n" + h["summary"]}] if h["summary"] else []
        return head + h["messages"]

    async def append(self, *messages: dict) -> None:
        """Add messages to the end. Each is a JSON object, for instance ``{"role": "user", "content": "..."}``."""
        if not messages:
            return
        await self._write([("append", [_plain(m, "a session message") for m in messages])])

    async def compact(self, summarize: Callable[..., Any], *, max_messages: int = 40, keep: int = 10) -> bool:
        """When more than ``max_messages`` are kept, fold all but the latest ``keep`` into the summary.

        ``summarize(summary_so_far, old_messages)`` returns the new summary text; it runs as a step, so a
        model call made in it is made once. Returns True when it folded something."""
        if keep >= max_messages:
            raise ValueError("keep must be smaller than max_messages")
        d = await self._read(None)
        if d["count"] <= max_messages:
            return False
        old = d["messages"][:-keep]
        upto = old[-1]["seq"]
        summary = await self._ctx.step(f"session-summary:{self.id}:{upto}", summarize, d["summary"],
                                       [m["message"] for m in old])
        await self._write([("compact", upto, str(summary))])
        return True

    async def clear(self) -> None:
        await self._write([("clear",)])


class Context:
    def __init__(self, worker, row: dict, spec, journal: list[dict]):
        self._worker = worker
        self._rt = worker.runtime
        self._store = self._rt.store
        self._spec = spec
        self._epoch: int = row["epoch"]
        self.invocation_id: str = row["id"]
        self.service: str = row["service"]
        self.handler: str = row["handler"]
        self.namespace: str = row.get("namespace") or "default"
        self._skey: str | None = row["obj_key"]            # the key as stored, namespace in front
        self.key: str | None = None if self._skey is None else self._skey.split("\x1f", 1)[-1]
        self.attempt: int = row["attempt"]
        self.headers: dict = {k: v for k, v in (row.get("headers") or {}).items() if k != tracing.HEADER}
        idem = row.get("idempotency_key")
        self.idempotency_key: str | None = None if idem is None else idem.split("\x1f", 1)[-1]
        self._out: list[dict] = []                         # stream events not yet written
        self._flushing: asyncio.Task | None = None
        self._loop = asyncio.get_running_loop()
        self._parent_id: str | None = row.get("parent_id")
        self._entries: dict[int, dict] = {e["idx"]: e for e in journal}
        self._cursor = 0
        #: How many times this invocation has continued as new (see ``continue_as_new``).
        self.generation: int = int(row.get("generation") or 0)
        #: The tags of the invocation, for search. Add more with ``ctx.tag``.
        self.tags: dict = dict(row.get("tags") or {})
        self._callbacks = self.generation * 100000       # so an old generation's callback ids are never reused
        self._budget: str | None = None                  # why the invocation may not spend more, once known
        self._usage: dict[int, dict] = {}                # tokens and cost to be written with a step's next entry
        self._serial = asyncio.Lock()
        self._inflight: set = set()
        self._released = False       # set once this run has let go of the invocation
        self._swallowed: BaseException | None = None      # a control error a durable function raised; see _escaped
        self._steps: dict[int, tuple] = {}                # steps whose action is running now: entry -> (name, data)
        self._step_fault: dict[int, BaseException] = {}   # an unknown outcome inside a running step
        self._memo_locks: dict[tuple, asyncio.Lock] = {}
        self._memo_counts: dict[int, dict] = {}
        self._memo_write = asyncio.Lock()
        #: The version of the handler this invocation runs on.
        self.version: str = spec.version
        self._cancel = bool(row["cancel_requested"])
        self._cancel_seen = any(e["status"] == "cancelled" for e in journal)
        self._pause = bool(row["pause_requested"])
        self._pause_reason = row.get("pause_reason") or ""
        #: Random numbers that come out the same on every replay.
        self.random = random.Random(self.invocation_id)
        self.state = State(self)

    # ------------------------------------------------------------ plumbing

    def _now(self) -> float:
        return self._rt.clock()

    async def _db(self, fn, *args, **kwargs):
        return await asyncio.to_thread(partial(fn, *args, **kwargs))

    def _set_flags(self, flags: dict) -> None:
        self._cancel = self._cancel or flags["cancel"]
        self._pause = flags["pause"]
        if flags.get("budget"):
            self._budget = flags["budget"]

    async def _put(self, idx: int, kind: str, name: str, status: str, **kw) -> dict:
        if kind == "step":
            used, loose = self._usage.pop(idx, None), self._usage.pop(-1, None)
            if used or loose:
                kw["usage"] = {k: (used or {}).get(k, 0) + (loose or {}).get(k, 0) for k in ("in", "out", "cost")}
        entry, flags = await self._db(self._store.put_entry, self.invocation_id, self._epoch, idx, kind, name,
                                      status, self._now(), **kw)
        self._entries[idx] = entry
        self._set_flags(flags)
        return entry

    @asynccontextmanager
    async def _op(self):
        """Operations take their place in the journal one at a time, in the
        order they were asked for: first come, first served, which is the same
        order on every replay."""
        if _IN_STEP.get():
            raise RuntimeError("code inside a step cannot use the context: a step is one action, "
                               "and what it does is not journaled piece by piece")
        if self._released:
            raise asyncio.CancelledError()      # a task left over from a run that has already let go
        if self._swallowed is not None and _being_handled(self._swallowed):
            self._swallowed = None              # the handler caught it and is acting on it
        async with self._serial:
            yield

    def _escaped(self, exc: BaseException) -> None:
        """Remember a control error raised out of a durable function.

        The caller may be a framework that turns any error from a tool into a
        message for its model and carries on. Until the handler itself is seen
        handling the error, every later durable function raises it again, and
        the invocation ends by it whatever the handler returns.
        """
        self._swallowed = exc

    def _check_escaped(self) -> None:
        exc = self._swallowed
        if exc is None:
            return
        if _being_handled(exc):
            self._swallowed = None
            return
        raise exc

    def _next(self, kind: str, name: str) -> tuple[int, dict | None]:
        idx = self._cursor
        self._cursor += 1
        e = self._entries.get(idx)
        if e is not None and (e["kind"] != kind or e["name"] != name):
            raise NonDeterminismError(
                f"entry {idx} of {self.invocation_id}: the journal recorded {e['kind']} '{e['name']}' "
                f"but the handler (version {self.version}) now asks for {kind} '{name}'. The handler's code "
                f"changed after this invocation started. Keep the old code registered under its version "
                f"(current=False) beside the new one, or guard the change with ctx.patched(); to run this "
                f"one again from the start on the new code, restart it."
            )
        return idx, e

    def _check_pause(self) -> None:
        if self._pause:
            raise _Pause(self._pause_reason or "paused by an operator")
        if self._budget and not self._cancel_seen:
            raise _Pause(self._budget, alert=True)

    async def _gate(self, idx: int, kind: str, name: str, data: Any = None) -> None:
        """Before acting: stop here if an operator asked for a pause or a cancel."""
        self._check_pause()
        if self._cancel and not self._cancel_seen:
            await self._put(idx, kind, name, "cancelled", data=data)
            self._cancel_seen = True
            raise Cancelled("invocation cancelled")

    def _settled(self, e: dict | None) -> dict | None:
        if e is None or e["status"] == "pending":
            return None
        if e["status"] == "cancelled":
            self._cancel_seen = True
            raise Cancelled("invocation cancelled")
        if e["status"] == "failed":
            raise TerminalError.from_json(e["error"])
        return e

    @property
    def cancelled(self) -> bool:
        """True once this invocation's cancellation has been raised in the handler.
        Steps still work after that, so the handler can undo what it did."""
        return self._cancel_seen

    @property
    def replaying(self) -> bool:
        """True while the handler is passing operations that already happened."""
        e = self._entries.get(self._cursor)
        return e is not None and e["status"] != "pending"

    # ---------------------------------------------------------------- steps

    async def step(self, name: str, fn: Callable[..., Any], *args, retry: RetryPolicy | None = None,
                   at_most_once: bool = False, timeout: float | None = None,
                   encode: Callable[[Any], Any] | None = None, decode: Callable[[Any], Any] | None = None,
                   **kwargs) -> Any:
        """Run ``fn`` once and remember its result.

        Put every action with an outside effect, and anything not
        deterministic, in a step. The result must be JSON data; for anything
        else give ``encode`` (result to JSON data) and ``decode`` (back again).

        A failing step is tried again under ``retry``. When the tries run out
        it raises ``StepFailed``, which the handler can catch.

        ``at_most_once=True`` is for actions that must never happen twice (a
        send, a payment). The step is marked as started before it runs. If the
        process dies before the result is recorded, nobody can know whether the
        action happened, so the invocation is paused for a person to decide
        (``runtime.resolve_step``). A failure is not retried.
        """
        async with self._op():
            idx, e = self._next("step", name)
            done = self._settled(e)
            if done is not None:
                return decode(done["value"]) if decode else done["value"]
            data = dict((e or {}).get("data") or {"attempts": 0})
            if data.get("started"):
                raise await self._unknown(name, idx)
            await self._gate(idx, "step", name, data)
            running = asyncio.get_running_loop().create_future()
            self._inflight.add(running)
        # The step's place in the journal is now fixed, so the action itself runs
        # outside the queue: steps started side by side run at the same time.
        try:
            policy = retry or self._worker.step_retry
            while True:
                if at_most_once:
                    data["started"] = True
                    await self._put(idx, "step", name, "pending", data=data)
                try:
                    mark = _STEP.set((name, data.get("attempts", 0), idx, data))
                    self._steps[idx] = (name, data)
                    self._memo_counts.pop(idx, None)
                    try:
                        with tracing.step_span(name, idx, data.get("attempts", 0)):
                            try:
                                result = await self._invoke(fn, args, kwargs, timeout)
                            except Exception:
                                if idx in self._step_fault:      # whatever the code around it made of it
                                    raise self._step_fault[idx] from None
                                raise
                            if idx in self._step_fault:
                                raise self._step_fault[idx]
                    finally:
                        _STEP.reset(mark)
                        self._steps.pop(idx, None)
                        await self._flush()
                    value = _plain(encode(result) if encode else result, f"the result of step '{name}'")
                except OutcomeUnknown as unknown:
                    inner = getattr(self._step_fault.pop(idx, None), "memo", None)
                    async with self._memo_write:
                        if inner is None:
                            data["started"] = True
                        await self._put(idx, "step", name, "pending", data=_plain(data, "the step's record"))
                    raise await self._unknown(name, idx, inner) from None
                except TerminalError as exc:
                    await self._put(idx, "step", name, "failed", data=data, error=exc.to_json())
                    raise
                except Exception as exc:
                    data["attempts"] = data.get("attempts", 0) + 1
                    data["last_error"] = repr(exc)[:500]
                    if at_most_once or not policy.allows(data["attempts"], exc):
                        err = StepFailed(f"step '{name}' failed after {data['attempts']} "
                                         f"{'try' if data['attempts'] == 1 else 'tries'}: {exc!r}"[:1000])
                        await self._put(idx, "step", name, "failed", data=data, error=err.to_json())
                        raise err from exc
                    await self._put(idx, "step", name, "pending", data=data)
                    delay = policy.delay(data["attempts"])
                    if delay <= self._worker.inline_wait:
                        await asyncio.sleep(delay)
                        continue
                    raise _Retry(delay, data["last_error"]) from None
                else:
                    await self._put(idx, "step", name, "done", data=data, value=value)
                    self._worker.count("steps")
                    return decode(value) if decode else value
        finally:
            self._inflight.discard(running)
            running.set_result(None)

    # ------------------------------------------------------------- streaming

    def emit(self, data: Any) -> None:
        """Send something to whoever is watching this invocation, now.

        Use it for partial output: the words of a model's answer as they
        arrive, progress, intermediate results. Watchers read it with
        ``runtime.stream(id)`` or ``GET /v1/invocations/{id}/stream``.

        It is an ordinary function and may be called anywhere, inside a step
        included. A stream is a live view and not part of the journal: a step
        that is tried again sends its events again, marked with the step's
        name and the number of the try, so a watcher can drop the earlier
        ones. Outside a step, nothing is sent while the handler is replaying.
        """
        data = _plain(data, "a stream event")
        step = _STEP.get()
        if step is None and self.replaying:
            return
        item = {"step": step[0] if step else None, "attempt": step[1] if step else 0, "data": data}
        try:
            on_loop = asyncio.get_running_loop() is self._loop
        except RuntimeError:
            on_loop = False
        if on_loop:
            self._queue(item)
        else:                                   # called from a step that runs in a thread
            self._loop.call_soon_threadsafe(self._queue, item)

    def _queue(self, item: dict) -> None:
        self._out.append(item)
        if self._flushing is None or self._flushing.done():
            self._flushing = self._loop.create_task(self._flush_soon())

    async def _flush_soon(self) -> None:
        await asyncio.sleep(0.05)               # gather what arrives close together into one write
        try:
            await self._write_out()
        except Exception:
            pass                                # the stream is best effort; the journal is what counts

    async def _write_out(self) -> None:
        while self._out:
            items, self._out = self._out, []
            await self._db(self._store.stream_write, self.invocation_id, self._epoch, items, self._now())

    async def _flush(self) -> None:
        """Write out what has been emitted so far."""
        await asyncio.sleep(0)                  # let events handed over from threads arrive
        try:
            await self._write_out()
        except Exception:
            pass

    def record_usage(self, model: str | None = None, *, input_tokens: int = 0, output_tokens: int = 0,
                     cost: float | None = None) -> None:
        """Note what a model call used. Call it inside the step that made the
        call, so it is counted when the call really happens and not again on a
        replay. The counts go on the step's trace span and into the worker's
        metrics; with prices set on the runtime, so does the cost."""
        if cost is None and model in self._rt.prices:
            price_in, price_out = self._rt.prices[model]
            cost = (input_tokens * price_in + output_tokens * price_out) / 1_000_000
        tracing.usage(model, input_tokens, output_tokens, cost)
        step = _STEP.get()
        mine = self._usage.setdefault(step[2] if step else -1, {"in": 0, "out": 0, "cost": 0.0})
        mine["in"] += int(input_tokens)
        mine["out"] += int(output_tokens)
        mine["cost"] += float(cost or 0.0)
        self._worker.count("tokens_in", int(input_tokens))
        self._worker.count("tokens_out", int(output_tokens))
        if cost is not None:
            self._worker.cost += cost

    # ------------------------------------------------ actions inside a step

    def _current_step(self) -> tuple | None:
        """(entry, name, data) of the step this code is running in."""
        s = _STEP.get()
        if s is not None and s[2] in self._steps:
            return s[2], s[0], s[3]
        if len(self._steps) == 1:               # called from a task that was started outside the step
            idx, (name, data) = next(iter(self._steps.items()))
            return idx, name, data
        return None

    def _memo_key(self, idx: int, base: str) -> str:
        """A key for the nth use of ``base`` in this try of the step."""
        counts = self._memo_counts.setdefault(idx, {})
        counts[base] = counts.get(base, 0) + 1
        return base if counts[base] == 1 else f"{base}#{counts[base]}"

    async def memo(self, key: str, fn: Callable[..., Any], *args, at_most_once: bool = False,
                   encode: Callable[[Any], Any] | None = None, decode: Callable[[Any], Any] | None = None,
                   **kwargs) -> Any:
        """Inside a running step: run ``fn`` once under ``key`` and remember its result.

        A step is one action, and when it is tried again it starts over. Where
        a step is long and made of parts (an agent loop that another program
        runs, calling your tools), ``memo`` records each part as it finishes.
        When the step runs again, a part whose key is already recorded returns
        its result without acting.

        Parts are found by key, not by position, because the code around them
        may take a different path on the next try. A failure that is a
        ``TerminalError`` is recorded and raised again the same way; any other
        failure is not recorded, and the part runs again with the step.

        ``at_most_once=True`` marks the part as started before it runs. If the
        process dies before its result is recorded, the invocation pauses for a
        person to decide (``runtime.resolve_step(..., memo=key)``).
        """
        step = self._current_step()
        if step is None:
            raise RuntimeError("ctx.memo is for code inside a running step; outside a step use ctx.step")
        idx, name, data = step
        key = str(key)
        async with self._memo_locks.setdefault((idx, key), asyncio.Lock()):     # asked twice at once: act once
            done = (data.get("memo") or {}).get(key)
            if done is not None:
                if done.get("error"):
                    raise TerminalError.from_json(done["error"])
                return decode(done["value"]) if decode else done["value"]
            if key in (data.get("memo_started") or ()):
                raise self._memo_fault(idx, key, f"'{key}' was started but its outcome was not recorded")
            if at_most_once:
                data.setdefault("memo_started", []).append(key)
                await self._memo_put(idx, name, data)
            record: dict
            try:
                result = await self._invoke(fn, args, kwargs, None)
                record = {"value": _plain(encode(result) if encode else result, f"the result of '{key}'")}
            except OutcomeUnknown as exc:
                if key not in data.setdefault("memo_started", []):
                    data["memo_started"].append(key)
                raise self._memo_fault(idx, key, str(exc)) from None
            except CONTROL_ERRORS:
                raise
            except TerminalError as exc:
                record = {"error": exc.to_json()}
            except Exception as exc:
                if not at_most_once:
                    raise                               # not recorded: it runs again when the step does
                record = {"error": StepFailed(f"'{key}' failed: {exc!r}"[:1000]).to_json()}
            data.setdefault("memo", {})[key] = record
            if key in (data.get("memo_started") or ()):
                data["memo_started"].remove(key)
            await self._memo_put(idx, name, data)
            if record.get("error"):
                raise TerminalError.from_json(record["error"])
            return decode(record["value"]) if decode else record["value"]

    def _memo_fault(self, idx: int, key: str, message: str) -> OutcomeUnknown:
        fault = OutcomeUnknown(message)
        fault.memo = key
        self._step_fault.setdefault(idx, fault)
        return self._step_fault[idx]

    async def _memo_put(self, idx: int, name: str, data: dict) -> None:
        async with self._memo_write:            # one write at a time, each carrying everything recorded so far
            await self._put(idx, "step", name, "pending", data=_plain(data, "the step's record"))

    async def _drain(self) -> None:
        """Wait for steps that are still running in other tasks."""
        while self._inflight:
            await asyncio.wait(list(self._inflight))

    # ----------------------------------------------- search, long runs, people

    async def tag(self, name: str | dict, value: Any = None) -> None:
        """Label this invocation so it can be found: ``await ctx.tag("customer", "acme")`` or ``ctx.tag({...})``.
        Tags are searchable and are not encrypted: keep secrets out of them. Calls this invocation
        makes afterwards carry them."""
        from .store.features import check_tags
        tags = check_tags(name if isinstance(name, dict) else {name: value})
        async with self._op():
            idx, e = self._next("tag", ",".join(sorted(tags)))
            if e is None:
                self._check_pause()
                await self._put(idx, "tag", ",".join(sorted(tags)), "done", tags=tags)
            self.tags.update(tags)

    @property
    def history_length(self) -> int:
        """How many journal entries this run has used so far. A long-lived handler asks whether it is time
        to ``continue_as_new``."""
        return self._cursor

    async def continue_as_new(self, input: Any = None) -> None:
        """End this run and start the invocation again, with a fresh journal and ``input``.

        Use it where a handler loops for months: each pass adds to the journal, and a replay reads all of
        it. The invocation keeps its id, its key, its state and its promises, so a caller waiting for
        its result goes on waiting, and signals not yet taken stay for the new run. What the handler
        needs to carry over goes in ``input`` (or in state). Wait for what the run started before it
        continues; nothing here stops the old run's children from ending later.
        """
        self._check_pause()
        raise _Continue(_plain(input, "the new input"))

    async def approval(self, title: str, *, assignees: list | tuple | str = (), detail: Any = None,
                       escalation: list | None = None, timeout: float | None = None,
                       name: str = "approval") -> dict:
        """Ask people to decide something, and wait for the answer.

        The request appears in the approvals inbox (``runtime.approvals``, the console, notices to Slack,
        Teams and email). ``assignees`` are who may decide it (names or groups; nobody in particular
        means anyone who may act). ``escalation=[{"after": 3600, "to": ["managers"]}]`` adds people when
        nobody has answered after that many seconds. Returns ``{"approved", "decision", "by",
        "comment", "at"}``; raises ``WaitTimeout`` when ``timeout`` runs out first.
        """
        who = [assignees] if isinstance(assignees, str) else [str(a) for a in assignees]
        levels = []
        for lv in escalation or []:
            to = [lv["to"]] if isinstance(lv["to"], str) else [str(x) for x in lv["to"]]
            if lv["after"] <= 0 or not to:
                raise ValueError("an escalation step has a positive 'after' (seconds) and someone in 'to'")
            levels.append({"after": float(lv["after"]), "to": to})
        async with self._op():
            idx, e = self._next("approval", name)
            if e is None:
                self._check_pause()
                a = {"id": f"{self.invocation_id}:{self.generation}:{idx}", "signal": f"__approval:{self.generation}:{idx}",
                     "title": str(title), "assignees": who, "detail": _plain(detail, "the approval's detail"),
                     "escalation": levels, "due_at": self._now() + timeout if timeout else None}
                e = await self._put(idx, "approval", name, "done", data={"id": a["id"], "signal": a["signal"]}, approval=a)
            info = e["data"]
        try:
            return await self.wait_signal(info["signal"], timeout=timeout)
        except WaitTimeout:
            await self._db(self._store.expire_approval, info["id"], self._now())
            raise

    def session(self, session_id: str, *, retention: float | None = None) -> "Session":
        """A durable conversation: history kept under an id (a user, a case), summarised when it grows.
        ``retention`` is how many seconds it is kept after its last change."""
        return Session(self, str(session_id), retention)

    def saga(self) -> "Saga":
        """Steps with an undo each, run in reverse if the block fails or is cancelled::

            async with ctx.saga() as saga:
                charge = await saga.step("charge", charge_card, order, undo=refund)
                await saga.step("reserve", reserve_stock, order, undo=release_stock)
        """
        from .saga import Saga
        return Saga(self)

    async def patched(self, name: str) -> bool:
        """Guard a change to a handler so invocations already in flight keep their old path.

            if await ctx.patched("fraud-check"):
                await ctx.step("fraud check", check)      # new code
            ...

        An invocation that reaches this line for the first time takes the new
        path and remembers it. One that had already passed this point before
        the change was deployed gets False, every time it replays. Once no
        invocation from before the change is left, the guard can be removed.
        """
        async with self._op():
            e = self._entries.get(self._cursor)
            if e is not None and e["kind"] == "patch" and e["name"] == name:
                self._cursor += 1
                return True
            if e is not None:
                return False              # replaying a journal written before this change
            self._check_pause()
            idx = self._cursor
            self._cursor += 1
            await self._put(idx, "patch", name, "done")
            return True

    async def _unknown(self, name: str, idx: int, memo: str | None = None) -> _Pause:
        if memo is None:
            reason = (f"step '{name}' (entry {idx}) was started but its outcome was not recorded; "
                      f"decide with resolve_step: complete, fail or retry")
        else:
            reason = (f"'{memo}' inside step '{name}' (entry {idx}) was started but its outcome was not recorded; "
                      f"decide with resolve_step and memo='{memo}': complete, fail or retry")
        await self._db(self._store.pause_running, self.invocation_id, self._epoch, reason, self._now())
        return _Pause(reason, stored=True)

    @staticmethod
    async def _invoke(fn, args, kwargs, timeout):
        token = _IN_STEP.set(True)
        try:
            if inspect.iscoroutinefunction(fn):
                coro = fn(*args, **kwargs)
                return await (asyncio.wait_for(coro, timeout) if timeout else coro)
            result = await asyncio.wait_for(asyncio.to_thread(partial(fn, *args, **kwargs)), timeout)
            if inspect.isawaitable(result):
                result = await (asyncio.wait_for(result, timeout) if timeout else result)
            return result
        finally:
            _IN_STEP.reset(token)

    async def now(self) -> float:
        """The current time, recorded so a replay sees the same time."""
        return await self.step("ctx.now", self._now)

    def uuid(self) -> str:
        """A random id that is the same on every replay."""
        return str(uuid.UUID(int=self.random.getrandbits(128), version=4))

    # ---------------------------------------------------------------- waits

    async def _await(self, fut: DurableFuture) -> Any:
        async with self._op():
            if not fut.done:
                async def cancel():
                    await self._put(fut.idx, fut.kind, fut.name, "cancelled", data=fut._entry["data"])
                await self._block([fut], False, cancel)
            return fut._value()

    async def _block(self, futs: list[DurableFuture], need_all: bool, on_cancel: Callable[[], Awaitable]) -> None:
        """Return when one (or all) of the futures is settled; otherwise park the invocation."""
        while True:
            self._check_pause()
            if self._cancel and not self._cancel_seen:
                await on_cancel()
                self._cancel_seen = True
                raise Cancelled("invocation cancelled")
            for f in futs:
                if not f.done:
                    await f._poll()
            pending = [f for f in futs if not f.done]
            if not pending or (not need_all and len(pending) < len(futs)):
                return
            now = self._now()
            timers = [w for w in (f._wake_at() for f in pending) if w is not None]
            wake = min(timers) if timers else None
            if wake is not None and wake - now <= self._worker.inline_wait:
                await asyncio.sleep(max(0.0, wake - now))
                continue
            children = [f.invocation_id for f in pending if isinstance(f, Handle)]
            if any(isinstance(f, Handle) and not f._owned for f in pending):
                # Nobody wakes us for an invocation we did not start: look again shortly.
                recheck = now + self._worker.recheck_interval
                wake = recheck if wake is None else min(wake, recheck)
            await self._drain()         # let steps running in other tasks record their results first
            parked = await self._db(
                self._store.suspend, self.invocation_id, self._epoch, wake, now,
                signals=[f.name for f in pending if isinstance(f, SignalFuture)],
                children=children,
                promises=[f.name for f in pending if isinstance(f, PromiseFuture)],
                key=(self.service, self._skey) if self._skey is not None else None,
            )
            if parked:
                raise _Suspend()

    async def timer(self, seconds: float, name: str = "sleep") -> Timer:
        """A future that settles after ``seconds``. The wait survives restarts and holds no worker."""
        async with self._op():
            idx, e = self._next("sleep", name)
            if e is None:
                self._check_pause()
                await self._put(idx, "sleep", name, "pending", data={"wake_at": self._now() + max(0.0, seconds)})
            return Timer(self, idx, name)

    async def sleep(self, seconds: float, name: str = "sleep") -> None:
        await (await self.timer(seconds, name))

    async def signal_future(self, name: str, timeout: float | None = None) -> SignalFuture:
        """A future for the next signal called ``name`` sent to this invocation."""
        async with self._op():
            idx, e = self._next("signal", name)
            if e is None:
                self._check_pause()
                data = {"deadline": self._now() + timeout} if timeout is not None else {}
                await self._put(idx, "signal", name, "pending", data=data)
            return SignalFuture(self, idx, name)

    async def wait_signal(self, name: str, timeout: float | None = None) -> Any:
        """Wait for a signal and return its payload. Raises ``WaitTimeout`` when the time limit runs out.

        Signals sent before the handler asks are kept, and are handed out in the order they arrived.
        """
        return await (await self.signal_future(name, timeout))

    def callback(self) -> Callback:
        """Make a one-time address an outside system or a person can answer."""
        n = self._callbacks
        self._callbacks += 1
        return Callback(self, n)

    async def wait_any(self, *futures: DurableFuture) -> int:
        """Wait until one of the futures settles and return its position."""
        async with self._op():
            idx, e = self._next("any", "")
            done = self._settled(e)
            if done is not None:
                return done["value"]
            await self._gate(idx, "any", "")

            async def cancel():
                await self._put(idx, "any", "", "cancelled")
            await self._block(list(futures), False, cancel)
            winner = next(i for i, f in enumerate(futures) if f.done)
            await self._put(idx, "any", "", "done", value=winner)
            return winner

    async def wait_all(self, *futures: DurableFuture) -> list:
        """Wait until every future settles and return their results in order.
        Raises the first failure among them."""
        async with self._op():
            idx, e = self._next("all", "")
            if self._settled(e) is None:
                await self._gate(idx, "all", "")

                async def cancel():
                    await self._put(idx, "all", "", "cancelled")
                await self._block(list(futures), True, cancel)
                await self._put(idx, "all", "", "done")
            return [f._value() for f in futures]

    # ------------------------------------------------- calling other handlers

    async def spawn(self, target, input: Any = None, *, key: str | None = None, delay: float | None = None,
                    idempotency_key: str | None = None, headers: dict | None = None,
                    limits: list | tuple | None = None) -> Handle:
        """Start another handler and return a handle to await later. Use it to run several calls side by side."""
        spec = await self._rt._resolve(target)
        name = f"{spec.service}.{spec.name}"
        async with self._op():
            idx, e = self._next("call", name)
            if e is None:
                self._check_pause()
                inv = self._rt._new_invocation(spec, input, key, idempotency_key, delay, headers,
                                               parent_id=self.invocation_id, limits=limits, namespace=self.namespace,
                                               tags=self.tags)
                await self._put(idx, "call", name, "pending", child=inv)
            return Handle(self, idx, name)

    async def call(self, target, input: Any = None, *, key: str | None = None,
                   idempotency_key: str | None = None, headers: dict | None = None,
                   limits: list | tuple | None = None) -> Any:
        """Call another handler and wait for its result. Raises ``InvocationFailed`` if it does not complete."""
        return await (await self.spawn(target, input, key=key, idempotency_key=idempotency_key, headers=headers,
                                       limits=limits))

    async def send(self, target, input: Any = None, *, key: str | None = None, delay: float | None = None,
                   idempotency_key: str | None = None, headers: dict | None = None,
                   limits: list | tuple | None = None) -> str:
        """Start another handler without waiting for it, now or after ``delay`` seconds. Returns its id."""
        spec = await self._rt._resolve(target)
        name = f"{spec.service}.{spec.name}"
        async with self._op():
            idx, e = self._next("send", name)
            if e is None:
                self._check_pause()
                inv = self._rt._new_invocation(spec, input, key, idempotency_key, delay, headers, parent_id=None,
                                               limits=limits, namespace=self.namespace, tags=self.tags)
                e = await self._put(idx, "send", name, "done", child=inv)
            return e["value"]["id"]

    async def attach(self, invocation_id: str) -> Handle:
        """A handle on an invocation that already exists, to await its result."""
        async with self._op():
            idx, e = self._next("attach", invocation_id)
            if e is None:
                self._check_pause()
                await self._put(idx, "attach", invocation_id, "pending",
                                data={"child_id": invocation_id, "owned": False})
            return Handle(self, idx, invocation_id, kind="attach")

    async def signal(self, invocation_id: str, name: str, payload: Any = None) -> None:
        """Send a signal to another invocation, exactly once."""
        await self._signal_out(invocation_id, name, {"payload": _plain(payload, "the signal payload")})

    async def resolve_callback(self, callback_id: str, value: Any = None) -> None:
        inv_id, name = self._rt._parse_callback(callback_id)
        await self._signal_out(inv_id, name, {"payload": _plain(value, "the callback value")})

    async def reject_callback(self, callback_id: str, message: str = "rejected") -> None:
        inv_id, name = self._rt._parse_callback(callback_id)
        await self._signal_out(inv_id, name, {"error": Rejected(message).to_json()})

    async def _signal_out(self, inv_id: str, name: str, body: dict) -> None:
        async with self._op():
            idx, e = self._next("signal_out", name)
            if e is None:
                self._check_pause()
                await self._put(idx, "signal_out", name, "done", data={"to": inv_id},
                                signal={"to": inv_id, "name": name, **body})

    # ------------------------------------------------------------- promises

    def _need_key(self) -> None:
        if self.key is None:
            raise TerminalError("promises belong to a workflow key", code="no_key")

    async def promise_future(self, name: str) -> PromiseFuture:
        """A future for a named promise of this workflow key. Any handler of the same key can settle it."""
        self._need_key()
        async with self._op():
            idx, e = self._next("promise", name)
            if e is None:
                self._check_pause()
                await self._put(idx, "promise", name, "pending")
            return PromiseFuture(self, idx, name)

    async def promise(self, name: str) -> Any:
        """Wait for a named promise and return its value. Raises ``Rejected`` if it was rejected."""
        return await (await self.promise_future(name))

    async def resolve_promise(self, name: str, value: Any = None) -> None:
        await self._settle_promise(name, _plain(value, f"promise '{name}'"), None)

    async def reject_promise(self, name: str, message: str = "rejected") -> None:
        await self._settle_promise(name, None, Rejected(message).to_json())

    async def _settle_promise(self, name: str, value: Any, error: dict | None) -> None:
        self._need_key()
        async with self._op():
            idx, e = self._next("promise_settle", name)
            if e is None:
                self._check_pause()
                ok = await self._db(self._store.resolve_promise, self.service, self._skey, name, value, error,
                                    self._now(), f"{self.invocation_id}:{idx}")
                e = await self._put(idx, "promise_settle", name, "done", value={"ok": ok})
            if not e["value"]["ok"]:
                raise TerminalError(f"promise '{name}' was already settled", code="already_settled")

    async def peek_promise(self, name: str) -> tuple[bool, Any]:
        """Look at a promise without waiting: (settled, value). A rejected promise raises."""
        self._need_key()
        async with self._op():
            idx, e = self._next("promise_peek", name)
            if e is None:
                self._check_pause()
                found = await self._db(self._store.peek_promise, self.service, self._skey, name)
                e = await self._put(idx, "promise_peek", name, "done", value={"found": found})
            found = e["value"]["found"]
            if found is None:
                return False, None
            if found.get("error"):
                raise TerminalError.from_json(found["error"])
            return True, found.get("value")
