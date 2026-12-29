"""The worker: takes due invocations from the store and runs their handlers."""
from __future__ import annotations

import asyncio
import logging
import os
import socket
import time
import uuid
from functools import partial

from . import tracing
from .context import _CURRENT, Context, _plain
from .errors import (Cancelled, LeaseLost, NonDeterminismError, TerminalError, _Continue, _Pause, _Retry, _Suspend)
from .retry import RetryPolicy

log = logging.getLogger("vsruntime")


class Worker:
    """Runs handlers.

    Start as many workers as you like, in one process or many, on one machine
    or many: each invocation is run by one of them at a time. If a worker dies,
    its invocations are taken over by another once the lease runs out.

    concurrency       how many invocations this worker runs at once
    poll_interval     how often it looks for due work, in seconds
    lease_seconds     how long a silent worker keeps an invocation
    step_retry        the retry policy for steps that do not name one
    inline_wait       waits and retry delays up to this long are slept in
                      place; longer ones park the invocation and free the slot
    recheck_interval  how often to look again at an invocation this one waits
                      for but did not start
    """

    def __init__(self, runtime, *, concurrency: int = 20, poll_interval: float = 0.2,
                 lease_seconds: float = 30.0, step_retry: RetryPolicy | None = None,
                 inline_wait: float = 1.0, recheck_interval: float = 2.0, worker_id: str | None = None,
                 namespaces: list[str] | None = None, upkeep_interval: float = 1.0):
        self.runtime = runtime
        self.concurrency = concurrency
        self.poll_interval = poll_interval
        self.lease_seconds = lease_seconds
        self.step_retry = step_retry or RetryPolicy()
        self.inline_wait = inline_wait
        self.recheck_interval = recheck_interval
        #: Only these namespaces' invocations are run; None runs them all.
        self.namespaces = namespaces
        self.upkeep_interval = upkeep_interval
        #: What model calls recorded with ``ctx.record_usage`` have cost.
        self.cost = 0.0
        self._chores: asyncio.Task | None = None
        self.id = worker_id or f"{socket.gethostname()}:{os.getpid()}:{uuid.uuid4().hex[:8]}"
        self._running: dict[str, tuple[asyncio.Task, list]] = {}
        self._lost: set[str] = set()
        self._wakeup: asyncio.Event | None = None
        self._stopping = False
        self._abandon = False
        #: Running totals since this worker started, for metrics.
        self.counters: dict[str, int] = {"claimed": 0, "steps": 0, "completed": 0, "failed": 0, "retried": 0,
                                         "parked": 0, "taken_over": 0}
        self._main: asyncio.Task | None = None
        self._beat: asyncio.Task | None = None
        self._budgets_at = -1e9
        self._budgets_set = False

    # ------------------------------------------------------------ lifecycle

    def count(self, name: str, n: int = 1) -> None:
        self.counters[name] = self.counters.get(name, 0) + n

    def poke(self) -> None:
        if self._wakeup is not None:
            self._wakeup.set()

    async def start(self) -> "Worker":
        """Start in the background. Pair with ``stop``."""
        await self.runtime.init()
        self._wakeup = asyncio.Event()
        self._stopping = False
        self.runtime._workers.append(self)
        self._main = asyncio.create_task(self._loop(), name=f"vsrt-worker-{self.id}")
        self._beat = asyncio.create_task(self._heartbeat(), name=f"vsrt-heartbeat-{self.id}")
        self._chores = asyncio.create_task(self._upkeep(), name=f"vsrt-upkeep-{self.id}")
        return self

    async def stop(self, *, abandon: bool = False) -> None:
        """Stop. Invocations in flight are handed back so another worker (or
        this one, started again) continues them at once. ``abandon=True``
        walks away without handing back, as a crash would."""
        self._stopping = True
        self._abandon = abandon
        if self in self.runtime._workers:
            self.runtime._workers.remove(self)
        self.poke()
        for task in (self._main, self._beat, self._chores):
            if task is not None:
                task.cancel()
        tasks = [t for t, _ in self._running.values()]
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, *(t for t in (self._main, self._beat, self._chores) if t), return_exceptions=True)
        self._running.clear()

    async def run(self) -> None:
        """Start and keep running until cancelled."""
        await self.start()
        try:
            await asyncio.Event().wait()
        finally:
            await self.stop()

    async def __aenter__(self) -> "Worker":
        return await self.start()

    async def __aexit__(self, *exc) -> None:
        await self.stop()

    # ----------------------------------------------------------------- loops

    async def _db(self, fn, *args, **kwargs):
        return await asyncio.to_thread(partial(fn, *args, **kwargs))

    async def _loop(self) -> None:
        store = self.runtime.store
        while not self._stopping:
            try:
                free = self.concurrency - len(self._running)
                if free > 0:
                    rows = await self._db(store.claim, self.id, self.runtime.clock(), self.lease_seconds, free,
                                          services=sorted({s for s, _ in self.runtime._versions}),
                                          namespaces=self.namespaces)
                    for row in rows:
                        self._start(row)
            except asyncio.CancelledError:
                raise
            except Exception:
                log.exception("worker %s could not claim work", self.id)
                await asyncio.sleep(min(5.0, self.poll_interval * 5))
            self._wakeup.clear()
            try:
                await asyncio.wait_for(self._wakeup.wait(), self.poll_interval)
            except asyncio.TimeoutError:
                pass

    async def _upkeep(self) -> None:
        """Schedules, alerts and clean-up. Every worker does this; the store makes sure each thing happens once."""
        rt, ticks = self.runtime, 0
        while not self._stopping:
            await asyncio.sleep(self.upkeep_interval)
            ticks += 1
            for job in (rt._fire_schedules, rt._escalate_approvals, rt._send_alerts,
                        rt._upkeep if ticks % 30 == 1 else None):
                if job is None:
                    continue
                try:
                    await job()
                except asyncio.CancelledError:
                    raise
                except Exception:
                    log.exception("worker %s: upkeep failed (%s)", self.id, job.__name__)

    def _start(self, row: dict) -> None:
        holder: list = [None]
        task = asyncio.create_task(self._execute(row, holder), name=f"vsrt-{row['id']}")
        self._running[row["id"]] = (task, holder)
        task.add_done_callback(lambda _t, i=row["id"]: self._done(i))

    def _done(self, inv_id: str) -> None:
        self._running.pop(inv_id, None)
        self._lost.discard(inv_id)
        self.poke()

    async def _heartbeat(self) -> None:
        store = self.runtime.store
        every = max(0.05, self.lease_seconds / 3)
        while not self._stopping:
            await asyncio.sleep(every)
            if not self._running:
                continue
            try:
                held = await self._db(store.heartbeat_all, self.id, self.runtime.clock(), self.lease_seconds)
            except asyncio.CancelledError:
                raise
            except Exception:
                log.exception("worker %s could not extend its leases", self.id)
                continue
            for inv_id, (task, holder) in list(self._running.items()):
                ctx = holder[0]
                if ctx is None:
                    continue
                now_held = held.get(inv_id)
                if now_held is None or now_held[0] != ctx._epoch:
                    if ctx._released:
                        continue          # it parked or ended by itself between the two looks
                    self._lost.add(inv_id)
                    self.count("taken_over")
                    task.cancel()
                else:
                    ctx._set_flags(now_held[1])

    # ------------------------------------------------------------- one run

    async def _execute(self, row: dict, holder: list) -> None:
        rt, store = self.runtime, self.runtime.store
        inv_id, epoch, parent = row["id"], row["epoch"], row.get("parent_id")
        now = rt.clock
        versions = rt._versions.get((row["service"], row["handler"]), {})
        spec = versions.get(row.get("handler_version") or "") or (
            rt._handlers.get((row["service"], row["handler"])) if not row.get("handler_version") else None)
        fresh = row["epoch"] == 1 and row["attempt"] == 0
        self.count("claimed")

        async def finish(status, result=None, error=None):
            await self._db(store.finish, inv_id, epoch, status, result, error, now(), parent, rt.event_kinds())

        try:
            if spec is None and versions and not await self._db(store.journal, inv_id):
                # Pinned to a version this worker does not have, but it has not
                # started: nothing is lost by running it on the current one.
                spec = rt._handlers.get((row["service"], row["handler"]))
                if spec is not None:
                    await self._db(store.pin_version, inv_id, epoch, spec.version)
            if spec is None:
                log.warning("no handler %s.%s version %s in this worker; leaving %s for another",
                            row["service"], row["handler"], row.get("handler_version"), inv_id)
                await self._db(store.requeue, inv_id, epoch, now() + 5.0, now())
                return
            if spec.retry.max_attempts is not None and row["attempt"] >= spec.retry.max_attempts:
                await self._give_up(spec, inv_id, epoch, parent, row["attempt"], row.get("error"))
                return
            journal = [] if fresh else await self._db(store.journal, inv_id)
            ctx = Context(self, row, spec, journal)
            holder[0] = ctx
            if ctx._cancel and not journal:
                await finish("cancelled", error=Cancelled("cancelled before it started").to_json())
                return
            if not ctx._cancel and (row.get("budget") or await self._budgets_on()):
                why = await self._db(store.budget_over, inv_id, now())
                if why:                  # nothing has been spent since: it waits for a person to raise the budget
                    self.count("budget_paused")
                    await self._db(store.pause_running, inv_id, epoch, why, now())
                    return
            token = _CURRENT.set(ctx)
            tracing_span = tracing.run_span(row)
            span = tracing_span.__enter__()
            try:
                try:
                    try:
                        result = _plain(await spec.fn(ctx, row["input"]), "the handler's result")
                    except Exception as exc:
                        if ctx._swallowed is not None and exc is not ctx._swallowed:
                            raise ctx._swallowed from exc
                        raise
                    if ctx._swallowed is not None:
                        # A durable function raised a cancellation (or another error that must end
                        # the run) and the code that called it carried on regardless.
                        raise ctx._swallowed
                finally:
                    if not self._stopping:
                        await ctx._drain()       # steps still running in other tasks record their results first
                        await ctx._flush()
                    ctx._released = True
                tracing.end_run(span, "completed")
            except _Continue as again:
                self.count("continued")
                tracing.end_run(span, "continued")
                await self._db(store.continue_as_new, inv_id, epoch, again.input, now())
                return
            except _Suspend:
                self.count("parked")
                tracing.end_run(span, "parked")
                return
            except _Retry as r:
                self.count("retried")
                tracing.end_run(span, "retrying", r.error)
                await self._db(store.requeue, inv_id, epoch, now() + r.delay, now(),
                               error={"code": "retrying", "message": r.error, "data": None})
                return
            except _Pause as p:
                tracing.end_run(span, "paused")
                if not p.stored:      # an operator asked for it: nobody needs telling (a spent budget is told)
                    await self._db(store.pause_running, inv_id, epoch, p.reason, now(), alert=p.alert)
                return
            except Cancelled as exc:
                tracing.end_run(span, "cancelled")
                await finish("cancelled", error=exc.to_json())
                return
            except TerminalError as exc:
                tracing.end_run(span, "failed", exc.message)
                await finish("failed", error=exc.to_json())
                self.count("failed")
                return
            except NonDeterminismError as exc:
                tracing.end_run(span, "failed", "the handler's code changed")
                log.error("%s", exc)
                await finish("failed", error={"code": "non_deterministic", "message": str(exc), "data": None})
                return
            except (LeaseLost, asyncio.CancelledError):
                raise
            except Exception as exc:
                failures = row["attempt"] + 1
                error = {"code": "error", "message": repr(exc)[:1000], "data": None}
                log.warning("invocation %s (%s.%s) failed, try %d: %r", inv_id, row["service"], row["handler"],
                            failures, exc)
                tracing.end_run(span, "retrying" if spec.retry.allows(failures, exc) else "failed", error["message"])
                if spec.retry.allows(failures, exc):
                    self.count("retried")
                    await self._db(store.requeue, inv_id, epoch, now() + spec.retry.delay(failures), now(),
                                   failed=True, error=error)
                else:
                    await self._give_up(spec, inv_id, epoch, parent, failures, error)
                return
            finally:
                tracing_span.__exit__(None, None, None)
                _CURRENT.reset(token)
            await finish("completed", result=result)
            self.count("completed")
        except LeaseLost:
            log.info("invocation %s was taken over by another worker", inv_id)
        except asyncio.CancelledError:
            if not self._abandon and inv_id not in self._lost:
                try:
                    await asyncio.shield(self._db(store.requeue, inv_id, epoch, now(), now()))
                except BaseException:
                    pass
            raise
        except Exception:
            # The store failed. Leave the invocation; its lease runs out and it is taken up again.
            log.exception("invocation %s: could not record its outcome", inv_id)

    async def _budgets_on(self) -> bool:
        """Is any budget set? Looked at once in a few seconds, not at every start."""
        t = time.monotonic()
        edits = getattr(self.runtime, "_budget_edits", 0)
        if t - self._budgets_at > 5.0 or edits != getattr(self, "_seen_edits", 0):
            self._seen_edits = edits
            self._budgets_at = t
            self._budgets_set = bool(await self._db(self.runtime.store.budgets_exist))
        return self._budgets_set

    async def _give_up(self, spec, inv_id, epoch, parent, failures, error) -> None:
        store, now = self.runtime.store, self.runtime.clock
        last = (error or {}).get("message", "")
        message = f"gave up after {failures} failed {'try' if failures == 1 else 'tries'}" + (f": {last}" if last else "")
        if spec.on_exhausted == "pause":
            await self._db(store.pause_running, inv_id, epoch, message, now())
        else:
            await self._db(store.finish, inv_id, epoch, "failed", None,
                           {"code": "retries_exhausted", "message": message, "data": None}, now(), parent,
                           self.runtime.event_kinds())
