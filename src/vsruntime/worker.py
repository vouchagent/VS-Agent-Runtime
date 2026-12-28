"""The worker: takes due invocations from the store and runs their handlers."""
from __future__ import annotations

import asyncio
import logging
import os
import socket
import uuid
from functools import partial

from .context import _CURRENT, Context, _plain
from .errors import (Cancelled, LeaseLost, NonDeterminismError, TerminalError, _Pause, _Retry, _Suspend)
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
                 inline_wait: float = 1.0, recheck_interval: float = 2.0, worker_id: str | None = None):
        self.runtime = runtime
        self.concurrency = concurrency
        self.poll_interval = poll_interval
        self.lease_seconds = lease_seconds
        self.step_retry = step_retry or RetryPolicy()
        self.inline_wait = inline_wait
        self.recheck_interval = recheck_interval
        self.id = worker_id or f"{socket.gethostname()}:{os.getpid()}:{uuid.uuid4().hex[:8]}"
        self._running: dict[str, tuple[asyncio.Task, list]] = {}
        self._lost: set[str] = set()
        self._wakeup: asyncio.Event | None = None
        self._stopping = False
        self._abandon = False
        self._main: asyncio.Task | None = None
        self._beat: asyncio.Task | None = None

    # ------------------------------------------------------------ lifecycle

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
        for task in (self._main, self._beat):
            if task is not None:
                task.cancel()
        tasks = [t for t, _ in self._running.values()]
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, *(t for t in (self._main, self._beat) if t), return_exceptions=True)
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
                    rows = await self._db(store.claim, self.id, self.runtime.clock(), self.lease_seconds, free)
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
            for inv_id, (task, holder) in list(self._running.items()):
                ctx = holder[0]
                if ctx is None:
                    continue
                try:
                    flags = await self._db(store.heartbeat, inv_id, ctx._epoch, self.runtime.clock(), self.lease_seconds)
                    ctx._set_flags(flags)
                except LeaseLost:
                    self._lost.add(inv_id)
                    task.cancel()
                except asyncio.CancelledError:
                    raise
                except Exception:
                    log.exception("heartbeat for %s failed", inv_id)

    # ------------------------------------------------------------- one run

    async def _execute(self, row: dict, holder: list) -> None:
        rt, store = self.runtime, self.runtime.store
        inv_id, epoch, parent = row["id"], row["epoch"], row.get("parent_id")
        now = rt.clock
        spec = rt._handlers.get((row["service"], row["handler"]))

        async def finish(status, result=None, error=None):
            await self._db(store.finish, inv_id, epoch, status, result, error, now(), parent)

        try:
            if spec is None:
                log.warning("no handler %s.%s in this worker; leaving %s for another",
                            row["service"], row["handler"], inv_id)
                await self._db(store.requeue, inv_id, epoch, now() + 5.0, now())
                return
            if spec.retry.max_attempts is not None and row["attempt"] >= spec.retry.max_attempts:
                await self._give_up(spec, inv_id, epoch, parent, row["attempt"], row.get("error"))
                return
            journal = await self._db(store.journal, inv_id)
            ctx = Context(self, row, spec, journal)
            holder[0] = ctx
            if ctx._cancel and not journal:
                await finish("cancelled", error=Cancelled("cancelled before it started").to_json())
                return
            token = _CURRENT.set(ctx)
            try:
                result = _plain(await spec.fn(ctx, row["input"]), "the handler's result")
            except _Suspend:
                return
            except _Retry as r:
                await self._db(store.requeue, inv_id, epoch, now() + r.delay, now(),
                               error={"code": "retrying", "message": r.error, "data": None})
                return
            except _Pause as p:
                if not p.stored:
                    await self._db(store.pause_running, inv_id, epoch, p.reason, now())
                return
            except Cancelled as exc:
                await finish("cancelled", error=exc.to_json())
                return
            except TerminalError as exc:
                await finish("failed", error=exc.to_json())
                return
            except NonDeterminismError as exc:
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
                if spec.retry.allows(failures, exc):
                    await self._db(store.requeue, inv_id, epoch, now() + spec.retry.delay(failures), now(),
                                   failed=True, error=error)
                else:
                    await self._give_up(spec, inv_id, epoch, parent, failures, error)
                return
            finally:
                _CURRENT.reset(token)
            await finish("completed", result=result)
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

    async def _give_up(self, spec, inv_id, epoch, parent, failures, error) -> None:
        store, now = self.runtime.store, self.runtime.clock
        last = (error or {}).get("message", "")
        message = f"gave up after {failures} failed {'try' if failures == 1 else 'tries'}" + (f": {last}" if last else "")
        if spec.on_exhausted == "pause":
            await self._db(store.pause_running, inv_id, epoch, message, now())
        else:
            await self._db(store.finish, inv_id, epoch, "failed", None,
                           {"code": "retries_exhausted", "message": message, "data": None}, now(), parent)
