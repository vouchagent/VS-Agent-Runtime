"""The runtime: where handlers are registered and invocations are started,
watched and controlled."""
from __future__ import annotations

import asyncio
import hashlib
import inspect
import re
import time
import uuid
from dataclasses import dataclass
from functools import partial
from typing import Any, Callable

from .context import _plain
from .errors import Conflict, InvocationFailed, NotFound, Rejected
from .retry import RetryPolicy
from .store import TERMINAL, SqlStore, open_store

_NAME = re.compile(r"^[A-Za-z0-9_][A-Za-z0-9_\-]*$")

DEFAULT_INVOCATION_RETRY = RetryPolicy(max_attempts=10, initial_delay=1.0, max_delay=60.0)


@dataclass(frozen=True)
class HandlerSpec:
    service: str
    name: str
    kind: str  # service | entity | workflow
    fn: Callable
    exclusive: bool = False
    writes_state: bool = False
    is_run: bool = False
    retry: RetryPolicy = DEFAULT_INVOCATION_RETRY
    on_exhausted: str = "fail"  # fail | pause
    limits: tuple = ()
    version: str = "1"

    @property
    def needs_key(self) -> bool:
        return self.kind != "service"


class _Group:
    """Handlers are versioned. An invocation stays on the version it started on.

    To change what a handler does while invocations are in flight, keep the
    old function registered beside the new one::

        @orders.handler("place", version="1", current=False)
        async def place_v1(ctx, order): ...

        @orders.handler("place", version="2")
        async def place(ctx, order): ...

    New invocations run version 2; those already started finish on version 1.
    Delete the old function once none are left. For a small change inside one
    handler, ``ctx.patched`` does the same without a second function.
    """

    kind = "service"

    def __init__(self, runtime: "Runtime", name: str):
        if not _NAME.match(name):
            raise ValueError(f"bad name {name!r}: use letters, digits, '_' and '-'")
        self.runtime = runtime
        self.name = name

    def _register(self, fn, name, **options):
        name = name or fn.__name__
        if not _NAME.match(name):
            raise ValueError(f"bad handler name {name!r}")
        if not inspect.iscoroutinefunction(fn):
            raise TypeError(f"handler {self.name}.{name} must be an async function taking (ctx, input)")
        if options.get("on_exhausted", "fail") not in ("fail", "pause"):
            raise ValueError("on_exhausted must be 'fail' or 'pause'")
        current = options.pop("current", True)
        options["version"] = str(options.get("version", "1"))
        spec = HandlerSpec(service=self.name, name=name, kind=self.kind, fn=fn, **options)
        versions = self.runtime._versions.setdefault((self.name, name), {})
        if spec.version in versions:
            raise ValueError(f"handler {self.name}.{name} version {spec.version} is already registered")
        versions[spec.version] = spec
        if current:
            if (self.name, name) in self.runtime._handlers:
                raise ValueError(f"handler {self.name}.{name} already has a current version; "
                                 f"register the older one with current=False")
            self.runtime._handlers[(self.name, name)] = spec
        fn.target = spec
        return fn


class Service(_Group):
    """Handlers with no key: any number run at once."""

    def handler(self, name: str | None = None, *, retry: RetryPolicy = DEFAULT_INVOCATION_RETRY,
                on_exhausted: str = "fail", limits: tuple | list = (), version: str = "1", current: bool = True):
        return lambda fn: self._register(fn, name, retry=retry, on_exhausted=on_exhausted, limits=tuple(limits),
                                         version=version, current=current)


class Entity(_Group):
    """Handlers that share state under a key. For each key, handlers run one
    at a time in the order they were asked for, so state is never written by
    two at once. A ``shared`` handler runs beside them and may only read."""

    kind = "entity"

    def handler(self, name: str | None = None, *, shared: bool = False,
                retry: RetryPolicy = DEFAULT_INVOCATION_RETRY, on_exhausted: str = "fail",
                limits: tuple | list = (), version: str = "1", current: bool = True):
        return lambda fn: self._register(fn, name, exclusive=not shared, writes_state=not shared,
                                         retry=retry, on_exhausted=on_exhausted, limits=tuple(limits),
                                         version=version, current=current)


class Workflow(_Group):
    """A process that runs once for each key. ``run`` is the process; other
    handlers run beside it for the same key, to ask it things or to settle its
    promises."""

    kind = "workflow"

    def run(self, *, retry: RetryPolicy = DEFAULT_INVOCATION_RETRY, on_exhausted: str = "fail",
            limits: tuple | list = (), version: str = "1", current: bool = True):
        return lambda fn: self._register(fn, "run", writes_state=True, is_run=True,
                                         retry=retry, on_exhausted=on_exhausted, limits=tuple(limits),
                                         version=version, current=current)

    def handler(self, name: str | None = None, *, retry: RetryPolicy = DEFAULT_INVOCATION_RETRY,
                on_exhausted: str = "fail", limits: tuple | list = (), version: str = "1", current: bool = True):
        return lambda fn: self._register(fn, name, retry=retry, on_exhausted=on_exhausted, limits=tuple(limits),
                                         version=version, current=current)


class Runtime:
    """Holds the handlers and talks to the store.

    ``store`` is an address (``sqlite:///runs.db``, ``postgresql://...``) or a
    store object. A process that only starts and watches invocations needs a
    Runtime with the same handlers registered; a process that runs them also
    starts a worker (``runtime.worker()``).
    """

    def __init__(self, store: str | SqlStore = "sqlite://", *, clock: Callable[[], float] = time.time,
                 pool_size: int | None = None):
        self.store: SqlStore = open_store(store, pool_size=pool_size) if isinstance(store, str) else store
        self.clock = clock
        self._handlers: dict[tuple[str, str], HandlerSpec] = {}
        self._versions: dict[tuple[str, str], dict[str, HandlerSpec]] = {}
        self._workers: list = []
        self._ready = False
        self._init_lock: asyncio.Lock | None = None

    # ------------------------------------------------------------- handlers

    def service(self, name: str) -> Service:
        return Service(self, name)

    def entity(self, name: str) -> Entity:
        return Entity(self, name)

    def workflow(self, name: str) -> Workflow:
        return Workflow(self, name)

    def handlers(self) -> list[HandlerSpec]:
        return list(self._handlers.values())

    def _spec(self, target) -> HandlerSpec:
        spec = getattr(target, "target", None)
        if isinstance(spec, HandlerSpec):
            return spec
        if isinstance(target, HandlerSpec):
            return target
        if isinstance(target, str) and "." in target:
            target = tuple(target.split(".", 1))
        if isinstance(target, tuple) and len(target) == 2:
            found = self._handlers.get((target[0], target[1]))
            if found is None:
                raise NotFound(f"no handler {target[0]}.{target[1]} is registered")
            return found
        raise TypeError("a target is a handler function, 'service.handler', or (service, handler)")

    @staticmethod
    def workflow_id(service: str, key: str) -> str:
        """The id of the one run of a workflow for a key."""
        return "wf-" + hashlib.sha256(f"{service}\x1f{key}".encode()).hexdigest()[:32]

    def _new_invocation(self, spec: HandlerSpec, input: Any, key: str | None, idempotency_key: str | None,
                        delay: float | None, headers: dict | None, parent_id: str | None,
                        limits: list | tuple | None = None) -> dict:
        if spec.needs_key and (key is None or key == ""):
            raise ValueError(f"{spec.service}.{spec.name} needs a key")
        if not spec.needs_key and key is not None:
            raise ValueError(f"{spec.service}.{spec.name} is a plain service handler and takes no key")
        return {
            "id": self.workflow_id(spec.service, key) if spec.is_run else uuid.uuid4().hex,
            "service": spec.service,
            "handler": spec.name,
            "obj_key": None if key is None else str(key),
            "exclusive": spec.exclusive,
            "input": _plain(input, "the input"),
            "headers": _plain(headers, "the headers") if headers else None,
            "idempotency_key": idempotency_key,
            "limits": self._scopes(spec, key, limits),
            "version": spec.version,
            "parent_id": parent_id,
            "run_at": self.clock() + delay if delay else None,
        }

    @staticmethod
    def _scopes(spec: HandlerSpec, key: str | None, limits) -> list[str]:
        out = []
        for scope in (*spec.limits, *(limits or ())):
            if not isinstance(scope, str) or not scope or scope.endswith("*"):
                raise ValueError(f"bad limit scope {scope!r}: a scope is a plain name such as 'tenant:acme'")
            scope = scope.replace("{key}", "" if key is None else str(key))
            if scope not in out:
                out.append(scope)
        return out

    @staticmethod
    def _parse_callback(callback_id: str) -> tuple[str, str]:
        inv_id, sep, n = callback_id.rpartition(".cb")
        if not sep or not inv_id or not n.isdigit():
            raise ValueError(f"not a callback id: {callback_id!r}")
        return inv_id, f"__cb{n}"

    # ------------------------------------------------------------- plumbing

    async def _db(self, fn, *args, **kwargs):
        await self.init()
        return await asyncio.to_thread(partial(fn, *args, **kwargs))

    async def init(self) -> None:
        """Create the tables if they are not there. Called for you on first use."""
        if self._ready:
            return
        if self._init_lock is None:
            self._init_lock = asyncio.Lock()
        async with self._init_lock:
            if not self._ready:
                await asyncio.to_thread(self.store.init)
                self._ready = True

    def _poke(self) -> None:
        for w in self._workers:
            w.poke()

    def worker(self, **options):
        """A worker that runs this runtime's handlers. See ``Worker``."""
        from .worker import Worker

        return Worker(self, **options)

    def close(self) -> None:
        self.store.close()

    # ---------------------------------------------------------------- start

    async def submit(self, target, input: Any = None, *, key: str | None = None,
                     idempotency_key: str | None = None, delay: float | None = None,
                     headers: dict | None = None, limits: list | tuple | None = None) -> str:
        """Start a handler and return the invocation id at once.

        With an ``idempotency_key``, asking twice starts it once and returns
        the same id. A workflow's ``run`` starts once for each key.
        ``limits`` names the scopes whose limits it runs under (``set_limit``).
        """
        spec = self._spec(target)
        inv = self._new_invocation(spec, input, key, idempotency_key, delay, headers, None, limits)
        inv_id, _ = await self._db(self.store.submit, inv, self.clock())
        self._poke()
        return inv_id

    async def result(self, invocation_id: str, timeout: float | None = None) -> Any:
        """Wait for an invocation to end and return its result.

        Raises ``InvocationFailed`` if it failed, was cancelled or was killed,
        and ``TimeoutError`` if it is still going after ``timeout`` seconds
        (the invocation itself carries on).
        """
        deadline = None if timeout is None else time.monotonic() + timeout
        pause = 0.01
        while True:
            row = await self._db(self.store.get, invocation_id)
            if row is None:
                raise NotFound(invocation_id)
            if row["status"] in TERMINAL:
                if row["status"] == "completed":
                    return row["result"]
                err = row["error"] or {}
                raise InvocationFailed(
                    err.get("message") or f"invocation ended as {row['status']}",
                    data={"invocation_id": invocation_id, "status": row["status"], "error": err},
                )
            if deadline is not None and time.monotonic() >= deadline:
                raise TimeoutError(f"invocation {invocation_id} is still {row['status']}")
            await asyncio.sleep(pause)
            pause = min(pause * 1.5, 0.25)

    async def call(self, target, input: Any = None, *, key: str | None = None,
                   idempotency_key: str | None = None, timeout: float | None = None,
                   headers: dict | None = None, limits: list | tuple | None = None) -> Any:
        """Start a handler and wait for its result."""
        inv_id = await self.submit(target, input, key=key, idempotency_key=idempotency_key, headers=headers,
                                   limits=limits)
        return await self.result(inv_id, timeout)

    # -------------------------------------------------------------- outside

    async def signal(self, invocation_id: str, name: str, payload: Any = None) -> bool:
        """Send a signal to an invocation. False if it has already ended."""
        ok = await self._db(self.store.signal, invocation_id, name, _plain(payload, "the signal payload"),
                            None, self.clock())
        self._poke()
        return ok

    async def resolve_callback(self, callback_id: str, value: Any = None) -> bool:
        inv_id, name = self._parse_callback(callback_id)
        ok = await self._db(self.store.signal, inv_id, name, _plain(value, "the callback value"), None, self.clock())
        self._poke()
        return ok

    async def reject_callback(self, callback_id: str, message: str = "rejected") -> bool:
        inv_id, name = self._parse_callback(callback_id)
        ok = await self._db(self.store.signal, inv_id, name, None, Rejected(message).to_json(), self.clock())
        self._poke()
        return ok

    async def resolve_promise(self, workflow: str, key: str, name: str, value: Any = None) -> bool:
        """Settle a workflow promise from outside. False if it was already settled."""
        ok = await self._db(self.store.resolve_promise, workflow, str(key), name,
                            _plain(value, "the promise value"), None, self.clock())
        self._poke()
        return ok

    async def reject_promise(self, workflow: str, key: str, name: str, message: str = "rejected") -> bool:
        ok = await self._db(self.store.resolve_promise, workflow, str(key), name, None,
                            Rejected(message).to_json(), self.clock())
        self._poke()
        return ok

    # --------------------------------------------------------- flow control

    async def set_limit(self, scope: str, *, max_concurrent: int | None = None,
                        rate: tuple[int, float] | None = None) -> None:
        """Limit the invocations that run under a scope.

        A scope is any name you choose: ``tenant:acme``, ``user:42``,
        ``model:large``. An invocation names its scopes when it is started
        (``limits=[...]``) or through its handler, and runs only when every
        one of them has room, so limits combine.

        ``max_concurrent``  at most this many running at once. An invocation
                            that is parked (sleeping, waiting) holds no place.
        ``rate=(n, secs)``  at most ``n`` started in any ``secs`` seconds.

        ``tenant:*`` sets the limit for each scope starting with ``tenant:``
        that has none of its own. Invocations over a limit wait in order.
        """
        if max_concurrent is None and rate is None:
            raise ValueError("give max_concurrent, rate, or both")
        if max_concurrent is not None and max_concurrent < 0:
            raise ValueError("max_concurrent cannot be negative")
        count, seconds = rate if rate else (None, None)
        if rate and (count < 0 or seconds <= 0):
            raise ValueError("rate is (how many, in how many seconds)")
        await self._db(self.store.set_limit, scope, max_concurrent, count, seconds)
        self._poke()

    async def remove_limit(self, scope: str) -> bool:
        ok = await self._db(self.store.remove_limit, scope)
        self._poke()
        return ok

    async def limits(self) -> list[dict]:
        return await self._db(self.store.limits)

    async def scope_usage(self, scope: str) -> dict:
        """How many invocations under a scope are running, waiting to run, and parked."""
        return await self._db(self.store.scope_usage, scope)

    # ------------------------------------------------------------- operator

    async def cancel(self, invocation_id: str) -> bool:
        """Ask an invocation to stop. Its handler sees ``Cancelled`` and may undo its work."""
        ok = await self._db(self.store.request_cancel, invocation_id, self.clock())
        self._poke()
        return ok

    async def kill(self, invocation_id: str) -> bool:
        """End an invocation at once, with no chance to undo anything."""
        ok = await self._db(self.store.kill, invocation_id, self.clock())
        self._poke()
        return ok

    async def pause(self, invocation_id: str, reason: str = "paused by an operator") -> str:
        """Hold an invocation where it is. Returns 'paused', or 'pausing' if it stops at its next operation."""
        return await self._db(self.store.request_pause, invocation_id, reason, self.clock())

    async def resume(self, invocation_id: str) -> None:
        await self._db(self.store.resume, invocation_id, self.clock())
        self._poke()

    async def restart(self, invocation_id: str) -> str:
        """Start a new invocation with the same handler, key and input as one
        that has ended, on the handler's current version. Returns the new id.

        This is how to recover an invocation that failed because its code
        changed under it. A workflow's run cannot be started again: it runs
        once for each key.
        """
        row = await self.get(invocation_id)
        if row["status"] not in TERMINAL:
            raise Conflict(f"invocation {invocation_id} has not ended ({row['status']})")
        spec = self._spec((row["service"], row["handler"]))
        if spec.is_run:
            raise Conflict("a workflow runs once for each key and cannot be started again")
        inv = self._new_invocation(spec, row["input"], row["obj_key"], None, None, row.get("headers"), None)
        inv["limits"] = row.get("limits") or inv["limits"]
        inv_id, _ = await self._db(self.store.submit, inv, self.clock())
        self._poke()
        return inv_id

    async def resolve_step(self, invocation_id: str, entry: int, action: str, *, value: Any = None,
                           message: str = "") -> None:
        """Decide an at-most-once step whose outcome is unknown: 'complete'
        (with ``value``), 'fail' (with ``message``) or 'retry'."""
        await self._db(self.store.resolve_step, invocation_id, entry, action,
                       _plain(value, "the step value"), message, self.clock())
        self._poke()

    # ---------------------------------------------------------------- read

    async def get(self, invocation_id: str) -> dict:
        row = await self._db(self.store.get, invocation_id)
        if row is None:
            raise NotFound(invocation_id)
        return row

    async def list(self, *, status: str | None = None, service: str | None = None, key: str | None = None,
                   parent: str | None = None, limit: int = 100, offset: int = 0) -> list[dict]:
        return await self._db(self.store.list, status=status, service=service, key=key, parent=parent,
                              limit=limit, offset=offset)

    async def journal(self, invocation_id: str) -> list[dict]:
        return await self._db(self.store.journal, invocation_id)

    async def counts(self) -> dict:
        return await self._db(self.store.counts)

    async def get_state(self, service: str, key: str) -> dict:
        """The state kept for an entity or workflow key."""
        return await self._db(self.store.get_state, service, str(key))

    async def audit(self, actor: str, action: str, target: str | None = None, *, role: str | None = None,
                    detail: Any = None) -> None:
        """Record who did what. The HTTP API calls this for every change it makes."""
        await self._db(self.store.audit, actor, role, action, target, detail, self.clock())

    async def audit_log(self, *, target: str | None = None, actor: str | None = None, limit: int = 100,
                        offset: int = 0) -> list[dict]:
        return await self._db(self.store.audit_log, target=target, actor=actor, limit=limit, offset=offset)

    async def purge(self, older_than: float) -> int:
        """Remove invocations that ended more than ``older_than`` seconds ago."""
        return await self._db(self.store.purge, self.clock() - older_than)
