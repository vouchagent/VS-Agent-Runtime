"""The runtime: where handlers are registered and invocations are started,
watched and controlled."""
from __future__ import annotations

import asyncio
import getpass
import hashlib
import inspect
import json
import logging
import math
import os
import re
import socket
import time
import urllib.request
import uuid
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from functools import lru_cache, partial
from typing import Any, AsyncIterator, Callable

from . import tracing
from .context import _plain
from .cron import Cron
from .errors import Conflict, InvocationFailed, NotAllowed, NotFound, Rejected
from .retry import RetryPolicy
from .store import TERMINAL, SqlStore, open_store
from .store.features import check_tags

log = logging.getLogger("vsruntime")

_NAME = re.compile(r"^[A-Za-z0-9_][A-Za-z0-9_\-]*$")
_NAMESPACE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.\-]{0,62}$")
_SEP = "\x1f"


def scoped(namespace: str, value: str | None) -> str | None:
    """A key as it is stored: keys of a namespace other than 'default' carry
    the namespace in front, so two namespaces never share state, order or
    idempotency keys."""
    return value if value is None or namespace == "default" else f"{namespace}{_SEP}{value}"


def unscoped(value: str | None) -> str | None:
    return value if value is None or _SEP not in value else value.split(_SEP, 1)[1]


_ACTOR: ContextVar[tuple[str, str | None] | None] = ContextVar("vsruntime_actor", default=None)


@contextmanager
def acting_as(name: str, role: str | None = None):
    """Name who is making the changes inside this block, for the audit trail.

        with acting_as("sam@example.com"):
            await rt.cancel(invocation_id)
    """
    token = _ACTOR.set((name, role))
    try:
        yield
    finally:
        _ACTOR.reset(token)


@lru_cache(maxsize=256)
def _cron(expr: str, tz: str | None) -> Cron:
    return Cron(expr, tz)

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
    retention: float | None = None   # seconds an ended invocation is kept; None keeps it until purged
    remote: bool = False             # run by a worker in another language, through the worker API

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
                on_exhausted: str = "fail", limits: tuple | list = (), version: str = "1", current: bool = True,
                retention: float | None = None):
        return lambda fn: self._register(fn, name, retry=retry, on_exhausted=on_exhausted, limits=tuple(limits),
                                         version=version, current=current, retention=retention)


class Entity(_Group):
    """Handlers that share state under a key. For each key, handlers run one
    at a time in the order they were asked for, so state is never written by
    two at once. A ``shared`` handler runs beside them and may only read."""

    kind = "entity"

    def handler(self, name: str | None = None, *, shared: bool = False,
                retry: RetryPolicy = DEFAULT_INVOCATION_RETRY, on_exhausted: str = "fail",
                limits: tuple | list = (), version: str = "1", current: bool = True,
                retention: float | None = None):
        return lambda fn: self._register(fn, name, exclusive=not shared, writes_state=not shared,
                                         retry=retry, on_exhausted=on_exhausted, limits=tuple(limits),
                                         version=version, current=current, retention=retention)


class Workflow(_Group):
    """A process that runs once for each key. ``run`` is the process; other
    handlers run beside it for the same key, to ask it things or to settle its
    promises."""

    kind = "workflow"

    def run(self, *, retry: RetryPolicy = DEFAULT_INVOCATION_RETRY, on_exhausted: str = "fail",
            limits: tuple | list = (), version: str = "1", current: bool = True,
                retention: float | None = None):
        return lambda fn: self._register(fn, "run", writes_state=True, is_run=True,
                                         retry=retry, on_exhausted=on_exhausted, limits=tuple(limits),
                                         version=version, current=current, retention=retention)

    def handler(self, name: str | None = None, *, retry: RetryPolicy = DEFAULT_INVOCATION_RETRY,
                on_exhausted: str = "fail", limits: tuple | list = (), version: str = "1", current: bool = True,
                retention: float | None = None):
        return lambda fn: self._register(fn, name, retry=retry, on_exhausted=on_exhausted, limits=tuple(limits),
                                         version=version, current=current, retention=retention)


class Runtime:
    """Holds the handlers and talks to the store.

    ``store`` is an address (``sqlite:///runs.db``, ``postgresql://...``) or a
    store object. A process that only starts and watches invocations needs a
    Runtime with the same handlers registered; a process that runs them also
    starts a worker (``runtime.worker()``).
    """

    def __init__(self, store: str | SqlStore = "sqlite://", *, clock: Callable[[], float] = time.time,
                 pool_size: int | None = None, namespace: str = "default", encryption=None,
                 retention: float | None = None, prices: dict | None = None, public_url: str | None = None,
                 approval_secret: str | None = None):
        """
        ``namespace``   the namespace new invocations go into unless one is named
        ``encryption``  a ``vsruntime.crypto.Encryption``; left out, it is taken
                        from the environment (VSRT_ENCRYPTION_KEYS or VSRT_KMS_KEY_ID) if set
        ``retention``   seconds an ended invocation is kept when its handler sets none
        ``prices``      ``{model: (price of a million input tokens, of a million output tokens)}``,
                        to put a cost on model calls
        ``public_url``  where the console is served, for links in alerts
        ``approval_secret``  signs the links sent to people so they can decide an approval from an email
                        (or VSRT_APPROVAL_SECRET); without it notices carry no such links
        """
        self.store: SqlStore = open_store(store, pool_size=pool_size) if isinstance(store, str) else store
        if encryption is None:
            from .crypto import from_env
            encryption = from_env()
        if encryption is not None:
            self.store.codec = encryption
        self.clock = clock
        self.namespace = self._ns(namespace)
        self.retention = retention
        self.prices = dict(prices or {})
        self.public_url = (public_url or os.environ.get("VSRT_PUBLIC_URL") or "").rstrip("/")
        self.approval_secret = approval_secret or os.environ.get("VSRT_APPROVAL_SECRET") or None
        self.slack_signing_secret = os.environ.get("VSRT_SLACK_SIGNING_SECRET") or None
        self._handlers: dict[tuple[str, str], HandlerSpec] = {}
        self._versions: dict[tuple[str, str], dict[str, HandlerSpec]] = {}
        self._remote: dict[tuple[str, str], HandlerSpec] = {}
        self._remote_at = 0.0
        self._alert_to: list[dict] = []
        for env, form in (("VSRT_ALERT_WEBHOOK", "json"), ("VSRT_ALERT_SLACK_WEBHOOK", "slack")):
            if os.environ.get(env):
                self.alert_to(os.environ[env], format=form)
        self._workers: list = []
        self._ready = False
        self._init_lock: asyncio.Lock | None = None
        try:
            self._actor = f"python:{getpass.getuser()}@{socket.gethostname()}"
        except Exception:
            self._actor = "python"

    @staticmethod
    def _ns(namespace: str) -> str:
        if not isinstance(namespace, str) or not _NAMESPACE.match(namespace):
            raise ValueError(f"bad namespace {namespace!r}: use letters, digits, '.', '_' and '-'")
        return namespace

    def _spaces(self, namespace) -> list[str] | None:
        """A namespace filter as a list: None means every namespace."""
        if namespace is None:
            return None
        return [self._ns(n) for n in ([namespace] if isinstance(namespace, str) else namespace)]

    def service(self, name: str) -> Service:
        return Service(self, name)

    def entity(self, name: str) -> Entity:
        return Entity(self, name)

    def workflow(self, name: str) -> Workflow:
        return Workflow(self, name)

    def handlers(self) -> list[HandlerSpec]:
        return list(self._handlers.values())

    def expose_mcp(self, target, *, name: str | None = None, description: str = "", input_schema: dict | None = None,
                   wait: float = 25.0, tags: dict | None = None) -> str:
        """Make a handler a tool for MCP clients, served at ``/mcp`` by the HTTP application (see
        ``vsruntime.mcp``). ``input_schema`` is the JSON Schema of its arguments, which become its input
        (a ``key`` argument is added for entity and workflow handlers). Returns the tool's name."""
        from .mcp import MCPServer
        if not hasattr(self, "_mcp"):
            self._mcp = MCPServer(self)
        return self._mcp.expose(target, name=name, description=description, input_schema=input_schema, wait=wait, tags=tags)

    def _spec(self, target) -> HandlerSpec:
        spec = getattr(target, "target", None)
        if isinstance(spec, HandlerSpec):
            return spec
        if isinstance(target, HandlerSpec):
            return target
        if isinstance(target, str) and "." in target:
            target = tuple(target.split(".", 1))
        if isinstance(target, tuple) and len(target) == 2:
            found = self._handlers.get((target[0], target[1])) or self._remote.get((target[0], target[1]))
            if found is None:
                raise NotFound(f"no handler {target[0]}.{target[1]} is registered")
            return found
        raise TypeError("a target is a handler function, 'service.handler', or (service, handler)")

    @staticmethod
    def workflow_id(service: str, key: str) -> str:
        """The id of the one run of a workflow for a key."""
        return "wf-" + hashlib.sha256(f"{service}\x1f{key}".encode()).hexdigest()[:32]

    async def _resolve(self, target) -> HandlerSpec:
        """Like ``_spec``, but also knows handlers that workers in other languages have registered."""
        try:
            return self._spec(target)
        except NotFound:
            await self._refresh_remote()
            return self._spec(target)

    async def _refresh_remote(self) -> None:
        rows = await self._db(self.store.remote_handlers)
        self._remote = {(s["service"], s["handler"]): self._remote_spec(s) for s in rows
                        if (s["service"], s["handler"]) not in self._handlers}
        self._remote_at = time.monotonic()

    @staticmethod
    def _remote_spec(s: dict) -> HandlerSpec:
        kind = s.get("kind") or "service"
        is_run = kind == "workflow" and s["handler"] == "run"
        shared = bool(s.get("shared"))
        return HandlerSpec(service=s["service"], name=s["handler"], kind=kind, fn=None,
                           exclusive=kind == "entity" and not shared,
                           writes_state=is_run or (kind == "entity" and not shared), is_run=is_run,
                           limits=tuple(s.get("limits") or ()), version=str(s.get("version") or "1"),
                           retention=s.get("retention"), remote=True)

    async def register_remote(self, specs: list[dict]) -> None:
        """Record handlers that a worker in another language runs, so they can be started and called by name."""
        known = {(s["service"], s["handler"]): s for s in await self._db(self.store.remote_handlers)}
        clean = []
        for s in specs:
            if not _NAME.match(s.get("service", "")) or not _NAME.match(s.get("handler", "")):
                raise ValueError(f"bad handler name {s.get('service')}.{s.get('handler')}")
            if s.get("kind", "service") not in ("service", "entity", "workflow"):
                raise ValueError("kind must be service, entity or workflow")
            where = (s["service"], s["handler"])
            if where in self._handlers:
                raise Conflict(f"{s['service']}.{s['handler']} is already a handler of this process")
            # A handler can be registered in several versions. New invocations start on the one
            # registered as current; the others are kept so those already started can finish.
            version, old = str(s.get("version") or "1"), known.get(where)
            versions = sorted({version, *((old or {}).get("versions") or ([old["version"]] if old else []))})
            if old is None or s.get("current", True):
                row = {k: s.get(k) for k in ("service", "handler", "kind", "shared", "limits", "retention")}
                row.update(version=version, versions=versions)
            else:
                row = {**old, "versions": versions}
            known[where] = row
            clean.append(row)
        await self._db(self.store.register_remote, clean, self.clock())
        await self._refresh_remote()

    def _new_invocation(self, spec: HandlerSpec, input: Any, key: str | None, idempotency_key: str | None,
                        delay: float | None, headers: dict | None, parent_id: str | None,
                        limits: list | tuple | None = None, namespace: str | None = None,
                        retention: float | None = None, tags: dict | None = None,
                        budget: dict | None = None) -> dict:
        namespace = self._ns(namespace or self.namespace)
        tags = check_tags(tags)
        if budget is not None:
            unknown = set(budget) - {"tokens", "cost"}
            if unknown or not budget:
                raise ValueError("a budget is {'tokens': n} or {'cost': x} or both")
        if key is not None and _SEP in str(key):
            raise ValueError("a key cannot contain the character 0x1f")
        if spec.needs_key and (key is None or key == ""):
            raise ValueError(f"{spec.service}.{spec.name} needs a key")
        if not spec.needs_key and key is not None:
            raise ValueError(f"{spec.service}.{spec.name} is a plain service handler and takes no key")
        skey = scoped(namespace, None if key is None else str(key))
        inv_id = self.workflow_id(spec.service, skey) if spec.is_run else uuid.uuid4().hex
        scopes = self._scopes(spec, key, limits)
        if namespace != "default":
            scopes.append(f"namespace:{namespace}")     # so a limit can be set on a whole namespace
        if retention is None:
            retention = spec.retention if spec.retention is not None else self.retention
        return {
            "id": inv_id,
            "service": spec.service,
            "handler": spec.name,
            "obj_key": skey,
            "exclusive": spec.exclusive,
            "input": _plain(input, "the input"),
            "headers": tracing.carry(_plain(headers, "the headers") if headers else None, inv_id),
            "idempotency_key": scoped(namespace, idempotency_key),
            "namespace": namespace,
            "retention": retention,
            "tags": tags or None,
            "budget": budget,
            "limits": scopes,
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
                     headers: dict | None = None, limits: list | tuple | None = None,
                     namespace: str | None = None, retention: float | None = None,
                     tags: dict | None = None, budget: dict | None = None) -> str:
        """Start a handler and return the invocation id at once.

        With an ``idempotency_key``, asking twice starts it once and returns
        the same id. A workflow's ``run`` starts once for each key.
        ``limits`` names the scopes whose limits it runs under (``set_limit``).
        ``namespace`` keeps it, its state and what it calls apart from other
        namespaces. ``retention`` is how many seconds it is kept after it ends.
        ``tags`` (``{"customer": "acme"}``) label it for search; ``budget``
        (``{"tokens": 200_000, "cost": 5.0}``) is what its model calls may spend
        before it pauses for a person.
        """
        spec = await self._resolve(target)
        inv = self._new_invocation(spec, input, key, idempotency_key, delay, headers, None, limits,
                                   namespace, retention, tags, budget)
        inv_id, created = await self._db(self.store.submit, inv, self.clock())
        self._poke()
        if created:
            await self._record("start", inv_id, namespace=inv["namespace"],
                               detail={"handler": f"{spec.service}.{spec.name}"}, always=False)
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
                   headers: dict | None = None, limits: list | tuple | None = None,
                   namespace: str | None = None) -> Any:
        """Start a handler and wait for its result."""
        inv_id = await self.submit(target, input, key=key, idempotency_key=idempotency_key, headers=headers,
                                   limits=limits, namespace=namespace)
        return await self.result(inv_id, timeout)

    # ---------------------------------------------------------------- audit

    async def _record(self, action: str, target: str | None = None, *, namespace: str | None = None,
                      detail: Any = None, always: bool = True) -> None:
        """Write the audit trail. Operator actions are always recorded; starts,
        signals and answers only when someone is named with ``acting_as`` (the
        HTTP API and the command line do that), because a busy application
        makes those by the thousand."""
        who = _ACTOR.get()
        if who is None:
            if not always:
                return
            who = (self._actor, None)
        await self._db(self.store.audit, who[0], who[1], action, target, detail, self.clock(), namespace)

    async def _space_of(self, invocation_id: str) -> str:
        row = await self._db(self.store.get, invocation_id)
        if row is None:
            raise NotFound(invocation_id)
        return row.get("namespace") or "default"

    async def audit(self, actor: str, action: str, target: str | None = None, *, role: str | None = None,
                    detail: Any = None, namespace: str | None = None) -> None:
        """Add your own entry to the audit trail."""
        await self._db(self.store.audit, actor, role, action, target, detail, self.clock(), namespace)

    async def audit_log(self, *, target: str | None = None, actor: str | None = None, namespace=None,
                        limit: int = 100, offset: int = 0) -> list[dict]:
        return await self._db(self.store.audit_log, target=target, actor=actor,
                              namespaces=self._spaces(namespace), limit=limit, offset=offset)

    # -------------------------------------------------------------- outside

    async def signal(self, invocation_id: str, name: str, payload: Any = None) -> bool:
        """Send a signal to an invocation. False if it has already ended."""
        ok = await self._db(self.store.signal, invocation_id, name, _plain(payload, "the signal payload"),
                            None, self.clock())
        self._poke()
        if _ACTOR.get() is not None:
            await self._record(f"signal {name}", invocation_id, namespace=await self._space_of(invocation_id))
        return ok

    async def _answer(self, callback_id: str, payload: Any, error: Any, action: str) -> bool:
        inv_id, name = self._parse_callback(callback_id)
        ok = await self._db(self.store.signal, inv_id, name, payload, error, self.clock())
        self._poke()
        if _ACTOR.get() is not None:
            await self._record(action, inv_id, namespace=await self._space_of(inv_id), detail={"callback": callback_id})
        return ok

    async def resolve_callback(self, callback_id: str, value: Any = None) -> bool:
        return await self._answer(callback_id, _plain(value, "the callback value"), None, "callback resolve")

    async def reject_callback(self, callback_id: str, message: str = "rejected") -> bool:
        return await self._answer(callback_id, None, Rejected(message).to_json(), "callback reject")

    async def _settle(self, workflow: str, key: str, name: str, value: Any, error: Any, namespace, action: str) -> bool:
        ns = self._ns(namespace or self.namespace)
        ok = await self._db(self.store.resolve_promise, workflow, scoped(ns, str(key)), name, value, error, self.clock())
        self._poke()
        await self._record(action, f"{workflow}/{key}/{name}", namespace=ns, always=False)
        return ok

    async def resolve_promise(self, workflow: str, key: str, name: str, value: Any = None, *,
                              namespace: str | None = None) -> bool:
        """Settle a workflow promise from outside. False if it was already settled."""
        return await self._settle(workflow, key, name, _plain(value, "the promise value"), None, namespace,
                                  "promise resolve")

    async def reject_promise(self, workflow: str, key: str, name: str, message: str = "rejected", *,
                             namespace: str | None = None) -> bool:
        return await self._settle(workflow, key, name, None, Rejected(message).to_json(), namespace, "promise reject")

    # --------------------------------------------------------- flow control

    async def set_limit(self, scope: str, *, max_concurrent: int | None = None,
                        rate: tuple[int, float] | None = None) -> None:
        """Limit the invocations that run under a scope.

        A scope is any name you choose: ``tenant:acme``, ``user:42``,
        ``model:large``. An invocation names its scopes when it is started
        (``limits=[...]``) or through its handler, and runs only when every
        one of them has room, so limits combine. Every invocation outside the
        default namespace is also under ``namespace:<its namespace>``.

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
        await self._record("limit set", scope, detail={"max_concurrent": max_concurrent, "rate": list(rate) if rate else None})

    async def remove_limit(self, scope: str) -> bool:
        ok = await self._db(self.store.remove_limit, scope)
        self._poke()
        if ok:
            await self._record("limit remove", scope)
        return ok

    async def limits(self) -> list[dict]:
        return await self._db(self.store.limits)

    async def scope_usage(self, scope: str) -> dict:
        """How many invocations under a scope are running, waiting to run, and parked."""
        return await self._db(self.store.scope_usage, scope)

    # ------------------------------------------------------------- operator

    async def cancel(self, invocation_id: str) -> bool:
        """Ask an invocation to stop. Its handler sees ``Cancelled`` and may undo its work."""
        ns = await self._space_of(invocation_id)
        ok = await self._db(self.store.request_cancel, invocation_id, self.clock())
        self._poke()
        if ok:
            await self._record("cancel", invocation_id, namespace=ns)
        return ok

    async def kill(self, invocation_id: str) -> bool:
        """End an invocation at once, with no chance to undo anything."""
        ns = await self._space_of(invocation_id)
        ok = await self._db(self.store.kill, invocation_id, self.clock())
        self._poke()
        if ok:
            await self._record("kill", invocation_id, namespace=ns)
        return ok

    async def pause(self, invocation_id: str, reason: str = "paused by an operator") -> str:
        """Hold an invocation where it is. Returns 'paused', or 'pausing' if it stops at its next operation."""
        ns = await self._space_of(invocation_id)
        out = await self._db(self.store.request_pause, invocation_id, reason, self.clock())
        await self._record("pause", invocation_id, namespace=ns, detail={"reason": reason})
        return out

    async def resume(self, invocation_id: str) -> None:
        ns = await self._space_of(invocation_id)
        await self._db(self.store.resume, invocation_id, self.clock())
        self._poke()
        await self._record("resume", invocation_id, namespace=ns)

    async def _restart(self, row: dict) -> str:
        spec = await self._resolve((row["service"], row["handler"]))
        if spec.is_run:
            raise Conflict("a workflow runs once for each key and cannot be started again")
        ns = row.get("namespace") or "default"
        inv = self._new_invocation(spec, row["input"], unscoped(row["obj_key"]), None, None, None, None,
                                   namespace=ns, retention=row.get("retention"), tags=row.get("tags"),
                                   budget=row.get("budget"))
        inv["limits"] = row.get("limits") or inv["limits"]
        inv_id, _ = await self._db(self.store.submit, inv, self.clock())
        return inv_id

    async def restart(self, invocation_id: str) -> str:
        """Start a new invocation with the same handler, key and input as one
        that has ended, on the handler's current version. Returns the new id.

        This is how to recover an invocation that failed because its code
        changed under it. A workflow's run cannot be started again: it runs
        once for each key.
        """
        row = await self._db(self.store.get, invocation_id)
        if row is None:
            raise NotFound(invocation_id)
        if row["status"] not in TERMINAL:
            raise Conflict(f"invocation {invocation_id} has not ended ({row['status']})")
        inv_id = await self._restart(row)
        self._poke()
        await self._record("restart", invocation_id, namespace=row.get("namespace"), detail={"new": inv_id})
        return inv_id

    async def resolve_step(self, invocation_id: str, entry: int, action: str, *, value: Any = None,
                           message: str = "", memo: str | None = None) -> None:
        """Decide an at-most-once step whose outcome is unknown: 'complete'
        (with ``value``), 'fail' (with ``message``) or 'retry'. ``memo`` names
        one part inside the step (``ctx.memo``) when the decision is about that."""
        ns = await self._space_of(invocation_id)
        await self._db(self.store.resolve_step, invocation_id, entry, action,
                       _plain(value, "the step value"), message, self.clock(), memo)
        self._poke()
        await self._record(f"decide step {entry}", invocation_id, namespace=ns,
                           detail={"decision": action, **({"memo": memo} if memo else {})})

    async def bulk(self, action: str, *, status: str, service: str | None = None, handler: str | None = None,
                   key: str | None = None, namespace=None, limit: int = 1000, dry_run: bool = False) -> dict:
        """Do one thing to every invocation that matches: 'resume', 'pause',
        'cancel', 'kill' or 'restart'. ``status`` is required, so nothing is
        swept up by accident. At most ``limit`` are touched in one call;
        ``more`` in the answer says whether to ask again. ``dry_run`` only counts."""
        if action not in ("resume", "pause", "cancel", "kill", "restart"):
            raise ValueError("action must be resume, pause, cancel, kill or restart")
        ended = status in TERMINAL
        if (action == "restart") != ended:
            raise ValueError("restart is for invocations that have ended; the other actions for those that have not")
        if action == "resume" and status != "paused":
            raise ValueError("only paused invocations can be resumed")
        spaces = self._spaces(namespace)
        rows = await self._db(self.store.list, status=status, service=service, handler=handler,
                              key=None if key is None else scoped((spaces or [self.namespace])[0], key),
                              namespaces=spaces, limit=limit)
        out = {"action": action, "matched": len(rows), "changed": 0, "failed": 0, "more": len(rows) == limit}
        if dry_run:
            return out
        now, s = self.clock, self.store
        for row in rows:
            try:
                if action == "resume":
                    await self._db(s.resume, row["id"], now())
                elif action == "pause":
                    await self._db(s.request_pause, row["id"], "paused by an operator", now())
                elif action == "cancel":
                    await self._db(s.request_cancel, row["id"], now())
                elif action == "kill":
                    await self._db(s.kill, row["id"], now())
                else:
                    await self._restart(row)
                out["changed"] += 1
            except (Conflict, NotFound):
                out["failed"] += 1          # it moved on between the look and the act
        self._poke()
        await self._record(f"bulk {action}", None, namespace=spaces[0] if spaces and len(spaces) == 1 else None,
                           detail={"status": status, "service": service, "handler": handler, "key": key,
                                   "namespaces": spaces, "matched": out["matched"], "changed": out["changed"]})
        return out

    # ---------------------------------------------------------------- read

    @staticmethod
    def _present(row: dict) -> dict:
        row["obj_key"] = unscoped(row.get("obj_key"))
        row["idempotency_key"] = unscoped(row.get("idempotency_key"))
        return row

    async def get(self, invocation_id: str) -> dict:
        row = await self._db(self.store.get, invocation_id)
        if row is None:
            raise NotFound(invocation_id)
        return self._present(row)

    async def list(self, *, status: str | None = None, service: str | None = None, key: str | None = None,
                   parent: str | None = None, handler: str | None = None, namespace=None,
                   tags: dict | None = None, q: str | None = None,
                   limit: int = 100, offset: int = 0) -> list[dict]:
        """Invocations, newest first. ``namespace`` is one name or a list; left out, every namespace.
        A ``key`` is looked up in the one namespace given (or the runtime's own).
        ``tags={"customer": "acme"}`` keeps those carrying all the tags given (``"*"`` for any value);
        ``q`` looks for a text in the id, key, handler, service and tag values."""
        spaces = self._spaces(namespace)
        if key is not None:
            key = scoped(spaces[0] if spaces and len(spaces) == 1 else self.namespace, key)
        rows = await self._db(self.store.list, status=status, service=service, key=key, parent=parent,
                              handler=handler, namespaces=spaces, tags=tags, q=q, limit=limit, offset=offset)
        return [self._present(r) for r in rows]

    # ----------------------------------------------------------------- tags

    async def tag(self, invocation_id: str, tags: dict) -> dict:
        """Add tags to an invocation, ended ones included. Returns all its tags."""
        ns = await self._space_of(invocation_id)
        out = await self._db(self.store.set_tags, invocation_id, tags)
        await self._record("tag", invocation_id, namespace=ns, detail=check_tags(tags))
        return out

    async def untag(self, invocation_id: str, *names: str) -> dict:
        ns = await self._space_of(invocation_id)
        out = await self._db(self.store.remove_tags, invocation_id, list(names))
        await self._record("untag", invocation_id, namespace=ns, detail=list(names))
        return out

    async def tag_names(self, namespace=None) -> list[dict]:
        """The tag names in use and how many invocations carry each."""
        return await self._db(self.store.tag_names, self._spaces(namespace))

    async def tag_values(self, name: str, namespace=None) -> list[dict]:
        return await self._db(self.store.tag_values, name, self._spaces(namespace))

    # -------------------------------------------------------------- budgets

    async def set_budget(self, scope: str, *, tokens: int | None = None, cost: float | None = None,
                         period: str = "day") -> None:
        """Limit what model calls may spend under a scope: ``"namespace:acme"``, or a limit scope such as
        ``"tenant:acme"``; a name ending in ``*`` covers every scope that starts with it. Each invocation
        that reaches the limit pauses at its next step, with a notice, for a person to raise the limit and
        resume it. ``tokens`` counts input and output tokens together; ``cost`` needs ``Runtime(prices=...)``
        or a cost given to ``ctx.record_usage``. ``period`` is hour, day, week, month (UTC) or total."""
        await self._db(self.store.set_budget, scope, period, tokens, cost)
        self._budget_edits = getattr(self, "_budget_edits", 0) + 1       # workers here look again at once
        await self._record("set budget", scope, detail={"tokens": tokens, "cost": cost, "period": period})

    async def remove_budget(self, scope: str) -> bool:
        ok = await self._db(self.store.remove_budget, scope)
        await self._record("remove budget", scope)
        return ok

    async def budgets(self) -> list[dict]:
        """Every budget, with what has been used in its current period."""
        return await self._db(self.store.budgets)

    async def usage(self, scope: str | None = None, *, since: float | None = None, namespace=None) -> list[dict]:
        """Tokens and cost by scope and by hour. Each namespace is always counted, as ``namespace:<name>``."""
        return await self._db(self.store.usage, scope, since, self._spaces(namespace))

    async def set_invocation_budget(self, invocation_id: str, *, tokens: int | None = None,
                                    cost: float | None = None) -> None:
        """Change what one invocation may spend (to let a paused one go on)."""
        ns = await self._space_of(invocation_id)
        budget = {k: v for k, v in (("tokens", tokens), ("cost", cost)) if v is not None} or None
        await self._db(self.store.set_invocation_budget, invocation_id, budget)
        await self._record("set invocation budget", invocation_id, namespace=ns, detail=budget)

    # ------------------------------------------------------------ approvals

    async def approvals(self, *, status: str | None = "open", namespace=None, identities: list[str] | None = None,
                        invocation: str | None = None, limit: int = 100, offset: int = 0) -> list[dict]:
        """The approvals inbox, newest first. ``identities`` (a person's name and their groups) keeps
        the ones that person may decide. ``status`` is open, approved, rejected, expired or cancelled."""
        return await self._db(self.store.approvals, status=status, namespaces=self._spaces(namespace),
                              identities=identities, invocation=invocation, limit=limit, offset=offset)

    async def get_approval(self, approval_id: str) -> dict:
        a = await self._db(self.store.get_approval, approval_id)
        if a is None:
            raise NotFound(approval_id)
        return a

    async def decide_approval(self, approval_id: str, decision: str, *, by: str, comment: str | None = None,
                              identities: list[str] | None = None) -> dict:
        """Approve or reject. ``decision`` is 'approved' or 'rejected'. With ``identities`` (who ``by`` is:
        a name and groups), only someone the approval is assigned to may decide it; left out, the check is
        skipped, for code you trust."""
        a = await self._db(self.store.decide_approval, approval_id, decision, by, comment, self.clock(),
                           identities=identities)
        self._poke()
        await self._record(f"approval {decision}", a["invocation_id"], namespace=a["namespace"],
                           detail={"approval": approval_id, "by": by, "comment": comment})
        return a

    async def approve(self, approval_id: str, *, by: str, comment: str | None = None, identities=None) -> dict:
        return await self.decide_approval(approval_id, "approved", by=by, comment=comment, identities=identities)

    async def reject(self, approval_id: str, *, by: str, comment: str | None = None, identities=None) -> dict:
        return await self.decide_approval(approval_id, "rejected", by=by, comment=comment, identities=identities)

    async def delegate_approval(self, approval_id: str, to: list[str] | str, *, by: str, identities=None) -> dict:
        """Hand an open approval to others (names or groups). Those it was with can no longer decide it."""
        to = [to] if isinstance(to, str) else list(to)
        a = await self._db(self.store.delegate_approval, approval_id, to, by, self.clock(), identities=identities)
        await self._record("approval delegated", a["invocation_id"], namespace=a["namespace"],
                           detail={"approval": approval_id, "by": by, "to": to})
        return a

    async def _escalate_approvals(self) -> int:
        return len(await self._db(self.store.escalate_due, self.clock()))

    def approval_link(self, approval_id: str, who: str, decision: str | None = None) -> str | None:
        """An address where ``who`` can decide an approval without signing in. It carries a signature, so it
        cannot be made up; anyone holding it can decide as ``who`` (and only if ``who`` may decide). None
        without ``approval_secret`` and ``public_url``."""
        if not self.approval_secret or not self.public_url:
            return None
        from urllib.parse import quote
        link = f"{self.public_url}/approve/{quote(approval_id, safe='')}?who={quote(who, safe='')}&sig={self._link_sig(approval_id, who)}"
        return link + (f"&d={decision}" if decision else "")

    def _link_sig(self, approval_id: str, who: str) -> str:
        import hmac as _hmac
        return _hmac.new((self.approval_secret or "").encode(), f"{approval_id}|{who}".encode(), hashlib.sha256).hexdigest()[:40]

    def link_valid(self, approval_id: str, who: str, sig: str) -> bool:
        import hmac as _hmac
        return bool(self.approval_secret) and _hmac.compare_digest(self._link_sig(approval_id, who), sig or "")

    # ------------------------------------------------------------- sessions

    async def session_history(self, session_id: str, *, namespace: str | None = None, limit: int | None = None) -> dict:
        """What a session holds: ``{"summary", "messages": [{"seq", "message"}], "count"}``."""
        return await self._db(self.store.session_get, self._ns(namespace or self.namespace), session_id, limit)

    async def sessions(self, *, namespace=None, limit: int = 100, offset: int = 0) -> list[dict]:
        return await self._db(self.store.sessions, self._spaces(namespace), limit, offset)

    async def append_to_session(self, session_id: str, *messages: dict, namespace: str | None = None) -> None:
        """Add messages to a session from outside a handler."""
        ns = self._ns(namespace or self.namespace)
        await self._db(self.store.session_write, ns, session_id,
                       [("append", [_plain(m, "a session message") for m in messages])], self.clock())

    async def erase_session(self, session_id: str, *, namespace: str | None = None) -> dict:
        """Remove a session and every message in it."""
        ns = self._ns(namespace or self.namespace)
        out = await self._db(self.store.erase_session, ns, session_id)
        await self._record("erase session", session_id, namespace=ns, detail=out)
        return out

    async def journal(self, invocation_id: str) -> list[dict]:
        return await self._db(self.store.journal, invocation_id)

    async def counts(self, namespace=None) -> dict:
        return await self._db(self.store.counts, self._spaces(namespace))

    async def namespaces(self) -> list[str]:
        return await self._db(self.store.namespaces)

    async def get_state(self, service: str, key: str, *, namespace: str | None = None) -> dict:
        """The state kept for an entity or workflow key."""
        return await self._db(self.store.get_state, service, scoped(self._ns(namespace or self.namespace), str(key)))

    async def stream(self, invocation_id: str, *, after: int = 0, poll: float = 0.1) -> AsyncIterator[dict]:
        """What an invocation has sent with ``ctx.emit``, as it arrives.

            async for event in rt.stream(invocation_id):
                print(event["data"])

        Each event has ``seq`` (pass the last one seen as ``after`` to carry
        on from there), ``step``, ``attempt`` and ``data``. Ends when the
        invocation has ended and everything has been read.
        """
        while True:
            rows, status = await self._db(self.store.stream_read, invocation_id, after)
            if status is None:
                raise NotFound(invocation_id)
            for row in rows:
                after = row["seq"]
                yield row
            if not rows:
                if status in TERMINAL:
                    return
                await asyncio.sleep(poll)

    # ------------------------------------------------------------ retention

    async def purge(self, older_than: float, *, namespace=None) -> int:
        """Remove invocations that ended more than ``older_than`` seconds ago."""
        n = await self._db(self.store.purge, self.clock() - older_than, self._spaces(namespace))
        await self._record("purge", None, detail={"older_than": older_than, "namespaces": self._spaces(namespace), "removed": n})
        return n

    async def purge_audit(self, older_than: float) -> int:
        """Remove audit entries older than ``older_than`` seconds. This is itself recorded."""
        n = await self._db(self.store.purge_audit, self.clock() - older_than)
        await self._record("purge audit", None, detail={"older_than": older_than, "removed": n})
        return n

    async def erase(self, service: str, key: str, *, namespace: str | None = None) -> dict:
        """Remove everything kept for one key of an entity or workflow: its
        ended invocations and their journals, its state and its promises. For
        requests to delete a person's data. Refused while an invocation for
        the key is still going."""
        ns = self._ns(namespace or self.namespace)
        out = await self._db(self.store.erase, service, scoped(ns, str(key)))
        await self._record("erase", f"{service}/{key}", namespace=ns, detail=out)
        return out

    # ------------------------------------------------------------ schedules

    async def schedule(self, name: str, target, *, cron: str | None = None, every: float | None = None,
                       input: Any = None, key: str | None = None, tz: str | None = None,
                       overlap: str = "allow", limits: list | tuple | None = None,
                       namespace: str | None = None) -> None:
        """Start a handler on a schedule.

            await rt.schedule("morning-report", report, cron="0 7 * * mon-fri", tz="Europe/London")
            await rt.schedule("sweep", sweep, every=300)

        Call it when your application starts: a schedule is kept by name, so
        asking again changes it and never doubles it. Each due time starts the
        handler once however many workers are running. Times missed while
        nothing was running are not made up: the handler runs once, then the
        schedule carries on from now. ``overlap="skip"`` leaves a time out if
        the last run has not ended.
        """
        if (cron is None) == (every is None):
            raise ValueError("give cron or every, one of them")
        if overlap not in ("allow", "skip"):
            raise ValueError("overlap is 'allow' or 'skip'")
        if not _NAME.match(name):
            raise ValueError(f"bad schedule name {name!r}: use letters, digits, '_' and '-'")
        if every is not None and every < 1:
            raise ValueError("every must be at least one second")
        spec = await self._resolve(target)
        ns = self._ns(namespace or self.namespace)
        self._new_invocation(spec, input, key, None, None, None, None, limits, ns)     # checks the key and the input
        now = self.clock()
        row = {"namespace": ns, "name": name, "service": spec.service, "handler": spec.name,
               "obj_key": None if key is None else str(key), "input": _plain(input, "the input"), "cron": cron,
               "every": every, "tz": tz, "overlap": overlap, "limits": list(limits or ()),
               "next_at": _cron(cron, tz).next(now) if cron else now + every}
        new = await self._db(self.store.put_schedule, row, now)
        if new or _ACTOR.get() is not None:
            await self._record("schedule set", name, namespace=ns, detail={"cron": cron, "every": every, "tz": tz,
                                                                         "handler": f"{spec.service}.{spec.name}"})

    async def unschedule(self, name: str, *, namespace: str | None = None) -> bool:
        ns = self._ns(namespace or self.namespace)
        ok = await self._db(self.store.delete_schedule, ns, name)
        if ok:
            await self._record("schedule remove", name, namespace=ns)
        return ok

    async def pause_schedule(self, name: str, *, namespace: str | None = None) -> bool:
        ns = self._ns(namespace or self.namespace)
        ok = await self._db(self.store.pause_schedule, ns, name, True, None, self.clock())
        if ok:
            await self._record("schedule pause", name, namespace=ns)
        return ok

    async def resume_schedule(self, name: str, *, namespace: str | None = None) -> bool:
        ns = self._ns(namespace or self.namespace)
        now = self.clock()
        found = [s for s in await self._db(self.store.schedules, [ns]) if s["name"] == name]
        if not found:
            return False
        s = found[0]
        next_at = _cron(s["cron"], s["tz"]).next(now) if s["cron"] else now + s["every"]
        await self._db(self.store.pause_schedule, ns, name, False, next_at, now)
        await self._record("schedule resume", name, namespace=ns)
        return True

    async def schedules(self, namespace=None) -> list[dict]:
        return await self._db(self.store.schedules, self._spaces(namespace))

    def _plan(self, s: dict):
        """For the store: the invocation a due schedule starts, and its next time."""
        spec = self._handlers.get((s["service"], s["handler"])) or self._remote.get((s["service"], s["handler"]))
        if spec is None:
            return None                     # another process knows this handler; leave it to that one
        now, due = self.clock(), s["next_at"]
        if s["cron"]:
            next_at = _cron(s["cron"], s["tz"]).next(max(now, due))
        else:
            next_at = due + s["every"] * max(1, math.ceil((now - due) / s["every"] + 1e-9))
        inv = self._new_invocation(spec, s["input"], s["obj_key"], f"schedule:{s['name']}:{int(due)}", None,
                                   {"schedule": s["name"]}, None, s["limits"], s["namespace"])
        if spec.is_run:                     # a workflow runs once for a key: give each time its own
            inv["id"] = uuid.uuid4().hex
        return inv, next_at

    async def _fire_schedules(self) -> list[str]:
        started = await self._db(self.store.fire_schedules, self.clock(), self._plan)
        if started:
            self._poke()
        return started

    # --------------------------------------------------------------- alerts

    def alert_to(self, url: str, *, kinds: tuple | list = ("paused", "failed"), format: str = "json",
                 headers: dict | None = None, namespaces: list | None = None) -> None:
        """Tell an address when an invocation needs attention.

        ``paused`` is sent when an invocation stops for a person to decide
        (a step whose outcome is unknown, retries that ran out under
        ``on_exhausted="pause"``, or a spent budget); ``failed`` when one fails
        for good; ``approval`` when an approval is asked for, handed on or
        escalated; ``completed`` and ``cancelled`` when one ends that way. The
        notice is written in the same transaction as the change and sent by a
        worker, again and again with growing gaps until the address answers
        with success, so none is lost if the address is down for a while.

        ``format="json"`` posts ``{kind, invocation_id, namespace, service,
        handler, reason, at, url}`` (and the approval, for ``approval``);
        ``format="slack"`` posts a Slack message to an incoming-webhook address
        (with Approve and Reject buttons when ``VSRT_SLACK_SIGNING_SECRET`` is
        set and the Slack app's interactivity points at ``/v1/integrations/slack``);
        ``format="teams"`` posts a card to a Teams webhook. Also set by
        VSRT_ALERT_WEBHOOK and VSRT_ALERT_SLACK_WEBHOOK.
        """
        if not url.startswith(("http://", "https://")):
            raise ValueError("an alert address starts with http:// or https://")
        if format not in ("json", "slack", "teams"):
            raise ValueError("format is 'json', 'slack' or 'teams'")
        headers = dict(headers or {})
        self._add_destination(hashlib.sha256(url.encode()).hexdigest()[:12], kinds, namespaces,
                              lambda a: self._post(url, self._alert_body(a, format), headers))

    def _add_destination(self, ident: str, kinds, namespaces, send: Callable) -> None:
        self._alert_to.append({"id": ident, "kinds": set(kinds), "namespaces": None if namespaces is None else set(namespaces),
                               "send": send})

    def notify_email(self, *, host: str, sender: str, to: list[str] | str = (), port: int = 587,
                     username: str | None = None, password: str | None = None, starttls: bool = True,
                     ssl: bool = False, kinds: tuple | list = ("approval",), directory: dict | Callable | None = None,
                     namespaces: list | None = None) -> None:
        """Send notices by email. An approval goes to each person it is assigned to (an assignee that
        contains '@', or ``email:name@example.com``, or a name or group ``directory`` maps to addresses:
        a dict of name to list, or a function of the name). With ``approval_secret`` and ``public_url``
        set, each message carries the person's own links to approve or reject without signing in.
        Other kinds go to ``to``."""
        to = [to] if isinstance(to, str) else list(to)

        def addresses(name: str) -> list[str]:
            found = directory(name) if callable(directory) else (directory or {}).get(name)
            if found:
                return [found] if isinstance(found, str) else list(found)
            name = name[6:] if name.startswith("email:") else name
            return [name] if "@" in name else []

        def send(a: dict) -> None:
            import smtplib
            from email.message import EmailMessage
            letters = []
            if a["kind"] == "approval":
                ap = self.store.get_approval((a.get("detail") or {}).get("approval", ""))
                if ap is None:
                    return
                event = (a.get("detail") or {}).get("event")
                who = (a.get("detail") or {}).get("to") if event in ("escalated", "delegated") else ap["assignees"]
                for person in who or []:
                    for addr in addresses(person):
                        letters.append((addr, person, ap))
            else:
                letters = [(addr, None, None) for addr in to]
            if not letters:
                return
            smtp = (smtplib.SMTP_SSL if ssl else smtplib.SMTP)(host, port, timeout=15)
            try:
                if starttls and not ssl:
                    smtp.starttls()
                if username:
                    smtp.login(username, password or "")
                for addr, person, ap in letters:
                    msg = EmailMessage()
                    msg["From"], msg["To"] = sender, addr
                    if ap is not None:
                        msg["Subject"] = f"Approval needed: {ap['title']}"
                        lines = [ap["title"], ""]
                        if ap.get("detail") is not None:
                            lines += [json.dumps(ap["detail"], indent=2, default=str)[:2000], ""]
                        for label, d in (("Approve", "approved"), ("Reject", "rejected")):
                            link = self.approval_link(ap["id"], person, d)
                            if link:
                                lines.append(f"{label}: {link}")
                        if not self.approval_secret and self.public_url:
                            lines.append(f"Open it: {self.public_url}/#/approvals/{ap['id']}")
                        msg.set_content("\n".join(lines))
                    else:
                        msg["Subject"] = f"{a['kind']}: {a['service']}.{a['handler']}"
                        msg.set_content(f"{a['service']}.{a['handler']} {a['kind']}\n{a.get('reason') or ''}\n"
                                        + (f"{self.public_url}/#/invocations/{a['invocation_id']}" if self.public_url else a["invocation_id"]))
                    smtp.send_message(msg)
            finally:
                smtp.quit()

        self._add_destination("email:" + hashlib.sha256(f"{host}:{sender}".encode()).hexdigest()[:10], kinds, namespaces, send)

    def sink(self, sink, *, kinds: tuple | list = ("completed", "failed", "cancelled"), namespaces: list | None = None,
             include_result: bool = True) -> None:
        """Publish an event when an invocation ends: ``sink`` is one of ``vsruntime.sinks`` (a signed webhook,
        SQS, SNS, EventBridge, Kafka, Pub/Sub, Event Hubs) or any object with ``ident`` and ``send(event)``.
        The event is a CloudEvents 1.0 document. Delivery is at least once, written with the end of the
        invocation and sent by a worker with retries; the event's ``id`` is the same on every attempt, so a
        receiver can drop a repeat. Set the same sinks on every process that runs a worker: the one that
        ends an invocation decides whether to write its event. A killed invocation sends none."""
        kinds = tuple(kinds)
        if not set(kinds) <= {"completed", "failed", "cancelled", "paused"}:
            raise ValueError("kinds are completed, failed, cancelled and paused")
        self._add_destination("sink:" + sink.ident, kinds, namespaces,
                              lambda a: sink.send(self._event(a, include_result)))

    def event_kinds(self) -> tuple:
        """The kinds of ending that some sink or address wants written down."""
        return tuple(sorted({k for d in self._alert_to for k in d["kinds"] if k in ("completed", "cancelled")}))

    def _event(self, a: dict, include_result: bool) -> dict:
        import datetime
        row = self.store.get(a["invocation_id"]) or {}
        data = {"invocation_id": a["invocation_id"], "namespace": a["namespace"], "service": a["service"],
                "handler": a["handler"], "key": unscoped(row.get("obj_key")), "status": row.get("status"),
                "tags": row.get("tags"), "error": row.get("error"), "created_at": row.get("created_at"),
                "completed_at": row.get("completed_at"), "reason": a.get("reason") or None}
        if include_result:
            data["result"] = row.get("result")
        return {"specversion": "1.0", "id": a["id"], "source": f"vsrt/{a['namespace']}/{a['service']}.{a['handler']}",
                "type": f"vsrt.invocation.{a['kind']}", "subject": a["invocation_id"],
                "time": datetime.datetime.fromtimestamp(a["at"], datetime.timezone.utc).isoformat(),
                "datacontenttype": "application/json", "data": data}

    def _alert_body(self, a: dict, form: str) -> dict:
        link = f"{self.public_url}/#/invocations/{a['invocation_id']}" if self.public_url else None
        if a["kind"] == "approval":
            return self._approval_body(a, form)
        what = {"paused": "needs a decision", "failed": "failed", "completed": "completed", "cancelled": "was cancelled"}.get(a["kind"], a["kind"])
        if form == "slack":
            text = (f"*{a['service']}.{a['handler']}* {what}" + (f" in `{a['namespace']}`" if a["namespace"] != "default" else "")
                    + f"\n{a['reason'] or ''}\n" + (f"<{link}|Open it>" if link else f"`{a['invocation_id']}`"))
            return {"text": text}
        if form == "teams":
            return self._teams_card(f"{a['service']}.{a['handler']} {what}", a["reason"] or "", [("Open it", link)] if link else [])
        return {"kind": a["kind"], "invocation_id": a["invocation_id"], "namespace": a["namespace"],
                "service": a["service"], "handler": a["handler"], "reason": a["reason"], "at": a["at"], "url": link}

    @staticmethod
    def _teams_card(title: str, text: str, links: list) -> dict:
        return {"type": "message", "attachments": [{"contentType": "application/vnd.microsoft.card.adaptive", "content": {
            "$schema": "http://adaptivecards.io/schemas/adaptive-card.json", "type": "AdaptiveCard", "version": "1.4",
            "body": [{"type": "TextBlock", "text": title, "weight": "Bolder", "wrap": True},
                     *([{"type": "TextBlock", "text": text, "wrap": True}] if text else [])],
            "actions": [{"type": "Action.OpenUrl", "title": t, "url": u} for t, u in links if u]}}]}

    def _approval_body(self, a: dict, form: str) -> dict:
        d = a.get("detail") or {}
        ap = self.store.get_approval(d.get("approval", "")) or {"id": d.get("approval"), "title": a.get("reason"), "assignees": [],
                                                                "status": "unknown", "detail": None, "level": 0}
        event = d.get("event", "requested")
        headline = {"requested": "Approval needed", "escalated": "Approval escalated (nobody has answered)",
                    "delegated": "Approval handed on"}.get(event, "Approval")
        link = f"{self.public_url}/#/approvals/{ap['id']}" if self.public_url else None
        if form == "slack":
            who = ", ".join(ap["assignees"]) or "anyone who may"
            text = f"*{headline}:* {ap['title']}\nFor: {who}" + (f"\n```{json.dumps(ap['detail'], default=str)[:600]}```" if ap.get("detail") is not None else "")
            blocks = [{"type": "section", "text": {"type": "mrkdwn", "text": text}}]
            if self.slack_signing_secret:
                blocks.append({"type": "actions", "elements": [
                    {"type": "button", "text": {"type": "plain_text", "text": "Approve"}, "style": "primary",
                     "action_id": "vsrt_approved", "value": ap["id"]},
                    {"type": "button", "text": {"type": "plain_text", "text": "Reject"}, "style": "danger",
                     "action_id": "vsrt_rejected", "value": ap["id"]}]})
            elif link:
                blocks.append({"type": "section", "text": {"type": "mrkdwn", "text": f"<{link}|Open it to decide>"}})
            return {"text": f"{headline}: {ap['title']}", "blocks": blocks}
        if form == "teams":
            return self._teams_card(f"{headline}: {ap['title']}", f"For: {', '.join(ap['assignees']) or 'anyone who may'}",
                                    [("Open it to decide", link)] if link else [])
        return {"kind": "approval", "event": event, "invocation_id": a["invocation_id"], "namespace": a["namespace"],
                "service": a["service"], "handler": a["handler"], "at": a["at"], "url": link,
                "approval": {k: ap.get(k) for k in ("id", "title", "detail", "assignees", "status", "level")}}

    @staticmethod
    def _post(url: str, body: dict, headers: dict) -> None:
        req = urllib.request.Request(url, data=json.dumps(body).encode(), method="POST",
                                     headers={"Content-Type": "application/json", "User-Agent": "vs-agent-runtime",
                                              **headers})
        with urllib.request.urlopen(req, timeout=10) as response:      # raises for 4xx and 5xx
            response.read()

    async def _send_alerts(self) -> int:
        """Send what is waiting. Called by workers; does nothing in a process with no address set."""
        if not self._alert_to:
            return 0
        sent = 0
        for a in await self._db(self.store.claim_alerts, self.clock()):
            ok, had = True, list(a["sent_to"])
            for dest in self._alert_to:
                if a["kind"] not in dest["kinds"] or (dest["namespaces"] is not None and a["namespace"] not in dest["namespaces"]):
                    continue
                if dest["id"] in had:
                    continue                    # this address already has it; only the one that failed is tried again
                try:
                    await asyncio.to_thread(dest["send"], a)
                    had.append(dest["id"])
                except Exception as exc:
                    ok = False
                    log.warning("could not send an alert for %s: %r; it will be tried again", a["invocation_id"], exc)
            await self._db(self.store.alert_sent, a["id"], had, ok, self.clock())
            sent += ok
        return sent

    async def alerts(self, *, namespace=None, limit: int = 100) -> list[dict]:
        """The latest notices, sent or not."""
        return await self._db(self.store.alerts, namespaces=self._spaces(namespace), limit=limit)

    async def _upkeep(self) -> None:
        """Slow housekeeping, run by workers every half minute or so."""
        now = self.clock()
        await self._db(self.store.purge_due, now)
        await self._db(self.store.prune_alerts, now - 14 * 86400)
        await self._refresh_remote()
