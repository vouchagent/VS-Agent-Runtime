"""An HTTP API to start, watch and control invocations.

Needs the ``http`` extra: ``pip install 'vs-agent-runtime[http]'``.

Every ``/v1`` address needs ``Authorization: Bearer <token>``. A token has a
name and one of three roles:

* ``viewer`` can read: invocations, journals, state, counts, limits, metrics.
* ``operator`` can also start invocations and act on them: signal, pause,
  resume, cancel, kill, restart, decide a step, settle a callback or promise.
* ``admin`` can also change limits and read the audit trail.

Every change made through the API is written to the audit trail with the
name of the token that made it.
"""
from __future__ import annotations

import hashlib
import hmac
import json
import time
from contextlib import asynccontextmanager
from importlib import resources

from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import JSONResponse, Response
from starlette.routing import Route

from .errors import Conflict, InvocationFailed, NotFound, TerminalError
from .runtime import Runtime

ROLES = {"viewer": 1, "operator": 2, "admin": 3}


class Access:
    """The tokens the API accepts.

        Access([{"name": "dashboard", "role": "viewer", "token": "..."},
                {"name": "ops", "role": "operator", "sha256": "<hex digest of the token>"}])

    Give ``sha256`` instead of ``token`` to keep the secret itself out of the
    configuration. Only digests are kept in memory.
    """

    def __init__(self, entries: list[dict]):
        self._by_digest: dict[str, tuple[str, str]] = {}
        for e in entries:
            role = e.get("role", "admin")
            if role not in ROLES:
                raise ValueError(f"role must be one of {', '.join(ROLES)}; got {role!r}")
            if not e.get("name"):
                raise ValueError("every token needs a name; it is what the audit trail shows")
            digest = (e.get("sha256") or "").lower() or (
                hashlib.sha256(e["token"].encode()).hexdigest() if e.get("token") else "")
            if len(digest) != 64:
                raise ValueError(f"token '{e['name']}' needs a 'token' or a 'sha256' of 64 hex characters")
            if e.get("token") is not None and len(e["token"]) < 16 and not e.get("allow_short"):
                raise ValueError(f"token '{e['name']}' is shorter than 16 characters")
            self._by_digest[digest] = (e["name"], role)

    @classmethod
    def single(cls, token: str) -> "Access":
        return cls([{"name": "admin", "role": "admin", "token": token, "allow_short": True}])

    @classmethod
    def from_file(cls, path: str) -> "Access":
        with open(path) as f:
            doc = json.load(f)
        return cls(doc["tokens"] if isinstance(doc, dict) else doc)

    def who(self, header: str) -> tuple[str, str] | None:
        if not header.startswith("Bearer "):
            return None
        given = hashlib.sha256(header[7:].encode()).hexdigest()
        found = None
        for digest, who in self._by_digest.items():       # look at every one: no early exit to time
            if hmac.compare_digest(digest, given):
                found = who
        return found


_PUBLIC = ("id", "service", "handler", "handler_version", "obj_key", "status", "input", "headers", "result", "error", "attempt",
           "idempotency_key", "limits", "parent_id", "pause_reason", "cancel_requested", "next_run_at", "wake_at",
           "created_at", "updated_at", "completed_at")


def _view(row: dict) -> dict:
    out = {k: row.get(k) for k in _PUBLIC}
    out["key"] = out.pop("obj_key")
    return out


# The console's files hold no data: they are served to anyone, and every call
# the console then makes to /v1 needs the token. The policy below lets the page
# load only its own script and stylesheet and talk only to this server.
_CONSOLE_HEADERS = {
    "Content-Security-Policy": ("default-src 'none'; script-src 'self'; style-src 'self'; connect-src 'self'; "
                                "img-src 'self'; base-uri 'none'; form-action 'none'; frame-ancestors 'none'"),
    "X-Content-Type-Options": "nosniff",
    "X-Frame-Options": "DENY",
    "Referrer-Policy": "no-referrer",
    "Cache-Control": "no-cache",
}
_CONSOLE_FILES = {"index.html": "text/html; charset=utf-8", "app.js": "text/javascript; charset=utf-8",
                  "style.css": "text/css; charset=utf-8"}


def _console_file(name: str) -> Response:
    data = resources.files("vsruntime").joinpath("console", name).read_bytes()
    return Response(data, media_type=_CONSOLE_FILES[name], headers=_CONSOLE_HEADERS)


def create_app(runtime: Runtime, *, token: str | None = None, access: Access | None = None, worker=None,
               console: bool = True) -> Starlette:
    """Build the web application.

    ``token`` is one administrator's secret; ``access`` is a set of named
    tokens with roles. Pass neither only for local experiments: the API is
    then open to anyone who can reach it.
    ``worker``, if given, is started and stopped with the application.
    ``console=False`` leaves out the web console served at ``/``.
    """

    if token is not None and access is None:
        access = Access.single(token)
    started_at = time.time()

    async def body(request: Request):
        raw = await request.body()
        if not raw.strip():
            return None
        try:
            return json.loads(raw)
        except ValueError:
            raise ValueError("the request body is not JSON")

    def number(request: Request, name: str) -> float | None:
        raw = request.query_params.get(name)
        if raw in (None, ""):
            return None
        try:
            return float(raw)
        except ValueError:
            raise ValueError(f"'{name}' must be a number of seconds")

    def guarded(fn, role: str = "viewer", record: str | None = None):
        async def endpoint(request: Request):
            who = ("anyone", "admin")
            if access is not None:
                who = access.who(request.headers.get("authorization", ""))
                if who is None:
                    return JSONResponse({"error": "missing or wrong token"}, status_code=401,
                                        headers={"WWW-Authenticate": "Bearer"})
                if ROLES[who[1]] < ROLES[role]:
                    return JSONResponse({"error": f"this needs the {role} role; the token '{who[0]}' is a {who[1]}"},
                                        status_code=403)
            request.state.actor, request.state.role = who
            request.state.audit = None
            try:
                response = await fn(request)
            except NotFound as exc:
                return JSONResponse({"error": f"not found: {exc}"}, status_code=404)
            except Conflict as exc:
                return JSONResponse({"error": str(exc)}, status_code=409)
            except (ValueError, TypeError, KeyError) as exc:
                return JSONResponse({"error": str(exc)}, status_code=400)
            except TerminalError as exc:
                return JSONResponse({"error": exc.message, "code": exc.code}, status_code=400)
            if record:
                p = dict(request.path_params)
                action = record.format(**p) if "{" in record else record
                target = request.state.audit or p.get("id") or p.get("scope") or p.get("callback") or (
                    "/".join(str(p[k]) for k in ("workflow", "key", "name") if k in p) or None)
                await runtime.audit(who[0], action, target, role=who[1])
            return response
        return endpoint

    async def waited(inv_id: str, wait: float | None, started: int = 202):
        if wait is None:
            return JSONResponse(_view(await runtime.get(inv_id)), status_code=started)
        try:
            await runtime.result(inv_id, wait)
        except (InvocationFailed, TimeoutError):
            pass
        return JSONResponse(_view(await runtime.get(inv_id)))

    async def invoke(request: Request):
        p, q = request.path_params, request.query_params
        inv_id = await runtime.submit(
            (p["service"], p["handler"]), await body(request), key=q.get("key"),
            idempotency_key=request.headers.get("idempotency-key"), delay=number(request, "delay"),
            limits=q.getlist("limit") or None,
        )
        request.state.audit = inv_id
        return await waited(inv_id, number(request, "wait"))

    async def list_invocations(request: Request):
        q = request.query_params
        rows = await runtime.list(status=q.get("status"), service=q.get("service"), key=q.get("key"),
                                  parent=q.get("parent"), limit=min(int(q.get("limit", 100)), 1000), offset=int(q.get("offset", 0)))
        return JSONResponse({"invocations": [_view(r) for r in rows]})

    async def get_invocation(request: Request):
        return await waited(request.path_params["id"], number(request, "wait"), started=200)

    async def get_journal(request: Request):
        inv_id = request.path_params["id"]
        await runtime.get(inv_id)
        return JSONResponse({"entries": await runtime.journal(inv_id)})

    async def signal(request: Request):
        p = request.path_params
        return JSONResponse({"delivered": await runtime.signal(p["id"], p["name"], await body(request))})

    async def control(request: Request):
        inv_id, action = request.path_params["id"], request.path_params["action"]
        doc = await body(request) or {}
        if action == "cancel":
            changed = await runtime.cancel(inv_id)
        elif action == "kill":
            changed = await runtime.kill(inv_id)
        elif action == "pause":
            changed = await runtime.pause(inv_id, doc.get("reason") or "paused by an operator")
        elif action == "resume":
            await runtime.resume(inv_id)
            changed = True
        elif action == "restart":
            new_id = await runtime.restart(inv_id)
            return JSONResponse({"changed": True, "invocation": _view(await runtime.get(new_id))}, status_code=202)
        else:
            raise NotFound(action)
        return JSONResponse({"changed": changed, "invocation": _view(await runtime.get(inv_id))})

    async def step(request: Request):
        doc = await body(request) or {}
        await runtime.resolve_step(request.path_params["id"], int(request.path_params["entry"]),
                                   doc.get("action", ""), value=doc.get("value"), message=doc.get("message", ""))
        return JSONResponse({"invocation": _view(await runtime.get(request.path_params["id"]))})

    async def callback(request: Request):
        cb, action = request.path_params["callback"], request.path_params["action"]
        doc = await body(request)
        if action == "resolve":
            ok = await runtime.resolve_callback(cb, doc)
        elif action == "reject":
            ok = await runtime.reject_callback(cb, (doc or {}).get("message", "rejected"))
        else:
            raise NotFound(action)
        return JSONResponse({"delivered": ok})

    async def promise(request: Request):
        p = request.path_params
        doc = await body(request)
        if p["action"] == "resolve":
            ok = await runtime.resolve_promise(p["workflow"], p["key"], p["name"], doc)
        elif p["action"] == "reject":
            ok = await runtime.reject_promise(p["workflow"], p["key"], p["name"], (doc or {}).get("message", "rejected"))
        else:
            raise NotFound(p["action"])
        return JSONResponse({"settled": ok})

    async def state(request: Request):
        p = request.path_params
        return JSONResponse({"state": await runtime.get_state(p["service"], p["key"])})

    async def handlers(request: Request):
        return JSONResponse({"handlers": [
            {"service": s.service, "handler": s.name, "kind": s.kind, "needs_key": s.needs_key,
             "one_at_a_time_per_key": s.exclusive, "version": s.version,
             "versions": sorted(runtime._versions.get((s.service, s.name), {}))}
            for s in runtime.handlers()
        ]})

    async def whoami(request: Request):
        return JSONResponse({"name": request.state.actor, "role": request.state.role})

    async def audit_log(request: Request):
        q = request.query_params
        rows = await runtime.audit_log(target=q.get("target"), actor=q.get("actor"),
                                       limit=min(int(q.get("limit", 100)), 1000), offset=int(q.get("offset", 0)))
        return JSONResponse({"entries": rows})

    async def metrics(request: Request):
        lines = ["# HELP vsrt_invocations Invocations by status.", "# TYPE vsrt_invocations gauge"]
        for status, n in sorted((await runtime.counts()).items()):
            lines.append(f'vsrt_invocations{{status="{status}"}} {n}')
        lines += ["# HELP vsrt_uptime_seconds Seconds since this server started.", "# TYPE vsrt_uptime_seconds gauge",
                  f"vsrt_uptime_seconds {time.time() - started_at:.0f}"]
        if worker is not None:
            lines += ["# HELP vsrt_worker_running Invocations this server's worker is running now.",
                      "# TYPE vsrt_worker_running gauge", f"vsrt_worker_running {len(worker._running)}",
                      "# HELP vsrt_worker_total What this server's worker has done since it started.",
                      "# TYPE vsrt_worker_total counter"]
            lines += [f'vsrt_worker_total{{what="{k}"}} {v}' for k, v in sorted(worker.counters.items())]
        return Response("\n".join(lines) + "\n", media_type="text/plain; version=0.0.4; charset=utf-8")

    async def ready(request: Request):
        try:
            version = await runtime._db(runtime.store.schema_version)
        except Exception:
            return JSONResponse({"ok": False, "error": "the database cannot be reached"}, status_code=503)
        return JSONResponse({"ok": True, "schema": version})

    async def counts(request: Request):
        return JSONResponse({"counts": await runtime.counts()})

    async def limits(request: Request):
        rows = await runtime.limits()
        for row in rows:
            if not row["scope"].endswith("*"):
                row["usage"] = await runtime.scope_usage(row["scope"])
        return JSONResponse({"limits": rows})

    async def limit(request: Request):
        scope = request.path_params["scope"]
        request.state.audit = scope
        if request.method == "DELETE":
            return JSONResponse({"removed": await runtime.remove_limit(scope)})
        doc = await body(request) or {}
        rate = doc.get("rate")
        await runtime.set_limit(scope, max_concurrent=doc.get("max_concurrent"),
                                rate=(rate["count"], rate["seconds"]) if rate else None)
        return JSONResponse({"scope": scope, "usage": await runtime.scope_usage(scope)})

    async def health(request: Request):
        return JSONResponse({"ok": True})

    @asynccontextmanager
    async def lifespan(app):
        await runtime.init()
        if worker is not None:
            await worker.start()
        try:
            yield
        finally:
            if worker is not None:
                await worker.stop()

    async def console_page(request: Request):
        return _console_file("index.html")

    async def console_asset(request: Request):
        name = request.path_params["name"]
        if name not in _CONSOLE_FILES or name == "index.html":
            return Response("not found", status_code=404)
        return _console_file(name)

    async def no_icon(request: Request):
        return Response(status_code=204)

    pages = [Route("/", console_page), Route("/console", console_page), Route("/favicon.ico", no_icon),
             Route("/console/{name}", console_asset)] if console else []
    g = guarded
    op = lambda fn, what: guarded(fn, "operator", what)
    return Starlette(lifespan=lifespan, routes=pages + [
        Route("/health", health),
        Route("/ready", ready),
        Route("/metrics", g(metrics)),
        Route("/v1/whoami", g(whoami)),
        Route("/v1/handlers", g(handlers)),
        Route("/v1/counts", g(counts)),
        Route("/v1/audit", guarded(audit_log, "admin")),
        Route("/v1/invoke/{service}/{handler}", op(invoke, "start {service}.{handler}"), methods=["POST"]),
        Route("/v1/invocations", g(list_invocations)),
        Route("/v1/invocations/{id}", g(get_invocation)),
        Route("/v1/invocations/{id}/journal", g(get_journal)),
        Route("/v1/invocations/{id}/signals/{name}", op(signal, "signal {name}"), methods=["POST"]),
        Route("/v1/invocations/{id}/steps/{entry:int}", op(step, "decide step {entry}"), methods=["POST"]),
        Route("/v1/invocations/{id}/{action}", op(control, "{action}"), methods=["POST"]),
        Route("/v1/callbacks/{callback}/{action}", op(callback, "callback {action}"), methods=["POST"]),
        Route("/v1/promises/{workflow}/{key}/{name}/{action}", op(promise, "promise {action}"), methods=["POST"]),
        Route("/v1/state/{service}/{key}", g(state)),
        Route("/v1/limits", g(limits)),
        Route("/v1/limits/{scope:path}", guarded(limit, "admin", "limit"), methods=["PUT", "DELETE"]),
    ])
