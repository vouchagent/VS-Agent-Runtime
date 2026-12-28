"""An HTTP API to start, watch and control invocations.

Needs the ``http`` extra: ``pip install 'vs-agent-runtime[http]'``.

Every ``/v1`` address needs ``Authorization: Bearer <token>``. Whoever holds
the token can start any handler and stop any invocation, so treat it as an
administrator's secret.
"""
from __future__ import annotations

import hmac
import json
from contextlib import asynccontextmanager
from importlib import resources

from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import JSONResponse, Response
from starlette.routing import Route

from .errors import Conflict, InvocationFailed, NotFound, TerminalError
from .runtime import Runtime

_PUBLIC = ("id", "service", "handler", "obj_key", "status", "input", "headers", "result", "error", "attempt",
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


def create_app(runtime: Runtime, *, token: str | None, worker=None, console: bool = True) -> Starlette:
    """Build the web application.

    ``token`` is the secret callers must present. Pass ``None`` only for
    local experiments: the API is then open to anyone who can reach it.
    ``worker``, if given, is started and stopped with the application.
    ``console=False`` leaves out the web console served at ``/``.
    """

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

    def guarded(fn):
        async def endpoint(request: Request):
            if token is not None:
                given = request.headers.get("authorization", "")
                if not hmac.compare_digest(given.encode(), f"Bearer {token}".encode()):
                    return JSONResponse({"error": "missing or wrong token"}, status_code=401,
                                        headers={"WWW-Authenticate": "Bearer"})
            try:
                return await fn(request)
            except NotFound as exc:
                return JSONResponse({"error": f"not found: {exc}"}, status_code=404)
            except Conflict as exc:
                return JSONResponse({"error": str(exc)}, status_code=409)
            except (ValueError, TypeError) as exc:
                return JSONResponse({"error": str(exc)}, status_code=400)
            except TerminalError as exc:
                return JSONResponse({"error": exc.message, "code": exc.code}, status_code=400)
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
             "one_at_a_time_per_key": s.exclusive}
            for s in runtime.handlers()
        ]})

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
    return Starlette(lifespan=lifespan, routes=pages + [
        Route("/health", health),
        Route("/v1/handlers", g(handlers)),
        Route("/v1/counts", g(counts)),
        Route("/v1/invoke/{service}/{handler}", g(invoke), methods=["POST"]),
        Route("/v1/invocations", g(list_invocations)),
        Route("/v1/invocations/{id}", g(get_invocation)),
        Route("/v1/invocations/{id}/journal", g(get_journal)),
        Route("/v1/invocations/{id}/signals/{name}", g(signal), methods=["POST"]),
        Route("/v1/invocations/{id}/steps/{entry:int}", g(step), methods=["POST"]),
        Route("/v1/invocations/{id}/{action}", g(control), methods=["POST"]),
        Route("/v1/callbacks/{callback}/{action}", g(callback), methods=["POST"]),
        Route("/v1/promises/{workflow}/{key}/{name}/{action}", g(promise), methods=["POST"]),
        Route("/v1/state/{service}/{key}", g(state)),
        Route("/v1/limits", g(limits)),
        Route("/v1/limits/{scope:path}", g(limit), methods=["PUT", "DELETE"]),
    ])
