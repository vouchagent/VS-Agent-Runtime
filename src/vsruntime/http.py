"""An HTTP API to start, watch and control invocations.

Needs the ``http`` extra: ``pip install 'vs-agent-runtime[http]'``.

Every ``/v1`` address needs ``Authorization: Bearer <token>``. A token has a
name and one of three roles:

* ``viewer`` can read: invocations, journals, state, counts, limits, metrics.
* ``operator`` can also start invocations and act on them: signal, pause,
  resume, cancel, kill, restart, decide a step, settle a callback or promise.
* ``admin`` can also change limits and schedules, erase a key's data, and
  read the audit trail.
* ``worker`` is for a worker written in another language: it may use the
  worker addresses and nothing else.

A token may be tied to namespaces (``"namespaces": ["team-a"]``). It then
sees and touches only invocations, state, schedules and audit entries of
those namespaces; anything else answers "not found". Limits and metrics
cover every namespace, so they need a token that is not tied to any.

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
from starlette.responses import JSONResponse, Response, StreamingResponse
from starlette.routing import Route

from .errors import Conflict, InvocationFailed, LeaseLost, NotAllowed, NotFound, TerminalError
from .runtime import Runtime, acting_as
from .store import TERMINAL

ROLES = {"viewer": 1, "operator": 2, "admin": 3, "worker": 0}
STATUSES = ("ready", "running", "suspended", "paused", "completed", "failed", "cancelled", "killed")


class Access:
    """The tokens the API accepts.

        Access([{"name": "dashboard", "role": "viewer", "token": "..."},
                {"name": "ops", "role": "operator", "sha256": "<hex digest of the token>"}])

    Give ``sha256`` instead of ``token`` to keep the secret itself out of the
    configuration. Only digests are kept in memory. ``"namespaces": [...]``
    ties a token to those namespaces.
    """

    def __init__(self, entries: list[dict]):
        self._by_digest: dict[str, tuple[str, str, tuple | None]] = {}
        self._groups: dict[str, list[str]] = {}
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
            spaces = e.get("namespaces", "*")
            if spaces != "*" and (not isinstance(spaces, list) or not spaces):
                raise ValueError(f"token '{e['name']}': namespaces is a list of names, or \"*\" for all")
            self._by_digest[digest] = (e["name"], role, None if spaces == "*" else tuple(spaces))
            self._groups[e["name"]] = [str(g) for g in e.get("groups") or []]

    @classmethod
    def single(cls, token: str) -> "Access":
        return cls([{"name": "admin", "role": "admin", "token": token, "allow_short": True}])

    @classmethod
    def from_file(cls, path: str) -> "Access":
        with open(path) as f:
            doc = json.load(f)
        return cls(doc["tokens"] if isinstance(doc, dict) else doc)

    def identities(self, name: str) -> list[str]:
        """Who a token's holder is, for approvals: their name and the groups the token lists."""
        return [name, *self._groups.get(name, [])]

    def who(self, header: str) -> tuple[str, str, tuple | None] | None:
        if not header.startswith("Bearer "):
            return None
        given = hashlib.sha256(header[7:].encode()).hexdigest()
        found = None
        for digest, who in self._by_digest.items():       # look at every one: no early exit to time
            if hmac.compare_digest(digest, given):
                found = who
        return found


_PUBLIC = ("tags", "generation", "tokens_in", "tokens_out", "cost", "budget", "id", "namespace", "service", "handler", "handler_version", "obj_key", "status", "input", "headers", "result", "error", "attempt",
           "idempotency_key", "limits", "parent_id", "pause_reason", "cancel_requested", "next_run_at", "wake_at",
           "retention", "created_at", "updated_at", "completed_at")


def _view(row: dict) -> dict:
    out = {k: row.get(k) for k in _PUBLIC}
    out["key"] = out.pop("obj_key")
    out["headers"] = {k: v for k, v in (out["headers"] or {}).items()} or None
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
    store = runtime.store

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

    class Refused(Exception):
        def __init__(self, status: int, message: str):
            self.status, self.message = status, message

    def guarded(fn, role: str = "viewer"):
        async def endpoint(request: Request):
            who = ("anyone", "admin", None)
            if access is not None:
                who = access.who(request.headers.get("authorization", ""))
                if who is None:
                    return JSONResponse({"error": "missing or wrong token"}, status_code=401,
                                        headers={"WWW-Authenticate": "Bearer"})
            allowed = who[1] == "admin" or (who[1] == "worker") == (role == "worker") and ROLES[who[1]] >= ROLES[role]
            if not allowed:
                return JSONResponse({"error": f"this needs the {role} role; the token '{who[0]}' is a {who[1]}"},
                                    status_code=403)
            request.state.actor, request.state.role, request.state.spaces = who
            try:
                with acting_as(who[0], who[1]):
                    return await fn(request)
            except Refused as exc:
                return JSONResponse({"error": exc.message}, status_code=exc.status)
            except NotFound as exc:
                return JSONResponse({"error": f"not found: {exc}"}, status_code=404)
            except LeaseLost:
                return JSONResponse({"error": "lease_lost"}, status_code=409)
            except Conflict as exc:
                return JSONResponse({"error": str(exc)}, status_code=409)
            except NotAllowed as exc:
                return JSONResponse({"error": str(exc)}, status_code=403)
            except (ValueError, TypeError, KeyError) as exc:
                return JSONResponse({"error": str(exc)}, status_code=400)
            except TerminalError as exc:
                return JSONResponse({"error": exc.message, "code": exc.code}, status_code=400)
        return endpoint

    # ------------------------------------------------------------ namespaces

    def spaces(request: Request) -> list[str] | None:
        """The namespaces to read from: the one asked for, else all the token may see."""
        mine, asked = request.state.spaces, request.query_params.get("namespace")
        if asked:
            if mine is not None and asked not in mine:
                raise Refused(403, f"the token '{request.state.actor}' has no access to the namespace '{asked}'")
            return [asked]
        return None if mine is None else list(mine)

    def space(request: Request) -> str:
        """The one namespace to act in."""
        mine, asked = request.state.spaces, request.query_params.get("namespace")
        if asked:
            return spaces(request)[0]
        if mine is None:
            return runtime.namespace
        if len(mine) == 1:
            return mine[0]
        raise Refused(400, "this token has several namespaces: say which with ?namespace=")

    def everywhere(request: Request) -> None:
        if request.state.spaces is not None:
            raise Refused(403, "this covers every namespace, so it needs a token that is not tied to namespaces")

    async def own(request: Request, inv_id: str) -> dict:
        """The invocation, if this token may see it. Otherwise it does not exist."""
        row = await runtime.get(inv_id)
        mine = request.state.spaces
        if mine is not None and (row.get("namespace") or "default") not in mine:
            raise NotFound(inv_id)
        return row

    # ----------------------------------------------------------- invocations

    async def waited(request: Request, inv_id: str, wait: float | None, started: int = 202):
        if wait is None:
            return JSONResponse(_view(await own(request, inv_id)), status_code=started)
        await own(request, inv_id)
        try:
            await runtime.result(inv_id, wait)
        except (InvocationFailed, TimeoutError):
            pass
        return JSONResponse(_view(await runtime.get(inv_id)))

    async def invoke(request: Request):
        p, q = request.path_params, request.query_params
        budget = {k: v for k, v in (("tokens", number(request, "budget_tokens")), ("cost", number(request, "budget_cost")))
                  if v is not None} or None
        if budget and "tokens" in budget:
            budget["tokens"] = int(budget["tokens"])
        tags = {}
        for raw in q.getlist("tag"):
            name, sep, value = raw.partition(":")
            if not sep:
                raise ValueError("a tag is given as ?tag=name:value")
            tags[name] = value
        inv_id = await runtime.submit(
            (p["service"], p["handler"]), await body(request), key=q.get("key"),
            idempotency_key=request.headers.get("idempotency-key"), delay=number(request, "delay"),
            limits=q.getlist("limit") or None, namespace=space(request), retention=number(request, "retention"),
            tags=tags or None, budget=budget,
        )
        return await waited(request, inv_id, number(request, "wait"))

    def filters(request: Request) -> dict:
        q = request.query_params
        return {"status": q.get("status") or None, "service": q.get("service") or None,
                "handler": q.get("handler") or None, "key": q.get("key") or None}

    async def list_invocations(request: Request):
        q = request.query_params
        ns = spaces(request)
        f = filters(request)
        if f["key"] is not None:
            ns = [space(request)]
        tags = {}
        for raw in q.getlist("tag"):                       # ?tag=customer:acme (that value) or ?tag=customer (any value)
            name, sep, value = raw.partition(":")
            tags[name] = value if sep else "*"
        rows = await runtime.list(**f, parent=q.get("parent"), namespace=ns, tags=tags or None, q=q.get("q") or None,
                                  limit=min(int(q.get("limit", 100)), 1000), offset=int(q.get("offset", 0)))
        return JSONResponse({"invocations": [_view(r) for r in rows]})

    async def change_tags(request: Request):
        inv_id = request.path_params["id"]
        await own(request, inv_id)
        doc = await body(request) or {}
        tags = await runtime.tag(inv_id, doc["set"]) if doc.get("set") else None
        if doc.get("remove"):
            tags = await runtime.untag(inv_id, *doc["remove"])
        return JSONResponse({"tags": tags if tags is not None else (await runtime.get(inv_id)).get("tags")})

    async def tag_names(request: Request):
        name = request.path_params.get("name")
        if name:
            return JSONResponse({"values": await runtime.tag_values(name, spaces(request))})
        return JSONResponse({"tags": await runtime.tag_names(spaces(request))})

    async def invocation_budget(request: Request):
        inv_id = request.path_params["id"]
        await own(request, inv_id)
        doc = await body(request) or {}
        await runtime.set_invocation_budget(inv_id, tokens=doc.get("tokens"), cost=doc.get("cost"))
        return JSONResponse({"invocation": _view(await runtime.get(inv_id))})

    async def get_invocation(request: Request):
        return await waited(request, request.path_params["id"], number(request, "wait"), started=200)

    async def get_journal(request: Request):
        inv_id = request.path_params["id"]
        await own(request, inv_id)
        return JSONResponse({"entries": await runtime.journal(inv_id)})

    async def stream(request: Request):
        inv_id = request.path_params["id"]
        await own(request, inv_id)
        after = int(request.headers.get("last-event-id") or request.query_params.get("after") or 0)

        async def events():
            async for e in runtime.stream(inv_id, after=after):
                yield f"id: {e['seq']}\ndata: {json.dumps(e, separators=(',', ':'))}\n\n"
            status = (await runtime.get(inv_id))["status"]
            yield f"event: end\ndata: {json.dumps({'status': status})}\n\n"

        return StreamingResponse(events(), media_type="text/event-stream",
                                 headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})

    async def signal(request: Request):
        p = request.path_params
        await own(request, p["id"])
        return JSONResponse({"delivered": await runtime.signal(p["id"], p["name"], await body(request))})

    async def control(request: Request):
        inv_id, action = request.path_params["id"], request.path_params["action"]
        await own(request, inv_id)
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

    async def bulk(request: Request):
        f = filters(request)
        if not f["status"]:
            raise ValueError("say which status to act on with ?status=")
        ns = spaces(request)
        if f["key"] is not None:
            ns = [space(request)]
        out = await runtime.bulk(request.path_params["action"], **f, namespace=ns,
                                 limit=min(int(request.query_params.get("limit", 1000)), 5000),
                                 dry_run=request.query_params.get("dry_run") in ("1", "true"))
        return JSONResponse(out)

    async def step(request: Request):
        await own(request, request.path_params["id"])
        doc = await body(request) or {}
        await runtime.resolve_step(request.path_params["id"], int(request.path_params["entry"]),
                                   doc.get("action", ""), value=doc.get("value"), message=doc.get("message", ""),
                                   memo=doc.get("memo"))
        return JSONResponse({"invocation": _view(await runtime.get(request.path_params["id"]))})

    async def callback(request: Request):
        cb, action = request.path_params["callback"], request.path_params["action"]
        await own(request, runtime._parse_callback(cb)[0])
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
            ok = await runtime.resolve_promise(p["workflow"], p["key"], p["name"], doc, namespace=space(request))
        elif p["action"] == "reject":
            ok = await runtime.reject_promise(p["workflow"], p["key"], p["name"], (doc or {}).get("message", "rejected"),
                                              namespace=space(request))
        else:
            raise NotFound(p["action"])
        return JSONResponse({"settled": ok})

    async def state(request: Request):
        p = request.path_params
        if request.method == "DELETE":
            return JSONResponse({"erased": await runtime.erase(p["service"], p["key"], namespace=space(request))})
        return JSONResponse({"state": await runtime.get_state(p["service"], p["key"], namespace=space(request))})

    # ------------------------------------------------------------------- MCP

    async def mcp_endpoint(request: Request):
        """MCP over Streamable HTTP: JSON-RPC in a POST, JSON out. No server-sent streams."""
        if request.method != "POST":
            return Response("this server answers POST only", status_code=405, headers={"Allow": "POST"})
        from .mcp import MCPServer
        if not hasattr(runtime, "_mcp"):
            runtime._mcp = MCPServer(runtime)
        raw = await body(request)
        ns, mine = space(request), request.state.spaces
        if isinstance(raw, list):
            replies = [r for r in [await runtime._mcp.handle(m, ns, mine) for m in raw] if r is not None]
            return JSONResponse(replies) if replies else Response(status_code=202)
        reply = await runtime._mcp.handle(raw, ns, mine)
        return JSONResponse(reply) if reply is not None else Response(status_code=202)

    # ------------------------------------------------- approvals and sessions

    def who_is(request: Request) -> list[str] | None:
        """Who the caller is for approvals: None for an administrator, who may decide any."""
        if request.state.role == "admin":
            return None
        return access.identities(request.state.actor) if access is not None else [request.state.actor]

    async def own_approval(request: Request, approval_id: str) -> dict:
        a = await runtime.get_approval(approval_id)
        mine = request.state.spaces
        if mine is not None and a["namespace"] not in mine:
            raise NotFound(approval_id)
        return a

    async def list_approvals(request: Request):
        q = request.query_params
        who = who_is(request)                              # None for an administrator, who may decide any
        rows = await runtime.approvals(status=q.get("status", "open") or None, namespace=spaces(request),
                                       identities=who if q.get("mine") in ("1", "true") else None,
                                       invocation=q.get("invocation"), limit=min(int(q.get("limit", 100)), 500),
                                       offset=int(q.get("offset", 0)))
        return JSONResponse({"approvals": rows, "you": who if who is not None else "any"})

    async def get_approval(request: Request):
        return JSONResponse({"approval": await own_approval(request, request.path_params["id"])})

    async def approval_action(request: Request):
        approval_id, action = request.path_params["id"], request.path_params["action"]
        await own_approval(request, approval_id)
        doc = await body(request) or {}
        if action == "decide":
            a = await runtime.decide_approval(approval_id, doc.get("decision", ""), by=request.state.actor,
                                              comment=doc.get("comment"), identities=who_is(request))
        elif action == "delegate":
            a = await runtime.delegate_approval(approval_id, doc.get("to") or [], by=request.state.actor,
                                                identities=who_is(request))
        else:
            raise NotFound(action)
        return JSONResponse({"approval": a})

    _PAGE = ("<!doctype html><meta charset=utf-8><meta name=viewport content='width=device-width,initial-scale=1'>"
             "<title>{title}</title><body style='font:16px system-ui;max-width:34em;margin:2em auto;padding:0 1em'>{body}")

    def page(title: str, text: str, status: int = 200) -> Response:
        import html
        return Response(_PAGE.format(title=html.escape(title), body=text), status_code=status, media_type="text/html",
                        headers={"Content-Security-Policy": "default-src 'none'; style-src 'unsafe-inline'; form-action 'self'; "
                                                            "frame-ancestors 'none'", "Referrer-Policy": "no-referrer",
                                 "X-Content-Type-Options": "nosniff", "Cache-Control": "no-store"})

    async def approve_page(request: Request):
        """Decide an approval from a signed link, with no sign-in: the link itself is the proof."""
        import html
        approval_id = request.path_params["id"]
        q = request.query_params
        if request.method == "POST":
            from urllib.parse import parse_qsl
            form = dict(parse_qsl((await request.body()).decode("utf-8", "replace"), keep_blank_values=True))
        else:
            form = q
        who, sig = form.get("who", ""), form.get("sig", "")
        if not runtime.link_valid(approval_id, who, sig):
            return page("Not valid", "<h1>This link is not valid</h1><p>It may be incomplete or made up.</p>", 403)
        try:
            a = await runtime.get_approval(approval_id)
        except NotFound:
            return page("Gone", "<h1>This approval no longer exists</h1>", 404)
        if request.method == "POST":
            decision = form.get("decision", "")
            try:
                with acting_as(f"link:{who}", None):
                    done = await runtime.decide_approval(approval_id, decision, by=who, comment=(form.get("comment") or None) or None,
                                                         identities=[who])
            except NotAllowed:
                return page("Not allowed", f"<h1>{html.escape(who)} may not decide this</h1>", 403)
            except Conflict as exc:
                return page("Already decided", f"<h1>{html.escape(str(exc))}</h1>", 409)
            return page("Done", f"<h1>Recorded: {html.escape(done['status'])}</h1><p>{html.escape(done['title'])}</p>")
        if a["status"] != "open":
            return page("Closed", f"<h1>This approval is {html.escape(a['status'])}</h1><p>{html.escape(a['title'])}</p>")
        detail = f"<pre style='white-space:pre-wrap'>{html.escape(json.dumps(a['detail'], indent=2, default=str))}</pre>" if a["detail"] is not None else ""
        want = q.get("d", "")
        buttons = "".join(f"<button name=decision value={d} {'autofocus' if d == want else ''} style='font-size:1em;padding:.5em 1.2em;margin-right:.6em'>{label}</button>"
                          for d, label in (("approved", "Approve"), ("rejected", "Reject")))
        return page("Decide", f"<h1>{html.escape(a['title'])}</h1>{detail}<p>You are {html.escape(who)}.</p>"
                              f"<form method=post><input type=hidden name=who value='{html.escape(who, quote=True)}'>"
                              f"<input type=hidden name=sig value='{html.escape(sig, quote=True)}'>"
                              f"<p><input name=comment placeholder='A comment (optional)' style='width:100%;font-size:1em'></p>{buttons}</form>")

    async def slack_interaction(request: Request):
        """Approve and Reject buttons in Slack. Slack signs each call; the Slack user's id is who decides."""
        secret = runtime.slack_signing_secret
        raw = await request.body()
        stamp = request.headers.get("x-slack-request-timestamp", "0")
        if not secret:
            return JSONResponse({"error": "Slack interactivity is not set up (VSRT_SLACK_SIGNING_SECRET)"}, status_code=404)
        want = "v0=" + hmac.new(secret.encode(), b"v0:" + stamp.encode() + b":" + raw, hashlib.sha256).hexdigest()
        if not stamp.isdigit() or abs(time.time() - int(stamp)) > 300 or not hmac.compare_digest(
                want, request.headers.get("x-slack-signature", "")):
            return JSONResponse({"error": "bad signature"}, status_code=401)
        from urllib.parse import parse_qs
        payload = json.loads(parse_qs(raw.decode()).get("payload", ["{}"])[0])
        user, text = payload.get("user") or {}, "Nothing to do."
        for act in payload.get("actions") or []:
            if act.get("action_id") in ("vsrt_approved", "vsrt_rejected"):
                decision = act["action_id"].split("_", 1)[1]
                who = [f"slack:{user.get('id')}", f"slack:{user.get('username') or user.get('name')}"]
                try:
                    with acting_as(who[0], None):
                        done = await runtime.decide_approval(act["value"], decision, by=who[0], identities=who)
                    text = f"{done['title']}: {done['status']} by <@{user.get('id')}>"
                except NotAllowed:
                    text = f"<@{user.get('id')}> may not decide this."
                except (Conflict, NotFound) as exc:
                    text = str(exc)
        if payload.get("response_url"):
            import urllib.request

            def reply():
                try:
                    urllib.request.urlopen(urllib.request.Request(
                        payload["response_url"], data=json.dumps({"replace_original": False, "text": text}).encode(),
                        headers={"Content-Type": "application/json"}), timeout=5).read()
                except Exception:
                    pass
            import asyncio
            asyncio.get_running_loop().run_in_executor(None, reply)
        return Response("", status_code=200)

    async def list_sessions(request: Request):
        return JSONResponse({"sessions": await runtime.sessions(namespace=spaces(request),
                                                                limit=min(int(request.query_params.get("limit", 100)), 500))})

    async def session(request: Request):
        sid = request.path_params["id"]
        ns = space(request)
        if request.method == "DELETE":
            return JSONResponse({"erased": await runtime.erase_session(sid, namespace=ns)})
        limit = request.query_params.get("limit")
        return JSONResponse({"session": await runtime.session_history(sid, namespace=ns, limit=int(limit) if limit else None)})

    async def budgets(request: Request):
        everywhere(request)
        return JSONResponse({"budgets": await runtime.budgets()})

    async def budget(request: Request):
        everywhere(request)
        scope = request.path_params["scope"]
        if request.method == "DELETE":
            return JSONResponse({"removed": await runtime.remove_budget(scope)})
        doc = await body(request) or {}
        await runtime.set_budget(scope, tokens=doc.get("tokens"), cost=doc.get("cost"), period=doc.get("period", "day"))
        return JSONResponse({"budgets": [b for b in await runtime.budgets() if b["scope"] == scope]})

    async def usage(request: Request):
        q = request.query_params
        since = number(request, "since")
        rows = await runtime.usage(q.get("scope"), since=since, namespace=spaces(request))
        return JSONResponse({"usage": rows})

    # ------------------------------------------------------------- the rest

    async def handlers(request: Request):
        await runtime._refresh_remote()
        local = [{"service": s.service, "handler": s.name, "kind": s.kind, "needs_key": s.needs_key,
                  "one_at_a_time_per_key": s.exclusive, "version": s.version, "retention": s.retention,
                  "runs_in": "python", "versions": sorted(runtime._versions.get((s.service, s.name), {}))}
                 for s in runtime.handlers()]
        also = {(r["service"], r["handler"]): r.get("versions") for r in await runtime._db(store.remote_handlers)}
        remote = [{"service": s.service, "handler": s.name, "kind": s.kind, "needs_key": s.needs_key,
                   "one_at_a_time_per_key": s.exclusive, "version": s.version, "retention": s.retention,
                   "runs_in": "another language", "versions": also.get((s.service, s.name)) or [s.version]}
                  for s in runtime._remote.values()]
        return JSONResponse({"handlers": local + remote})

    async def whoami(request: Request):
        mine = request.state.spaces
        known = sorted(set(await runtime.namespaces()) | {runtime.namespace}) if mine is None else list(mine)
        return JSONResponse({"name": request.state.actor, "role": request.state.role,
                             "namespaces": known, "all_namespaces": mine is None})

    async def counts(request: Request):
        ns = spaces(request)
        got = await runtime.counts(ns)
        out = {status: got.get(status, 0) for status in STATUSES}
        return JSONResponse({"counts": out, "due": await runtime._db(store.due_count, runtime.clock(), ns)})

    async def audit_log(request: Request):
        q = request.query_params
        rows = await runtime.audit_log(target=q.get("target"), actor=q.get("actor"), namespace=spaces(request),
                                       limit=min(int(q.get("limit", 100)), 1000), offset=int(q.get("offset", 0)))
        return JSONResponse({"entries": rows})

    async def alerts(request: Request):
        rows = await runtime.alerts(namespace=spaces(request), limit=min(int(request.query_params.get("limit", 100)), 500))
        return JSONResponse({"alerts": rows, "addresses": len(runtime._alert_to)})

    async def limits(request: Request):
        rows = await runtime.limits()
        for row in rows:
            if not row["scope"].endswith("*"):
                row["usage"] = await runtime.scope_usage(row["scope"])
        return JSONResponse({"limits": rows})

    async def limit(request: Request):
        everywhere(request)
        scope = request.path_params["scope"]
        if request.method == "DELETE":
            return JSONResponse({"removed": await runtime.remove_limit(scope)})
        doc = await body(request) or {}
        rate = doc.get("rate")
        await runtime.set_limit(scope, max_concurrent=doc.get("max_concurrent"),
                                rate=(rate["count"], rate["seconds"]) if rate else None)
        return JSONResponse({"scope": scope, "usage": await runtime.scope_usage(scope)})

    async def schedules(request: Request):
        return JSONResponse({"schedules": await runtime.schedules(spaces(request))})

    async def schedule(request: Request):
        name, ns = request.path_params["name"], space(request)
        if request.method == "DELETE":
            return JSONResponse({"removed": await runtime.unschedule(name, namespace=ns)})
        doc = await body(request) or {}
        await runtime.schedule(name, (doc["service"], doc["handler"]), cron=doc.get("cron"), every=doc.get("every"),
                               input=doc.get("input"), key=doc.get("key"), tz=doc.get("tz"),
                               overlap=doc.get("overlap", "allow"), limits=doc.get("limits"), namespace=ns)
        return JSONResponse({"schedule": [s for s in await runtime.schedules([ns]) if s["name"] == name][0]})

    async def schedule_switch(request: Request):
        name, ns, action = request.path_params["name"], space(request), request.path_params["action"]
        if action not in ("pause", "resume"):
            raise NotFound(action)
        fn = runtime.pause_schedule if action == "pause" else runtime.resume_schedule
        if not await fn(name, namespace=ns):
            raise NotFound(name)
        return JSONResponse({"schedule": [s for s in await runtime.schedules([ns]) if s["name"] == name][0]})

    async def metrics(request: Request):
        everywhere(request)
        got = await runtime.counts()
        lines = ["# HELP vsrt_invocations Invocations by status.", "# TYPE vsrt_invocations gauge"]
        lines += [f'vsrt_invocations{{status="{status}"}} {got.get(status, 0)}' for status in STATUSES]
        lines += ["# HELP vsrt_invocations_due Invocations waiting for a worker right now.",
                  "# TYPE vsrt_invocations_due gauge",
                  f"vsrt_invocations_due {await runtime._db(store.due_count, runtime.clock())}",
                  "# HELP vsrt_uptime_seconds Seconds since this server started.", "# TYPE vsrt_uptime_seconds gauge",
                  f"vsrt_uptime_seconds {time.time() - started_at:.0f}"]
        if worker is not None:
            lines += ["# HELP vsrt_worker_running Invocations this server's worker is running now.",
                      "# TYPE vsrt_worker_running gauge", f"vsrt_worker_running {len(worker._running)}",
                      "# HELP vsrt_worker_total What this server's worker has done since it started.",
                      "# TYPE vsrt_worker_total counter"]
            lines += [f'vsrt_worker_total{{what="{k}"}} {v}' for k, v in sorted(worker.counters.items())]
            lines += ["# HELP vsrt_worker_cost_total Cost of model calls recorded by this server's worker.",
                      "# TYPE vsrt_worker_cost_total counter", f"vsrt_worker_cost_total {worker.cost:.6f}"]
        return Response("\n".join(lines) + "\n", media_type="text/plain; version=0.0.4; charset=utf-8")

    async def ready(request: Request):
        try:
            version = await runtime._db(store.schema_version)
        except Exception:
            return JSONResponse({"ok": False, "error": "the database cannot be reached"}, status_code=503)
        return JSONResponse({"ok": True, "schema": version})

    async def health(request: Request):
        return JSONResponse({"ok": True})

    async def event(request: Request):
        """A call from an outside system. No token: the signature says who it is from."""
        hook = getattr(runtime, "_webhooks", {}).get(request.path_params["source"])
        raw = await request.body()
        if hook is None or not hook.accepts(dict(request.headers), raw):
            return JSONResponse({"error": "unknown source or wrong signature"}, status_code=401)
        try:
            with acting_as(f"webhook:{hook.name}", "source"):
                inv_id = await hook.receive(runtime, dict(request.headers), raw)
        except (ValueError, TypeError) as exc:
            return JSONResponse({"error": str(exc)}, status_code=400)
        return JSONResponse({"id": inv_id}, status_code=202)

    # ------------------------------------------- workers in other languages

    def wrow(row: dict) -> dict:
        out = runtime._present(dict(row))
        return {k: out.get(k) for k in ("id", "namespace", "service", "handler", "handler_version", "obj_key", "input",
                                        "headers", "attempt", "epoch", "parent_id", "idempotency_key", "error",
                                        "cancel_requested", "pause_requested", "pause_reason")}

    async def w_register(request: Request):
        doc = await body(request) or {}
        await runtime.register_remote(doc.get("handlers") or [])
        return JSONResponse({"registered": len(doc.get("handlers") or []), "now": runtime.clock()})

    async def w_claim(request: Request):
        doc = await body(request) or {}
        mine = request.state.spaces
        rows = await runtime._db(store.claim, doc["worker_id"], runtime.clock(), float(doc.get("lease", 30)),
                                 min(int(doc.get("limit", 10)), 100), services=list(doc.get("services") or []),
                                 namespaces=None if mine is None else list(mine))
        out = []
        for row in rows:
            fresh = row["epoch"] == 1 and row["attempt"] == 0
            out.append({"invocation": wrow(row), "journal": [] if fresh else await runtime._db(store.journal, row["id"])})
        return JSONResponse({"claimed": out, "now": runtime.clock()})

    async def w_heartbeat(request: Request):
        doc = await body(request) or {}
        held = await runtime._db(store.heartbeat_all, doc["worker_id"], runtime.clock(), float(doc.get("lease", 30)))
        return JSONResponse({"held": {k: {"epoch": v[0], **v[1]} for k, v in held.items()}, "now": runtime.clock()})

    async def w_op(request: Request):
        d = await body(request) or {}
        inv_id, epoch, op, now = d["id"], int(d["epoch"]), d.get("op"), runtime.clock()
        db = runtime._db
        result: dict = {}
        if op == "entry":
            data = d.get("data")
            for name, seconds in (d.get("after") or {}).items():       # times are set by this server's clock
                data = dict(data or {}, **{name: now + float(seconds)})
            child = None
            if d.get("child"):
                c = d["child"]
                parent = await runtime.get(inv_id)
                spec = await runtime._resolve((c["service"], c["handler"]))
                child = runtime._new_invocation(spec, c.get("input"), c.get("key"), c.get("idempotency_key"),
                                                c.get("delay"), None, None if d["kind"] == "send" else inv_id,
                                                c.get("limits"), parent.get("namespace"))
            entry, flags = await db(store.put_entry, inv_id, epoch, int(d["idx"]), d["kind"], d.get("name", ""),
                                    d["status"], now, data=data, value=d.get("value"), error=d.get("error"),
                                    state_ops=[tuple(o) for o in d.get("state_ops") or []] or None, child=child,
                                    signal=d.get("signal"))
            result = {"entry": entry, "flags": flags}
        elif op == "state_read":
            entry, flags = await db(store.state_read, inv_id, epoch, int(d["idx"]), d.get("name"), now)
            result = {"entry": entry, "flags": flags}
        elif op == "try_signal":
            result = {"entry": await db(store.try_signal, inv_id, epoch, int(d["idx"]), d["name"], d.get("data"), now)}
        elif op == "try_child":
            result = {"entry": await db(store.try_child, inv_id, epoch, int(d["idx"]), d.get("kind", "call"),
                                        d.get("name", ""), d["data"], now)}
        elif op == "suspend":
            key = None
            if d.get("promises"):
                raw = await db(store.get, inv_id)
                key = (raw["service"], raw["obj_key"])
            result = {"parked": await db(store.suspend, inv_id, epoch, d.get("wake_at"), now,
                                         signals=d.get("signals") or [], children=d.get("children") or [],
                                         promises=d.get("promises") or [], key=key)}
        elif op == "try_promise":
            result = {"entry": await db(store.try_promise, inv_id, epoch, int(d["idx"]), d["name"], now)}
        elif op in ("promise_settle", "promise_peek"):
            raw = await db(store.get, inv_id)
            if raw is None or raw["obj_key"] is None:
                raise ValueError("promises belong to a workflow key")
            if op == "promise_settle":
                # The resolver's name makes a second try of this same entry count as the first.
                ok = await db(store.resolve_promise, raw["service"], raw["obj_key"], d["name"], d.get("value"),
                              d.get("error"), now, f"{inv_id}:{int(d['idx'])}")
                value = {"ok": ok}
            else:
                value = {"found": await db(store.peek_promise, raw["service"], raw["obj_key"], d["name"])}
            entry, flags = await db(store.put_entry, inv_id, epoch, int(d["idx"]), op, d["name"], "done", now, value=value)
            result = {"entry": entry, "flags": flags}
        elif op == "pin":
            await db(store.pin_version, inv_id, epoch, str(d["version"]))
        elif op == "requeue":
            await db(store.requeue, inv_id, epoch, now + float(d.get("delay", 0)), now, failed=bool(d.get("failed")),
                     error=d.get("error"))
        elif op == "pause":
            await db(store.pause_running, inv_id, epoch, d.get("reason") or "paused", now, alert=bool(d.get("alert", True)))
        elif op == "finish":
            if d.get("status") not in ("completed", "failed", "cancelled"):
                raise ValueError("status must be completed, failed or cancelled")
            row = await runtime.get(inv_id)
            await db(store.finish, inv_id, epoch, d["status"], d.get("result"), d.get("error"), now, row.get("parent_id"))
        elif op == "emit":
            await db(store.stream_write, inv_id, epoch, d.get("items") or [], now)
        else:
            raise ValueError(f"unknown op {op!r}")
        runtime._poke()
        return JSONResponse({**result, "now": runtime.clock()})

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
    op = lambda fn: guarded(fn, "operator")            # noqa: E731
    adm = lambda fn: guarded(fn, "admin")              # noqa: E731
    wk = lambda fn: guarded(fn, "worker")              # noqa: E731
    return Starlette(lifespan=lifespan, routes=pages + [
        Route("/health", health),
        Route("/ready", ready),
        Route("/metrics", g(metrics)),
        Route("/v1/whoami", g(whoami)),
        Route("/v1/handlers", g(handlers)),
        Route("/v1/counts", g(counts)),
        Route("/v1/audit", adm(audit_log)),
        Route("/v1/alerts", g(alerts)),
        Route("/v1/events/{source}", event, methods=["POST"]),
        Route("/v1/invoke/{service}/{handler}", op(invoke), methods=["POST"]),
        Route("/v1/invocations", g(list_invocations)),
        Route("/v1/bulk/{action}", op(bulk), methods=["POST"]),
        Route("/v1/invocations/{id}", g(get_invocation)),
        Route("/v1/invocations/{id}/journal", g(get_journal)),
        Route("/v1/invocations/{id}/stream", g(stream)),
        Route("/v1/invocations/{id}/tags", op(change_tags), methods=["PUT", "POST"]),
        Route("/v1/invocations/{id}/budget", op(invocation_budget), methods=["PUT", "POST"]),
        Route("/v1/tags", g(tag_names)),
        Route("/v1/tags/{name}", g(tag_names)),
        Route("/mcp", op(mcp_endpoint), methods=["POST", "GET", "DELETE"]),
        Route("/v1/approvals", g(list_approvals)),
        Route("/v1/approvals/{id}", g(get_approval)),
        Route("/v1/approvals/{id}/{action}", op(approval_action), methods=["POST"]),
        Route("/approve/{id}", approve_page, methods=["GET", "POST"]),
        Route("/v1/integrations/slack", slack_interaction, methods=["POST"]),
        Route("/v1/sessions", g(list_sessions)),
        Route("/v1/sessions/{id}", g(session), methods=["GET"]),
        Route("/v1/sessions/{id}", adm(session), methods=["DELETE"]),
        Route("/v1/budgets", g(budgets)),
        Route("/v1/budgets/{scope:path}", adm(budget), methods=["PUT", "DELETE"]),
        Route("/v1/usage", g(usage)),
        Route("/v1/invocations/{id}/signals/{name}", op(signal), methods=["POST"]),
        Route("/v1/invocations/{id}/steps/{entry:int}", op(step), methods=["POST"]),
        Route("/v1/invocations/{id}/{action}", op(control), methods=["POST"]),
        Route("/v1/callbacks/{callback}/{action}", op(callback), methods=["POST"]),
        Route("/v1/promises/{workflow}/{key}/{name}/{action}", op(promise), methods=["POST"]),
        Route("/v1/state/{service}/{key}", g(state), methods=["GET"]),
        Route("/v1/state/{service}/{key}", adm(state), methods=["DELETE"]),
        Route("/v1/limits", g(limits)),
        Route("/v1/limits/{scope:path}", adm(limit), methods=["PUT", "DELETE"]),
        Route("/v1/schedules", g(schedules)),
        Route("/v1/schedules/{name}", adm(schedule), methods=["PUT", "DELETE"]),
        Route("/v1/schedules/{name}/{action}", op(schedule_switch), methods=["POST"]),
        Route("/v1/worker/register", wk(w_register), methods=["POST"]),
        Route("/v1/worker/claim", wk(w_claim), methods=["POST"]),
        Route("/v1/worker/heartbeat", wk(w_heartbeat), methods=["POST"]),
        Route("/v1/worker/op", wk(w_op), methods=["POST"]),
    ])
