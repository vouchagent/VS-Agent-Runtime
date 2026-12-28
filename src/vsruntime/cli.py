"""The ``vsrt`` command."""
from __future__ import annotations

import argparse
import asyncio
import importlib
import ipaddress
import json
import logging
import os
import sys
import time

from .runtime import Runtime


def _load(spec: str) -> Runtime:
    module, _, attr = spec.partition(":")
    sys.path.insert(0, os.getcwd())
    obj = getattr(importlib.import_module(module), attr or "rt")
    if not isinstance(obj, Runtime):
        raise SystemExit(f"{spec} is not a Runtime")
    return obj


def _runtime(args) -> Runtime:
    if getattr(args, "app", None):
        return _load(args.app)
    url = args.db or os.environ.get("VSRT_DATABASE_URL")
    if not url:
        raise SystemExit("name the store with --db (or VSRT_DATABASE_URL), or the application with --app")
    return Runtime(url)


def _json(text: str | None):
    if text is None:
        return None
    try:
        return json.loads(text)
    except ValueError:
        raise SystemExit(f"not JSON: {text}")


def _when(ts) -> str:
    return time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(ts)) if ts else "-"


def _show(doc) -> None:
    print(json.dumps(doc, indent=2, default=str))


def _is_loopback(host: str) -> bool:
    if host == "localhost":
        return True
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


async def _worker(args) -> None:
    rt = _load(args.app)
    print(f"worker started: {len(rt.handlers())} handlers, {args.concurrency} at once", flush=True)
    await rt.worker(concurrency=args.concurrency, lease_seconds=args.lease).run()


def _serve(args) -> None:
    try:
        import uvicorn

        from .http import create_app
    except ImportError:
        raise SystemExit("the HTTP API needs: pip install 'vs-agent-runtime[http]'")
    rt = _load(args.app)
    token = args.token or os.environ.get("VSRT_API_TOKEN")
    tokens_file = args.tokens_file or os.environ.get("VSRT_API_TOKENS_FILE")
    access = None
    if tokens_file:
        from .http import Access
        try:
            access = Access.from_file(tokens_file)
        except (OSError, ValueError, KeyError) as exc:
            raise SystemExit(f"could not read the tokens file: {exc}")
    elif not token:
        if not args.no_auth:
            raise SystemExit("set a token with --token or VSRT_API_TOKEN, or name a --tokens-file "
                             "(or --no-auth for a local experiment)")
        if not _is_loopback(args.host):
            raise SystemExit("--no-auth is only allowed on this machine's own address (127.0.0.1)")
    worker = rt.worker(concurrency=args.concurrency) if args.worker else None
    print(f"console: http://{args.host}:{args.port}/", flush=True)
    uvicorn.run(create_app(rt, token=token or None, access=access, worker=worker), host=args.host, port=args.port, log_level="info")


async def _command(args) -> None:
    rt = _runtime(args)
    try:
        c = args.command
        if c == "invoke":
            inv_id = await rt.submit(args.target, _json(args.input), key=args.key,
                                     idempotency_key=args.idempotency_key, delay=args.delay, limits=args.limit)
            if args.wait is None:
                print(inv_id)
            else:
                try:
                    await rt.result(inv_id, args.wait)
                except Exception:
                    pass
                row = await rt.get(inv_id)
                _show({k: row[k] for k in ("id", "status", "result", "error")})
        elif c == "ls":
            rows = await rt.list(status=args.status, service=args.service, key=args.key, limit=args.limit)
            for r in rows:
                key = f" [{r['obj_key']}]" if r["obj_key"] else ""
                print(f"{r['id']}  {r['status']:<10} {_when(r['created_at'])}  {r['service']}.{r['handler']}{key}")
            if not rows:
                print("no invocations")
        elif c == "show":
            _show(await rt.get(args.id))
        elif c == "journal":
            for e in await rt.journal(args.id):
                detail = e["value"] if e["status"] == "done" else (e["error"] or e["data"])
                text = json.dumps(detail, default=str)
                print(f"{e['idx']:>4}  {e['status']:<9} {e['kind']:<14} {e['name']:<28} {text[:100]}")
        elif c == "signal":
            print("delivered" if await rt.signal(args.id, args.name, _json(args.payload)) else "the invocation has ended")
        elif c == "cancel":
            print("cancelling" if await rt.cancel(args.id) else "already ended")
        elif c == "kill":
            print("killed" if await rt.kill(args.id) else "already ended")
        elif c == "pause":
            print(await rt.pause(args.id, args.reason))
        elif c == "resume":
            await rt.resume(args.id)
            print("resumed")
        elif c == "restart":
            print(await rt.restart(args.id))
        elif c == "audit":
            for e in await rt.audit_log(target=args.target, limit=args.limit):
                at = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(e["at"]))
                print(f"{at}  {e['actor']:<16} {e['role'] or '':<9} {e['action']:<28} {e['target'] or ''}")
        elif c == "resolve-step":
            await rt.resolve_step(args.id, args.entry, args.action, value=_json(args.value), message=args.message or "")
            print("recorded; the invocation continues")
        elif c == "counts":
            _show(await rt.counts())
        elif c == "state":
            _show(await rt.get_state(args.service, args.key))
        elif c == "limits":
            rows = await rt.limits()
            for r in rows:
                rate = f"{r['rate_count']} per {r['rate_seconds']:g}s" if r["rate_count"] is not None else "-"
                most = r["max_concurrent"] if r["max_concurrent"] is not None else "-"
                print(f"{r['scope']:<32} at once: {most:<6} rate: {rate}")
            if not rows:
                print("no limits")
        elif c == "limit-set":
            rate = None
            if args.rate:
                count, _, seconds = args.rate.partition("/")
                rate = (int(count), float(seconds or 1))
            await rt.set_limit(args.scope, max_concurrent=args.max_concurrent, rate=rate)
            print("limit set")
        elif c == "limit-rm":
            print("removed" if await rt.remove_limit(args.scope) else "there was no such limit")
        elif c == "purge":
            print(f"removed {await rt.purge(args.older_than * 86400)} invocations")
    finally:
        rt.close()


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(prog="vsrt", description="VS Agent Runtime")
    sub = p.add_subparsers(dest="command", required=True)

    def add(name, help_, store=True):
        s = sub.add_parser(name, help=help_)
        if store:
            s.add_argument("--db", help="store address, e.g. sqlite:///runs.db or postgresql://... (or VSRT_DATABASE_URL)")
            s.add_argument("--app", help="application as module:attribute, instead of --db")
        return s

    s = add("worker", "run handlers", store=False)
    s.add_argument("app", help="application as module:attribute (attribute defaults to rt)")
    s.add_argument("--concurrency", type=int, default=20)
    s.add_argument("--lease", type=float, default=30.0, help="seconds before a silent worker's work is taken over")

    s = add("serve", "serve the HTTP API", store=False)
    s.add_argument("app")
    s.add_argument("--host", default="127.0.0.1")
    s.add_argument("--port", type=int, default=8080)
    s.add_argument("--token", help="secret callers must present (or VSRT_API_TOKEN)")
    s.add_argument("--tokens-file", help="JSON file of named tokens with roles (or VSRT_API_TOKENS_FILE)")
    s.add_argument("--no-auth", action="store_true", help="no token; only allowed on 127.0.0.1")
    s.add_argument("--worker", action="store_true", help="also run handlers in this process")
    s.add_argument("--concurrency", type=int, default=20)

    s = sub.add_parser("invoke", help="start a handler")
    s.add_argument("app")
    s.add_argument("target", help="service.handler")
    s.add_argument("--input", help="JSON")
    s.add_argument("--key")
    s.add_argument("--idempotency-key")
    s.add_argument("--delay", type=float)
    s.add_argument("--limit", action="append", help="a scope whose limits apply; may be repeated")
    s.add_argument("--wait", type=float, help="wait this many seconds for the result")

    s = add("ls", "list invocations")
    s.add_argument("--status")
    s.add_argument("--service")
    s.add_argument("--key")
    s.add_argument("--limit", type=int, default=50)
    for name, help_ in (("show", "show one invocation"), ("journal", "show what an invocation has done"),
                        ("cancel", "ask an invocation to stop and undo"), ("kill", "end an invocation at once"),
                        ("resume", "continue a paused invocation"),
                        ("restart", "start an ended invocation again, as a new one on the current code")):
        add(name, help_).add_argument("id")
    s = add("pause", "hold an invocation where it is")
    s.add_argument("id")
    s.add_argument("--reason", default="paused by an operator")
    s = add("signal", "send a signal to an invocation")
    s.add_argument("id")
    s.add_argument("name")
    s.add_argument("--payload", help="JSON")
    s = add("resolve-step", "decide a step whose outcome is unknown")
    s.add_argument("id")
    s.add_argument("entry", type=int)
    s.add_argument("action", choices=["complete", "fail", "retry"])
    s.add_argument("--value", help="JSON result, for complete")
    s.add_argument("--message", help="reason, for fail")
    add("counts", "count invocations by status")
    s = add("audit", "show who changed what through the HTTP API")
    s.add_argument("--target", help="an invocation id or a limit's scope")
    s.add_argument("--limit", type=int, default=50)
    s = add("state", "show the state of a key")
    s.add_argument("service")
    s.add_argument("key")
    add("limits", "list the limits")
    s = add("limit-set", "limit what runs under a scope, e.g. tenant:acme or tenant:*")
    s.add_argument("scope")
    s.add_argument("--max-concurrent", type=int, help="how many may run at once")
    s.add_argument("--rate", help="starts per seconds, e.g. 100/60")
    s = add("limit-rm", "remove a limit")
    s.add_argument("scope")
    s = add("purge", "remove ended invocations")
    s.add_argument("--older-than", type=float, required=True, help="days")

    args = p.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    try:
        if args.command == "worker":
            asyncio.run(_worker(args))
        elif args.command == "serve":
            _serve(args)
        else:
            asyncio.run(_command(args))
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
