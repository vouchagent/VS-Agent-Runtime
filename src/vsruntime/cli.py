"""The ``vsrt`` command."""
from __future__ import annotations

import argparse
import asyncio
import getpass
import importlib
import ipaddress
import json
import logging
import os
import signal
import sys
import time

from .runtime import Runtime, acting_as


def _load(spec: str) -> Runtime:
    module, _, attr = spec.partition(":")
    sys.path.insert(0, os.getcwd())
    obj = getattr(importlib.import_module(module), attr or "rt")
    if not isinstance(obj, Runtime):
        raise SystemExit(f"{spec} is not a Runtime")
    return obj


def _runtime(args) -> Runtime:
    if getattr(args, "app", None):
        rt = _load(args.app)
        if getattr(args, "namespace", None) not in (None, "*"):
            rt.namespace = rt._ns(args.namespace)
        return rt
    url = args.db or os.environ.get("VSRT_DATABASE_URL")
    if not url:
        raise SystemExit("name the store with --db (or VSRT_DATABASE_URL), or the application with --app")
    ns = getattr(args, "namespace", None)
    return Runtime(url, namespace=ns if ns not in (None, "*") else "default")


def _one(args) -> str | None:
    ns = getattr(args, "namespace", None)
    if ns == "*":
        raise SystemExit("this command works in one namespace: name it")
    return ns


def _who() -> str:
    try:
        return "cli:" + getpass.getuser()
    except Exception:
        return "cli"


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
    w = rt.worker(concurrency=args.concurrency, lease_seconds=args.lease, namespaces=args.namespace or None)
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            loop.add_signal_handler(sig, stop.set)          # a container's stop signal: hand work back, then leave
        except (NotImplementedError, RuntimeError):
            pass
    health = None

    async def answer(reader, writer):
        try:
            await reader.readline()
            ok = w._main is not None and not w._main.done()
            body = json.dumps({"ok": ok, "worker": w.id, "running": len(w._running)}).encode()
            writer.write(b"HTTP/1.1 " + (b"200 OK" if ok else b"503 Service Unavailable") +
                         b"\r\nContent-Type: application/json\r\nConnection: close\r\nContent-Length: " +
                         str(len(body)).encode() + b"\r\n\r\n" + body)
            await writer.drain()
        finally:
            writer.close()

    await w.start()
    if args.health_port:
        health = await asyncio.start_server(answer, args.health_host, args.health_port)      # only once the worker is running
    try:
        await stop.wait()
        print("stopping: handing work back", flush=True)
    finally:
        await w.stop()
        if health is not None:
            health.close()
        rt.close()


async def _source(args) -> None:
    from . import sources
    rt = _load(args.app)
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            loop.add_signal_handler(sig, stop.set)
        except (NotImplementedError, RuntimeError):
            pass
    try:
        if args.command == "source-sqs":
            print(f"reading {args.queue_url} into {args.target}", flush=True)
            await sources.consume_sqs(rt, args.queue_url, args.target, namespace=args.namespace, stop=stop,
                                      wait_seconds=args.wait_seconds)
        else:
            try:
                from confluent_kafka import Consumer
            except ImportError:
                raise SystemExit("reading Kafka needs: pip install 'vs-agent-runtime[kafka]'")
            consumer = Consumer({"bootstrap.servers": args.brokers, "group.id": args.group,
                                 "enable.auto.commit": False, "auto.offset.reset": args.offset_reset,
                                 **dict(o.split("=", 1) for o in args.option or [])})
            consumer.subscribe(args.topic)
            print(f"reading {', '.join(args.topic)} into {args.target}", flush=True)
            try:
                await sources.consume_kafka(rt, consumer, args.target, namespace=args.namespace, stop=stop)
            finally:
                consumer.close()
    finally:
        rt.close()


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
        with acting_as(_who(), "cli"):
            await _run_command(rt, args)
    finally:
        rt.close()


def _every(text: str | None) -> float | None:
    if text is None:
        return None
    unit = {"s": 1, "m": 60, "h": 3600, "d": 86400}.get(text[-1:])
    try:
        return float(text[:-1]) * unit if unit else float(text)
    except ValueError:
        raise SystemExit(f"not a length of time: {text} (use e.g. 30s, 5m, 2h, 1d)")


def _tags(items) -> dict:
    out = {}
    for item in items or []:
        name, _, value = item.partition(":")
        out[name] = value
    return out


async def _run_command(rt: Runtime, args) -> None:
    if True:
        c = args.command
        every = None if getattr(args, "namespace", None) in (None, "*") else args.namespace      # for lists: all unless one is named
        if c == "invoke":
            inv_id = await rt.submit(args.target, _json(args.input), key=args.key,
                                     idempotency_key=args.idempotency_key, delay=args.delay, limits=args.limit,
                                     namespace=_one(args), tags=_tags(args.tag) or None,
                                     budget={k: v for k, v in (("tokens", args.budget_tokens), ("cost", args.budget_cost)) if v is not None} or None)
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
            rows = await rt.list(status=args.status, service=args.service, handler=args.handler, key=args.key,
                                 limit=args.limit, namespace=every, tags={k: (v or "*") for k, v in _tags(args.tag).items()} or None,
                                 q=args.q)
            for r in rows:
                key = f" [{r['obj_key']}]" if r["obj_key"] else ""
                ns = "" if r["namespace"] == "default" else f"  ({r['namespace']})"
                tg = "  " + " ".join(f"{k}:{v}" for k, v in (r.get("tags") or {}).items()) if r.get("tags") else ""
                print(f"{r['id']}  {r['status']:<10} {_when(r['created_at'])}  {r['service']}.{r['handler']}{key}{ns}{tg}")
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
            for e in await rt.audit_log(target=args.target, actor=args.actor, namespace=every, limit=args.limit):
                at = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(e["at"]))
                print(f"{at}  {e['actor']:<16} {e['role'] or '':<9} {e['action']:<28} {e['target'] or ''}")
        elif c == "resolve-step":
            await rt.resolve_step(args.id, args.entry, args.action, value=_json(args.value), message=args.message or "",
                                  memo=args.memo)
            print("recorded; the invocation continues")
        elif c == "counts":
            _show(await rt.counts(every))
        elif c == "state":
            _show(await rt.get_state(args.service, args.key, namespace=_one(args)))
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
            print(f"removed {await rt.purge(args.older_than * 86400, namespace=every)} invocations")
        elif c == "purge-audit":
            print(f"removed {await rt.purge_audit(args.older_than * 86400)} audit entries")
        elif c == "erase":
            out = await rt.erase(args.service, args.key, namespace=_one(args))
            print(f"erased {out['invocations']} invocations and the state of {args.service}/{args.key}")
        elif c == "namespaces":
            for n in await rt.namespaces():
                print(n)
        elif c == "tail":
            async for e in rt.stream(args.id, after=args.after):
                data = e["data"]
                if not args.json and isinstance(data, dict) and data.get("type") == "text":
                    print(data.get("text", ""), end="", flush=True)
                else:
                    print(json.dumps(e if args.json else data, default=str), flush=True)
            print()
        elif c == "bulk":
            out = await rt.bulk(args.action, status=args.status, service=args.service, handler=args.handler,
                                key=args.key, namespace=every, limit=args.limit, dry_run=args.dry_run)
            if args.dry_run:
                print(f"{out['matched']} would be changed" + (" (and more: raise --limit)" if out["more"] else ""))
            else:
                print(f"{out['changed']} of {out['matched']} changed" + ("; there are more: run it again" if out["more"] else ""))
        elif c == "alerts":
            rows = await rt.alerts(namespace=every, limit=args.limit)
            for a in rows:
                state = "sent" if a["sent_at"] else (f"waiting, tried {a['attempts']}" if a["attempts"] < 8 else "given up")
                print(f"{_when(a['at'])}  {a['kind']:<7} {a['invocation_id']}  {a['service']}.{a['handler']}  [{state}]  {a['reason'] or ''}"[:200])
            if not rows:
                print("no alerts")
        elif c == "approvals":
            who = [args.as_] if args.as_ else None
            rows = await rt.approvals(status=None if args.all else "open", namespace=every, identities=who, limit=args.limit)
            for a in rows:
                print(f"{a['id']}  {a['status']:<9} {_when(a['created_at'])}  {a['title']}  -> {', '.join(a['assignees']) or 'anyone'}")
            if not rows:
                print("nothing waiting for a decision")
        elif c in ("approve", "reject"):
            done = await rt.decide_approval(args.id, "approved" if c == "approve" else "rejected", by=args.by, comment=args.comment)
            print(f"{done['status']}: {done['title']}")
        elif c == "delegate":
            done = await rt.delegate_approval(args.id, args.to, by=args.by)
            print("now with " + ", ".join(done["assignees"]))
        elif c == "sessions":
            for s_ in await rt.sessions(namespace=every, limit=args.limit):
                print(f"{s_['id']:<32} {s_['messages']:>5} messages  {_when(s_['updated_at'])}")
        elif c == "session":
            if args.erase:
                print(json.dumps(await rt.erase_session(args.id, namespace=_one(args))))
            else:
                _show(await rt.session_history(args.id, namespace=_one(args), limit=args.limit))
        elif c == "budgets":
            rows = await rt.budgets()
            for b in rows:
                used = b["used"]
                print(f"{b['scope']:<32} per {b['period']:<6} tokens {used['tokens_in'] + used['tokens_out']}/{b['max_tokens'] or '-'}  cost {used['cost']:.4f}/{b['max_cost'] or '-'}")
            if not rows:
                print("no budgets")
        elif c == "budget-set":
            await rt.set_budget(args.scope, tokens=args.tokens, cost=args.cost, period=args.period)
            print("budget set")
        elif c == "budget-rm":
            print("removed" if await rt.remove_budget(args.scope) else "there was no such budget")
        elif c == "usage":
            for u in await rt.usage(args.scope, namespace=every):
                print(f"{u['scope']:<32} {_when(u['window_start'])}  in {u['tokens_in']}  out {u['tokens_out']}  cost {u['cost']:.4f}")
        elif c == "schedules":
            rows = await rt.schedules(every)
            for r in rows:
                when = r["cron"] + (f" ({r['tz']})" if r["tz"] else "") if r["cron"] else f"every {r['every']:g}s"
                nxt = "paused" if r["paused"] else "next " + _when(r["next_at"])
                print(f"{r['name']:<24} {r['service']}.{r['handler']:<20} {when:<28} {nxt}")
            if not rows:
                print("no schedules")
        elif c == "schedule-set":
            await rt.schedule(args.name, args.target, cron=args.cron, every=_every(args.every), input=_json(args.input),
                              key=args.key, tz=args.tz, overlap=args.overlap, limits=args.limit, namespace=_one(args))
            print("schedule set")
        elif c == "schedule-rm":
            print("removed" if await rt.unschedule(args.name, namespace=_one(args)) else "there was no such schedule")
        elif c == "schedule-pause":
            print("paused" if await rt.pause_schedule(args.name, namespace=_one(args)) else "there was no such schedule")
        elif c == "schedule-resume":
            print("resumed" if await rt.resume_schedule(args.name, namespace=_one(args)) else "there was no such schedule")


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(prog="vsrt", description="VS Agent Runtime")
    sub = p.add_subparsers(dest="command", required=True)

    def add(name, help_, store=True):
        s = sub.add_parser(name, help=help_)
        if store:
            s.add_argument("--db", help="store address, e.g. sqlite:///runs.db or postgresql://... (or VSRT_DATABASE_URL)")
            s.add_argument("--app", help="application as module:attribute, instead of --db")
            s.add_argument("--namespace", help="the namespace to work in. Lists, counts, bulk and purge cover every namespace unless one is named; "
                                "commands about one key or schedule use 'default'")
        return s

    s = add("worker", "run handlers", store=False)
    s.add_argument("app", help="application as module:attribute (attribute defaults to rt)")
    s.add_argument("--concurrency", type=int, default=20)
    s.add_argument("--lease", type=float, default=30.0, help="seconds before a silent worker's work is taken over")
    s.add_argument("--namespace", action="append", help="only take work from this namespace; may be repeated")
    s.add_argument("--health-port", type=int, help="answer GET / with 200 while the worker is running, for a liveness probe")
    s.add_argument("--health-host", default="0.0.0.0")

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
    s.add_argument("--namespace")
    s.add_argument("--tag", action="append", help="name:value to find the invocation by; may be repeated")
    s.add_argument("--budget-tokens", type=int, help="pause the invocation when its model calls use this many tokens")
    s.add_argument("--budget-cost", type=float, help="pause the invocation when its model calls cost this much")

    s = add("ls", "list invocations")
    s.add_argument("--status")
    s.add_argument("--service")
    s.add_argument("--handler")
    s.add_argument("--key")
    s.add_argument("--tag", action="append", help="name:value, or just name for any value; may be repeated")
    s.add_argument("-q", "--q", help="search ids, keys, handlers and tag values")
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
    s.add_argument("--memo", help="the part inside the step the decision is about, as named in the pause reason")
    add("counts", "count invocations by status")
    s = add("audit", "show who changed what, through the HTTP API, this command or Python")
    s.add_argument("--target", help="an invocation id, a limit's scope or a schedule's name")
    s.add_argument("--actor")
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
    s = add("purge-audit", "remove old audit entries")
    s.add_argument("--older-than", type=float, required=True, help="days")
    s = add("erase", "remove everything kept for one key: its ended invocations, journals, state and promises")
    s.add_argument("service")
    s.add_argument("key")
    add("namespaces", "list the namespaces in use")
    s = add("tail", "follow what an invocation sends with ctx.emit, e.g. a model's words")
    s.add_argument("id")
    s.add_argument("--after", type=int, default=0, help="start after this event number")
    s.add_argument("--json", action="store_true", help="print every event whole")
    s = add("bulk", "act on every invocation that matches")
    s.add_argument("action", choices=["resume", "pause", "cancel", "kill", "restart"])
    s.add_argument("--status", required=True, help="e.g. paused, failed, suspended")
    s.add_argument("--service")
    s.add_argument("--handler")
    s.add_argument("--key")
    s.add_argument("--limit", type=int, default=1000)
    s.add_argument("--dry-run", action="store_true", help="only count what would change")
    s = add("alerts", "list the alerts raised for failed and paused invocations")
    s.add_argument("--limit", type=int, default=50)
    s = add("approvals", "list what is waiting for a person's decision")
    s.add_argument("--as", dest="as_", help="only those this name (or group) may decide")
    s.add_argument("--all", action="store_true", help="include decided ones")
    s.add_argument("--limit", type=int, default=50)
    for name, help_ in (("approve", "approve a request"), ("reject", "reject a request")):
        s = add(name, help_)
        s.add_argument("id")
        s.add_argument("--by", default=os.environ.get("USER", "cli"))
        s.add_argument("--comment")
    s = add("delegate", "hand an approval to someone else")
    s.add_argument("id")
    s.add_argument("to", nargs="+")
    s.add_argument("--by", default=os.environ.get("USER", "cli"))
    s = add("sessions", "list conversation sessions")
    s.add_argument("--limit", type=int, default=50)
    s = add("session", "show, or with --erase remove, one conversation session")
    s.add_argument("id")
    s.add_argument("--limit", type=int)
    s.add_argument("--erase", action="store_true")
    add("budgets", "list spending budgets and what is used")
    s = add("budget-set", "limit tokens or cost under a scope, e.g. namespace:acme or tenant:*")
    s.add_argument("scope")
    s.add_argument("--tokens", type=int)
    s.add_argument("--cost", type=float)
    s.add_argument("--period", default="day", choices=["hour", "day", "week", "month", "total"])
    s = add("budget-rm", "remove a budget")
    s.add_argument("scope")
    s = add("usage", "show tokens and cost by hour")
    s.add_argument("--scope")
    add("schedules", "list the schedules")
    s = add("schedule-set", "start a handler on a schedule (needs --app for handlers written in Python)")
    s.add_argument("name")
    s.add_argument("target", help="service.handler")
    s.add_argument("--cron", help="five fields, e.g. '0 7 * * mon-fri'")
    s.add_argument("--every", help="a fixed gap, e.g. 30s, 5m, 2h")
    s.add_argument("--tz", help="time zone for --cron, e.g. Europe/London (default UTC)")
    s.add_argument("--input", help="JSON")
    s.add_argument("--key")
    s.add_argument("--overlap", choices=["allow", "skip"], default="allow")
    s.add_argument("--limit", action="append")
    for name, help_ in (("schedule-rm", "remove a schedule"), ("schedule-pause", "hold a schedule"),
                        ("schedule-resume", "carry on with a held schedule, from now")):
        add(name, help_).add_argument("name")
    s = sub.add_parser("keygen", help="make an encryption key for VSRT_ENCRYPTION_KEYS")
    s.add_argument("--name", default=time.strftime("k%Y%m%d"))
    s = sub.add_parser("source-sqs", help="start a handler for every message on an SQS queue")
    s.add_argument("app")
    s.add_argument("queue_url")
    s.add_argument("target", help="service.handler")
    s.add_argument("--namespace")
    s.add_argument("--wait-seconds", type=int, default=20)
    s = sub.add_parser("source-kafka", help="start a handler for every record on Kafka topics")
    s.add_argument("app")
    s.add_argument("target", help="service.handler")
    s.add_argument("--brokers", required=True)
    s.add_argument("--group", required=True)
    s.add_argument("--topic", action="append", required=True)
    s.add_argument("--namespace")
    s.add_argument("--offset-reset", default="earliest")
    s.add_argument("--option", action="append", help="extra consumer setting as name=value; may be repeated")

    args = p.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    try:
        if args.command == "worker":
            asyncio.run(_worker(args))
        elif args.command == "serve":
            _serve(args)
        elif args.command in ("source-sqs", "source-kafka"):
            asyncio.run(_source(args))
        elif args.command == "keygen":
            import base64
            print(f"{args.name}:{base64.b64encode(os.urandom(32)).decode()}")
        else:
            asyncio.run(_command(args))
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
