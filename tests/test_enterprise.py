"""Namespaces, encryption, the audit trail, retention, schedules, alerts, streaming, bulk actions and event sources."""
import asyncio
import hashlib
import hmac
import json
import os
import threading
import time
from http.server import BaseHTTPRequestHandler, HTTPServer

import httpx
import pytest

from vsruntime import Conflict, Runtime, TerminalError, acting_as
from vsruntime.http import Access, create_app
from vsruntime.sources import consume_kafka, consume_sqs, webhook

from conftest import run, until, worker


def client(app):
    return httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t")


# ------------------------------------------------------------------ namespaces

def test_namespaces_keep_state_order_and_idempotency_apart(rt):
    cart = rt.entity("cart")
    flow = rt.workflow("flow")

    @cart.handler()
    async def add(ctx, item):
        items = await ctx.state.get("items", [])
        await ctx.state.set("items", items + [item])
        return [ctx.namespace, ctx.key, await ctx.call(size, key=ctx.key)]

    @cart.handler(shared=True)
    async def size(ctx, _):
        return len(await ctx.state.get("items", []))

    @flow.run()
    async def go(ctx, _):
        return [ctx.namespace, await ctx.promise("answer")]

    async def main():
        async with worker(rt):
            a = await rt.call(add, "apple", key="sam", namespace="team-a", timeout=10)
            b = await rt.call(add, "pear", key="sam", namespace="team-b", timeout=10)
            d = await rt.call(add, "fig", key="sam", timeout=10)
            assert (a, b, d) == (["team-a", "sam", 1], ["team-b", "sam", 1], ["default", "sam", 1])   # the child stayed in its namespace
            assert await rt.get_state("cart", "sam", namespace="team-a") == {"items": ["apple"]}
            assert await rt.get_state("cart", "sam") == {"items": ["fig"]}
            one = await rt.submit(add, "x", key="k", idempotency_key="same", namespace="team-a")
            two = await rt.submit(add, "x", key="k", idempotency_key="same", namespace="team-b")
            assert one != two and await rt.submit(add, "x", key="k", idempotency_key="same", namespace="team-a") == one
            wa = await rt.submit(go, key="deal", namespace="team-a")
            wb = await rt.submit(go, key="deal", namespace="team-b")
            assert wa != wb
            await until(rt, wa, "suspended")
            await until(rt, wb, "suspended")
            await rt.resolve_promise("flow", "deal", "answer", 42, namespace="team-b")
            assert await rt.result(wb, 10) == ["team-b", 42]
            assert (await rt.get(wa))["status"] == "suspended"
            row = await rt.get(one)
            assert (row["namespace"], row["obj_key"], row["idempotency_key"]) == ("team-a", "k", "same")
            assert {r["namespace"] for r in await rt.list(namespace="team-a")} == {"team-a"}
            assert [r["id"] for r in await rt.list(key="deal", namespace="team-b")] == [wb]
            assert "namespace:team-a" in row["limits"]
            assert (await rt.counts("team-b"))["completed"] >= 2
        with pytest.raises(ValueError):
            await rt.submit(add, 1, key="k", namespace="bad name!")
    run(main())


def test_a_token_tied_to_a_namespace_sees_only_that_namespace(rt):
    svc = rt.service("s")
    ent = rt.entity("e")

    @svc.handler()
    async def h(ctx, x):
        await ctx.wait_signal("go")
        return x

    @ent.handler()
    async def put(ctx, v):
        await ctx.state.set("v", v)

    access = Access([{"name": "a-ops", "role": "admin", "token": "a" * 20, "namespaces": ["team-a"]},
                     {"name": "b-view", "role": "viewer", "token": "b" * 20, "namespaces": ["team-b"]},
                     {"name": "both", "role": "operator", "token": "c" * 20, "namespaces": ["team-a", "team-b"]},
                     {"name": "root", "role": "admin", "token": "r" * 20}])

    async def main():
        w = worker(rt)
        async with w, client(create_app(rt, access=access, worker=w)) as c:
            A, B, C, R = ({"Authorization": "Bearer " + t * 20} for t in "abcr")
            mine = (await c.post("/v1/invoke/s/h", json=1, headers=A)).json()
            assert mine["namespace"] == "team-a"
            theirs = await rt.submit(h, 2, namespace="team-b")
            await c.post("/v1/invoke/e/put?key=k", json="secret-a", headers=A)
            assert [i["id"] for i in (await c.get("/v1/invocations?service=s", headers=A)).json()["invocations"]] == [mine["id"]]
            for path in (f"/v1/invocations/{theirs}", f"/v1/invocations/{theirs}/journal", f"/v1/invocations/{theirs}/stream"):
                assert (await c.get(path, headers=A)).status_code == 404
            assert (await c.post(f"/v1/invocations/{theirs}/kill", headers=A)).status_code == 404
            assert (await c.post(f"/v1/invocations/{theirs}/signals/go", headers=A)).status_code == 404
            assert (await c.post(f"/v1/callbacks/{theirs}.cb0/resolve", json=1, headers=A)).status_code == 404
            assert (await rt.get(theirs))["status"] in ("suspended", "ready", "running")
            assert (await c.get("/v1/invocations?namespace=team-b", headers=A)).status_code == 403
            assert (await c.get("/v1/state/e/k", headers=B)).json() == {"state": {}}
            await until(rt, (await rt.list(service="e"))[0]["id"], "completed")
            assert (await c.get("/v1/state/e/k", headers=A)).json() == {"state": {"v": "secret-a"}}
            assert (await c.get("/v1/counts", headers=B)).json()["counts"]["completed"] == 0
            assert (await c.put("/v1/limits/x", json={"max_concurrent": 1}, headers=A)).status_code == 403    # limits cover every namespace
            assert (await c.get("/metrics", headers=A)).status_code == 403
            assert (await c.post("/v1/invoke/s/h", json=1, headers=C)).status_code == 400                     # two namespaces: must say which
            assert (await c.post("/v1/invoke/s/h?namespace=team-b", json=1, headers=C)).json()["namespace"] == "team-b"
            trail = (await c.get("/v1/audit", headers=A)).json()["entries"]
            assert trail and {e["namespace"] for e in trail} == {"team-a"}
            who = (await c.get("/v1/whoami", headers=R)).json()
            assert who["all_namespaces"] and {"team-a", "team-b"} <= set(who["namespaces"])
            assert (await c.get("/v1/whoami", headers=A)).json()["namespaces"] == ["team-a"]
            zero = (await c.get("/v1/counts?namespace=team-b", headers=R)).json()
            assert set(zero["counts"]) >= {"ready", "running", "failed"} and "due" in zero                    # every status is there, even at 0
    run(main())


# ------------------------------------------------------------------ encryption

def test_payloads_are_encrypted_in_the_database(store_url):
    pytest.importorskip("cryptography")
    from vsruntime.crypto import Encryption, EnvelopeKeys, StaticKeys

    secret = "4111-1111-1111-1111"
    plain = Runtime(store_url)

    def build(rt):
        ent = rt.entity("card")

        @ent.handler()
        async def save(ctx, number):
            await ctx.state.set("number", number)
            masked = await ctx.step("mask", lambda: {"full": number, "last4": number[-4:]})
            ctx.emit({"saw": number})
            await ctx.wait_signal("confirm")
            if number.startswith("0"):
                raise TerminalError(f"bad card {number}")
            return masked
        return save

    async def main():
        before = build(plain)
        async with worker(plain):
            old = await plain.submit(before, "old-" + secret, key="old")
            await until(plain, old, "suspended")
        key1, key2 = os.urandom(32), os.urandom(32)
        rt = Runtime(store_url, encryption=Encryption(StaticKeys({"k1": key1})))
        save = build(rt)
        try:
            async with worker(rt):
                await rt.signal(old, "confirm", {"by": secret})
                assert (await rt.result(old, 10))["last4"] == "1111"            # written in clear before, still readable
                inv = await rt.submit(save, secret, key="sam")
                await until(rt, inv, "suspended")
                await rt.signal(inv, "confirm", {"note": secret})
                assert await rt.result(inv, 10) == {"full": secret, "last4": "1111"}
                assert await rt.get_state("card", "sam") == {"number": secret}
                assert [e["data"] async for e in rt.stream(inv)] == [{"saw": secret}]
                bad = await rt.submit(save, "0" + secret, key="bad")
                await until(rt, bad, "suspended")
                await rt.signal(bad, "confirm")
                await until(rt, bad, "failed")

            def dump():
                with rt.store._tx() as t:
                    out = []
                    for table in ("vsrt_invocations", "vsrt_journal", "vsrt_signals", "vsrt_state", "vsrt_stream"):
                        for row in t.q(f"SELECT * FROM {table}"):
                            if row.get("invocation_id", row.get("id")) != old and row.get("obj_key") != "old":
                                out.append(json.dumps(row, default=str))
                    return "\n".join(out)
            stored = await asyncio.to_thread(dump)
            # Payloads are sealed; the key name is not. (Not a bare "1111": a timestamp can contain those digits.)
            assert "-1111" not in stored and '"1111' not in stored and "enc:1:k1:" in stored and "sam" in stored
            with pytest.raises(RuntimeError, match="encryption keys"):
                await plain.get(inv)                                                      # no keys, no reading
            rotated = Runtime(store_url, encryption=Encryption(StaticKeys({"k2": key2, "k1": key1})))
            assert (await rotated.get(inv))["result"]["last4"] == "1111"                  # old key kept: old rows readable
            rotated.close()
            lost = Runtime(store_url, encryption=Encryption(StaticKeys({"k2": key2})))
            with pytest.raises(KeyError):
                await lost.get(inv)
            lost.close()

            asked = []
            kms = EnvelopeKeys(lambda k: (asked.append("wrap"), bytes(b ^ 0x5A for b in k))[1],
                               lambda w: (asked.append("unwrap"), bytes(b ^ 0x5A for b in w))[1])
            env = Runtime(store_url, encryption=Encryption(kms))
            save2 = build(env)
            for n in range(3):
                await env.submit(save2, secret, key=f"kms{n}", namespace="kms")
            other = Runtime(store_url, encryption=Encryption(EnvelopeKeys(
                lambda k: bytes(b ^ 0x5A for b in k), lambda w: (asked.append("unwrap"), bytes(b ^ 0x5A for b in w))[1])))
            assert [r["input"] for r in await other.list(namespace="kms")] == [secret] * 3
            assert asked == ["wrap", "unwrap"]              # one data key for three values; another process unwraps it once
            env.close()
            other.close()
        finally:
            rt.close()
            plain.close()
    run(main())


# ----------------------------------------------------------------------- audit

def test_changes_from_python_are_in_the_audit_trail(rt):
    svc = rt.service("s")

    @svc.handler()
    async def h(ctx, _):
        await ctx.wait_signal("go")

    async def main():
        async with worker(rt):
            quiet = await rt.submit(h)                       # an application's own start: not recorded
            await rt.signal(quiet, "go")
            inv = await rt.submit(h, namespace="team-a")
            await until(rt, inv, "suspended")
            await rt.pause(inv, "looking into it")
            await rt.resume(inv)
            with acting_as("sam@example.com", "support"):
                named = await rt.submit(h, namespace="team-a")
                await rt.signal(named, "go")
                await rt.kill(inv)
            await rt.set_limit("tenant:x", max_concurrent=1)
            await rt.remove_limit("tenant:x")
            await rt.purge(3600)
            trail = await rt.audit_log(limit=50)
            got = [(e["actor"].split(":")[0] if e["actor"].startswith("python:") else e["actor"], e["action"], e["target"], e["namespace"])
                   for e in reversed(trail)]
            assert got == [("python", "pause", inv, "team-a"), ("python", "resume", inv, "team-a"),
                           ("sam@example.com", "start", named, "team-a"), ("sam@example.com", "signal go", named, "team-a"),
                           ("sam@example.com", "kill", inv, "team-a"), ("python", "limit set", "tenant:x", None),
                           ("python", "limit remove", "tenant:x", None), ("python", "purge", None, None)]
            assert trail[0]["detail"]["removed"] == 0 and trail[-1]["detail"] == {"reason": "looking into it"}
            assert [e["action"] for e in await rt.audit_log(namespace="team-a", target=inv)] == ["kill", "resume", "pause"]
    run(main())


# ------------------------------------------------------------------- retention

def test_retention_by_handler_and_erasing_a_key(rt):
    notes = rt.entity("notes")

    @rt.service("s").handler(retention=0.3)
    async def short(ctx, x):
        await ctx.step("a", lambda: x)
        ctx.emit("hello")
        return x

    @rt.service("s").handler()
    async def kept(ctx, x):
        return x

    @notes.handler()
    async def write(ctx, text):
        await ctx.state.set("text", text)
        if text == "wait":
            await ctx.wait_signal("go")

    async def main():
        async with worker(rt):
            a, b = await rt.submit(short, 1), await rt.submit(kept, 2)
            c = await rt.submit(kept, 3, retention=0.3)                 # set for one invocation
            for i in (a, b, c):
                await rt.result(i, 10)
            assert (await rt.get(a))["retention"] == 0.3
            await asyncio.sleep(0.5)
            assert await rt._db(rt.store.purge_due, rt.clock()) == 2
            assert [r["id"] for r in await rt.list(service="s")] == [b]
            with rt.store._tx() as t:
                assert not t.q("SELECT 1 AS x FROM vsrt_journal WHERE invocation_id=?", (a,))
                assert not t.q("SELECT 1 AS x FROM vsrt_stream WHERE invocation_id=?", (a,))

            await rt.call(write, "about sam", key="sam", timeout=10)
            await rt.call(write, "about kim", key="kim", timeout=10)
            busy = await rt.submit(write, "wait", key="sam")
            await until(rt, busy, "suspended")
            with pytest.raises(Conflict):
                await rt.erase("notes", "sam")
            await rt.kill(busy)
            assert await rt.erase("notes", "sam") == {"invocations": 2, "state": 1, "promises": 0}
            assert await rt.get_state("notes", "sam") == {} and await rt.list(key="sam") == []
            assert await rt.get_state("notes", "kim") == {"text": "about kim"}
            assert (await rt.audit_log(limit=1))[0]["action"] == "erase"
    run(main())


# ------------------------------------------------------------------- schedules

def test_a_schedule_fires_once_per_time_with_several_workers(rt):
    svc = rt.service("s")
    slow = []

    @svc.handler()
    async def tick(ctx, what):
        return [what, ctx.headers.get("schedule")]

    @svc.handler()
    async def crawl(ctx, _):
        slow.append(1)
        await ctx.sleep(1.2)

    async def main():
        for _ in range(2):                                  # declared at every start: must not double
            await rt.schedule("ticker", tick, every=1, input="hi", namespace="team-a")
        await rt.schedule("crawler", crawl, every=1, overlap="skip")
        await rt.schedule("report", tick, cron="0 7 * * mon-fri", tz="Europe/London")
        assert len(await rt.schedules()) == 3 and len(await rt.schedules("team-a")) == 1
        with pytest.raises(ValueError):
            await rt.schedule("bad", tick, cron="61 * * * *")
        with pytest.raises(ValueError):
            await rt.schedule("bad", tick)
        workers = [worker(rt, upkeep_interval=0.05) for _ in range(3)]
        for w in workers:
            await w.start()
        try:
            await asyncio.sleep(3.3)
            await rt.pause_schedule("ticker", namespace="team-a")
            fired = await rt.list(handler="tick")
            assert len(fired) == 3                                           # three due times, three workers, three runs
            assert {r["namespace"] for r in fired} == {"team-a"} and len({r["idempotency_key"] for r in fired}) == 3
            assert await rt.result(fired[0]["id"], 10) == ["hi", "ticker"]
            assert len(await rt.list(handler="crawl")) == 2                                            # every second was due, but one was still running
            await asyncio.sleep(1.3)
            assert len(await rt.list(handler="tick")) == 3                   # paused: nothing more
            await rt.resume_schedule("ticker", namespace="team-a")
            await asyncio.sleep(1.4)
            assert len(await rt.list(handler="tick")) == 4                   # carried on from now, missed times not made up
            report = [s for s in await rt.schedules() if s["name"] == "report"][0]
            assert report["next_at"] > time.time() and report["last_id"] is None
            assert await rt.unschedule("crawler") and not await rt.unschedule("crawler")
        finally:
            for w in workers:
                await w.stop()
    run(main())


# ---------------------------------------------------------------------- alerts

class _Inbox:
    """A small HTTP server that records what is posted to it, and can be told to fail."""

    def __init__(self):
        self.got, self.fail = [], 0
        inbox = self

        class H(BaseHTTPRequestHandler):
            def do_POST(self):
                body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                if inbox.fail > 0:
                    inbox.fail -= 1
                    self.send_response(503)
                else:
                    inbox.got.append((self.path, self.headers.get("X-Team"), body))
                    self.send_response(200)
                self.end_headers()

            def log_message(self, *a):
                pass
        self.server = HTTPServer(("127.0.0.1", 0), H)
        self.url = f"http://127.0.0.1:{self.server.server_port}"
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def close(self):
        self.server.shutdown()


def test_alerts_reach_a_webhook_and_slack_and_are_sent_again_after_a_failure(rt):
    svc = rt.service("billing")

    @svc.handler()
    async def charge(ctx, how):
        if how == "fail":
            raise TerminalError("the card was declined", code="declined")
        if how == "unknown":
            from vsruntime import OutcomeUnknown

            def send():
                raise OutcomeUnknown("no answer from the bank")
            await ctx.step("send payment", send, at_most_once=True)
        if how == "operator":
            await ctx.wait_signal("never")
        return "ok"

    async def main():
        inbox = _Inbox()
        rt.public_url = "https://runs.example.com"
        rt.alert_to(inbox.url + "/hook", headers={"X-Team": "payments"})
        rt.alert_to(inbox.url + "/slack", format="slack", kinds=["paused"])
        with pytest.raises(ValueError):
            rt.alert_to("file:///etc/passwd")
        try:
            async with worker(rt, upkeep_interval=0.05):
                failed = await rt.submit(charge, "fail", namespace="team-a")
                await until(rt, failed, "failed")
                for _ in range(100):
                    if inbox.got:
                        break
                    await asyncio.sleep(0.05)
                path, team, body = inbox.got[0]
                assert (path, team) == ("/hook", "payments")
                assert body["kind"] == "failed" and body["invocation_id"] == failed and body["namespace"] == "team-a"
                assert body["reason"] == "declined" and body["url"] == f"https://runs.example.com/#/invocations/{failed}"
                assert (body["service"], body["handler"]) == ("billing", "charge")

                inbox.got.clear()
                inbox.fail = 1                                          # the address is down for the first try
                stuck = await rt.submit(charge, "unknown")
                await until(rt, stuck, "paused")
                await asyncio.sleep(0.5)
                assert [p for p, _, _ in inbox.got] == ["/slack"] and (await rt.alerts())[0]["sent_at"] is None   # kept, not lost
                with rt.store._tx() as t:
                    t.x("UPDATE vsrt_alerts SET next_try=0 WHERE sent_at IS NULL")        # do not wait out the gap in a test
                for _ in range(100):
                    if len(inbox.got) >= 2:
                        break
                    await asyncio.sleep(0.05)
                assert sorted(p for p, _, _ in inbox.got) == ["/hook", "/slack"]         # Slack was not told twice
                slack = [b for p, _, b in inbox.got if p == "/slack"][0]
                assert "billing.charge" in slack["text"] and "needs a decision" in slack["text"] and stuck in slack["text"]
                for _ in range(100):                                    # the delivery is recorded just after the address answers
                    if (await rt.alerts())[0]["sent_at"] is not None:
                        break
                    await asyncio.sleep(0.05)
                assert (await rt.alerts())[0]["sent_at"] is not None

                inbox.got.clear()
                op = await rt.submit(charge, "operator")
                await until(rt, op, "suspended")
                await rt.pause(op)                                      # a person did this: nobody needs telling
                await rt.call(charge, "fine", timeout=10)
                await asyncio.sleep(0.4)
                assert inbox.got == []
        finally:
            inbox.close()
    run(main())


# ------------------------------------------------------------------- streaming

def test_streaming_from_steps_and_over_http(rt):
    svc = rt.service("chat")
    tries = []

    async def answer(ctx, words):
        tries.append(1)
        for w in words:
            ctx.emit({"text": w})
            await asyncio.sleep(0.02)
        if len(tries) == 1:
            raise RuntimeError("the connection dropped")
        return " ".join(words)

    def in_a_thread(ctx):
        ctx.emit("from a thread")
        return 1

    @svc.handler()
    async def reply(ctx, words):
        ctx.emit("starting")
        text = await ctx.step("model", answer, ctx, words)
        await ctx.step("blocking", in_a_thread, ctx)
        await ctx.sleep(0.2)                                   # parks; the replay must not send "starting" again
        ctx.emit("finished")
        return text

    async def main():
        w = worker(rt)
        async with w, client(create_app(rt, token="t" * 20, worker=w)) as c:
            inv = await rt.submit(reply, ["durable", "by", "default"])
            seen = [e async for e in rt.stream(inv)]
            assert await rt.result(inv, 10) == "durable by default"
            assert [e["seq"] for e in seen] == list(range(1, len(seen) + 1))
            shape = [(e["step"], e["attempt"], e["data"]) for e in seen]
            words = [("model", n, {"text": t}) for n in (0, 1) for t in ("durable", "by", "default")]
            assert shape == [(None, 0, "starting"), *words, ("blocking", 0, "from a thread"), (None, 0, "finished")]
            latest = max(e["attempt"] for e in seen if e["step"] == "model")
            assert "".join(e["data"]["text"][0] for e in seen if e["step"] == "model" and e["attempt"] == latest) == "dbd"
            assert [e["data"] async for e in rt.stream(inv, after=seen[-2]["seq"])] == ["finished"]

            r = await c.get(f"/v1/invocations/{inv}/stream", headers={"Authorization": "Bearer " + "t" * 20,
                                                                      "Last-Event-ID": str(seen[-3]["seq"])})
            assert r.headers["content-type"].startswith("text/event-stream")
            blocks = [b for b in r.text.split("\n\n") if b]
            assert [json.loads(b.split("data: ", 1)[1])["data"] for b in blocks[:-1]] == ["from a thread", "finished"]
            assert blocks[-1] == 'event: end\ndata: {"status": "completed"}'
            assert (await c.get("/v1/invocations/nope/stream", headers={"Authorization": "Bearer " + "t" * 20})).status_code == 404
    run(main())


# ------------------------------------------------------------------------ bulk

def test_bulk_actions_on_everything_that_matches(rt):
    FIXED.clear()
    svc = rt.service("s")
    other = rt.service("o")

    @svc.handler(on_exhausted="pause", retry=__import__("vsruntime").RetryPolicy(max_attempts=1))
    async def flaky(ctx, n):
        if not FIXED:
            raise RuntimeError("downstream is down")
        return n

    @other.handler()
    async def waits(ctx, _):
        await ctx.wait_signal("never")

    async def main():
        w = worker(rt)
        async with w, client(create_app(rt, token="t" * 20, worker=w)) as c:
            H = {"Authorization": "Bearer " + "t" * 20}
            ids = [await rt.submit(flaky, n, namespace="team-a" if n % 2 else "default") for n in range(6)]
            parked = [await rt.submit(waits) for _ in range(3)]
            for i in ids:
                await until(rt, i, "paused")
            for i in parked:
                await until(rt, i, "suspended")
            assert (await c.post("/v1/bulk/resume", headers=H)).status_code == 400                      # a status is required
            assert (await c.post("/v1/bulk/restart?status=paused", headers=H)).status_code == 400
            look = (await c.post("/v1/bulk/resume?status=paused&service=s&dry_run=1", headers=H)).json()
            assert (look["matched"], look["changed"]) == (6, 0)
            FIXED.append(1)                                                                              # the outage is over
            done = (await c.post("/v1/bulk/resume?status=paused&service=s&namespace=team-a", headers=H)).json()
            assert (done["matched"], done["changed"], done["more"]) == (3, 3, False)
            for n, i in enumerate(ids):
                await until(rt, i, "completed" if n % 2 else "paused")
            assert (await rt.bulk("resume", status="paused"))["changed"] == 3
            assert (await rt.bulk("cancel", status="suspended", service="o"))["changed"] == 3
            for i in parked:
                await until(rt, i, "cancelled")
            again = await rt.bulk("restart", status="cancelled", handler="waits")
            assert again["changed"] == 3 and len(await rt.list(service="o")) == 6
            for _ in range(200):
                if len(await rt.list(service="o", status="suspended")) == 3:
                    break
                await asyncio.sleep(0.02)
            assert (await rt.bulk("kill", status="suspended", limit=2))["more"] is True
            last = (await c.get("/v1/audit?limit=5", headers=H)).json()["entries"]
            assert [e["action"] for e in last][:4] == ["bulk kill", "bulk restart", "bulk cancel", "bulk resume"]
            assert last[3]["detail"]["changed"] == 3
    run(main())


FIXED: list = []


# --------------------------------------------------------------- event sources

def test_webhook_checks_the_signature_and_starts_each_event_once(rt):
    orders = rt.entity("orders")

    @orders.handler()
    async def paid(ctx, event):
        return [ctx.key, event["amount"], ctx.headers["source"]]

    async def main():
        webhook(rt, "shop", paid, secret="whsec", signature_header="X-Shop-Signature", id_field="id", key_field="order.id",
                namespace="team-a")
        webhook(rt, "custom", paid, verify=lambda headers, body: headers.get("x-pass") == "yes", key_field="order.id")
        with pytest.raises(ValueError):
            webhook(rt, "open", paid)
        w = worker(rt)
        async with w, client(create_app(rt, token="t" * 20, worker=w)) as c:
            body = json.dumps({"id": "evt_1", "amount": 12, "order": {"id": "o-7"}}).encode()
            sig = hmac.new(b"whsec", body, hashlib.sha256).hexdigest()
            assert (await c.post("/v1/events/shop", content=body)).status_code == 401
            assert (await c.post("/v1/events/shop", content=body, headers={"X-Shop-Signature": "0" * 64})).status_code == 401
            assert (await c.post("/v1/events/nobody", content=body, headers={"X-Shop-Signature": sig})).status_code == 401
            assert (await c.post("/v1/events/shop", content=body + b" ", headers={"X-Shop-Signature": sig})).status_code == 401
            first = await c.post("/v1/events/shop", content=body, headers={"X-Shop-Signature": "sha256=" + sig})
            again = await c.post("/v1/events/shop", content=body, headers={"X-Shop-Signature": sig})        # delivered twice
            assert first.status_code == 202 and first.json() == again.json()
            inv = first.json()["id"]
            assert await rt.result(inv, 10) == ["o-7", 12, "webhook:shop"]
            assert len(await rt.list(namespace="team-a")) == 1
            assert (await c.post("/v1/events/custom", content=body, headers={"X-Pass": "yes"})).status_code == 202
            assert (await c.post("/v1/events/custom", content=body, headers={"X-Pass": "no"})).status_code == 401
            assert (await rt.audit_log(target=inv))[0]["actor"] == "webhook:shop"
    run(main())


def test_sqs_and_kafka_consumers_hand_each_event_over_once(rt):
    svc = rt.service("s")

    @svc.handler()
    async def take(ctx, event):
        return event

    class FakeSqs:
        """Stands in for boto3's SQS client: redelivers anything that was not deleted."""

        def __init__(self, bodies):
            self.messages = {f"m{n}": b for n, b in enumerate(bodies)}
            self.deleted, self.reads = [], 0

        def receive_message(self, QueueUrl, MaxNumberOfMessages, WaitTimeSeconds):
            self.reads += 1
            left = [{"MessageId": k, "ReceiptHandle": "r-" + k, "Body": v} for k, v in self.messages.items()]
            time.sleep(0.01)
            return {"Messages": left[:MaxNumberOfMessages]} if left else {}

        def delete_message(self, QueueUrl, ReceiptHandle):
            if self.fail_delete_once:
                self.fail_delete_once = False
                raise ConnectionError("the delete was lost")
            self.deleted.append(ReceiptHandle)
            self.messages.pop(ReceiptHandle[2:])
        fail_delete_once = True

    class Record:
        def __init__(self, offset, value):
            self._o, self._v = offset, value

        def error(self): return None
        def topic(self): return "orders"
        def partition(self): return 0
        def offset(self): return self._o
        def value(self): return self._v

    class FakeKafka:
        """Stands in for confluent_kafka.Consumer: reads on from the last committed offset."""

        def __init__(self, values):
            self.values, self.committed, self.pos = values, 0, 0

        def poll(self, timeout):
            if self.pos >= len(self.values):
                time.sleep(0.01)
                return None
            self.pos += 1
            return Record(self.pos - 1, self.values[self.pos - 1])

        def commit(self, message, asynchronous):
            self.committed = message.offset() + 1

        def crash(self):
            self.pos = self.committed

    async def main():
        async with worker(rt):
            sqs, stop = FakeSqs(['{"n": 1}', "not json", '{"n": 3}']), asyncio.Event()
            task = asyncio.create_task(consume_sqs(rt, "https://sqs/q", take, client=sqs, wait_seconds=0, stop=stop))
            await asyncio.sleep(0.2)                       # dies on the lost delete, as a real consumer would
            assert task.done() and isinstance(task.exception(), ConnectionError)
            task = asyncio.create_task(consume_sqs(rt, "https://sqs/q", take, client=sqs, wait_seconds=0, stop=stop))
            for _ in range(200):
                if not sqs.messages:
                    break
                await asyncio.sleep(0.02)
            stop.set()
            await task
            rows = await rt.list(service="s")
            assert sorted(json.dumps(r["input"]) for r in rows) == ['"not json"', '{"n": 1}', '{"n": 3}']   # m0 was read twice, started once
            assert len(sqs.deleted) == 3

            kafka, stop = FakeKafka([b'{"k": 1}', b'{"k": 2}', b'{"k": 3}']), asyncio.Event()
            task = asyncio.create_task(consume_kafka(rt, kafka, take, poll_seconds=0.01, stop=stop))
            await asyncio.sleep(0.3)
            stop.set()
            await task
            kafka.committed = 1                            # the last two commits never reached the broker
            kafka.crash()
            stop = asyncio.Event()
            task = asyncio.create_task(consume_kafka(rt, kafka, take, poll_seconds=0.01, stop=stop))
            await asyncio.sleep(0.3)
            stop.set()
            await task
            got = [r for r in await rt.list(service="s") if (r["headers"] or {}).get("source") == "kafka:orders"]
            assert sorted(r["input"]["k"] for r in got) == [1, 2, 3] and kafka.committed == 3
            assert {r["idempotency_key"] for r in got} == {"kafka:orders:0:0", "kafka:orders:0:1", "kafka:orders:0:2"}
    run(main())
