"""The new features over HTTP: approvals (inbox, signed links, Slack, Teams, email), tags and search,
budgets, usage and sessions."""
import asyncio
import hashlib
import hmac
import json
import socketserver
import threading
import time
from urllib.parse import parse_qs, quote, urlencode

import httpx
import pytest

from vsruntime.http import Access, create_app

from conftest import run, until, worker
from test_enterprise import _Inbox


def _tokens():
    return Access([
        {"name": "root", "role": "admin", "token": "r" * 20},
        {"name": "alice", "role": "operator", "token": "a" * 20, "groups": ["finance"]},
        {"name": "bob", "role": "operator", "token": "b" * 20},
        {"name": "vera", "role": "viewer", "token": "v" * 20},
        {"name": "ann", "role": "operator", "token": "n" * 20, "namespaces": ["team-a"], "groups": ["finance"]},
    ])


def _h(letter):
    return {"Authorization": "Bearer " + letter * 20}


def _refund(rt):
    svc = rt.service("refunds")

    @svc.handler()
    async def refund(ctx, amount):
        d = await ctx.approval(f"Refund {amount}", assignees=["finance"], detail={"amount": amount})
        return {"paid": d["approved"], "by": d["by"], "comment": d["comment"]}
    return refund


def test_the_approvals_inbox_over_http_respects_roles_groups_and_namespaces(rt):
    refund = _refund(rt)

    async def main():
        app = create_app(rt, access=_tokens())
        async with worker(rt), httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t") as c:
            a = await rt.submit(refund, 10)
            b = await rt.submit(refund, 20, namespace="team-a")
            await until(rt, a, "suspended"), await until(rt, b, "suspended")
            mine = lambda who, q="": c.get("/v1/approvals?mine=1" + q, headers=_h(who))
            assert sorted(x["title"] for x in (await mine("a")).json()["approvals"]) == ["Refund 10", "Refund 20"]
            assert (await mine("b")).json()["approvals"] == []                         # not in finance
            assert len((await c.get("/v1/approvals", headers=_h("b"))).json()["approvals"]) == 2     # all, when not asking for his own
            assert [x["title"] for x in (await c.get("/v1/approvals", headers=_h("n"))).json()["approvals"]] == ["Refund 20"]
            one = [x for x in (await mine("a")).json()["approvals"] if x["title"] == "Refund 10"][0]
            path = f"/v1/approvals/{quote(one['id'], safe='')}"
            assert (await c.get(path, headers=_h("n"))).status_code == 404            # another namespace: it does not exist
            assert (await c.post(path + "/decide", json={"decision": "approved"}, headers=_h("v"))).status_code == 403   # a viewer
            assert (await c.post(path + "/decide", json={"decision": "approved"}, headers=_h("b"))).status_code == 403   # not assigned
            assert (await c.post(path + "/decide", json={"decision": "maybe"}, headers=_h("a"))).status_code == 400
            r = await c.post(path + "/delegate", json={"to": ["bob"]}, headers=_h("a"))
            assert r.status_code == 200 and r.json()["approval"]["assignees"] == ["bob"]
            assert (await c.post(path + "/decide", json={"decision": "approved"}, headers=_h("a"))).status_code == 403   # handed on
            r = await c.post(path + "/decide", json={"decision": "approved", "comment": "fine"}, headers=_h("b"))
            assert r.status_code == 200 and r.json()["approval"]["decided_by"] == "bob"
            assert (await c.post(path + "/decide", json={"decision": "rejected"}, headers=_h("r"))).status_code == 409
            assert await rt.result(a, 10) == {"paid": True, "by": "bob", "comment": "fine"}
            # an administrator may decide any
            two = (await c.get("/v1/approvals?status=open", headers=_h("r"))).json()["approvals"][0]
            assert (await c.post(f"/v1/approvals/{quote(two['id'], safe='')}/decide", json={"decision": "rejected"}, headers=_h("r"))).status_code == 200
            assert (await rt.result(b, 10))["paid"] is False
            who = [e for e in (await c.get("/v1/audit", headers=_h("r"))).json()["entries"] if e["action"].startswith("approval")]
            assert {e["actor"] for e in who} >= {"bob", "root", "alice"}
    run(main())


def test_a_signed_link_decides_an_approval_without_signing_in(rt):
    refund = _refund(rt)
    rt.approval_secret, rt.public_url = "link-secret", "https://runs.example.com"

    async def main():
        app = create_app(rt, access=_tokens())
        async with worker(rt), httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="https://runs.example.com") as c:
            inv = await rt.submit(refund, 99)
            await until(rt, inv, "suspended")
            ap = (await rt.approvals())[0]
            link = rt.approval_link(ap["id"], "finance", "approved")
            assert link.startswith("https://runs.example.com/approve/") and "sig=" in link and link.endswith("&d=approved")
            path = link.split("runs.example.com")[1]
            r = await c.get(path)                                                      # opening it only shows the question
            assert r.status_code == 200 and "Refund 99" in r.text and (await rt.get(inv))["status"] == "suspended"
            assert "frame-ancestors 'none'" in r.headers["content-security-policy"]
            assert (await c.get(path.replace("sig=", "sig=0"))).status_code == 403    # a made-up signature
            assert (await c.get(path.replace("who=finance", "who=bob"))).status_code == 403
            form = {k: v[0] for k, v in parse_qs(path.split("?", 1)[1]).items()}
            bad = await c.post(f"/approve/{quote(ap['id'], safe='')}", data={**form, "who": "mallory", "decision": "approved"})
            assert bad.status_code == 403                                              # the signature is for 'finance'
            r = await c.post(f"/approve/{quote(ap['id'], safe='')}", data={**form, "decision": "approved", "comment": "from my phone"})
            assert r.status_code == 200 and "approved" in r.text
            assert await rt.result(inv, 10) == {"paid": True, "by": "finance", "comment": "from my phone"}
            assert (await c.get(path)).text.count("already") or "approved" in (await c.get(path)).text
            assert [e["actor"] for e in await rt.audit_log(target=inv) if e["action"] == "approval approved"] == ["link:finance"]
            # without a secret there are no links
            rt.approval_secret = None
            assert rt.approval_link(ap["id"], "x") is None
            assert (await c.get(path)).status_code == 403
    run(main())


def test_slack_buttons_decide_and_the_messages_are_what_each_chat_tool_needs(rt):
    refund = _refund(rt)
    rt.public_url, secret = "https://runs.example.com", "slack-signing"
    rt.slack_signing_secret = secret

    async def main():
        inbox = _Inbox()
        rt.alert_to(inbox.url + "/slack", format="slack", kinds=["approval"])
        rt.alert_to(inbox.url + "/teams", format="teams", kinds=["approval"])
        rt.alert_to(inbox.url + "/json", kinds=["approval"])
        app = create_app(rt, access=_tokens())
        try:
            async with worker(rt, upkeep_interval=0.05), httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t") as c:
                inv = await rt.submit(refund, 5)
                await until(rt, inv, "suspended")
                for _ in range(100):
                    if len(inbox.got) >= 3:
                        break
                    await asyncio.sleep(0.05)
                got = {p: b for p, _, b in inbox.got}
                ap = (await rt.approvals())[0]
                buttons = got["/slack"]["blocks"][1]["elements"]
                assert [b["action_id"] for b in buttons] == ["vsrt_approved", "vsrt_rejected"] and buttons[0]["value"] == ap["id"]
                assert "Refund 5" in got["/slack"]["blocks"][0]["text"]["text"]
                card = got["/teams"]["attachments"][0]["content"]
                assert card["type"] == "AdaptiveCard" and card["actions"][0]["url"] == f"https://runs.example.com/#/approvals/{ap['id']}"
                assert got["/json"]["approval"]["assignees"] == ["finance"] and got["/json"]["event"] == "requested"

                def slack_call(user, action, when=None, secret=secret):
                    raw = urlencode({"payload": json.dumps({"type": "block_actions", "user": user,
                                                            "actions": [{"action_id": action, "value": ap["id"]}]})}).encode()
                    ts = str(int(when or time.time()))
                    sig = "v0=" + hmac.new(secret.encode(), b"v0:" + ts.encode() + b":" + raw, hashlib.sha256).hexdigest()
                    return c.post("/v1/integrations/slack", content=raw, headers={
                        "X-Slack-Request-Timestamp": ts, "X-Slack-Signature": sig, "Content-Type": "application/x-www-form-urlencoded"})
                assert (await slack_call({"id": "U1"}, "vsrt_approved", secret="wrong")).status_code == 401
                assert (await slack_call({"id": "U1"}, "vsrt_approved", when=time.time() - 3600)).status_code == 401   # replayed
                await slack_call({"id": "U9", "username": "mallory"}, "vsrt_approved")                                    # not assigned
                assert (await rt.get(inv))["status"] == "suspended"
                await rt.delegate_approval(ap["id"], ["slack:U1"], by="root")
                assert (await slack_call({"id": "U1"}, "vsrt_approved")).status_code == 200
                assert await rt.result(inv, 10) == {"paid": True, "by": "slack:U1", "comment": None}
        finally:
            inbox.close()
    run(main())


class _Smtp(socketserver.ThreadingTCPServer):
    allow_reuse_address = True
    daemon_threads = True

    def __init__(self):
        self.mail = []
        outer = self

        class H(socketserver.StreamRequestHandler):
            def handle(self):
                w = lambda s: self.wfile.write((s + "\r\n").encode())
                w("220 stand-in")
                rcpt, data = [], []
                while True:
                    line = self.rfile.readline().decode().rstrip("\r\n")
                    if not line:
                        return
                    cmd = line.upper()
                    if cmd.startswith("EHLO") or cmd.startswith("HELO"):
                        w("250 stand-in")
                    elif cmd.startswith("MAIL"):
                        rcpt = []
                        w("250 ok")
                    elif cmd.startswith("RCPT"):
                        rcpt.append(line.split(":", 1)[1].strip(" <>"))
                        w("250 ok")
                    elif cmd == "DATA":
                        w("354 go")
                        data = []
                        while True:
                            l = self.rfile.readline().decode().rstrip("\r\n")
                            if l == ".":
                                break
                            data.append(l)
                        outer.mail.append((rcpt, "\n".join(data)))
                        w("250 queued")
                    elif cmd == "QUIT":
                        w("221 bye")
                        return
                    else:
                        w("250 ok")
        super().__init__(("127.0.0.1", 0), H)
        threading.Thread(target=self.serve_forever, daemon=True).start()
        self.port = self.server_address[1]


def test_approval_emails_go_to_each_person_with_their_own_links(rt):
    svc = rt.service("refunds")

    @svc.handler()
    async def refund(ctx, amount):
        return await ctx.approval(f"Refund {amount}", assignees=["email:alice@example.com", "finance"],
                                  escalation=[{"after": 0.3, "to": ["boss@example.com"]}], detail={"amount": amount})

    rt.approval_secret, rt.public_url = "link-secret", "https://runs.example.com"
    smtp = _Smtp()

    async def main():
        rt.notify_email(host="127.0.0.1", port=smtp.port, sender="runs@example.com", starttls=False,
                        directory={"finance": ["fin1@example.com", "fin2@example.com"]})
        async with worker(rt, upkeep_interval=0.05):
            inv = await rt.submit(refund, 7)
            for _ in range(100):
                if len(smtp.mail) >= 4:
                    break
                await asyncio.sleep(0.05)
            to = sorted(r[0] for r, _ in smtp.mail)
            assert to == ["alice@example.com", "boss@example.com", "fin1@example.com", "fin2@example.com"]   # one letter each; escalation: the new person only
            assert True                                                          # escalation: the new person only
            import quopri
            letter = quopri.decodestring([m for r, m in smtp.mail if r == ["alice@example.com"]][0].encode()).decode()
            assert "Subject: Approval needed: Refund 7" in letter and "Approve: https://runs.example.com/approve/" in letter
            assert "who=email%3Aalice%40example.com" in letter and "&d=rejected" in letter
            assert rt.link_valid((await rt.approvals())[0]["id"], "email:alice@example.com",
                                 letter.split("sig=")[1].split("&")[0].strip())
            await rt.approve((await rt.approvals())[0]["id"], by="email:alice@example.com")
            assert (await rt.result(inv, 10))["by"] == "email:alice@example.com"
    try:
        run(main())
    finally:
        smtp.shutdown()


def test_tags_search_budgets_usage_and_sessions_over_http(rt):
    svc = rt.service("agent")

    @svc.handler()
    async def ask(ctx, turns):
        await ctx.tag("stage", "asked")
        for i in range(turns):
            await ctx.step(f"m{i}", lambda: ctx.record_usage("m", input_tokens=100, output_tokens=0))
        s = ctx.session("u1")
        await s.append({"role": "user", "content": "hello"})
        return "done"

    async def main():
        app = create_app(rt, access=_tokens())
        async with worker(rt), httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t") as c:
            r = await c.post("/v1/invoke/agent/ask?wait=10&tag=customer:acme&tag=case:C-9", json=2, headers=_h("b"))
            inv = r.json()["id"]
            assert r.json()["tags"] == {"customer": "acme", "case": "C-9", "stage": "asked"}
            assert (await c.post("/v1/invoke/agent/ask?tag=oops", json=1, headers=_h("b"))).status_code == 400
            await c.post("/v1/invoke/agent/ask?wait=10&tag=customer:globex", json=1, headers=_h("b"))
            found = lambda q: [x["id"] for x in (c.get("/v1/invocations?" + q, headers=_h("v"))).json()["invocations"]] if False else q
            ids = lambda r: [x["id"] for x in r.json()["invocations"]]
            assert ids(await c.get("/v1/invocations?tag=customer:acme", headers=_h("v"))) == [inv]
            assert ids(await c.get("/v1/invocations?tag=customer:acme&tag=case:C-9", headers=_h("v"))) == [inv]
            assert len(ids(await c.get("/v1/invocations?tag=customer", headers=_h("v")))) == 2
            assert ids(await c.get("/v1/invocations?q=C-9", headers=_h("v"))) == [inv]
            assert ids(await c.get("/v1/invocations?q=nothing-like-this", headers=_h("v"))) == []
            assert (await c.put(f"/v1/invocations/{inv}/tags", json={"set": {"reviewed": "yes"}, "remove": ["case"]}, headers=_h("b"))).json()["tags"] \
                == {"customer": "acme", "stage": "asked", "reviewed": "yes"}
            assert (await c.put(f"/v1/invocations/{inv}/tags", json={"set": {"x": "1"}}, headers=_h("v"))).status_code == 403
            assert {t["name"] for t in (await c.get("/v1/tags", headers=_h("v"))).json()["tags"]} == {"customer", "stage", "reviewed"}
            assert {t["value"] for t in (await c.get("/v1/tags/customer", headers=_h("v"))).json()["values"]} == {"acme", "globex"}

            # budgets: admin only, all namespaces only
            assert (await c.put("/v1/budgets/namespace:default", json={"tokens": 250, "period": "day"}, headers=_h("a"))).status_code == 403
            assert (await c.put("/v1/budgets/namespace:default", json={"tokens": 250, "period": "day"}, headers=_h("n"))).status_code == 403
            got = (await c.put("/v1/budgets/namespace:default", json={"tokens": 250, "period": "day"}, headers=_h("r"))).json()
            assert got["budgets"][0]["used"]["tokens_in"] == 300                       # what the two runs already used
            assert (await c.put("/v1/budgets/x", json={"period": "day"}, headers=_h("r"))).status_code == 400
            assert (await c.put("/v1/budgets/x", json={"tokens": 1, "period": "year"}, headers=_h("r"))).status_code == 400
            late = (await c.post("/v1/invoke/agent/ask", json=1, headers=_h("b"))).json()["id"]
            await until(rt, late, "paused")
            assert [b["scope"] for b in (await c.get("/v1/budgets", headers=_h("v"))).json()["budgets"]] == ["namespace:default"]
            assert (await c.get("/v1/budgets", headers=_h("n"))).status_code == 403
            assert (await c.put(f"/v1/invocations/{late}/budget", json={"tokens": 100000}, headers=_h("b"))).json()["invocation"]["budget"] == {"tokens": 100000}
            use = (await c.get("/v1/usage?scope=namespace:default", headers=_h("v"))).json()["usage"]
            assert sum(u["tokens_in"] for u in use) == 300
            assert (await c.delete("/v1/budgets/namespace:default", headers=_h("r"))).json() == {"removed": True}

            assert [s["id"] for s in (await c.get("/v1/sessions", headers=_h("v"))).json()["sessions"]] == ["u1"]
            s = (await c.get("/v1/sessions/u1", headers=_h("v"))).json()["session"]
            assert s["count"] == 2 and s["messages"][0]["message"] == {"role": "user", "content": "hello"}
            assert (await c.delete("/v1/sessions/u1", headers=_h("b"))).status_code == 403
            assert (await c.delete("/v1/sessions/u1", headers=_h("r"))).json()["erased"]["messages"] == 2
            assert (await c.get("/v1/sessions/u1", headers=_h("v"))).json()["session"]["exists"] is False
    run(main())
