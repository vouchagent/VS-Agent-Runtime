import asyncio

import httpx
import pytest

from vsruntime import TerminalError
from vsruntime.agents import Tool, approve, pending_approvals, run_agent
from vsruntime.http import create_app

from conftest import run, until, worker


def test_http_api(rt):
    svc = rt.service("orders")
    cart = rt.entity("cart")
    ids = []

    @svc.handler()
    async def place(ctx, order):
        cb = ctx.callback()
        await ctx.step("hand out", lambda: ids.append(cb.id))
        ok = await ctx.wait_signal("confirm", timeout=30)
        answer = await cb.result()
        return {"order": order, "confirmed": ok, "answer": answer}

    @cart.handler()
    async def add(ctx, item):
        items = await ctx.state.get("items", [])
        await ctx.state.set("items", items + [item])
        return len(items) + 1

    async def main():
        app = create_app(rt, token="s3cret")
        auth = {"Authorization": "Bearer s3cret"}
        async with worker(rt), httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t") as c:
            assert (await c.get("/health")).status_code == 200
            assert (await c.get("/v1/counts")).status_code == 401
            assert (await c.get("/v1/counts", headers={"Authorization": "Bearer nope"})).status_code == 401
            c.headers.update(auth)

            r = await c.post("/v1/invoke/cart/add?key=u1&wait=10", json="apple")
            assert r.status_code == 200 and r.json()["result"] == 1 and r.json()["key"] == "u1"
            assert (await c.get("/v1/state/cart/u1")).json() == {"state": {"items": ["apple"]}}
            assert (await c.post("/v1/invoke/cart/add", json="x")).status_code == 400      # no key
            assert (await c.post("/v1/invoke/cart/nothing?key=a")).status_code == 404
            assert (await c.post("/v1/invoke/cart/add?key=a", content=b"{oops")).status_code == 400

            r = await c.post("/v1/invoke/orders/place", json={"n": 1}, headers={"Idempotency-Key": "o-1"})
            assert r.status_code == 202
            inv = r.json()["id"]
            again = await c.post("/v1/invoke/orders/place", json={"n": 1}, headers={"Idempotency-Key": "o-1"})
            assert again.json()["id"] == inv
            await until(rt, inv, "suspended")
            assert (await c.post(f"/v1/invocations/{inv}/pause", json={"reason": "check"})).json()["changed"] == "paused"
            assert (await c.get(f"/v1/invocations/{inv}")).json()["pause_reason"] == "check"
            assert (await c.post(f"/v1/invocations/{inv}/resume")).status_code == 200
            assert (await c.post(f"/v1/invocations/{inv}/resume")).status_code == 409
            assert (await c.post(f"/v1/invocations/{inv}/signals/confirm", json=True)).json() == {"delivered": True}
            while not ids:
                await asyncio.sleep(0.02)
            await until(rt, inv, "suspended")
            assert (await c.post(f"/v1/callbacks/{ids[0]}/resolve", json={"by": "sam"})).json() == {"delivered": True}
            done = (await c.get(f"/v1/invocations/{inv}?wait=10")).json()
            assert done["status"] == "completed"
            assert done["result"] == {"order": {"n": 1}, "confirmed": True, "answer": {"by": "sam"}}
            kinds = [e["kind"] for e in (await c.get(f"/v1/invocations/{inv}/journal")).json()["entries"]]
            assert kinds == ["step", "signal", "signal"]
            assert (await c.get("/v1/invocations/none")).status_code == 404
            assert (await c.post("/v1/callbacks/garbage/resolve")).status_code == 400
            listed = (await c.get("/v1/invocations?service=orders")).json()["invocations"]
            assert [i["id"] for i in listed] == [inv]
            names = {(h["service"], h["handler"]) for h in (await c.get("/v1/handlers")).json()["handlers"]}
            assert names == {("orders", "place"), ("cart", "add")}
            assert (await c.post(f"/v1/invocations/{inv}/cancel")).json()["changed"] is False

            assert (await c.put("/v1/limits/tenant:acme", json={"max_concurrent": 0})).status_code == 200
            assert (await c.put("/v1/limits/tenant:acme", json={})).status_code == 400
            held = (await c.post("/v1/invoke/cart/add?key=u2&limit=tenant:acme", json="pear")).json()["id"]
            await asyncio.sleep(0.2)
            listed = (await c.get("/v1/limits")).json()["limits"]
            assert listed[0]["scope"] == "tenant:acme" and listed[0]["usage"]["waiting"] == 1
            assert (await c.put("/v1/limits/tenant:acme", json={"rate": {"count": 5, "seconds": 1}})).status_code == 200
            assert (await c.get(f"/v1/invocations/{held}?wait=10")).json()["result"] == 1
            assert (await c.delete("/v1/limits/tenant:acme")).json() == {"removed": True}
    run(main())


def test_console_is_served_without_data_and_locked_down(rt):
    async def main():
        app = create_app(rt, token="s3cret")
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t") as c:
            page = await c.get("/")
            assert page.status_code == 200 and "console/app.js" in page.text
            policy = page.headers["content-security-policy"]
            assert "default-src 'none'" in policy and "script-src 'self'" in policy and "unsafe" not in policy
            assert page.headers["x-frame-options"] == "DENY"
            for name, kind in (("app.js", "javascript"), ("style.css", "css")):
                r = await c.get(f"/console/{name}")
                assert r.status_code == 200 and kind in r.headers["content-type"]
                assert "content-security-policy" in r.headers
            assert (await c.get("/console/index.html")).status_code == 404
            assert (await c.get("/console/..%2Fcli.py")).status_code == 404
            assert "s3cret" not in page.text
            assert (await c.get("/v1/handlers")).status_code == 401          # the page gets nothing without the token
            script = (await c.get("/console/app.js")).text
            assert "innerHTML" not in script and "eval(" not in script     # data reaches the page as text only
        off = create_app(rt, token="s3cret", console=False)
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=off), base_url="http://t") as c:
            assert (await c.get("/")).status_code == 404
    run(main())


def test_agent_loop_with_approval(rt):
    agents = rt.service("agents")
    sent, looked_up, model_calls = [], [], []

    async def model(messages, tools):
        """A stand-in for a real model: look up, then send, then finish."""
        model_calls.append(len(messages))
        tool_results = [m for m in messages if m["role"] == "tool"]
        if not tool_results:
            return {"content": None, "tool_calls": [{"id": "c1", "name": "lookup", "arguments": {"customer": "acme"}}]}
        if len(tool_results) == 1:
            return {"content": None, "tool_calls": [
                {"id": "c2", "name": "send_email", "arguments": {"to": "acme", "body": "overdue"}}]}
        return {"content": f"finished: {tool_results[-1]['content']}", "tool_calls": []}

    def lookup(customer):
        looked_up.append(customer)
        return {"customer": customer, "overdue": 3}

    def send_email(to, body):
        sent.append((to, body))
        return "sent"

    tools = [
        Tool("lookup", lookup, "Find a customer's overdue invoices"),
        Tool("send_email", send_email, "Send an email", needs_approval=True, at_most_once=True),
    ]

    @agents.handler()
    async def chase(ctx, question):
        return await run_agent(ctx, model=model, tools=tools, messages=[{"role": "user", "content": question}])

    async def main():
        async with worker(rt):
            ok = await rt.submit(chase, "chase acme")
            await until(rt, ok, "suspended")
            waiting = await pending_approvals(rt, ok)
            assert [c["id"] for c in waiting] == ["c2"] and waiting[0]["arguments"]["to"] == "acme"
            assert sent == []                               # nothing goes out before a person agrees
            await approve(rt, ok, "c2", by="sam")
            out = await rt.result(ok, 10)
            assert out["output"] == "finished: sent" and out["turns"] == 3
            assert sent == [("acme", "overdue")] and looked_up == ["acme"]
            assert len(model_calls) == 3                    # replays did not call the model again

            no = await rt.submit(chase, "chase acme")
            await until(rt, no, "suspended")
            await approve(rt, no, "c2", approved=False, by="sam", reason="wrong customer")
            out = await rt.result(no, 10)
            assert "refused: wrong customer" in out["output"]
            assert len(sent) == 1
    run(main())


def test_agent_turn_limit(rt):
    agents = rt.service("agents")

    async def model(messages, tools):
        return {"content": None, "tool_calls": [{"id": f"c{len(messages)}", "name": "missing", "arguments": {}}]}

    @agents.handler()
    async def loop(ctx, _):
        try:
            await run_agent(ctx, model=model, tools=[], messages=[], max_turns=3)
        except TerminalError as exc:
            return exc.code

    async def main():
        async with worker(rt):
            assert await rt.call(loop, timeout=10) == "max_turns"
    run(main())


def test_roles_audit_and_metrics(rt):
    from vsruntime.http import Access
    svc = rt.service("s")

    @svc.handler()
    async def h(ctx, x):
        await ctx.wait_signal("go")
        return x

    access = Access([{"name": "dash", "role": "viewer", "token": "v" * 20},
                     {"name": "ops", "role": "operator", "token": "o" * 20},
                     {"name": "root", "role": "admin", "sha256": __import__("hashlib").sha256(b"a" * 20).hexdigest()}])
    with pytest.raises(ValueError):
        Access([{"name": "weak", "role": "viewer", "token": "short"}])
    with pytest.raises(ValueError):
        Access([{"name": "x", "role": "owner", "token": "z" * 20}])

    async def main():
        w = worker(rt)
        app = create_app(rt, access=access, worker=w)
        async with w, httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t") as c:
            def as_(t):
                return {"Authorization": "Bearer " + t * 20}
            assert (await c.get("/v1/counts")).status_code == 401
            assert (await c.get("/v1/counts", headers=as_("x"))).status_code == 401
            assert (await c.get("/v1/whoami", headers=as_("v"))).json() == {"name": "dash", "role": "viewer"}
            refused = await c.post("/v1/invoke/s/h", json=1, headers=as_("v"))
            assert refused.status_code == 403 and "operator" in refused.json()["error"]
            inv = (await c.post("/v1/invoke/s/h", json=1, headers=as_("o"))).json()["id"]
            assert (await c.put("/v1/limits/tenant:a", json={"max_concurrent": 2}, headers=as_("o"))).status_code == 403
            assert (await c.put("/v1/limits/tenant:a", json={"max_concurrent": 2}, headers=as_("a"))).status_code == 200
            await until(rt, inv, "suspended")
            assert (await c.post(f"/v1/invocations/{inv}/signals/go", headers=as_("o"))).status_code == 200
            assert (await c.post("/v1/invocations/nope/cancel", headers=as_("o"))).status_code == 404
            await until(rt, inv, "completed")
            again = await c.post(f"/v1/invocations/{inv}/restart", headers=as_("o"))
            assert again.status_code == 202 and again.json()["invocation"]["id"] != inv
            assert (await c.get("/v1/audit", headers=as_("o"))).status_code == 403
            trail = (await c.get("/v1/audit", headers=as_("a"))).json()["entries"]
            got = sorted((e["actor"], e["action"], e["target"]) for e in trail)
            assert got == sorted([("ops", "start s.h", inv), ("root", "limit", "tenant:a"),
                                  ("ops", "signal go", inv), ("ops", "restart", inv)])    # the failed and refused calls left nothing
            text = (await c.get("/metrics", headers=as_("v"))).text
            assert 'vsrt_invocations{status="completed"} 1' in text and 'vsrt_worker_total{what="completed"} 1' in text
            assert (await c.get("/metrics")).status_code == 401
            ready = await c.get("/ready")
            assert ready.status_code == 200 and ready.json()["ok"] is True
    run(main())
