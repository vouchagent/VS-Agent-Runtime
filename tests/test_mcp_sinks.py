"""MCP both ways, event sinks (with stand-in clients) and the new event sources."""
import asyncio
import hashlib
import hmac
import json
import sqlite3
import sys
import textwrap
import types

import httpx
import pytest

from vsruntime import TerminalError
from vsruntime.agents import run_agent
from vsruntime.http import Access, create_app
from vsruntime.mcp import MCPClient
from vsruntime.sinks import (EventBridgeSink, EventHubsSink, KafkaSink, PubSubSink, SnsSink, SqsSink, WebhookSink)
from vsruntime import sources

from conftest import run, until, worker
from test_enterprise import _Inbox


class _Loop:
    """An MCPClient that talks to our own ASGI app, as a real one would over the network."""

    def __init__(self, app, headers):
        self.http = httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t", headers=headers)


def _client_over(app, token):
    c = MCPClient("http://t/mcp", headers={"Authorization": f"Bearer {token}"}, name="vs")

    async def post(doc):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t") as h:
            r = await h.post("/mcp", json=doc, headers={**c.headers, "Accept": "application/json"})
            r.raise_for_status()
            return None if r.status_code == 202 else r.json()

    def http(doc):                                       # the real client's transport is sync; reuse its framing in an async loop
        raise RuntimeError("replaced")
    c._send_raw = post

    async def send(method, params=None, *, notify=False):
        doc = {"jsonrpc": "2.0", "method": method, **({"params": params} if params is not None else {})}
        if not notify:
            c._id += 1
            doc["id"] = c._id
        reply = await post(doc)
        if notify:
            return None
        if "error" in reply:
            raise TerminalError(reply["error"]["message"], code="mcp_error")
        return reply["result"]
    c._send = send
    return c


def test_handlers_become_mcp_tools_and_an_agent_can_use_them(rt):
    svc = rt.service("billing")
    slow = rt.service("slow")

    @svc.handler()
    async def lookup(ctx, args):
        if args["id"] == 0:
            raise TerminalError("no such customer", code="nope")
        return {"id": args["id"], "balance": 42}

    @slow.handler()
    async def long(ctx, args):
        await ctx.sleep(0.6)
        return "finally"

    schema = {"type": "object", "properties": {"id": {"type": "integer"}}, "required": ["id"]}
    assert rt.expose_mcp(lookup, description="Find a customer", input_schema=schema) == "billing_lookup"
    rt.expose_mcp(long, name="long_job", wait=0.1)
    with pytest.raises(ValueError):
        rt.expose_mcp(lookup, name="vsrt_x")

    async def main():
        app = create_app(rt, access=Access([{"name": "agent", "role": "operator", "token": "o" * 20},
                                            {"name": "eye", "role": "viewer", "token": "v" * 20}]))
        async with worker(rt), httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t") as h:
            rpc = lambda doc, tok="o": h.post("/mcp", json=doc, headers={"Authorization": "Bearer " + tok * 20})
            assert (await rpc({"jsonrpc": "2.0", "id": 1, "method": "ping"}, "v")).status_code == 403    # viewers may not run things
            assert (await h.post("/mcp", json={})).status_code == 401
            init = (await rpc({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": "2025-03-26"}})).json()
            assert init["result"]["protocolVersion"] == "2025-03-26" and init["result"]["capabilities"] == {"tools": {"listChanged": False}}
            assert (await rpc({"jsonrpc": "2.0", "method": "notifications/initialized"})).status_code == 202
            tools = (await rpc({"jsonrpc": "2.0", "id": 2, "method": "tools/list"})).json()["result"]["tools"]
            assert [t["name"] for t in tools] == ["billing_lookup", "long_job", "vsrt_get_result"]
            assert tools[0]["inputSchema"] == schema
            ok = (await rpc({"jsonrpc": "2.0", "id": 3, "method": "tools/call", "params": {"name": "billing_lookup", "arguments": {"id": 7}}})).json()["result"]
            assert ok["isError"] is False and ok["structuredContent"] == {"id": 7, "balance": 42} and json.loads(ok["content"][0]["text"])["id"] == 7
            bad = (await rpc({"jsonrpc": "2.0", "id": 4, "method": "tools/call", "params": {"name": "billing_lookup", "arguments": {"id": 0}}})).json()["result"]
            assert bad["isError"] is True and "no such customer" in bad["content"][0]["text"]       # a tool error, not a protocol error
            assert "error" in (await rpc({"jsonrpc": "2.0", "id": 5, "method": "tools/call", "params": {"name": "nothing"}})).json()
            assert (await rpc({"jsonrpc": "2.0", "id": 6, "method": "bogus"})).json()["error"]["code"] == -32601
            batch = (await rpc([{"jsonrpc": "2.0", "id": 7, "method": "ping"}, {"jsonrpc": "2.0", "method": "notifications/x"}])).json()
            assert len(batch) == 1
            # slow work: the answer names the invocation, and it can be collected
            wait = (await rpc({"jsonrpc": "2.0", "id": 8, "method": "tools/call", "params": {"name": "long_job", "arguments": {}}})).json()["result"]
            inv = wait["_meta"]["invocation_id"]
            assert "Still running" in wait["content"][0]["text"]
            got = (await rpc({"jsonrpc": "2.0", "id": 9, "method": "tools/call", "params": {"name": "vsrt_get_result", "arguments": {"invocation_id": inv, "wait": 5}}})).json()["result"]
            assert got["content"][0]["text"] == "finally"
            assert (await rt.get(inv))["tags"]["source"] == "mcp"

            # the client, looped to our own server, and an agent using the tools
            client = _client_over(app, "o" * 20)
            specs = await client.tools()
            assert [s["name"] for s in specs] == ["billing_lookup", "long_job", "vsrt_get_result"]
            assert (await client.call("billing_lookup", {"id": 3}))["structured"] == {"id": 3, "balance": 42}
            assert (await client.call("billing_lookup", {"id": 0}))["is_error"] is True
            asked = []

            async def model(messages, tools):
                if not any(m["role"] == "tool" for m in messages):
                    return {"content": "", "tool_calls": [{"id": "c1", "name": "billing_lookup", "arguments": {"id": 5}}]}
                asked.append(messages[-1]["content"])
                return {"content": "done", "tool_calls": []}

            @rt.service("bot").handler()
            async def bot(ctx, _):
                return await run_agent(ctx, model=model, tools=client.as_tools(specs, only=["billing_lookup"]),
                                       messages=[{"role": "user", "content": "go"}])
            out = await rt.call(bot, None, timeout=10)
            assert out["output"] == "done" and "balance" in json.dumps(asked)
            run_id = (await rt.list(handler="bot"))[0]["id"]
            assert "tool:billing_lookup:c1" in [e["name"] for e in await rt.journal(run_id)]
    run(main())


def test_a_stdio_mcp_server_is_called_as_a_durable_step(rt, tmp_path):
    script = tmp_path / "srv.py"
    script.write_text(textwrap.dedent('''
        import json, sys
        calls = 0
        for line in sys.stdin:
            m = json.loads(line)
            if "id" not in m:
                continue
            if m["method"] == "initialize":
                r = {"protocolVersion": "2025-06-18", "capabilities": {"tools": {}}, "serverInfo": {"name": "stub", "version": "1"}}
            elif m["method"] == "tools/list":
                r = {"tools": [{"name": "count", "description": "counts calls", "inputSchema": {"type": "object"}}]}
            else:
                calls += 1
                print("noise that is not JSON", flush=True)
                r = {"content": [{"type": "text", "text": f"call {calls}"}], "isError": False}
            print(json.dumps({"jsonrpc": "2.0", "id": m["id"], "result": r}), flush=True)
    '''))
    client = MCPClient(command=[sys.executable, str(script)], name="stub")
    svc = rt.service("mcp")
    runs = []

    @svc.handler()
    async def use(ctx, _):
        specs = await ctx.step("list", client.tools)
        first = await client.call_step(ctx, "count", {})
        runs.append(1)
        await ctx.sleep(0.1)                                   # the handler runs again from the top; the step is not repeated
        again = await client.call_step(ctx, "count", {})
        return [specs[0]["name"], first["text"], again["text"]]

    async def main():
        try:
            async with worker(rt):
                assert await rt.call(use, None, timeout=15) == ["count", "call 1", "call 2"]
        finally:
            await client.close()
    run(main())
    assert len(runs) == 2


# ----------------------------------------------------------------------- sinks

def test_a_webhook_sink_signs_events_and_every_ending_is_published_once(rt):
    svc = rt.service("jobs")

    @svc.handler()
    async def job(ctx, how):
        if how == "fail":
            raise TerminalError("nope", code="bad")
        if how == "wait":
            await ctx.wait_signal("never")
        return {"how": how}

    got = []
    fake = types.SimpleNamespace(send_message=lambda **kw: got.append(("sqs", kw)))

    async def main():
        inbox = _Inbox()
        rt.sink(WebhookSink(inbox.url + "/events", secret="shh"), kinds=["completed", "failed", "cancelled"], include_result=False)
        rt.sink(SqsSink("https://sqs.example/q.fifo", client=fake), kinds=["completed"])
        with pytest.raises(ValueError):
            rt.sink(SqsSink("https://sqs.example/q", client=fake), kinds=["exploded"])
        try:
            async with worker(rt, upkeep_interval=0.05):
                ok, bad, waits = await rt.submit(job, "ok", tags={"case": "9"}), await rt.submit(job, "fail"), await rt.submit(job, "wait")
                await until(rt, waits, "suspended")
                await rt.cancel(waits)
                for _ in range(100):
                    if len(inbox.got) >= 3 and got:
                        break
                    await asyncio.sleep(0.05)
                await asyncio.sleep(0.3)
                events = {b["subject"]: b for _, _, b in inbox.got}
                assert len(inbox.got) == 3 and set(events) == {ok, bad, waits}                         # each ending once
                assert events[ok]["type"] == "vsrt.invocation.completed" and events[ok]["specversion"] == "1.0"
                assert events[ok]["data"]["tags"] == {"case": "9"} and "result" not in events[ok]["data"]
                assert events[bad]["type"] == "vsrt.invocation.failed" and events[bad]["data"]["error"]["code"] == "bad"
                assert events[waits]["type"] == "vsrt.invocation.cancelled"
                assert len(got) == 1 and got[0][1]["MessageGroupId"] == ok and got[0][1]["MessageDeduplicationId"] == events[ok]["id"]
                assert json.loads(got[0][1]["MessageBody"])["data"]["result"] == {"how": "ok"}
        finally:
            inbox.close()
    run(main())


def test_the_webhook_sink_signature_can_be_checked_by_the_receiver():
    seen = {}
    import threading
    from http.server import BaseHTTPRequestHandler, HTTPServer

    class H(BaseHTTPRequestHandler):
        def do_POST(self):
            seen["body"] = self.rfile.read(int(self.headers["Content-Length"]))
            seen["sig"], seen["id"] = self.headers["X-VSRT-Signature"], self.headers["X-VSRT-Event-Id"]
            self.send_response(200); self.end_headers()

        def log_message(self, *a):
            pass
    srv = HTTPServer(("127.0.0.1", 0), H)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    try:
        WebhookSink(f"http://127.0.0.1:{srv.server_port}/x", secret="k").send({"id": "e1", "type": "t"})
        assert seen["sig"] == "sha256=" + hmac.new(b"k", seen["body"], hashlib.sha256).hexdigest() and seen["id"] == "e1"
        with pytest.raises(ValueError):
            WebhookSink("file:///etc/passwd")
    finally:
        srv.shutdown()


def test_each_cloud_sink_hands_the_event_to_its_client_and_fails_when_the_client_does():
    ev = {"id": "e1", "type": "vsrt.invocation.completed", "subject": "inv1", "data": {"namespace": "ns"}}
    calls = []
    SnsSink("arn:aws:sns:x:1:t", client=types.SimpleNamespace(publish=lambda **k: calls.append(("sns", k)))).send(ev)
    EventBridgeSink("bus", client=types.SimpleNamespace(put_events=lambda **k: calls.append(("eb", k)) or {"FailedEntryCount": 0})).send(ev)
    assert calls[0][1]["TopicArn"] == "arn:aws:sns:x:1:t" and "MessageGroupId" not in calls[0][1]
    entry = calls[1][1]["Entries"][0]
    assert entry["Source"] == "vsrt.ns" and entry["DetailType"] == ev["type"] and entry["Resources"] == ["inv1"]
    with pytest.raises(RuntimeError, match="refused"):
        EventBridgeSink("bus", client=types.SimpleNamespace(put_events=lambda **k: {"FailedEntryCount": 1, "Entries": [{"ErrorMessage": "denied"}]})).send(ev)

    sent = []

    class Producer:
        def __init__(self, fail=None, slow=False):
            self.fail, self.slow = fail, slow

        def produce(self, topic, value, key, headers, on_delivery):
            sent.append((topic, key, dict(headers)))
            on_delivery(self.fail, None)

        def flush(self, t):
            return 1 if self.slow else 0
    KafkaSink(Producer(), "events").send(ev)
    assert sent == [("events", b"inv1", {"ce_id": b"e1", "ce_type": b"vsrt.invocation.completed"})]
    with pytest.raises(RuntimeError, match="refused"):
        KafkaSink(Producer(fail="boom"), "events").send(ev)
    with pytest.raises(RuntimeError, match="in time"):
        KafkaSink(Producer(slow=True), "events").send(ev)

    class Future:
        def __init__(self, bad): self.bad = bad
        def result(self, timeout=None):
            if self.bad: raise TimeoutError("late")
    pub = []
    PubSubSink(types.SimpleNamespace(publish=lambda t, d, **a: pub.append((t, a)) or Future(False)), "projects/p/topics/t").send(ev)
    assert pub[0][1]["event_id"] == "e1"
    with pytest.raises(TimeoutError):
        PubSubSink(types.SimpleNamespace(publish=lambda t, d, **a: Future(True)), "projects/p/topics/t").send(ev)

    # Event Hubs: a stand-in azure.eventhub module
    mod = types.ModuleType("azure.eventhub")

    class EventData:
        def __init__(self, body): self.body, self.properties = body, {}
    mod.EventData = EventData
    sys.modules.setdefault("azure", types.ModuleType("azure"))
    sys.modules["azure.eventhub"] = mod
    batches = []

    class Batch:
        def __init__(self, key): self.key, self.items = key, []
        def add(self, d): self.items.append(d)
    prod = types.SimpleNamespace(create_batch=lambda partition_key: Batch(partition_key), send_batch=lambda b: batches.append(b))
    try:
        EventHubsSink(prod).send(ev)
    finally:
        del sys.modules["azure.eventhub"]
    assert batches[0].key == "inv1" and batches[0].items[0].properties["event_id"] == "e1"


# --------------------------------------------------------------------- sources

def test_pubsub_messages_start_work_once_and_are_acknowledged_after_it_is_stored(rt):
    svc = rt.service("in")
    seen = []

    @svc.handler()
    async def take(ctx, doc):
        seen.append(doc)

    class Msg:
        def __init__(self, i, data):
            self.ack_id = f"ack{i}"
            self.message = types.SimpleNamespace(data=data, message_id=f"m{i}", attributes={"origin": "web"})

    class Sub:
        def __init__(self):
            self.batches = [[Msg(1, b'{"n": 1}'), Msg(2, b"plain text")], [Msg(1, b'{"n": 1}')]]
            self.acked = []

        def pull(self, request, timeout):
            if self.batches:
                return types.SimpleNamespace(received_messages=self.batches.pop(0))
            raise TimeoutError("no messages")

        def acknowledge(self, request):
            self.acked += request["ack_ids"]
    sub, stop = Sub(), asyncio.Event()

    async def main():
        async with worker(rt):
            task = asyncio.ensure_future(sources.consume_pubsub(rt, "projects/p/subscriptions/s", take, subscriber=sub, stop=stop, wait_seconds=0.05))
            for _ in range(100):
                if len(sub.acked) >= 3:
                    break
                await asyncio.sleep(0.05)
            stop.set()
            await asyncio.wait_for(task, 5)
            await asyncio.sleep(0.3)
    run(main())
    assert sub.acked == ["ack1", "ack2", "ack1"] and sorted(map(str, seen), key=str) == sorted(["{'n': 1}", "plain text"], key=str)   # the repeat started nothing


def test_an_outbox_table_becomes_invocations_exactly_once(rt, tmp_path):
    path = tmp_path / "app.db"
    db = sqlite3.connect(path)
    db.execute("CREATE TABLE outbox (id INTEGER PRIMARY KEY, payload TEXT, who TEXT, processed_at REAL)")
    db.executemany("INSERT INTO outbox (id, payload, who) VALUES (?,?,?)", [(1, '{"order": 1}', "a"), (2, '{"order": 2}', "b")])
    db.commit(); db.close()
    svc = rt.entity("in")
    seen = []

    @svc.handler()
    async def take(ctx, doc):
        seen.append((ctx.key, doc))

    stop = asyncio.Event()

    async def main():
        async with worker(rt):
            task = asyncio.ensure_future(sources.consume_outbox(rt, lambda: sqlite3.connect(path), take, key_column="who",
                                                                poll_seconds=0.05, stop=stop))
            for _ in range(100):
                if len(seen) >= 2:
                    break
                await asyncio.sleep(0.05)
            c = sqlite3.connect(path)
            c.execute("INSERT INTO outbox (id, payload, who) VALUES (3, '{\"order\": 3}', 'c')"); c.commit(); c.close()
            for _ in range(100):
                if len(seen) >= 3:
                    break
                await asyncio.sleep(0.05)
            # a row marked done is not taken again, but one the runtime died before marking is, and starts nothing twice
            c = sqlite3.connect(path); c.execute("UPDATE outbox SET processed_at=NULL WHERE id=1"); c.commit(); c.close()
            await asyncio.sleep(0.5)
            stop.set()
            await asyncio.wait_for(task, 5)
            c = sqlite3.connect(path)
            assert c.execute("SELECT COUNT(*) FROM outbox WHERE processed_at IS NULL").fetchone()[0] == 0
            c.close()
        with pytest.raises(ValueError):
            await sources.consume_outbox(rt, lambda: None, take, table="outbox; DROP TABLE x")
    run(main())
    assert sorted(seen, key=lambda s: s[0]) == [("a", {"order": 1}), ("b", {"order": 2}), ("c", {"order": 3})]


def test_eventbridge_deliveries_are_checked_by_api_key_and_deduplicated(rt):
    svc = rt.service("in")
    seen = []

    @svc.handler()
    async def take(ctx, doc):
        seen.append(doc["detail"])
    sources.eventbridge(rt, "bridge", take, api_key="k" * 16)

    async def main():
        app = create_app(rt, token="t" * 16)
        async with worker(rt), httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t") as c:
            body = json.dumps({"id": "evt-1", "detail-type": "x", "detail": {"n": 1}})
            assert (await c.post("/v1/events/bridge", content=body)).status_code == 401
            assert (await c.post("/v1/events/bridge", content=body, headers={"x-api-key": "wrong"})).status_code == 401
            a = await c.post("/v1/events/bridge", content=body, headers={"x-api-key": "k" * 16})
            b = await c.post("/v1/events/bridge", content=body, headers={"x-api-key": "k" * 16})
            assert a.status_code == 202 and a.json()["id"] == b.json()["id"]
            await asyncio.sleep(0.5)
        with pytest.raises(ValueError):
            sources.eventbridge(rt, "x", take, api_key="")
    run(main())
    assert seen == [{"n": 1}]
