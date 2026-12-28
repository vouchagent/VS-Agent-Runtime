"""Handlers written in TypeScript, run by the TypeScript SDK's worker against this server.

Needs Node 22.18 or newer (it runs the .ts files directly). Skipped without it.
"""
import asyncio
import json
import os
import shutil
import socket
import subprocess

import pytest

from vsruntime import InvocationFailed
from vsruntime.http import Access, create_app

from conftest import run, until, worker

uvicorn = pytest.importorskip("uvicorn")
SDK = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "sdk", "typescript")


def _node() -> str | None:
    node = shutil.which("node")
    if not node:
        return None
    major, minor = (int(x) for x in subprocess.check_output([node, "--version"], text=True).strip().lstrip("v").split(".")[:2])
    return node if (major, minor) >= (22, 18) else None


NODE = _node()
pytestmark = pytest.mark.skipif(NODE is None, reason="needs Node 22.18 or newer")


async def _spawn(script: str, env: dict, wait_ready: bool = True):
    proc = await asyncio.create_subprocess_exec(NODE, os.path.join(SDK, "test", script), env={**os.environ, **env},
                                                stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)
    if wait_ready:
        line = await asyncio.wait_for(proc.stdout.readline(), 20)
        assert line.strip() == b"ready", (line, await proc.stderr.read())
    return proc


async def _more(rt, marks, old, c_url):
    """Parallel steps, waits on several things, callbacks, workflows and promises, versions."""
    import httpx

    def lines(prefix):
        return [m for m in marks.read_text().splitlines() if m.startswith(prefix)]

    # versions: the one started on version 1 finishes there; a new one runs version 2
    new = await rt.submit(("tsv", "job"))
    await until(rt, new, "suspended")
    for i in (old, new):
        await rt.signal(i, "go")
    assert [await rt.result(old, 20), await rt.result(new, 20)] == ["v1", "v2"]
    assert [(await rt.get(i))["handler_version"] for i in (old, new)] == ["1", "2"]
    assert [e["name"] for e in await rt.journal(old)][0] == "first" and [e["name"] for e in await rt.journal(new)][0] == "checked"
    async with httpx.AsyncClient(base_url=c_url, headers={"Authorization": "Bearer " + "o" * 20}) as c:
        job = [h for h in (await c.get("/v1/handlers")).json()["handlers"] if h["service"] == "tsv"][0]
        assert (job["version"], job["versions"]) == ("2", ["1", "2"])

        # steps started together run at the same time, once, and replay in the same order
        i = await rt.submit(("ts2", "parallel"))
        assert await rt.result(i, 20) == ["A", "B", "C"]
        p = lines("p ")
        assert sorted(p[:3]) == ["p start a", "p start b", "p start c"] and len(p) == 6     # all started before any ended
        assert [(e["kind"], e["name"]) for e in await rt.journal(i)] == [("step", "p-a"), ("step", "p-b"), ("step", "p-c"),
                                                                         ("sleep", "sleep")]

        i = await rt.submit(("ts2", "race"))
        await until(rt, i, "suspended")
        await rt.signal(i, "go", "now")
        assert await rt.result(i, 20) == {"first": 1, "said": "now"}
        assert await rt.call(("ts2", "gather"), 4, timeout=20) == {"doubled": 8, "echoed": 4}

        # callbacks: answered from Python, from another TypeScript handler, over HTTP, and rejected
        async def waiting():
            i = await rt.submit(("ts2", "approval"))
            await until(rt, i, "suspended")
            return i, lines("callback ")[-1].split()[1]
        i, cb = await waiting()
        assert cb == f"{i}.cb0" and await rt.resolve_callback(cb, {"ok": True})
        assert await rt.result(i, 20) == {"ok": True}
        i, cb = await waiting()
        assert await rt.call(("ts2", "answer"), cb, timeout=20) == "answered"
        assert await rt.result(i, 20) == {"ok": True, "by": "ts"}
        i, cb = await waiting()
        assert (await c.post(f"/v1/callbacks/{cb}/reject", json={"message": "not this time"})).json() == {"delivered": True}
        assert await rt.result(i, 20) == {"ok": False, "why": "not this time"}

        # a wait on an invocation someone else started
        i, cb = await waiting()
        f = await rt.submit(("ts2", "follow"), i)
        await until(rt, f, "suspended")
        await rt.resolve_callback(cb, {"ok": True})
        assert await rt.result(f, 20) == {"ok": True}

        # a workflow runs once for each key; its other handlers settle and read its promises
        w = await rt.submit(("tsflow", "run"), {"amount": 9}, key="order-1")
        await until(rt, w, "suspended")
        assert await rt.call(("tsflow", "peek"), key="order-1", timeout=20) == {"paid": [False, None], "status": "waiting for payment"}
        assert await rt.call(("tsflow", "pay"), "ref-1", key="order-1", timeout=20) == "ok"
        assert await rt.result(w, 20) == {"key": "order-1", "amount": 9, "ref": "ref-1"}
        assert await rt.call(("tsflow", "peek"), key="order-1", timeout=20) == {"paid": [True, {"ref": "ref-1"}], "status": "paid"}
        with pytest.raises(InvocationFailed) as err:                # the first answer won
            await rt.call(("tsflow", "pay"), "ref-2", key="order-1", timeout=20)
        assert err.value.data["error"]["code"] == "already_settled"
        w = await rt.submit(("tsflow", "run"), {"amount": 1}, key="order-2")
        await until(rt, w, "suspended")
        assert await rt.resolve_promise("tsflow", "order-2", "paid", {"ref": "from outside"})
        assert (await rt.result(w, 20))["ref"] == "from outside"

        i = await rt.submit(("ts2", "patchy"))
        assert await rt.result(i, 20) == ["old", "new"]
        assert [(e["kind"], e["name"]) for e in await rt.journal(i)][:3] == [("step", "old"), ("patch", "extra-check"), ("step", "new")]
        i = await rt.submit(("ts2", "ids"))
        got = await rt.result(i, 20)
        seen = {m for m in lines("ids ")}
        assert len(lines("ids ")) >= 2 and len(seen) == 1 and got in seen.pop()             # the same on every run
        with pytest.raises(InvocationFailed) as err:
            await rt.call(("ts2", "too_slow"), timeout=20)
        assert err.value.data["error"]["code"] == "step_failed" and "longer than" in err.value.data["error"]["message"]
        i = await rt.submit(("ts2", "needs_a_person"))
        await until(rt, i, "paused")
        assert "gave up after 1 failed try" in (await rt.get(i))["pause_reason"]


def test_typescript_handlers_are_durable_and_call_python_and_back(rt, tmp_path):
    py = rt.service("py")

    @py.handler()
    async def double(ctx, n):
        return n * 2

    @py.handler()
    async def ask_ts(ctx, x):                       # Python calling a handler written in TypeScript
        return [await ctx.call(("ts", "echo"), x), await ctx.call("tscart.add", "from python", key="py")]

    async def main():
        with socket.socket() as s:
            s.bind(("127.0.0.1", 0))
            port = s.getsockname()[1]
        access = Access([{"name": "ts-worker", "role": "worker", "token": "w" * 20},
                         {"name": "app", "role": "operator", "token": "o" * 20}])
        pyworker = worker(rt)
        server = uvicorn.Server(uvicorn.Config(create_app(rt, access=access, worker=pyworker), host="127.0.0.1", port=port,
                                               log_level="warning"))
        serving = asyncio.create_task(server.serve())
        while not server.started:
            await asyncio.sleep(0.02)
        marks = tmp_path / "marks"
        marks.write_text("")
        env = {"VSRT_URL": f"http://127.0.0.1:{port}", "VSRT_TOKEN": "w" * 20, "MARKS": str(marks)}
        node = await _spawn("app.ts", env)
        try:
            # a worker token can do nothing but work
            import httpx
            async with httpx.AsyncClient(base_url=env["VSRT_URL"]) as c:
                assert (await c.get("/v1/invocations", headers={"Authorization": "Bearer " + "w" * 20})).status_code == 403
                assert (await c.post("/v1/worker/claim", json={"worker_id": "x", "services": ["ts"]},
                                     headers={"Authorization": "Bearer " + "o" * 20})).status_code == 403
                listed = (await c.get("/v1/handlers", headers={"Authorization": "Bearer " + "o" * 20})).json()["handlers"]
                assert {"ts.place", "tscart.add", "py.double"} <= {f"{h['service']}.{h['handler']}" for h in listed}
                assert [h["runs_in"] for h in listed if h["service"] == "tscart" and h["handler"] == "size"] == ["another language"]

            inv = await rt.submit(("ts", "place"), {"id": 1, "amount": 20}, headers={"tenant": "acme"})
            await until(rt, inv, "suspended")                           # charged, called Python, now waiting for approval
            old = await rt.submit(("tsv", "job"))                       # starts on version 1, the only one there is
            await until(rt, old, "suspended")
            node.kill()                                                 # the TypeScript worker dies
            await node.wait()
            await rt.signal(inv, "approved", {"by": "sam"})
            await asyncio.sleep(0.3)
            assert (await rt.get(inv))["status"] == "ready"             # nobody to run it: Python workers leave it alone
            node = await _spawn("app.ts", {**env, "APP_V": "2"})        # a new one takes over from the journal, with new code
            assert await rt.result(inv, 20) == {"receipt": "r-1", "doubled": 40, "by": "sam", "namespace": "default",
                                                "tenant": "acme"}
            assert marks.read_text().count("charge 1") == 1             # the step ran once, across two processes
            kinds = [(e["kind"], e["name"], e["status"]) for e in await rt.journal(inv)]
            assert kinds == [("step", "charge", "done"), ("call", "py.double", "done"), ("step", "words", "done"),
                             ("signal", "approved", "done"), ("sleep", "sleep", "done")]
            assert [e["data"]["text"] async for e in rt.stream(inv)] == ["on", "its", "way"]

            assert await rt.call(("ts", "flaky"), timeout=20) == 3                          # a failing step is tried again
            with pytest.raises(InvocationFailed) as err:
                await rt.call(("ts", "refuse"), timeout=20)
            assert err.value.data["error"]["code"] == "declined"
            with pytest.raises(InvocationFailed) as err:
                await rt.call(("ts", "gives_up"), timeout=20)
            assert err.value.data["error"]["code"] == "retries_exhausted"
            assert await rt.call(("ts", "times_out"), timeout=20) == "timed out"
            fan = await rt.call(("ts", "fan"), 5, timeout=20)
            assert fan["sum"] == 15 and await rt.result(fan["sent"], 20) == {"echoed": 5}

            waiting = await rt.submit(("ts", "slow_wait"))
            await until(rt, waiting, "suspended")
            await rt.cancel(waiting)
            await until(rt, waiting, "cancelled")
            assert "undone" in marks.read_text()                                            # its clean-up ran

            adds = [await rt.submit(("tscart", "add"), f"item{n}", key="sam") for n in range(5)]
            assert [(await rt.result(i, 20))["size"] for i in adds] == [1, 2, 3, 4, 5]      # one at a time, in order
            assert await rt.call(("tscart", "size"), key="sam", timeout=20) == 5
            assert await rt.get_state("tscart", "sam") == {"items": [f"item{n}" for n in range(5)]}
            assert await rt.call(ask_ts, "hi", timeout=20) == [{"echoed": "hi"}, {"key": "py", "size": 1, "names": ["items"]}]

            paused = await rt.submit(("ts", "place"), {"id": 2, "amount": 1})
            await until(rt, paused, "suspended")
            assert await rt.pause(paused) == "paused"
            await rt.resume(paused)
            await rt.signal(paused, "approved", {"by": "x"})
            assert (await rt.result(paused, 20))["receipt"] == "r-2"

            await _more(rt, marks, old, c_url=env["VSRT_URL"])

            # the TypeScript client, in a namespace of its own
            cli = await _spawn("client.ts", {**env, "VSRT_TOKEN": "o" * 20}, wait_ready=False)
            out, errs = await asyncio.wait_for(cli.communicate(), 60)
            assert cli.returncode == 0, errs.decode()
            got = json.loads(out)
            assert got["same"] is True and got["ns"] == "team-ts" and got["words"] == ["on", "its", "way"]
            assert got["result"] == {"receipt": "r-7", "doubled": 42, "by": "kim", "namespace": "team-ts", "tenant": None}
            assert (got["refused"], got["missing"]) == ("declined", 404)
            assert (got["delivered"], got["settled"]) == (True, True)
            assert got["answers"] == [{"ok": True}, {"key": "order-9", "amount": 3, "ref": "client"}]
            assert got["cart"]["size"] == 1 and got["state"] == {"items": ["plum"]}         # team-ts has its own "sam"
        finally:
            if node.returncode is None:
                node.terminate()
                await node.wait()
            server.should_exit = True
            await serving
    run(main(), timeout=120)
