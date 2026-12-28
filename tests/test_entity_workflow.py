import asyncio

import pytest

from vsruntime import InvocationFailed, Rejected, Runtime, TerminalError

from conftest import run, until, worker


def test_one_writer_per_key(rt):
    counter = rt.entity("counter")

    @counter.handler()
    async def add(ctx, n):
        value = await ctx.state.get("value", 0)
        await ctx.sleep(0.01)                      # a gap in which another writer would do harm
        await ctx.state.set("value", value + n)
        order = await ctx.state.get("order", [])
        await ctx.state.set("order", order + [n])
        return value + n

    @counter.handler(shared=True)
    async def read(ctx, _):
        return await ctx.state.get("value", 0)

    async def main():
        async with worker(rt), worker(rt):
            ids = []
            for n in range(1, 31):
                ids.append(await rt.submit(add, n, key="a"))
            other = [await rt.submit(add, 1, key="b") for _ in range(5)]
            results = [await rt.result(i, 30) for i in ids]
            assert results[-1] == sum(range(1, 31))
            assert (await rt.get_state("counter", "a"))["order"] == list(range(1, 31))
            for i in other:
                await rt.result(i, 30)
            assert await rt.call(read, key="b", timeout=10) == 5
    run(main(), 90)


def test_shared_handler_runs_beside_a_waiting_writer(rt):
    box = rt.entity("box")

    @box.handler()
    async def hold(ctx, _):
        await ctx.state.set("held", True)
        await ctx.wait_signal("release")
        await ctx.state.delete("held")
        return await ctx.state.keys()

    @box.handler(shared=True)
    async def peek(ctx, _):
        return await ctx.state.get("held", False)

    @box.handler(shared=True)
    async def sneak(ctx, _):
        await ctx.state.set("held", "no")

    @box.handler()
    async def wipe(ctx, _):
        await ctx.state.set("a", 1)
        await ctx.state.clear()
        return await ctx.state.keys()

    async def main():
        async with worker(rt):
            h = await rt.submit(hold, key="k")
            await until(rt, h, "suspended")
            assert await rt.call(peek, key="k", timeout=10) is True
            with pytest.raises(InvocationFailed) as err:
                await rt.call(sneak, key="k", timeout=10)
            assert err.value.data["error"]["code"] == "read_only"
            queued = await rt.submit(wipe, key="k")
            await asyncio.sleep(0.3)
            assert (await rt.get(queued))["status"] == "ready"   # waits its turn behind the holder
            await rt.signal(h, "release")
            assert await rt.result(h, 10) == []
            assert await rt.result(queued, 10) == []
    run(main())


def test_workflow_runs_once_and_uses_promises(rt):
    review = rt.workflow("review")
    runs = []

    @review.run()
    async def start(ctx, doc):
        await ctx.step("record", lambda: runs.append(doc))
        await ctx.state.set("stage", "waiting")
        decision = await ctx.promise("decision")
        await ctx.state.set("stage", "decided")
        try:
            await ctx.promise("second")
        except Rejected as exc:
            return {"doc": doc, "decision": decision, "second": exc.message}

    @review.handler()
    async def decide(ctx, verdict):
        settled, _ = await ctx.peek_promise("decision")
        await ctx.resolve_promise("decision", verdict)
        return settled

    @review.handler()
    async def stage(ctx, _):
        return await ctx.state.get("stage")

    async def main():
        async with worker(rt):
            first = await rt.submit(start, "contract", key="deal-1")
            again = await rt.submit(start, "something else", key="deal-1")
            assert first == again == Runtime.workflow_id("review", "deal-1")
            await until(rt, first, "suspended")
            assert await rt.call(stage, key="deal-1", timeout=10) == "waiting"
            assert await rt.call(decide, "approved", key="deal-1", timeout=10) is False
            with pytest.raises(InvocationFailed) as err:          # the first answer wins
                await rt.call(decide, "rejected", key="deal-1", timeout=10)
            assert err.value.data["error"]["code"] == "already_settled"
            assert await rt.resolve_promise("review", "deal-1", "decision", "late") is False
            await asyncio.sleep(0.2)
            assert await rt.reject_promise("review", "deal-1", "second", "not needed")
            assert await rt.result(first, 10) == {"doc": "contract", "decision": "approved", "second": "not needed"}
            assert runs == ["contract"]
            other = await rt.submit(start, "nda", key="deal-2")
            assert other != first
    run(main())


def test_promise_settled_before_the_workflow_asks(rt):
    wf = rt.workflow("early")

    @wf.run()
    async def start(ctx, _):
        await ctx.sleep(0.3)
        return await ctx.promise("answer")

    async def main():
        async with worker(rt):
            i = await rt.submit(start, key="k")
            assert await rt.resolve_promise("early", "k", "answer", 42)
            assert await rt.result(i, 10) == 42
    run(main())


def test_state_needs_a_key(rt):
    svc = rt.service("s")

    @svc.handler()
    async def h(ctx, _):
        try:
            await ctx.state.get("x")
        except TerminalError as exc:
            return exc.code

    async def main():
        async with worker(rt):
            assert await rt.call(h, timeout=10) == "no_state"
    run(main())
